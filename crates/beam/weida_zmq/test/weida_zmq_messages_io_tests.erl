%% Sending and receiving with all eleven socket types: a message is one
%% value, sent and received whole; the nowait forms are ZMQ_DONTWAIT; a
%% Timeout bounds one call; a receive given up on, or whose process died,
%% leaves the socket usable, proved by the next message on it. The Python
%% package's tests/integration/test_messages.py (a cancelled task is a
%% process killed or given up on here), as the JavaScript package's
%% messages.test.js and the JVM package's MessagesTest. The integration tier.
-module(weida_zmq_messages_io_tests).

-include_lib("eunit/include/eunit.hrl").

-import(weida_zmq_helpers, [socket/2, done/1, connected/4, published_once/2, parked/1, not_done/1]).

messages_test_() ->
    weida_testing:tests([
        {"a message crosses a c handle whole", fun crosses_whole/0},
        {"a multipart message crosses whole or not at all", fun whole_or_not_at_all/0},
        {"req rep", fun req_rep/0},
        {"dealer router carry the routing id", fun dealer_router/0},
        {"push pull", fun push_pull/0},
        {"pub sub with prefix matching", fun pub_sub/0},
        {"xpub xsub carry the subscription itself", fun xpub_xsub/0},
        {"pair", fun pair/0},
        {"recv nowait reports eagain rather than waiting", fun recv_nowait/0},
        {"send nowait reports eagain with nowhere to send", fun send_nowait/0},
        {"nowait takes what is already there", fun nowait_queued/0},
        {"a timeout expires as eagain and the socket still works", fun timeout_expires/0},
        {"a receive whose process died leaves the socket usable", fun killed_receive/0},
        {"a receive given up on does not swallow the message it did not take",
            fun given_up_receive/0},
        {"two receives parked on one socket share it", fun two_receivers/0}
    ]).

crosses_whole() ->
    Context = weida_zmq_helpers:context(),
    {Sink, Source} = connected(Context, pull, push, <<"inproc://whole">>),
    Messages = [
        [<<"one">>],
        [<<"one">>, <<>>, <<"three">>],
        [<<>>],
        [binary:copy(<<0, 255>>, 1000), <<"x">>],
        [binary:copy(<<"y">>, 300000)]
    ],
    [ok = weida_zmq:send(Source, M, infinity) || M <- Messages],
    [?assertEqual({ok, M}, weida_zmq:recv(Sink, infinity)) || M <- Messages],
    % One frame given as a binary, and frames given as iolists.
    ok = weida_zmq:send(Source, <<"single">>, infinity),
    ?assertEqual({ok, [<<"single">>]}, weida_zmq:recv(Sink, infinity)),
    ok = weida_zmq:send(Source, [[<<"io">>, "list"], <<"b">>], infinity),
    ?assertEqual({ok, [<<"iolist">>, <<"b">>]}, weida_zmq:recv(Sink, infinity)),
    done(Context).

whole_or_not_at_all() ->
    Context = weida_zmq_helpers:context(),
    {Sink, Source} = connected(Context, pull, push, <<"inproc://atomic">>),
    ok = weida_zmq:send(Source, [<<"header">>, <<>>, <<"body">>], infinity),
    ?assertEqual({ok, [<<"header">>, <<>>, <<"body">>]}, weida_zmq:recv(Sink, infinity)),
    % Nothing arrived frame by frame: one receive took the whole message,
    % and a second has nothing to take.
    ?assertMatch({error, #{kind := 'EAGAIN'}}, weida_zmq:recv_nowait(Sink)),
    done(Context).

req_rep() ->
    Context = weida_zmq_helpers:context(),
    {Server, Client} = connected(Context, rep, req, <<"inproc://req-rep">>),
    ok = weida_zmq:send(Client, <<"question">>, infinity),
    ?assertEqual({ok, [<<"question">>]}, weida_zmq:recv(Server, infinity)),
    ?assertEqual({ok, queued}, weida_zmq:send(Server, <<"answer">>, infinity)),
    ?assertEqual({ok, [<<"answer">>]}, weida_zmq:recv(Client, infinity)),
    done(Context).

dealer_router() ->
    Context = weida_zmq_helpers:context(),
    {Router, Dealer} = connected(Context, router, dealer, <<"inproc://dealer-router">>),
    ok = weida_zmq:send(Dealer, <<"work">>, infinity),
    % ROUTER prepends the peer's routing id.
    {ok, [RoutingId, <<"work">>]} = weida_zmq:recv(Router, infinity),
    ?assertEqual({ok, queued}, weida_zmq:send(Router, [RoutingId, <<"result">>], infinity)),
    ?assertEqual({ok, [<<"result">>]}, weida_zmq:recv(Dealer, infinity)),
    done(Context).

push_pull() ->
    Context = weida_zmq_helpers:context(),
    {Sink, Source} = connected(Context, pull, push, <<"inproc://pipeline">>),
    ok = weida_zmq:send(Source, <<"task">>, infinity),
    ?assertEqual({ok, [<<"task">>]}, weida_zmq:recv(Sink, infinity)),
    % A PULL socket does not send, a PUSH socket does not receive.
    ?assertError(badarg, weida_zmq:send(Sink, <<"x">>, infinity)),
    ?assertError(badarg, weida_zmq:recv(Source, infinity)),
    done(Context).

pub_sub() ->
    Context = weida_zmq_helpers:context(),
    {Publisher, Subscriber} = connected(Context, pub, sub, <<"inproc://pub-sub">>),
    ok = weida_zmq:subscribe(Subscriber, <<"weather.">>, infinity),
    % The zguide's slow joiner: publish until a subscriber's queue took a
    % copy, which the counters are the only way to know.
    published_once(Publisher, [<<"weather.eu">>, <<"rain">>]),
    ?assertEqual({ok, [<<"weather.eu">>, <<"rain">>]}, weida_zmq:recv(Subscriber, infinity)),
    % A topic nobody subscribed to reaches nobody, rather than being
    % filtered after it crossed.
    ?assertMatch(
        {ok, #{delivered := 0, dropped := 0, unmatched := 1}},
        weida_zmq:send(Publisher, [<<"sports.eu">>, <<"goal">>], infinity)
    ),
    ?assertError(badarg, weida_zmq:recv(Publisher, infinity)),
    done(Context).

xpub_xsub() ->
    Context = weida_zmq_helpers:context(),
    {XPub, XSub} = connected(Context, xpub, xsub, <<"inproc://xpub-xsub">>),
    ok = weida_zmq:subscribe(XSub, <<"topic">>, infinity),
    % An XPUB is given its subscribers' subscriptions as messages, in
    % libzmq's 1/0 form: what makes a pub/sub proxy possible.
    ?assertEqual({ok, [<<1, "topic">>]}, weida_zmq:recv(XPub, infinity)),
    published_once(XPub, [<<"topic">>, <<"payload">>]),
    ?assertEqual({ok, [<<"topic">>, <<"payload">>]}, weida_zmq:recv(XSub, infinity)),
    done(Context).

pair() ->
    Context = weida_zmq_helpers:context(),
    {Left, Right} = connected(Context, pair, pair, <<"inproc://pair">>),
    ok = weida_zmq:send(Left, <<"ping">>, infinity),
    ?assertEqual({ok, [<<"ping">>]}, weida_zmq:recv(Right, infinity)),
    ok = weida_zmq:send(Right, <<"pong">>, infinity),
    ?assertEqual({ok, [<<"pong">>]}, weida_zmq:recv(Left, infinity)),
    done(Context).

recv_nowait() ->
    Context = weida_zmq_helpers:context(),
    Sink = socket(Context, pull),
    {ok, _} = weida_zmq:bind(Sink, <<"inproc://nowait">>, infinity),
    {error, Nothing} = weida_zmq:recv_nowait(Sink),
    ?assertMatch(#{kind := 'EAGAIN', expired := false, zmq_errno := <<"EAGAIN">>}, Nothing),
    done(Context).

send_nowait() ->
    Context = weida_zmq_helpers:context(),
    Source = socket(Context, push),
    {ok, _} = weida_zmq:bind(Source, <<"inproc://nowait-send">>, infinity),
    ?assertMatch({error, #{kind := 'EAGAIN', expired := false}}, weida_zmq:send_nowait(Source, <<"task">>)),
    done(Context).

nowait_queued() ->
    Context = weida_zmq_helpers:context(),
    {Sink, Source} = connected(Context, pull, push, <<"inproc://nowait-queued">>),
    ok = weida_zmq:send(Source, <<"task">>, infinity),
    weida_testing:until("the message to be queued", fun() ->
        case weida_zmq:recv_nowait(Sink) of
            {ok, Message} ->
                ?assertEqual([<<"task">>], Message),
                true;
            {error, #{kind := 'EAGAIN'}} ->
                false
        end
    end),
    done(Context).

timeout_expires() ->
    Context = weida_zmq_helpers:context(),
    Sink = socket(Context, pull),
    {ok, _} = weida_zmq:bind(Sink, <<"inproc://timeout">>, infinity),
    ?assertMatch({error, #{kind := 'EAGAIN', expired := true}}, weida_zmq:recv(Sink, 50)),
    % And the socket still works afterwards.
    Source = socket(Context, push),
    ok = weida_zmq:connect(Source, <<"inproc://timeout">>, infinity),
    ok = weida_zmq:send(Source, <<"late">>, infinity),
    ?assertEqual({ok, [<<"late">>]}, weida_zmq:recv(Sink, infinity)),
    done(Context).

killed_receive() ->
    % The proof is the next message, not the absence of a failure.
    Context = weida_zmq_helpers:context(),
    {Server, Client} = connected(Context, rep, req, <<"inproc://killed">>),
    {Pid, Ref} = parked(fun() -> weida_zmq:recv(Server, infinity) end),
    unlink(Pid),
    exit(Pid, kill),
    weida_testing:until_dead(Pid),
    not_done(Ref),
    % The socket is not half-used: the request sent now is received on it.
    ok = weida_zmq:send(Client, <<"after the kill">>, infinity),
    ?assertEqual({ok, [<<"after the kill">>]}, weida_zmq:recv(Server, infinity)),
    ?assertEqual({ok, queued}, weida_zmq:send(Server, <<"still working">>, infinity)),
    ?assertEqual({ok, [<<"still working">>]}, weida_zmq:recv(Client, infinity)),
    done(Context).

given_up_receive() ->
    Context = weida_zmq_helpers:context(),
    {Sink, Source} = connected(Context, pull, push, <<"inproc://given-up">>),
    ?assertMatch({error, #{kind := 'EAGAIN'}}, weida_zmq:recv(Sink, 0)),
    ok = weida_zmq:send(Source, <<"one">>, infinity),
    ok = weida_zmq:send(Source, <<"two">>, infinity),
    ?assertEqual({ok, [<<"one">>]}, weida_zmq:recv(Sink, infinity)),
    ?assertEqual({ok, [<<"two">>]}, weida_zmq:recv(Sink, infinity)),
    done(Context).

two_receivers() ->
    % Queueing on one socket is serialisation, not a deadlock.
    Context = weida_zmq_helpers:context(),
    {Sink, Source} = connected(Context, pull, push, <<"inproc://two-receivers">>),
    {_, First} = parked(fun() -> weida_zmq:recv(Sink, infinity) end),
    {_, Second} = parked(fun() -> weida_zmq:recv(Sink, infinity) end),
    ok = weida_zmq:send(Source, <<"one">>, infinity),
    ok = weida_zmq:send(Source, <<"two">>, infinity),
    Got = lists:sort([
        weida_testing:await("the first receive", First), weida_testing:await("the second receive", Second)
    ]),
    ?assertEqual([{ok, [<<"one">>]}, {ok, [<<"two">>]}], Got),
    done(Context).
