%% split/2: a sending and a receiving half onto the same connections, each
%% with a lock of its own, so a send and a receive are in flight at once.
%% The Python package's tests/integration/test_split.py, as the JavaScript
%% package's split.test.js and the JVM package's SplitTest. The integration
%% tier.
-module(weida_zmq_split_io_tests).

-include_lib("eunit/include/eunit.hrl").

-import(weida_zmq_helpers, [socket/2, split/1, done/1, parked/1, not_done/1]).

split_test_() ->
    weida_testing:tests([
        {"dealer sends while recv is parked", fun dealer/0},
        {"pair halves cross at once", fun pair/0},
        {"xpub publishes while subscriptions arrive", fun xpub/0},
        {"split retires the socket", fun retires/0},
        {"splitting twice is refused", fun twice/0},
        {"a split waits for a send in flight to end", fun waits_for_send/0},
        {"a split gives up at its own timeout and splits nothing", fun gives_up/0},
        {"a dropped half is refused with closed", fun dropped_half/0}
    ]).

dealer() ->
    % A parked receive does not hold up the other direction.
    Context = weida_zmq_helpers:context(),
    Server = socket(Context, router),
    {ok, _} = weida_zmq:bind(Server, <<"inproc://split-dealer">>, infinity),
    Client = socket(Context, dealer),
    ok = weida_zmq:connect(Client, <<"inproc://split-dealer">>, infinity),
    {Send, Recv} = split(Client),
    ?assertEqual({dealer_send, dealer_recv}, {weida_zmq:socket_type(Send), weida_zmq:socket_type(Recv)}),
    % Park the receive first: nothing has been sent, so it waits.
    {_, Parked} = parked(fun() -> weida_zmq:recv(Recv, infinity) end),
    not_done(Parked),
    ok = weida_zmq:send(Send, [<<"ask">>], infinity),
    {ok, [Id, <<"ask">>]} = weida_zmq:recv(Server, infinity),
    {ok, queued} = weida_zmq:send(Server, [Id, <<"answer">>], infinity),
    ?assertEqual({ok, [<<"answer">>]}, weida_testing:await("the parked receive", Parked)),
    done(Context).

pair() ->
    % Two PAIR sockets, each split, both directions in flight together.
    Context = weida_zmq_helpers:context(),
    Left = socket(Context, pair),
    {ok, _} = weida_zmq:bind(Left, <<"inproc://split-pair">>, infinity),
    Right = socket(Context, pair),
    ok = weida_zmq:connect(Right, <<"inproc://split-pair">>, infinity),
    {LeftSend, LeftRecv} = split(Left),
    {RightSend, RightRecv} = split(Right),
    AtLeft = weida_testing:async(fun() -> weida_zmq:recv(LeftRecv, infinity) end),
    AtRight = weida_testing:async(fun() -> weida_zmq:recv(RightRecv, infinity) end),
    ToRight = weida_testing:async(fun() -> weida_zmq:send(LeftSend, <<"to-right">>, infinity) end),
    ToLeft = weida_testing:async(fun() -> weida_zmq:send(RightSend, <<"to-left">>, infinity) end),
    ?assertEqual(ok, weida_testing:await("the send to the right", ToRight)),
    ?assertEqual(ok, weida_testing:await("the send to the left", ToLeft)),
    ?assertEqual({ok, [<<"to-right">>]}, weida_testing:await("the receive on the right", AtRight)),
    ?assertEqual({ok, [<<"to-left">>]}, weida_testing:await("the receive on the left", AtLeft)),
    done(Context).

xpub() ->
    % XPUB's halves: a subscription is read while a publish goes out.
    Context = weida_zmq_helpers:context(),
    Publisher = socket(Context, xpub),
    {ok, Bound} = weida_zmq:bind(Publisher, <<"inproc://split-xpub">>, infinity),
    Subscriber = socket(Context, sub),
    ok = weida_zmq:subscribe(Subscriber, <<"topic">>, infinity),
    ok = weida_zmq:connect(Subscriber, Bound, infinity),
    {Publish, Events} = split(Publisher),
    ?assertEqual({xpub_publish, xpub_recv}, {weida_zmq:socket_type(Publish), weida_zmq:socket_type(Events)}),
    ?assertEqual({ok, [<<1, "topic">>]}, weida_zmq:recv(Events, infinity)),
    ?assertMatch({ok, #{delivered := 1}}, weida_zmq:send(Publish, [<<"topic">>, <<"body">>], infinity)),
    ?assertEqual({ok, 1}, weida_zmq:subscriber_count(Publish, infinity)),
    ?assertEqual({ok, true}, weida_zmq:anybody_wants(Publish, <<"topic/x">>, infinity)),
    ?assertEqual({ok, false}, weida_zmq:anybody_wants(Publish, <<"other">>, infinity)),
    ?assertEqual({ok, [<<"topic">>, <<"body">>]}, weida_zmq:recv(Subscriber, infinity)),
    done(Context).

retires() ->
    % The socket that was split is no longer a socket.
    Context = weida_zmq_helpers:context(),
    Peer = socket(Context, router),
    {ok, Bound} = weida_zmq:bind(Peer, <<"inproc://split-retired">>, infinity),
    Socket = socket(Context, dealer),
    ok = weida_zmq:connect(Socket, Bound, infinity),
    {Send, _Recv} = split(Socket),
    {error, Refused} = weida_zmq:send(Socket, [<<"through the old socket">>], infinity),
    ?assertMatch(#{kind := 'ENOTSOCK', zmq_errno := <<"ENOTSOCK">>}, Refused),
    ?assertNotEqual(nomatch, binary:match(maps:get(message, Refused), <<"split">>)),
    ?assertMatch({error, #{kind := 'ENOTSOCK'}}, weida_zmq:recv_nowait(Socket)),
    ?assertMatch({error, #{kind := 'ENOTSOCK'}}, weida_zmq:connect(Socket, Bound, infinity)),
    % The halves still work: retirement is about the old socket only.
    ?assertEqual(ok, weida_zmq:send_nowait(Send, [<<"through the half">>])),
    ?assertMatch({ok, [_Id, <<"through the half">>]}, weida_zmq:recv(Peer, infinity)),
    done(Context).

twice() ->
    % A second split is the same refusal, not a second pair.
    Context = weida_zmq_helpers:context(),
    Peer = socket(Context, pair),
    {ok, Bound} = weida_zmq:bind(Peer, <<"inproc://split-twice">>, infinity),
    Socket = socket(Context, pair),
    ok = weida_zmq:connect(Socket, Bound, infinity),
    _ = split(Socket),
    ?assertMatch({error, #{kind := 'ENOTSOCK'}}, weida_zmq:split(Socket, infinity)),
    done(Context).

waits_for_send() ->
    % The split waits for an op that holds the socket, and the send it
    % waits for runs to its end first.
    Context = weida_zmq_helpers:context(),
    Source = socket(Context, pair),
    {ok, _} = weida_zmq:bind(Source, <<"inproc://split-after-send">>, infinity),
    % No peer yet: the send waits for one.
    {_, Sending} = parked(fun() -> weida_zmq:send(Source, <<"first">>, infinity) end),
    {_, Splitting} = parked(fun() -> weida_zmq:split(Source, infinity) end),
    % The send holds the socket.
    not_done(Splitting),
    Sink = socket(Context, pair),
    ok = weida_zmq:connect(Sink, <<"inproc://split-after-send">>, infinity),
    ?assertEqual(ok, weida_testing:await("the send", Sending)),
    {ok, {Send, _}} = weida_testing:await("the split", Splitting),
    ?assertEqual({ok, [<<"first">>]}, weida_zmq:recv(Sink, infinity)),
    ok = weida_zmq:send(Send, <<"second">>, infinity),
    ?assertEqual({ok, [<<"second">>]}, weida_zmq:recv(Sink, infinity)),
    done(Context).

gives_up() ->
    Context = weida_zmq_helpers:context(),
    Source = socket(Context, dealer),
    {ok, _} = weida_zmq:bind(Source, <<"inproc://split-gives-up">>, infinity),
    {Pid, _} = parked(fun() -> weida_zmq:send(Source, <<"held">>, infinity) end),
    ?assertMatch({error, #{kind := 'EAGAIN', expired := true}}, weida_zmq:split(Source, 50)),
    % Nothing was split: the socket is the socket, once the send is gone.
    unlink(Pid),
    exit(Pid, kill),
    ?assertMatch({ok, _}, weida_zmq:peer_count(Source, infinity)),
    ?assertMatch({ok, {_, _}}, weida_zmq:split(Source, infinity)),
    done(Context).

dropped_half() ->
    Context = weida_zmq_helpers:context(),
    Socket = socket(Context, router),
    {Send, Recv} = split(Socket),
    ok = weida_zmq:drop(Recv),
    ?assertMatch({error, #{kind := 'Closed'}}, weida_zmq:recv(Recv, infinity)),
    ?assertMatch({ok, []}, weida_zmq:routing_keys(Send, infinity)),
    done(Context).
