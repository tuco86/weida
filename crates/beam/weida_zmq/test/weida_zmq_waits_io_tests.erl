%% What a wait on the C ABI promises a caller: what one process does while
%% another waits on the same socket, what a send given up on leaves behind,
%% the two timeouts, a plain call on a socket an op holds, the zguide's Lazy
%% Pirate, and close/1 ending what waits. The Python package's
%% tests/integration/test_waits.py, test_sync.py and test_proactor.py for
%% what has an Erlang meaning (a thread is a process, a cancelled task a
%% process killed or a timeout), as the JavaScript package's waits.test.js
%% and the JVM package's WaitsTest. The integration tier.
-module(weida_zmq_waits_io_tests).

-include_lib("eunit/include/eunit.hrl").

-import(weida_zmq_helpers, [
    socket/2, socket/3, done/1, connected/4, published_once/2, parked/1, not_done/1
]).

waits_test_() ->
    weida_testing:tests([
        {"a parked receive does not stop connect or subscribe on the same socket", fun parked_connect/0},
        {"a send is not held up by a receive parked on the same socket", fun not_held_up/0},
        {"a send from another process goes through a receive parked again and again", fun rounds/0},
        {"a timeout on a send that has no room is eagain", fun send_timeout/0},
        {"a send that waited zmq_sndtimeo is the library's eagain", fun sndtimeo/0},
        {"a receive's own timeout is an eagain that says it expired", fun receive_timeout/0},
        {"a receive loop and a send loop run at once", fun loops/0},
        {"other processes run while a receive waits", fun others_run/0},
        {"a send whose process died is not sent", fun killed_send/0},
        {"a receive that times out loses nothing", fun loses_nothing/0},
        {"a plain call waits for the send that holds the socket", fun plain_behind_send/0},
        {"a plain call waits for a send that is given up on", fun plain_behind_killed_send/0},
        {"a plain call gives up at its own timeout while a send holds the socket", fun plain_timeout/0},
        {"the nowait calls do not wait for a send that holds the socket", fun nowait_held/0},
        {"lazy pirate gets the reply to its own request", fun lazy_pirate_late/0},
        {"lazy pirate abandons rather than hanging", fun lazy_pirate_abandons/0},
        {"close ends a receive parked on the socket with enotsock", fun close_receive/0},
        {"close ends a send that has no room with enotsock", fun close_send/0}
    ]).

parked_connect() ->
    % The C layer cancels a receive that waits for any other plain call on
    % the socket and the next try resumes it, so a process may park in a
    % receive while another connects or subscribes.
    Context = weida_zmq_helpers:context(),
    Publisher = socket(Context, pub),
    {ok, Endpoint} = weida_zmq:bind(Publisher, <<"inproc://parked-then-connected">>, infinity),
    Subscriber = socket(Context, sub),
    {_, Parked} = parked(fun() -> weida_zmq:recv(Subscriber, infinity) end),
    not_done(Parked),
    ok = weida_zmq:subscribe(Subscriber, <<"weather.">>, infinity),
    ok = weida_zmq:connect(Subscriber, Endpoint, infinity),
    published_once(Publisher, [<<"weather.eu">>, <<"rain">>]),
    ?assertEqual(
        {ok, [<<"weather.eu">>, <<"rain">>]}, weida_testing:await("the parked receive", Parked)
    ),
    done(Context).

not_held_up() ->
    % A receive is a try and a watch, not a held wait, so the DEALER that
    % waits for its answer still sends its next request: a send that needs
    % the socket goes first (docs/c/zmq.md, "Sockets and threads").
    Context = weida_zmq_helpers:context(),
    {Router, Dealer} = connected(Context, router, dealer, <<"inproc://not-held-up">>),
    {_, Parked} = parked(fun() -> weida_zmq:recv(Dealer, infinity) end),
    not_done(Parked),
    ok = weida_zmq:send(Dealer, <<"ask">>, infinity),
    {ok, [Id, <<"ask">>]} = weida_zmq:recv(Router, infinity),
    {ok, queued} = weida_zmq:send(Router, [Id, <<"answer">>], infinity),
    ?assertEqual({ok, [<<"answer">>]}, weida_testing:await("the parked receive", Parked)),
    done(Context).

rounds() ->
    % Python's "a send from another thread goes through a blocking
    % receive": five rounds of a receive parked before the send its answer
    % needs.
    lists:foreach(
        fun(Round) ->
            Context = weida_zmq_helpers:context(),
            Endpoint = <<"inproc://behind-a-receive-", (integer_to_binary(Round))/binary>>,
            {Router, Dealer} = connected(Context, router, dealer, Endpoint),
            {_, Parked} = parked(fun() -> weida_zmq:recv(Dealer, infinity) end),
            ok = weida_zmq:send(Dealer, <<"ask">>, infinity),
            {ok, [Id, <<"ask">>]} = weida_zmq:recv(Router, infinity),
            {ok, queued} = weida_zmq:send(Router, [Id, <<"answer">>], infinity),
            ?assertEqual({ok, [<<"answer">>]}, weida_testing:await("the parked receive", Parked)),
            done(Context)
        end,
        lists:seq(1, 5)
    ).

send_timeout() ->
    Context = weida_zmq_helpers:context(),
    Source = socket(Context, push),
    {ok, _} = weida_zmq:bind(Source, <<"inproc://no-room">>, infinity),
    {error, Failure} = weida_zmq:send(Source, <<"mine">>, 50),
    ?assertMatch(#{kind := 'EAGAIN', expired := true}, Failure),
    ?assertNot(is_map_key(zmq_errno, Failure)),
    done(Context).

sndtimeo() ->
    Context = weida_zmq_helpers:context(),
    Source = socket(Context, push, #{'ZMQ_SNDTIMEO' => 50}),
    {ok, _} = weida_zmq:bind(Source, <<"inproc://sndtimeo">>, infinity),
    % The library's own EAGAIN, not the caller giving up.
    ?assertMatch(
        {error, #{kind := 'EAGAIN', expired := false, zmq_errno := <<"EAGAIN">>}},
        weida_zmq:send(Source, <<"nowhere">>, infinity)
    ),
    done(Context).

receive_timeout() ->
    Context = weida_zmq_helpers:context(),
    Sink = socket(Context, pull),
    {ok, _} = weida_zmq:bind(Sink, <<"inproc://both-eagain">>, infinity),
    {error, Expired} = weida_zmq:recv(Sink, 50),
    ?assertMatch(#{kind := 'EAGAIN', expired := true}, Expired),
    ?assertNot(is_map_key(zmq_errno, Expired)),
    % A timeout of 0 tries once and gives up at once.
    ?assertMatch({error, #{kind := 'EAGAIN', expired := true}}, weida_zmq:recv(Sink, 0)),
    % And ZMQ_RCVTIMEO is the library's, through the same receive.
    Bounded = socket(Context, pull, #{'ZMQ_RCVTIMEO' => 100}),
    {ok, _} = weida_zmq:bind(Bounded, <<"inproc://rcvtimeo-waits">>, infinity),
    ?assertMatch({error, #{kind := 'EAGAIN', expired := false}}, weida_zmq:recv(Bounded, infinity)),
    done(Context).

loops() ->
    % Python runs one thread per socket; here one process receives while
    % another sends, in order.
    Context = weida_zmq_helpers:context(),
    {Sink, Source} = connected(Context, pull, push, <<"tcp://127.0.0.1:0">>),
    Consumer = weida_testing:async(fun() ->
        [
            begin
                {ok, [Frame]} = weida_zmq:recv(Sink, infinity),
                Frame
            end
         || _ <- lists:seq(1, 100)
        ]
    end),
    [ok = weida_zmq:send(Source, integer_to_binary(N), infinity) || N <- lists:seq(1, 100)],
    ?assertEqual(
        [integer_to_binary(N) || N <- lists:seq(1, 100)], weida_testing:await("the consumer", Consumer)
    ),
    done(Context).

others_run() ->
    % Python's "the GIL is released while a call blocks": no NIF call
    % blocks a scheduler, so this process ticks while a receive waits, and
    % the receive still gets what is sent after the ticks.
    Context = weida_zmq_helpers:context(),
    {Sink, Source} = connected(Context, pull, push, <<"inproc://others-run">>),
    {_, Waiting} = parked(fun() -> weida_zmq:recv(Sink, infinity) end),
    Ticks = lists:foldl(
        fun(_, N) ->
            receive
            after 10 -> N + 1
            end
        end,
        0,
        lists:seq(1, 5)
    ),
    ?assertEqual(5, Ticks),
    not_done(Waiting),
    ok = weida_zmq:send(Source, <<"after the ticks">>, infinity),
    ?assertEqual({ok, [<<"after the ticks">>]}, weida_testing:await("the receive", Waiting)),
    done(Context).

killed_send() ->
    % Python's "a cancelled send is not sent": the process of a send that
    % waits for room dies, its op is collected with it, which withdraws it.
    Context = weida_zmq_helpers:context(),
    Source = socket(Context, push),
    % No worker yet: nowhere to send.
    {ok, _} = weida_zmq:bind(Source, <<"inproc://killed-send">>, infinity),
    {Pid, _} = parked(fun() -> weida_zmq:send(Source, <<"never sent">>, infinity) end),
    unlink(Pid),
    exit(Pid, kill),
    weida_testing:until_dead(Pid),
    Sink = socket(Context, pull),
    ok = weida_zmq:connect(Sink, <<"inproc://killed-send">>, infinity),
    ok = weida_zmq:send(Source, <<"sent">>, infinity),
    ?assertEqual({ok, [<<"sent">>]}, weida_zmq:recv(Sink, infinity)),
    ?assertMatch({error, #{kind := 'EAGAIN', expired := true}}, weida_zmq:recv(Sink, 200)),
    done(Context).

loses_nothing() ->
    Context = weida_zmq_helpers:context(),
    {Sink, Source} = connected(Context, pull, push, <<"inproc://timeouts-lose-nothing">>),
    [?assertMatch({error, #{kind := 'EAGAIN'}}, weida_zmq:recv(Sink, 50)) || _ <- [1, 2, 3]],
    ok = weida_zmq:send(Source, <<"after the timeouts">>, infinity),
    ?assertEqual({ok, [<<"after the timeouts">>]}, weida_zmq:recv(Sink, infinity)),
    done(Context).

%% A PUSH bound with no peer and a send of it waiting for room in a process
%% of its own: {Context, Source, SendPid, SendRef}.
held_push(Name) ->
    Context = weida_zmq_helpers:context(),
    Source = socket(Context, push),
    {ok, Endpoint} = weida_zmq:bind(Source, <<"inproc://", Name/binary>>, infinity),
    {Pid, Ref} = parked(fun() -> weida_zmq:send(Source, <<"first">>, infinity) end),
    {Context, Source, Endpoint, Pid, Ref}.

plain_behind_send() ->
    % The send holds the socket while it waits for room; a plain call made
    % meanwhile waits for it, and is made once the send ended: no timer.
    {Context, Source, Endpoint, _, Sent} = held_push(<<"plain-behind-send">>),
    {_, Counted} = parked(fun() -> weida_zmq:peer_count(Source, infinity) end),
    not_done(Counted),
    Sink = socket(Context, pull),
    ok = weida_zmq:connect(Sink, Endpoint, infinity),
    ?assertEqual(ok, weida_testing:await("the send", Sent)),
    ?assertEqual({ok, 1}, weida_testing:await("the peer count", Counted)),
    ?assertEqual({ok, [<<"first">>]}, weida_zmq:recv(Sink, infinity)),
    done(Context).

plain_behind_killed_send() ->
    {Context, Source, _, Pid, _} = held_push(<<"plain-behind-killed-send">>),
    {_, Connected} = parked(fun() -> weida_zmq:connect(Source, <<"inproc://elsewhere">>, infinity) end),
    not_done(Connected),
    unlink(Pid),
    exit(Pid, kill),
    ?assertEqual(ok, weida_testing:await("the connect", Connected)),
    ?assertEqual({ok, <<"inproc://elsewhere">>}, weida_zmq:last_endpoint(Source, infinity)),
    done(Context).

plain_timeout() ->
    {Context, Source, _, _, _} = held_push(<<"plain-timeout">>),
    ?assertMatch(
        {error, #{kind := 'EAGAIN', expired := true}}, weida_zmq:last_endpoint(Source, 50)
    ),
    ?assertMatch({error, #{kind := 'EAGAIN', expired := true}}, weida_zmq:peer_count(Source, 0)),
    done(Context).

nowait_held() ->
    % ZMQ_DONTWAIT does not wait for the socket either: the library's EAGAIN.
    {Context, Source, _, _, _} = held_push(<<"nowait-held">>),
    ?assertMatch(
        {error, #{kind := 'EAGAIN', expired := false, zmq_errno := <<"EAGAIN">>}},
        weida_zmq:send_nowait(Source, <<"second">>)
    ),
    done(Context).

%% The zguide's Lazy Pirate client: send, wait with a timeout, and on
%% expiry throw the socket away and open a new one ("the only way to recover
%% is to close and reopen the socket"). Each attempt carries its own number,
%% so a reply to an earlier attempt is recognisable as the stale reply it
%% is. {Sent, Reply} of the attempt that got a reply, {undefined, undefined}
%% when the retries are spent.
lazy_pirate(Open, Request, Retries, Timeout) ->
    lazy_pirate(Open(), Open, Request, 1, Retries, Timeout).

lazy_pirate(Client, _Open, _Request, Attempt, Retries, _Timeout) when Attempt > Retries ->
    weida_zmq:drop(Client),
    {undefined, undefined};
lazy_pirate(Client, Open, Request, Attempt, Retries, Timeout) ->
    Sent = <<Request/binary, "-attempt-", (integer_to_binary(Attempt))/binary>>,
    ok = weida_zmq:send(Client, Sent, infinity),
    case weida_zmq:recv(Client, Timeout) of
        {ok, Reply} ->
            {Sent, Reply};
        {error, #{kind := 'EAGAIN'}} ->
            % A REQ socket that timed out is out of step; the recipe discards
            % it rather than trying to use it again.
            weida_zmq:drop(Client),
            lazy_pirate(Open(), Open, Request, Attempt + 1, Retries, Timeout)
    end.

opener(Context, Endpoint) ->
    fun() ->
        Socket = socket(Context, req),
        ok = weida_zmq:connect(Socket, Endpoint, infinity),
        Socket
    end.

lazy_pirate_late() ->
    % The guide's claim: an in-order reply, or abandonment; never a stale
    % one.
    Context = weida_zmq_helpers:context(),
    Server = socket(Context, rep),
    {ok, Endpoint} = weida_zmq:bind(Server, <<"tcp://127.0.0.1:0">>, infinity),
    % The zguide's unreliable server, as a server that answers too late: the
    % first reply is addressed to a socket the client has already thrown
    % away, so anything of it reaching the retry would be a stale reply.
    Timeout = 500,
    Serving = weida_testing:async(fun() ->
        [
            begin
                {ok, [Request]} = weida_zmq:recv(Server, infinity),
                Answer =:= 0 andalso
                    receive
                    after Timeout * 3 div 2 -> ok
                    end,
                {ok, _} = weida_zmq:send(Server, <<"reply-to-", Request/binary>>, infinity)
            end
         || Answer <- [0, 1]
        ]
    end),
    {Sent, Reply} = lazy_pirate(opener(Context, Endpoint), <<"request">>, 3, Timeout),
    weida_testing:await("the server", Serving),
    % The reply answers the attempt this client last sent, not an earlier
    % one.
    ?assertEqual(<<"request-attempt-2">>, Sent),
    ?assertEqual([<<"reply-to-", Sent/binary>>], Reply),
    done(Context).

lazy_pirate_abandons() ->
    Context = weida_zmq_helpers:context(),
    % Bound, never answering.
    Server = socket(Context, rep),
    {ok, Endpoint} = weida_zmq:bind(Server, <<"tcp://127.0.0.1:0">>, infinity),
    ?assertEqual(
        {undefined, undefined}, lazy_pirate(opener(Context, Endpoint), <<"into the void">>, 2, 200)
    ),
    done(Context).

close_receive() ->
    % The reader shutdown pattern: a receive parked on a quiet socket, and
    % close/1 from another process to stop it, which libzmq answers with
    % ENOTSOCK there; close/1 does not wait for it.
    Context = weida_zmq_helpers:context(),
    Sink = socket(Context, pull),
    {ok, _} = weida_zmq:bind(Sink, <<"inproc://close-parked-recv">>, infinity),
    {_, Parked} = parked(fun() -> weida_zmq:recv(Sink, infinity) end),
    not_done(Parked),
    ok = weida_testing:within("close/1 to return", fun() -> weida_zmq:close(Sink) end),
    ?assertMatch(
        {error, #{kind := 'ENOTSOCK'}}, weida_testing:await("the parked receive to end", Parked)
    ),
    % And the socket stays what it is: closed.
    ?assertMatch({error, #{kind := 'ENOTSOCK'}}, weida_zmq:recv(Sink, 500)),
    ?assertMatch({error, #{kind := 'ENOTSOCK'}}, weida_zmq:recv_nowait(Sink)),
    done(Context).

close_send() ->
    {Context, Source, _, _, Sent} = held_push(<<"close-parked-send">>),
    not_done(Sent),
    ok = weida_testing:within("close/1 to return", fun() -> weida_zmq:close(Source) end),
    ?assertMatch({error, #{kind := 'ENOTSOCK'}}, weida_testing:await("the parked send to end", Sent)),
    ?assertMatch({error, #{kind := 'ENOTSOCK'}}, weida_zmq:send(Source, <<"after the close">>, infinity)),
    done(Context).
