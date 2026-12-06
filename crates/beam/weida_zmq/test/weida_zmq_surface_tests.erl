%% The context, the eleven socket types and the ten halves: what they
%% promise before any message crosses. The Python package's
%% tests/unit/test_surface.py and test_shapes.py, as the JavaScript
%% package's surface.test.js and shapes.test.js and the JVM package's
%% SurfaceTest; zmq_socket(3)'s table is badarg here, where Python has no
%% method (docs/libraries/zmq-beam.md section 2). No socket binds or
%% connects. The unit tier.
-module(weida_zmq_surface_tests).

-include_lib("eunit/include/eunit.hrl").
-include("../include/weida_zmq.hrl").

%% type: {receives, how it sends, subscribes, splits into}
-define(SHAPES, [
    {req, true, transmit, false, none},
    {rep, true, report, false, none},
    {dealer, true, transmit, false, {dealer_send, dealer_recv}},
    {router, true, report, false, {router_send, router_recv}},
    {pub, false, publish, false, none},
    {sub, true, none, true, none},
    {xpub, true, publish, true, {xpub_publish, xpub_recv}},
    {xsub, true, publish, true, {xsub_send, xsub_recv}},
    {push, false, transmit, false, none},
    {pull, true, none, false, none},
    {pair, true, transmit, false, {pair_send, pair_recv}}
]).

-define(HALVES, [
    {dealer_send, false, transmit, false},
    {dealer_recv, true, none, false},
    {router_send, false, report, false},
    {router_recv, true, none, false},
    {pair_send, false, transmit, false},
    {pair_recv, true, none, false},
    {xpub_publish, false, publish, false},
    {xpub_recv, true, none, true},
    {xsub_send, false, publish, true},
    {xsub_recv, true, none, false}
]).

surface_test_() ->
    weida_testing:tests([
        {"every function that waits takes a trailing timeout", fun trailing_timeouts/0},
        {"the close budget is finite by default", fun close_budget/0},
        {"a refused option is refused where it is configured", fun refused_where_configured/0},
        {"the socket ceiling is the context's", fun ceiling/0},
        {"every failure is its own kind", fun own_kinds/0},
        {"a string is not a payload", fun string_payload/0},
        {"a socket type has what its pattern has", fun shapes/0},
        {"a half has the operations of its direction only", fun half_shapes/0},
        {"each send answers as its shape does where there is no peer", fun sends_without_peer/0},
        {"a socket says what it is", fun socket_type/0},
        {"a context may shut down twice and stays readable", fun shutdown_twice/0},
        {"a dropped object is refused without calling the library", fun dropped/0},
        {"a socket is made on a context and options are options", fun made_on_context/0},
        {"current and sharing are the constructors the abi has", fun constructors/0},
        {"req and rep are not device ends", fun device_ends/0}
    ]).

%% Every waiting function, as a fun of its Timeout.
waiting(Socket, Monitor, Context) ->
    [
        fun(T) -> weida_zmq:context_shutdown(Context, T) end,
        fun(T) -> weida_zmq:bind(Socket, <<"inproc://t">>, T) end,
        fun(T) -> weida_zmq:connect(Socket, <<"inproc://t">>, T) end,
        fun(T) -> weida_zmq:unbind(Socket, <<"inproc://t">>, T) end,
        fun(T) -> weida_zmq:disconnect(Socket, <<"inproc://t">>, T) end,
        fun(T) -> weida_zmq:last_endpoint(Socket, T) end,
        fun(T) -> weida_zmq:peer_count(Socket, T) end,
        fun(T) -> weida_zmq:peers(Socket, T) end,
        fun(T) -> weida_zmq:monitor(Socket, T) end,
        fun(T) -> weida_zmq:monitor(Socket, 1, T) end,
        fun(T) -> weida_zmq:recv(Socket, T) end,
        fun(T) -> weida_zmq:recv_forwarded(Socket, T) end,
        fun(T) -> weida_zmq:send(Socket, <<"m">>, T) end,
        fun(T) -> weida_zmq:subscribe(Socket, <<>>, T) end,
        fun(T) -> weida_zmq:unsubscribe(Socket, <<>>, T) end,
        fun(T) -> weida_zmq:subscriptions(Socket, T) end,
        fun(T) -> weida_zmq:subscriber_count(Socket, T) end,
        fun(T) -> weida_zmq:anybody_wants(Socket, <<>>, T) end,
        fun(T) -> weida_zmq:routing_keys(Socket, T) end,
        fun(T) -> weida_zmq:refuse(Socket, <<"no">>, T) end,
        fun(T) -> weida_zmq:awaiting_reply(Socket, T) end,
        fun(T) -> weida_zmq:owes_reply(Socket, T) end,
        fun(T) -> weida_zmq:has_peer(Socket, T) end,
        fun(T) -> weida_zmq:split(Socket, T) end,
        fun(T) -> weida_zmq:monitor_recv(Monitor, T) end,
        fun(T) -> weida_zmq:monitor_serve_pair(Monitor, Socket, T) end,
        fun(T) -> weida_zmq:proxy(Socket, Socket, T) end,
        fun(T) -> weida_zmq:proxy(Socket, Socket, undefined, T) end,
        fun(T) -> weida_zmq:proxy_steerable(Socket, Socket, Socket, T) end,
        fun(T) -> weida_zmq:proxy_steerable(Socket, Socket, Socket, undefined, T) end
    ].

trailing_timeouts() ->
    % A negative, a float or an atom other than infinity is a caller's
    % mistake, refused before anything starts.
    {ok, Context} = weida_zmq:context_new(),
    {ok, Socket} = weida_zmq:socket_new(Context, pair),
    {ok, Monitor} = weida_zmq:monitor(Socket, infinity),
    Waiting = waiting(Socket, Monitor, Context),
    [?assertError(badarg, Wait(Bad)) || Wait <- Waiting, Bad <- [-1, 1.5, forever]],
    ?assertEqual(30, length(Waiting)),
    weida_zmq:drop(Context).

close_budget() ->
    % One of the two defaults that deliberately differ from libzmq.
    {ok, Context} = weida_zmq:context_new(),
    ?assertEqual(?WEIDA_ZMQ_DEFAULT_CLOSE_BUDGET_MS, weida_zmq:context_close_budget_ms(Context)),
    weida_zmq:drop(Context).

refused_where_configured() ->
    {error, Zero} = weida_zmq:context_owned(#{max_sockets => 0}),
    ?assertMatch(#{kind := 'EINVAL', zmq_errno := <<"EINVAL">>}, Zero),
    ?assertNotEqual(nomatch, binary:match(maps:get(message, Zero), <<"ZMQ_MAX_SOCKETS">>)),
    ?assertMatch({error, #{kind := 'EINVAL'}}, weida_zmq:context_owned(#{close_budget_ms => -1})),
    ?assertMatch({error, #{kind := 'EINVAL'}}, weida_zmq:context_owned(#{worker_threads => many})).

ceiling() ->
    {ok, Context} = weida_zmq:context_owned(#{max_sockets => 1}),
    {ok, First} = weida_zmq:socket_new(Context, pair),
    {error, Full} = weida_zmq:socket_new(Context, pair),
    ?assertMatch(#{kind := 'EMFILE', code := emfile}, Full),
    ?assertEqual(pair, weida_zmq:socket_type(First)),
    weida_zmq:drop(Context).

own_kinds() ->
    {ok, Context} = weida_zmq:context_new(),
    {ok, Socket} = weida_zmq:socket_new(Context, dealer),
    % A transport this library does not implement is named, not called a
    % typo.
    ?assertMatch(
        {error, #{kind := 'EPROTONOSUPPORT'}}, weida_zmq:connect(Socket, <<"udp://127.0.0.1:5555">>, infinity)
    ),
    % An endpoint that was never bound.
    ?assertMatch({error, #{kind := 'ENOENT'}}, weida_zmq:unbind(Socket, <<"inproc://never-bound">>, infinity)),
    % A malformed endpoint.
    ?assertMatch({error, #{kind := 'EINVAL'}}, weida_zmq:connect(Socket, <<"tcp://">>, infinity)),
    weida_zmq:drop(Context).

string_payload() ->
    % A string is a list of characters, each no frame; a frame is a binary
    % or an iolist, so ["text"] is the frame <<"text">>.
    {ok, Context} = weida_zmq:context_new(),
    {ok, Socket} = weida_zmq:socket_new(Context, req),
    ?assertError(badarg, weida_zmq:send(Socket, "a string is not bytes", infinity)),
    ?assertError(badarg, weida_zmq:send_nowait(Socket, "a string is not bytes")),
    ?assertError(badarg, weida_zmq:send_nowait(Socket, [<<"a">> | <<"improper">>])),
    ?assertError(badarg, weida_zmq:send_nowait(Socket, 42)),
    weida_zmq:drop(Context).

%% Whether Fun answers anything but badarg.
has(Fun) ->
    try
        Fun(),
        true
    catch
        error:badarg -> false
    end.

check(Socket, Name, Receives, How, Subscribes) ->
    ?assertEqual(Receives, has(fun() -> weida_zmq:recv_nowait(Socket) end), Name),
    ?assertEqual(Receives, has(fun() -> weida_zmq:recv(Socket, 0) end), Name),
    ?assertEqual(How =/= none, has(fun() -> weida_zmq:send(Socket, <<"m">>, 0) end), Name),
    % A REP's reply never waits for room, so it has no nowait form.
    ?assertEqual(
        How =/= none andalso Name =/= rep, has(fun() -> weida_zmq:send_nowait(Socket, <<"m">>) end), Name
    ),
    ?assertEqual(Subscribes, has(fun() -> weida_zmq:subscribe(Socket, <<"t">>, 0) end), Name),
    ?assertEqual(Subscribes, has(fun() -> weida_zmq:unsubscribe(Socket, <<"t">>, 0) end), Name).

shapes() ->
    {ok, Context} = weida_zmq:context_new(),
    lists:foreach(
        fun({Type, Receives, How, Subscribes, Halves}) ->
            {ok, Socket} = weida_zmq:socket_new(Context, Type),
            check(Socket, Type, Receives, How, Subscribes),
            ?assert(has(fun() -> weida_zmq:last_endpoint(Socket, 0) end)),
            ?assert(has(fun() -> weida_zmq:peers(Socket, 0) end)),
            ?assertEqual(Halves =/= none, has(fun() -> weida_zmq:split(Socket, 0) end), Type),
            weida_zmq:drop(Socket)
        end,
        ?SHAPES
    ),
    weida_zmq:drop(Context).

half_shapes() ->
    {ok, Context} = weida_zmq:context_new(),
    Halves = lists:append([
        begin
            {ok, Socket} = weida_zmq:socket_new(Context, Type),
            {ok, {Send, Recv}} = weida_zmq:split(Socket, infinity),
            [Send, Recv]
        end
     || {Type, _, _, _, {_, _}} <- ?SHAPES
    ]),
    lists:foreach(
        fun({Name, Receives, How, Subscribes}) ->
            [Half] = [H || H <- Halves, weida_zmq:socket_type(H) =:= Name],
            check(Half, Name, Receives, How, Subscribes),
            % A half has no endpoint surface.
            [
                ?assertNot(has(Call), Name)
             || Call <- [
                    fun() -> weida_zmq:bind(Half, <<"inproc://h">>, 0) end,
                    fun() -> weida_zmq:connect(Half, <<"inproc://h">>, 0) end,
                    fun() -> weida_zmq:close(Half) end,
                    fun() -> weida_zmq:monitor(Half, 0) end,
                    fun() -> weida_zmq:split(Half, 0) end
                ]
            ]
        end,
        ?HALVES
    ),
    ?assertEqual(10, length(Halves)),
    weida_zmq:drop(Context).

sends_without_peer() ->
    % Without a peer: a blocking send has nowhere to go (EAGAIN under
    % ZMQ_DONTWAIT), a reporting one drops and says so, a publish reaches
    % nobody and never waits.
    {ok, Context} = weida_zmq:context_new(),
    Message = [<<1>>, <<2>>],
    lists:foreach(
        fun
            ({Type, _, transmit, _, _}) ->
                {ok, Socket} = weida_zmq:socket_new(Context, Type),
                ?assertMatch(
                    {error, #{kind := 'EAGAIN', expired := false}}, weida_zmq:send_nowait(Socket, Message), Type
                ),
                weida_zmq:drop(Socket);
            ({router, _, report, _, _}) ->
                {ok, Socket} = weida_zmq:socket_new(Context, router),
                % An unknown routing id is a drop.
                ?assertEqual({ok, dropped}, weida_zmq:send_nowait(Socket, Message)),
                weida_zmq:drop(Socket);
            ({Type, _, publish, _, _}) ->
                {ok, Socket} = weida_zmq:socket_new(Context, Type),
                ?assertMatch(
                    {ok, #{delivered := 0, dropped := 0}}, weida_zmq:send_nowait(Socket, Message), Type
                ),
                ?assertMatch({ok, #{delivered := 0, dropped := 0}}, weida_zmq:send(Socket, Message, 0), Type),
                weida_zmq:drop(Socket);
            (_) ->
                ok
        end,
        ?SHAPES
    ),
    weida_zmq:drop(Context).

socket_type() ->
    {ok, Context} = weida_zmq:context_new(),
    [
        begin
            {ok, Socket} = weida_zmq:socket_new(Context, Type),
            ?assertEqual(Type, weida_zmq:socket_type(Socket)),
            weida_zmq:drop(Socket)
        end
     || {Type, _, _, _, _} <- ?SHAPES
    ],
    ?assertError(badarg, weida_zmq:socket_type(Context)),
    weida_zmq:drop(Context).

shutdown_twice() ->
    {ok, Context} = weida_zmq:context_new(),
    ?assertEqual(0, weida_zmq:context_socket_count(Context)),
    ?assertNot(weida_zmq:context_is_terminated(Context)),
    ?assertEqual({ok, 0}, weida_zmq:context_shutdown(Context, infinity)),
    ?assert(weida_zmq:context_is_terminated(Context)),
    % It stays readable after the shutdown, and a socket is refused.
    ?assertEqual(?WEIDA_ZMQ_DEFAULT_MAX_SOCKETS, weida_zmq:context_max_sockets(Context)),
    ?assertMatch({error, #{kind := 'ETERM'}}, weida_zmq:socket_new(Context, pair)),
    ?assertEqual({ok, 0}, weida_zmq:context_shutdown(Context, infinity)),
    weida_zmq:drop(Context).

dropped() ->
    {ok, Context} = weida_zmq:context_new(),
    {ok, Socket} = weida_zmq:socket_new(Context, pair),
    ?assertEqual(1, weida_zmq:context_socket_count(Context)),
    ok = weida_zmq:drop(Socket),
    % Twice is nothing.
    ok = weida_zmq:drop(Socket),
    ?assertMatch({error, #{kind := 'Closed', code := closed}}, weida_zmq:recv_nowait(Socket)),
    ?assertMatch({error, #{kind := 'Closed'}}, weida_zmq:send_nowait(Socket, <<"x">>)),
    ?assertMatch({error, #{kind := 'Closed'}}, weida_zmq:connect(Socket, <<"inproc://x">>, infinity)),
    ?assertEqual(0, weida_zmq:context_socket_count(Context)),
    ok = weida_zmq:drop(Context),
    ?assertMatch({error, #{kind := 'Closed'}}, weida_zmq:context_socket_count(Context)),
    ?assertMatch({error, #{kind := 'Closed'}}, weida_zmq:socket_new(Context, pair)).

made_on_context() ->
    {ok, Context} = weida_zmq:context_new(),
    ?assertError(badarg, weida_zmq:socket_new(make_ref(), pair)),
    ?assertError(badarg, weida_zmq:socket_new(Context, pair, [{'ZMQ_SNDHWM', 1}])),
    ?assertError(badarg, weida_zmq:socket_new(Context, stream)),
    {ok, Request} = weida_zmq:socket_new(Context, req),
    ?assertError(badarg, weida_zmq:proxy(Request, make_ref(), infinity)),
    ?assertError(badarg, weida_zmq:context_owned(not_a_map)),
    weida_zmq:drop(Context).

constructors() ->
    ?assertMatch({error, #{kind := 'EMTHREAD'}}, weida_zmq:context_current()),
    {ok, Owned} = weida_zmq:context_owned(#{worker_threads => 2}),
    {ok, Shared} = weida_zmq:context_sharing(Owned, #{max_sockets => 3}),
    ?assertEqual({2, 3}, {weida_zmq:context_worker_threads(Shared), weida_zmq:context_max_sockets(Shared)}),
    {ok, Five} = weida_zmq:context_owned(#{max_sockets => 5}),
    ?assertEqual(5, weida_zmq:context_max_sockets(Five)),
    ?assertError(badarg, weida_zmq:context_sharing(Owned, not_a_map)),
    ?assertMatch({error, #{kind := 'Closed'}}, weida_zmq:context_sharing(make_dropped(), #{})),
    % An option this package does not know is named.
    ?assertMatch({error, #{kind := 'EINVAL'}}, weida_zmq:context_owned(#{io_threads => 2})),
    [weida_zmq:drop(C) || C <- [Owned, Shared, Five]].

make_dropped() ->
    {ok, Context} = weida_zmq:context_new(),
    weida_zmq:drop(Context),
    Context.

device_ends() ->
    % REQ and REP drive an alternation only the application can drive, so
    % a proxy between them would drive two state machines nobody owns; nor
    % is a half a device end.
    {ok, Context} = weida_zmq:context_new(),
    {ok, Request} = weida_zmq:socket_new(Context, req),
    {ok, Reply} = weida_zmq:socket_new(Context, rep),
    {ok, Dealer} = weida_zmq:socket_new(Context, dealer),
    {ok, Pair} = weida_zmq:socket_new(Context, pair),
    {ok, {Send, _Recv}} = weida_zmq:split(Pair, infinity),
    ?assertError(badarg, weida_zmq:proxy(Request, Reply, infinity)),
    ?assertError(badarg, weida_zmq:proxy(Dealer, Reply, infinity)),
    ?assertError(badarg, weida_zmq:proxy(Dealer, Send, infinity)),
    ?assertError(badarg, weida_zmq:proxy_steerable(Dealer, Dealer, undefined, infinity)),
    weida_zmq:drop(Context).
