%% The surface, and what every function refuses before it starts anything;
%% no socket is opened. The Python package's tests/unit/test_surfaces.py
%% for what has an Erlang meaning (docs/libraries/nats-beam.md section 4:
%% one surface, every waiting function with a trailing timeout), the JVM
%% package's SurfaceTest. The unit tier.
-module(weida_nats_surface_tests).

-include_lib("eunit/include/eunit.hrl").

surface_test_() ->
    weida_testing:tests([
        {"every function that waits takes a trailing timeout", fun trailing_timeouts/0},
        {"a request has a window and no default for it", fun request_window/0},
        {"the ambient reactor is absent", fun ambient_reactor/0},
        {"a reactor needs a worker thread", fun worker_threads/0},
        {"a connect refuses what it cannot send before it starts", fun connect_refuses/0},
        {"a dropped context refuses a connect with Closed", fun dropped_context/0},
        {"a signer is another process, given by pid or registered name", fun signers/0},
        {"deliveries go to a process", fun deliveries/0}
    ]).

%% The waiting functions, each a fun of its Timeout.
waiting() ->
    H = make_ref(),
    [
        fun(T) -> weida_nats:connect(<<"127.0.0.1">>, 1, #{}, T) end,
        fun(T) -> weida_nats:connection_connect(H, <<"127.0.0.1">>, 1, #{}, T) end,
        fun(T) -> weida_nats:connection_publish(H, <<"s">>, <<>>, T) end,
        fun(T) -> weida_nats:connection_publish_with(H, <<"s">>, #{}, T) end,
        fun(T) -> weida_nats:connection_subscribe(H, <<"s">>, T) end,
        fun(T) -> weida_nats:connection_subscribe_with_queue_group(H, <<"s">>, <<"g">>, T) end,
        fun(T) -> weida_nats:connection_request(H, <<"s">>, <<>>, 1000, T) end,
        fun(T) -> weida_nats:connection_request_many(H, <<"s">>, <<>>, 1000, 2, T) end,
        fun(T) -> weida_nats:connection_flush(H, T) end,
        fun(T) -> weida_nats:connection_close(H, T) end,
        fun(T) -> weida_nats:connection_lame_duck_notice(H, T) end,
        fun(T) -> weida_nats:connection_closed(H, T) end,
        fun(T) -> weida_nats:subscription_next(H, T) end,
        fun(T) -> weida_nats:subscription_unsubscribe(H, T) end,
        fun(T) -> weida_nats:subscription_unsubscribe_after(H, 1, T) end,
        fun(T) -> weida_nats:refusals_next(H, T) end
    ].

trailing_timeouts() ->
    % A negative timeout is refused where it is given, as the Python
    % package's Configuration; a float or an atom other than infinity is a
    % term of the wrong type. Nothing starts (these handles are no handles).
    % connect_sharing/5 reads its connection's context first, then is
    % connection_connect/5.
    [
        begin
            ?assertError(badarg, Wait(1.5)),
            ?assertError(badarg, Wait(forever)),
            ?assertMatch({error, #{kind := 'Configuration'}}, Wait(-1))
        end
     || Wait <- waiting()
    ],
    ?assertEqual(16, length(waiting())).

request_window() ->
    % A request API that can hang is a bug: the window is an argument of its
    % own, and there is no arity without it.
    ?assert(erlang:function_exported(weida_nats, connection_request, 5)),
    ?assertNot(erlang:function_exported(weida_nats, connection_request, 4)),
    ?assert(erlang:function_exported(weida_nats, connection_request_many, 6)),
    ?assertNot(erlang:function_exported(weida_nats, connection_request_many, 5)),
    ?assertMatch(
        {error, #{kind := 'Configuration'}},
        weida_nats:connection_request(make_ref(), <<"s">>, <<>>, -1, infinity)
    ),
    ?assertMatch(
        {error, #{kind := 'Configuration'}},
        weida_nats:connection_request_many(make_ref(), <<"s">>, <<>>, 100, 1 bsl 62, infinity)
    ).

ambient_reactor() ->
    % libweida_nats owns its reactor and joins no ambient one.
    {error, Failure} = weida_nats:context_current(),
    ?assertMatch(#{kind := 'Runtime', code := runtime}, Failure),
    ?assertNotEqual(nomatch, binary:match(maps:get(message, Failure), <<"ambient">>)).

worker_threads() ->
    ?assertMatch({error, #{kind := 'Runtime'}}, weida_nats:context_owned(0)),
    ?assertMatch({error, #{kind := 'Configuration'}}, weida_nats:context_owned(-1)),
    ?assertError(badarg, weida_nats:context_owned(two)),
    % The connect's own reactor: refused before anything is dialled.
    ?assertMatch(
        {error, #{kind := 'Runtime'}}, weida_nats:connect(<<"127.0.0.1">>, 1, #{worker_threads => 0}, infinity)
    ),
    {ok, Context} = weida_nats:context_owned(2),
    weida_nats:drop(Context).

connect_refuses() ->
    Host = <<"127.0.0.1">>,
    ?assertMatch({error, #{kind := 'Configuration'}}, weida_nats:connect(Host, 70000, #{}, infinity)),
    ?assertMatch({error, #{kind := 'Configuration'}}, weida_nats:connect(Host, -1, #{}, infinity)),
    ?assertError(badarg, weida_nats:connect(Host, "4222", #{}, infinity)),
    ?assertMatch({error, #{kind := 'Configuration'}}, weida_nats:connect(Host, 4222, #{colour => blue}, infinity)),
    ?assertMatch(
        {error, #{kind := 'Configuration'}}, weida_nats:connect(Host, 4222, #{headers => false, no_responders => true}, infinity)
    ),
    ?assertError(badarg, weida_nats:connect(Host, 4222, not_a_map, infinity)),
    {ok, Context} = weida_nats:context_owned(1),
    ?assertError(badarg, weida_nats:connection_connect(Context, <<"127.0.0.1", 0>>, 4222, #{}, infinity)),
    ?assertError(badarg, weida_nats:connection_connect(Context, undefined, 4222, #{}, infinity)),
    % worker_threads belongs to the reactor connect/4 makes.
    ?assertMatch(
        {error, #{kind := 'Configuration'}},
        weida_nats:connection_connect(Context, Host, 4222, #{worker_threads => 1}, infinity)
    ),
    ?assertError(badarg, weida_nats:connect_sharing(not_a_connection, Host, 4222, #{}, infinity)),
    weida_nats:drop(Context).

dropped_context() ->
    {ok, Context} = weida_nats:context_owned(1),
    ok = weida_nats:drop(Context),
    ok = weida_nats:drop(Context),
    ?assertMatch(
        {error, #{kind := 'Closed', code := closed}},
        weida_nats:connection_connect(Context, <<"127.0.0.1">>, 4222, #{}, infinity)
    ).

signers() ->
    {ok, Context} = weida_nats:context_owned(1),
    Connect = fun(Signer) ->
        weida_nats:connection_connect(Context, <<"127.0.0.1">>, 4222, #{nkey_signer => Signer}, infinity)
    end,
    % The process that waits for the connect cannot answer its request.
    ?assertError(badarg, Connect(self())),
    ?assertError(badarg, Connect(no_such_process)),
    ?assertError(badarg, Connect("name")),
    weida_nats:drop(Context).

deliveries() ->
    ?assertError(badarg, weida_nats:subscription_deliver(make_ref(), "name")),
    ?assertError(badarg, weida_nats:refusals_deliver(make_ref(), no_such_process)).
