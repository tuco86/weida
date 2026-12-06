%% The context, and what every surface refuses before it starts anything;
%% no socket is opened. The Python package's tests/unit/test_surfaces.py
%% for what has an Erlang meaning (docs/libraries/mqtt-beam.md section 4:
%% one surface, every waiting function with a trailing timeout), as the JVM
%% package's ContextTest. The unit tier.
-module(weida_mqtt_context_tests).

-include_lib("eunit/include/eunit.hrl").

context_test_() ->
    weida_testing:tests([
        {"every function that waits takes a trailing timeout", fun trailing_timeouts/0},
        {"the ambient reactor is absent", fun ambient_reactor/0},
        {"a context owns a reactor, and its term is the reactor's", fun owned_and_shared/0},
        {"the worker threads are at least one", fun worker_threads/0},
        {"a connect refuses what it cannot send before it starts", fun connect_refuses/0},
        {"a dropped context refuses a connect with Closed", fun dropped_context/0},
        {"an authenticator is another process, given by pid or registered name",
            fun authenticators/0}
    ]).

%% The waiting functions with their arity: each takes Timeout last.
waiting() ->
    Client = make_ref(),
    [
        fun(T) -> weida_mqtt:client_connect(make_ref(), <<"127.0.0.1:1">>, #{}, T) end,
        fun(T) -> weida_mqtt:client_connect_session(make_ref(), <<"a:1">>, #{}, make_ref(), T) end,
        fun(T) -> weida_mqtt:client_connect_with(make_ref(), <<"a:1">>, #{}, spawn(fun() -> ok end), T) end,
        fun(T) -> weida_mqtt:client_connect_full(make_ref(), <<"a:1">>, #{}, undefined, undefined, T) end,
        fun(T) -> weida_mqtt:client_publish(Client, #{topic => <<"t">>}, T) end,
        fun(T) -> weida_mqtt:client_subscribe(Client, [#{filter => <<"t">>}], T) end,
        fun(T) -> weida_mqtt:client_subscribe_with(Client, [#{filter => <<"t">>}], 1, T) end,
        fun(T) -> weida_mqtt:client_unsubscribe(Client, [<<"t">>], T) end,
        fun(T) -> weida_mqtt:client_ping(Client, T) end,
        fun(T) -> weida_mqtt:client_disconnect(Client, T) end,
        fun(T) -> weida_mqtt:client_disconnect(Client, 0, T) end,
        fun(T) -> weida_mqtt:client_disconnect_with(Client, 0, 0, T) end,
        fun(T) -> weida_mqtt:client_reauthenticate(Client, T) end,
        fun(T) -> weida_mqtt:events_next(Client, T) end,
        fun(T) -> weida_mqtt:events_recv(Client, T) end
    ].

trailing_timeouts() ->
    % A negative, a float or an atom other than infinity is a caller's
    % mistake, refused before anything starts (these handles are no
    % handles, so a valid timeout gets as far as the NIF's own badarg).
    [?assertError(badarg, Wait(Bad)) || Wait <- waiting(), Bad <- [-1, 1.5, forever]],
    ?assertEqual(15, length(waiting())).

ambient_reactor() ->
    % libweida_mqtt owns its reactor and joins no ambient one.
    {error, Failure} = weida_mqtt:context_current(),
    ?assertMatch(#{kind := 'Runtime', code := runtime}, Failure),
    ?assertNotEqual(<<>>, maps:get(message, Failure)).

owned_and_shared() ->
    {ok, Context} = weida_mqtt:context_owned(1),
    {ok, Default} = weida_mqtt:context_new(),
    weida_mqtt:drop(Default),
    % A context term is the reactor: a copy of it is the same context, and
    % dropping either drops it.
    Second = Context,
    ok = weida_mqtt:drop(Second),
    ?assertMatch(
        {error, #{kind := 'Closed'}},
        weida_mqtt:client_connect(Context, <<"127.0.0.1:1883">>, #{}, infinity)
    ).

worker_threads() ->
    ?assertError(badarg, weida_mqtt:context_owned(0)),
    ?assertError(badarg, weida_mqtt:context_owned(-1)),
    ?assertError(badarg, weida_mqtt:context_owned(two)).

connect_refuses() ->
    {ok, Context} = weida_mqtt:context_owned(1),
    ?assertError(badarg, weida_mqtt:client_connect(Context, undefined, #{}, infinity)),
    ?assertError(badarg, weida_mqtt:client_connect(Context, <<"127.0.0.1:1883", 0>>, #{}, infinity)),
    ?assertError(badarg, weida_mqtt:client_connect(Context, <<"127.0.0.1:1883">>, #{colour => blue}, infinity)),
    ?assertError(badarg, weida_mqtt:client_connect(Context, <<"127.0.0.1:1883">>, not_a_map, infinity)),
    ?assertError(
        badarg, weida_mqtt:client_connect_session(Context, <<"127.0.0.1:1883">>, #{}, undefined, infinity)
    ),
    ?assertError(
        badarg, weida_mqtt:client_connect_session(Context, <<"127.0.0.1:1883">>, #{}, Context, infinity)
    ),
    weida_mqtt:drop(Context).

dropped_context() ->
    {ok, Context} = weida_mqtt:context_owned(1),
    ok = weida_mqtt:drop(Context),
    ok = weida_mqtt:drop(Context),
    {error, Failure} = weida_mqtt:client_connect(Context, <<"127.0.0.1:1883">>, #{}, infinity),
    ?assertMatch(#{kind := 'Closed', code := closed}, Failure).

authenticators() ->
    {ok, Context} = weida_mqtt:context_owned(1),
    % The process that waits for the connect cannot answer its requests.
    ?assertError(
        badarg, weida_mqtt:client_connect_with(Context, <<"127.0.0.1:1883">>, #{}, self(), infinity)
    ),
    ?assertError(
        badarg,
        weida_mqtt:client_connect_with(Context, <<"127.0.0.1:1883">>, #{}, no_such_process, infinity)
    ),
    ?assertError(
        badarg, weida_mqtt:client_connect_with(Context, <<"127.0.0.1:1883">>, #{}, undefined, infinity)
    ),
    ?assertError(
        badarg, weida_mqtt:client_connect_with(Context, <<"127.0.0.1:1883">>, #{}, "name", infinity)
    ),
    weida_mqtt:drop(Context).
