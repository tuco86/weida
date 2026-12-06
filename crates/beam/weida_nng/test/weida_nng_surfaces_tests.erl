%% The surface: NNG's direction table at the call, the context, and what
%% every function refuses before it starts anything. The Python package's
%% tests/unit/test_surfaces.py for what has an Erlang meaning
%% (docs/libraries/nng-beam.md section 4: one surface, every waiting function
%% with a trailing timeout), as the JVM package's SurfacesTest. The unit
%% tier: no socket beyond inproc://.
-module(weida_nng_surfaces_tests).

-include_lib("eunit/include/eunit.hrl").
-include("weida_nng.hrl").

surfaces_test_() ->
    weida_testing:tests([
        {"a pub has no recv and a pull has no send", fun directions/0},
        {"only the four protocols that have them open contexts", fun contexts/0},
        {"only sub subscribes", fun subscribes/0},
        {"only push and pair send without waiting, only four receive so", fun nowait/0},
        {"every function that waits takes a trailing timeout", fun trailing_timeouts/0},
        {"what never waits returns at once", fun never_waits/0},
        {"the ambient reactor is absent", fun ambient/0},
        {"sharing a reactor is refused with a reason", fun sharing/0},
        {"a context reads its configuration back", fun configuration/0},
        {"the defaults are the library's", fun context_defaults/0},
        {"owned is the constructor by name", fun owned/0},
        {"the worker threads are an integer", fun worker_threads/0},
        {"a socket needs a context and its options need to be a map", fun socket_arguments/0},
        {"a dropped context refuses a socket with closed", fun dropped_context/0},
        {"a context handle is the reactor: a copy of it is the same context", fun one_context/0}
    ]).

sockets(Context) ->
    maps:from_list([{P, weida_nng_io:socket(P, Context)} || P <- maps:keys(weida_nng:protocols())]).

directions() ->
    Context = weida_nng_io:context(),
    S = sockets(Context),
    [?assertError(badarg, weida_nng:socket_recv(maps:get(P, S), 0)) || P <- [pub, push]],
    [?assertError(badarg, weida_nng:socket_send(maps:get(P, S), <<>>, 0)) || P <- [pull, sub]],
    % The rest have the direction they are for.
    [
        ?assertMatch({error, #{kind := _}}, weida_nng:socket_recv(maps:get(P, S), 0))
     || P <- [req, rep, pull, sub, pair0, pair1, surveyor, respondent, bus]
    ],
    weida_nng_io:done(Context).

contexts() ->
    Context = weida_nng_io:context(),
    S = sockets(Context),
    [?assertMatch({ok, _}, weida_nng:socket_context(maps:get(P, S))) || P <- [req, rep, surveyor, respondent]],
    [
        ?assertError(badarg, weida_nng:socket_context(maps:get(P, S)))
     || P <- [push, pull, pub, sub, pair0, pair1, bus]
    ],
    {ok, Raw} = weida_nng:raw_socket_open(Context, req),
    ?assertError(badarg, weida_nng:socket_context(Raw)),
    weida_nng_io:done(Context).

subscribes() ->
    Context = weida_nng_io:context(),
    S = sockets(Context),
    ?assertEqual(ok, weida_nng:sub_socket_subscribe(maps:get(sub, S), <<"x">>)),
    ?assertError(badarg, weida_nng:sub_socket_subscribe(maps:get(pull, S), <<"x">>)),
    weida_nng_io:done(Context).

nowait() ->
    Context = weida_nng_io:context(),
    S = sockets(Context),
    [
        ?assertMatch({error, #{kind := 'ETIMEDOUT'}}, weida_nng:socket_try_send(maps:get(P, S), <<"x">>))
     || P <- [push, pair0, pair1]
    ],
    [?assertError(badarg, weida_nng:socket_try_send(maps:get(P, S), <<"x">>)) || P <- [req, rep, pub, bus]],
    [
        ?assertMatch({error, #{kind := 'EAGAIN'}}, weida_nng:socket_recv_nowait(maps:get(P, S)))
     || P <- [pull, sub, pair0, bus]
    ],
    [?assertError(badarg, weida_nng:socket_recv_nowait(maps:get(P, S))) || P <- [req, rep, pair1, pub]],
    weida_nng_io:done(Context).

%% The waiting functions with their arity: each takes Timeout last.
waiting(Socket, Context) ->
    [
        fun(T) -> weida_nng:context_shutdown(Context, T) end,
        fun(T) -> weida_nng:socket_dial(Socket, <<"inproc://w">>, T) end,
        fun(T) -> weida_nng:socket_dial(Socket, <<"inproc://w">>, #{}, T) end,
        fun(T) -> weida_nng:socket_listen(Socket, <<"inproc://w">>, T) end,
        fun(T) -> weida_nng:socket_listen(Socket, <<"inproc://w">>, #{}, T) end,
        fun(T) -> weida_nng:socket_send(Socket, <<>>, T) end,
        fun(T) -> weida_nng:socket_recv(Socket, T) end,
        fun(T) -> weida_nng:ctx_send(Socket, <<>>, T) end,
        fun(T) -> weida_nng:ctx_recv(Socket, T) end,
        fun(T) -> weida_nng:raw_socket_send_to(Socket, 1, #{}, T) end,
        fun(T) -> weida_nng:device(Socket, Socket, T) end
    ].

trailing_timeouts() ->
    % A negative, a float or an atom other than infinity is a caller's
    % mistake, refused before anything starts.
    Context = weida_nng_io:context(),
    Pair = weida_nng_io:socket(pair0, Context),
    [?assertError(badarg, Wait(Bad)) || Wait <- waiting(Pair, Context), Bad <- [-1, 1.5, forever]],
    ?assertEqual(11, length(waiting(Pair, Context))),
    weida_nng_io:done(Context).

never_waits() ->
    Context = weida_nng_io:context(),
    Pull = weida_nng_io:socket(pull, Context),
    Pub = weida_nng_io:socket(pub, Context),
    {ok, Url} = weida_nng:socket_dial_nonblocking(weida_nng_io:socket(push, Context), <<"inproc://nobody">>),
    ?assertEqual(<<"inproc://nobody">>, Url),
    ?assertEqual({ok, []}, weida_nng:socket_pipe_infos(Pull)),
    ?assertEqual(0, weida_nng:socket_pipe_count(Pull)),
    {ok, Queue} = weida_nng:socket_pipe_events(Pull, self()),
    ?assertEqual(0, weida_nng:pipe_queue_dropped(Queue)),
    ok = weida_nng:socket_pipe_events_close(Pull),
    ?assertMatch({ok, #{queued := 0}}, weida_nng:socket_send(Pub, <<"x">>, infinity)),
    ?assertEqual(ok, weida_nng:socket_close(Pull)),
    weida_nng_io:done(Context).

ambient() ->
    {error, Failure} = weida_nng:context_current(),
    ?assertMatch(#{kind := 'ESTATE', code := state}, Failure),
    ?assertNotEqual(<<>>, maps:get(message, Failure)).

sharing() ->
    Context = weida_nng_io:context(#{worker_threads => 1}),
    {error, Failure} = weida_nng:context_sharing(Context),
    ?assertMatch(#{kind := 'ENOTSUP'}, Failure),
    ?assertNotEqual(nomatch, string:find(maps:get(message, Failure), "reactor")),
    weida_nng_io:done(Context).

configuration() ->
    Context = weida_nng_io:context(#{max_sockets => 7, worker_threads => 2, close_budget_ms => 250}),
    ?assertEqual(7, weida_nng:context_max_sockets(Context)),
    ?assertEqual(2, weida_nng:context_worker_threads(Context)),
    ?assertEqual(250000, weida_nng:context_close_budget_us(Context)),
    ?assertEqual(0, weida_nng:context_socket_count(Context)),
    ?assertEqual(false, weida_nng:context_is_closed(Context)),
    ?assertEqual(weida_nng:constant(<<"MAX_INPROC_NAME_BYTES">>), weida_nng:context_max_inproc_name_bytes(Context)),
    weida_nng_io:done(Context).

context_defaults() ->
    {ok, Context} = weida_nng:context_new(),
    ?assertEqual(?WEIDA_NNG_DEFAULT_MAX_SOCKETS, weida_nng:context_max_sockets(Context)),
    ?assertEqual(?WEIDA_NNG_DEFAULT_CLOSE_BUDGET_MS * 1000, weida_nng:context_close_budget_us(Context)),
    ?assertEqual(1, weida_nng:context_worker_threads(Context)),
    weida_nng_io:done(Context).

owned() ->
    {ok, Context} = weida_nng:context_owned(2),
    ?assertEqual(2, weida_nng:context_worker_threads(Context)),
    ?assertEqual(?WEIDA_NNG_DEFAULT_MAX_SOCKETS, weida_nng:context_max_sockets(Context)),
    weida_nng_io:done(Context).

worker_threads() ->
    ?assertError(badarg, weida_nng:context_new(#{worker_threads => 1.5})),
    ?assertError(badarg, weida_nng:context_new(#{max_sockets => -1})),
    ?assertError(badarg, weida_nng:context_owned(two)),
    ?assertError(badarg, weida_nng:context_new([{worker_threads, 1}])).

socket_arguments() ->
    Context = weida_nng_io:context(),
    ?assertError(badarg, weida_nng:pull_socket_new(not_a_context)),
    ?assertError(badarg, weida_nng:pull_socket_new(Context, [{recv_timeout_ms, 1000}])),
    Pull = weida_nng_io:socket(pull, Context),
    % A socket is no context, and a context is no socket.
    ?assertError(badarg, weida_nng:pull_socket_new(Pull)),
    ?assertError(badarg, weida_nng:socket_recv(Context, 0)),
    ?assertError(badarg, weida_nng:raw_socket_open(Context, no_such_protocol)),
    ?assertError(badarg, weida_nng:raw_socket_open(Context, 12345)),
    weida_nng_io:done(Context).

dropped_context() ->
    Context = weida_nng_io:context(),
    ok = weida_nng:drop(Context),
    {error, Failure} = weida_nng:pull_socket_new(Context),
    ?assertMatch(#{kind := 'Closed', code := closed}, Failure),
    ?assertMatch({error, #{kind := 'Closed'}}, weida_nng:context_socket_count(Context)).

one_context() ->
    Context = weida_nng_io:context(),
    Copy = Context,
    _ = weida_nng_io:socket(pull, Copy),
    ?assertEqual(1, weida_nng:context_socket_count(Context)),
    ok = weida_nng:drop(Copy),
    ?assertMatch({error, #{kind := 'Closed'}}, weida_nng:context_socket_count(Context)).
