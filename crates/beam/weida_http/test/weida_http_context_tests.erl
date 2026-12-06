%% The context, the handles, and what every waiting function refuses before
%% it starts anything; no socket is opened. The Python package's
%% tests/unit/test_surfaces.py for what has an Erlang meaning
%% (docs/libraries/http-beam.md section 4: one surface, every waiting
%% function with a trailing timeout), as the JVM package's ContextTest. The
%% unit tier.
-module(weida_http_context_tests).

-include_lib("eunit/include/eunit.hrl").

context_test_() ->
    weida_testing:tests([
        {"every function that waits takes a trailing timeout", fun trailing_timeouts/0},
        {"the ambient reactor is absent", fun ambient_reactor/0},
        {"a context owns a reactor, and its term is the reactor's", fun owned_and_shared/0},
        {"the worker threads are at least one", fun worker_threads/0},
        {"a client and a server can share one context", fun shared_context/0},
        {"a server nobody bound closes at once", fun unbound_server_closes/0},
        {"a dropped handle refuses with Closed, and dropping twice is fine", fun dropped_handle/0},
        {"a dropped client refuses a request with Closed", fun dropped_client/0},
        {"a handle of another kind is badarg", fun another_kind/0}
    ]).

%% The waiting functions: each takes Timeout last.
waiting() ->
    H = make_ref(),
    [
        fun(T) -> weida_http:client_request(H, <<"GET">>, <<"http://a/">>, T) end,
        fun(T) -> weida_http:client_request(H, <<"GET">>, <<"http://a/">>, undefined, undefined, T) end,
        fun(T) -> weida_http:client_open(H, <<"PUT">>, <<"http://a/">>, T) end,
        fun(T) -> weida_http:client_open(H, <<"PUT">>, <<"http://a/">>, undefined, T) end,
        fun(T) -> weida_http:open_request_write(H, <<"x">>, T) end,
        fun(T) -> weida_http:open_request_finish(H, T) end,
        fun(T) -> weida_http:open_request_finish_with_trailers(H, [], T) end,
        fun(T) -> weida_http:body_reader_chunk(H, T) end,
        fun(T) -> weida_http:body_reader_collect(H, 10, T) end,
        fun(T) -> weida_http:server_bind_tcp(H, <<"127.0.0.1:0">>, T) end,
        fun(T) -> weida_http:server_bind_tls(H, <<"127.0.0.1:0">>, #{identity => {<<>>, <<>>}}, T) end,
        fun(T) -> weida_http:server_bind_quic(H, <<"127.0.0.1:0">>, #{identity => {<<>>, <<>>}}, T) end,
        fun(T) -> weida_http:server_accept(H, T) end,
        fun(T) -> weida_http:server_close(H, T) end,
        fun(T) -> weida_http:responder_respond(H, 200, undefined, T) end,
        fun(T) -> weida_http:responder_respond_bytes(H, 200, undefined, undefined, T) end,
        fun(T) -> weida_http:body_writer_write(H, <<"x">>, T) end,
        fun(T) -> weida_http:body_writer_finish(H, T) end,
        fun(T) -> weida_http:body_writer_finish_with_trailers(H, [], T) end
    ].

trailing_timeouts() ->
    % A negative, a float or an atom other than infinity is a caller's
    % mistake, refused before anything starts (these handles are no
    % handles, so a valid timeout gets as far as the NIF's own badarg).
    [?assertError(badarg, Wait(Bad)) || Wait <- waiting(), Bad <- [-1, 1.5, forever, 0, infinity]],
    ?assertEqual(19, length(waiting())).

ambient_reactor() ->
    % libweida_http owns its reactor and joins no ambient one.
    {error, Failure} = weida_http:context_current(),
    ?assertMatch(#{kind := 'Runtime', code := runtime}, Failure),
    ?assertNotEqual(<<>>, maps:get(message, Failure)).

owned_and_shared() ->
    {ok, Context} = weida_http:context_owned(1),
    {ok, Default} = weida_http:context_new(),
    weida_http:drop(Default),
    % A context term is the reactor: a copy of it is the same context, and
    % dropping either drops it.
    Second = Context,
    ok = weida_http:drop(Second),
    ?assertMatch({error, #{kind := 'Closed'}}, weida_http:client_new(Context, #{})).

worker_threads() ->
    ?assertError(badarg, weida_http:context_owned(0)),
    ?assertError(badarg, weida_http:context_owned(-1)),
    ?assertError(badarg, weida_http:context_owned(1.5)),
    ?assertError(badarg, weida_http:context_owned(two)).

shared_context() ->
    {ok, Context} = weida_http:context_owned(1),
    {ok, Client} = weida_http:client_new(Context, #{}),
    {ok, Server} = weida_http:server_new(Context, #{}),
    % Both hold the reactor: dropping the context first is fine.
    ok = weida_http:drop(Context),
    ?assertMatch({error, #{kind := 'InvalidUrl'}}, weida_http:client_request(Client, <<"GET">>, <<"ftp://x/">>, infinity)),
    ?assertEqual(ok, weida_http:server_close(Server, infinity)),
    [weida_http:drop(H) || H <- [Client, Server]].

unbound_server_closes() ->
    {ok, Server} = weida_http:server_new(),
    ?assertEqual(ok, weida_http:server_close(Server, infinity)),
    weida_http:drop(Server).

dropped_handle() ->
    {ok, Server} = weida_http:server_new(),
    ok = weida_http:drop(Server),
    ok = weida_http:drop(Server),
    ?assertMatch({error, #{kind := 'Closed', code := closed}}, weida_http:server_accept(Server, 0)),
    ?assertMatch({error, #{kind := 'Closed'}}, weida_http:server_close(Server, infinity)).

dropped_client() ->
    {ok, Client} = weida_http:client_new(),
    ok = weida_http:drop(Client),
    ?assertMatch(
        {error, #{kind := 'Closed'}},
        weida_http:client_request(Client, <<"GET">>, <<"http://127.0.0.1:1/">>, infinity)
    ).

another_kind() ->
    {ok, Client} = weida_http:client_new(),
    ?assertError(badarg, weida_http:server_accept(Client, 0)),
    ?assertError(badarg, weida_http:body_reader_chunk(Client, 0)),
    ?assertError(badarg, weida_http:drop(not_a_handle)),
    weida_http:drop(Client).
