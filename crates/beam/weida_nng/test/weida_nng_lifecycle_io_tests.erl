%% How things end: a context's shutdown and the sockets it reports, a handle
%% dropped under a wait, a socket's protocol, and the handles that outlive
%% the one they were made from. The Python package's
%% tests/integration/test_lifecycle.py, as the JVM package's LifecycleTest.
-module(weida_nng_lifecycle_io_tests).

-include_lib("eunit/include/eunit.hrl").

lifecycle_test_() ->
    weida_testing:tests([
        {"a shutdown reports the sockets still open and consumes the context", fun shutdown/0},
        {"a shutdown with every socket dropped reports none", fun shutdown_none/0},
        {"a context dropped first does not end the sockets made from it", fun dropped_first/0},
        {"a closed socket says so on every call that waits", fun closed_socket/0},
        {"a dropped handle is closed and not undefined", fun dropped_handle/0},
        {"a drop ends the wait of another process with closed", fun drop_ends_wait/0},
        {"the protocol names", fun protocol_names/0},
        {"a context of a socket is named and counted", fun contexts_named/0},
        {"the counters the library keeps start at zero", fun counters/0},
        {"a receive on a context that gave up leaves it usable", fun context_gave_up/0},
        {"the readings of the protocols are the options in force", fun readings/0}
    ]).

shutdown() ->
    Context = weida_nng_io:context(#{close_budget_ms => 50}),
    Held = weida_nng_io:socket(pull, Context),
    ?assertEqual(1, weida_nng:context_socket_count(Context)),
    ?assertEqual(false, weida_nng:context_is_closed(Context)),
    ?assertEqual({ok, 1}, weida_nng:context_shutdown(Context, infinity), "the open socket outlived the budget"),
    % The shutdown consumed the context (R6): every later call is Closed.
    ?assertMatch({error, #{kind := 'Closed'}}, weida_nng:context_shutdown(Context, infinity)),
    ?assertMatch({error, #{kind := 'Closed'}}, weida_nng:context_is_closed(Context)),
    ?assertMatch({error, #{kind := 'Closed'}}, weida_nng:push_socket_new(Context)),
    ?assertEqual(pull, weida_nng:socket_protocol(Held), "the socket made before is still usable").

shutdown_none() ->
    Context = weida_nng_io:context(),
    Socket = weida_nng_io:socket(pull, Context),
    ok = weida_nng:drop(Socket),
    ?assertEqual(0, weida_nng:context_socket_count(Context)),
    ?assertEqual({ok, 0}, weida_nng:context_shutdown(Context, infinity)).

dropped_first() ->
    Context = weida_nng_io:context(),
    Server = weida_nng_io:socket(rep, Context),
    Client = weida_nng_io:socket(req, Context),
    weida_nng_io:connected(Server, Client, <<"tcp://127.0.0.1:0">>),
    ok = weida_nng:drop(Context),
    ok = weida_nng:socket_send(Client, <<"still here">>, infinity),
    ?assertEqual(<<"still here">>, weida_nng_io:received(Server, "the request")),
    weida_nng:drop(Server),
    weida_nng:drop(Client).

closed_socket() ->
    Context = weida_nng_io:context(),
    Socket = weida_nng_io:socket(pair0, Context),
    ok = weida_nng:socket_close(Socket),
    ?assertMatch({error, #{kind := 'ECLOSED'}}, weida_nng:socket_recv(Socket, infinity)),
    ?assertMatch({error, #{kind := 'ECLOSED'}}, weida_nng:socket_send(Socket, <<"to nobody">>, infinity)),
    {ok, _} = weida_nng_io:shutdown(Context).

dropped_handle() ->
    Context = weida_nng_io:context(),
    Socket = weida_nng_io:socket(pull, Context),
    ok = weida_nng:drop(Socket),
    ?assertMatch({error, #{kind := 'Closed', code := closed}}, weida_nng:socket_pipe_count(Socket)),
    ?assertMatch({error, #{kind := 'Closed'}}, weida_nng:socket_recv(Socket, infinity)),
    ?assertEqual(ok, weida_nng:drop(Socket), "dropping twice does nothing"),
    {ok, _} = weida_nng_io:shutdown(Context).

drop_ends_wait() ->
    Context = weida_nng_io:context(),
    Socket = weida_nng_io:socket(pull, Context),
    {Waiting, Ref} = weida_testing:spawn_async(fun() -> weida_nng:socket_recv(Socket, infinity) end),
    weida_testing:until_waiting(Waiting),
    ok = weida_nng:drop(Socket),
    ?assertMatch({error, #{kind := 'Closed'}}, weida_testing:await("the blocked receive to end", Ref)),
    {ok, _} = weida_nng_io:shutdown(Context).

protocol_names() ->
    Context = weida_nng_io:context(),
    [
        begin
            Socket = weida_nng_io:socket(Protocol, Context),
            ?assertEqual(Protocol, weida_nng:socket_protocol(Socket)),
            ok = weida_nng:socket_close(Socket)
        end
     || Protocol <- [req, rep, push, pull, pub, sub, pair0, pair1, surveyor, respondent, bus]
    ],
    {ok, _} = weida_nng_io:shutdown(Context).

contexts_named() ->
    Context = weida_nng_io:context(),
    Client = weida_nng_io:socket(req, Context),
    {ok, First} = weida_nng:socket_context(Client),
    {ok, Second} = weida_nng:socket_context(Client),
    [weida_nng_io:held(C) || C <- [First, Second]],
    ?assertNotEqual(weida_nng:ctx_id(First), weida_nng:ctx_id(Second)),
    [
        begin
            {ok, Ctx} = weida_nng:socket_context(weida_nng_io:socket(Protocol, Context)),
            weida_nng_io:held(Ctx),
            ?assert(is_integer(weida_nng:ctx_id(Ctx)))
        end
     || Protocol <- [rep, surveyor, respondent]
    ],
    ok = weida_nng:drop(First),
    ?assertMatch({error, #{kind := 'Closed'}}, weida_nng:ctx_id(First)),
    {ok, _} = weida_nng_io:shutdown(Context).

counters() ->
    Context = weida_nng_io:context(),
    [
        begin
            Socket = weida_nng_io:socket(Protocol, Context),
            ?assertEqual(0, Counter(Socket), Protocol),
            ok = weida_nng:socket_close(Socket)
        end
     || {Protocol, Counter} <- [
            {rep, fun weida_nng:socket_dropped/1},
            {respondent, fun weida_nng:socket_dropped/1},
            {surveyor, fun weida_nng:surveyor_socket_discarded_late/1},
            {pair1, fun weida_nng:pair1_socket_dropped_over_ttl/1},
            {sub, fun weida_nng:sub_socket_discarded/1}
        ]
    ],
    {ok, _} = weida_nng_io:shutdown(Context).

context_gave_up() ->
    Context = weida_nng_io:context(),
    Server = weida_nng_io:socket(rep, Context),
    Client = weida_nng_io:socket(req, Context),
    weida_nng_io:connected(Server, Client, <<"tcp://127.0.0.1:0">>),
    {ok, Receiving} = weida_nng:socket_context(Server),
    weida_nng_io:held(Receiving),
    ?assertMatch({error, #{kind := 'ETIMEDOUT', code := again}}, weida_nng:ctx_recv(Receiving, 50)),
    {ok, Asking} = weida_nng:socket_context(Client),
    weida_nng_io:held(Asking),
    ok = weida_nng:ctx_send(Asking, <<"after the deadline">>, infinity),
    ?assertEqual({ok, <<"after the deadline">>}, weida_nng:ctx_recv(Receiving, infinity)),
    ok = weida_nng:ctx_send(Receiving, <<"answered">>, infinity),
    ?assertEqual({ok, <<"answered">>}, weida_nng:ctx_recv(Asking, infinity)),
    {ok, _} = weida_nng_io:shutdown(Context).

readings() ->
    Context = weida_nng_io:context(),
    Req = weida_nng_io:socket(req, Context, #{resend_time_ms => 7000}),
    ?assertEqual(7000000, weida_nng:req_socket_resend_time_us(Req)),
    Surveyor = weida_nng_io:socket(surveyor, Context, #{survey_time_ms => 500}),
    ?assertEqual(500000, weida_nng:surveyor_socket_survey_time_us(Surveyor)),
    Pair = weida_nng_io:socket(pair1, Context, #{max_ttl => 4}),
    ?assertEqual(4, weida_nng:pair1_socket_max_ttl(Pair)),
    % And the options a socket runs under, read back whole.
    ?assertMatch({ok, #{max_ttl := 4, resend_time_us := _}}, weida_nng:socket_options(Pair)),
    ?assertError(badarg, weida_nng:req_socket_resend_time_us(Pair)),
    {ok, _} = weida_nng_io:shutdown(Context).
