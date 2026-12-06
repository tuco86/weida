%% `nng_ctx` from Erlang: several transactions over one socket, at once.
%% "Several requests can be processed in parallel over one socket" is what a
%% context is for: two contexts each hold their own transaction, and each
%% reply finds the context that asked for it. The Python package's
%% tests/integration/test_contexts.py and test_sync.py's two transactions,
%% as the JVM package's ContextsTest.
-module(weida_nng_contexts_io_tests).

-include_lib("eunit/include/eunit.hrl").

contexts_test_() ->
    weida_testing:tests([
        {"two contexts have two requests outstanding at once", fun overlapping/0},
        {"a context that answers out of turn is refused and its neighbour is not", fun per_context_state/0},
        {"a survey context carries its own deadline", fun two_deadlines/0},
        {"a respondent answers on the context that received", fun respond/0},
        {"two processes run two transactions on one socket, a context each", fun two_processes/0},
        {"the implicit context is the one the socket's own send and recv use", fun implicit/0}
    ]).

pair(Context) ->
    Server = weida_nng_io:socket(rep, Context),
    Client = weida_nng_io:socket(req, Context),
    weida_nng_io:connected(Server, Client, <<"tcp://127.0.0.1:0">>),
    {Server, Client}.

ctx(Socket) ->
    {ok, Ctx} = weida_nng:socket_context(Socket),
    weida_nng_io:held(Ctx).

received(Ctx, What) ->
    {ok, Body} = weida_testing:within(What, fun() -> weida_nng:ctx_recv(Ctx, infinity) end),
    Body.

overlapping() ->
    Context = weida_nng_io:context(),
    {Server, Client} = pair(Context),
    First = ctx(Client),
    Second = ctx(Client),
    ?assertNotEqual(weida_nng:ctx_id(First), weida_nng:ctx_id(Second)),
    % Both requests go out before either is answered, which is the point:
    % with one context the second send would cancel the first.
    ok = weida_nng:ctx_send(First, <<"first">>, infinity),
    ok = weida_nng:ctx_send(Second, <<"second">>, infinity),
    % The replier answers them in the order they arrive, on two contexts of
    % its own, so the answers may come back in either order.
    Answered = maps:from_list([
        begin
            Transaction = ctx(Server),
            {received(Transaction, "a request"), Transaction}
        end
     || _ <- [1, 2]
    ]),
    maps:foreach(fun(Body, T) -> ok = weida_nng:ctx_send(T, <<"re:", Body/binary>>, infinity) end, Answered),
    ?assertEqual(<<"re:first">>, received(First, "the first reply")),
    ?assertEqual(<<"re:second">>, received(Second, "the second reply")),
    {ok, _} = weida_nng_io:shutdown(Context).

per_context_state() ->
    Context = weida_nng_io:context(),
    {Server, Client} = pair(Context),
    Idle = ctx(Server),
    ?assertMatch({error, #{kind := 'ESTATE'}}, weida_nng:ctx_send(Idle, <<"nobody asked">>, infinity)),
    % The refusal was this context's, not the socket's.
    Working = ctx(Server),
    Asking = ctx(Client),
    ok = weida_nng:ctx_send(Asking, <<"ping">>, infinity),
    ?assertEqual(<<"ping">>, received(Working, "the request")),
    ok = weida_nng:ctx_send(Working, <<"pong">>, infinity),
    ?assertEqual(<<"pong">>, received(Asking, "the reply")),
    {ok, _} = weida_nng_io:shutdown(Context).

surveyed(Context) ->
    Surveyor = weida_nng_io:socket(surveyor, Context, #{survey_time_ms => 2000}),
    Respondent = weida_nng_io:socket(respondent, Context),
    weida_nng_io:connected(Surveyor, Respondent, <<"tcp://127.0.0.1:0">>),
    {Surveyor, Respondent}.

two_deadlines() ->
    Context = weida_nng_io:context(),
    {Surveyor, Respondent} = surveyed(Context),
    Early = ctx(Surveyor),
    ok = weida_nng:ctx_send(Early, <<"early">>, infinity),
    ?assertEqual(<<"early">>, weida_nng_io:received(Respondent, "the early survey")),
    ok = weida_nng:socket_send(Respondent, <<"here">>, infinity),
    ?assertEqual(<<"here">>, received(Early, "the answer")),
    % A second survey is a second deadline, started now.
    Late = ctx(Surveyor),
    ok = weida_nng:ctx_send(Late, <<"late">>, infinity),
    ?assertEqual(<<"late">>, weida_nng_io:received(Respondent, "the late survey")),
    ?assertMatch({error, #{kind := 'ETIMEDOUT', code := timedout}}, weida_nng:ctx_recv(Late, infinity)),
    {ok, _} = weida_nng_io:shutdown(Context).

respond() ->
    Context = weida_nng_io:context(),
    {Surveyor, Respondent} = surveyed(Context),
    ok = weida_nng:socket_send(Surveyor, <<"question">>, infinity),
    Answering = ctx(Respondent),
    ?assertEqual(<<"question">>, received(Answering, "the survey")),
    ok = weida_nng:ctx_send(Answering, <<"answer">>, infinity),
    ?assertEqual(<<"answer">>, weida_nng_io:received(Surveyor, "the answer")),
    {ok, _} = weida_nng_io:shutdown(Context).

two_processes() ->
    Context = weida_nng_io:context(),
    {Server, Client} = pair(Context),
    Answering = [
        weida_testing:async(fun() ->
            T = ctx(Server),
            {ok, Body} = weida_nng:ctx_recv(T, infinity),
            weida_nng:ctx_send(T, <<"re:", Body/binary>>, infinity)
        end)
     || _ <- [1, 2]
    ],
    Asking = [
        weida_testing:async(fun() ->
            T = ctx(Client),
            ok = weida_nng:ctx_send(T, Question, infinity),
            weida_nng:ctx_recv(T, infinity)
        end)
     || Question <- [<<"one">>, <<"two">>]
    ],
    Replies = [weida_testing:await("a transaction", Ref) || Ref <- Asking],
    [ok = weida_testing:await("an answer", Ref) || Ref <- Answering],
    ?assertEqual([{ok, <<"re:one">>}, {ok, <<"re:two">>}], lists:sort(Replies)),
    {ok, _} = weida_nng_io:shutdown(Context).

implicit() ->
    Context = weida_nng_io:context(),
    {Server, Client} = pair(Context),
    {ok, Own} = weida_nng:socket_implicit_context(Client),
    weida_nng_io:held(Own),
    % A request the socket sent is the implicit context's: its reply is
    % received there.
    ok = weida_nng:socket_send(Client, <<"through the socket">>, infinity),
    ?assertEqual(<<"through the socket">>, weida_nng_io:received(Server, "the request")),
    ok = weida_nng:socket_send(Server, <<"to the implicit context">>, infinity),
    ?assertEqual(<<"to the implicit context">>, received(Own, "the reply")),
    {ok, _} = weida_nng_io:shutdown(Context).
