%% The unit tier of the shared C side of waiting (crates/beam/shared/c_src/
%% waiting.c), which every NIF of crates/beam compiles in, over weida's NIF
%% and a replier on an in-process bus: results given back to a handle
%% (keep/2), the takes they wake, the FIFO of waiters around them, and the
%% handles attached to another (attach/2). weida_core's own tests run the
%% same calls over a stand-in.
-module(weida_waiting_tests).

-include_lib("eunit/include/eunit.hrl").

weida_waiting_test_() ->
    weida_testing:tests([
        {"a result given back reaches the take already waiting", fun given_back_wakes/0},
        {"select answers ready while a result is kept, for a take only", fun ready_while_kept/0},
        {"the woken head hands the descriptor to the next waiter", fun woken_head_hands_on/0},
        {"a dropped handle keeps nothing", fun dropped_keeps_nothing/0},
        {"requests delivered as messages, and the one of a stop goes back", fun delivered/0},
        {"an attached handle is dropped with its owner, and its wait ends", fun attached_dropped/0},
        {"an attached handle is dropped when its owner is collected, and its wait ends",
            fun attached_collected/0},
        {"a replaced attachment is released and not dropped", fun attachment_replaced/0}
    ]).

given_back_wakes() ->
    #{replier := R} = P = serving(),
    {Taker, Ref} = weida_testing:spawn_async(fun() ->
        weida_core:take(weida_nif, R, fun() -> weida_nif:replier_accept(R) end, infinity)
    end),
    weida_testing:until_waiting(Taker),
    ok = weida_core:give_back(weida_nif, R, {ok, given}),
    ?assertEqual({ok, given}, weida_testing:await("the take", Ref)),
    close(P).

ready_while_kept() ->
    #{replier := R} = P = serving(),
    ok = weida_nif:keep(R, first),
    ok = weida_nif:keep(R, second),
    ?assertEqual(ready, weida_nif:select(R, make_ref(), true)),
    Ref = make_ref(),
    ?assertEqual(ok, weida_nif:select(R, Ref, false)),
    ok = weida_nif:select_cancel(R, Ref),
    ?assertEqual({ok, second}, weida_nif:take_kept(R)),
    ?assertEqual({ok, first}, weida_nif:take_kept(R)),
    ?assertEqual(none, weida_nif:take_kept(R)),
    close(P).

%% A take waits first, at the head of the replier's FIFO, an accept behind
%% it; a result given back wakes the take, and the accept, now the head,
%% gets the request that comes next.
woken_head_hands_on() ->
    #{replier := R, requester := Requester} = P = serving(),
    {Taker, TakeRef} = weida_testing:spawn_async(fun() ->
        weida_core:take(weida_nif, R, fun() -> weida_nif:replier_accept(R) end, infinity)
    end),
    weida_testing:until_waiting(Taker),
    {Acceptor, AcceptRef} = weida_testing:spawn_async(fun() ->
        {ok, Request} = weida:replier_accept(R, infinity),
        weida:incoming_request_meta(Request)
    end),
    weida_testing:until_waiting(Acceptor),
    ok = weida_core:give_back(weida_nif, R, {ok, given}),
    ?assertEqual({ok, given}, weida_testing:await("the take", TakeRef)),
    Client = weida_testing:async(fun() -> weida:requester_request(Requester, <<"hi">>, infinity) end),
    ?assertMatch({ok, #{endpoint := <<"/echo">>}}, weida_testing:await("the accept", AcceptRef)),
    weida:drop(R),
    _ = weida_testing:await("the request", Client),
    close(P).

dropped_keeps_nothing() ->
    #{replier := R} = P = serving(),
    ok = weida_nif:keep(R, kept),
    weida:drop(R),
    ?assertMatch({error, #{code := closed}}, weida_nif:keep(R, again_kept)),
    ?assertEqual(none, weida_nif:take_kept(R)),
    ?assertMatch({error, #{code := closed}}, weida_nif:select(R, make_ref(), true)),
    close(P).

%% deliver/5 sends each accepted request; a stop in the instant of an
%% accept gives that request back, and the next take gets it.
delivered() ->
    #{replier := R, requester := Requester} = P = serving(),
    Accept = fun() -> weida_nif:replier_accept(R) end,
    {ok, Pump} = weida_core:deliver(weida_nif, R, Accept, self(), accepted),
    First = weida_testing:async(fun() -> weida:requester_request(Requester, <<"one">>, infinity) end),
    {ok, Request} =
        receive
            {accepted, R, Accepted} -> Accepted
        end,
    ?assertMatch({ok, #{endpoint := <<"/echo">>}}, weida:incoming_request_meta(Request)),
    weida:drop(Request),
    ?assertMatch({error, #{code := no_reply}}, weida_testing:await("the first request", First)),
    ok = weida_core:stop(Pump),

    Self = self(),
    StopRef = make_ref(),
    Stopping = fun() ->
        case weida_nif:replier_accept(R) of
            {ok, _} = Taken ->
                self() ! {weida_stop, Self, StopRef},
                Taken;
            Other ->
                Other
        end
    end,
    {ok, Stopped} = weida_core:deliver(weida_nif, R, Stopping, Self, accepted),
    Second = weida_testing:async(fun() -> weida:requester_request(Requester, <<"two">>, infinity) end),
    receive
        {weida_stopped, StopRef} -> ok
    end,
    weida_testing:until_dead(Stopped),
    receive
        {accepted, R, Sent} -> erlang:error({sent_after_the_stop, Sent})
    after 0 -> ok
    end,
    {ok, Kept} = weida_core:take(weida_nif, R, Accept, infinity),
    weida:drop(Kept),
    ?assertMatch({error, #{code := no_reply}}, weida_testing:await("the second request", Second)),
    close(P).

%% A take waits on the replier, which is attached to a trust with another
%% trust beside it; dropping the trust drops both, and the take ends.
attached_dropped() ->
    #{replier := R} = P = serving(),
    {ok, Owner} = weida:trust_new(),
    {ok, Other} = weida:trust_new(),
    ok = weida_nif:attach(Owner, {R, Other, not_a_handle}),
    ?assertEqual({ok, {R, Other, not_a_handle}}, weida_nif:attached(Owner)),
    {Taker, Ref} = weida_testing:spawn_async(fun() ->
        weida_core:take(weida_nif, R, fun() -> weida_nif:replier_accept(R) end, infinity)
    end),
    weida_testing:until_waiting(Taker),
    weida:drop(Owner),
    ?assertMatch({error, #{code := closed}}, weida_testing:await("the take", Ref)),
    ?assertMatch({error, #{code := closed}}, weida:client_tls_new(Other)),
    ?assertEqual(none, weida_nif:attached(Owner)),
    ?assertMatch({error, #{code := closed}}, weida_nif:attach(Owner, R)),
    close(P).

%% The owner is never dropped: the process holding its only term exits, the
%% collector frees it, and its destructor drops the replier a take waits on.
attached_collected() ->
    #{replier := R} = P = serving(),
    {Taker, Ref} = weida_testing:spawn_async(fun() ->
        weida_core:take(weida_nif, R, fun() -> weida_nif:replier_accept(R) end, infinity)
    end),
    weida_testing:until_waiting(Taker),
    Owning = spawn(fun() ->
        {ok, Owner} = weida:trust_new(),
        ok = weida_nif:attach(Owner, R)
    end),
    weida_testing:until_dead(Owning),
    ?assertMatch({error, #{code := closed}}, weida_testing:await("the take", Ref)),
    ?assertMatch({error, #{code := closed}}, weida_nif:replier_accept(R)),
    close(P).

attachment_replaced() ->
    {ok, Owner} = weida:trust_new(),
    {ok, First} = weida:trust_new(),
    {ok, Second} = weida:trust_new(),
    ok = weida_nif:attach(Owner, [First]),
    ok = weida_nif:attach(Owner, [Second]),
    weida:drop(Owner),
    ?assertMatch({ok, _}, weida:client_tls_new(First)),
    ?assertMatch({error, #{code := closed}}, weida:client_tls_new(Second)),
    weida:drop(First).

%% ---- helpers ----

%% A runtime with a replier at /echo and a requester connected to it over
%% a bus of its own.
serving() ->
    Bus = <<"waiting-", (integer_to_binary(erlang:unique_integer([positive])))/binary>>,
    {ok, Runtime} = weida:runtime_owned(#{}),
    {ok, Listener} = weida:runtime_listener(Runtime),
    {ok, Binding} = weida:listener_bind_inproc(Listener, Bus),
    {ok, Replier} = weida:listener_replier(Listener, <<"/echo">>),
    {ok, Trust} = weida:trust_new(),
    {ok, Tls} = weida:client_tls_new(Trust),
    {ok, Requester} = weida:runtime_requester(Runtime, Tls),
    ok = weida:requester_connect(Requester, <<"weida+inproc://", Bus/binary, "/echo">>, infinity),
    #{
        runtime => Runtime,
        listener => Listener,
        binding => Binding,
        replier => Replier,
        requester => Requester
    }.

close(#{runtime := Runtime} = P) ->
    [weida:drop(maps:get(K, P)) || K <- [requester, replier, binding, listener]],
    ok = weida:runtime_shutdown(Runtime, infinity).
