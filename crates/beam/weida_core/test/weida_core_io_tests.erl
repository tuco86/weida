%% The integration tier of weida_core: the timeouts, on a real clock, over
%% the stand-in NIF (weida_core_fake). A wait that times out leaves the
%% handle's queue; an outcome of the instant of the timeout wins over it.
-module(weida_core_io_tests).

-include_lib("eunit/include/eunit.hrl").

-define(F, weida_core_fake).

weida_core_io_test_() ->
    weida_testing:tests([
        {"a wait past its timeout is {error, timeout} and leaves the queue", fun timed_out/0},
        {"an outcome of the instant of the timeout wins over it", fun outcome_at_timeout/0},
        {"an op past its timeout is dropped", fun op_timed_out/0}
    ]).

timed_out() ->
    H = ?F:new(),
    ?assertEqual({error, timeout}, weida_core:wait(?F, H, fun() -> again end, 20)),
    ?assertEqual(0, ?F:waiters(H)).

outcome_at_timeout() ->
    H = ?F:new(),
    Attempts = counters:new(1, []),
    Attempt = fun() ->
        counters:add(Attempts, 1, 1),
        case counters:get(Attempts, 1) of
            1 -> again;
            _ -> {ok, arrived}
        end
    end,
    ?assertEqual({ok, arrived}, weida_core:wait(?F, H, Attempt, 20)),
    ?assertEqual(2, counters:get(Attempts, 1)).

op_timed_out() ->
    Op = ?F:new(),
    ?assertEqual({error, timeout}, weida_core:op(?F, {ok, Op}, fun(_) -> again end, 20)),
    ?assert(?F:dropped(Op)).
