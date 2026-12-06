%% The unit tier of weida_core: the loader rule's decision and names, and
%% the waits, takes, deliveries and served request queues over a stand-in
%% NIF (weida_core_fake): no C, no descriptors, no clock. What the shared C
%% side does under the same calls (the FIFO of waiters, keep/2 waking a
%% take) is tested over a real NIF in weida's weida_waiting_tests.
-module(weida_core_tests).

-include_lib("eunit/include/eunit.hrl").

-define(F, weida_core_fake).

weida_core_test_() ->
    weida_testing:tests([
        {"weida_native_full at the same version is chosen", fun full_at_same_version/0},
        {"weida_native_full of another version or none leaves the own library", fun own_library/0},
        {"a failing weida_native_full is not hidden", fun full_failure/0},
        {"platforms and library files are named as priv/ holds them", fun names/0},
        {"a refusal the NIF kept is what on_load returns", fun loaded/0},
        {"an attempt that answers at once never selects", fun at_once/0},
        {"a deadline that passed before the wait asks once and does not wait", fun passed_deadline/0},
        {"a wait retries once the descriptor is readable", fun retried/0},
        {"a wait on a dropped handle ends with the attempt's closed", fun dropped/0},
        {"a select failure is returned", fun select_failure/0},
        {"an op is dropped on every path", fun op_dropped/0},
        {"a take returns a result given back before asking the library", fun kept_first/0},
        {"a result given back wakes the take already waiting", fun kept_wakes/0},
        {"a delivery sends every item and then the end", fun delivered/0},
        {"a result taken in the instant of a stop goes back to the next take", fun stopped/0},
        {"a delivery waiting is stopped and sends nothing more", fun stopped_waiting/0},
        {"a delivery ends when its receiver exits", fun receiver_exits/0},
        {"a delivery whose handle is dropped before its select ends as its attempt classifies it",
            fun dropped_before_select/0},
        {"a delivery that cannot select while its attempt has nothing ends with the select failure",
            fun select_failure_delivered/0},
        {"a served queue's requests reach the answering process, then its end", fun served/0},
        {"an answering process that exits refuses what it held and what comes, its exit the cause",
            fun answerer_exits/0},
        {"an answering process gone before the first request refuses it", fun answerer_gone/0}
    ]).

full_at_same_version() ->
    ?assertEqual(
        <<"/full">>,
        weida_core_loader:choose(<<"1.0">>, {<<"1.0">>, fun() -> <<"/full">> end}, <<"/own">>)
    ).

own_library() ->
    Never = fun() -> erlang:error(asked) end,
    ?assertEqual(<<"/own">>, weida_core_loader:choose(<<"1.0">>, {<<"1.1">>, Never}, <<"/own">>)),
    ?assertEqual(<<"/own">>, weida_core_loader:choose(<<"1.0">>, absent, <<"/own">>)).

full_failure() ->
    ?assertError(
        no_natives,
        weida_core_loader:choose(
            <<"1.0">>, {<<"1.0">>, fun() -> erlang:error(no_natives) end}, <<"/own">>
        )
    ).

names() ->
    ?assertEqual("linux-amd64", weida_core_loader:platform({unix, linux}, "x86_64-pc-linux-gnu")),
    ?assertEqual(
        "linux-arm64", weida_core_loader:platform({unix, linux}, "aarch64-unknown-linux-gnu")
    ),
    ?assertEqual(
        "darwin-arm64", weida_core_loader:platform({unix, darwin}, "aarch64-apple-darwin24.6.0")
    ),
    ?assertEqual("libweida_mqtt.so", weida_core_loader:library_file({unix, linux}, "weida_mqtt")),
    ?assertEqual(
        "libweida_full.dylib", weida_core_loader:library_file({unix, darwin}, "weida_full")
    ).

loaded() ->
    ?assertEqual(ok, weida_core_loader:loaded(ok, fun() -> undefined end)),
    % The failures are logged as well; nothing needs to see that here.
    #{level := Level} = logger:get_primary_config(),
    logger:set_primary_config(level, none),
    try
        ?assertEqual(
            {error, {weida_library, <<"reports version 2, but this program expects 1">>}},
            weida_core_loader:loaded(ok, fun() -> <<"reports version 2, but this program expects 1">> end)
        ),
        ?assertEqual(
            {error, {load_failed, "x"}}, weida_core_loader:loaded({error, {load_failed, "x"}}, undefined)
        )
    after
        logger:set_primary_config(level, Level)
    end.

at_once() ->
    H = ?F:new(),
    ?assertEqual({ok, 1}, weida_core:wait(?F, H, fun() -> {ok, 1} end, infinity)),
    ?assertEqual(0, ?F:waiters(H)).

passed_deadline() ->
    H = ?F:new(),
    Answers = counter([again, {ok, asked_twice}]),
    ?assertEqual({error, timeout}, weida_core:wait(?F, H, Answers, 0)),
    ?assertEqual(0, ?F:waiters(H)).

retried() ->
    H = ?F:new(),
    Answers = counter([again, again, {ok, done}]),
    Ref = weida_testing:async(fun() -> weida_core:wait(?F, H, Answers, infinity) end),
    until_waiter(H),
    ok = ?F:fire(H),
    until_waiter(H),
    ok = ?F:fire(H),
    ?assertEqual({ok, done}, weida_testing:await("the wait", Ref)),
    ?assertEqual(0, ?F:waiters(H)).

dropped() ->
    H = ?F:new(),
    Attempt = fun() ->
        case ?F:dropped(H) of
            true -> {error, #{code => closed}};
            false -> again
        end
    end,
    Ref = weida_testing:async(fun() -> weida_core:wait(?F, H, Attempt, infinity) end),
    until_waiter(H),
    ok = ?F:drop(H),
    ?assertEqual({error, #{code => closed}}, weida_testing:await("the wait", Ref)).

select_failure() ->
    H = ?F:new(),
    ok = ?F:drop(H),
    ?assertMatch(
        {error, #{code := closed}}, weida_core:wait(?F, H, fun() -> again end, infinity)
    ).

op_dropped() ->
    Op = ?F:new(),
    ?assertEqual({ok, 3}, weida_core:op(?F, {ok, Op}, fun(O) when O =:= Op -> {ok, 3} end, infinity)),
    ?assert(?F:dropped(Op)),
    Raising = ?F:new(),
    ?assertError(boom, weida_core:op(?F, {ok, Raising}, fun(_) -> erlang:error(boom) end, infinity)),
    ?assert(?F:dropped(Raising)),
    ?assertEqual({error, x}, weida_core:op(?F, {error, x}, fun(_) -> erlang:error(called) end, 0)).

kept_first() ->
    H = ?F:new(),
    ok = weida_core:give_back(?F, H, {ok, kept}),
    ?assertEqual(
        {ok, kept}, weida_core:take(?F, H, fun() -> erlang:error(asked_the_library) end, infinity)
    ),
    ?assertEqual([], ?F:kept(H)).

kept_wakes() ->
    H = ?F:new(),
    Ref = weida_testing:async(fun() -> weida_core:take(?F, H, fun() -> again end, infinity) end),
    until_waiter(H),
    ok = weida_core:give_back(?F, H, {ok, given}),
    ?assertEqual({ok, given}, weida_testing:await("the take", Ref)).

delivered() ->
    H = ?F:new(),
    Items = counter([{ok, 1}, again, {ok, 2}, eof]),
    {ok, Pump} = weida_core:deliver(?F, H, Items, self(), item),
    ?assertEqual({ok, 1}, receive_item(H)),
    until_waiter(H),
    ok = ?F:fire(H),
    ?assertEqual({ok, 2}, receive_item(H)),
    ?assertEqual(eof, receive_item(H)),
    weida_testing:until_dead(Pump).

stopped() ->
    H = ?F:new(),
    Self = self(),
    StopRef = make_ref(),
    % The stop reaches the delivery in the instant its take succeeds.
    Taken = fun() ->
        self() ! {weida_stop, Self, StopRef},
        {ok, taken}
    end,
    {ok, Pump} = weida_core:deliver(?F, H, Taken, Self, item),
    receive
        {weida_stopped, StopRef} -> ok
    end,
    weida_testing:until_dead(Pump),
    receive
        {item, H, Sent} -> erlang:error({sent_after_the_stop, Sent})
    after 0 -> ok
    end,
    ?assertEqual({ok, taken}, weida_core:take(?F, H, fun() -> again end, 0)).

stopped_waiting() ->
    H = ?F:new(),
    {ok, Pump} = weida_core:deliver(?F, H, fun() -> again end, self(), item),
    until_waiter(H),
    ?assertEqual(ok, weida_core:stop(Pump)),
    weida_testing:until_dead(Pump),
    ?assertEqual(0, ?F:waiters(H)),
    ?assertEqual(ok, weida_core:stop(Pump)).

receiver_exits() ->
    H = ?F:new(),
    Receiver = spawn(fun() ->
        receive
            stop -> ok
        end
    end),
    {ok, Pump} = weida_core:deliver(?F, H, fun() -> again end, Receiver, item),
    until_waiter(H),
    Receiver ! stop,
    weida_testing:until_dead(Pump),
    ?assertEqual(0, ?F:waiters(H)).

dropped_before_select() ->
    H = ?F:new(),
    % The application's attempt, which classifies what its NIF answers; the
    % handle is dropped in the instant after the attempt found nothing and
    % before the delivery selects, so the select fails with the NIF's own,
    % unclassified failure.
    Attempt = fun() ->
        case ?F:dropped(H) of
            true ->
                {error, #{kind => 'Closed', code => closed, message => <<"closed">>}};
            false ->
                ok = ?F:drop(H),
                again
        end
    end,
    {ok, Pump} = weida_core:deliver(?F, H, Attempt, self(), item),
    ?assertEqual(
        {error, #{kind => 'Closed', code => closed, message => <<"closed">>}}, receive_item(H)
    ),
    weida_testing:until_dead(Pump),
    receive
        {item, H, More} -> erlang:error({sent_after_the_end, More})
    after 0 -> ok
    end.

select_failure_delivered() ->
    % A select that fails while the attempt still has nothing: the failure
    % as select/3 returned it ends the delivery.
    H = ?F:new(),
    ok = ?F:drop(H),
    {ok, Pump} = weida_core:deliver(?F, H, fun() -> again end, self(), item),
    ?assertEqual({error, #{code => closed, message => <<"closed">>}}, receive_item(H)),
    weida_testing:until_dead(Pump).

served() ->
    H = ?F:new(),
    Self = self(),
    Requests = counter([{ok, r1}, again, {ok, r2}, eof]),
    ok = weida_core:serve(?F, H, Requests, Self, asked, fun(R) -> Self ! {refused, R} end),
    ?assertEqual({ok, r1}, receive_tagged(asked, H)),
    until_waiter(H),
    ok = ?F:fire(H),
    ?assertEqual({ok, r2}, receive_tagged(asked, H)),
    ?assertEqual(eof, receive_tagged(asked, H)),
    ?assertEqual(none, weida_core:cause(?F, H)),
    receive
        {refused, R} -> erlang:error({refused_while_served, R})
    after 0 -> ok
    end.

answerer_exits() ->
    H = ?F:new(),
    Self = self(),
    Requests = counter([{ok, r1}, again, {ok, r2}, eof]),
    Answerer = spawn(fun() ->
        receive
            {asked, H, {ok, r1}} -> exit(locked)
        end
    end),
    ok = weida_core:serve(?F, H, Requests, Answerer, asked, fun(R) -> Self ! {refused, R} end),
    ?assertEqual(r1, receive_refused()),
    % The cause is noted before the refusal it explains.
    ?assertEqual({ok, locked}, weida_core:cause(?F, H)),
    until_waiter(H),
    ok = ?F:fire(H),
    ?assertEqual(r2, receive_refused()),
    % Dropped, the queue keeps no cause.
    ok = ?F:drop(H),
    ?assertEqual(none, weida_core:cause(?F, H)).

answerer_gone() ->
    H = ?F:new(),
    Self = self(),
    Gone = spawn(fun() -> ok end),
    weida_testing:until_dead(Gone),
    ok = weida_core:serve(?F, H, counter([{ok, r1}, eof]), Gone, asked, fun(R) -> Self ! {refused, R} end),
    ?assertEqual(r1, receive_refused()),
    ?assertEqual({ok, noproc}, weida_core:cause(?F, H)).

%% ---- helpers ----

%% An attempt answering Answers one after another.
counter(Answers) ->
    Table = ets:new(answers, [public]),
    ets:insert(Table, {next, Answers}),
    fun() ->
        [{next, [Answer | Rest]}] = ets:lookup(Table, next),
        ets:insert(Table, {next, Rest}),
        Answer
    end.

receive_item(H) ->
    receive_tagged(item, H).

receive_tagged(Tag, H) ->
    receive
        {Tag, H, Result} -> Result
    end.

receive_refused() ->
    receive
        {refused, R} -> R
    end.

%% Until a process waits on H: it selected, so a fire/1 or a keep reaches it.
until_waiter(H) ->
    case ?F:waiters(H) of
        0 ->
            erlang:yield(),
            until_waiter(H);
        _ ->
            ok
    end.
