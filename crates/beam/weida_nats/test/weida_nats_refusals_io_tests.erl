%% What the server refuses after the call returned: the connection's
%% refusals, the refusal that ends a subscription, and what a full queue
%% drops. The Python package's tests/integration/test_refusals.py, the JVM
%% package's RefusalsTest.
%%
%% Publishing succeeds when the operation was queued for the driver, and
%% nothing more, so an -ERR that leaves the connection alone arrives later and
%% elsewhere: on a reader made by connection_refusals/1, and on the
%% subscription it ended.
-module(weida_nats_refusals_io_tests).

-include_lib("eunit/include/eunit.hrl").

-define(S, weida_nats_server).
-define(PUBLISH_DENIED, <<"-ERR 'Permissions Violation for Publish to \"secret.x\"'\r\n">>).
-define(SUBSCRIBE_DENIED,
    <<"-ERR 'Permissions Violation for Subscription to \"secret.>\" (sid \"1\")'\r\n">>
).

refusals_test_() ->
    weida_testing:tests([
        {"a refused publish arrives on the reader", fun refused_publish/0},
        {"an invalid subject names no subject", fun invalid_subject/0},
        {"the subscription limit is its own kind", fun subscription_limit/0},
        {"the reader ends with the connection", fun ends_with_connection/0},
        {"the reader waits with a timeout and ends with the connection", fun reader_waits/0},
        {"refusals arrive as messages", fun delivered/0},
        {"a refusal that ends a subscription is on the subscription", fun ends_subscription/0},
        {"a reader that falls behind counts what it lost", fun falls_behind/0},
        {"a full queue drops a copy and counts it", fun full_queue/0}
    ]).

connected(Server, Options) ->
    {ok, C} = weida_nats:connect(<<"127.0.0.1">>, ?S:port(Server), Options, infinity),
    C.

refusals(C) ->
    {ok, R} = weida_nats:connection_refusals(C),
    R.

close(C) -> ok = weida_nats:connection_close(C, infinity).

refused_publish() ->
    S = ?S:start(),
    C = connected(S, #{}),
    R = refusals(C),
    ?assertMatch({error, #{kind := 'RequestTimeout', code := again}}, weida_nats:refusals_next(R, 0)),
    ok = weida_nats:connection_publish(C, <<"secret.x">>, <<"nope">>, infinity),
    ok = ?S:send(S, ?PUBLISH_DENIED),
    {ok, Refusal} = weida_nats:refusals_next(R, infinity),
    ?assertMatch(#{kind := permission_violation, subject := <<"secret.x">>}, Refusal),
    ?assertMatch(<<"Permissions Violation for Publish", _/binary>>, maps:get(reason, Refusal)),
    % The connection is left alone: nothing ended.
    ?assertMatch({ok, #{is_usable := true}}, weida_nats:connection_state(C)),
    close(C),
    ?S:close(S).

invalid_subject() ->
    S = ?S:start(),
    C = connected(S, #{}),
    R = refusals(C),
    ok = ?S:send(S, <<"-ERR 'Invalid Subject'\r\n">>),
    ?assertMatch({ok, #{kind := invalid_subject, subject := undefined}}, weida_nats:refusals_next(R, infinity)),
    close(C),
    ?S:close(S).

subscription_limit() ->
    S = ?S:start(),
    C = connected(S, #{}),
    R = refusals(C),
    ok = ?S:send(S, <<"-ERR 'Maximum Subscriptions Exceeded'\r\n">>),
    ?assertMatch({ok, #{kind := subscription_limit}}, weida_nats:refusals_next(R, infinity)),
    close(C),
    ?S:close(S).

ends_with_connection() ->
    S = ?S:start(),
    C = connected(S, #{}),
    R = refusals(C),
    ok = ?S:send(S, ?PUBLISH_DENIED),
    ?assertMatch({ok, #{kind := permission_violation}}, weida_nats:refusals_next(R, infinity)),
    close(C),
    ?assertEqual(eof, weida_nats:refusals_next(R, infinity)),
    ?S:close(S).

reader_waits() ->
    S = ?S:start(),
    C = connected(S, #{}),
    R = refusals(C),
    ?assertMatch({error, #{kind := 'RequestTimeout'}}, weida_nats:refusals_next(R, 100)),
    ok = ?S:send(S, ?PUBLISH_DENIED),
    ?assertMatch({ok, #{subject := <<"secret.x">>}}, weida_nats:refusals_next(R, infinity)),
    close(C),
    ?assertEqual(eof, weida_nats:refusals_next(R, infinity)),
    ?S:close(S).

delivered() ->
    S = ?S:start(),
    C = connected(S, #{}),
    R = refusals(C),
    {ok, _Pump} = weida_nats:refusals_deliver(R, self()),
    ok = ?S:send(S, ?PUBLISH_DENIED),
    receive
        {weida_nats_refusal, R, Refused} ->
            ?assertMatch({ok, #{kind := permission_violation, subject := <<"secret.x">>}}, Refused)
    end,
    close(C),
    receive
        {weida_nats_refusal, R, End} -> ?assertEqual(eof, End)
    end,
    ?S:close(S).

ends_subscription() ->
    S = ?S:start(),
    C = connected(S, #{}),
    R = refusals(C),
    {ok, Secret} = weida_nats:connection_subscribe(C, <<"secret.>">>, infinity),
    ?assertEqual(1, weida_nats:subscription_sid(Secret)),
    ?assertEqual(none, weida_nats:subscription_refusal(Secret)),
    ok = ?S:send(S, ?SUBSCRIBE_DENIED),
    % The subscription ended, and says why.
    ?assertEqual(eof, weida_nats:subscription_next(Secret, infinity)),
    ?assertMatch(
        {ok, #{kind := permission_violation, subject := <<"secret.>">>}}, weida_nats:subscription_refusal(Secret)
    ),
    % The connection's reader saw it too.
    ?assertMatch({ok, #{subject := <<"secret.>">>}}, weida_nats:refusals_next(R, infinity)),
    close(C),
    ?S:close(S).

falls_behind() ->
    S = ?S:start(),
    C = connected(S, #{refusal_queue => 1}),
    R = refusals(C),
    ?assertEqual(0, weida_nats:refusals_lost(R)),
    [ok = ?S:send(S, ?PUBLISH_DENIED) || _ <- [1, 2, 3]],
    ok = weida_nats:connection_flush(C, infinity),
    ?assertMatch({ok, #{subject := <<"secret.x">>}}, weida_nats:refusals_next(R, infinity)),
    ?assertEqual(2, weida_nats:refusals_lost(R)),
    close(C),
    ?S:close(S).

full_queue() ->
    S = ?S:start(),
    C = connected(S, #{subscription_queue => 1}),
    {ok, Orders} = weida_nats:connection_subscribe(C, <<"orders.>">>, infinity),
    ?assertEqual(0, weida_nats:subscription_dropped(Orders)),
    Sid = weida_nats:subscription_sid(Orders),
    [ok = ?S:send_msg(S, <<"orders.a">>, Sid, integer_to_binary(N)) || N <- [0, 1, 2]],
    ok = weida_nats:connection_flush(C, infinity),
    % Core NATS is at-most-once: the first copy fit, the others are gone.
    ?assertEqual(2, weida_nats:subscription_dropped(Orders)),
    ?assertMatch({ok, #{payload := <<"0">>}}, weida_nats:subscription_next(Orders, infinity)),
    ?assertMatch({error, #{code := again}}, weida_nats:subscription_next(Orders, 0)),
    close(C),
    ?S:close(S).
