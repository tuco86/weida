%% A session before any connection: what it holds, and that it is the
%% caller's to drop. The Python package's tests/unit/test_session.py, as the
%% JVM package's SessionTest. The unit tier: no socket.
-module(weida_mqtt_session_tests).

-include_lib("eunit/include/eunit.hrl").

session_test_() ->
    weida_testing:tests([
        {"a fresh session is empty", fun fresh/0},
        {"the limits come from the options", fun limits_from_options/0},
        {"the defaults are the library's limits", fun defaults/0},
        {"a session can be cleared", fun cleared/0},
        {"a dropped session is refused with Closed", fun dropped/0},
        {"the client identifier is text", fun client_id_is_text/0}
    ]).

fresh() ->
    {ok, S} = weida_mqtt:session_new(<<"c">>),
    ?assertEqual(<<"c">>, weida_mqtt:session_client_id(S)),
    ?assertEqual(0, weida_mqtt:session_in_flight(S)),
    ?assertEqual(0, weida_mqtt:session_awaiting_pubrel(S)),
    ?assert(weida_mqtt:session_is_empty(S)),
    ?assertEqual({ok, []}, weida_mqtt:session_subscriptions(S)),
    ?assertEqual({ok, []}, weida_mqtt:session_matching(S, <<"a/b">>)),
    weida_mqtt:drop(S).

limits_from_options() ->
    {ok, S} = weida_mqtt:session_new("c", #{client_id => <<"c">>, receive_maximum => 7}),
    ?assertEqual(7, weida_mqtt:session_receive_maximum(S)),
    ?assertEqual(7, weida_mqtt:session_send_quota(S), "until a CONNACK declares the server's own"),
    weida_mqtt:drop(S),
    ?assertError(badarg, weida_mqtt:session_new(<<"c">>, #{receive_maximum => 1 bsl 16})),
    ?assertError(badarg, weida_mqtt:session_new(<<"c">>, #{colour => blue})),
    ?assertMatch(
        {error, #{kind := 'Configuration'}}, weida_mqtt:session_new(<<"c">>, #{receive_maximum => 0})
    ).

defaults() ->
    {ok, S} = weida_mqtt:session_new(<<"c">>, #{}),
    Maximum = weida_mqtt:session_receive_maximum(S),
    ?assert(Maximum > 0),
    ?assertEqual(Maximum, weida_mqtt:session_send_quota(S), "nothing is in flight"),
    weida_mqtt:drop(S).

cleared() ->
    {ok, S} = weida_mqtt:session_new(<<"c">>),
    ?assertEqual(ok, weida_mqtt:session_clear(S)),
    ?assert(weida_mqtt:session_is_empty(S)),
    weida_mqtt:drop(S).

dropped() ->
    {ok, S} = weida_mqtt:session_new(<<"c">>),
    ok = weida_mqtt:drop(S),
    ?assertMatch({error, #{kind := 'Closed', code := closed}}, weida_mqtt:session_in_flight(S)),
    ?assertMatch({error, #{kind := 'Closed'}}, weida_mqtt:session_client_id(S)),
    ?assertMatch({error, #{kind := 'Closed'}}, weida_mqtt:session_subscriptions(S)),
    ?assertMatch({error, #{kind := 'Closed'}}, weida_mqtt:session_matching(S, <<"a">>)),
    ?assertEqual(ok, weida_mqtt:drop(S), "dropping twice does nothing").

client_id_is_text() ->
    ?assertError(badarg, weida_mqtt:session_new(undefined)),
    ?assertError(badarg, weida_mqtt:session_new(<<"a", 0, "b">>)).
