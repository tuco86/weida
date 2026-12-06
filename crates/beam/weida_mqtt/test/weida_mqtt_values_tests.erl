%% The surface that needs no broker: the values, the matcher, the refusals,
%% the constants. Every one of these is a rule of MQTT 5.0 enforced before a
%% byte is sent, so none of them needs a connection. The Python package's
%% tests/unit/test_values.py and test_convert.py, as the JVM package's
%% ValuesTest and ConvertTest. The unit tier: no socket.
-module(weida_mqtt_values_tests).

-include_lib("eunit/include/eunit.hrl").
-include("weida_mqtt.hrl").

values_test_() ->
    weida_testing:tests([
        {"a message is checked where it is published, before anything starts",
            fun message_checked/0},
        {"the delete is retain one and an empty payload", fun delete_retained/0},
        {"a QoS outside 0, 1 and 2 is refused", fun qos_refused/0},
        {"a subscription carries the four options of 3.8.3.1", fun subscription_options/0},
        {"retain handling three is a protocol error and not a value", fun retain_handling_three/0},
        {"a share prefix makes a subscription shared", fun shared/0},
        {"the specification's own worked examples match", fun worked_examples/0},
        {"a leading wildcard never matches a dollar topic", fun dollar_topics/0},
        {"a shared filter matches on its filter alone", fun shared_matches/0},
        {"the grammar of 4.7.1", fun grammar/0},
        {"a topic name is not a pattern", fun topic_names/0},
        {"every reason code is its own kind under one map", fun reason_codes_are_kinds/0},
        {"the failures with no reason code are kinds too", fun uncoded_kinds/0},
        {"an unusable option is refused where it is checked", fun unusable_option/0},
        {"a Will topic is a topic name", fun will_topic/0},
        {"keep alive zero is legal and means off", fun keep_alive_zero/0},
        {"a negative interval is refused", fun negative_interval/0},
        {"a keep alive under a second is refused by the library", fun keep_alive_seconds/0},
        {"none and zero are different options", fun none_and_zero/0},
        {"integers are held to their C type", fun integers_held/0},
        {"a NUL character is refused, not truncated", fun nul_refused/0},
        {"the constants are the header's", fun constants/0},
        {"a completion says whether it was accepted and whether it is an error",
            fun completions/0},
        {"a delivery's origin depends on Retain As Published", fun origins/0},
        {"every connect option is one the library takes", fun every_option/0},
        {"a trust anchor is enough to build TLS terms", fun anchor_enough/0},
        {"anchors are PEM, DER certificates or a list of them", fun anchors/0},
        {"verifying with no anchor is refused where the options are checked", fun verify_no_anchor/0},
        {"not verifying needs no anchor", fun no_verify_no_anchor/0},
        {"text that is not PEM is refused", fun not_pem/0},
        {"a server name that is neither a DNS name nor an address is refused", fun bad_server_name/0}
    ]).

client() ->
    % Not a handle: what is checked before the NIF is reached refuses first.
    make_ref().

message_checked() ->
    Full = #{
        topic => <<"room/12/temperature">>,
        payload => <<"21.5">>,
        qos => 2,
        retain => true,
        content_type => <<"text/plain">>,
        response_topic => <<"room/12/ack">>,
        correlation_data => <<"req-7">>,
        message_expiry_ms => 60000,
        payload_format_utf8 => true,
        user_properties => [{<<"unit">>, <<"celsius">>}, {<<"unit">>, <<"C">>}]
    },
    % Every key is one a message has: the NIF refuses only the non-handle.
    ?assertError(badarg, weida_mqtt:client_publish(client(), Full, 0)),
    ?assertError(badarg, weida_mqtt:client_publish(client(), Full#{colour => blue}, 0)),
    ?assertError(badarg, weida_mqtt:client_publish(client(), #{payload => <<"x">>}, 0)),
    ?assertError(badarg, weida_mqtt:client_publish(client(), Full#{message_expiry_ms => -1}, 0)),
    ?assertError(badarg, weida_mqtt:client_publish(client(), not_a_map, 0)).

delete_retained() ->
    % [MQTT-3.3.1-6]: it removes the retained message, is delivered to
    % current subscribers as a normal message, and is itself not stored.
    ?assertEqual(
        #{topic => <<"t">>, payload => <<>>, retain => true, qos => 1},
        weida_mqtt:message_delete_retained(<<"t">>, 1)
    ),
    ?assertMatch(#{qos := 0}, weida_mqtt:message_delete_retained(<<"t">>)).

qos_refused() ->
    [
        begin
            ?assertError(
                badarg, weida_mqtt:client_publish(client(), #{topic => <<"a/b">>, qos => Q}, 0)
            ),
            ?assertError(badarg, weida_mqtt:subscription_is_shared(#{filter => <<"a/b">>, qos => Q}))
        end
     || Q <- [3, 4, 255, -1, one]
    ].

subscription_options() ->
    ?assertNot(
        weida_mqtt:subscription_is_shared(#{
            filter => <<"room/+/temperature">>,
            qos => 2,
            no_local => true,
            retain_as_published => true,
            retain_handling => 2
        })
    ),
    ?assertError(badarg, weida_mqtt:subscription_is_shared(#{filter => <<"a">>, colour => blue})),
    ?assertError(badarg, weida_mqtt:subscription_is_shared(#{qos => 1})).

retain_handling_three() ->
    % "It is a Protocol Error to send a Retain Handling of 3" (3.8.3.1).
    ?assertError(
        badarg, weida_mqtt:subscription_is_shared(#{filter => <<"a/+">>, qos => 1, retain_handling => 3})
    ),
    ?assertError(badarg, weida_mqtt:subscription_is_shared(#{filter => <<"a/+">>, retain_handling => 4})).

shared() ->
    ?assert(weida_mqtt:subscription_is_shared(#{filter => <<"$share/group/room/+">>, qos => 1})),
    ?assertNot(weida_mqtt:subscription_is_shared(#{filter => <<"room/+">>, qos => 1})),
    ?assertEqual(
        {ok, #{name => <<"group">>, filter => <<"room/+">>}},
        weida_mqtt:split_shared(<<"$share/group/room/+">>)
    ),
    ?assertEqual(none, weida_mqtt:split_shared(<<"room/+">>)),
    ?assertEqual(?WEIDA_MQTT_SHARE_PREFIX, <<"$share/">>).

m(Filter, Topic) -> weida_mqtt:matches(Filter, Topic).

worked_examples() ->
    % `#` matches the parent level as well as everything below it.
    ?assert(m(<<"sport/tennis/player1/#">>, <<"sport/tennis/player1">>)),
    ?assert(m(<<"sport/tennis/player1/#">>, <<"sport/tennis/player1/ranking">>)),
    ?assert(m(<<"sport/#">>, <<"sport">>)),
    % `sport/+` matches `sport/` but not `sport`: an empty level is a level.
    ?assert(m(<<"sport/+">>, <<"sport/">>)),
    ?assertNot(m(<<"sport/+">>, <<"sport">>)),
    ?assertNot(m(<<"sport/tennis/+">>, <<"sport/tennis/player1/ranking">>)),
    % `/finance` matches `+/+` and `/+` but not `+`.
    ?assert(m(<<"+/+">>, <<"/finance">>)),
    ?assert(m(<<"/+">>, <<"/finance">>)),
    ?assertNot(m(<<"+">>, <<"/finance">>)),
    % iodata is text too.
    ?assert(m([<<"sport/">>, "#"], "sport")).

dollar_topics() ->
    % [MQTT-4.7.2-1], about the filter's first character.
    ?assertNot(m(<<"#">>, <<"$SYS/broker/uptime">>)),
    ?assertNot(m(<<"+/broker/uptime">>, <<"$SYS/broker/uptime">>)),
    ?assert(m(<<"$SYS/#">>, <<"$SYS/broker/uptime">>)),
    ?assert(m(<<"$SYS/+/uptime">>, <<"$SYS/broker/uptime">>)),
    ?assert(m(<<"#">>, <<"SYS/broker/uptime">>)).

shared_matches() ->
    % "Neither $share nor the ShareName is considered when matching."
    ?assert(m(<<"$share/g/sport/+">>, <<"sport/tennis">>)),
    ?assertNot(m(<<"$share/g/sport/+">>, <<"other/tennis">>)).

grammar() ->
    [?assertEqual(ok, weida_mqtt:check_topic_filter(F)) || F <- [<<"sport">>, <<"sport/tennis/#">>, <<"sport/+/player1">>, <<"+">>, <<"#">>, <<"/">>, <<"$SYS/#">>]],
    [
        ?assertMatch({error, #{kind := 'InvalidTopic'}}, weida_mqtt:check_topic_filter(F), F)
     || F <- [<<"sport/tennis#">>, <<"sport/#/ranking">>, <<"sp+rt">>, <<>>, <<"$share/g">>]
    ].

topic_names() ->
    ?assertEqual(ok, weida_mqtt:check_topic_name(<<"room/12/temperature">>)),
    ?assertEqual(ok, weida_mqtt:check_topic_name(<<"$SYS/broker/uptime">>)),
    [
        ?assertMatch({error, #{kind := 'InvalidTopic'}}, weida_mqtt:check_topic_name(T), T)
     || T <- [<<"room/+">>, <<"room/#">>, <<>>]
    ],
    % A zero-length name is legal with an established Topic Alias (3.3.2.1).
    ?assertEqual(ok, weida_mqtt:check_topic_name(<<>>, true)).

reason_codes_are_kinds() ->
    % One kind per name and not per packet: NotAuthorized is 0x87 in every one.
    [
        ?assertMatch(
            #{kind := Kind, reason_code := Byte}, weida_mqtt_errors_tests:build(server_disconnected, Byte)
        )
     || {Kind, Byte} <- [
            {'NotAuthorized', 16#87},
            {'RetainNotSupported', 16#9a},
            {'QosNotSupported', 16#9b},
            {'SharedSubscriptionsNotSupported', 16#9e},
            {'SubscriptionIdentifiersNotSupported', 16#a1},
            {'WildcardSubscriptionsNotSupported', 16#a2},
            {'TopicAliasInvalid', 16#94},
            {'ReceiveMaximumExceeded', 16#93},
            {'SessionTakenOver', 16#8e},
            {'KeepAliveTimeout', 16#8d},
            {'TopicFilterInvalid', 16#8f}
        ]
    ],
    ?assertMatch(
        #{kind := 'BadUserNameOrPassword'}, weida_mqtt_errors_tests:build(connection_refused, 16#86)
    ).

uncoded_kinds() ->
    [
        begin
            Failure = weida_mqtt_errors_tests:build(Code, -1),
            ?assertEqual(Kind, maps:get(kind, Failure)),
            ?assertNot(is_map_key(reason_code, Failure))
        end
     || {Code, Kind} <- [
            {not_connected, 'NotConnected'},
            {connection_closed, 'ConnectionClosed'},
            {timeout, 'Timeout'},
            {configuration, 'Configuration'},
            {invalid_topic, 'InvalidTopic'},
            {session_present_without_state, 'SessionPresentWithoutState'},
            {quota_exhausted, 'QuotaExhausted'},
            {acknowledgement_length_mismatch, 'AcknowledgementLengthMismatch'}
        ]
    ].

validate(Options) -> weida_mqtt:connect_options_validate(Options).

unusable_option() ->
    % Authentication Data without an Authentication Method is a Protocol
    % Error ([MQTT-3.1.2-33]), refused before a byte is sent and naming it.
    {error, Failure} = validate(#{client_id => <<"c">>, authentication_data => <<"x">>}),
    ?assertMatch(#{kind := 'Configuration'}, Failure),
    ?assertNotEqual(nomatch, binary:match(string:lowercase(maps:get(message, Failure)), <<"authentication">>)).

will_topic() ->
    % [MQTT-3.1.3-10]: no wildcards, never zero-length.
    [
        ?assertMatch({error, #{}}, validate(#{will => #{topic => T, payload => <<"gone">>}}), T)
     || T <- [<<"status/+">>, <<"status/#">>, <<>>]
    ],
    ?assertEqual(ok, validate(#{will => #{topic => <<"status/c">>, payload => <<"gone">>}})),
    ?assertEqual(
        ok,
        validate(#{
            will => #{
                topic => <<"status/c">>,
                payload => <<"gone">>,
                qos => 2,
                retain => true,
                delay_ms => 5000,
                message_expiry_ms => 60000,
                content_type => <<"text/plain">>,
                response_topic => <<"status/ack">>,
                correlation_data => <<"w">>
            }
        })
    ),
    ?assertEqual(ok, validate(#{will => #{topic => <<"status/c">>}}), "the payload defaults to empty"),
    ?assertError(badarg, validate(#{will => #{topic => <<"status/c">>, qos => 3}})),
    ?assertError(badarg, validate(#{will => #{topic => <<"status/c">>, colour => blue}})).

keep_alive_zero() ->
    % 3.1.2.10: zero disables the mechanism entirely.
    ?assertEqual(ok, validate(#{client_id => <<"c">>, keep_alive_ms => 0})).

negative_interval() ->
    [
        ?assertError(badarg, validate(#{Key => -1}))
     || Key <- [keep_alive_ms, session_expiry_ms, connect_timeout_ms, ping_timeout_ms, write_timeout_ms]
    ].

keep_alive_seconds() ->
    % A Keep Alive goes on the wire in whole seconds; a non-zero one under a
    % second is refused by the library.
    ?assertMatch({error, #{kind := 'Configuration'}}, validate(#{keep_alive_ms => 1})),
    ?assertEqual(ok, validate(#{keep_alive_ms => 30000})).

none_and_zero() ->
    % An absent session expiry and an explicit zero are different options,
    % and both are legal.
    ?assertEqual(ok, validate(#{})),
    ?assertEqual(ok, validate(#{session_expiry_ms => 0})),
    ?assertEqual(ok, validate(#{session_expiry_ms => undefined}), "undefined is absent").

integers_held() ->
    ?assertEqual(ok, validate(#{receive_maximum => 65535})),
    ?assertError(badarg, validate(#{receive_maximum => 65536})),
    ?assertError(badarg, validate(#{receive_maximum => -1})),
    ?assertError(badarg, validate(#{maximum_packet_size => 1 bsl 32})),
    ?assertError(badarg, validate(#{incoming_queue => -1})),
    ?assertError(badarg, validate(#{topic_alias_maximum => -1})),
    % A u64 bound beyond 32 bits is an integer like any other.
    ?assertEqual(ok, validate(#{incoming_queue_bytes => 1 bsl 40})),
    ?assertMatch(
        {error, #{kind := 'Configuration', code := configuration}}, validate(#{receive_maximum => 0})
    ).

nul_refused() ->
    ?assertError(badarg, validate(#{client_id => <<"a", 0, "b">>})),
    ?assertError(badarg, validate(#{user_properties => [{<<"k">>, <<"a", 0, "b">>}]})),
    ?assertError(badarg, validate(#{user_properties => [{<<"k">>}]})),
    ?assertError(badarg, weida_mqtt:check_topic_name(<<"a", 0, "b">>)),
    ?assertError(badarg, weida_mqtt:subscription_is_shared(#{filter => <<"a", 0, "b">>})).

constants() ->
    C = fun weida_mqtt:constant/1,
    ?assertEqual(?WEIDA_MQTT_NORMAL_DISCONNECTION, C(<<"DISCONNECT_NORMAL_DISCONNECTION">>)),
    ?assertEqual(?WEIDA_MQTT_DISCONNECT_WITH_WILL_MESSAGE, C(<<"DISCONNECT_DISCONNECT_WITH_WILL_MESSAGE">>)),
    ?assertEqual(?WEIDA_MQTT_DEFAULT_RECEIVE_MAXIMUM, C(<<"DEFAULT_RECEIVE_MAXIMUM">>)),
    ?assertEqual(?WEIDA_MQTT_DEFAULT_TOPIC_ALIAS_MAXIMUM, C(<<"DEFAULT_TOPIC_ALIAS_MAXIMUM">>)),
    ?assertEqual(?WEIDA_MQTT_MAX_TOPIC_BYTES, C(<<"MAX_TOPIC_BYTES">>)),
    ?assertEqual(?WEIDA_MQTT_MAX_PACKET_SIZE, C(<<"MAX_PACKET_SIZE">>)),
    ?assertEqual(?WEIDA_MQTT_MAX_KEEP_ALIVE_MS, C(<<"MAX_KEEP_ALIVE_MS">>)),
    ?assertEqual(?WEIDA_MQTT_MAX_INTERVAL_MS, C("WEIDA_MQTT_MAX_INTERVAL_MS")),
    ?assertEqual(?WEIDA_MQTT_MAX_TIMEOUT_MS, C('WEIDA_MQTT_MAX_TIMEOUT_MS')),
    ?assertEqual(16#10, C(<<"WEIDA_MQTT_PUBACK_NO_MATCHING_SUBSCRIBERS">>)),
    ?assertError(badarg, C(<<"WEIDA_MQTT_NO_SUCH_CONSTANT">>)),
    maps:foreach(
        fun(Name, Value) ->
            ?assertMatch(<<"WEIDA_MQTT_", _/binary>>, Name),
            ?assert(is_integer(Value))
        end,
        weida_mqtt:constants()
    ),
    ?assertEqual(-1, C(<<"EVENT_UNKNOWN">>)).

completions() ->
    Complete = #{kind => complete, reason_code => 0},
    ?assert(weida_mqtt:completion_accepted(Complete)),
    ?assertNot(weida_mqtt:completion_is_error(Complete)),
    Refused = #{kind => refused, reason_code => 16#87},
    ?assertNot(weida_mqtt:completion_accepted(Refused)),
    ?assert(weida_mqtt:completion_is_error(Refused)),
    ?assertNot(weida_mqtt:completion_is_error(16#10), "no matching subscribers"),
    ?assertNot(weida_mqtt:completion_is_error(#{kind => sent, reason_code => undefined})).

origins() ->
    Delivery = #{origin => retained, origin_as_published => unknowable},
    ?assertEqual(retained, weida_mqtt:delivery_origin(Delivery)),
    ?assertEqual(unknowable, weida_mqtt:delivery_origin(Delivery, true)).

every_option() ->
    ?assertEqual(
        ok,
        validate(#{
            client_id => <<"c">>,
            clean_start => false,
            keep_alive_ms => 30000,
            session_expiry_ms => 300000,
            user_name => <<"alice">>,
            password => <<"secret">>,
            will => #{topic => <<"status/c">>, payload => <<"gone">>, qos => 1},
            user_properties => [{<<"a">>, <<"1">>}, {<<"a">>, <<"2">>}],
            receive_maximum => 7,
            maximum_packet_size => 1 bsl 20,
            topic_alias_maximum => 4,
            max_subscription_ids => 16,
            max_user_properties => 8,
            incoming_queue => 128,
            incoming_queue_bytes => 1 bsl 20,
            max_inflight => 64,
            max_inflight_bytes => 1 bsl 20,
            max_alias_bytes => 4096,
            max_addresses => 2,
            connect_timeout_ms => 3000,
            ping_timeout_ms => 2000,
            write_timeout_ms => 4000,
            request_response_information => true,
            request_problem_information => false,
            authentication_method => <<"SCRAM">>,
            authentication_data => <<"first">>
        })
    ).

%% A throwaway self-signed certificate: a trust anchor needs no private key.
anchor() ->
    <<
        "-----BEGIN CERTIFICATE-----\n"
        "MIIBdzCCAR6gAwIBAgIUZDrLjHjI2MQ/vX8UOF1lYcNAarQwCgYIKoZIzj0EAwIw\n"
        "ITEfMB0GA1UEAwwWd2VpZGEtbXF0dCB0ZXN0IGFuY2hvcjAgFw0yNjEyMDUwNDQz\n"
        "MjBaGA8yMTI2MTExMTA0NDMyMFowITEfMB0GA1UEAwwWd2VpZGEtbXF0dCB0ZXN0\n"
        "IGFuY2hvcjBZMBMGByqGSM49AgEGCCqGSM49AwEHA0IABAZPNArbIIol8+mgTZlJ\n"
        "5J4uGxxuVMgfEimVdTiYLDYIRIAx+4WNExvUAS89eU3fwU7pW/DIBMFgA3d9PAzu\n"
        "V9ejMjAwMB0GA1UdDgQWBBTAA2u9auudRqAxfCrsLYi1+lmwVTAPBgNVHRMBAf8E\n"
        "BTADAQH/MAoGCCqGSM49BAMCA0cAMEQCIC/km4YUCResdfwOFfGjngCkiwp/PkYC\n"
        "Rfn66GIVLBChAiBcWHsWFOa0JjuB5URU7PgfhUXZmmJWxnFcRxcUpERnSQ==\n"
        "-----END CERTIFICATE-----\n"
    >>.

anchor_enough() ->
    ?assertEqual(ok, validate(#{tls => #{ca => anchor(), server_name => <<"localhost">>}})).

anchors() ->
    [{'Certificate', Der, _}] = public_key:pem_decode(anchor()),
    ?assertEqual(ok, validate(#{tls => #{ca => [anchor(), anchor()]}})),
    ?assertEqual(ok, validate(#{tls => #{ca => {cacerts, [Der]}, server_name => <<"localhost">>}})),
    ?assertMatch({error, #{kind := 'Configuration'}}, validate(#{tls => #{ca => []}})),
    ?assertError(badarg, validate(#{tls => #{ca => {cacerts, []}}})),
    ?assertError(badarg, validate(#{tls => #{ca => 42}})).

verify_no_anchor() ->
    % It could only fail every handshake.
    ?assertMatch({error, #{kind := 'Configuration'}}, validate(#{tls => #{}})).

no_verify_no_anchor() ->
    ?assertEqual(ok, validate(#{tls => #{verify => false}})).

not_pem() ->
    NotPem = <<"-----BEGIN CERTIFICATE-----\nnot base64!\n-----END CERTIFICATE-----\n">>,
    ?assertMatch({error, #{}}, validate(#{tls => #{ca => NotPem}})).

bad_server_name() ->
    ?assertMatch({error, #{}}, validate(#{tls => #{ca => anchor(), server_name => <<"not a name!">>}})).
