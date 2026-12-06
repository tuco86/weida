%% MQTT's reason codes as the kinds of one error map: the family, the
%% mapping from what the library recorded, and the fields every failure
%% carries. The Python package's tests/unit/test_errors.py, where a class
%% there is a `kind` here (docs/libraries/mqtt-beam.md section 3), as the
%% JVM package's ErrorsTest. The unit tier: no socket.
-module(weida_mqtt_errors_tests).

-include_lib("eunit/include/eunit.hrl").

-export([coded/0, build/2]).

errors_test_() ->
    weida_testing:tests([
        {"every CONNECT and DISCONNECT constant is the kind of its name and byte",
            fun every_constant_is_its_kind/0},
        {"the family is the 51 kinds of the Python package and the ABI codes", fun the_family/0},
        {"a coded kind carries its byte", fun coded_kind_carries_its_byte/0},
        {"a failure with no byte has none", fun no_byte/0},
        {"a failure carries its code, kind and message", fun fields/0},
        {"every status code is an atom carrying its R9 description", fun every_status_code/0},
        {"a refused connect is the kind of its CONNACK code", fun refused_connect/0},
        {"a server disconnect is the kind of its DISCONNECT code", fun server_disconnect/0},
        {"a refused feature is the kind of the code the server would have sent",
            fun refused_feature/0},
        {"a protocol failure is the code this client would send", fun protocol_failure/0},
        {"a reason byte no kind names is not silently another kind", fun unnamed_byte/0},
        {"the failures with no byte map one to one", fun plain_one_to_one/0},
        {"a caller's own wait giving up is a Timeout", fun own_wait/0},
        {"a code this package does not know is the base and says so", fun unknown_code/0},
        {"an Io failure carries the OS error, and only it", fun io_carries_os_error/0},
        {"a caller's mistake is badarg, an ABI refusal InvalidArgument", fun callers_mistake/0},
        {"a refused topic filter carries the rule it broke", fun refused_filter/0},
        {"a success is returned", fun success/0},
        {"a closed handle reads no record and is not confused with an earlier failure",
            fun closed_reads_no_record/0}
    ]).

%% The 36 kinds with a reason byte.
coded() ->
    #{
        'AdministrativeAction' => 16#98,
        'BadAuthenticationMethod' => 16#8c,
        'BadUserNameOrPassword' => 16#86,
        'Banned' => 16#8a,
        'ClientIdentifierNotValid' => 16#85,
        'ConnectionRateExceeded' => 16#9f,
        'DisconnectWithWillMessage' => 16#04,
        'ImplementationSpecificError' => 16#83,
        'KeepAliveTimeout' => 16#8d,
        'MalformedPacket' => 16#81,
        'MaximumConnectTime' => 16#a0,
        'MessageRateTooHigh' => 16#96,
        'NormalDisconnection' => 16#00,
        'NotAuthorized' => 16#87,
        'PacketTooLarge' => 16#95,
        'PayloadFormatInvalid' => 16#99,
        'ProtocolError' => 16#82,
        'QosNotSupported' => 16#9b,
        'QuotaExceeded' => 16#97,
        'ReceiveMaximumExceeded' => 16#93,
        'RetainNotSupported' => 16#9a,
        'ServerBusy' => 16#89,
        'ServerMoved' => 16#9d,
        'ServerShuttingDown' => 16#8b,
        'ServerUnavailable' => 16#88,
        'SessionTakenOver' => 16#8e,
        'SharedSubscriptionsNotSupported' => 16#9e,
        'SubscriptionIdentifiersNotSupported' => 16#a1,
        'Success' => 16#00,
        'TopicAliasInvalid' => 16#94,
        'TopicFilterInvalid' => 16#8f,
        'TopicNameInvalid' => 16#90,
        'UnspecifiedError' => 16#80,
        'UnsupportedProtocolVersion' => 16#84,
        'UseAnotherServer' => 16#9c,
        'WildcardSubscriptionsNotSupported' => 16#a2
    }.

%% The 14 failures MQTT gives no byte, by the code that carries each.
uncoded() ->
    #{
        'ConnectionClosed' => connection_closed,
        'NotConnected' => not_connected,
        'Timeout' => timeout,
        'Configuration' => configuration,
        'InvalidTopic' => invalid_topic,
        'UnexpectedPacket' => unexpected_packet,
        'AuthenticationMethodMismatch' => authentication_method_mismatch,
        'AuthenticationFailed' => authentication_failed,
        'SessionPresentWithoutState' => session_present_without_state,
        'QuotaExhausted' => quota_exhausted,
        'AcknowledgementLengthMismatch' => acknowledgement_length_mismatch,
        'EncodeError' => encode,
        'Io' => io,
        'Runtime' => runtime
    }.

%% The C ABI's own codes.
abi() ->
    #{'InvalidArgument' => inval, 'Closed' => closed, 'Panic' => panic, 'Interrupted' => intr}.

%% The failure the library would report for Code with the reason byte Reason.
build(Code, Reason) ->
    weida_mqtt:failure(#{code => Code, message => <<"why">>, reason => Reason}).

kind(Code, Reason) -> maps:get(kind, build(Code, Reason)).

byte(Code, Reason) -> maps:get(reason_code, build(Code, Reason), undefined).

%% The constants of one packet, {Suffix, Value}.
prefixed(Prefix) ->
    Size = byte_size(Prefix),
    [
        {Suffix, V}
     || {<<P:Size/binary, Suffix/binary>>, V} <- maps:to_list(weida_mqtt:constants()), P =:= Prefix
    ].

%% The CamelCase the Python package names a reason constant's class by.
camel(Suffix) ->
    binary_to_atom(
        iolist_to_binary([
            [string:uppercase(binary:part(W, 0, 1)), string:lowercase(binary:part(W, 1, byte_size(W) - 1))]
         || W <- binary:split(Suffix, <<"_">>, [global])
        ])
    ).

every_constant_is_its_kind() ->
    Seen = [
        begin
            ?assertEqual(camel(Suffix), kind(Code, Value), Suffix),
            ?assertEqual(Value, byte(Code, Value), Suffix)
        end
     || {Prefix, Code} <- [
            {<<"WEIDA_MQTT_CONNECT_">>, connection_refused},
            {<<"WEIDA_MQTT_DISCONNECT_">>, server_disconnected}
        ],
        {Suffix, Value} <- prefixed(Prefix)
    ],
    ?assertEqual(22 + 29, length(Seen)).

the_family() ->
    FromBytes = [
        kind(Code, Value)
     || {Prefix, Code} <- [
            {<<"WEIDA_MQTT_CONNECT_">>, connection_refused},
            {<<"WEIDA_MQTT_DISCONNECT_">>, server_disconnected}
        ],
        {_, Value} <- prefixed(Prefix)
    ],
    Codes = maps:values(uncoded()) ++ maps:values(abi()) ++ [again, receive_maximum_exceeded],
    Kinds = lists:usort(FromBytes ++ [kind(C, -1) || C <- Codes] ++ [kind(4242, -1)]),
    Expected = lists:usort(
        maps:keys(coded()) ++ maps:keys(uncoded()) ++ maps:keys(abi()) ++ ['MqttError']
    ),
    ?assertEqual(Expected, Kinds),
    ?assertEqual(51, maps:size(coded()) + maps:size(uncoded()) + 1).

coded_kind_carries_its_byte() ->
    Disconnect = maps:from_list(prefixed(<<"WEIDA_MQTT_DISCONNECT_">>)),
    maps:foreach(
        fun(Kind, Byte) ->
            Constant = string:uppercase(
                re:replace(atom_to_list(Kind), "([a-z])([A-Z])", "\\1_\\2", [global, {return, binary}])
            ),
            Code =
                case Kind =/= 'Success' andalso is_map_key(Constant, Disconnect) of
                    true -> server_disconnected;
                    false -> connection_refused
                end,
            ?assertEqual(Kind, kind(Code, Byte)),
            ?assertEqual(Byte, byte(Code, Byte), "the byte is on the failure, for a log")
        end,
        coded()
    ).

no_byte() ->
    maps:foreach(
        fun(Kind, Code) ->
            Failure = build(Code, -1),
            ?assertEqual(Kind, maps:get(kind, Failure)),
            ?assertNot(is_map_key(reason_code, Failure)),
            ?assertEqual(Code, maps:get(code, Failure))
        end,
        maps:merge(uncoded(), abi())
    ).

fields() ->
    Failure = weida_mqtt:failure(#{
        code => connection_refused, message => <<"the broker said no">>, reason => 16#87
    }),
    ?assertEqual(
        #{
            code => connection_refused,
            kind => 'NotAuthorized',
            reason_code => 16#87,
            message => <<"the broker said no">>
        },
        Failure
    ).

every_status_code() ->
    Seen = [
        begin
            Atom = binary_to_atom(string:lowercase(Suffix)),
            ?assertEqual(weida_mqtt:strerror(Value), weida_mqtt:strerror(Atom), Suffix),
            ?assertEqual(weida_mqtt:strerror(Value), weida_mqtt:strerror(-Value)),
            ?assertNotEqual(<<"unknown error">>, weida_mqtt:strerror(Value), Suffix)
        end
     || {<<"WEIDA_MQTT_E", Suffix/binary>>, Value} <- maps:to_list(weida_mqtt:constants()),
        not lists:prefix("VENT_", binary_to_list(Suffix))
    ],
    ?assertEqual(19 + 5, length(Seen), "one atom per R9 code, no more"),
    ?assertEqual(<<"unknown error">>, weida_mqtt:strerror(9999)),
    ?assertError(badarg, weida_mqtt:strerror(no_such_code)).

refused_connect() ->
    ?assertEqual('NotAuthorized', kind(connection_refused, 16#87)),
    ?assertEqual('BadUserNameOrPassword', kind(connection_refused, 16#86)).

server_disconnect() ->
    ?assertEqual('SessionTakenOver', kind(server_disconnected, 16#8e)),
    ?assertEqual('NormalDisconnection', kind(server_disconnected, 16#00)).

refused_feature() ->
    [
        begin
            ?assertEqual(Kind, kind(unavailable, Byte)),
            ?assertEqual(Byte, byte(unavailable, Byte)),
            ?assertEqual(unavailable, maps:get(code, build(unavailable, Byte)))
        end
     || {Byte, Kind} <- [
            {16#9a, 'RetainNotSupported'},
            {16#9b, 'QosNotSupported'},
            {16#9e, 'SharedSubscriptionsNotSupported'},
            {16#a1, 'SubscriptionIdentifiersNotSupported'},
            {16#a2, 'WildcardSubscriptionsNotSupported'},
            {16#94, 'TopicAliasInvalid'}
        ]
    ],
    ?assertEqual('Configuration', kind(unavailable, -1)),
    ?assertEqual('Configuration', kind(unavailable, 0)).

protocol_failure() ->
    ?assertEqual('MalformedPacket', kind(protocol, 16#81)),
    ?assertEqual('ProtocolError', kind(protocol, 16#82)),
    ?assertEqual('ProtocolError', kind(protocol, -1)),
    ?assertEqual('ProtocolError', kind(protocol, 0), "0 is none, not a normal disconnection"),
    ?assertEqual(16#82, byte(protocol, 0)).

unnamed_byte() ->
    ?assertEqual('UnspecifiedError', kind(connection_refused, 16#42)),
    ?assertEqual('UnspecifiedError', kind(server_disconnected, 16#42)).

plain_one_to_one() ->
    [
        ?assertEqual(Kind, kind(Code, -1))
     || {Code, Kind} <- [
            {connection_closed, 'ConnectionClosed'},
            {unexpected_packet, 'UnexpectedPacket'},
            {authentication_failed, 'AuthenticationFailed'},
            {receive_maximum_exceeded, 'ReceiveMaximumExceeded'},
            {invalid_topic, 'InvalidTopic'},
            {not_connected, 'NotConnected'},
            {timeout, 'Timeout'},
            {io, 'Io'},
            {runtime, 'Runtime'}
        ]
    ],
    ?assertEqual(16#93, byte(receive_maximum_exceeded, -1)).

own_wait() ->
    % `again` is not the library's Timeout (a connect that ran out) but
    % means the same to the caller of a receive with a deadline.
    ?assertEqual('Timeout', kind(again, -1)),
    ?assertEqual(undefined, byte(again, -1), "a deadline is the caller's, not the protocol's").

unknown_code() ->
    Failure = weida_mqtt:failure(#{code => 4242, message => <<"from a newer library">>}),
    ?assertEqual(#{code => 4242, kind => 'MqttError', message => <<"from a newer library">>}, Failure).

io_carries_os_error() ->
    ?assertMatch(
        #{kind := 'Io', os_code := 111},
        weida_mqtt:failure(#{code => io, message => <<"refused">>, os_code => 111})
    ),
    ?assertNot(
        is_map_key(
            os_code, weida_mqtt:failure(#{code => timeout, message => <<"x">>, os_code => 111})
        ),
        "only Io carries one"
    ).

callers_mistake() ->
    ?assertEqual('InvalidArgument', kind(inval, -1)),
    % A string with an interior NUL never reaches C: it is a caller's
    % mistake, refused before the library sees it.
    ?assertError(badarg, weida_mqtt:matches(<<"a", 0, "b">>, <<"a">>)),
    ?assertError(badarg, weida_mqtt:matches(not_text, <<"a">>)).

refused_filter() ->
    {error, Failure} = weida_mqtt:check_topic_filter(<<"a/#/b">>),
    ?assertMatch(#{kind := 'InvalidTopic', code := invalid_topic}, Failure),
    ?assertNot(is_map_key(reason_code, Failure), "the grammar has no code"),
    ?assertNotEqual(nomatch, binary:match(maps:get(message, Failure), <<"#">>)),
    ?assert(is_binary(maps:get(condition, Failure)), "the library names the rule").

success() ->
    ?assert(weida_mqtt:matches(<<"a/+">>, <<"a/b">>)).

closed_reads_no_record() ->
    % An earlier failure of this thread leaves a record; the `closed` of a
    % dropped handle calls no C and must not read it.
    {error, _} = weida_mqtt:check_topic_filter(<<"a/#/b">>),
    {ok, Session} = weida_mqtt:session_new(<<"c">>),
    ok = weida_mqtt:drop(Session),
    {error, Failure} = weida_mqtt:session_in_flight(Session),
    ?assertMatch(#{kind := 'Closed', code := closed}, Failure),
    ?assertEqual(nomatch, binary:match(maps:get(message, Failure), <<"#">>)),
    ?assertNot(is_map_key(condition, Failure)).
