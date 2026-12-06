%% AMQP's error conditions and this client's failures as the kinds of one
%% error map: the family, the mapping from what the library recorded, and
%% the fields every failure carries. The Python package's
%% tests/unit/test_errors.py, where a class there is a `kind` here
%% (docs/libraries/amqp-beam.md section 3), as the JVM package's ErrorsTest.
%% The unit tier: no socket.
-module(weida_amqp_errors_tests).

-include_lib("eunit/include/eunit.hrl").

errors_test_() ->
    weida_testing:tests([
        {"the family is the 17 variants, the 28 conditions and the ABI codes", fun the_family/0},
        {"the condition table is the specification's", fun condition_table/0},
        {"every status constant of the header has a kind and a description", fun every_constant/0},
        {"a condition beats the variant that carried it", fun condition_wins/0},
        {"a vendor condition falls back to the variant", fun vendor_condition/0},
        {"a condition means nothing to a failure that is not a close", fun not_a_close/0},
        {"a client side failure keeps its variant name", fun client_side/0},
        {"the names that read alike stay apart", fun read_alike/0},
        {"a refused SASL carries its code", fun sasl_code/0},
        {"a code this package does not know is the base and says so", fun unknown_code/0},
        {"an Io failure carries the OS error, and only it", fun io_os_code/0},
        {"a refused option names the value", fun refused_option/0},
        {"a closed handle reads no record and is not confused with an earlier failure",
            fun closed_reads_no_record/0},
        {"a caller's mistake is badarg", fun callers_mistake/0}
    ]).

%% One kind per variant of the library's `Error`, by the code that carries
%% it.
client() ->
    #{
        'Io' => io,
        'Runtime' => runtime,
        'Decode' => decode,
        'Encode' => encode,
        'BadProtocolHeader' => bad_protocol_header,
        'SecurityLayerRequired' => security_layer_required,
        'VersionMismatch' => version_mismatch,
        'Sasl' => sasl,
        'NoSharedSaslMechanism' => no_shared_sasl_mechanism,
        'Tls' => tls,
        'Closed' => connection_closed,
        'Local' => local,
        'IdleTimeout' => idle_timeout,
        'WriteTimeout' => write_timeout,
        'HandshakeTimeout' => handshake_timeout,
        'ConnectionGone' => connection_gone,
        'Configuration' => configuration
    }.

%% What the C ABI adds: its own codes.
abi() ->
    #{'Timeout' => again, 'Interrupted' => intr, 'InvalidArgument' => inval, 'HandleClosed' => closed, 'Panic' => panic}.

conditions() ->
    #{
        'InternalError' => <<"amqp:internal-error">>,
        'NotFound' => <<"amqp:not-found">>,
        'UnauthorizedAccess' => <<"amqp:unauthorized-access">>,
        'DecodeError' => <<"amqp:decode-error">>,
        'ResourceLimitExceeded' => <<"amqp:resource-limit-exceeded">>,
        'NotAllowed' => <<"amqp:not-allowed">>,
        'InvalidField' => <<"amqp:invalid-field">>,
        'NotImplemented' => <<"amqp:not-implemented">>,
        'ResourceLocked' => <<"amqp:resource-locked">>,
        'PreconditionFailed' => <<"amqp:precondition-failed">>,
        'ResourceDeleted' => <<"amqp:resource-deleted">>,
        'IllegalState' => <<"amqp:illegal-state">>,
        'FrameSizeTooSmall' => <<"amqp:frame-size-too-small">>,
        'ConnectionForced' => <<"amqp:connection:forced">>,
        'ConnectionFramingError' => <<"amqp:connection:framing-error">>,
        'ConnectionRedirect' => <<"amqp:connection:redirect">>,
        'SessionWindowViolation' => <<"amqp:session:window-violation">>,
        'SessionErrantLink' => <<"amqp:session:errant-link">>,
        'SessionHandleInUse' => <<"amqp:session:handle-in-use">>,
        'SessionUnattachedHandle' => <<"amqp:session:unattached-handle">>,
        'LinkDetachForced' => <<"amqp:link:detach-forced">>,
        'LinkTransferLimitExceeded' => <<"amqp:link:transfer-limit-exceeded">>,
        'LinkMessageSizeExceeded' => <<"amqp:link:message-size-exceeded">>,
        'LinkRedirect' => <<"amqp:link:redirect">>,
        'LinkStolen' => <<"amqp:link:stolen">>,
        'TransactionUnknownId' => <<"amqp:transaction:unknown-id">>,
        'TransactionRollback' => <<"amqp:transaction:rollback">>,
        'TransactionTimeout' => <<"amqp:transaction:timeout">>
    }.

build(Code) -> build(Code, #{}).

build(Code, Fields) -> weida_amqp:failure(Fields#{code => Code, message => <<"why">>}).

kind(Code) -> maps:get(kind, build(Code)).

kind(Code, Condition) -> maps:get(kind, build(Code, #{condition => Condition})).

%% The status constants of the header, WEIDA_AMQP_E*, as {Code, Value}: the
%% code atom is the lower case of the suffix.
status_constants() ->
    [
        {binary_to_atom(string:lowercase(Suffix)), Value}
     || <<"WEIDA_AMQP_E", Suffix/binary>> := Value <- weida_amqp:constants(),
        binary:match(Suffix, <<"XPIRY_">>) =:= nomatch
    ].

the_family() ->
    Plain = maps:merge(client(), abi()),
    ?assertEqual(lists:sort(maps:keys(Plain)), lists:sort([kind(Code) || _ := Code <- Plain])),
    ?assertEqual(17, map_size(client())),
    ?assertEqual(5, map_size(abi())),
    ?assertEqual(28, map_size(weida_amqp:conditions())),
    ?assertEqual([], [K || K := _ <- Plain, is_map_key(K, weida_amqp:conditions())], "one kind would shadow another").

condition_table() ->
    ?assertEqual(conditions(), weida_amqp:conditions()),
    ?assertEqual(28, length(lists:usort(maps:values(weida_amqp:conditions())))).

every_constant() ->
    Constants = status_constants(),
    ?assertEqual(17 + 5, length(Constants)),
    Known = maps:values(maps:merge(client(), abi())),
    ?assertEqual(lists:sort(Known), lists:sort([Code || {Code, _} <- Constants])),
    [
        begin
            ?assertNotEqual('AmqpError', kind(Code), Code),
            % A code reads the same by its atom and by its number, of either
            % sign.
            ?assertEqual(weida_amqp:strerror(Code), weida_amqp:strerror(Value), Code),
            ?assertEqual(weida_amqp:strerror(Code), weida_amqp:strerror(-Value), Code),
            ?assertNotEqual(<<"unknown error">>, weida_amqp:strerror(Code), Code)
        end
     || {Code, Value} <- Constants
    ],
    ?assertEqual(<<"unknown error">>, weida_amqp:strerror(4242)).

condition_wins() ->
    [
        begin
            ?assertEqual('LinkStolen', kind(Code, <<"amqp:link:stolen">>)),
            ?assertEqual('ResourceLimitExceeded', kind(Code, <<"amqp:resource-limit-exceeded">>))
        end
     || Code <- [connection_closed, local]
    ],
    [?assertEqual(Kind, kind(local, Symbol)) || Kind := Symbol <- conditions()].

vendor_condition() ->
    % A symbol outside the specification's table has no kind of its own.
    ?assertEqual('Closed', kind(connection_closed, <<"com.microsoft:timeout">>)),
    ?assertEqual('Local', kind(local, <<"com.microsoft:timeout">>)),
    ?assertMatch(
        #{kind := 'Closed', condition := <<"com.microsoft:timeout">>},
        build(connection_closed, #{condition => <<"com.microsoft:timeout">>})
    ).

not_a_close() ->
    ?assertEqual('Io', kind(io, <<"amqp:link:stolen">>)).

client_side() ->
    ?assertMatch(
        #{kind := 'HandshakeTimeout', condition := <<"open">>}, build(handshake_timeout, #{condition => <<"open">>}),
        "the step"
    ),
    ?assertEqual('ConnectionGone', kind(connection_gone)).

read_alike() ->
    % The peer closing the connection is not a handle that was dropped, and
    % a deadline of the library is not the caller's own wait giving up.
    ?assertEqual('Closed', kind(connection_closed)),
    ?assertEqual('HandleClosed', kind(closed)),
    ?assertEqual('Timeout', kind(again)),
    ?assertEqual('HandshakeTimeout', kind(handshake_timeout)),
    ?assertEqual('Configuration', kind(configuration)),
    ?assertEqual('InvalidArgument', kind(inval)).

sasl_code() ->
    Auth = weida_amqp:constant('SASL_CODE_AUTH'),
    ?assertMatch(#{kind := 'Sasl', reason_code := Auth}, build(sasl, #{reason => Auth})),
    ?assertNot(is_map_key(reason_code, build(configuration, #{reason => Auth})), "only a Sasl carries one"),
    ?assertNot(is_map_key(reason, build(sasl, #{reason => Auth})), "the record's field is not passed on").

unknown_code() ->
    ?assertEqual(
        #{code => 4242, kind => 'AmqpError', message => <<"from a newer library">>},
        weida_amqp:failure(#{code => 4242, message => <<"from a newer library">>})
    ).

io_os_code() ->
    ?assertMatch(#{kind := 'Io', os_code := 111}, build(io, #{os_code => 111})),
    ?assertNot(is_map_key(os_code, build(again, #{os_code => 111})), "only Io carries one").

refused_option() ->
    {error, Failure} = weida_amqp:connection_options_validate(#{max_frame_size => 511}),
    ?assertMatch(#{kind := 'Configuration', code := configuration}, Failure),
    ?assertNotEqual(nomatch, binary:match(maps:get(message, Failure), <<"MIN-MAX-FRAME-SIZE">>)).

closed_reads_no_record() ->
    % An earlier failure of this thread leaves a record; the `closed` of a
    % dropped handle calls no C and must not read it.
    {error, _} = weida_amqp:connection_options_validate(#{max_frame_size => 511}),
    {ok, Context} = weida_amqp:context_owned(1),
    ok = weida_amqp:drop(Context),
    {error, Failure} = weida_amqp:connection_connect(Context, "127.0.0.1", 1, #{}, infinity),
    ?assertMatch(#{kind := 'HandleClosed', code := closed}, Failure),
    ?assertEqual(nomatch, binary:match(maps:get(message, Failure), <<"MIN-MAX-FRAME-SIZE">>)),
    ?assertNot(is_map_key(condition, Failure)).

callers_mistake() ->
    % A term of the wrong shape, an unknown key, a value the C type cannot
    % hold, a string with a NUL: refused before the library sees it.
    ?assertError(badarg, weida_amqp:connection_options_validate(#{colour => blue})),
    ?assertError(badarg, weida_amqp:connection_options_validate(#{max_frame_size => -1})),
    ?assertError(badarg, weida_amqp:connection_options_validate(#{max_frame_size => 1 bsl 40})),
    ?assertError(badarg, weida_amqp:connection_options_validate(#{container_id => <<"a", 0, "b">>})),
    ?assertError(badarg, weida_amqp:connection_options_validate(not_a_map)),
    ?assertError(badarg, weida_amqp:strerror(not_a_code)),
    ?assertError(badarg, weida_amqp:constant(<<"NOT_IN_THE_HEADER">>)).
