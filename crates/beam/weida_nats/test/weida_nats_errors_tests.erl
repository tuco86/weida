%% The library's failure vocabulary as the kinds of one error map: the
%% family, the mapping from what the library recorded, and the fields every
%% failure carries. The Python package's tests/unit/test_errors.py, where a
%% class there is a `kind` here (docs/libraries/nats-beam.md section 3), as
%% the JVM package's ErrorsTest. The unit tier: no socket.
-module(weida_nats_errors_tests).

-include_lib("eunit/include/eunit.hrl").

errors_test_() ->
    weida_testing:tests([
        {"the family is the library's error enum and the ABI codes", fun the_family/0},
        {"a library constant is the kind of its name", fun constant_is_kind/0},
        {"the codes are the library's declaration order", fun declaration_order/0},
        {"the two failures of request reply are distinct kinds", fun request_reply/0},
        {"a failure carries its code, kind, message and record", fun fields/0},
        {"every status code is an atom carrying its R9 description", fun every_status_code/0},
        {"a caller's own wait giving up is a RequestTimeout", fun own_wait/0},
        {"the other ABI codes", fun other_abi/0},
        {"a code this package does not know is the base and says so", fun unknown_code/0},
        {"an Io failure carries the OS error, and only it", fun io_os_error/0},
        {"the bound and the rule are fields", fun bound_and_rule/0},
        {"a refused subject carries the rule it broke", fun refused_subject/0},
        {"a caller's mistake is badarg, an ABI refusal InvalidArgument", fun callers_mistake/0},
        {"the ABI codes record nothing and are not confused with an earlier failure", fun abi_records_nothing/0}
    ]).

%% The 25 kinds of the library's Error enum, in its declaration order, the
%% Python package's classes.
library() ->
    [
        'Io', 'Runtime', 'Decode', 'Encode', 'Protocol', 'Server', 'AuthenticationRequired',
        'NonceMissing', 'Signature', 'TlsRequired', 'TlsUnsupported', 'Tls', 'PayloadTooLarge',
        'ControlLineTooLong', 'HeadersUnsupported', 'NoResponders', 'RequestTimeout',
        'StaleConnection', 'HandshakeTimeout', 'WriteTimeout', 'ConnectionGone',
        'TooManySubscriptions', 'TooManyPendingRequests', 'InvalidSubject', 'Configuration'
    ].

%% The C ABI's own codes but EAGAIN.
abi() ->
    #{'InvalidArgument' => inval, 'Closed' => closed, 'Panic' => panic, 'Interrupted' => intr}.

%% The library's own codes, {Atom, Value}: the snake_case of each
%% WEIDA_NATS_E<NAME> below the ABI's 100, the atom a failure carries.
own() ->
    [
        {binary_to_atom(string:lowercase(Name)), V}
     || {<<"WEIDA_NATS_E", Name/binary>>, V} <- maps:to_list(weida_nats:constants()), V < 100
    ].

build(Code) -> build(Code, #{}).

build(Code, Record) -> weida_nats:failure(Record#{code => Code, message => <<"why">>}).

kind(Code) -> maps:get(kind, build(Code)).

the_family() ->
    Kinds = lists:usort([kind(Code) || {Code, _} <- own()] ++ [kind(C) || C <- maps:values(abi())]),
    ?assertEqual(lists:usort(library() ++ maps:keys(abi())), Kinds),
    ?assertEqual(25, length(library())).

constant_is_kind() ->
    % The Python package derives its classes from these constants and fails
    % its import on a constant with no class; here every constant's atom is
    % the NIF's (strerror/1 takes it) and its kind the CamelCase of its name.
    ?assertEqual(25, length(own())),
    [
        begin
            ?assertEqual(weida_nats:strerror(Value), weida_nats:strerror(Code), Code),
            Camel = iolist_to_binary([
                [string:uppercase(binary:part(W, 0, 1)), binary:part(W, 1, byte_size(W) - 1)]
             || W <- binary:split(atom_to_binary(Code), <<"_">>, [global])
            ]),
            ?assertEqual(binary_to_atom(Camel), kind(Code))
        end
     || {Code, Value} <- own()
    ].

declaration_order() ->
    ByValue = lists:keysort(2, own()),
    ?assertEqual(lists:seq(1, 25), [V || {_, V} <- ByValue]),
    ?assertEqual(library(), [kind(Code) || {Code, _} <- ByValue]).

request_reply() ->
    ?assertEqual('NoResponders', kind(no_responders)),
    ?assertEqual('RequestTimeout', kind(request_timeout)),
    ?assertNotEqual(kind(no_responders), kind(request_timeout)).

fields() ->
    Failure = weida_nats:failure(#{code => payload_too_large, message => <<"17 octets is above the bound">>}),
    ?assertEqual(
        #{kind => 'PayloadTooLarge', code => payload_too_large, message => <<"17 octets is above the bound">>},
        Failure
    ).

every_status_code() ->
    Codes = [{N, V} || {<<"WEIDA_NATS_E", _/binary>> = N, V} <- maps:to_list(weida_nats:constants())],
    ?assertEqual(30, length(Codes)),
    [
        begin
            Text = weida_nats:strerror(V),
            ?assert(is_binary(Text) andalso Text =/= <<>>, N),
            ?assertEqual(Text, weida_nats:strerror(-V), "either sign")
        end
     || {N, V} <- Codes
    ],
    [
        ?assertEqual(weida_nats:strerror(weida_nats:constant(Name)), weida_nats:strerror(Atom))
     || {Atom, Name} <- [{again, "EAGAIN"}, {intr, "EINTR"}, {inval, "EINVAL"}, {closed, "ECLOSED"}, {panic, "EPANIC"}]
    ],
    ?assertEqual(<<"unknown error">>, weida_nats:strerror(9999)),
    ?assertError(badarg, weida_nats:strerror(no_such_code)).

own_wait() ->
    % EAGAIN is not the library's RequestTimeout (a window that closed) but
    % means the same to the caller of a receive that ran out of time.
    ?assertMatch(#{kind := 'RequestTimeout', code := again}, build(again)).

other_abi() ->
    [?assertEqual(Kind, kind(Code)) || {Kind, Code} <- maps:to_list(abi())].

unknown_code() ->
    ?assertMatch(#{kind := 'NatsError', code := 4242, message := <<"why">>}, build(4242)).

io_os_error() ->
    ?assertMatch(#{kind := 'Io', os_code := 111}, build(io, #{os_code => 111})),
    ?assertNot(is_map_key(os_code, build(tls, #{os_code => 111}))).

bound_and_rule() ->
    ?assertMatch(#{max := 16}, build(payload_too_large, #{max => 16})),
    ?assertMatch(#{condition := <<"an empty token">>}, build(invalid_subject, #{condition => <<"an empty token">>})).

refused_subject() ->
    {error, Failure} = weida_nats:check_publish_subject(<<"a..b">>),
    ?assertMatch(#{kind := 'InvalidSubject', code := invalid_subject, condition := _}, Failure),
    ?assertNotEqual(<<>>, maps:get(message, Failure)).

callers_mistake() ->
    % A string with a NUL never reaches C: the NIF refuses it as badarg, the
    % Python package's ValueError. Octets that are not UTF-8 reach C, and its
    % refusal is the ABI's EINVAL.
    ?assertError(badarg, weida_nats:subject_matches(<<"a", 0, "b">>, <<"a">>)),
    ?assertError(badarg, weida_nats:check_queue_group(42)),
    ?assertMatch(
        {error, #{kind := 'InvalidArgument', code := inval}}, weida_nats:subject_matches(<<"a.", 255>>, <<"a">>)
    ).

abi_records_nothing() ->
    % An earlier failure of this thread leaves a record; a failure of the
    % ABI's own codes must not read it as its own.
    {error, #{condition := _}} = weida_nats:check_publish_subject(<<"a..b">>),
    {error, Failure} = weida_nats:subject_matches(<<"a.", 255>>, <<"a">>),
    ?assertMatch(#{kind := 'InvalidArgument'}, Failure),
    ?assertNot(is_map_key(condition, Failure)),
    ?assertNot(is_map_key(max, Failure)).
