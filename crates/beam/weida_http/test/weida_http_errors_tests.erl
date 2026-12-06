%% The 14 variants of the Rust `Error` and the ABI's own codes as the kinds
%% of one error map: the family, the mapping from what the library
%% recorded, and the fields each failure carries. The Python package's
%% tests/unit/test_errors.py, where a class there is a `kind` here
%% (docs/libraries/http-beam.md section 6), as the JVM package's
%% ErrorsTest. The unit tier: no socket.
-module(weida_http_errors_tests).

-include_lib("eunit/include/eunit.hrl").

errors_test_() ->
    weida_testing:tests([
        {"the family is the 14 variants and the ABI codes", fun the_family/0},
        {"every code of the header has a kind", fun every_code_has_a_kind/0},
        {"a code is its kind", fun a_code_is_its_kind/0},
        {"every status code is an atom carrying its R9 description", fun every_status_code/0},
        {"a failure carries its code, kind and message and nothing it does not have",
            fun fields/0},
        {"a code the header does not have is the base and says so", fun unknown_code/0},
        {"an Io failure keeps the OS error, and only an Io failure", fun io_keeps_os_error/0},
        {"a Reset keeps its code and a TooLarge its cap", fun reset_and_too_large/0},
        {"the condition is kept", fun condition/0},
        {"a caller's own wait giving up is a Timeout", fun own_wait/0},
        {"a URL the library refuses names the rule", fun refused_url/0},
        {"a closed handle reads no record and is not confused with an earlier failure",
            fun closed_reads_no_record/0},
        {"a caller's mistake is badarg, an ABI refusal InvalidArgument", fun callers_mistake/0}
    ]).

%% The Rust `Error` variants by the kind that carries each, in the
%% library's code order (docs/c/http.md: codes 1 to 14).
variants() ->
    [
        {io, 'Io'},
        {runtime, 'Runtime'},
        {decode, 'DecodeError'},
        {encode, 'EncodeError'},
        {tls, 'Tls'},
        {timeout, 'Timeout'},
        {protocol, 'ProtocolError'},
        {reset, 'Reset'},
        {going_away, 'GoingAway'},
        {connection_closed, 'ConnectionClosed'},
        {too_large, 'TooLarge'},
        {unsupported, 'Unsupported'},
        {configuration, 'Configuration'},
        {invalid_url, 'InvalidUrl'}
    ].

%% What the C ABI adds: its own codes (R9).
abi() ->
    [
        {again, 'Timeout'},
        {intr, 'Interrupted'},
        {inval, 'InvalidArgument'},
        {closed, 'Closed'},
        {panic, 'Panic'}
    ].

kind(Code) -> maps:get(kind, weida_http:failure(#{code => Code, message => <<"why">>})).

the_family() ->
    Kinds = lists:usort([kind(Code) || {Code, _} <- variants() ++ abi()]),
    Expected = lists:usort(
        [K || {_, K} <- variants()] ++ ['InvalidArgument', 'Closed', 'Panic', 'Interrupted']
    ),
    ?assertEqual(Expected, Kinds),
    ?assertEqual(18, length(Kinds)).

every_code_has_a_kind() ->
    % The NIF names a code by its constant's suffix, lowercased (EGOING_AWAY
    % is going_away), as strerror/1 takes it.
    Codes = [
        {binary_to_atom(string:lowercase(Suffix)), V}
     || {<<"WEIDA_HTTP_E", Suffix/binary>>, V} <- maps:to_list(weida_http:constants())
    ],
    ?assertEqual(lists:seq(1, 14), lists:sort([V || {_, V} <- Codes, V < 100])),
    [?assertNotEqual('HttpError', kind(Atom), Atom) || {Atom, _} <- Codes],
    ?assertEqual(
        lists:sort([C || {C, _} <- variants() ++ abi()]), lists:sort([A || {A, _} <- Codes])
    ).

a_code_is_its_kind() ->
    [?assertEqual(Kind, kind(Code), Code) || {Code, Kind} <- variants() ++ abi()].

every_status_code() ->
    Seen = [
        begin
            Atom = binary_to_atom(string:lowercase(Suffix)),
            ?assertEqual(weida_http:strerror(Value), weida_http:strerror(Atom), Suffix),
            ?assertEqual(weida_http:strerror(Value), weida_http:strerror(-Value)),
            ?assertNotEqual(<<"unknown error">>, weida_http:strerror(Value), Suffix)
        end
     || {<<"WEIDA_HTTP_E", Suffix/binary>>, Value} <- maps:to_list(weida_http:constants())
    ],
    ?assertEqual(14 + 5, length(Seen), "one atom per R9 code, no more"),
    ?assertEqual(<<"unknown error">>, weida_http:strerror(9999)),
    ?assertError(badarg, weida_http:strerror(no_such_code)).

fields() ->
    ?assertEqual(
        #{code => protocol, kind => 'ProtocolError', message => <<"why">>},
        weida_http:failure(#{code => protocol, message => <<"why">>, reason => 0})
    ),
    % A record's fields stay only on the kind that carries them.
    Failure = weida_http:failure(#{
        code => decode, message => <<"x">>, reason => 7, os_code => 111, max => 4
    }),
    ?assertEqual(#{code => decode, kind => 'DecodeError', message => <<"x">>}, Failure).

unknown_code() ->
    Failure = weida_http:failure(#{code => 77, message => <<"unheard of">>}),
    ?assertEqual(#{code => 77, kind => 'HttpError', message => <<"unheard of">>}, Failure).

io_keeps_os_error() ->
    ?assertMatch(
        #{kind := 'Io', os_code := 111},
        weida_http:failure(#{code => io, message => <<"refused">>, os_code => 111})
    ),
    ?assertNot(
        is_map_key(os_code, weida_http:failure(#{code => timeout, message => <<"x">>, os_code => 111})),
        "only Io carries one"
    ).

reset_and_too_large() ->
    ?assertMatch(
        #{kind := 'Reset', reason_code := 8},
        weida_http:failure(#{code => reset, message => <<"reset">>, reason => 8})
    ),
    ?assertMatch(
        #{kind := 'TooLarge', max := 4},
        weida_http:failure(#{code => too_large, message => <<"too large">>, reason => 0, max => 4})
    ),
    ?assertNot(is_map_key(reason_code, weida_http:failure(#{code => too_large, message => <<>>, reason => 0}))).

condition() ->
    ?assertMatch(
        #{kind := 'Timeout', condition := <<"the TCP connect">>},
        weida_http:failure(#{code => timeout, message => <<"slow">>, condition => <<"the TCP connect">>})
    ).

own_wait() ->
    % `again` is not the library's Timeout (a step that ran out) but means
    % the same to the caller of a call with a deadline.
    ?assertEqual('Timeout', kind(again)),
    ?assertEqual(again, maps:get(code, weida_http:failure(#{code => again, message => <<>>}))).

refused_url() ->
    {error, Failure} = weida_http:url_parse(<<"ftp://example.test/">>),
    ?assertMatch(#{kind := 'InvalidUrl', code := invalid_url}, Failure),
    ?assertNotEqual(nomatch, binary:match(maps:get(message, Failure), <<"ftp">>)).

closed_reads_no_record() ->
    % An earlier failure of this thread leaves a record; the `closed` of a
    % dropped handle calls no C and must not read it.
    {error, _} = weida_http:url_parse(<<"ftp://example.test/">>),
    {ok, Client} = weida_http:client_new(),
    ok = weida_http:drop(Client),
    {error, Failure} = weida_http:client_request(Client, <<"GET">>, <<"http://127.0.0.1:1/">>, infinity),
    ?assertMatch(#{kind := 'Closed', code := closed}, Failure),
    ?assertEqual(nomatch, binary:match(maps:get(message, Failure), <<"ftp">>)),
    ?assertNot(is_map_key(condition, Failure)).

callers_mistake() ->
    % A string with an interior NUL never reaches C: it is a caller's
    % mistake, refused before the library sees it.
    ?assertError(badarg, weida_http:url_parse(<<"http://a/", 0>>)),
    ?assertError(badarg, weida_http:url_parse(not_text)),
    {ok, Server} = weida_http:server_new(),
    {error, Failure} = weida_http:server_bind_tcp(Server, <<"localhost:80">>, infinity),
    ?assertMatch(#{kind := 'InvalidArgument', code := inval}, Failure),
    weida_http:drop(Server).
