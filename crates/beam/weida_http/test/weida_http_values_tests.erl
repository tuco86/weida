%% The values: fields, methods, statuses, versions, URLs, bound addresses
%% and the constants. The Python package's tests/unit/test_values.py
%% (docs/libraries/http-beam.md section 5), as the JVM package's ValuesTest.
%% The unit tier: no socket.
-module(weida_http_values_tests).

-include_lib("eunit/include/eunit.hrl").
-include("weida_http.hrl").

values_test_() ->
    weida_testing:tests([
        {"names are case-insensitive and kept lowercased", fun names_lowercased/0},
        {"a name may repeat and order is kept", fun repeat_and_order/0},
        {"a missing name", fun missing_name/0},
        {"insert replaces every value of the name", fun insert_replaces/0},
        {"remove says whether there was one", fun remove_says/0},
        {"a map and pairs convert", fun map_and_pairs/0},
        {"values are octets", fun values_are_octets/0},
        {"the library judges what the wire cannot carry", fun library_judges/0},
        {"a wrong kind is badarg", fun wrong_kind/0},
        {"a sensitive value never prints", fun sensitive_never_prints/0},
        {"fields compare by content", fun compare_by_content/0},
        {"the nine methods are binaries", fun nine_methods/0},
        {"any token is a method", fun any_token/0},
        {"a non-token is refused as the library refuses it", fun non_token/0},
        {"a method that is no text is badarg", fun method_no_text/0},
        {"the six statuses are the library's", fun six_statuses/0},
        {"a status is classified by its hundreds", fun classified/0},
        {"a status outside three digits is refused", fun outside_three_digits/0},
        {"a status that is no integer is badarg", fun status_no_integer/0},
        {"the protocols and client authentications are the library's", fun enums/0},
        {"the default limits are the Rust library's", fun default_limits/0},
        {"the constants are the header's", fun constants/0},
        {"a url reads back its parts with the scheme's default port", fun url_parts/0},
        {"a port that is not the default is in the authority", fun url_port/0},
        {"an ipv6 host is without brackets, and in brackets in the authority", fun url_ipv6/0},
        {"a url the client cannot request is refused naming the rule", fun url_refused/0},
        {"a url is a value", fun url_value/0},
        {"a url that is no text is badarg", fun url_no_text/0},
        {"a bound address is host and port", fun bound_address/0}
    ]).

ok(Result) ->
    {ok, Value} = Result,
    Value.

names_lowercased() ->
    F = ok(weida_http:fields_append([], <<"Content-Type">>, <<"text/plain">>)),
    ?assertEqual(<<"text/plain">>, weida_http:fields_get(F, <<"CONTENT-type">>)),
    ?assertEqual(<<"text/plain">>, weida_http:fields_get(F, "content-TYPE")),
    ?assertEqual([{<<"content-type">>, <<"text/plain">>}], F).

repeat_and_order() ->
    F = ok(weida_http:fields_new([{"set-cookie", "a=1"}, {"accept", "*/*"}, {"Set-Cookie", "b=2"}])),
    ?assertEqual(<<"a=1">>, weida_http:fields_get(F, <<"set-cookie">>), "get is the first value"),
    ?assertEqual([<<"a=1">>, <<"b=2">>], weida_http:fields_get_all(F, <<"SET-COOKIE">>)),
    ?assertEqual([<<"set-cookie">>, <<"accept">>, <<"set-cookie">>], [N || {N, _} <- F]),
    ?assertEqual(3, length(F)).

missing_name() ->
    F = ok(weida_http:fields_new(#{<<"a">> => <<"1">>})),
    ?assertEqual(undefined, weida_http:fields_get(F, <<"b">>)),
    ?assertEqual(<<"x">>, weida_http:fields_get(F, <<"b">>, <<"x">>)),
    ?assertEqual([], weida_http:fields_get_all(F, <<"b">>)).

insert_replaces() ->
    F = ok(weida_http:fields_new([{"a", "1"}, {"b", "x"}, {"A", "2"}])),
    G = ok(weida_http:fields_insert(F, <<"a">>, <<"3">>)),
    ?assertEqual([<<"3">>], weida_http:fields_get_all(G, <<"a">>)),
    ?assertEqual(<<"x">>, weida_http:fields_get(G, <<"b">>)).

remove_says() ->
    F = ok(weida_http:fields_new(#{"a" => "1"})),
    {true, G} = weida_http:fields_remove(F, <<"A">>),
    ?assertMatch({false, []}, weida_http:fields_remove(G, <<"a">>)),
    ?assertEqual([], G).

map_and_pairs() ->
    ?assertEqual(
        {ok, [{<<"a">>, <<"1">>}, {<<"b">>, <<"2">>}]},
        weida_http:fields_new(#{<<"a">> => "1", <<"b">> => <<"2">>})
    ),
    % Fields convert as they are: a received list is fields too.
    F = ok(weida_http:fields_new([{"a", "1"}])),
    ?assertEqual({ok, F}, weida_http:fields_new(F)).

values_are_octets() ->
    % A value is octets (RFC 9110 section 5.5: characters of ISO-8859-1):
    % a string of characters up to 255 is its bytes, a binary as it is.
    F = ok(weida_http:fields_append([], <<"x">>, "caf\xe9")),
    ?assertEqual([{<<"x">>, <<"caf", 16#e9>>}], F),
    G = ok(weida_http:fields_append(F, <<"y">>, <<16#ff, 16#fe>>)),
    ?assertEqual(<<16#ff, 16#fe>>, weida_http:fields_get(G, <<"y">>)),
    % A character past 255 is no octet: no iodata.
    ?assertError(badarg, weida_http:fields_append([], <<"z">>, [16#2603])).

library_judges() ->
    [
        ?assertMatch(
            {error, #{kind := 'EncodeError', code := encode}},
            weida_http:fields_append([], Name, Value),
            {Name, Value}
        )
     || {Name, Value} <- [
            {<<"bad name">>, <<"x">>},
            {<<>>, <<"x">>},
            {<<"a">>, <<"line\r\nbreak">>},
            {<<"a">>, <<" padded ">>},
            {<<"a">>, <<"nul", 0>>}
        ]
    ],
    ?assertMatch({error, #{kind := 'EncodeError'}}, weida_http:fields_insert([], <<"bad name">>, <<"x">>)),
    ?assertMatch({error, #{kind := 'EncodeError'}}, weida_http:fields_new(#{<<"bad name">> => <<"x">>})),
    ?assertMatch(
        {error, #{kind := 'EncodeError'}}, weida_http:fields_append_sensitive([], <<"a">>, <<"\r\n">>)
    ).

wrong_kind() ->
    ?assertError(badarg, weida_http:fields_append([], 1, <<"x">>)),
    ?assertError(badarg, weida_http:fields_append([], <<"a">>, 1)),
    ?assertError(badarg, weida_http:fields_append([], <<"a">>, undefined)),
    % A name with a NUL never reaches the library.
    ?assertError(badarg, weida_http:fields_append([], <<"a", 0>>, <<"x">>)),
    ?assertError(badarg, weida_http:fields_new(["not a pair"])),
    ?assertError(badarg, weida_http:fields_new(not_fields)).

sensitive_never_prints() ->
    F0 = ok(weida_http:fields_append_sensitive([], <<"authorization">>, <<"Bearer secret">>)),
    F = ok(weida_http:fields_append(F0, <<"accept">>, <<"*/*">>)),
    Printed = iolist_to_binary(io_lib:format("~p ~w", [F, F])),
    ?assertEqual(nomatch, binary:match(Printed, <<"secret">>)),
    ?assertNotEqual(nomatch, binary:match(Printed, <<"*/*">>)),
    ?assertEqual(
        <<"Bearer secret">>,
        weida_http:fields_get(F, <<"authorization">>),
        "the value is still there to send"
    ),
    % Copied into new fields, it stays sensitive.
    G = ok(weida_http:fields_new(F)),
    ?assertMatch([{<<"authorization">>, {sensitive, _}}, _], G).

compare_by_content() ->
    ?assertEqual(weida_http:fields_new(#{"a" => "1"}), weida_http:fields_new([{"A", "1"}])),
    ?assertNotEqual(weida_http:fields_new(#{"a" => "1"}), weida_http:fields_new(#{"a" => "2"})).

nine_methods() ->
    Methods = [
        ?WEIDA_HTTP_GET,
        ?WEIDA_HTTP_HEAD,
        ?WEIDA_HTTP_POST,
        ?WEIDA_HTTP_PUT,
        ?WEIDA_HTTP_DELETE,
        ?WEIDA_HTTP_OPTIONS,
        ?WEIDA_HTTP_PATCH,
        ?WEIDA_HTTP_TRACE,
        ?WEIDA_HTTP_CONNECT
    ],
    ?assertEqual(
        [<<"GET">>, <<"HEAD">>, <<"POST">>, <<"PUT">>, <<"DELETE">>, <<"OPTIONS">>, <<"PATCH">>, <<"TRACE">>, <<"CONNECT">>],
        Methods
    ),
    [?assertEqual(ok, weida_http:method_check(M)) || M <- Methods].

any_token() ->
    ?assertEqual(ok, weida_http:method_check(<<"PROPFIND">>)),
    ?assertEqual(ok, weida_http:method_check("get"), "methods are case-sensitive tokens"),
    ?assertEqual(ok, weida_http:method_check(<<"M-SEARCH">>)).

non_token() ->
    [
        ?assertMatch({error, #{kind := 'EncodeError'}}, weida_http:method_check(Bad), Bad)
     || Bad <- [<<>>, <<"GE T">>, <<"GET\r\n">>, <<"G(T">>, <<"caf", 16#e9>>]
    ].

method_no_text() ->
    ?assertError(badarg, weida_http:method_check(get)),
    ?assertError(badarg, weida_http:method_check(42)).

six_statuses() ->
    ?assertEqual(
        [200, 204, 400, 404, 500, 501],
        [
            ?WEIDA_HTTP_STATUS_OK,
            ?WEIDA_HTTP_STATUS_NO_CONTENT,
            ?WEIDA_HTTP_STATUS_BAD_REQUEST,
            ?WEIDA_HTTP_STATUS_NOT_FOUND,
            ?WEIDA_HTTP_STATUS_INTERNAL_SERVER_ERROR,
            ?WEIDA_HTTP_STATUS_NOT_IMPLEMENTED
        ]
    ),
    [
        ?assertEqual(weida_http:constant(<<"STATUS_", Name/binary>>), Value)
     || {Name, Value} <- [
            {<<"OK">>, ?WEIDA_HTTP_STATUS_OK},
            {<<"NO_CONTENT">>, ?WEIDA_HTTP_STATUS_NO_CONTENT},
            {<<"BAD_REQUEST">>, ?WEIDA_HTTP_STATUS_BAD_REQUEST},
            {<<"NOT_FOUND">>, ?WEIDA_HTTP_STATUS_NOT_FOUND},
            {<<"INTERNAL_SERVER_ERROR">>, ?WEIDA_HTTP_STATUS_INTERNAL_SERVER_ERROR},
            {<<"NOT_IMPLEMENTED">>, ?WEIDA_HTTP_STATUS_NOT_IMPLEMENTED}
        ]
    ].

classified() ->
    [
        ?assertEqual(
            Expected,
            {
                weida_http:status_is_informational(Code),
                weida_http:status_is_success(Code),
                weida_http:status_is_redirection(Code)
            },
            Code
        )
     || {Code, Expected} <- [
            {100, {true, false, false}},
            {199, {true, false, false}},
            {200, {false, true, false}},
            {299, {false, true, false}},
            {301, {false, false, true}},
            {404, {false, false, false}},
            {999, {false, false, false}}
        ]
    ],
    ?assertEqual(ok, weida_http:status_check(204)).

outside_three_digits() ->
    [
        begin
            ?assertMatch({error, #{kind := 'ProtocolError'}}, weida_http:status_check(Code), Code),
            ?assertMatch({error, #{kind := 'ProtocolError'}}, weida_http:status_is_success(Code), Code)
        end
     || Code <- [0, 99, 1000, -1, 70000]
    ].

status_no_integer() ->
    [
        ?assertError(badarg, weida_http:status_check(Bad))
     || Bad <- ["200", <<"200">>, 200.0, true]
    ].

enums() ->
    ?assertEqual(
        [0, 1, 2, 3],
        [weida_http:constant(<<"PROTOCOL_", P/binary>>) || P <- [<<"AUTO">>, <<"HTTP1">>, <<"HTTP2">>, <<"HTTP3">>]]
    ),
    ?assertEqual(
        [0, 1, 2],
        [weida_http:constant(<<"CLIENT_AUTH_", A/binary>>) || A <- [<<"NONE">>, <<"OPTIONAL">>, <<"REQUIRED">>]]
    ),
    ?assertEqual(
        [0, 1, 2],
        [weida_http:constant(<<"VERSION_", V/binary>>) || V <- [<<"HTTP11">>, <<"HTTP2">>, <<"HTTP3">>]]
    ),
    % Every protocol is an atom the options take, and only those.
    [?assertEqual(ok, weida_http:client_options_validate(#{protocol => P})) || P <- [auto, http1, http2, http3]],
    ?assertError(badarg, weida_http:client_options_validate(#{protocol => 2})),
    ?assertError(badarg, weida_http:client_options_validate(#{protocol => <<"http2">>})).

default_limits() ->
    % Limits::DEFAULT, asserted equal in the C crate.
    ?assertEqual(64 * 1024, ?WEIDA_HTTP_DEFAULT_MAX_HEAD_BYTES),
    ?assertEqual(128, ?WEIDA_HTTP_DEFAULT_MAX_FIELDS),
    ?assertEqual(1024, ?WEIDA_HTTP_DEFAULT_MAX_CHUNK_LINE),
    ?assertEqual(16384, ?WEIDA_HTTP_DEFAULT_MAX_FRAME_SIZE).

constants() ->
    ?assertEqual(?WEIDA_HTTP_DEFAULT_MAX_HEAD_BYTES, weida_http:constant('DEFAULT_MAX_HEAD_BYTES')),
    ?assertEqual(?WEIDA_HTTP_DEFAULT_MAX_FIELDS, weida_http:constant("WEIDA_HTTP_DEFAULT_MAX_FIELDS")),
    ?assertEqual(?WEIDA_HTTP_DEFAULT_MAX_CHUNK_LINE, weida_http:constant(<<"DEFAULT_MAX_CHUNK_LINE">>)),
    ?assertEqual(?WEIDA_HTTP_DEFAULT_MAX_FRAME_SIZE, weida_http:constant(<<"DEFAULT_MAX_FRAME_SIZE">>)),
    ?assertError(badarg, weida_http:constant(<<"NO_SUCH_CONSTANT">>)),
    ?assertEqual(44, maps:size(weida_http:constants())).

url_parts() ->
    {ok, Url} = weida_http:url_parse(<<"http://example.test/a/b?c=d#frag">>),
    ?assertMatch(#{scheme := http, host := <<"example.test">>, port := 80}, Url),
    ?assertEqual(<<"/a/b?c=d">>, maps:get(path_and_query, Url), "a fragment is dropped"),
    ?assertEqual(<<"example.test">>, maps:get(authority, Url)),
    ?assertMatch({ok, #{port := 443}}, weida_http:url_parse("https://example.test")),
    ?assertMatch({ok, #{path_and_query := <<"/">>}}, weida_http:url_parse(<<"https://example.test">>)).

url_port() ->
    {ok, Url} = weida_http:url_parse(<<"http://127.0.0.1:8080/x">>),
    ?assertMatch(#{port := 8080, authority := <<"127.0.0.1:8080">>}, Url),
    ?assertEqual(<<"http://127.0.0.1:8080/x">>, weida_http:url_text(Url)).

url_ipv6() ->
    {ok, Url} = weida_http:url_parse(<<"https://[::1]:8443/">>),
    ?assertMatch(#{host := <<"::1">>, authority := <<"[::1]:8443">>}, Url).

url_refused() ->
    [
        begin
            {error, Failure} = weida_http:url_parse(Bad),
            ?assertMatch(#{kind := 'InvalidUrl', code := invalid_url}, Failure),
            ?assertNotEqual(<<>>, maps:get(message, Failure))
        end
     || Bad <- [
            <<"ftp://example.test/">>,
            <<"http://user:pw@example.test/">>,
            <<"example.test">>,
            <<"http://exa mple.test/">>,
            <<>>
        ]
    ].

url_value() ->
    % A parsed URL is a map: equal to one parsed from the same text, and its
    % text is the request's.
    {ok, Url} = weida_http:url_parse(<<"http://example.test/">>),
    ?assertEqual({ok, Url}, weida_http:url_parse(<<"http://example.test/">>)),
    ?assertEqual(<<"http://example.test/">>, weida_http:url_text(Url)),
    ?assertEqual({ok, Url}, weida_http:url_parse(weida_http:url_text(Url))).

url_no_text() ->
    ?assertError(badarg, weida_http:url_parse('http://example.test/')),
    ?assertError(badarg, weida_http:url_text(#{host => <<"x">>})).

bound_address() ->
    ?assertEqual({ok, {{127, 0, 0, 1}, 80}}, weida_http:bound({ok, {80, <<"127.0.0.1:80">>}})),
    ?assertEqual({ok, {{0, 0, 0, 0, 0, 0, 0, 1}, 443}}, weida_http:bound({ok, {443, <<"[::1]:443">>}})),
    Failure = {error, #{kind => 'Io'}},
    ?assertEqual(Failure, weida_http:bound(Failure)).
