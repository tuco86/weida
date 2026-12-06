%% The values a caller builds and reads: TLS terms, raw messages, what a
%% broadcast became, the protocol names, the constants, and the
%% conversions of Erlang terms to the C ABI's argument shapes. The Python
%% package's tests/unit/test_values.py and test_convert.py, as the JVM
%% package's ValuesTest and ConvertTest. The unit tier: no socket beyond
%% inproc://.
-module(weida_nng_values_tests).

-include_lib("eunit/include/eunit.hrl").
-include("weida_nng.hrl").

%% A self-signed EC certificate made once for these tests (valid for a
%% century), the Python package's: the library checks that a CA holds PEM
%% certificates, and this is one.
-define(CERTIFICATE, <<
    "-----BEGIN CERTIFICATE-----\n"
    "MIIBczCCARigAwIBAgIUJxxy9F2cEc/t87YwZ1egYU1gPdUwCgYIKoZIzj0EAwIw\n"
    "HjEcMBoGA1UEAwwTd2VpZGEgbm5nIHVuaXQgdGVzdDAgFw0yNjEyMDUwNTI4MzBa\n"
    "GA8yMTI2MTExMTA1MjgzMFowHjEcMBoGA1UEAwwTd2VpZGEgbm5nIHVuaXQgdGVz\n"
    "dDBZMBMGByqGSM49AgEGCCqGSM49AwEHA0IABFnP6KVdVIGEjIaKM5Tj5Be+Gcgf\n"
    "aBHsm9i9G9DTPP/Ij5W0BJGl5qOt15XauXQK9pi4GMzt1JYQtzHL1b6iPYmjMjAw\n"
    "MB0GA1UdDgQWBBQ/brxWRsOV8jI84OwjJf9BW4T5+jAPBgNVHRMBAf8EBTADAQH/\n"
    "MAoGCCqGSM49BAMCA0kAMEYCIQCPiN4OUfV9jpH+IMD8xXPA3y/DQibdoXY5ndwO\n"
    "KStVWwIhAMgxBl7SGVJnH/5+q34KFiRNuwU8GFBZYyvsMRYwIq4D\n"
    "-----END CERTIFICATE-----\n"
>>).

values_test_() ->
    weida_testing:tests([
        {"tls defaults to required authentication and nothing else", fun tls_default/0},
        {"the modes are the library's constants", fun modes/0},
        {"a ca that holds no pem certificate is refused where it is checked", fun not_pem/0},
        {"a ca as pem, der certificates or a list of them is accepted", fun authorities/0},
        {"the key is write only", fun write_only_key/0},
        {"the server name is text without a nul", fun server_name/0},
        {"options carry the tls they were given", fun options_carry_tls/0},
        {"a listener needs a certificate and a mode needs an authority", fun tls_roles/0},
        {"a message goes out header first and comes back as it arrived", fun message_round_trip/0},
        {"a message is a header and a body, nothing else", fun message_shape/0},
        {"a broadcast counts both numbers", fun broadcast/0},
        {"the protocol names are the eleven the library has", fun protocol_names/0},
        {"the protocol constants are the wire values", fun wire_values/0},
        {"the constants are the header's", fun constants/0},
        {"a nul character is refused, not truncated", fun nul/0},
        {"empty bytes are not none", fun empty_bytes/0},
        {"integers are held to their c type", fun c_types/0},
        {"a payload is bytes", fun payload/0}
    ]).

tls(Tls) ->
    {ok, #{tls := Read}} = weida_nng:socket_options_validate(#{tls => Tls}),
    Read.

tls_default() ->
    ?assertEqual(
        #{auth_mode => required, has_ca => false, has_cert => false, has_key => false, has_server_name => false},
        tls(#{})
    ).

modes() ->
    ?assertEqual(0, weida_nng:constant(<<"TLS_AUTH_MODE_NONE">>)),
    [?assertMatch(#{auth_mode := Mode}, tls(#{auth_mode => Mode})) || Mode <- [none, optional, required]],
    ?assertError(badarg, weida_nng:socket_options_validate(#{tls => #{auth_mode => 7}})),
    ?assertError(badarg, weida_nng:socket_options_validate(#{tls => #{auth_mode => sometimes}})).

not_pem() ->
    ?assertMatch(
        {error, #{kind := 'EINVAL'}},
        weida_nng:socket_options_validate(#{tls => #{ca => <<"this is not a certificate">>}})
    ).

authorities() ->
    ?assertMatch(#{has_ca := true}, tls(#{ca => ?CERTIFICATE})),
    ?assertMatch(#{has_ca := true}, tls(#{ca => [?CERTIFICATE, ?CERTIFICATE]})),
    [{'Certificate', Der, not_encrypted}] = public_key:pem_decode(?CERTIFICATE),
    ?assertMatch(#{has_ca := true}, tls(#{ca => {cacerts, [Der]}})),
    % A PEM text without its last line break still starts the next anchor's
    % line.
    Trimmed = string:trim(?CERTIFICATE, trailing),
    ?assertMatch(#{has_ca := true}, tls(#{ca => [Trimmed, ?CERTIFICATE]})).

write_only_key() ->
    Read = tls(#{identity => {?CERTIFICATE, <<"-----BEGIN PRIVATE KEY-----\n">>}, auth_mode => none}),
    ?assertMatch(#{has_cert := true, has_key := true}, Read),
    ?assertNot(maps:is_key(key, Read), "nothing reads the key back").

server_name() ->
    ?assertMatch(#{has_server_name := true}, tls(#{server_name => <<"localhost">>})),
    ?assertMatch(#{has_server_name := true}, tls(#{server_name => "localhost"})),
    ?assertError(badarg, weida_nng:socket_options_validate(#{tls => #{server_name => 7}})),
    ?assertError(badarg, weida_nng:socket_options_validate(#{tls => #{server_name => <<"local", 0, "host">>}})).

options_carry_tls() ->
    ?assertEqual(
        #{auth_mode => required, has_ca => true, has_cert => false, has_key => false, has_server_name => true},
        tls(#{ca => ?CERTIFICATE, server_name => <<"localhost">>})
    ).

tls_roles() ->
    % The same terms serve both roles, and each role is judged for itself.
    ?assertMatch({error, #{kind := 'EINVAL'}}, weida_nng:tls_config_validate(#{auth_mode => none}, listen)),
    ?assertEqual(ok, weida_nng:tls_config_validate(#{auth_mode => none}, dial)),
    ?assertMatch({error, #{kind := 'EINVAL'}}, weida_nng:tls_config_validate(#{}, dial)),
    ?assertEqual(ok, weida_nng:tls_config_validate(#{ca => ?CERTIFICATE}, dial)),
    ?assertError(badarg, weida_nng:tls_config_validate(#{}, both)).

message_round_trip() ->
    Context = weida_nng_io:context(),
    Push = weida_nng_io:held(element(2, weida_nng:raw_socket_open(Context, push))),
    Pull = weida_nng_io:held(element(2, weida_nng:raw_socket_open(Context, pull))),
    Url = <<"inproc://message-round-trip">>,
    {ok, Url} = weida_nng:socket_listen(Pull, Url, infinity),
    {ok, _} = weida_nng:socket_dial(Push, Url, infinity),
    {ok, Pipe} = weida_nng:socket_send(Push, #{header => <<0, 0, 0, 7>>, body => <<"body">>}, infinity),
    ?assert(is_integer(Pipe)),
    {ok, {_From, Arrived}} = weida_nng:socket_recv(Pull, infinity),
    % A raw receive is the message as it arrived: the header words in front
    % of the body.
    ?assertEqual(#{header => <<>>, body => <<0, 0, 0, 7, "body">>}, Arrived),
    {ok, _} = weida_nng:socket_send(Push, #{}, infinity),
    ?assertMatch({ok, {_, #{header := <<>>, body := <<>>}}}, weida_nng:socket_recv(Pull, infinity)),
    weida_nng_io:done(Context).

message_shape() ->
    Context = weida_nng_io:context(),
    {ok, Push} = weida_nng:raw_socket_open(Context, push),
    ?assertError(badarg, weida_nng:socket_send(Push, #{body => <<>>, pipe => 1}, 0)),
    ?assertError(badarg, weida_nng:socket_send(Push, #{body => not_bytes}, 0)),
    weida_nng_io:done(Context).

broadcast() ->
    Context = weida_nng_io:context(),
    Pub = weida_nng_io:socket(pub, Context),
    ?assertEqual({ok, #{queued => 0, dropped => 0}}, weida_nng:socket_send(Pub, <<"nobody">>, 0)),
    weida_nng_io:done(Context).

protocol_names() ->
    ?assertEqual(
        [bus, pair0, pair1, pub, pull, push, rep, req, respondent, sub, surveyor],
        lists:sort(maps:keys(weida_nng:protocols()))
    ).

wire_values() ->
    ?assertMatch(#{req := 16#30, rep := 16#31, pair1 := 16#11, bus := 16#70}, weida_nng:protocols()).

constants() ->
    C = fun weida_nng:constant/1,
    ?assertEqual(?WEIDA_NNG_DEFAULT_MAX_SOCKETS, C(<<"DEFAULT_MAX_SOCKETS">>)),
    ?assertEqual(?WEIDA_NNG_DEFAULT_MAX_PIPES, C(<<"DEFAULT_MAX_PIPES">>)),
    ?assertEqual(?WEIDA_NNG_DEFAULT_RECV_MAX_SIZE, C(<<"DEFAULT_RECV_MAX_SIZE">>)),
    ?assertEqual(?WEIDA_NNG_MAX_QUEUE_DEPTH, C(<<"MAX_QUEUE_DEPTH">>)),
    ?assertEqual(?WEIDA_NNG_NNG_MAX_TTL, C(<<"NNG_MAX_TTL">>)),
    ?assertEqual(?WEIDA_NNG_SPEC_MAX_TTL, C(<<"SPEC_MAX_TTL">>)),
    ?assertEqual(?WEIDA_NNG_MAXADDRLEN, C(<<"MAXADDRLEN">>)),
    ?assertEqual(?WEIDA_NNG_DEFAULT_CLOSE_BUDGET_MS, C(<<"DEFAULT_CLOSE_BUDGET_MS">>)),
    ?assertEqual(?WEIDA_NNG_DEFAULT_SURVEY_TIME_MS, C(<<"DEFAULT_SURVEY_TIME_MS">>)),
    ?assertEqual(?WEIDA_NNG_DEFAULT_RESEND_TIME_MS, C(<<"DEFAULT_RESEND_TIME_MS">>)),
    ?assertEqual(?WEIDA_NNG_DEFAULT_HANDSHAKE_TIMEOUT_MS, C(<<"DEFAULT_HANDSHAKE_TIMEOUT_MS">>)),
    ?assertEqual(?WEIDA_NNG_PIPE_QUEUE_CAPACITY, C('WEIDA_NNG_PIPE_QUEUE_CAPACITY')),
    ?assertEqual(C("PROTOCOL_REQ"), maps:get(req, weida_nng:protocols())),
    ?assertError(badarg, C(<<"NO_SUCH_CONSTANT">>)),
    % Every name is the header's, with its prefix.
    [?assertMatch(<<"WEIDA_NNG_", _/binary>>, Name) || Name <- maps:keys(weida_nng:constants())].

nul() ->
    Context = weida_nng_io:context(),
    Pull = weida_nng_io:socket(pull, Context),
    ?assertError(badarg, weida_nng:socket_dial_nonblocking(Pull, <<"inproc://a", 0, "b">>)),
    weida_nng_io:done(Context).

empty_bytes() ->
    % R7: an empty prefix is a prefix (it admits everything), not none.
    Context = weida_nng_io:context(),
    Sub = weida_nng_io:socket(sub, Context),
    ok = weida_nng:sub_socket_subscribe(Sub, <<>>),
    ?assertEqual({ok, [<<>>]}, weida_nng:sub_socket_subscriptions(Sub)),
    weida_nng_io:done(Context).

c_types() ->
    Context = weida_nng_io:context(),
    {ok, Raw} = weida_nng:raw_socket_open(Context, pub),
    ?assertError(badarg, weida_nng:raw_socket_send_to_all_excluding(Raw, 1 bsl 32, #{})),
    ?assertError(badarg, weida_nng:raw_socket_send_to_all_excluding(Raw, -1, #{})),
    ?assertMatch({ok, _}, weida_nng:raw_socket_send_to_all_excluding(Raw, (1 bsl 32) - 1, #{})),
    ?assertError(badarg, weida_nng:socket_options_validate(#{max_pipes => 1 bsl 64})),
    ?assertError(badarg, weida_nng:context_owned(-1)),
    ?assertError(badarg, weida_nng:context_new(#{max_sockets => 1 bsl 64})),
    weida_nng_io:done(Context).

payload() ->
    % A body is iodata, bytes either way; anything else is badarg.
    Context = weida_nng_io:context(),
    Pub = weida_nng_io:socket(pub, Context),
    ?assertMatch({ok, _}, weida_nng:socket_send(Pub, [<<"a">>, "b"], 0)),
    ?assertError(badarg, weida_nng:socket_send(Pub, body, 0)),
    ?assertError(badarg, weida_nng:socket_send(Pub, [1024], 0)),
    weida_nng_io:done(Context).
