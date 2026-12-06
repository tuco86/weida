%% The TLS terms a caller gives, as the shared C builder takes them
%% (weida_core_tls): every form an application accepts, in order, and
%% badarg for the rest. Whether the library accepts the material is each
%% application's TLS tests' (weida_mqtt_tls_io_tests, ...). The unit tier:
%% no file is read, no socket.
-module(weida_core_tls_tests).

-include_lib("eunit/include/eunit.hrl").

-define(T, weida_core_tls).

tls_test_() ->
    weida_testing:tests([
        {"a caller's map becomes the terms the builder takes", fun terms/0},
        {"anchors are PEM, a file, DER certificates or a list of them, in order", fun anchors/0},
        {"an identity is a PEM pair or ssl's cert and key", fun identity/0},
        {"anything else is badarg", fun refused/0}
    ]).

der() -> <<48, 3, 2, 1, 7>>.

terms() ->
    ?assertEqual(
        #{
            ca => [{pem, <<"PEM">>}],
            identity => {<<"chain">>, <<"key">>},
            server_name => <<"localhost">>,
            verify => false
        },
        ?T:terms(#{
            ca => <<"PEM">>,
            identity => {<<"chain">>, <<"key">>},
            server_name => <<"localhost">>,
            verify => false,
            % `undefined` is no value, under any key.
            colour => undefined
        })
    ),
    ?assertEqual(#{}, ?T:terms(#{})).

anchors() ->
    CertPem = public_key:pem_encode([{'Certificate', der(), not_encrypted}]),
    ?assertEqual([{pem, <<"PEM">>}], ?T:anchors(<<"PEM">>)),
    ?assertEqual([{path, "ca.pem"}], ?T:anchors({cacertfile, "ca.pem"})),
    ?assertEqual(
        [{pem, <<"PEM">>}, {path, <<"ca.pem">>}, {pem, CertPem}],
        ?T:anchors([<<"PEM">>, {cacertfile, <<"ca.pem">>}, {cacerts, [der()]}])
    ),
    ?assertEqual([], ?T:anchors([])),
    ?assertEqual(CertPem, ?T:cert_pem(der())),
    ?assertEqual(<<CertPem/binary, CertPem/binary>>, ?T:cert_pem([der(), der()])).

identity() ->
    ?assertEqual({<<"chain">>, <<"key">>}, ?T:identity({<<"chain">>, <<"key">>})),
    KeyPem = public_key:pem_encode([{'ECPrivateKey', der(), not_encrypted}]),
    Expected = {?T:cert_pem([der()]), KeyPem},
    ?assertEqual(Expected, ?T:identity(#{cert => der(), key => {'ECPrivateKey', der()}})),
    ?assertEqual(Expected, ?T:identity([{cert, [der()]}, {key, {'ECPrivateKey', der()}}])),
    ?assertEqual(KeyPem, ?T:key_pem({'ECPrivateKey', der()})),
    [
        ?assertMatch(<<"-----BEGIN ", _/binary>>, ?T:key_pem({Type, der()}))
     || Type <- ['RSAPrivateKey', 'PrivateKeyInfo']
    ].

refused() ->
    [
        ?assertError(badarg, Call())
     || Call <- [
            fun() -> ?T:terms(not_a_map) end,
            fun() -> ?T:terms(#{colour => blue}) end,
            fun() -> ?T:terms(#{verify => yes}) end,
            fun() -> ?T:terms(#{ca => 42}) end,
            fun() -> ?T:anchors({cacerts, []}) end,
            fun() -> ?T:anchors([<<"PEM">>, 42]) end,
            fun() -> ?T:identity({only}) end,
            fun() -> ?T:identity(#{cert => der()}) end,
            fun() -> ?T:cert_pem([]) end,
            fun() -> ?T:cert_pem([der(), x]) end,
            fun() -> ?T:key_pem({'DSAPrivateKey', der()}) end,
            fun() -> ?T:key_pem({'ECPrivateKey', "not a binary"}) end
        ]
    ].
