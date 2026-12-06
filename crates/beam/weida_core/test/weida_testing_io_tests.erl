%% The integration tier of the shared test code (crates/beam/shared/testing):
%% the TLS material weida_testing:tls_material/0 makes with the `openssl`
%% command line is what the applications' TLS tests take it for. The CI's
%% image has the command (.zeughaus-ci/beam.Containerfile); a host without
%% it makes no material, and this test says so.
-module(weida_testing_io_tests).

-include_lib("eunit/include/eunit.hrl").
-include_lib("public_key/include/public_key.hrl").

weida_testing_io_test_() ->
    weida_testing:tests([
        {"the TLS material is two authorities and three certificates of ca", fun tls_material/0}
    ]).

tls_material() ->
    Files = weida_testing:tls_material(),
    ?assertNotEqual(undefined, Files),
    ?assertEqual(
        [
            "ca.key", "ca.pem", "client.key", "client.pem", "elsewhere.key", "elsewhere.pem",
            "other.key", "other.pem", "server.key", "server.pem"
        ],
        lists:sort(maps:keys(Files))
    ),
    Ca = cert(Files, "ca.pem"),
    Other = cert(Files, "other.pem"),
    ?assert(public_key:pkix_is_self_signed(Ca)),
    ?assert(public_key:pkix_is_self_signed(Other)),
    ?assertNot(public_key:pkix_is_issuer(cert(Files, "server.pem"), Other)),
    [
        ?assert(public_key:pkix_is_issuer(cert(Files, Leaf), Ca))
     || Leaf <- ["server.pem", "elsewhere.pem", "client.pem"]
    ],
    ?assertEqual(
        [{dNSName, "localhost"}, {iPAddress, <<127, 0, 0, 1>>}], alt_names(cert(Files, "server.pem"))
    ),
    ?assertEqual([{dNSName, "elsewhere.test"}], alt_names(cert(Files, "elsewhere.pem"))),
    ?assertEqual(weida_testing:client_subject(), common_name(cert(Files, "client.pem"))),
    [
        ?assertMatch([{_, _, not_encrypted}], pem(Files, Key))
     || Key <- ["ca.key", "other.key", "server.key", "elsewhere.key", "client.key"]
    ].

pem(Files, Name) ->
    {ok, Pem} = file:read_file(maps:get(Name, Files)),
    public_key:pem_decode(Pem).

cert(Files, Name) ->
    [{'Certificate', Der, not_encrypted}] = pem(Files, Name),
    public_key:pkix_decode_cert(Der, otp).

alt_names(#'OTPCertificate'{tbsCertificate = #'OTPTBSCertificate'{extensions = Extensions}}) ->
    hd([V || #'Extension'{extnID = ?'id-ce-subjectAltName', extnValue = V} <- Extensions]).

common_name(#'OTPCertificate'{tbsCertificate = #'OTPTBSCertificate'{subject = {rdnSequence, Rdns}}}) ->
    hd([
        value(V)
     || Rdn <- Rdns, #'AttributeTypeAndValue'{type = ?'id-at-commonName', value = V} <- Rdn
    ]).

value({utf8String, V}) -> binary_to_list(V);
value({printableString, V}) -> V;
value(V) when is_list(V) -> V.
