%% TLS (mqtts) against a scripted peer that speaks TLS with OTP's ssl and
%% the throwaway certificates of weida_testing:tls_material/0: what is
%% trusted, what is refused, and what the client says about it. The peer
%% answers a CONNECT with a CONNACK and reads until the client goes; no
%% broker is involved, because the claim is the handshake. The Python
%% package's tests/integration/test_tls.py, as the JVM package's TlsTest.
%% Skipped where no openssl command line makes the certificates.
-module(weida_mqtt_tls_io_tests).

-include_lib("eunit/include/eunit.hrl").

tls_test_() ->
    Tests = [
        {"a server the client trusts is an encrypted connection", fun trusted/0},
        {"an authority is PEM, a file, DER certificates or a list", fun authorities/0},
        {"the host of the address is the default server name", fun default_server_name/0},
        {"a missing authority file is refused where the options are checked", fun missing_file/0},
        {"a server of another authority is not trusted", fun other_authority/0},
        {"a certificate for another name is not accepted", fun other_name/0},
        {"not verifying accepts any certificate", fun not_verifying/0},
        {"a client identity is presented when the server asks for one", fun identity/0},
        {"without the identity a server that asks for one refuses", fun no_identity/0},
        {"a private key that is not a key is refused", fun not_a_key/0}
    ],
    case material() of
        undefined ->
            io:format(user, "~s: ~b tests skipped: no openssl command line~n", [?MODULE, length(Tests)]),
            [];
        _ ->
            weida_testing:tests(Tests)
    end.

%% The certificates, made once per node.
material() ->
    case persistent_term:get({?MODULE, material}, none) of
        none ->
            Files = weida_testing:tls_material(),
            persistent_term:put({?MODULE, material}, Files),
            Files;
        Files ->
            Files
    end.

file(Name) -> maps:get(Name, material()).

pem(Name) ->
    {ok, Pem} = file:read_file(file(Name)),
    Pem.

ders(Name) -> [Der || {'Certificate', Der, _} <- public_key:pem_decode(pem(Name))].

%% A TLS peer with the server certificate; with RequireClient it asks for a
%% client certificate of the ca. Each connection reports {Ref, seen,
%% Protocol, PeerCert} to the test process.
tls_server(RequireClient) ->
    Self = self(),
    Ref = make_ref(),
    Client =
        case RequireClient of
            true -> [{verify, verify_peer}, {fail_if_no_peer_cert, true}, {cacertfile, file("ca.pem")}];
            false -> [{verify, verify_none}]
        end,
    Peer = weida_mqtt_peer:start_tls(
        fun(Link) ->
            {1, _, _} = weida_mqtt_peer:read(Link),
            Socket = weida_mqtt_peer:socket(Link),
            {ok, [{protocol, Protocol}]} = ssl:connection_information(Socket, [protocol]),
            PeerCert =
                case ssl:peercert(Socket) of
                    {ok, Der} -> Der;
                    {error, _} -> undefined
                end,
            Self ! {Ref, seen, Protocol, PeerCert},
            weida_mqtt_peer:send(Link, weida_mqtt_peer:connack()),
            weida_mqtt_peer:drain(Link)
        end,
        % The refusals these tests provoke are expected: no alert reports.
        [{certfile, file("server.pem")}, {keyfile, file("server.key")}, {log_level, none} | Client]
    ),
    {Peer, Ref}.

connect(Peer, Tls) ->
    {ok, Context} = weida_mqtt:context_owned(1),
    weida_mqtt:client_connect(
        Context,
        weida_mqtt_peer:address(Peer),
        #{client_id => <<"tls-1">>, tls => Tls, connect_timeout_ms => 5000},
        infinity
    ).

encrypted(Peer, Tls) ->
    {ok, {Client, Events}} = connect(Peer, Tls),
    ?assert(weida_mqtt:client_is_encrypted(Client)),
    ok = weida_mqtt:client_disconnect(Client, infinity),
    [weida_mqtt:drop(H) || H <- [Client, Events]].

trusted() ->
    {Peer, Ref} = tls_server(false),
    encrypted(Peer, #{ca => pem("ca.pem"), server_name => <<"localhost">>}),
    receive
        {Ref, seen, Protocol, _} -> ?assert(lists:member(Protocol, ['tlsv1.2', 'tlsv1.3']), Protocol)
    end,
    ?assertEqual([], weida_mqtt_peer:failures(Peer)),
    weida_mqtt_peer:close(Peer).

authorities() ->
    {Peer, _} = tls_server(false),
    [
        encrypted(Peer, Tls)
     || Tls <- [
            #{ca => {cacertfile, file("ca.pem")}, server_name => <<"localhost">>},
            #{ca => {cacerts, ders("ca.pem")}, server_name => <<"localhost">>},
            #{ca => [pem("other.pem"), {cacertfile, file("ca.pem")}], server_name => <<"localhost">>}
        ]
    ],
    weida_mqtt_peer:close(Peer).

default_server_name() ->
    % The certificate names 127.0.0.1, the host of the address.
    {Peer, _} = tls_server(false),
    encrypted(Peer, #{ca => pem("ca.pem")}),
    weida_mqtt_peer:close(Peer).

missing_file() ->
    Missing = file("ca.pem") ++ ".missing",
    ?assertMatch(
        {error, #{}}, weida_mqtt:connect_options_validate(#{tls => #{ca => {cacertfile, Missing}}})
    ).

other_authority() ->
    {Peer, _} = tls_server(false),
    {error, Failure} = connect(Peer, #{ca => pem("other.pem"), server_name => <<"localhost">>}),
    ?assertMatch(#{kind := 'Io'}, Failure),
    ?assertNotEqual(nomatch, binary:match(maps:get(message, Failure), <<"UnknownIssuer">>)),
    weida_mqtt_peer:close(Peer).

other_name() ->
    {Peer, _} = tls_server(false),
    {error, Failure} = connect(Peer, #{ca => pem("ca.pem"), server_name => <<"other.example">>}),
    ?assertMatch(#{kind := 'Io'}, Failure),
    ?assertNotEqual(nomatch, binary:match(maps:get(message, Failure), <<"not valid for name">>)),
    weida_mqtt_peer:close(Peer).

not_verifying() ->
    {Peer, _} = tls_server(false),
    encrypted(Peer, #{verify => false}),
    weida_mqtt_peer:close(Peer).

identity() ->
    {Peer, Ref} = tls_server(true),
    [ClientDer | _] = ders("client.pem"),
    [{KeyType, KeyDer, _}] = public_key:pem_decode(pem("client.key")),
    [
        encrypted(Peer, #{ca => pem("ca.pem"), identity => Identity, server_name => <<"localhost">>})
     || Identity <- [
            {pem("client.pem"), pem("client.key")},
            #{cert => ders("client.pem"), key => {KeyType, KeyDer}}
        ]
    ],
    [
        receive
            {Ref, seen, _, Presented} -> ?assertEqual(ClientDer, Presented)
        end
     || _ <- [1, 2]
    ],
    weida_mqtt_peer:close(Peer).

no_identity() ->
    {Peer, _} = tls_server(true),
    ?assertMatch({error, #{}}, connect(Peer, #{ca => pem("ca.pem"), server_name => <<"localhost">>})),
    weida_mqtt_peer:close(Peer).

not_a_key() ->
    Tls = #{
        ca => pem("ca.pem"),
        identity => {pem("client.pem"), <<"-----BEGIN PRIVATE KEY-----\nAAAA\n-----END PRIVATE KEY-----\n">>}
    },
    ?assertMatch({error, #{}}, weida_mqtt:connect_options_validate(#{tls => Tls})),
    ?assertError(badarg, weida_mqtt:connect_options_validate(#{tls => Tls#{ca => 42}})),
    ?assertError(badarg, weida_mqtt:connect_options_validate(#{tls => Tls#{identity => {only}}})),
    ?assertError(badarg, weida_mqtt:connect_options_validate(#{tls => Tls#{server_name => <<"local", 0>>}})),
    ?assertError(badarg, weida_mqtt:connect_options_validate(#{tls => Tls#{colour => blue}})).
