%% TLS (`amqps`) against the scripted peer speaking TLS with OTP's ssl and
%% the throwaway certificates of weida_testing:tls_material/0, and the SASL
%% mechanism that goes with it: what is trusted, what is refused, and what
%% the client says about itself. TLS reaches the connection in the two ways
%% of Part 5 section 5.2: `direct` (a TLS listener, what `amqps` means) and
%% `layered` (the TLS protocol header in the clear, then TLS on the same
%% socket, then the protocol header again inside it). The peer answers the
%% handshake and a `begin` and reads until the client goes; the claim is
%% the handshake. The Python package's tests/integration/test_tls.py, as the
%% JavaScript and JVM packages' TLS tests. Skipped where no openssl command
%% line makes the certificates.
-module(weida_amqp_tls_io_tests).

-include_lib("eunit/include/eunit.hrl").

tls_test_() ->
    Tests = [
        {"a server the client trusts is an encrypted connection", fun trusted/0},
        {"layered TLS is negotiated in band", fun layered/0},
        {"an authority is PEM, a file, DER certificates or a list", fun authorities/0},
        {"the host of the connection is the default server name", fun default_server_name/0},
        {"a server of another authority is not trusted", fun other_authority/0},
        {"a certificate for another name is not accepted", fun other_name/0},
        {"the server name can be set on the connection instead", fun connection_server_name/0},
        {"not verifying accepts any certificate", fun not_verifying/0},
        {"verifying with no authority is refused before a socket is opened", fun no_authority/0},
        {"a missing authority file is refused", fun missing_file/0},
        {"a private key that is not a key is refused", fun not_a_key/0},
        {"a mode without terms is refused", fun mode_without_terms/0},
        {"a client identity is presented and EXTERNAL authenticates with it", fun external/0},
        {"an EXTERNAL authorization identity is the initial response", fun authorization_identity/0},
        {"without the identity a server that asks for one refuses", fun no_identity/0}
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

%% A TLS peer in Mode with the server certificate that serves a session;
%% with RequireClient it asks for a client certificate of the ca, with Sasl
%% it offers that mechanism first. Each connection reports {Ref, seen,
%% #{protocol, peer_cert, sasl}} to the test.
tls_server(Mode, RequireClient, Sasl) ->
    Self = self(),
    Ref = make_ref(),
    Client =
        case RequireClient of
            true -> [{verify, verify_peer}, {fail_if_no_peer_cert, true}, {cacertfile, file("ca.pem")}];
            false -> [{verify, verify_none}]
        end,
    Peer = weida_amqp_peer:start_tls(
        fun(Link) ->
            #{socket := Socket} = Link,
            {ok, [{protocol, Protocol}]} = ssl:connection_information(Socket, [protocol]),
            PeerCert =
                case ssl:peercert(Socket) of
                    {ok, Der} -> Der;
                    {error, _} -> undefined
                end,
            Seen =
                case Sasl of
                    undefined -> undefined;
                    _ -> weida_amqp_peer:sasl(Link, Sasl)
                end,
            Self ! {Ref, seen, #{protocol => Protocol, peer_cert => PeerCert, sasl => Seen}},
            weida_amqp_peer:handshake(Link),
            weida_amqp_peer:answer_begin(Link),
            weida_amqp_peer:expect_close(Link)
        end,
        % The refusals these tests provoke are expected: no alert reports.
        [{certfile, file("server.pem")}, {keyfile, file("server.key")}, {log_level, none} | Client],
        Mode
    ),
    {Peer, Ref}.

tls_server() -> tls_server(direct, false, undefined).

connect(Peer, Tls) -> connect(Peer, Tls, #{}).

connect(Peer, Tls, Options) ->
    weida_amqp:connect(
        "127.0.0.1",
        weida_amqp_peer:port(Peer),
        Options#{container_id => <<"tls">>, handshake_timeout_ms => 5000, tls => Tls},
        infinity
    ).

%% A connection that begins a session and closes.
encrypted(Peer, Tls) -> encrypted(Peer, Tls, #{}).

encrypted(Peer, Tls, Options) ->
    {ok, Connection} = connect(Peer, Tls, Options),
    {ok, _Session} = weida_amqp:connection_begin(Connection, infinity),
    % The terms were spent building the connection; the mode says how TLS
    % was reached.
    #{tls_mode := Mode} = weida_amqp:connection_get_options(Connection),
    ?assertEqual(maps:get(tls_mode, Options, direct), Mode),
    ok = weida_amqp:connection_close(Connection, infinity).

seen(Ref) ->
    receive
        {Ref, seen, Seen} -> Seen
    end.

trusted() ->
    {Peer, Ref} = tls_server(),
    encrypted(Peer, #{ca => pem("ca.pem"), server_name => <<"localhost">>}),
    #{protocol := Protocol} = seen(Ref),
    ?assert(lists:member(Protocol, ['tlsv1.2', 'tlsv1.3']), Protocol),
    ?assertEqual([], weida_amqp_peer:failures(Peer)),
    weida_amqp_peer:close(Peer).

layered() ->
    {Peer, Ref} = tls_server(layered, false, undefined),
    encrypted(Peer, #{ca => pem("ca.pem"), server_name => <<"localhost">>}, #{tls_mode => layered}),
    #{protocol := Protocol} = seen(Ref),
    ?assert(lists:member(Protocol, ['tlsv1.2', 'tlsv1.3']), Protocol),
    ?assertEqual([], weida_amqp_peer:failures(Peer)),
    weida_amqp_peer:close(Peer).

authorities() ->
    {Peer, _} = tls_server(),
    [
        encrypted(Peer, Tls)
     || Tls <- [
            #{ca => {cacertfile, file("ca.pem")}, server_name => <<"localhost">>},
            #{ca => {cacerts, ders("ca.pem")}, server_name => <<"localhost">>},
            #{ca => [pem("other.pem"), {cacertfile, file("ca.pem")}], server_name => <<"localhost">>}
        ]
    ],
    ?assertEqual(3, weida_amqp_peer:connections(Peer)),
    ?assertEqual([], weida_amqp_peer:failures(Peer)),
    weida_amqp_peer:close(Peer).

default_server_name() ->
    % The certificate names 127.0.0.1, the host of the connection.
    {Peer, _} = tls_server(),
    encrypted(Peer, #{ca => pem("ca.pem")}),
    weida_amqp_peer:close(Peer).

other_authority() ->
    {Peer, _} = tls_server(),
    {error, Failure} = connect(Peer, #{ca => pem("other.pem"), server_name => <<"localhost">>}),
    ?assertMatch(#{kind := 'Tls'}, Failure),
    ?assertNotEqual(nomatch, binary:match(maps:get(message, Failure), <<"UnknownIssuer">>)),
    weida_amqp_peer:close(Peer).

other_name() ->
    {Peer, _} = tls_server(),
    {error, Failure} = connect(Peer, #{ca => pem("ca.pem"), server_name => <<"other.example">>}),
    ?assertMatch(#{kind := 'Tls'}, Failure),
    ?assertNotEqual(nomatch, binary:match(maps:get(message, Failure), <<"not valid for name">>)),
    weida_amqp_peer:close(Peer).

connection_server_name() ->
    {Peer, _} = tls_server(),
    encrypted(Peer, #{ca => pem("ca.pem")}, #{tls_server_name => <<"localhost">>}),
    weida_amqp_peer:close(Peer).

not_verifying() ->
    {Peer, _} = tls_server(),
    encrypted(Peer, #{verify => false}),
    weida_amqp_peer:close(Peer).

no_authority() ->
    % Port 1: a refusal before a socket is opened needs no listener.
    ?assertMatch(
        {error, #{kind := 'Configuration'}},
        weida_amqp:connect("127.0.0.1", 1, #{tls => #{}}, infinity)
    ).

missing_file() ->
    Missing = file("ca.pem") ++ ".missing",
    ?assertMatch({error, #{}}, weida_amqp:connect("127.0.0.1", 1, #{tls => #{ca => {cacertfile, Missing}}}, infinity)).

not_a_key() ->
    Tls = #{
        ca => pem("ca.pem"),
        identity => {pem("client.pem"), <<"-----BEGIN PRIVATE KEY-----\nAAAA\n-----END PRIVATE KEY-----\n">>}
    },
    ?assertMatch({error, #{kind := 'Configuration'}}, weida_amqp:connect("127.0.0.1", 1, #{tls => Tls}, infinity)),
    ?assertError(badarg, weida_amqp:connection_options_validate(#{tls => Tls#{ca => 42}})),
    ?assertError(badarg, weida_amqp:connection_options_validate(#{tls => Tls#{identity => {only}}})),
    ?assertError(badarg, weida_amqp:connection_options_validate(#{tls => Tls#{server_name => <<"local", 0>>}})),
    ?assertError(badarg, weida_amqp:connection_options_validate(#{tls => Tls#{colour => blue}})).

mode_without_terms() ->
    ?assertMatch(
        {error, #{kind := 'Configuration'}},
        weida_amqp:connect("127.0.0.1", 1, #{tls_mode => direct}, infinity)
    ).

external() ->
    {Peer, Ref} = tls_server(direct, true, <<"EXTERNAL">>),
    [ClientDer | _] = ders("client.pem"),
    [{KeyType, KeyDer, _}] = public_key:pem_decode(pem("client.key")),
    [
        encrypted(
            Peer,
            #{ca => pem("ca.pem"), identity => Identity, server_name => <<"localhost">>},
            #{sasl_external => true}
        )
     || Identity <- [
            {pem("client.pem"), pem("client.key")},
            #{cert => ders("client.pem"), key => {KeyType, KeyDer}}
        ]
    ],
    [
        begin
            #{peer_cert := Presented, sasl := {Mechanism, Response}} = seen(Ref),
            ?assertEqual(ClientDer, Presented),
            ?assertEqual(<<"EXTERNAL">>, Mechanism),
            % EXTERNAL says the identity is in the certificate, so it sends
            % none.
            ?assert(Response =:= undefined orelse Response =:= <<>>, Response)
        end
     || _ <- [1, 2]
    ],
    ?assertEqual([], weida_amqp_peer:failures(Peer)),
    weida_amqp_peer:close(Peer).

authorization_identity() ->
    {Peer, Ref} = tls_server(direct, false, <<"EXTERNAL">>),
    {ok, Connection} = connect(
        Peer, #{ca => pem("ca.pem"), server_name => <<"localhost">>}, #{sasl_external => <<"alice">>}
    ),
    ?assertMatch(
        #{sasl_mechanism := <<"EXTERNAL">>, sasl_authzid := <<"alice">>},
        weida_amqp:connection_get_options(Connection)
    ),
    ok = weida_amqp:connection_close(Connection, infinity),
    ?assertMatch(#{sasl := {<<"EXTERNAL">>, <<"alice">>}}, seen(Ref)),
    weida_amqp_peer:close(Peer).

no_identity() ->
    {Peer, _} = tls_server(direct, true, undefined),
    ?assertMatch({error, #{}}, connect(Peer, #{ca => pem("ca.pem"), server_name => <<"localhost">>})),
    weida_amqp_peer:close(Peer).
