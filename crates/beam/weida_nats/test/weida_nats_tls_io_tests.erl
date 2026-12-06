%% TLS against a scripted peer that speaks TLS with OTP's ssl and the
%% throwaway certificates of weida_testing:tls_material/0: what is trusted,
%% what is refused, and what the client says about it. The Python package's
%% tests/integration/test_tls.py, the JVM package's TlsTest. Skipped where
%% no openssl command line makes the certificates.
%%
%% The peer sends an INFO that says tls_required in the clear, upgrades the
%% connection in place when the client starts the handshake (NATS has no
%% second port), answers a CONNECT and a PING and delivers a publication to
%% an exact subscription. No nats-server is involved, because the claim is
%% the handshake.
-module(weida_nats_tls_io_tests).

-include_lib("eunit/include/eunit.hrl").

tls_test_() ->
    Tests = [
        {"a server the client trusts is an encrypted connection", fun trusted/0},
        {"traffic crosses the encrypted connection", fun traffic/0},
        {"an authority is PEM, a file, DER certificates or a list", fun authorities/0},
        {"the host of the address is the default server name", fun default_server_name/0},
        {"the options' server name is the name when the terms have none", fun options_server_name/0},
        {"a missing authority file is refused where the options are checked", fun missing_file/0},
        {"verifying with no authority is a configuration error", fun no_authority/0},
        {"a server of another authority is not trusted", fun other_authority/0},
        {"a certificate for another name is not accepted", fun other_name/0},
        {"not verifying accepts any certificate", fun not_verifying/0},
        {"a client identity is presented when the server asks for one", fun identity/0},
        {"without the identity a server that asks for one refuses", fun no_identity/0},
        {"a private key that is not a key is refused", fun not_a_key/0},
        {"a server that demands TLS is a named failure for a client that gave none", fun tls_required/0}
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

%% ---- the peer ----

%% A NATS server that upgrades in place, with the server certificate; with
%% RequireClient it asks for a client certificate of the ca. Each
%% connection reports to the test process {Ref, seen, Protocol, PeerCert},
%% {Ref, connect, Map}, or {Ref, refused, Reason} for a handshake that
%% failed.
peer(RequireClient) ->
    {ok, _} = application:ensure_all_started(ssl),
    Self = self(),
    Ref = make_ref(),
    Client =
        case RequireClient of
            true -> [{verify, verify_peer}, {fail_if_no_peer_cert, true}, {cacertfile, file("ca.pem")}];
            false -> [{verify, verify_none}]
        end,
    % The refusals these tests provoke are expected: no alert reports.
    Options = [{certfile, file("server.pem")}, {keyfile, file("server.key")}, {log_level, none} | Client],
    {ok, Listener} = gen_tcp:listen(0, [binary, {active, false}, {ip, {127, 0, 0, 1}}, {reuseaddr, true}]),
    {ok, Port} = inet:port(Listener),
    Acceptor = spawn(fun() -> accept(Listener, Options, Self, Ref) end),
    ok = gen_tcp:controlling_process(Listener, Acceptor),
    {Port, Ref, Acceptor}.

accept(Listener, Options, Owner, Ref) ->
    case gen_tcp:accept(Listener) of
        {ok, Socket} ->
            Connection = spawn(fun() ->
                receive
                    go -> serve(Socket, Options, Owner, Ref)
                end
            end),
            ok = gen_tcp:controlling_process(Socket, Connection),
            Connection ! go,
            accept(Listener, Options, Owner, Ref);
        {error, _} ->
            ok
    end.

serve(Socket, Options, Owner, Ref) ->
    ok = gen_tcp:send(
        Socket,
        <<"INFO {\"server_id\":\"TLS\",\"server_name\":\"tls-peer\",\"version\":\"2.14.0\",\"proto\":1,"
          "\"max_payload\":1048576,\"headers\":true,\"tls_required\":true}\r\n">>
    ),
    case ssl:handshake(Socket, Options) of
        {ok, Tls} ->
            {ok, [{protocol, Protocol}]} = ssl:connection_information(Tls, [protocol]),
            PeerCert =
                case ssl:peercert(Tls) of
                    {ok, Der} -> Der;
                    {error, _} -> undefined
                end,
            Owner ! {Ref, seen, Protocol, PeerCert},
            talk(Tls, Owner, Ref, <<>>, []);
        {error, Reason} ->
            Owner ! {Ref, refused, Reason}
    end.

%% CONNECT, PING, SUB and PUB to the subscriptions of the exact subject.
talk(Tls, Owner, Ref, Buffer, Subs) ->
    case binary:split(Buffer, <<"\r\n">>) of
        [Line, Rest] ->
            case binary:split(Line, <<" ">>, [global, trim_all]) of
                [<<"CONNECT">> | _] ->
                    <<_:8/binary, Json/binary>> = Line,
                    Owner ! {Ref, connect, json:decode(Json)},
                    talk(Tls, Owner, Ref, Rest, Subs);
                [<<"PING">>] ->
                    ok = ssl:send(Tls, <<"PONG\r\n">>),
                    talk(Tls, Owner, Ref, Rest, Subs);
                [<<"SUB">>, Subject, Sid] ->
                    talk(Tls, Owner, Ref, Rest, [{Subject, binary_to_integer(Sid)} | Subs]);
                [<<"PUB">>, Subject, Count] ->
                    N = binary_to_integer(Count),
                    case Rest of
                        <<Payload:N/binary, "\r\n", After/binary>> ->
                            [ok = ssl:send(Tls, weida_nats_server:msg(Subject, Sid, Payload, undefined)) || {S, Sid} <- Subs, S =:= Subject],
                            talk(Tls, Owner, Ref, After, Subs);
                        _ ->
                            more(Tls, Owner, Ref, Buffer, Subs)
                    end;
                _ ->
                    talk(Tls, Owner, Ref, Rest, Subs)
            end;
        [_Partial] ->
            more(Tls, Owner, Ref, Buffer, Subs)
    end.

more(Tls, Owner, Ref, Buffer, Subs) ->
    case ssl:recv(Tls, 0) of
        {ok, Data} -> talk(Tls, Owner, Ref, <<Buffer/binary, Data/binary>>, Subs);
        {error, _} -> ok
    end.

stop({_Port, _Ref, Acceptor}) -> exit(Acceptor, kill).

connect(Peer, Tls) -> connect(Peer, Tls, #{}).

connect({Port, _Ref, _}, Tls, Options) ->
    weida_nats:connect(<<"127.0.0.1">>, Port, Options#{tls => Tls}, infinity).

usable(Peer, Tls) -> usable(Peer, Tls, #{}).

usable(Peer, Tls, Options) ->
    {ok, C} = connect(Peer, Tls, Options),
    ?assertMatch({ok, #{is_usable := true}}, weida_nats:connection_state(C)),
    ok = weida_nats:connection_close(C, infinity),
    C.

seen({_Port, Ref, _}) ->
    receive
        {Ref, seen, Protocol, PeerCert} -> {Protocol, PeerCert}
    end.

%% ---- the tests ----

trusted() ->
    Peer = peer(false),
    {ok, C} = connect(Peer, #{ca => pem("ca.pem"), server_name => <<"localhost">>}),
    ?assertMatch({ok, #{name := connected}}, weida_nats:connection_state(C)),
    ?assertMatch({ok, #{tls_required := true}}, weida_nats:connection_info(C)),
    {Protocol, _} = seen(Peer),
    ?assert(lists:member(Protocol, ['tlsv1.2', 'tlsv1.3']), Protocol),
    ok = weida_nats:connection_close(C, infinity),
    stop(Peer).

traffic() ->
    {_, Ref, _} = Peer = peer(false),
    {ok, C} = connect(Peer, #{ca => pem("ca.pem"), server_name => <<"localhost">>}),
    {ok, Orders} = weida_nats:connection_subscribe(C, <<"orders.created">>, infinity),
    ok = weida_nats:connection_publish(C, <<"orders.created">>, <<"sealed">>, infinity),
    ok = weida_nats:connection_flush(C, infinity),
    ?assertMatch({ok, #{payload := <<"sealed">>}}, weida_nats:subscription_next(Orders, infinity)),
    ok = weida_nats:connection_close(C, infinity),
    receive
        {Ref, connect, Connect} -> ?assertMatch(#{<<"protocol">> := 1}, Connect)
    end,
    stop(Peer).

authorities() ->
    Peer = peer(false),
    [
        usable(Peer, Tls)
     || Tls <- [
            #{ca => {cacertfile, file("ca.pem")}, server_name => <<"localhost">>},
            #{ca => {cacerts, ders("ca.pem")}, server_name => <<"localhost">>},
            #{ca => [pem("other.pem"), {cacertfile, file("ca.pem")}], server_name => <<"localhost">>}
        ]
    ],
    stop(Peer).

default_server_name() ->
    % The certificate names 127.0.0.1, the host of the address.
    Peer = peer(false),
    usable(Peer, #{ca => pem("ca.pem")}),
    stop(Peer).

options_server_name() ->
    Peer = peer(false),
    usable(Peer, #{ca => pem("ca.pem")}, #{tls_server_name => <<"localhost">>}),
    % It is the name the certificate is checked against: one it does not
    % carry is refused.
    {error, Failure} = connect(Peer, #{ca => pem("ca.pem")}, #{tls_server_name => <<"other.example">>}),
    ?assertNotEqual(nomatch, binary:match(maps:get(message, Failure), <<"not valid for name">>)),
    stop(Peer).

missing_file() ->
    Missing = file("ca.pem") ++ ".missing",
    ?assertMatch(
        {error, #{kind := 'Configuration'}},
        weida_nats:connection_options_validate(#{tls => #{ca => {cacertfile, Missing}}})
    ).

no_authority() ->
    Peer = peer(false),
    ?assertMatch({error, #{kind := 'Configuration'}}, connect(Peer, #{})),
    stop(Peer).

other_authority() ->
    Peer = peer(false),
    {error, Failure} = connect(Peer, #{ca => pem("other.pem"), server_name => <<"localhost">>}),
    ?assertNotEqual(nomatch, binary:match(maps:get(message, Failure), <<"UnknownIssuer">>)),
    stop(Peer).

other_name() ->
    Peer = peer(false),
    {error, Failure} = connect(Peer, #{ca => pem("ca.pem"), server_name => <<"other.example">>}),
    ?assertNotEqual(nomatch, binary:match(maps:get(message, Failure), <<"not valid for name">>)),
    stop(Peer).

not_verifying() ->
    Peer = peer(false),
    usable(Peer, #{verify => false}),
    stop(Peer).

identity() ->
    Peer = peer(true),
    [ClientDer | _] = ders("client.pem"),
    [{KeyType, KeyDer, _}] = public_key:pem_decode(pem("client.key")),
    [
        begin
            usable(Peer, #{ca => pem("ca.pem"), identity => Identity, server_name => <<"localhost">>}),
            ?assertMatch({_, ClientDer}, seen(Peer))
        end
     || Identity <- [
            {pem("client.pem"), pem("client.key")},
            #{cert => ders("client.pem"), key => {KeyType, KeyDer}}
        ]
    ],
    stop(Peer).

no_identity() ->
    Peer = peer(true),
    ?assertMatch({error, #{}}, connect(Peer, #{ca => pem("ca.pem"), server_name => <<"localhost">>})),
    stop(Peer).

not_a_key() ->
    Peer = peer(false),
    Tls = #{
        ca => pem("ca.pem"),
        identity => {pem("client.pem"), <<"-----BEGIN PRIVATE KEY-----\nAAAA\n-----END PRIVATE KEY-----\n">>},
        server_name => <<"localhost">>
    },
    % A PEM block that holds no key is the library's to judge when the
    % connect builds the terms (inside the op), not when they are checked.
    ?assertMatch({error, #{kind := 'Configuration'}}, connect(Peer, Tls)),
    ?assertEqual(ok, weida_nats:connection_options_validate(#{tls => Tls})),
    ?assertError(badarg, connect(Peer, Tls#{ca => 42})),
    ?assertError(badarg, connect(Peer, Tls#{identity => {only}})),
    ?assertError(badarg, connect(Peer, Tls#{colour => blue})),
    stop(Peer).

tls_required() ->
    {Port, _, _} = Peer = peer(false),
    ?assertMatch(
        {error, #{kind := 'TlsRequired', code := tls_required}},
        weida_nats:connect(<<"127.0.0.1">>, Port, #{}, infinity)
    ),
    stop(Peer).
