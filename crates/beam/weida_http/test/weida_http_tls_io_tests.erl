%% TLS: HTTPS speaking HTTP/1.1 or negotiating HTTP/2 by ALPN, HTTP/3 over
%% QUIC, a client certificate, and the refusals, the application's own
%% client against its own server with the throwaway certificates of
%% weida_testing:tls_material/0. The Python package's
%% tests/integration/test_tls.py (docs/libraries/http-beam.md section 8),
%% as the JVM package's TlsTest. Skipped where no openssl command line makes
%% the certificates. The integration tier.
-module(weida_http_tls_io_tests).

-include_lib("eunit/include/eunit.hrl").

tls_test_() ->
    Tests = [
        {"a request runs over HTTP/1.1 over TLS", fun() -> each_protocol(http1, tls, 'HTTP/1.1') end},
        {"a request runs over HTTP/2 negotiated by ALPN", fun() -> each_protocol(auto, tls, 'HTTP/2') end},
        {"a request runs over HTTP/2 as the only protocol", fun() -> each_protocol(http2, tls, 'HTTP/2') end},
        {"a request runs over HTTP/3 over QUIC", fun() -> each_protocol(http3, quic, 'HTTP/3') end},
        {"fifty requests share one HTTP/2 connection", fun fifty_share_one/0},
        {"exchanges and chunks arrive as messages over HTTP/2", fun messages_over_http2/0},
        {"a certificate of another authority is refused", fun other_authority/0},
        {"no verification accepts any certificate", fun no_verification/0},
        {"the name checked is the host of the url", fun name_is_url_host/0},
        {"a client certificate is required when the server requires one", fun client_certificate/0},
        {"anchors and identities are PEM or the ssl application's forms", fun ssl_forms/0},
        {"an anchor file is read when the options are built", fun anchor_file/0},
        {"a client anchor file of the server is read where the terms are given", fun client_anchor_file/0},
        {"a server needs an identity it can use", fun server_identity/0},
        {"https without tls terms is refused at the request", fun https_without_tls/0}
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

server_tls(Name) -> server_tls(Name, #{}).

server_tls(Name, Extra) ->
    Extra#{identity => {pem(Name ++ ".pem"), pem(Name ++ ".key")}}.

client_options(Tls) -> client_options(Tls, auto).

client_options(Tls, Protocol) -> #{tls => Tls, protocol => Protocol}.

%% A server bound to TLS (or QUIC) with the application running, its
%% certificate <Name>.pem: {App, Port}.
secured(Transport, Tls) ->
    {ok, Server} = weida_http:server_new(),
    Bind =
        case Transport of
            tls -> fun weida_http:server_bind_tls/4;
            quic -> fun weida_http:server_bind_quic/4
        end,
    {ok, {_, Port}} = Bind(Server, <<"127.0.0.1:0">>, Tls, infinity),
    {weida_http_app:start_on(Server, accept), Port}.

base(Host, Port) -> iolist_to_binary(["https://", Host, ":", integer_to_list(Port)]).

get(Client, Url) -> weida_http:client_request(Client, <<"GET">>, Url, infinity).

each_protocol(Protocol, Transport, Version) ->
    {App, Port} = secured(Transport, server_tls("server")),
    {ok, Client} = weida_http:client_new(client_options(#{ca => pem("ca.pem")}, Protocol)),
    Base = base("127.0.0.1", Port),

    {ok, R} = get(Client, <<Base/binary, "/three">>),
    ?assertMatch(#{status := 200, version := Version}, R),
    #{headers := Headers} = R,
    ?assertEqual(atom_to_binary(Version), weida_http:fields_get(Headers, <<"x-version">>)),
    ?assertEqual(<<"https">>, weida_http:fields_get(Headers, <<"x-scheme">>)),
    ?assertEqual({ok, <<"abc">>}, weida_http:body_reader_collect(R, 1024, infinity)),

    Sent = weida_http_app:pattern(256 bsl 10),
    {ok, Echoed} = weida_http:client_request(Client, <<"POST">>, <<Base/binary, "/echo">>, undefined, Sent, infinity),
    ?assertMatch(#{status := 200, version := Version}, Echoed),
    ?assertEqual({ok, Sent}, weida_http:body_reader_collect(Echoed, 1 bsl 20, infinity)),

    {ok, Streamed} = get(Client, <<Base/binary, "/stream">>),
    ?assertMatch({ok, <<"onetwothree">>}, weida_http:body_reader_collect(Streamed, 100, infinity)),
    ?assertEqual(<<"done">>, weida_http:fields_get(weida_http:body_reader_trailers(Streamed), <<"x-end">>)),

    {ok, Request} = weida_http:client_open(Client, <<"PUT">>, <<Base/binary, "/trailers">>, infinity),
    ok = weida_http:open_request_write(Request, <<"upload">>, infinity),
    {ok, Uploaded} = weida_http:open_request_finish_with_trailers(Request, [{<<"x-in">>, <<"carried">>}], infinity),
    ?assertEqual({ok, <<"carried">>}, weida_http:body_reader_collect(Uploaded, 100, infinity)),

    ?assertEqual([], weida_http_app:stop(App)),
    weida_http:drop(Client).

fifty_share_one() ->
    {App, Port} = secured(tls, server_tls("server")),
    {ok, Client} = weida_http:client_new(client_options(#{ca => pem("ca.pem")})),
    Base = base("127.0.0.1", Port),
    % One request first: requests that dial the origin at the same moment
    % each make an HTTP/2 connection, and the library closes all but the
    % first of them after its request (B-394).
    ?assertMatch({ok, #{version := 'HTTP/2'}}, get(Client, <<Base/binary, "/three">>)),
    Refs = [
        weida_testing:async(fun() ->
            {ok, R} = weida_http:client_request(
                Client, <<"POST">>, <<Base/binary, "/echo">>, undefined, weida_http_app:pattern(2000 + N), infinity
            ),
            ?assertMatch(#{version := 'HTTP/2'}, R),
            weida_http:body_reader_collect(R, 1 bsl 20, infinity)
        end)
     || N <- lists:seq(0, 49)
    ],
    ?assertEqual(
        [{ok, weida_http_app:pattern(2000 + N)} || N <- lists:seq(0, 49)],
        [weida_testing:await("a request", Ref) || Ref <- Refs]
    ),
    ?assertEqual([], weida_http_app:stop(App)),
    weida_http:drop(Client).

messages_over_http2() ->
    % The application takes its exchanges as messages, and the client reads
    % a body as messages, over HTTP/2.
    {ok, Server} = weida_http:server_new(),
    {ok, {_, Port}} = weida_http:server_bind_tls(Server, {{127, 0, 0, 1}, 0}, server_tls("server"), infinity),
    App = weida_http_app:start_on(Server, deliver),
    {ok, Client} = weida_http:client_new(client_options(#{ca => pem("ca.pem")})),
    {ok, #{body := Body} = R} = get(Client, <<(base("127.0.0.1", Port))/binary, "/stream">>),
    ?assertMatch(#{version := 'HTTP/2'}, R),
    {ok, Pump} = weida_http:body_reader_deliver(Body, self()),
    ?assertEqual(<<"onetwothree">>, iolist_to_binary(chunks(Body))),
    weida_testing:until_dead(Pump),
    ?assertEqual([], weida_http_app:stop(App)),
    weida_http:drop(Client).

chunks(Body) ->
    receive
        {weida_http_chunk, Body, {ok, Chunk}} -> [Chunk | chunks(Body)];
        {weida_http_chunk, Body, eof} -> []
    end.

other_authority() ->
    {App, Port} = secured(tls, server_tls("server")),
    {ok, Client} = weida_http:client_new(client_options(#{ca => pem("other.pem")})),
    ?assertMatch({error, #{kind := 'Tls'}}, get(Client, <<(base("127.0.0.1", Port))/binary, "/three">>)),
    ?assertEqual([], weida_http_app:stop(App)).

no_verification() ->
    {App, Port} = secured(tls, server_tls("server")),
    {ok, Client} = weida_http:client_new(client_options(#{ca => pem("other.pem"), verify => false})),
    ?assertMatch({ok, #{status := 200}}, get(Client, <<(base("127.0.0.1", Port))/binary, "/three">>)),
    ?assertEqual([], weida_http_app:stop(App)).

name_is_url_host() ->
    % The `server` certificate carries localhost and 127.0.0.1; the
    % `elsewhere` one only elsewhere.test, so the same URL host, 127.0.0.1,
    % is accepted by the first server and refused by the second.
    {App, Port} = secured(tls, server_tls("server")),
    {ok, Client} = weida_http:client_new(client_options(#{ca => pem("ca.pem")})),
    [
        ?assertMatch({ok, #{status := 200}}, get(Client, <<(base(Host, Port))/binary, "/three">>), Host)
     || Host <- ["127.0.0.1", "localhost"]
    ],
    ?assertEqual([], weida_http_app:stop(App)),
    {Elsewhere, ElsewherePort} = secured(tls, server_tls("elsewhere")),
    ?assertMatch({error, #{kind := 'Tls'}}, get(Client, <<(base("127.0.0.1", ElsewherePort))/binary, "/three">>)),
    ?assertEqual([], weida_http_app:stop(Elsewhere)).

client_certificate() ->
    {App, Port} = secured(tls, server_tls("server", #{client_ca => pem("ca.pem"), client_auth => required})),
    Url = <<(base("127.0.0.1", Port))/binary, "/three">>,
    Identity = {pem("client.pem"), pem("client.key")},
    {ok, WithOne} = weida_http:client_new(client_options(#{ca => pem("ca.pem"), identity => Identity})),
    ?assertMatch({ok, #{status := 200}}, get(WithOne, Url)),
    {ok, Without} = weida_http:client_new(client_options(#{ca => pem("ca.pem")})),
    % TLS 1.3 reports a refused certificate after the handshake: at the
    % request, or at the read of its body.
    Refused =
        case get(Without, Url) of
            {ok, R} -> weida_http:body_reader_collect(R, 10, infinity);
            Failure -> Failure
        end,
    ?assertMatch({error, #{kind := _}}, Refused),
    ?assertEqual([], weida_http_app:stop(App)).

ssl_forms() ->
    % The forms the ssl application takes: DER certificates, a key as
    % {Type, Der}; the client's identity, the server's and its client CA.
    Ders = fun(Name) -> [Der || {'Certificate', Der, _} <- public_key:pem_decode(pem(Name))] end,
    Key = fun(Name) ->
        [{Type, Der, not_encrypted}] = public_key:pem_decode(pem(Name)),
        {Type, Der}
    end,
    {App, Port} = secured(tls, #{
        identity => #{cert => Ders("server.pem"), key => Key("server.key")},
        client_ca => {cacerts, Ders("ca.pem")},
        client_auth => required
    }),
    {ok, Client} = weida_http:client_new(
        client_options(#{
            ca => [{cacerts, Ders("other.pem")}, {cacerts, Ders("ca.pem")}],
            identity => #{cert => Ders("client.pem"), key => Key("client.key")}
        })
    ),
    ?assertMatch({ok, #{status := 200}}, get(Client, <<(base("127.0.0.1", Port))/binary, "/three">>)),
    ?assertEqual([], weida_http_app:stop(App)).

anchor_file() ->
    {App, Port} = secured(tls, server_tls("server")),
    {ok, Client} = weida_http:client_new(client_options(#{ca => {cacertfile, file("ca.pem")}})),
    ?assertMatch({ok, #{status := 200}}, get(Client, <<(base("127.0.0.1", Port))/binary, "/three">>)),
    ?assertEqual([], weida_http_app:stop(App)),
    {error, Failure} = weida_http:client_options_validate(#{tls => #{ca => {cacertfile, "/nonexistent/ca.pem"}}}),
    ?assertMatch(#{kind := 'Tls'}, Failure),
    ?assertNotEqual(nomatch, binary:match(maps:get(message, Failure), <<"/nonexistent/ca.pem">>)).

client_anchor_file() ->
    {App, Port} = secured(
        tls, server_tls("server", #{client_ca => {cacertfile, file("ca.pem")}, client_auth => required})
    ),
    Identity = {pem("client.pem"), pem("client.key")},
    {ok, Client} = weida_http:client_new(client_options(#{ca => pem("ca.pem"), identity => Identity})),
    ?assertMatch({ok, #{status := 200}}, get(Client, <<(base("127.0.0.1", Port))/binary, "/three">>)),
    ?assertEqual([], weida_http_app:stop(App)),
    {ok, Server} = weida_http:server_new(),
    {error, Failure} = weida_http:server_bind_tls(
        Server, <<"127.0.0.1:0">>, server_tls("server", #{client_ca => {cacertfile, "/nonexistent/ca.pem"}}), infinity
    ),
    ?assertMatch(#{kind := 'Tls'}, Failure),
    ?assertNotEqual(nomatch, binary:match(maps:get(message, Failure), <<"/nonexistent/ca.pem">>)),
    weida_http:drop(Server).

server_identity() ->
    {ok, Server} = weida_http:server_new(),
    Bad = #{identity => {<<"not a chain">>, <<"not a key">>}},
    ?assertMatch({error, #{kind := 'Tls'}}, weida_http:server_bind_tls(Server, <<"127.0.0.1:0">>, Bad, infinity)),
    ?assertMatch({error, #{kind := 'Tls'}}, weida_http:server_bind_quic(Server, <<"127.0.0.1:0">>, Bad, infinity)),
    weida_http:drop(Server).

https_without_tls() ->
    {ok, Client} = weida_http:client_new(),
    ?assertMatch({error, #{kind := 'Configuration'}}, get(Client, <<"https://127.0.0.1:1/">>)).
