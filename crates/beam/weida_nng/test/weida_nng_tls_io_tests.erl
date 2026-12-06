%% tls+tcp:// between two sockets of this application, with the throwaway
%% certificates of weida_testing:tls_material/0: what is trusted, what is
%% refused, and what the pipe says about its peer. The library has both
%% sides of TLS, so no scripted peer is needed: a listener is given a
%% certificate and a key, a dialler the authority it trusts. The Python
%% package's tests/integration/test_tls.py, as the JVM package's TlsTest.
%% Skipped where no openssl command line makes the certificates.
-module(weida_nng_tls_io_tests).

-include_lib("eunit/include/eunit.hrl").

tls_test_() ->
    Tests = [
        {"a request crosses a tls pipe the dialler verified", fun verified/0},
        {"a server the dialler does not trust is a peer authentication failure", fun untrusted/0},
        {"a certificate for another name is refused", fun other_name/0},
        {"a listener that asks for a client certificate sees it", fun client_certificate/0},
        {"a dialler with no certificate is refused where one is required", fun no_client_certificate/0},
        {"a listener with no certificate is refused when it listens", fun bare_listener/0},
        {"an authority and an identity are files, der or pem alike", fun forms/0},
        {"an authority file that is missing is refused where the options are checked", fun missing_file/0}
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

%% A listener that asks for no client certificate (`auth_mode => none`):
%% the default, `required`, needs an authority to validate clients against.
server_tls() ->
    #{identity => {pem("server.pem"), pem("server.key")}, auth_mode => none}.

client_tls(Authority) ->
    #{ca => pem(Authority), server_name => <<"localhost">>}.

%% A REP listening and a REQ dialling over TLS, and the context.
pair(Listening, Dialling) ->
    Context = weida_nng_io:context(),
    Server = weida_nng_io:socket(rep, Context, #{tls => Listening}),
    Client = weida_nng_io:socket(req, Context, #{tls => Dialling}),
    {ok, Url} = weida_nng:socket_listen(Server, <<"tls+tcp://127.0.0.1:0">>, infinity),
    ?assertMatch(<<"tls+tcp://127.0.0.1:", _/binary>>, Url),
    {Context, Server, Client, Url}.

verified() ->
    {Context, Server, Client, Url} = pair(server_tls(), client_tls("ca.pem")),
    {ok, _} = weida_nng:socket_dial(Client, Url, infinity),
    ok = weida_nng:socket_send(Client, <<"over tls">>, infinity),
    ?assertEqual(<<"over tls">>, weida_nng_io:received(Server, "the request over tls")),
    ok = weida_nng:socket_send(Server, <<"sealed">>, infinity),
    ?assertEqual(<<"sealed">>, weida_nng_io:received(Client, "the sealed reply")),
    {ok, [Pipe]} = weida_nng:socket_pipe_infos(Client),
    ?assertMatch(#{role := dial, tls_verified := true, peer := rep, url := <<"tls+tcp://", _/binary>>}, Pipe),
    % An ordinary TCP pipe says nothing about TLS.
    Plain = weida_nng_io:socket(pull, Context),
    Pusher = weida_nng_io:socket(push, Context),
    {ok, PlainUrl} = weida_nng:socket_listen(Plain, <<"tcp://127.0.0.1:0">>, infinity),
    {ok, _} = weida_nng:socket_dial(Pusher, PlainUrl, infinity),
    ?assertMatch({ok, [#{tls_verified := undefined}]}, weida_nng:socket_pipe_infos(Pusher)),
    {ok, _} = weida_nng_io:shutdown(Context).

untrusted() ->
    {Context, _Server, Client, Url} = pair(server_tls(), client_tls("other.pem")),
    ?assertMatch({error, #{kind := 'EPEERAUTH'}}, weida_nng:socket_dial(Client, Url, infinity)),
    ?assertEqual(0, weida_nng:socket_pipe_count(Client)),
    {ok, _} = weida_nng_io:shutdown(Context).

other_name() ->
    Wrong = #{ca => pem("ca.pem"), server_name => <<"elsewhere.example">>},
    {Context, _Server, Client, Url} = pair(server_tls(), Wrong),
    ?assertMatch({error, #{kind := 'EPEERAUTH'}}, weida_nng:socket_dial(Client, Url, infinity)),
    {ok, _} = weida_nng_io:shutdown(Context).

requiring() ->
    #{ca => pem("ca.pem"), identity => {pem("server.pem"), pem("server.key")}, auth_mode => required}.

client_certificate() ->
    Dialling = (client_tls("ca.pem"))#{identity => {pem("client.pem"), pem("client.key")}},
    {Context, Server, Client, Url} = pair(requiring(), Dialling),
    {ok, _} = weida_nng:socket_dial(Client, Url, infinity),
    ok = weida_nng:socket_send(Client, <<"who am I">>, infinity),
    ?assertEqual(<<"who am I">>, weida_nng_io:received(Server, "the request")),
    {ok, [Pipe]} = weida_nng:socket_pipe_infos(Server),
    Subject = list_to_binary(weida_testing:client_subject()),
    ?assertMatch(#{role := listen, tls_verified := true, tls_common_name := Subject}, Pipe),
    {ok, _} = weida_nng_io:shutdown(Context).

no_client_certificate() ->
    {Context, Server, Client, Url} = pair(requiring(), client_tls("ca.pem")),
    {error, Refused} = weida_nng:socket_dial(Client, Url, infinity),
    ?assertNotEqual(nomatch, string:find(maps:get(message, Refused), "CertificateRequired"), Refused),
    ?assertEqual({0, 0}, {weida_nng:socket_pipe_count(Server), weida_nng:socket_pipe_count(Client)}),
    {ok, _} = weida_nng_io:shutdown(Context).

bare_listener() ->
    Context = weida_nng_io:context(),
    Bare = weida_nng_io:socket(rep, Context, #{tls => #{auth_mode => none}}),
    ?assertMatch({error, #{kind := 'EINVAL'}}, weida_nng:socket_listen(Bare, <<"tls+tcp://127.0.0.1:0">>, infinity)),
    {ok, _} = weida_nng_io:shutdown(Context).

forms() ->
    % The authority as a file and as DER, the identity as ssl's map: the
    % same exchange.
    Ders = [Der || {'Certificate', Der, _} <- public_key:pem_decode(pem("server.pem"))],
    [KeyEntry] = public_key:pem_decode(pem("server.key")),
    Key = {element(1, KeyEntry), element(2, KeyEntry)},
    Listening = #{identity => #{cert => Ders, key => Key}, auth_mode => none},
    CaDers = [Der || {'Certificate', Der, _} <- public_key:pem_decode(pem("ca.pem"))],
    [
        begin
            {Context, Server, Client, Url} = pair(Listening, #{ca => Ca, server_name => <<"localhost">>}),
            {ok, _} = weida_nng:socket_dial(Client, Url, infinity),
            ok = weida_nng:socket_send(Client, <<"trusted">>, infinity),
            ?assertEqual(<<"trusted">>, weida_nng_io:received(Server, "the request")),
            {ok, _} = weida_nng_io:shutdown(Context)
        end
     || Ca <- [{cacertfile, file("ca.pem")}, {cacerts, CaDers}, [pem("other.pem"), pem("ca.pem")]]
    ].

missing_file() ->
    Missing = filename:join(filename:dirname(file("ca.pem")), "no-such-file.pem"),
    {error, Refused} = weida_nng:socket_options_validate(#{tls => #{ca => {cacertfile, Missing}}}),
    ?assertMatch(#{kind := 'ENOENT'}, Refused),
    ?assertNotEqual(nomatch, string:find(maps:get(message, Refused), "no-such-file.pem")).
