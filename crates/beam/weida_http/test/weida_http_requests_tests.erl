%% What the library refuses before a request reaches a connection, and what
%% the arguments refuse before the library sees them. Nothing here
%% connects: every request is refused before a socket is opened, and the
%% server is never bound. The Python package's tests/unit/test_requests.py
%% (docs/libraries/http-beam.md section 2), as the JVM package's
%% RequestsTest. The unit tier.
-module(weida_http_requests_tests).

-include_lib("eunit/include/eunit.hrl").

-define(URL, <<"http://127.0.0.1:9/">>).

requests_test_() ->
    weida_testing:tests([
        {"a method that is not a token", fun method_not_a_token/0},
        {"a url the client cannot request", fun url_refused/0},
        {"connect is a method and is refused naming the feature", fun connect_refused/0},
        {"https needs tls terms on the options", fun https_needs_tls/0},
        {"a connection-specific field is refused", fun connection_field/0},
        {"the client serves on after refusals", fun serves_on/0},
        {"a refused open is refused as a request is", fun refused_open/0},
        {"a body is iodata", fun body_is_iodata/0},
        {"a value of the wrong kind is badarg", fun wrong_kind/0},
        {"a method and a url are text", fun method_and_url_are_text/0},
        {"headers are fields, pairs or a map, and a url is text or a parsed url",
            fun headers_and_urls/0},
        {"a timeout is checked before anything starts", fun timeout_checked/0},
        {"a client takes options or none", fun options_or_none/0},
        {"an address that is not ip and port", fun address_not_ip_and_port/0},
        {"an address is text or a pair", fun address_text_or_pair/0},
        {"tls terms are server terms", fun server_terms/0},
        {"an accept with no time to wait times out and loses nothing", fun accept_no_time/0}
    ]).

client() ->
    {ok, Context} = weida_http:context_owned(1),
    {ok, Client} = weida_http:client_new(Context, #{}),
    weida_http:drop(Context),
    Client.

server() ->
    {ok, Context} = weida_http:context_owned(1),
    {ok, Server} = weida_http:server_new(Context, #{}),
    weida_http:drop(Context),
    Server.

method_not_a_token() ->
    ?assertMatch(
        {error, #{kind := 'EncodeError', code := encode}},
        weida_http:client_request(client(), <<"GE T">>, ?URL, infinity)
    ).

url_refused() ->
    Client = client(),
    [
        ?assertMatch({error, #{kind := 'InvalidUrl'}}, weida_http:client_request(Client, <<"GET">>, Url, infinity), Url)
     || Url <- [<<"ftp://127.0.0.1/">>, <<"127.0.0.1/">>, <<"http://user:pw@127.0.0.1/">>]
    ].

connect_refused() ->
    {error, Failure} = weida_http:client_request(client(), <<"CONNECT">>, ?URL, infinity),
    ?assertMatch(#{kind := 'Unsupported', condition := <<"CONNECT">>}, Failure).

https_needs_tls() ->
    ?assertMatch(
        {error, #{kind := 'Configuration'}},
        weida_http:client_request(client(), <<"GET">>, <<"https://127.0.0.1:1/">>, infinity)
    ).

connection_field() ->
    ?assertMatch(
        {error, #{kind := 'Configuration'}},
        weida_http:client_request(client(), <<"GET">>, ?URL, #{<<"connection">> => <<"close">>}, undefined, infinity)
    ).

serves_on() ->
    Client = client(),
    [
        ?assertMatch({error, #{kind := 'InvalidUrl'}}, weida_http:client_request(Client, <<"GET">>, <<"ftp://x/">>, infinity))
     || _ <- [1, 2]
    ].

refused_open() ->
    ?assertMatch({error, #{kind := 'InvalidUrl'}}, weida_http:client_open(client(), <<"PUT">>, <<"ftp://x/">>, infinity)).

body_is_iodata() ->
    % A body is octets: a binary, or an iolist of them. Each reaches the
    % library, which refuses the CONNECT.
    Client = client(),
    [
        ?assertMatch(
            {error, #{kind := 'Unsupported'}},
            weida_http:client_request(Client, <<"CONNECT">>, ?URL, undefined, Body, infinity)
        )
     || Body <- [<<"text">>, "text", [<<"te">>, "xt"], <<>>, undefined]
    ].

wrong_kind() ->
    Client = client(),
    [
        ?assertError(badarg, weida_http:client_request(Client, <<"GET">>, ?URL, Headers, Body, infinity), {Headers, Body})
     || {Headers, Body} <- [
            {1, undefined},
            {"a: b", undefined},
            {[{"a"}], undefined},
            {[{"a", undefined}], undefined},
            {undefined, 1},
            {undefined, body},
            {undefined, [16#2603]}
        ]
    ].

method_and_url_are_text() ->
    Client = client(),
    ?assertError(badarg, weida_http:client_request(Client, get, ?URL, infinity)),
    ?assertError(badarg, weida_http:client_request(Client, <<"GET">>, 1, infinity)),
    ?assertError(badarg, weida_http:client_request(Client, <<"GE", 0, "T">>, ?URL, infinity)),
    ?assertError(badarg, weida_http:client_request(Client, <<"GET">>, <<"http://a/", 0>>, infinity)).

headers_and_urls() ->
    % Each of these reaches the library, which refuses the CONNECT.
    Client = client(),
    {ok, Fields} = weida_http:fields_new(#{<<"a">> => <<"1">>}),
    {ok, Url} = weida_http:url_parse(?URL),
    [
        ?assertMatch(
            {error, #{kind := 'Unsupported'}},
            weida_http:client_request(Client, <<"CONNECT">>, U, Headers, undefined, infinity),
            Headers
        )
     || Headers <- [Fields, #{"a" => "1"}, [{"a", "1"}, {<<"a">>, <<"2">>}], [], undefined],
        U <- [Url, ?URL, "http://127.0.0.1:9/"]
    ].

timeout_checked() ->
    Client = client(),
    ?assertError(badarg, weida_http:client_request(Client, <<"GET">>, ?URL, -1)),
    ?assertError(badarg, weida_http:client_request(Client, <<"GET">>, ?URL, soon)),
    ?assertError(badarg, weida_http:client_request(Client, <<"GET">>, ?URL, 1.5)).

options_or_none() ->
    {ok, A} = weida_http:client_new(),
    {ok, B} = weida_http:client_new(#{}),
    {ok, C} = weida_http:client_new(undefined, #{}),
    [weida_http:drop(H) || H <- [A, B, C]],
    ?assertError(badarg, weida_http:client_new("options")),
    ?assertError(badarg, weida_http:client_new(not_a_context, #{})).

address_not_ip_and_port() ->
    Server = server(),
    [
        ?assertMatch(
            {error, #{kind := 'InvalidArgument'}}, weida_http:server_bind_tcp(Server, Address, infinity), Address
        )
     || Address <- [<<"localhost:80">>, <<"127.0.0.1">>, <<>>, {"localhost", 80}]
    ].

address_text_or_pair() ->
    Server = server(),
    [
        ?assertError(badarg, weida_http:server_bind_tcp(Server, Address, infinity), Address)
     || Address <- [80, {"127.0.0.1"}, {"127.0.0.1", "80"}, {{127, 0, 0, 1}, 70000}, {{127, 0, 0}, 80}, undefined]
    ].

server_terms() ->
    Server = server(),
    [
        ?assertError(badarg, Bind(Server, <<"127.0.0.1:0">>, Tls, infinity))
     || Bind <- [fun weida_http:server_bind_tls/4, fun weida_http:server_bind_quic/4],
        Tls <- [undefined, #{verify => false}]
    ].

accept_no_time() ->
    Server = server(),
    Timeout = {error, #{kind => 'Timeout', code => again, message => weida_http:strerror(again)}},
    ?assertEqual(Timeout, weida_http:server_accept(Server, 0)),
    ?assertEqual(Timeout, weida_http:server_accept(Server, 0)),
    ?assertError(badarg, weida_http:server_accept(Server, -1)).
