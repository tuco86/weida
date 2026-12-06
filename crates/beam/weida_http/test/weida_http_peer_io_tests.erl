%% Scripted peers over gen_tcp: what the application's own server would
%% never send, read by its client, and what its own client would never send,
%% read by its server. The Python package's tests/integration/test_peer.py
%% (docs/libraries/http-beam.md section 8), as the JVM package's PeerTest.
%% The integration tier.
-module(weida_http_peer_io_tests).

-include_lib("eunit/include/eunit.hrl").

peer_test_() ->
    weida_testing:tests([
        {"a chunked body with trailers", fun chunked_with_trailers/0},
        {"a chunked body arrives as the chunks the peer framed", fun chunks_as_framed/0},
        {"an http/1.0 body ends where the connection does", fun http_1_0_body/0},
        {"interim responses are skipped", fun interim_skipped/0},
        {"a switch of protocols is refused", fun switch_refused/0},
        {"repeated fields arrive in order", fun repeated_fields/0},
        {"a response that is not http is a decode failure", fun not_http/0},
        {"a connection that drops mid-body fails the read", fun drops_mid_body/0},
        {"a connection that drops before the head fails the request", fun drops_before_head/0},
        {"a head past the limit is refused", fun head_past_limit/0},
        {"a request is sent as the wire expects it", fun request_on_the_wire/0},
        {"the server reads a plain request", fun plain_request/0},
        {"http/1.0 is answered and closed", fun http_1_0_answered/0},
        {"pipelined requests are answered in order", fun pipelined/0},
        {"a malformed request is refused and never reaches the application", fun malformed/0},
        {"a transfer coding other than chunked is refused", fun other_coding/0},
        {"a request head past the limit never reaches the application", fun request_head_past_limit/0},
        {"the request head is what the client wrote", fun request_head_as_written/0}
    ]).

%% One request to a peer that answers with Script: {Response, Body}, the
%% body read under a cap of 100 (or its failure).
fetch(Script) -> fetch(Script, #{}).

fetch(Script, Options) ->
    Peer = weida_http_peer:start([Script]),
    {ok, Client} = weida_http:client_new(Options),
    try
        {ok, R} = weida_http:client_request(Client, <<"GET">>, weida_http_peer:url(Peer), infinity),
        {R, weida_http:body_reader_collect(R, 100, infinity)}
    after
        weida_http_peer:close(Peer),
        weida_http:drop(Client)
    end.

%% A request to a peer answering Script, its outcome as it is.
request(Script) -> request(Script, #{}).

request(Script, Options) ->
    Peer = weida_http_peer:start([Script]),
    {ok, Client} = weida_http:client_new(Options),
    Outcome = weida_http:client_request(Client, <<"GET">>, weida_http_peer:url(Peer), infinity),
    weida_http_peer:close(Peer),
    weida_http:drop(Client),
    Outcome.

chunked_with_trailers() ->
    {R, Body} = fetch(
        <<"HTTP/1.1 200 OK\r\ntransfer-encoding: chunked\r\ntrailer: x-end\r\n\r\n"
          "3\r\nabc\r\n2\r\nde\r\n0\r\nx-end: done\r\n\r\n">>
    ),
    ?assertMatch(#{status := 200, version := 'HTTP/1.1'}, R),
    ?assertEqual({ok, <<"abcde">>}, Body),
    ?assertEqual(undefined, weida_http:body_reader_content_length(R)),
    ?assertEqual([{<<"x-end">>, <<"done">>}], weida_http:body_reader_trailers(R)).

chunks_as_framed() ->
    Peer = weida_http_peer:start([
        [<<"HTTP/1.1 200 OK\r\ntransfer-encoding: chunked\r\n\r\n">>, <<"3\r\nabc\r\n">>, <<"0\r\n\r\n">>]
    ]),
    {ok, Client} = weida_http:client_new(),
    {ok, R} = weida_http:client_request(Client, <<"GET">>, weida_http_peer:url(Peer), infinity),
    ?assertEqual({ok, <<"abc">>}, weida_http:body_reader_chunk(R, infinity)),
    ?assertEqual(eof, weida_http:body_reader_chunk(R, infinity)),
    Trailers = weida_http:body_reader_trailers(R),
    ?assert(Trailers =:= undefined orelse Trailers =:= [], "a chunked body that ends with no trailers has none"),
    weida_http_peer:close(Peer).

http_1_0_body() ->
    {R, Body} = fetch(<<"HTTP/1.0 200 OK\r\nx-a: 1\r\n\r\nhello">>),
    ?assertMatch(#{status := 200}, R),
    ?assertEqual({ok, <<"hello">>}, Body),
    ?assertMatch(#{version := 'HTTP/1.1'}, R, "the only HTTP/1 version a version names").

interim_skipped() ->
    {R, Body} = fetch(<<"HTTP/1.1 100 Continue\r\n\r\nHTTP/1.1 200 OK\r\ncontent-length: 2\r\n\r\nok">>),
    ?assertMatch(#{status := 200}, R),
    ?assertEqual({ok, <<"ok">>}, Body).

switch_refused() ->
    ?assertMatch(
        {error, #{kind := 'ProtocolError'}},
        request(<<"HTTP/1.1 101 Switching Protocols\r\nupgrade: websocket\r\n\r\n">>)
    ).

repeated_fields() ->
    {R, _} = fetch(<<"HTTP/1.1 200 OK\r\nset-cookie: a=1\r\nx: y\r\nSet-Cookie: b=2\r\ncontent-length: 0\r\n\r\n">>),
    #{headers := Headers} = R,
    ?assertEqual([<<"a=1">>, <<"b=2">>], weida_http:fields_get_all(Headers, <<"set-cookie">>)),
    ?assertEqual([<<"set-cookie">>, <<"x">>, <<"set-cookie">>, <<"content-length">>], [N || {N, _} <- Headers]).

not_http() ->
    {error, Failure} = request(<<"this is not http\r\n\r\n">>),
    ?assert(lists:member(maps:get(kind, Failure), ['DecodeError', 'ProtocolError']), Failure).

drops_mid_body() ->
    {_R, Body} = fetch(<<"HTTP/1.1 200 OK\r\ncontent-length: 10\r\n\r\nabc">>),
    {error, Failure} = Body,
    ?assertNotEqual('TooLarge', maps:get(kind, Failure)).

drops_before_head() ->
    ?assertMatch({error, #{kind := _}}, request(<<>>)).

head_past_limit() ->
    Big = binary:copy(<<"a">>, 1000),
    {error, Failure} = request(
        <<"HTTP/1.1 200 OK\r\nx-big: ", Big/binary, "\r\ncontent-length: 0\r\n\r\n">>,
        #{limits => #{max_head_bytes => 256}}
    ),
    ?assert(lists:member(maps:get(kind, Failure), ['TooLarge', 'DecodeError']), Failure).

request_on_the_wire() ->
    Peer = weida_http_peer:start([<<"HTTP/1.1 204 No Content\r\n\r\n">>]),
    {ok, Client} = weida_http:client_new(),
    Url = <<(weida_http_peer:url(Peer))/binary, "x?y=1">>,
    {ok, Fields} = weida_http:fields_new([{<<"X-Thing">>, <<"1">>}, {<<"x-thing">>, <<"2">>}]),
    {ok, _} = weida_http:client_request(Client, <<"POST">>, Url, Fields, <<"data">>, infinity),
    [Head] = weida_http_peer:close(Peer),
    ?assertMatch(<<"POST /x?y=1 HTTP/1.1\r\n", _/binary>>, Head),
    Port = integer_to_binary(weida_http_peer:port(Peer)),
    ?assertEqual(<<"127.0.0.1:", Port/binary>>, weida_http_peer:header(Head, <<"host">>)),
    ?assertEqual(<<"4">>, weida_http_peer:header(Head, <<"content-length">>)),
    ?assertEqual(2, length(binary:matches(Head, <<"x-thing:">>))).

%% The application on a server of its own, for a raw client.
with_app(Test) -> with_app(Test, #{}).

with_app(Test, Options) ->
    {_Server, App, Port} = weida_http_app:start(Options),
    try
        Test(Port)
    after
        ?assertEqual([], weida_http_app:stop(App))
    end.

plain_request() ->
    with_app(fun(Port) ->
        Answer = weida_http_peer:raw_exchange(Port, <<"GET /three HTTP/1.1\r\nhost: x\r\nconnection: close\r\n\r\n">>),
        ?assertMatch(<<"HTTP/1.1 200 OK\r\n", _/binary>>, Answer),
        ?assertEqual(<<"3">>, weida_http_peer:header(Answer, <<"content-length">>)),
        ?assertNotEqual(undefined, weida_http_peer:header(Answer, <<"date">>)),
        ?assertEqual(<<"\r\n\r\nabc">>, binary:part(Answer, byte_size(Answer), -7))
    end).

http_1_0_answered() ->
    with_app(fun(Port) ->
        Answer = weida_http_peer:raw_exchange(Port, <<"GET /three HTTP/1.0\r\n\r\n">>),
        ?assertMatch(<<"HTTP/1.1 200", _/binary>>, Answer),
        ?assertEqual(<<"abc">>, binary:part(Answer, byte_size(Answer), -3))
    end).

pipelined() ->
    with_app(fun(Port) ->
        Answer = weida_http_peer:raw_exchange(
            Port,
            <<"GET /three HTTP/1.1\r\nhost: x\r\n\r\nGET /nowhere HTTP/1.1\r\nhost: x\r\nconnection: close\r\n\r\n">>
        ),
        {Ok, _} = binary:match(Answer, <<"HTTP/1.1 200">>),
        {Missing, _} = binary:match(Answer, <<"HTTP/1.1 404">>),
        ?assert(Ok < Missing)
    end).

malformed() ->
    with_app(fun(Port) ->
        Answer = weida_http_peer:raw_exchange(Port, <<"NOT A REQUEST\r\n\r\n">>),
        ?assert(
            Answer =:= <<>> orelse starts(Answer, <<"HTTP/1.1 400">>) orelse starts(Answer, <<"HTTP/1.1 505">>),
            Answer
        )
    end).

other_coding() ->
    with_app(fun(Port) ->
        Answer = weida_http_peer:raw_exchange(
            Port, <<"POST /echo HTTP/1.1\r\nhost: x\r\ntransfer-encoding: gzip\r\nconnection: close\r\n\r\n">>
        ),
        ?assert(
            Answer =:= <<>> orelse starts(Answer, <<"HTTP/1.1 501">>) orelse starts(Answer, <<"HTTP/1.1 400">>),
            Answer
        )
    end).

request_head_past_limit() ->
    Big = binary:copy(<<"a">>, 2000),
    with_app(
        fun(Port) ->
            Answer = weida_http_peer:raw_exchange(Port, <<"GET /three HTTP/1.1\r\nhost: x\r\nx-big: ", Big/binary, "\r\n\r\n">>),
            ?assertEqual(nomatch, binary:match(Answer, <<"200 OK">>))
        end,
        #{limits => #{max_head_bytes => 512}}
    ).

request_head_as_written() ->
    {ok, Server} = weida_http:server_new(),
    {ok, {_, Port}} = weida_http:server_bind_tcp(Server, <<"127.0.0.1:0">>, infinity),
    Seen = weida_testing:async(fun() ->
        {ok, E} = weida_http:server_accept(Server, infinity),
        #{method := Method, path := Path, authority := Authority, headers := Headers, scheme := Scheme} = E,
        ok = weida_http:responder_respond_bytes(E, 200, undefined, <<>>, infinity),
        weida_http:drop(E),
        {Method, Path, Authority, weida_http:fields_get_all(Headers, <<"x-a">>), Scheme}
    end),
    _ = weida_http_peer:raw_exchange(
        Port,
        <<"PROPFIND /a/b?c=d HTTP/1.1\r\nHost: example.test:81\r\nX-A: 1\r\nx-a: 2\r\nconnection: close\r\n\r\n">>
    ),
    ?assertEqual(
        {<<"PROPFIND">>, <<"/a/b?c=d">>, <<"example.test:81">>, [<<"1">>, <<"2">>], http},
        weida_testing:await("the server process", Seen)
    ),
    ok = weida_http:server_close(Server, infinity).

starts(Binary, Prefix) ->
    binary:longest_common_prefix([Binary, Prefix]) =:= byte_size(Prefix).
