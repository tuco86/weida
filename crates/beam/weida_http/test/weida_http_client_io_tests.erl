%% The application's own client against its own server on loopback, plain
%% HTTP/1.1: requests and responses, bodies by call and as messages,
%% exchanges by call and as messages, the deadlines of the caller. The
%% Python package's tests/integration/test_asyncio.py and test_sync.py
%% (docs/libraries/http-beam.md section 8), as the JVM package's ClientTest.
%% The integration tier: sockets on 127.0.0.1.
-module(weida_http_client_io_tests).

-include_lib("eunit/include/eunit.hrl").

client_test_() ->
    weida_testing:tests([
        {"a plain request reads back its head, fields and body", fun plain_request/0},
        {"a megabyte posted is echoed and a request field comes back", fun megabyte_echo/0},
        {"a body is a stream of chunks ending with trailers, and stays ended", fun chunks/0},
        {"a body arrives as messages, and a stop loses no chunk", fun body_as_messages/0},
        {"a chunk a stopped delivery took is collected first", fun stopped_delivery_collected/0},
        {"a streamed upload carries its trailers to the server", fun upload_with_trailers/0},
        {"a streamed upload without trailers", fun upload_without_trailers/0},
        {"a body past the cap is refused with the cap recorded", fun past_the_cap/0},
        {"a declared length past the cap is refused before anything is read", fun declared_past_cap/0},
        {"no cap is asked for by name", fun no_cap/0},
        {"a read after some chunks collects the rest and loses no byte", fun read_after_chunks/0},
        {"a cap counts the chunks already taken", fun cap_counts_chunks/0},
        {"a status and a method are what the peer wrote", fun status_and_method/0},
        {"an exchange nobody answers is answered 500", fun nobody_answers/0},
        {"a status the library refuses fails the respond and spends the exchange", fun refused_status/0},
        {"an exchange is answered once", fun answered_once/0},
        {"a sensitive field reaches the server as any other", fun sensitive_field/0},
        {"fifty requests in flight at once are each answered", fun fifty_in_flight/0},
        {"one client serves from several processes", fun several_processes/0},
        {"exchanges arrive as messages", fun exchanges_as_messages/0},
        {"closing the server ends the iteration and refuses accept", fun close_ends_iteration/0},
        {"a connect to a port nobody listens on fails with the transport", fun closed_port/0},
        {"a client is usable after a failure and after a refusal", fun usable_after_failure/0},
        {"connections are reused between requests and released with the response", fun reused/0},
        {"an accept that times out loses nothing", fun accept_times_out/0},
        {"a receive that times out leaves the body alone", fun receive_times_out/0},
        {"a request that times out is abandoned and the client serves on", fun request_times_out/0},
        {"a handle dropped while a process waits on it ends the wait with Closed",
            fun dropped_under_a_wait/0}
    ]).

%% Runs Body(Base, Client, App) against a running application and checks
%% that it saw nothing unexpected.
scenario(Body) -> scenario(Body, #{}, accept).

scenario(Body, ClientOptions, Mode) ->
    {_Server, App, Port} = weida_http_app:start(#{}, Mode),
    {ok, Client} = weida_http:client_new(ClientOptions),
    try
        Body(weida_http_app:base(Port), Client, App)
    after
        ?assertEqual([], weida_http_app:stop(App)),
        weida_http:drop(Client)
    end.

url(Base, Path) -> <<Base/binary, Path/binary>>.

get(Client, Url) ->
    {ok, Response} = weida_http:client_request(Client, <<"GET">>, Url, infinity),
    Response.

post(Client, Url, Body) ->
    {ok, Response} = weida_http:client_request(Client, <<"POST">>, Url, undefined, Body, infinity),
    Response.

plain_request() ->
    scenario(fun(Base, Client, _App) ->
        {ok, R} = weida_http:client_request(
            Client, <<"GET">>, url(Base, <<"/three">>), [{<<"x-extra">>, <<"1">>}], undefined, infinity
        ),
        ?assertMatch(#{status := 200, version := 'HTTP/1.1'}, R),
        #{headers := Headers} = R,
        ?assertEqual(<<"GET">>, weida_http:fields_get(Headers, <<"x-method">>)),
        ?assertEqual(<<"/three">>, weida_http:fields_get(Headers, <<"x-path">>)),
        ?assertEqual(<<"HTTP/1.1">>, weida_http:fields_get(Headers, <<"x-version">>)),
        ?assertEqual(<<"http">>, weida_http:fields_get(Headers, <<"x-scheme">>)),
        ?assertEqual(<<"3">>, weida_http:fields_get(Headers, <<"content-length">>)),
        ?assertNotEqual(undefined, weida_http:fields_get(Headers, <<"date">>)),
        ?assertEqual(3, weida_http:body_reader_content_length(R)),
        ?assertEqual({ok, <<"abc">>}, weida_http:body_reader_collect(R, 1024, infinity))
    end).

megabyte_echo() ->
    Sent = weida_http_app:pattern(1 bsl 20),
    scenario(fun(Base, Client, _App) ->
        {ok, R} = weida_http:client_request(
            Client, <<"POST">>, url(Base, <<"/echo">>), #{<<"x-in">> => <<"hello">>}, Sent, infinity
        ),
        ?assertEqual(<<"hello">>, weida_http:fields_get(maps:get(headers, R), <<"x-out">>)),
        ?assertEqual({ok, Sent}, weida_http:body_reader_collect(R, 2 bsl 20, infinity))
    end).

chunks() ->
    scenario(fun(Base, Client, _App) ->
        R = get(Client, url(Base, <<"/stream">>)),
        ?assertEqual(undefined, weida_http:body_reader_content_length(R), "a response with no length is chunked"),
        ?assertEqual(undefined, weida_http:body_reader_trailers(R), "the body has not ended"),
        Chunks = drain(R),
        ?assertEqual(<<"onetwothree">>, iolist_to_binary(Chunks)),
        ?assert(lists:all(fun(C) -> is_binary(C) andalso C =/= <<>> end, Chunks)),
        ?assertEqual([{<<"x-end">>, <<"done">>}], weida_http:body_reader_trailers(R)),
        ?assertEqual(eof, weida_http:body_reader_chunk(R, infinity), "an ended body stays ended"),
        ?assertEqual([], drain(R))
    end).

drain(Body) ->
    case weida_http:body_reader_chunk(Body, infinity) of
        {ok, Chunk} -> [Chunk | drain(Body)];
        eof -> []
    end.

body_as_messages() ->
    scenario(fun(Base, Client, _App) ->
        #{body := Body} = R = get(Client, url(Base, <<"/stream">>)),
        {ok, Pump} = weida_http:body_reader_deliver(R, self()),
        Chunks = messages(Body),
        ?assertEqual(<<"onetwothree">>, iolist_to_binary(Chunks)),
        weida_testing:until_dead(Pump),
        ?assertEqual([{<<"x-end">>, <<"done">>}], weida_http:body_reader_trailers(R)),
        % A delivery stopped at once loses nothing: the next body's chunks
        % are all there, by message or by call.
        Next = get(Client, url(Base, <<"/stream">>)),
        {ok, Stopped} = weida_http:body_reader_deliver(Next, self()),
        ok = weida_http:body_reader_deliver_stop(Stopped),
        #{body := NextBody} = Next,
        Sent = flush(NextBody),
        ?assertEqual(<<"onetwothree">>, iolist_to_binary([Sent, drain(Next)]))
    end).

%% The chunks delivered for Body up to its end, which is `eof`.
messages(Body) ->
    receive
        {weida_http_chunk, Body, {ok, Chunk}} -> [Chunk | messages(Body)];
        {weida_http_chunk, Body, eof} -> []
    end.

%% The chunks delivered already.
flush(Body) ->
    receive
        {weida_http_chunk, Body, {ok, Chunk}} -> [Chunk | flush(Body)]
    after 0 -> []
    end.

stopped_delivery_collected() ->
    % A delivery that stops in the instant it took a chunk gives the chunk
    % back to the body (weida_core:give_back/3); a collect then counts it
    % and returns it first.
    scenario(fun(Base, Client, _App) ->
        #{body := Body} = R = post(Client, url(Base, <<"/echo">>), weida_http_app:pattern(300000)),
        {ok, First} = weida_http:body_reader_chunk(R, infinity),
        ok = weida_core:give_back(weida_http_nif, Body, {ok, First}),
        ?assertMatch(
            {error, #{kind := 'TooLarge', max := 10}}, weida_http:body_reader_collect(R, 10, infinity)
        ),
        ?assertEqual({ok, First}, weida_http:body_reader_chunk(R, infinity), "a refused collect gives it back"),
        ok = weida_core:give_back(weida_http_nif, Body, {ok, First}),
        {ok, All} = weida_http:body_reader_collect(R, 1 bsl 20, infinity),
        ?assertEqual(weida_http_app:pattern(300000), All)
    end).

upload_with_trailers() ->
    scenario(fun(Base, Client, _App) ->
        {ok, Request} = weida_http:client_open(
            Client, <<"PUT">>, url(Base, <<"/trailers">>), [{<<"content-type">>, <<"application/octet-stream">>}], infinity
        ),
        ok = weida_http:open_request_write(Request, <<"part one ">>, infinity),
        ok = weida_http:open_request_write(Request, <<>>, infinity),
        ok = weida_http:open_request_write(Request, weida_http_app:pattern(100000), infinity),
        {ok, R} = weida_http:open_request_finish_with_trailers(
            Request, [{<<"x-in">>, <<"from the client">>}], infinity
        ),
        ?assertMatch(#{status := 200}, R),
        ?assertEqual({ok, <<"from the client">>}, weida_http:body_reader_collect(R, 100, infinity)),
        % The request is spent.
        ?assertMatch({error, #{kind := 'ConnectionClosed'}}, weida_http:open_request_write(Request, <<"x">>, infinity))
    end).

upload_without_trailers() ->
    scenario(fun(Base, Client, _App) ->
        {ok, Request} = weida_http:client_open(Client, <<"POST">>, url(Base, <<"/echo">>), infinity),
        ok = weida_http:open_request_write(Request, <<"abc">>, infinity),
        {ok, R} = weida_http:open_request_finish(Request, infinity),
        ok = weida_http:drop(Request),
        ?assertEqual({ok, <<"abc">>}, weida_http:body_reader_collect(R, 100, infinity))
    end).

past_the_cap() ->
    scenario(fun(Base, Client, _App) ->
        R = get(Client, url(Base, <<"/stream">>)),
        ?assertMatch({error, #{kind := 'TooLarge', max := 4}}, weida_http:body_reader_collect(R, 4, infinity))
    end).

declared_past_cap() ->
    scenario(fun(Base, Client, _App) ->
        R = post(Client, url(Base, <<"/echo">>), weida_http_app:pattern(1000)),
        ?assertMatch({error, #{kind := 'TooLarge', max := 10}}, weida_http:body_reader_collect(R, 10, infinity))
    end).

no_cap() ->
    scenario(fun(Base, Client, _App) ->
        R = post(Client, url(Base, <<"/echo">>), weida_http_app:pattern(5000)),
        ?assertEqual({ok, weida_http_app:pattern(5000)}, weida_http:body_reader_collect(R, infinity, infinity)),
        Three = get(Client, url(Base, <<"/three">>)),
        ?assertError(badarg, weida_http:body_reader_collect(Three, undefined, infinity)),
        ?assertError(badarg, weida_http:body_reader_collect(Three, -1, infinity)),
        weida_http:drop(Three)
    end).

read_after_chunks() ->
    scenario(fun(Base, Client, _App) ->
        R = post(Client, url(Base, <<"/echo">>), weida_http_app:pattern(300000)),
        {ok, First} = weida_http:body_reader_chunk(R, infinity),
        {ok, Rest} = weida_http:body_reader_collect(R, 1 bsl 20, infinity),
        ?assertEqual(weida_http_app:pattern(300000), <<First/binary, Rest/binary>>)
    end).

cap_counts_chunks() ->
    scenario(fun(Base, Client, _App) ->
        R = post(Client, url(Base, <<"/echo">>), weida_http_app:pattern(300000)),
        {ok, Taken} = weida_http:body_reader_chunk(R, infinity),
        ?assertMatch(
            {error, #{kind := 'TooLarge'}}, weida_http:body_reader_collect(R, byte_size(Taken) + 10, infinity)
        )
    end).

status_and_method() ->
    scenario(fun(Base, Client, _App) ->
        Missing = get(Client, url(Base, <<"/nowhere">>)),
        ?assertMatch(#{status := 404}, Missing),
        ?assertNot(weida_http:status_is_success(maps:get(status, Missing))),
        ?assertEqual({ok, <<>>}, weida_http:body_reader_collect(Missing, 10, infinity)),
        ?assertEqual(0, weida_http:body_reader_content_length(Missing)),
        {ok, Head} = weida_http:client_request(Client, "HEAD", url(Base, <<"/three">>), infinity),
        ?assertMatch(#{status := 200}, Head),
        ?assertEqual(<<"HEAD">>, weida_http:fields_get(maps:get(headers, Head), <<"x-method">>)),
        ?assertEqual({ok, <<>>}, weida_http:body_reader_collect(Head, 10, infinity))
    end).

nobody_answers() ->
    scenario(fun(Base, Client, _App) ->
        ?assertMatch(#{status := 500}, get(Client, url(Base, <<"/forget">>)))
    end).

refused_status() ->
    scenario(fun(Base, Client, App) ->
        ?assertMatch(#{status := 500}, get(Client, url(Base, <<"/refuse">>))),
        [Refused] = weida_http_app:refused(App),
        ?assertMatch(#{kind := 'ProtocolError'}, Refused),
        ?assertMatch(#{status := 404}, get(Client, url(Base, <<"/nowhere">>)))
    end).

answered_once() ->
    {ok, Server} = weida_http:server_new(),
    {ok, {{127, 0, 0, 1}, Port}} = weida_http:server_bind_tcp(Server, {{127, 0, 0, 1}, 0}, infinity),
    {ok, Client} = weida_http:client_new(),
    Request = weida_testing:async(fun() -> get(Client, weida_http_app:base(Port)) end),
    {ok, Exchange} = weida_http:server_accept(Server, infinity),
    ?assertMatch(#{method := <<"GET">>, path := <<"/">>, scheme := http, version := 'HTTP/1.1'}, Exchange),
    ?assertMatch(<<"127.0.0.1:", _/binary>>, maps:get(peer, Exchange)),
    ?assertEqual(<<"127.0.0.1:", (integer_to_binary(Port))/binary>>, maps:get(authority, Exchange)),
    ok = weida_http:responder_respond_bytes(Exchange, 204, undefined, undefined, infinity),
    ?assertMatch(
        {error, #{kind := 'Closed'}}, weida_http:responder_respond_bytes(Exchange, 200, undefined, undefined, infinity)
    ),
    ?assertMatch({error, #{kind := 'Closed'}}, weida_http:responder_respond(Exchange, 200, undefined, infinity)),
    ?assertMatch(#{status := 204}, weida_testing:await("the request", Request)),
    weida_http:drop(Exchange),
    ok = weida_http:server_close(Server, infinity).

sensitive_field() ->
    {ok, Server} = weida_http:server_new(),
    {ok, {_, Port}} = weida_http:server_bind_tcp(Server, <<"127.0.0.1:0">>, infinity),
    {ok, Client} = weida_http:client_new(),
    {ok, Fields} = weida_http:fields_append_sensitive([], <<"Authorization">>, <<"Bearer secret">>),
    Request = weida_testing:async(fun() ->
        weida_http:client_request(Client, <<"GET">>, weida_http_app:base(Port), Fields, undefined, infinity)
    end),
    {ok, Exchange} = weida_http:server_accept(Server, infinity),
    ?assertEqual(<<"Bearer secret">>, weida_http:fields_get(maps:get(headers, Exchange), <<"authorization">>)),
    ok = weida_http:responder_respond_bytes(Exchange, 204, undefined, undefined, infinity),
    ?assertMatch({ok, #{status := 204}}, weida_testing:await("the request", Request)),
    weida_http:drop(Exchange),
    ok = weida_http:server_close(Server, infinity).

fifty_in_flight() ->
    scenario(fun(Base, Client, _App) ->
        Sent = [weida_http_app:pattern(1000 + N) || N <- lists:seq(0, 49)],
        Refs = [weida_testing:async(fun() -> echo(Client, Base, Data) end) || Data <- Sent],
        ?assertEqual(Sent, [weida_testing:await("a request", Ref) || Ref <- Refs])
    end).

echo(Client, Base, Data) ->
    R = post(Client, url(Base, <<"/echo">>), Data),
    {ok, Body} = weida_http:body_reader_collect(R, 1 bsl 20, infinity),
    Body.

several_processes() ->
    scenario(fun(Base, Client, _App) ->
        Refs = [
            {N, weida_testing:async(fun() -> echo(Client, Base, weida_http_app:pattern(1000 + N)) end)}
         || N <- lists:seq(0, 7)
        ],
        [?assertEqual(weida_http_app:pattern(1000 + N), weida_testing:await("a request process", Ref)) || {N, Ref} <- Refs]
    end).

exchanges_as_messages() ->
    % The application takes its exchanges as the messages of
    % server_deliver/2; its stop is the end message of a closed server.
    scenario(
        fun(Base, Client, _App) ->
            ?assertEqual({ok, <<"abc">>}, weida_http:body_reader_collect(get(Client, url(Base, <<"/three">>)), 10, infinity)),
            ?assertEqual(weida_http_app:pattern(5000), echo(Client, Base, weida_http_app:pattern(5000)))
        end,
        #{},
        deliver
    ),
    % A delivery stopped with no exchange loses none: the next accept gets it.
    {ok, Server} = weida_http:server_new(),
    {ok, {_, Port}} = weida_http:server_bind_tcp(Server, <<"127.0.0.1:0">>, infinity),
    {ok, Pump} = weida_http:server_deliver(Server, self()),
    ok = weida_http:server_deliver_stop(Pump),
    {ok, Client} = weida_http:client_new(),
    Request = weida_testing:async(fun() -> get(Client, weida_http_app:base(Port)) end),
    Exchange =
        receive
            {weida_http_exchange, Server, {ok, Sent}} -> Sent
        after 0 ->
            {ok, Taken} = weida_http:server_accept(Server, infinity),
            Taken
        end,
    ok = weida_http:responder_respond_bytes(Exchange, 200, undefined, <<"found">>, infinity),
    ?assertMatch(#{status := 200}, weida_testing:await("the request", Request)),
    weida_http:drop(Exchange),
    {ok, End} = weida_http:server_deliver(Server, self()),
    ok = weida_http:server_close(Server, infinity),
    receive
        {weida_http_exchange, Server, Ended} ->
            ?assertMatch({error, #{kind := 'ConnectionClosed'}}, Ended)
    end,
    weida_testing:until_dead(End).

close_ends_iteration() ->
    {Server, App, _Port} = weida_http_app:start(),
    ?assertEqual([], weida_http_app:stop(App)),
    ?assertMatch({error, #{kind := 'ConnectionClosed'}}, weida_http:server_accept(Server, infinity)),
    {ok, Pump} = weida_http:server_deliver(Server, self()),
    receive
        {weida_http_exchange, Server, End} -> ?assertMatch({error, #{kind := 'ConnectionClosed'}}, End)
    end,
    weida_testing:until_dead(Pump).

closed_port() ->
    {ok, Probe} = gen_tcp:listen(0, [{ip, {127, 0, 0, 1}}]),
    {ok, Port} = inet:port(Probe),
    ok = gen_tcp:close(Probe),
    {ok, Client} = weida_http:client_new(),
    {error, Failure} = weida_http:client_request(Client, <<"GET">>, weida_http_app:base(Port), infinity),
    ?assertMatch(#{kind := 'Io', code := io, os_code := _}, Failure),
    ?assertNotEqual(0, maps:get(os_code, Failure)).

usable_after_failure() ->
    scenario(fun(Base, Client, _App) ->
        ?assertMatch({error, #{kind := 'InvalidUrl'}}, weida_http:client_request(Client, <<"GET">>, <<"ftp://x/">>, infinity)),
        ?assertMatch({error, #{kind := 'Unsupported'}}, weida_http:client_request(Client, <<"CONNECT">>, Base, infinity)),
        ?assertMatch(#{status := 200}, get(Client, url(Base, <<"/three">>)))
    end).

reused() ->
    scenario(fun(Base, Client, _App) ->
        [
            ?assertEqual({ok, <<"abc">>}, weida_http:body_reader_collect(get(Client, url(Base, <<"/three">>)), 10, infinity))
         || _ <- lists:seq(1, 5)
        ],
        % A response nobody reads is released with its body.
        [ok = weida_http:drop(get(Client, url(Base, <<"/three">>))) || _ <- lists:seq(1, 3)],
        ?assertMatch(#{status := 200}, get(Client, url(Base, <<"/three">>)))
    end).

accept_times_out() ->
    {ok, Server} = weida_http:server_new(),
    {ok, {_, Port}} = weida_http:server_bind_tcp(Server, {"127.0.0.1", 0}, infinity),
    ?assertMatch({error, #{kind := 'Timeout'}}, weida_http:server_accept(Server, 0)),
    {ok, Client} = weida_http:client_new(),
    Request = weida_testing:async(fun() -> get(Client, weida_http_app:base(Port)) end),
    {ok, Exchange} = weida_http:server_accept(Server, infinity),
    ok = weida_http:responder_respond_bytes(Exchange, 200, undefined, <<"late">>, infinity),
    R = weida_testing:await("the request", Request),
    ?assertEqual({ok, <<"late">>}, weida_http:body_reader_collect(R, 10, infinity)),
    ok = weida_http:server_close(Server, infinity).

receive_times_out() ->
    % The server holds the second chunk back until the client saw its
    % receive time out, so the timeout is certain.
    {ok, Server} = weida_http:server_new(),
    {ok, {_, Port}} = weida_http:server_bind_tcp(Server, <<"127.0.0.1:0">>, infinity),
    Self = self(),
    Held = make_ref(),
    {Serving, Served} = weida_testing:spawn_async(fun() ->
        {ok, Exchange} = weida_http:server_accept(Server, infinity),
        {ok, Writer} = weida_http:responder_respond(Exchange, 200, undefined, infinity),
        ok = weida_http:body_writer_write(Writer, <<"first">>, infinity),
        Self ! {Held, self()},
        receive
            {Held, go} -> ok
        end,
        ok = weida_http:body_writer_write(Writer, <<"second">>, infinity),
        ok = weida_http:body_writer_finish(Writer, infinity),
        weida_http:drop(Exchange)
    end),
    {ok, Client} = weida_http:client_new(),
    R = get(Client, weida_http_app:base(Port)),
    ?assertEqual({ok, <<"first">>}, weida_http:body_reader_chunk(R, infinity)),
    weida_testing:await("the server to hold the second chunk", Held),
    ?assertMatch({error, #{kind := 'Timeout', code := again}}, weida_http:body_reader_chunk(R, 10)),
    Serving ! {Held, go},
    ?assertEqual({ok, <<"second">>}, weida_http:body_reader_collect(R, 100, infinity)),
    weida_testing:await("the server process", Served),
    ok = weida_http:server_close(Server, infinity).

request_times_out() ->
    {ok, Server} = weida_http:server_new(),
    {ok, {_, Port}} = weida_http:server_bind_tcp(Server, <<"127.0.0.1:0">>, infinity),
    Release = make_ref(),
    Self = self(),
    {Serving, Served} = weida_testing:spawn_async(fun() ->
        {ok, First} = weida_http:server_accept(Server, infinity),
        Self ! {Release, self()},
        receive
            {Release, go} -> ok
        end,
        % The client abandoned it, and its connection may be gone.
        _ = weida_http:responder_respond_bytes(First, 200, undefined, <<"too late">>, infinity),
        weida_http:drop(First),
        serve_on(Server)
    end),
    {ok, Client} = weida_http:client_new(),
    Url = weida_http_app:base(Port),
    Pending = weida_testing:async(fun() -> weida_http:client_request(Client, <<"GET">>, Url, 50) end),
    weida_testing:await("the server to hold the first request", Release),
    ?assertMatch({error, #{kind := 'Timeout'}}, weida_testing:await("the request to time out", Pending)),
    Serving ! {Release, go},
    ?assertEqual({ok, <<"served">>}, weida_http:body_reader_collect(get(Client, Url), 100, infinity)),
    ok = weida_http:server_close(Server, infinity),
    weida_testing:await("the server process", Served).

serve_on(Server) ->
    case weida_http:server_accept(Server, infinity) of
        {ok, Exchange} ->
            ok = weida_http:responder_respond_bytes(Exchange, 200, undefined, <<"served">>, infinity),
            weida_http:drop(Exchange),
            serve_on(Server);
        {error, #{kind := 'ConnectionClosed'}} ->
            ok
    end.

dropped_under_a_wait() ->
    {ok, Server} = weida_http:server_new(),
    {ok, _} = weida_http:server_bind_tcp(Server, <<"127.0.0.1:0">>, infinity),
    {Accepting, Ref} = weida_testing:spawn_async(fun() -> weida_http:server_accept(Server, infinity) end),
    weida_testing:until_waiting(Accepting),
    ok = weida_http:drop(Server),
    ?assertMatch({error, #{kind := 'Closed'}}, weida_testing:await("the accepting process", Ref)).
