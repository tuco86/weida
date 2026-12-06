%% Giving up a wait: a process killed while it waits, a caller's deadline,
%% many waits at once. The Python package's tests/integration/test_cancel.py,
%% where a cancelled task is a process killed in its wait
%% (docs/libraries/http-beam.md section 4), as the JVM package's CancelTest.
%% Where a wait must not have finished, the peer withholds its answer until
%% the test released it, so the outcome is certain. The integration tier.
-module(weida_http_cancel_io_tests).

-include_lib("eunit/include/eunit.hrl").

cancel_test_() ->
    weida_testing:tests([
        {"a round trip runs over the waits", fun round_trip/0},
        {"two hundred requests in flight all finish", fun two_hundred_requests/0},
        {"a hundred receives waiting leave room for the next accept", fun hundred_receives/0},
        {"a killed receive of a chunk loses nothing", fun killed_chunk_receive/0},
        {"a killed accept loses nothing", fun killed_accept/0},
        {"a killed request leaves the client usable", fun killed_request/0},
        {"a caller who stops waiting for another process's request leaves it running",
            fun caller_stops_waiting/0},
        {"a server closed under a waiting accept ends the iteration", fun closed_under_accept/0},
        {"a server closed under a delivery ends it", fun closed_under_delivery/0}
    ]).

round_trip() ->
    {_Server, App, Port} = weida_http_app:start(),
    {ok, Client} = weida_http:client_new(),
    Base = weida_http_app:base(Port),
    Sent = binary:copy(<<"abc">>, 1000),
    {ok, R} = weida_http:client_request(Client, <<"POST">>, <<Base/binary, "/echo">>, undefined, Sent, infinity),
    ?assertEqual({ok, Sent}, weida_http:body_reader_collect(R, 1 bsl 16, infinity)),
    {ok, S} = weida_http:client_request(Client, <<"GET">>, <<Base/binary, "/stream">>, infinity),
    ?assertEqual({ok, <<"onetwothree">>}, weida_http:body_reader_collect(S, 100, infinity)),
    ?assertEqual([], weida_http_app:stop(App)).

two_hundred_requests() ->
    % Every request waits for a reply the server of this node has to make,
    % and the server's own waits are as many. No assertion about time: it
    % ends or it hangs.
    {_Server, App, Port} = weida_http_app:start(),
    {ok, Client} = weida_http:client_new(),
    Url = <<(weida_http_app:base(Port))/binary, "/echo">>,
    Sent = [weida_http_app:pattern(1000 + N) || N <- lists:seq(0, 199)],
    Refs = [
        weida_testing:async(fun() ->
            {ok, R} = weida_http:client_request(Client, <<"POST">>, Url, undefined, Data, infinity),
            {ok, Body} = weida_http:body_reader_collect(R, 1 bsl 20, infinity),
            Body
        end)
     || Data <- Sent
    ],
    ?assertEqual(Sent, [weida_testing:await("a request", Ref) || Ref <- Refs]),
    ?assertEqual([], weida_http_app:stop(App)).

hundred_receives() ->
    % A hundred response bodies each wait for a chunk (one take each), and
    % then a second server has to accept one request, a take that starts
    % only now. No assertion about time: it ends or it hangs.
    {ok, Server} = weida_http:server_new(),
    {ok, {_, Port}} = weida_http:server_bind_tcp(Server, <<"127.0.0.1:0">>, infinity),
    Release = make_ref(),
    Self = self(),
    Serving = spawn_link(fun() -> hold_all(Server, Self, Release, []) end),
    {ok, Client} = weida_http:client_new(),
    Url = <<(weida_http_app:base(Port))/binary, "/hold">>,
    Responses = [
        weida_testing:await("a held response", Ref)
     || Ref <- [
            weida_testing:async(fun() ->
                {ok, R} = weida_http:client_request(Client, <<"GET">>, Url, infinity),
                R
            end)
         || _ <- lists:seq(1, 100)
        ]
    ],
    Takes = [
        weida_testing:spawn_async(fun() -> weida_http:body_reader_chunk(R, infinity) end)
     || R <- Responses
    ],
    [weida_testing:until_waiting(Pid) || {Pid, _} <- Takes],

    % A second server whose accept is a take that starts only now.
    {ok, Other} = weida_http:server_new(),
    {ok, {_, OtherPort}} = weida_http:server_bind_tcp(Other, <<"127.0.0.1:0">>, infinity),
    Accepted = weida_testing:async(fun() -> weida_http:server_accept(Other, infinity) end),
    Quick = weida_testing:async(fun() ->
        weida_http:client_request(Client, <<"GET">>, <<(weida_http_app:base(OtherPort))/binary, "/quick">>, infinity)
    end),
    {ok, Exchange} = weida_testing:await("the second server's accept", Accepted),
    ok = weida_http:responder_respond_bytes(Exchange, 200, undefined, <<"ok">>, infinity),
    weida_http:drop(Exchange),
    ?assertMatch({ok, #{status := 200}}, weida_testing:await("the quick request", Quick)),
    ok = weida_http:server_close(Other, infinity),

    Serving ! {Release, go},
    ?assertEqual(lists:duplicate(100, {ok, <<"x">>}), [weida_testing:await("a take", Ref) || {_, Ref} <- Takes]),
    ok = weida_http:server_close(Server, infinity),
    weida_testing:until_dead(Serving).

%% Takes a hundred exchanges, answers each with a head whose body waits for
%% the release, then writes one byte to each.
hold_all(Server, _Test, Release, Writers) when length(Writers) =:= 100 ->
    receive
        {Release, go} -> ok
    end,
    [
        begin
            ok = weida_http:body_writer_write(W, <<"x">>, infinity),
            ok = weida_http:body_writer_finish(W, infinity),
            weida_http:drop(E)
        end
     || {E, W} <- Writers
    ],
    ?assertMatch({error, #{kind := 'ConnectionClosed'}}, weida_http:server_accept(Server, infinity));
hold_all(Server, Test, Release, Writers) ->
    {ok, Exchange} = weida_http:server_accept(Server, infinity),
    {ok, Writer} = weida_http:responder_respond(Exchange, 200, undefined, infinity),
    hold_all(Server, Test, Release, [{Exchange, Writer} | Writers]).

killed_chunk_receive() ->
    {ok, Server} = weida_http:server_new(),
    {ok, {_, Port}} = weida_http:server_bind_tcp(Server, <<"127.0.0.1:0">>, infinity),
    Held = make_ref(),
    {Serving, Served} = weida_testing:spawn_async(fun() ->
        {ok, Exchange} = weida_http:server_accept(Server, infinity),
        {ok, Writer} = weida_http:responder_respond(Exchange, 200, undefined, infinity),
        ok = weida_http:body_writer_write(Writer, <<"first">>, infinity),
        receive
            {Held, go} -> ok
        end,
        ok = weida_http:body_writer_write(Writer, <<"second">>, infinity),
        ok = weida_http:body_writer_finish(Writer, infinity),
        weida_http:drop(Exchange)
    end),
    {ok, Client} = weida_http:client_new(),
    {ok, R} = weida_http:client_request(Client, <<"GET">>, weida_http_app:base(Port), infinity),
    ?assertEqual({ok, <<"first">>}, weida_http:body_reader_chunk(R, infinity)),
    [killed(fun() -> weida_http:body_reader_chunk(R, infinity) end) || _ <- lists:seq(1, 3)],
    Serving ! {Held, go},
    ?assertEqual({ok, <<"second">>}, weida_http:body_reader_chunk(R, infinity)),
    ?assertEqual(eof, weida_http:body_reader_chunk(R, infinity)),
    weida_testing:await("the server process", Served),
    ok = weida_http:server_close(Server, infinity).

%% Runs Wait in a process of its own, lets it start its wait, and kills it.
killed(Wait) ->
    Pid = spawn(Wait),
    weida_testing:until_waiting(Pid),
    exit(Pid, kill),
    weida_testing:until_dead(Pid).

killed_accept() ->
    {ok, Server} = weida_http:server_new(),
    {ok, {_, Port}} = weida_http:server_bind_tcp(Server, <<"127.0.0.1:0">>, infinity),
    [killed(fun() -> weida_http:server_accept(Server, infinity) end) || _ <- lists:seq(1, 3)],
    {ok, Client} = weida_http:client_new(),
    Request = weida_testing:async(fun() ->
        {ok, R} = weida_http:client_request(Client, <<"GET">>, weida_http_app:base(Port), infinity),
        weida_http:body_reader_collect(R, 10, infinity)
    end),
    {ok, Exchange} = weida_http:server_accept(Server, infinity),
    ok = weida_http:responder_respond_bytes(Exchange, 200, undefined, <<"found">>, infinity),
    ?assertEqual({ok, <<"found">>}, weida_testing:await("the request", Request)),
    weida_http:drop(Exchange),
    ok = weida_http:server_close(Server, infinity).

killed_request() ->
    {ok, Server} = weida_http:server_new(),
    {ok, {_, Port}} = weida_http:server_bind_tcp(Server, <<"127.0.0.1:0">>, infinity),
    Url = weida_http_app:base(Port),
    {ok, Client} = weida_http:client_new(),
    Slow = spawn(fun() -> weida_http:client_request(Client, <<"GET">>, Url, infinity) end),
    % The server has the request and says nothing.
    {ok, Held} = weida_http:server_accept(Server, infinity),
    weida_testing:until_waiting(Slow),
    exit(Slow, kill),
    weida_testing:until_dead(Slow),
    weida_http:drop(Held),
    Follow = weida_testing:async(fun() ->
        {ok, R} = weida_http:client_request(Client, <<"GET">>, Url, infinity),
        weida_http:body_reader_collect(R, 10, infinity)
    end),
    {ok, Exchange} = weida_http:server_accept(Server, infinity),
    ok = weida_http:responder_respond_bytes(Exchange, 200, undefined, <<"served">>, infinity),
    ?assertEqual({ok, <<"served">>}, weida_testing:await("the follow-up request", Follow)),
    weida_http:drop(Exchange),
    ok = weida_http:server_close(Server, infinity).

caller_stops_waiting() ->
    % asyncio.shield's case: the request is its process's, and a caller that
    % stops waiting for that process's answer cancels nothing.
    {ok, Server} = weida_http:server_new(),
    {ok, {_, Port}} = weida_http:server_bind_tcp(Server, <<"127.0.0.1:0">>, infinity),
    {ok, Client} = weida_http:client_new(),
    Ref = weida_testing:async(fun() ->
        weida_http:client_request(Client, <<"GET">>, weida_http_app:base(Port), infinity)
    end),
    {ok, Exchange} = weida_http:server_accept(Server, infinity),
    ?assertEqual(timeout,
        receive
            {Ref, Early} -> {answered_before_the_server, Early}
        after 10 -> timeout
        end
    ),
    ok = weida_http:responder_respond_bytes(Exchange, 200, undefined, <<"x">>, infinity),
    ?assertMatch({ok, #{status := 200}}, weida_testing:await("the request", Ref)),
    weida_http:drop(Exchange),
    ok = weida_http:server_close(Server, infinity).

closed_under_accept() ->
    {ok, Server} = weida_http:server_new(),
    {ok, _} = weida_http:server_bind_tcp(Server, <<"127.0.0.1:0">>, infinity),
    {Accepting, Ref} = weida_testing:spawn_async(fun() -> weida_http:server_accept(Server, infinity) end),
    weida_testing:until_waiting(Accepting),
    ok = weida_http:server_close(Server, infinity),
    ?assertMatch({error, #{kind := 'ConnectionClosed'}}, weida_testing:await("the waiting accept", Ref)).

closed_under_delivery() ->
    {ok, Server} = weida_http:server_new(),
    {ok, _} = weida_http:server_bind_tcp(Server, <<"127.0.0.1:0">>, infinity),
    {ok, Pump} = weida_http:server_deliver(Server, self()),
    weida_testing:until_waiting(Pump),
    ok = weida_http:server_close(Server, infinity),
    receive
        {weida_http_exchange, Server, End} -> ?assertMatch({error, #{kind := 'ConnectionClosed'}}, End)
    end,
    weida_testing:until_dead(Pump).
