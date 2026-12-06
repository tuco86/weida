%% Raw sockets and device/3: the protocol header is the application's, and
%% a forwarder is two raw sockets and one call. A raw REP hands out the
%% request with the tag stack the protocol put in front of it (the request
%% id, with its high bit set), and an answer is sent back with that header
%% on it, to the pipe the request came in on. The Python package's
%% tests/integration/test_raw.py, as the JVM package's RawTest.
-module(weida_nng_raw_io_tests).

-include_lib("eunit/include/eunit.hrl").

raw_test_() ->
    weida_testing:tests([
        {"a raw rep sees the request id a cooked req put in front of the body", fun request_id/0},
        {"a raw send names the pipe it chose", fun chosen_pipe/0},
        {"a raw pub sends to every pipe or all but one", fun broadcast/0},
        {"a device forwards a request and its answer between two raw sockets", fun device/0},
        {"a device refuses protocols that do not pair", fun unpaired/0},
        {"a device stops when its caller's timeout passes", fun device_stops/0},
        {"a raw socket is made of a protocol the library has", fun raw_protocols/0},
        {"a raw socket takes messages and not bodies", fun messages_only/0}
    ]).

raw(Context, Protocol) ->
    {ok, Socket} = weida_nng:raw_socket_open(Context, Protocol),
    weida_nng_io:held(Socket).

request_id() ->
    Context = weida_nng_io:context(),
    Raw = raw(Context, rep),
    Client = weida_nng_io:socket(req, Context),
    {ok, Url} = weida_nng:socket_listen(Raw, <<"tcp://127.0.0.1:0">>, infinity),
    {ok, _} = weida_nng:socket_dial(Client, Url, infinity),
    ok = weida_nng:socket_send(Client, <<"ping">>, infinity),
    {ok, {Pipe, #{header := Header, body := Body}}} = weida_nng:socket_recv(Raw, infinity),
    % A raw receive is the body exactly as it arrived: the request id, one
    % 32-bit word with its high bit set (the end of the tag stack), and the
    % payload behind it.
    <<Id:4/binary, Payload/binary>> = Body,
    ?assertEqual(<<"ping">>, Payload),
    <<High:1, _:31>> = Id,
    ?assertEqual(1, High),
    ?assertEqual(<<>>, Header),
    % The answer carries the id back, to the pipe the request came in on.
    ok = weida_nng:raw_socket_send_to(Raw, Pipe, #{body => <<Id/binary, "pong">>}, infinity),
    ?assertEqual(<<"pong">>, weida_nng_io:received(Client, "the answer")),
    {ok, Pipes} = weida_nng:socket_pipe_infos(Raw),
    ?assert(lists:member(Pipe, [P || #{id := P} <- Pipes])),
    {ok, _} = weida_nng_io:shutdown(Context).

chosen_pipe() ->
    Context = weida_nng_io:context(),
    Raw = raw(Context, push),
    Pull = weida_nng_io:socket(pull, Context),
    {ok, Url} = weida_nng:socket_listen(Pull, <<"tcp://127.0.0.1:0">>, infinity),
    {ok, _} = weida_nng:socket_dial(Raw, Url, infinity),
    {ok, Chosen} = weida_nng:socket_send(Raw, #{body => <<"task">>}, infinity),
    {ok, [#{id := Only}]} = weida_nng:socket_pipe_infos(Raw),
    ?assertEqual(Only, Chosen),
    ?assertEqual(<<"task">>, weida_nng_io:received(Pull, "the task")),
    {ok, _} = weida_nng_io:shutdown(Context).

broadcast() ->
    Context = weida_nng_io:context(),
    Raw = raw(Context, pub),
    {ok, Url} = weida_nng:socket_listen(Raw, <<"tcp://127.0.0.1:0">>, infinity),
    Subscribers = [weida_nng_io:socket(sub, Context, #{subscribe => <<>>}) || _ <- [1, 2]],
    [{ok, _} = weida_nng:socket_dial(S, Url, infinity) || S <- Subscribers],
    weida_nng_io:pipes(Raw, 2),
    ?assertEqual({ok, #{queued => 2, dropped => 0}}, weida_nng:raw_socket_send_to_all(Raw, #{body => <<"all">>})),
    {ok, [#{id := First}, _]} = weida_nng:socket_pipe_infos(Raw),
    ?assertEqual(
        {ok, #{queued => 1, dropped => 0}},
        weida_nng:raw_socket_send_to_all_excluding(Raw, First, #{body => <<"not the first">>})
    ),
    [?assertEqual(<<"all">>, weida_nng_io:received(S, "the publication to all")) || S <- Subscribers],
    % Exactly one of the two gets the second publication: one receive of
    % the two completes, the other is still waiting when its socket closes.
    Waits = [{S, weida_testing:async(fun() -> weida_nng:socket_recv(S, infinity) end)} || S <- Subscribers],
    Arrived = receive_first([Ref || {_, Ref} <- Waits]),
    ?assertEqual({ok, <<"not the first">>}, Arrived),
    [weida_nng:socket_close(S) || S <- Subscribers],
    Rest = [weida_testing:await("the other receive", Ref) || {_, Ref} <- Waits],
    ?assertEqual(1, length([ok || {ok, _} <- Rest])),
    {ok, _} = weida_nng_io:shutdown(Context).

%% The value of whichever of Refs answers first.
receive_first(Refs) ->
    receive
        {Ref, Value} = Message ->
            case lists:member(Ref, Refs) of
                true ->
                    % Put it back for the await of every reference.
                    self() ! Message,
                    Value;
                false ->
                    receive_first(Refs)
            end
    end.

device() ->
    Context = weida_nng_io:context(),
    Front = raw(Context, rep),
    Back = raw(Context, req),
    {ok, FrontUrl} = weida_nng:socket_listen(Front, <<"tcp://127.0.0.1:0">>, infinity),
    {ok, BackUrl} = weida_nng:socket_listen(Back, <<"tcp://127.0.0.1:0">>, infinity),
    Forwarding = weida_testing:async(fun() -> weida_nng:device(Front, Back, infinity) end),
    Client = weida_nng_io:socket(req, Context),
    Worker = weida_nng_io:socket(rep, Context),
    {ok, _} = weida_nng:socket_dial(Client, FrontUrl, infinity),
    {ok, _} = weida_nng:socket_dial(Worker, BackUrl, infinity),
    weida_nng_io:pipes(Front, 1),
    weida_nng_io:pipes(Back, 1),
    ok = weida_nng:socket_send(Client, <<"through the broker">>, infinity),
    ?assertEqual(<<"through the broker">>, weida_nng_io:received(Worker, "the forwarded request")),
    ok = weida_nng:socket_send(Worker, <<"and back">>, infinity),
    ?assertEqual(<<"and back">>, weida_nng_io:received(Client, "the forwarded answer")),
    ok = weida_nng:socket_close(Front),
    {ok, #{forwarded := Forwarded, dropped := Dropped}} = weida_testing:await("the device to end", Forwarding),
    ?assert(Forwarded >= 2),
    ?assertEqual(0, Dropped),
    {ok, _} = weida_nng_io:shutdown(Context).

unpaired() ->
    Context = weida_nng_io:context(),
    ?assertMatch({error, #{kind := 'ENOTSUP'}}, weida_nng:device(raw(Context, req), raw(Context, req), infinity)),
    {ok, _} = weida_nng_io:shutdown(Context).

device_stops() ->
    % Python's cancelled task: the caller's own deadline ends the device,
    % and both sockets are left to close.
    Context = weida_nng_io:context(),
    Front = raw(Context, rep),
    Back = raw(Context, req),
    ?assertMatch({error, #{kind := 'ETIMEDOUT', code := again}}, weida_nng:device(Front, Back, 50)),
    % So does the waiting process's exit.
    Waiting = spawn(fun() -> weida_nng:device(Front, Back, infinity) end),
    weida_testing:until_waiting(Waiting),
    exit(Waiting, kill),
    weida_testing:until_dead(Waiting),
    ok = weida_nng:socket_close(Front),
    ok = weida_nng:socket_close(Back),
    {ok, _} = weida_nng_io:shutdown(Context).

raw_protocols() ->
    Context = weida_nng_io:context(),
    ?assertError(badarg, weida_nng:raw_socket_open(Context, 'no-such-protocol')),
    ?assertError(badarg, weida_nng:raw_socket_open(Context, 12345)),
    {ok, Bus} = weida_nng:raw_socket_open(Context, maps:get(bus, weida_nng:protocols())),
    weida_nng_io:held(Bus),
    ?assertEqual(bus, weida_nng:socket_protocol(Bus)),
    {ok, _} = weida_nng_io:shutdown(Context).

messages_only() ->
    Context = weida_nng_io:context(),
    Raw = raw(Context, push),
    ?assertError(badarg, weida_nng:socket_send(Raw, <<"a body">>, infinity)),
    ?assertError(badarg, weida_nng:device(Raw, weida_nng_io:socket(pull, Context), infinity)),
    {ok, _} = weida_nng_io:shutdown(Context).
