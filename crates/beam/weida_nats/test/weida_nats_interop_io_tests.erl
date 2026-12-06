%% Interop: this client against a real nats-server (the Python package's
%% tests/integration/test_interop.py, the JVM package's InteropTest).
%% weida_nats_server proves the sequence, what this client puts on the wire
%% and in what order; it cannot prove interoperability, since a server this
%% repository wrote agrees with a client this repository wrote by
%% construction. Only the real binary can. Every test starts its own server
%% on 127.0.0.1 at a port it chooses (-a 127.0.0.1 -p -1, read back from its
%% log, readiness observed in the log rather than slept on) and stops it on
%% every path; where no nats-server is on PATH, the tests are left out with
%% the ways to install one.
-module(weida_nats_interop_io_tests).

-include_lib("eunit/include/eunit.hrl").

-define(PATIENT, 3600000).

interop_test_() ->
    Tests = [
        {"the round trip against nats-server", fun round_trip/0},
        {"a responder on one connection answers a requester on another", fun two_connections/0},
        {"headers and a reply subject cross nats-server", fun headers_and_reply/0},
        {"a queue group gets one copy per publication from nats-server", fun queue_group/0},
        {"unsubscribe after a count is honoured by nats-server and the client", fun unsubscribe_after/0},
        {"request many collects every responder of nats-server", fun request_many/0},
        {"a payload above nats-server's max payload is refused before the wire", fun payload_too_large/0},
        {"messages of nats-server arrive as messages", fun delivered/0},
        {"the connection ends when nats-server goes away", fun server_goes_away/0}
    ],
    case os:find_executable("nats-server") of
        false ->
            io:format(
                user,
                "~s: ~b tests skipped: no nats-server on PATH. Install one with:~n"
                "  brew install nats-server~n"
                "  go install github.com/nats-io/nats-server/v2@latest~n"
                "  or a release archive of https://github.com/nats-io/nats-server/releases~n",
                [?MODULE, length(Tests)]
            ),
            [];
        _ ->
            weida_testing:tests(Tests)
    end.

%% ---- the server ----

%% A nats-server of its own: {Port, Owner}, Owner the process holding it.
start() ->
    Self = self(),
    Ref = make_ref(),
    Owner = spawn(fun() ->
        Exe = os:find_executable("nats-server"),
        Server = open_port({spawn_executable, Exe}, [
            {args, ["-a", "127.0.0.1", "-p", "-1"]}, stderr_to_stdout, binary, {line, 4096}, exit_status
        ]),
        {os_pid, OsPid} = erlang:port_info(Server, os_pid),
        Self ! {Ref, ready(Server, undefined)},
        receive
            {stop, From, StopRef} ->
                os:cmd("kill " ++ integer_to_list(OsPid)),
                exited(Server),
                From ! {StopRef, ok}
        end
    end),
    Port = weida_testing:await("nats-server to be ready", Ref),
    {Port, Owner}.

%% The port of the log line "Listening for client connections on
%% 127.0.0.1:<port>", once the log says the server is ready.
ready(Server, Port) ->
    receive
        {Server, {data, {eol, Line}}} ->
            case re:run(Line, "Listening for client connections on [^:]+:(\\d+)", [{capture, all_but_first, binary}]) of
                {match, [P]} ->
                    ready(Server, binary_to_integer(P));
                nomatch ->
                    case binary:match(Line, <<"Server is ready">>) of
                        nomatch -> ready(Server, Port);
                        _ when Port =/= undefined -> Port
                    end
            end;
        {Server, {data, {noeol, _}}} ->
            ready(Server, Port);
        {Server, {exit_status, Status}} ->
            erlang:error({nats_server_exited, Status})
    end.

exited(Server) ->
    receive
        {Server, {exit_status, _}} -> ok;
        {Server, {data, _}} -> exited(Server)
    end.

stop({_Port, Owner}) ->
    Ref = make_ref(),
    Owner ! {stop, self(), Ref},
    weida_testing:await("nats-server to stop", Ref).

connected({Port, _}) ->
    {ok, C} = weida_nats:connect(<<"127.0.0.1">>, Port, #{}, infinity),
    C.

subscribe(C, Subject) ->
    {ok, Sub} = weida_nats:connection_subscribe(C, Subject, infinity),
    Sub.

publish(C, Subject, Payload) -> ok = weida_nats:connection_publish(C, Subject, Payload, infinity).

payload(Sub) ->
    {ok, #{payload := Payload}} = weida_nats:subscription_next(Sub, infinity),
    Payload.

close(C) -> ok = weida_nats:connection_close(C, infinity).

%% Answers the first request on Responder with Answer, from a process of its
%% own.
answering(C, Responder, Answer) ->
    weida_testing:async(fun() ->
        {ok, #{reply_to := ReplyTo}} = weida_nats:subscription_next(Responder, infinity),
        publish(C, ReplyTo, Answer)
    end).

%% ---- the tests ----

round_trip() ->
    Server = start(),
    C = connected(Server),
    ?assert(weida_nats:connection_headers_supported(C)),
    {ok, #{server_id := Id, proto := 1, max_payload := Max}} = weida_nats:connection_info(C),
    ?assert(is_binary(Id)),
    ?assertEqual(Max, weida_nats:connection_max_payload(C)),
    Orders = subscribe(C, <<"orders.>">>),
    publish(C, <<"orders.created">>, <<"one">>),
    ?assertEqual(<<"one">>, payload(Orders)),
    Echo = subscribe(C, <<"service.echo">>),
    ok = weida_nats:connection_flush(C, infinity),
    Answered = answering(C, Echo, <<"pong">>),
    ?assertMatch(
        {ok, #{payload := <<"pong">>}},
        weida_nats:connection_request(C, <<"service.echo">>, <<"ping">>, ?PATIENT, infinity)
    ),
    ok = weida_testing:await("the answer", Answered),
    ?assertMatch(
        {error, #{kind := 'NoResponders'}},
        weida_nats:connection_request(C, <<"nobody.listening">>, <<"?">>, ?PATIENT, infinity)
    ),
    close(C),
    ?assertMatch({ok, #{name := closed}}, weida_nats:connection_state(C)),
    stop(Server).

two_connections() ->
    Server = start(),
    Responder = connected(Server),
    Echo = subscribe(Responder, <<"service.echo">>),
    ok = weida_nats:connection_flush(Responder, infinity),
    Answered = answering(Responder, Echo, <<"pong">>),
    {Port, _} = Server,
    {ok, Client} = weida_nats:connect_sharing(Responder, <<"127.0.0.1">>, Port, #{}, infinity),
    ?assertMatch(
        {ok, #{payload := <<"pong">>}},
        weida_nats:connection_request(Client, <<"service.echo">>, <<"ping">>, ?PATIENT, infinity)
    ),
    ok = weida_testing:await("the answer", Answered),
    ?assertMatch(
        {error, #{kind := 'NoResponders'}},
        weida_nats:connection_request(Client, <<"nobody.listening">>, <<"?">>, ?PATIENT, infinity)
    ),
    close(Client),
    close(Responder),
    stop(Server).

headers_and_reply() ->
    Server = start(),
    C = connected(Server),
    Traced = subscribe(C, <<"orders.>">>),
    Headers = [{<<"Trace-Id">>, <<"abc">>}, {<<"Link">>, <<"a">>}, {<<"Link">>, <<"b">>}],
    ok = weida_nats:connection_publish_with(
        C, <<"orders.created">>, #{reply_to => <<"replies.here">>, headers => Headers, payload => <<"body">>}, infinity
    ),
    ?assertMatch(
        {ok, #{headers := Headers, reply_to := <<"replies.here">>, payload := <<"body">>}},
        weida_nats:subscription_next(Traced, infinity)
    ),
    close(C),
    stop(Server).

queue_group() ->
    Server = start(),
    C = connected(Server),
    {ok, First} = weida_nats:connection_subscribe_with_queue_group(C, <<"work.>">>, <<"builders">>, infinity),
    {ok, Second} = weida_nats:connection_subscribe_with_queue_group(C, <<"work.>">>, <<"builders">>, infinity),
    Loner = subscribe(C, <<"work.>">>),
    [publish(C, <<"work.", (integer_to_binary(N))/binary>>, integer_to_binary(N)) || N <- [0, 1, 2, 3]],
    ok = weida_nats:connection_flush(C, infinity),
    ?assertEqual([<<"0">>, <<"1">>, <<"2">>, <<"3">>], [payload(Loner) || _ <- [0, 1, 2, 3]]),
    Grouped = drained(First) + drained(Second),
    ?assertEqual(4, Grouped),
    close(C),
    stop(Server).

drained(Sub) ->
    case weida_nats:subscription_next(Sub, 0) of
        {ok, _} -> 1 + drained(Sub);
        {error, #{code := again}} -> 0
    end.

unsubscribe_after() ->
    Server = start(),
    C = connected(Server),
    Orders = subscribe(C, <<"orders.>">>),
    ok = weida_nats:subscription_unsubscribe_after(Orders, 2, infinity),
    ok = weida_nats:connection_flush(C, infinity),
    [publish(C, <<"orders.", (integer_to_binary(N))/binary>>, integer_to_binary(N)) || N <- [0, 1, 2]],
    ?assertEqual(<<"0">>, payload(Orders)),
    ?assertEqual(<<"1">>, payload(Orders)),
    ?assertEqual(eof, weida_nats:subscription_next(Orders, infinity)),
    close(C),
    stop(Server).

request_many() ->
    Server = start(),
    C = connected(Server),
    Answers = [answering(C, subscribe(C, <<"service.fan">>), Name) || Name <- [<<"a">>, <<"b">>]],
    ok = weida_nats:connection_flush(C, infinity),
    {ok, Replies} = weida_nats:connection_request_many(C, <<"service.fan">>, <<"ping">>, ?PATIENT, 2, infinity),
    [ok = weida_testing:await("an answer", Ref) || Ref <- Answers],
    ?assertEqual([<<"a">>, <<"b">>], lists:sort([P || #{payload := P} <- Replies])),
    close(C),
    stop(Server).

payload_too_large() ->
    Server = start(),
    C = connected(Server),
    Max = weida_nats:connection_max_payload(C),
    {error, Failure} = weida_nats:connection_publish(C, <<"orders.big">>, binary:copy(<<0>>, Max + 1), infinity),
    ?assertMatch(#{kind := 'PayloadTooLarge', max := Max}, Failure),
    ok = weida_nats:connection_flush(C, infinity),
    ?assertMatch({ok, #{is_usable := true}}, weida_nats:connection_state(C)),
    close(C),
    stop(Server).

delivered() ->
    Server = start(),
    C = connected(Server),
    Orders = subscribe(C, <<"orders.>">>),
    {ok, Pump} = weida_nats:subscription_deliver(Orders, self()),
    publish(C, <<"orders.a">>, <<"1">>),
    receive
        {weida_nats_message, Orders, Delivered} -> ?assertMatch({ok, #{payload := <<"1">>}}, Delivered)
    end,
    ok = weida_nats:subscription_stop(Pump),
    close(C),
    stop(Server).

server_goes_away() ->
    Server = start(),
    C = connected(Server),
    {Waiting, Ref} = weida_testing:spawn_async(fun() -> weida_nats:connection_closed(C, infinity) end),
    weida_testing:until_waiting(Waiting),
    ok = weida_nats:connection_flush(C, infinity),
    stop(Server),
    {ok, #{name := Name, is_usable := false}} = weida_testing:await("the end of the connection", Ref),
    ?assert(lists:member(Name, [closed, failed]), Name),
    ?assertMatch({error, _}, weida_nats:connection_publish(C, <<"orders.late">>, <<"late">>, infinity)).
