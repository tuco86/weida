%% The eleven protocols over real connections, between two sockets of this
%% package. The first test is a REQ/REP round trip over each transport the
%% package exposes; the rest assert the sentence each protocol's manual page
%% claims (PUSH never discards, PUB is best effort and says how many copies
%% it lost, SUB filters at the receiver, a surveyor's deadline starts at the
%% send, BUS travels one hop) and how a receive and a send wait. The Python
%% package's tests/integration/test_sockets.py and the blocking cases of
%% test_sync.py, as the JVM package's SocketsTest.
-module(weida_nng_sockets_io_tests).

-include_lib("eunit/include/eunit.hrl").

sockets_test_() ->
    weida_testing:tests([
        {"a request reaches a replier and the reply comes back over tcp", fun() -> round_trip(tcp) end},
        {"a request reaches a replier and the reply comes back over ipc", fun() -> round_trip(ipc) end},
        {"a request reaches a replier and the reply comes back over inproc", fun() -> round_trip(inproc) end},
        {"a reply nobody asked for is refused by name", fun out_of_turn/0},
        {"work reaches a puller and a push without one times out", fun pipeline/0},
        {"a subscriber is sent only what it asked for", fun prefix_match/0},
        {"a publication with no subscriber reaches nobody and succeeds", fun into_the_void/0},
        {"a pair v1 talks both ways", fun pairing/0},
        {"a survey reaches every respondent and the deadline ends it", fun survey/0},
        {"a bus message reaches every directly connected peer", fun mesh/0},
        {"a closed socket says so rather than hanging", fun closed/0},
        {"a receive whose process was killed leaves the socket usable", fun killed_receive/0},
        {"two processes may use one socket at once", fun both_at_once/0},
        {"a wildcard listen reports the port it got", fun wildcard/0},
        {"a message taken by a killed receive is read by the next one", fun taken_by_killed/0},
        {"a receive whose caller's own deadline passed loses nothing", fun own_deadline/0},
        {"a stalled receive becomes an error rather than a hang", fun stalled_receive/0},
        {"a stalled send becomes an error rather than a hang", fun stalled_send/0},
        {"a send whose caller gave up leaves the socket usable", fun gave_up_send/0},
        {"a process blocked in a receive does not stop another", fun blocked/0},
        {"a timeout of zero tries once and does not wait", fun zero/0}
    ]).

url(tcp) -> <<"tcp://127.0.0.1:0">>;
url(ipc) -> weida_nng_io:ipc_url("round-trip");
url(inproc) -> <<"inproc://round-trip">>.

round_trip(Transport) ->
    Context = weida_nng_io:context(),
    Server = weida_nng_io:socket(rep, Context),
    Client = weida_nng_io:socket(req, Context),
    {ok, Url} = weida_nng:socket_listen(Server, url(Transport), infinity),
    {ok, Url} = weida_nng:socket_dial(Client, Url, infinity),
    ok = weida_nng:socket_send(Client, <<"ping">>, infinity),
    ?assertEqual(<<"ping">>, weida_nng_io:received(Server, "the request")),
    ok = weida_nng:socket_send(Server, <<"pong">>, infinity),
    ?assertEqual(<<"pong">>, weida_nng_io:received(Client, "the reply")),
    {ok, _} = weida_nng_io:shutdown(Context).

out_of_turn() ->
    Context = weida_nng_io:context(),
    Server = weida_nng_io:socket(rep, Context),
    {ok, _} = weida_nng:socket_listen(Server, <<"tcp://127.0.0.1:0">>, infinity),
    {error, Refused} = weida_nng:socket_send(Server, <<"unasked">>, infinity),
    ?assertMatch(#{kind := 'ESTATE', code := state, condition := <<"NNG_ESTATE">>}, Refused),
    {ok, _} = weida_nng_io:shutdown(Context).

pipeline() ->
    Context = weida_nng_io:context(),
    Puller = weida_nng_io:socket(pull, Context),
    Pusher = weida_nng_io:socket(push, Context),
    weida_nng_io:connected(Puller, Pusher, <<"tcp://127.0.0.1:0">>),
    ok = weida_nng:socket_send(Pusher, <<"task">>, infinity),
    ?assertEqual(<<"task">>, weida_nng_io:received(Puller, "the task")),
    % A PUSH never discards: with no eligible peer it waits, then says so.
    Alone = weida_nng_io:socket(push, Context, #{send_timeout_ms => 200}),
    ?assertMatch(
        {error, #{kind := 'ETIMEDOUT', code := timedout}}, weida_nng:socket_send(Alone, <<"nowhere">>, infinity)
    ),
    {ok, _} = weida_nng_io:shutdown(Context).

prefix_match() ->
    Context = weida_nng_io:context(),
    Publisher = weida_nng_io:socket(pub, Context),
    Subscriber = weida_nng_io:socket(sub, Context, #{subscribe => <<"weather.">>}),
    weida_nng_io:connected(Publisher, Subscriber, <<"tcp://127.0.0.1:0">>),
    ?assertEqual({ok, [<<"weather.">>]}, weida_nng:sub_socket_subscriptions(Subscriber)),
    {ok, Published} = weida_nng:socket_send(Publisher, <<"sports.result">>, infinity),
    ?assertMatch(#{queued := 1}, Published, "the filter is the subscriber's, not the publisher's"),
    {ok, _} = weida_nng:socket_send(Publisher, <<"weather.rain">>, infinity),
    ?assertEqual(<<"weather.rain">>, weida_nng_io:received(Subscriber, "the publication")),
    ?assertEqual(1, weida_nng:sub_socket_discarded(Subscriber), "the unsubscribed publication was dropped here"),
    {ok, _} = weida_nng_io:shutdown(Context).

into_the_void() ->
    Context = weida_nng_io:context(),
    Publisher = weida_nng_io:socket(pub, Context),
    {ok, _} = weida_nng:socket_listen(Publisher, <<"tcp://127.0.0.1:0">>, infinity),
    ?assertEqual({ok, #{queued => 0, dropped => 0}}, weida_nng:socket_send(Publisher, <<"nobody">>, infinity)),
    {ok, _} = weida_nng_io:shutdown(Context).

pairing() ->
    Context = weida_nng_io:context(),
    First = weida_nng_io:socket(pair1, Context),
    Second = weida_nng_io:socket(pair1, Context),
    weida_nng_io:connected(First, Second, <<"tcp://127.0.0.1:0">>),
    ok = weida_nng:socket_send(Second, <<"hello">>, infinity),
    ?assertEqual(<<"hello">>, weida_nng_io:received(First, "the first message")),
    ok = weida_nng:socket_send(First, <<"hello back">>, infinity),
    ?assertEqual(<<"hello back">>, weida_nng_io:received(Second, "the answer")),
    {ok, _} = weida_nng_io:shutdown(Context).

survey() ->
    Context = weida_nng_io:context(),
    % The answers must come inside the survey; the window is generous so a
    % slow machine still makes it, and the last collect waits it out.
    Surveyor = weida_nng_io:socket(surveyor, Context, #{survey_time_ms => 2000}),
    {ok, Url} = weida_nng:socket_listen(Surveyor, <<"tcp://127.0.0.1:0">>, infinity),
    Respondents = [weida_nng_io:socket(respondent, Context) || _ <- [1, 2]],
    [{ok, _} = weida_nng:socket_dial(R, Url, infinity) || R <- Respondents],
    weida_nng_io:pipes(Surveyor, 2),
    ok = weida_nng:socket_send(Surveyor, <<"who is there">>, infinity),
    [
        begin
            ?assertEqual(<<"who is there">>, weida_nng_io:received(R, "the survey")),
            ok = weida_nng:socket_send(R, <<"here">>, infinity)
        end
     || R <- Respondents
    ],
    ?assertEqual(<<"here">>, weida_nng_io:received(Surveyor, "the first answer")),
    ?assertEqual(<<"here">>, weida_nng_io:received(Surveyor, "the second answer")),
    % The deadline started at the send, so the third collect ends it.
    ?assertMatch({error, #{kind := 'ETIMEDOUT', code := timedout}}, weida_nng:socket_recv(Surveyor, infinity)),
    {ok, _} = weida_nng_io:shutdown(Context).

mesh() ->
    Context = weida_nng_io:context(),
    Hub = weida_nng_io:socket(bus, Context),
    {ok, Url} = weida_nng:socket_listen(Hub, <<"tcp://127.0.0.1:0">>, infinity),
    Spokes = [weida_nng_io:socket(bus, Context) || _ <- [1, 2]],
    [{ok, _} = weida_nng:socket_dial(S, Url, infinity) || S <- Spokes],
    weida_nng_io:pipes(Hub, 2),
    ?assertEqual({ok, #{queued => 2, dropped => 0}}, weida_nng:socket_send(Hub, <<"to everyone">>, infinity)),
    [?assertEqual(<<"to everyone">>, weida_nng_io:received(S, "the bus message")) || S <- Spokes],
    {ok, _} = weida_nng_io:shutdown(Context).

closed() ->
    Context = weida_nng_io:context(),
    Puller = weida_nng_io:socket(pull, Context),
    {ok, _} = weida_nng:socket_listen(Puller, <<"tcp://127.0.0.1:0">>, infinity),
    ok = weida_nng:socket_close(Puller),
    ?assertMatch({error, #{kind := 'ECLOSED', code := object_closed}}, weida_nng:socket_recv(Puller, infinity)),
    {ok, _} = weida_nng_io:shutdown(Context).

killed_receive() ->
    Context = weida_nng_io:context(),
    Puller = weida_nng_io:socket(pull, Context),
    Pusher = weida_nng_io:socket(push, Context),
    weida_nng_io:connected(Puller, Pusher, <<"tcp://127.0.0.1:0">>),
    Waiting = spawn(fun() -> weida_nng:socket_recv(Puller, infinity) end),
    weida_testing:until_waiting(Waiting),
    exit(Waiting, kill),
    weida_testing:until_dead(Waiting),
    ok = weida_nng:socket_send(Pusher, <<"after the kill">>, infinity),
    ?assertEqual(<<"after the kill">>, weida_nng_io:received(Puller, "the message after the kill")),
    {ok, _} = weida_nng_io:shutdown(Context).

both_at_once() ->
    % SP has no thread rule, so a parked receive does not hold the socket.
    Context = weida_nng_io:context(),
    Left = weida_nng_io:socket(pair0, Context),
    Right = weida_nng_io:socket(pair0, Context),
    weida_nng_io:connected(Left, Right, <<"tcp://127.0.0.1:0">>),
    {Receiving, Ref} = weida_testing:spawn_async(fun() -> weida_nng:socket_recv(Left, infinity) end),
    weida_testing:until_waiting(Receiving),
    % The receive above is parked on Left; this send uses that socket.
    ok = weida_nng:socket_send(Left, <<"outbound">>, infinity),
    ?assertEqual(<<"outbound">>, weida_nng_io:received(Right, "the outbound message")),
    ok = weida_nng:socket_send(Right, <<"inbound">>, infinity),
    ?assertEqual({ok, <<"inbound">>}, weida_testing:await("the parked receive", Ref)),
    {ok, _} = weida_nng_io:shutdown(Context).

wildcard() ->
    Context = weida_nng_io:context(),
    Socket = weida_nng_io:socket(pull, Context),
    {ok, Url} = weida_nng:socket_listen(Socket, <<"tcp://127.0.0.1:0">>, infinity),
    ?assertMatch(<<"tcp://127.0.0.1:", _/binary>>, Url),
    ?assertNotEqual(<<"tcp://127.0.0.1:0">>, Url),
    {ok, _} = weida_nng_io:shutdown(Context).

taken_by_killed() ->
    % The killed process's try started a take, which stays in flight in the
    % library's handle: the next receive continues it and gets the message.
    Context = weida_nng_io:context(),
    Pull = weida_nng_io:socket(pull, Context),
    Push = weida_nng_io:socket(push, Context),
    weida_nng_io:connected(Pull, Push, <<"tcp://127.0.0.1:0">>),
    Waiting = spawn(fun() -> weida_nng:socket_recv(Pull, infinity) end),
    weida_testing:until_waiting(Waiting),
    exit(Waiting, kill),
    weida_testing:until_dead(Waiting),
    ok = weida_nng:socket_try_send(Push, <<"m1">>),
    ?assertEqual(<<"m1">>, weida_nng_io:received(Pull, "the message the killed receive started to take")),
    {ok, _} = weida_nng_io:shutdown(Context).

own_deadline() ->
    Context = weida_nng_io:context(),
    Pull = weida_nng_io:socket(pull, Context),
    Push = weida_nng_io:socket(push, Context),
    weida_nng_io:connected(Pull, Push, <<"tcp://127.0.0.1:0">>),
    {error, GaveUp} = weida_nng:socket_recv(Pull, 50),
    ?assertMatch(#{kind := 'ETIMEDOUT', code := again}, GaveUp),
    ok = weida_nng:socket_send(Push, <<"after the deadline">>, infinity),
    ?assertEqual(<<"after the deadline">>, weida_nng_io:received(Pull, "the message after the deadline")),
    {ok, _} = weida_nng_io:shutdown(Context).

stalled_receive() ->
    Context = weida_nng_io:context(),
    Puller = weida_nng_io:socket(pull, Context, #{recv_timeout_ms => 200}),
    {ok, _} = weida_nng:socket_listen(Puller, <<"tcp://127.0.0.1:0">>, infinity),
    % The library's own bound, not the caller's: code `timedout`.
    ?assertMatch({error, #{kind := 'ETIMEDOUT', code := timedout}}, weida_nng:socket_recv(Puller, infinity)),
    {ok, _} = weida_nng_io:shutdown(Context).

stalled_send() ->
    Context = weida_nng_io:context(),
    Pusher = weida_nng_io:socket(push, Context, #{send_timeout_ms => 200}),
    ?assertMatch({error, #{kind := 'ETIMEDOUT', code := timedout}}, weida_nng:socket_send(Pusher, <<"nowhere">>, infinity)),
    {ok, _} = weida_nng_io:shutdown(Context).

gave_up_send() ->
    % Python's cancelled send: the caller's own deadline cancels it, and so
    % does the sending process's exit; the message is not sent later.
    Context = weida_nng_io:context(),
    Alone = weida_nng_io:socket(push, Context),
    ?assertMatch({error, #{kind := 'ETIMEDOUT', code := again}}, weida_nng:socket_send(Alone, <<"given up">>, 50)),
    Sending = spawn(fun() -> weida_nng:socket_send(Alone, <<"killed">>, infinity) end),
    weida_testing:until_waiting(Sending),
    exit(Sending, kill),
    weida_testing:until_dead(Sending),
    Puller = weida_nng_io:socket(pull, Context),
    {ok, Url} = weida_nng:socket_listen(Puller, <<"tcp://127.0.0.1:0">>, infinity),
    {ok, _} = weida_nng:socket_dial(Alone, Url, infinity),
    ok = weida_nng:socket_send(Alone, <<"now there is a peer">>, infinity),
    ?assertEqual(<<"now there is a peer">>, weida_nng_io:received(Puller, "the message sent with a peer")),
    {ok, _} = weida_nng_io:shutdown(Context).

blocked() ->
    % One process parked in a receive while another works (Python's GIL
    % case): no NIF call blocks a scheduler.
    Context = weida_nng_io:context(),
    Puller = weida_nng_io:socket(pull, Context),
    {ok, Url} = weida_nng:socket_listen(Puller, <<"tcp://127.0.0.1:0">>, infinity),
    {Waiting, Ref} = weida_testing:spawn_async(fun() -> weida_nng:socket_recv(Puller, infinity) end),
    weida_testing:until_waiting(Waiting),
    Counted = lists:foldl(fun(_, N) -> N + 1 end, 0, lists:seq(1, 1000)),
    Pusher = weida_nng_io:socket(push, Context),
    {ok, _} = weida_nng:socket_dial(Pusher, Url, infinity),
    ok = weida_nng:socket_send(Pusher, <<"from the other process">>, infinity),
    ?assertEqual({ok, <<"from the other process">>}, weida_testing:await("the parked receive", Ref)),
    ?assertEqual(1000, Counted),
    {ok, _} = weida_nng_io:shutdown(Context).

zero() ->
    Context = weida_nng_io:context(),
    Pull = weida_nng_io:socket(pull, Context),
    Push = weida_nng_io:socket(push, Context),
    weida_nng_io:connected(Pull, Push, <<"tcp://127.0.0.1:0">>),
    ?assertMatch({error, #{kind := 'ETIMEDOUT', code := again}}, weida_nng:socket_recv(Pull, 0)),
    ok = weida_nng:socket_send(Push, <<"queued">>, infinity),
    weida_testing:until("the message to be ready", fun() ->
        case weida_nng:socket_recv(Pull, 0) of
            {ok, <<"queued">>} -> true;
            {error, #{code := again}} -> false
        end
    end),
    {ok, _} = weida_nng_io:shutdown(Context).
