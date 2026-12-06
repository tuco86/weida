%% Pipes: what a socket knows of its connections, and the pipe events that
%% let a process accept or reject one before it becomes a pipe. The events
%% are the library's PipeCallback with its answer given by a process
%% (docs/c/nng.md, "The pipe-event queue"): an add_pre event is a question,
%% and the process the events are sent to answers it, while a dial or a
%% listen of the socket waits. The Python package's
%% tests/integration/test_pipes.py, as the JVM package's PipesTest, where
%% the stream it iterates is a process's mailbox here.
-module(weida_nng_pipes_io_tests).

-include_lib("eunit/include/eunit.hrl").

-define(TAG, weida_nng_pipe_event).

pipes_test_() ->
    weida_testing:tests([
        {"a pipe says who it is and where it goes", fun who/0},
        {"an ipc pipe carries the peer credentials the kernel reported", fun credentials/0},
        {"the pipes of a socket are a snapshot in id order", fun snapshot/0},
        {"an add_pre question is answered and the pipe is told of afterwards", fun answered/0},
        {"a rejected pipe never becomes one and the dial says why", fun rejected/0},
        {"a question nobody answers rejects the pipe when its bound runs out", fun unanswered/0},
        {"an event answers once", fun answers_once/0},
        {"a socket has one gate until it is closed", fun one_gate/0},
        {"closing the events ends them for the process they are sent to", fun closing/0},
        {"a dropped socket ends its events", fun dropped_socket/0},
        {"a gate process that exits rejects the pipe, naming its exit reason", fun gate_exits/0},
        {"a gate given by its registered name receives the events", fun registered_gate/0},
        {"an event waits for a gate that was busy and loses nothing", fun busy_gate/0}
    ]).

context() -> weida_nng_io:context().

%% The next event of Queue in this process's mailbox (a slow one is the
%% test's reporter's to name).
event(Queue) ->
    receive
        {?TAG, Queue, {ok, Event}} -> Event
    end.

%% A gate process that sends each event to Owner as {gate, Event} after
%% answering add_pre with Decide(Event), until the events end ({gate, End}).
gate(Owner, Decide) ->
    spawn_link(fun() -> gate_loop(Owner, Decide) end).

gate_loop(Owner, Decide) ->
    receive
        {?TAG, _Queue, {ok, #{kind := add_pre} = Event}} ->
            Owner ! {gate, Event, Decide(Event)},
            gate_loop(Owner, Decide);
        {?TAG, _Queue, {ok, Event}} ->
            Owner ! {gate, Event, told},
            gate_loop(Owner, Decide);
        {?TAG, _Queue, End} ->
            Owner ! {gate, End}
    end.

%% What the gate did with the next event: {Event, Answer}.
told() ->
    receive
        {gate, Event, Answer} -> {Event, Answer}
    end.

who() ->
    Context = context(),
    Server = weida_nng_io:socket(rep, Context),
    Client = weida_nng_io:socket(req, Context),
    Url = weida_nng_io:connected(Server, Client, <<"tcp://127.0.0.1:0">>),
    {ok, [Dialled]} = weida_nng:socket_pipe_infos(Client),
    {ok, [Accepted]} = weida_nng:socket_pipe_infos(Server),
    ?assertMatch(#{role := dial, peer := rep, url := Url}, Dialled),
    ?assertMatch(#{role := listen, peer := req}, Accepted),
    [
        begin
            ?assert(is_binary(maps:get(remote_addr, Pipe))),
            ?assert(maps:get(id, Pipe) > 0),
            % A TCP pipe has no kernel credentials and no TLS.
            ?assertMatch(#{uid := undefined, gid := undefined, pid := undefined}, Pipe),
            ?assertMatch(#{tls_verified := undefined, tls_alt_names := []}, Pipe)
        end
     || Pipe <- [Dialled, Accepted]
    ],
    {ok, _} = weida_nng_io:shutdown(Context).

credentials() ->
    Context = context(),
    Server = weida_nng_io:socket(pull, Context),
    Client = weida_nng_io:socket(push, Context),
    weida_nng_io:connected(Server, Client, weida_nng_io:ipc_url("credentials")),
    {ok, [Accepted]} = weida_nng:socket_pipe_infos(Server),
    Id = fun(Flag) -> list_to_integer(string:trim(os:cmd("id " ++ Flag))) end,
    ?assertEqual(Id("-u"), maps:get(uid, Accepted)),
    ?assertEqual(Id("-g"), maps:get(gid, Accepted)),
    % The process id is an observation, never what to authorize on; on
    % Linux it is this node's.
    case os:type() of
        {unix, linux} -> ?assertEqual(list_to_integer(os:getpid()), maps:get(pid, Accepted));
        _ -> ok
    end,
    {ok, _} = weida_nng_io:shutdown(Context).

snapshot() ->
    Context = context(),
    Hub = weida_nng_io:socket(bus, Context),
    {ok, Url} = weida_nng:socket_listen(Hub, <<"tcp://127.0.0.1:0">>, infinity),
    [{ok, _} = weida_nng:socket_dial(weida_nng_io:socket(bus, Context), Url, infinity) || _ <- [1, 2, 3]],
    weida_nng_io:pipes(Hub, 3),
    {ok, Pipes} = weida_nng:socket_pipe_infos(Hub),
    Ids = [Id || #{id := Id} <- Pipes],
    ?assertEqual(3, length(Ids)),
    ?assertEqual(lists:sort(Ids), Ids),
    ok = weida_nng:socket_close(Hub),
    ?assertEqual({ok, []}, weida_nng:socket_pipe_infos(Hub)),
    {ok, _} = weida_nng_io:shutdown(Context).

answered() ->
    Context = context(),
    Server = weida_nng_io:socket(pull, Context),
    Client = weida_nng_io:socket(push, Context),
    Gate = gate(self(), fun(#{pipe := #{peer := push}} = Event) -> weida_nng:pipe_event_accept(Event) end),
    {ok, Queue} = weida_nng:socket_pipe_events(Server, Gate),
    {ok, Url} = weida_nng:socket_listen(Server, <<"tcp://127.0.0.1:0">>, infinity),
    % The dial waits here while the gate answers its question.
    {ok, _} = weida_nng:socket_dial(Client, Url, infinity),
    ok = weida_nng:socket_send(Client, <<"admitted">>, infinity),
    ?assertEqual(<<"admitted">>, weida_nng_io:received(Server, "the admitted message")),
    ok = weida_nng:socket_close(Client),
    Seen = [
        begin
            {#{kind := Kind, pipe := #{role := Role, peer := Peer}}, Answer} = told(),
            {Kind, Role, Peer, Answer}
        end
     || _ <- [1, 2, 3]
    ],
    ?assertEqual(
        [{add_pre, listen, push, ok}, {add_post, listen, push, told}, {rem_post, listen, push, told}], Seen
    ),
    ?assertEqual(0, weida_nng:pipe_queue_dropped(Queue)),
    ok = weida_nng:socket_pipe_events_close(Server),
    {ok, _} = weida_nng_io:shutdown(Context).

rejected() ->
    Context = context(),
    Gated = weida_nng_io:socket(push, Context),
    Server = weida_nng_io:socket(pull, Context),
    {ok, Url} = weida_nng:socket_listen(Server, <<"tcp://127.0.0.1:0">>, infinity),
    Gate = gate(self(), fun(Event) -> weida_nng:pipe_event_reject(Event, <<"this peer is not on the list">>) end),
    {ok, _Queue} = weida_nng:socket_pipe_events(Gated, Gate),
    {error, Refused} = weida_nng:socket_dial(Gated, Url, infinity),
    ?assertMatch(#{kind := 'EPEERAUTH', code := peerauth}, Refused),
    ?assertNotEqual(nomatch, string:find(maps:get(message, Refused), "this peer is not on the list")),
    ?assertNot(maps:is_key(cause, Refused), "the gate lives: no exit reason"),
    ?assertEqual(0, weida_nng:socket_pipe_count(Gated)),
    ok = weida_nng:socket_pipe_events_close(Gated),
    {ok, _} = weida_nng_io:shutdown(Context).

unanswered() ->
    Context = context(),
    Gated = weida_nng_io:socket(push, Context),
    Server = weida_nng_io:socket(pull, Context),
    {ok, Url} = weida_nng:socket_listen(Server, <<"tcp://127.0.0.1:0">>, infinity),
    % This process is the gate and dials: nothing answers until the bound
    % rejects the pipe, which ends the dial rather than hanging it.
    {ok, Queue} = weida_nng:socket_pipe_events(Gated, self(), 100),
    ?assertMatch({error, #{kind := 'EPEERAUTH'}}, weida_nng:socket_dial(Gated, Url, infinity)),
    ?assertEqual(0, weida_nng:socket_pipe_count(Gated)),
    ?assertEqual(0, weida_nng:pipe_queue_dropped(Queue)),
    % The question arrived all the same, and answering it now is too late.
    #{kind := add_pre} = Late = event(Queue),
    ?assertMatch({error, #{kind := 'Closed'}}, weida_nng:pipe_event_accept(Late)),
    {ok, _} = weida_nng_io:shutdown(Context).

answers_once() ->
    Context = context(),
    Server = weida_nng_io:socket(pull, Context),
    Client = weida_nng_io:socket(push, Context),
    {ok, Queue} = weida_nng:socket_pipe_events(Server, self()),
    {ok, Url} = weida_nng:socket_listen(Server, <<"tcp://127.0.0.1:0">>, infinity),
    Dialling = weida_testing:async(fun() -> weida_nng:socket_dial(Client, Url, infinity) end),
    Event = event(Queue),
    ?assertMatch(#{kind := add_pre}, Event),
    ?assertNot(weida_nng:pipe_event_answered(Event)),
    ok = weida_nng:pipe_event_accept(Event),
    ?assert(weida_nng:pipe_event_answered(Event)),
    ?assertMatch({error, #{kind := 'Closed'}}, weida_nng:pipe_event_accept(Event)),
    ?assertMatch({error, #{kind := 'Closed'}}, weida_nng:pipe_event_reject(Event, <<"too late">>)),
    ?assertMatch({ok, _}, weida_testing:await("the dial", Dialling)),
    Told = event(Queue),
    ?assertMatch(#{kind := add_post}, Told),
    ?assert(weida_nng:pipe_event_answered(Told)),
    ?assertMatch({error, #{kind := 'Closed'}}, weida_nng:pipe_event_accept(Told)),
    ok = weida_nng:socket_pipe_events_close(Server),
    {ok, _} = weida_nng_io:shutdown(Context).

one_gate() ->
    Context = context(),
    Socket = weida_nng_io:socket(pull, Context),
    {ok, _} = weida_nng:socket_pipe_events(Socket, self()),
    ?assertMatch({error, #{kind := 'ESTATE'}}, weida_nng:socket_pipe_events(Socket, self())),
    ok = weida_nng:socket_pipe_events_close(Socket),
    {ok, _} = weida_nng:socket_pipe_events(Socket, self()),
    ok = weida_nng:socket_pipe_events_close(Socket),
    ok = weida_nng:socket_pipe_events_close(Socket),
    {ok, _} = weida_nng_io:shutdown(Context).

closing() ->
    Context = context(),
    Server = weida_nng_io:socket(pull, Context),
    Client = weida_nng_io:socket(push, Context),
    Gate = gate(self(), fun(Event) -> weida_nng:pipe_event_accept(Event) end),
    {ok, _} = weida_nng:socket_pipe_events(Server, Gate),
    Url = weida_nng_io:connected(Server, Client, <<"tcp://127.0.0.1:0">>),
    {#{kind := add_pre}, ok} = told(),
    ok = weida_nng:socket_pipe_events_close(Server),
    ?assertMatch({error, #{kind := 'Closed'}}, receive_end()),
    % The gate is gone and every pipe is admitted again.
    Another = weida_nng_io:socket(push, Context),
    {ok, _} = weida_nng:socket_dial(Another, Url, infinity),
    weida_nng_io:pipes(Server, 2),
    {ok, _} = weida_nng_io:shutdown(Context).

receive_end() ->
    receive
        {gate, End} -> End;
        {gate, _Event, _Answer} -> receive_end()
    end.

dropped_socket() ->
    Context = context(),
    Socket = weida_nng_io:socket(pull, Context),
    {ok, Queue} = weida_nng:socket_pipe_events(Socket, self()),
    ok = weida_nng:drop(Socket),
    receive
        {?TAG, Queue, End} -> ?assertMatch({error, #{kind := 'Closed'}}, End)
    end,
    {ok, _} = weida_nng_io:shutdown(Context).

gate_exits() ->
    Context = context(),
    Gated = weida_nng_io:socket(push, Context),
    Server = weida_nng_io:socket(pull, Context),
    {ok, Url} = weida_nng:socket_listen(Server, <<"tcp://127.0.0.1:0">>, infinity),
    % A gate that exits on its first question, holding it unanswered.
    Gate = spawn(fun() ->
        receive
            {?TAG, _, {ok, _Question}} -> exit(gate_gave_up)
        end
    end),
    {ok, _} = weida_nng:socket_pipe_events(Gated, Gate),
    {error, Refused} = weida_nng:socket_dial(Gated, Url, infinity),
    ?assertMatch(#{kind := 'EPEERAUTH', cause := gate_gave_up}, Refused),
    ?assertNotEqual(nomatch, string:find(maps:get(message, Refused), "gate_gave_up")),
    % Every later question is rejected at once, the same way.
    ?assertMatch({error, #{kind := 'EPEERAUTH', cause := gate_gave_up}}, weida_nng:socket_dial(Gated, Url, infinity)),
    ?assertEqual(0, weida_nng:socket_pipe_count(Gated)),
    {ok, _} = weida_nng_io:shutdown(Context).

registered_gate() ->
    Context = context(),
    Server = weida_nng_io:socket(pull, Context),
    Client = weida_nng_io:socket(push, Context),
    Gate = gate(self(), fun(Event) -> weida_nng:pipe_event_accept(Event) end),
    Name = list_to_atom("weida_nng_gate_" ++ integer_to_list(erlang:unique_integer([positive]))),
    true = register(Name, Gate),
    {ok, _} = weida_nng:socket_pipe_events(Server, Name),
    weida_nng_io:connected(Server, Client, <<"tcp://127.0.0.1:0">>),
    ?assertMatch({#{kind := add_pre}, ok}, told()),
    ?assertError(badarg, weida_nng:socket_pipe_events(Client, no_such_registered_name)),
    ok = weida_nng:socket_pipe_events_close(Server),
    {ok, _} = weida_nng_io:shutdown(Context).

busy_gate() ->
    % Python's cancelled wait for an event: here the gate is busy in a wait
    % of its own that gives up while the question sits in its mailbox, and
    % the question is still there for it afterwards.
    Context = context(),
    Server = weida_nng_io:socket(pull, Context),
    Client = weida_nng_io:socket(push, Context),
    {ok, Queue} = weida_nng:socket_pipe_events(Server, self()),
    {ok, Url} = weida_nng:socket_listen(Server, <<"tcp://127.0.0.1:0">>, infinity),
    Dialling = weida_testing:async(fun() -> weida_nng:socket_dial(Client, Url, infinity) end),
    weida_testing:until("the question to arrive", fun() ->
        {messages, Messages} = process_info(self(), messages),
        lists:any(fun(M) -> element(1, M) =:= weida_nng_pipe_event end, [M || M <- Messages, is_tuple(M)])
    end),
    ?assertMatch({error, #{kind := 'ETIMEDOUT', code := again}}, weida_nng:socket_recv(Server, 0)),
    Event = event(Queue),
    ?assertMatch(#{kind := add_pre}, Event),
    ok = weida_nng:pipe_event_accept(Event),
    ?assertMatch({ok, _}, weida_testing:await("the dial", Dialling)),
    ok = weida_nng:socket_pipe_events_close(Server),
    {ok, _} = weida_nng_io:shutdown(Context).
