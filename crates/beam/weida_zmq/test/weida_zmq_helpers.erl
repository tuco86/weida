%% What the tests of weida_zmq share: a connected pair of sockets, the
%% zguide's slow joiner as a loop, and a call parked in its wait. Waits go
%% through weida_testing (crates/beam/shared/testing): no test has a time
%% limit of its own, and none asserts a wall-clock bound.
%%
%% A socket is a resource the garbage collector drops once no live term
%% refers to it, a message it has not sent yet with it; Erlang's liveness
%% is exact, so a variable not used again is no reference. A socket made
%% with socket/2,3, connected/4 or split/1 is kept until done/1 drops it at
%% the test's end, as a Python local lives to the end of its `with` block.
-module(weida_zmq_helpers).

-export([
    context/0,
    socket/2,
    socket/3,
    split/1,
    done/1,
    connected/4,
    published_once/2,
    parked/1,
    until_parked/1,
    not_done/1,
    tmp_dir/0
]).

%% A context of two worker threads, for a test of its own.
-spec context() -> reference().
context() ->
    {ok, Context} = weida_zmq:context_owned(#{worker_threads => 2}),
    Context.

%% A socket of Type, kept until done/1.
socket(Context, Type) ->
    socket(Context, Type, #{}).

socket(Context, Type, Options) ->
    {ok, Socket} = weida_zmq:socket_new(Context, Type, Options),
    keep([Socket]),
    Socket.

%% The halves of Socket, kept until done/1: {Send, Recv}.
split(Socket) ->
    {ok, {Send, Recv}} = weida_zmq:split(Socket, infinity),
    keep([Send, Recv]),
    {Send, Recv}.

keep(Sockets) ->
    put(weida_zmq_kept, Sockets ++ kept()).

kept() ->
    case get(weida_zmq_kept) of
        undefined -> [];
        Kept -> Kept
    end.

%% Drops every socket kept, then Context.
done(Context) ->
    [weida_zmq:drop(Socket) || Socket <- kept()],
    erase(weida_zmq_kept),
    weida_zmq:drop(Context).

%% A socket of ServerType bound to Endpoint and one of ClientType connected
%% to the endpoint bound: {Server, Client}.
connected(Context, ServerType, ClientType, Endpoint) ->
    Server = socket(Context, ServerType),
    Client = socket(Context, ClientType),
    {ok, Bound} = weida_zmq:bind(Server, Endpoint, infinity),
    ok = weida_zmq:connect(Client, Bound, infinity),
    {Server, Client}.

%% The zguide's slow joiner: publishes Message until a subscriber's queue
%% took a copy, which the publish's counters are the only way to know.
published_once(Publisher, Message) ->
    weida_testing:until("a subscriber to take a copy of a publish", fun() ->
        {ok, #{delivered := Delivered}} = weida_zmq:send(Publisher, Message, infinity),
        Delivered =:= 1
    end).

%% Fun run in a linked process, returned once that process waits: in
%% weida_core for a descriptor, or in weida_zmq for a socket an op holds.
%% {Pid, Ref}, the value arriving as {Ref, Value} (weida_testing:await/2).
parked(Fun) ->
    {Pid, Ref} = weida_testing:spawn_async(Fun),
    until_parked(Pid),
    {Pid, Ref}.

until_parked(Pid) ->
    weida_testing:until(io_lib:format("~p to wait", [Pid]), fun() ->
        case erlang:process_info(Pid, [current_function, status]) of
            [{current_function, {weida_core, F, _}}, {status, waiting}] when
                F =:= wait_ready; F =:= pump_watch
            ->
                true;
            [{current_function, {weida_zmq, F, _}}, {status, waiting}] when
                F =:= held; F =:= idle_until
            ->
                true;
            undefined ->
                erlang:error({exited_before_waiting, Pid});
            _ ->
                false
        end
    end).

%% True when the value of a parked call has not arrived.
not_done(Ref) ->
    receive
        {Ref, Value} -> erlang:error({done, Value})
    after 0 -> true
    end.

%% A fresh directory for ipc:// endpoints.
tmp_dir() ->
    Dir = filename:join(
        os:getenv("TMPDIR", "/tmp"),
        "weida-zmq-" ++ integer_to_list(erlang:unique_integer([positive])) ++ "-" ++ os:getpid()
    ),
    ok = file:make_dir(Dir),
    Dir.
