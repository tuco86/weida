%% What the tests of weida_nng share: a context, sockets that live until the
%% test ends, a listener and a dialler with their pipes up, and the waits
%% for a state nothing signals (through weida_testing, which reports instead
%% of failing a slow run).
%%
%% A handle no later code uses may be collected, and a collected socket is
%% closed (docs/libraries/nng-beam.md section 5): a socket a test made but
%% names no more, a dialler whose message is still on its way, would close
%% under the test. So the sockets of socket/2,3 and held/1 are held in the
%% test process until shutdown/1 or done/1 drops them, as a Python test's
%% locals live to its end.
-module(weida_nng_io).

-export([
    context/0,
    context/1,
    socket/2,
    socket/3,
    held/1,
    shutdown/1,
    done/1,
    connected/3,
    pipes/2,
    received/2,
    ipc_url/1
]).

context() ->
    context(#{}).

context(Config) ->
    {ok, Context} = weida_nng:context_new(Config),
    Context.

%% A socket of Protocol (req, rep, ...) on Context, held.
socket(Protocol, Context) ->
    socket(Protocol, Context, #{}).

socket(Protocol, Context, Options) ->
    New = list_to_atom(atom_to_list(Protocol) ++ "_socket_new"),
    {ok, Socket} = weida_nng:New(Context, Options),
    held(Socket).

%% Socket, held until shutdown/1 or done/1.
held(Socket) ->
    put({?MODULE, held}, [Socket | get_held()]),
    Socket.

get_held() ->
    case get({?MODULE, held}) of
        undefined -> [];
        Held -> Held
    end.

drop_held() ->
    [weida_nng:drop(Socket) || Socket <- get_held()],
    erase({?MODULE, held}),
    ok.

%% Drops the held sockets and shuts Context down: {ok, Open}.
shutdown(Context) ->
    drop_held(),
    weida_nng:context_shutdown(Context, infinity).

%% Drops the held sockets and Context, waiting for nothing (the unit tier).
done(Context) ->
    drop_held(),
    weida_nng:drop(Context).

%% Listener listening on Url and Dialer dialled to it, a pipe on each: the
%% URL bound.
connected(Listener, Dialer, Url) ->
    {ok, Bound} = weida_nng:socket_listen(Listener, Url, infinity),
    {ok, _} = weida_nng:socket_dial(Dialer, Bound, infinity),
    pipes(Listener, 1),
    pipes(Dialer, 1),
    Bound.

%% Until Socket has at least N pipes.
pipes(Socket, N) ->
    weida_testing:until(
        io_lib:format("~b pipes", [N]),
        fun() -> weida_nng:socket_pipe_count(Socket) >= N end
    ).

%% The body of the next message, which must come.
received(Socket, What) ->
    {ok, Body} = weida_testing:within(What, fun() -> weida_nng:socket_recv(Socket, infinity) end),
    Body.

%% An ipc:// URL of a fresh path in /tmp (short: a Unix socket's path is
%% bounded, and macOS's TMPDIR is long).
ipc_url(Name) ->
    Path = io_lib:format("/tmp/weida-nng-~s-~b-~s.sock", [Name, erlang:unique_integer([positive]), os:getpid()]),
    iolist_to_binary(["ipc://", Path]).
