%% ZeroMQ for Erlang and Elixir (docs/libraries/zmq-beam.md): the ZeroMQ
%% (ZMTP 3.1) library of weida over its C ABI libweida_zmq, with no libzmq in
%% it. From Elixir it is `:weida_zmq`.
%%
%% One function per function of the C ABI it maps (docs/c/zmq.md), named
%% like it without the `weida_zmq_` prefix; the eleven socket types and the
%% ten halves of a split share their shapes (an endpoint surface, a receive,
%% three kinds of send, subscriptions, a split, a device end), which the C
%% ABI writes once per type, so a function of a shape takes any socket or
%% half that has it (`bind/3` is `weida_zmq_<t>_socket_bind` of the socket's
%% type) and is badarg for one that has not: a PUB has no receive and a PULL
%% no send, zmq_socket(3)'s table, as the Python package's classes have it.
%%
%% Handles: a context and a monitor are opaque terms; a socket and a half
%% are an opaque term holding the socket's handle and the state this module
%% keeps beside it (below). drop/1 releases any of them at once; one that is
%% never dropped is released when the garbage collector frees its last term.
%% A dropped handle answers every call with the `'Closed'` error. close/1 is
%% libzmq's zmq_close and not a drop: what waits on the socket ends with
%% 'ENOTSOCK', as every later send and receive does, and the socket's slot
%% under ZMQ_MAX_SOCKETS comes back once the handle is dropped or collected.
%%
%% Values: a message is a list of frames, each a binary; one to send is a
%% binary (one frame) or a list of frames, each a binary or an iolist. The
%% options of a context and of a socket are maps by libzmq's option names
%% (`'ZMQ_SNDHWM'` or <<"ZMQ_SNDHWM">>) in libzmq's units (milliseconds,
%% whole seconds for ZMQ_TCP_KEEPALIVE_IDLE and _INTVL), `none` for libzmq's
%% sentinel; the values a call reads (a peer, an event, the counters of a
%% publish or a device) are maps copied out when they arrive.
%%
%% Waiting: every function that may wait takes a trailing Timeout
%% (milliseconds or `infinity`; 0 tries once and does not wait), the caller
%% giving up (R4): an EAGAIN with `expired => true`. ZMQ_SNDTIMEO and
%% ZMQ_RCVTIMEO stay socket options, enforced by the library: an EAGAIN with
%% `expired => false` and `zmq_errno => <<"EAGAIN">>`. No call blocks a
%% scheduler: the NIF only ever tries, and the calling process waits in a
%% `receive` for the handle's readiness descriptor (weida_core). A receive
%% is a try and a watch, never a held wait, so a send on the same socket from
%% any process is not held up by it (the library gives the socket to the
%% call that needs it first, docs/c/zmq.md "Sockets and threads"). An op (a
%% bind, a send that waits for room, a device, a monitor's PAIR form) is
%% started once and dropped on every return path, which cancels it when it
%% did not finish (R3b): a send not yet sent is withdrawn, a device ends and
%% gives its sockets back. A receive that times out loses nothing.
%%
%% Ops that hold a socket: while an op is in flight it holds its socket, and
%% a plain call on the socket (a connect, a subscribe, a peer list, a
%% publish, the start of another send or bind) answers "held", with nothing
%% to wait on (B-402). Only this module's ops hold a socket, so each counts
%% itself in the socket's state for its time, and a call that finds its
%% socket held waits until one of them ends (or its process dies), then
%% calls again; only where the library still answers "held" while no op of
%% the socket is in flight (the instant between an op's end and the library
%% letting go) does it call again after a pause of 1 to 10 ms. A split waits
%% for those ops too, and retires the socket in its state: every later call
%% on it is 'ENOTSOCK' naming the split.
%%
%% Errors: every failure is {error, Error}, a map with `kind`, the name of
%% the Python package's exception class for it as an atom ('EAGAIN', 'EFSM',
%% 'ETERM', 'EHOSTUNREACH', 'EMFILE', 'EINVAL', 'EPROTONOSUPPORT',
%% 'ENOCOMPATPROTO', 'EACCES', 'EADDRINUSE', 'EADDRNOTAVAIL', 'ENOTSOCK',
%% 'EINTR', 'EMTHREAD', 'EMSGSIZE', 'ENOTSUP', 'ETIMEDOUT', 'ENOENT', 'EIO';
%% 'InvalidArgument', 'Closed', 'Panic', 'Interrupted' for the C ABI's own;
%% 'ZmqError' for a code this package does not know), `code`, the R9 code as
%% a snake_case atom (`efsm`, `einvalid_value`, ..., `again`, `closed`; an
%% integer for a code it does not know), `message`, the library's words
%% without the leading errno name (Python's `cause`), `zmq_errno`, libzmq's
%% errno name where the library recorded one, and `expired` on an EAGAIN. A
%% caller's mistake (a term of the wrong shape, a socket without the
%% operation, a string with a NUL) is an error of class `error`: `badarg`.
-module(weida_zmq).

-compile({no_auto_import, [monitor/2, monitor/3]}).

-export([
    version/0,
    library_path/0,
    strerror/1,
    constants/0,
    constant/1,
    options/0,
    option/1,
    zap_endpoint/0,
    steer_command/1,
    drop/1,
    context_new/0,
    context_owned/1,
    context_current/0,
    context_sharing/1,
    context_sharing/2,
    context_max_sockets/1,
    context_worker_threads/1,
    context_close_budget_ms/1,
    context_socket_count/1,
    context_is_terminated/1,
    context_shutdown/2,
    socket_new/2,
    socket_new/3,
    socket_type/1,
    bind/3,
    connect/3,
    unbind/3,
    disconnect/3,
    last_endpoint/2,
    peer_count/2,
    peers/2,
    monitor/2,
    monitor/3,
    close/1,
    recv/2,
    recv_nowait/1,
    recv_forwarded/2,
    send/3,
    send_nowait/2,
    subscribe/3,
    unsubscribe/3,
    subscriptions/2,
    subscriber_count/2,
    anybody_wants/3,
    routing_keys/2,
    refuse/3,
    awaiting_reply/2,
    owes_reply/2,
    has_peer/2,
    split/2,
    monitor_recv/2,
    monitor_recv_nowait/1,
    monitor_resubscribe/1,
    monitor_deliver/2,
    monitor_stop/1,
    monitor_serve_pair/3,
    monitor_event_decode/1,
    proxy/3,
    proxy/4,
    proxy_steerable/4,
    proxy_steerable/5,
    proxy_statistics_decode/1,
    curve_keypair/0,
    curve_public_key_parse/1,
    curve_public_key_to_z85/1,
    curve_secret_key_parse/1,
    curve_secret_key_to_z85/1,
    curve_secret_key_public_key/1,
    zap_request_decode/1,
    zap_reply_allowed/2,
    zap_reply_allowed/3,
    zap_reply_refused/3,
    zap_reply_decode/1
]).

-ifdef(TEST).
%% The classification of a failure, for the unit tests of the kinds.
-export([failure/1]).
-endif.

-export_type([
    handle/0,
    socket/0,
    socket_type/0,
    error/0,
    failure/0,
    message/0,
    frames/0,
    peer/0,
    event/0,
    statistics/0,
    published/0,
    option_row/0
]).

-define(NIF, weida_zmq_nif).

%% A socket or a half: its type, its handle and the state this module keeps
%% beside it (the module's documentation, "Ops that hold a socket").
-record(weida_zmq_port, {type :: atom(), handle :: reference(), state :: reference()}).

-define(SOCKET_TYPES, [req, rep, dealer, router, pub, sub, xpub, xsub, push, pull, pair]).

-type handle() :: reference().
-opaque socket() :: #weida_zmq_port{}.
-type socket_type() :: req | rep | dealer | router | pub | sub | xpub | xsub | push | pull | pair.
-type error() :: #{
    kind := atom(),
    code := atom() | integer(),
    message := binary(),
    zmq_errno => binary(),
    expired => boolean()
}.
-type failure() :: {error, error()}.
-type message() :: binary() | [iodata()].
-type frames() :: [binary()].
-type peer() :: #{
    id := non_neg_integer(),
    connected := boolean(),
    announced := boolean(),
    attempts := non_neg_integer(),
    endpoint := binary() | undefined,
    routing_id := binary() | undefined,
    user_id := binary() | undefined,
    credentials := {non_neg_integer(), non_neg_integer(), non_neg_integer() | undefined} | undefined
}.
-type event() :: #{
    id := non_neg_integer(),
    name := atom() | non_neg_integer(),
    endpoint := binary(),
    reason := binary(),
    value := non_neg_integer()
}.
-type statistics() :: #{atom() => non_neg_integer()}.
-type published() :: #{
    delivered := non_neg_integer(), dropped := non_neg_integer(), unmatched := non_neg_integer()
}.
-type option_row() :: #{
    name := binary(),
    scope := socket | context,
    honoured := boolean(),
    binding := binary() | undefined,
    reason := no_transport | draft_only | zap_instead | runtime_instead | absent | undefined,
    refusal := binary() | undefined
}.

%% ---- the library ----

%% The library's version, e.g. <<"0.1.0-alpha.18-dev">>.
-spec version() -> binary().
version() -> ?NIF:version().

%% The file of the C library the NIF opened: weida_native_full's
%% libweida_full when that application is present at weida_zmq's version,
%% else weida_zmq's own libweida_zmq (the loader rule, weida_core_loader).
-spec library_path() -> binary().
library_path() -> ?NIF:library_path().

%% The description of a status code: an R9 atom or an integer of either
%% sign; <<"unknown error">> for an integer the library does not define.
-spec strerror(atom() | integer()) -> binary().
strerror(Code) -> ?NIF:strerror(Code).

%% Every WEIDA_ZMQ_* constant of weida_zmq.h (R7) by name, e.g.
%% <<"WEIDA_ZMQ_DEFAULT_MAX_SOCKETS">> => 1023. include/weida_zmq.hrl has
%% the Python package's named ones as macros.
-spec constants() -> #{binary() => integer()}.
constants() ->
    maps:get(constants, tables()).

%% One constant by name (a binary, a string or an atom, with or without the
%% WEIDA_ZMQ_ prefix); badarg for a name the header has not.
-spec constant(iodata() | atom()) -> integer().
constant(Name) when is_atom(Name) ->
    constant(atom_to_binary(Name));
constant(Name) ->
    Text = iolist_to_binary(Name),
    Full =
        case Text of
            <<"WEIDA_ZMQ_", _/binary>> -> Text;
            _ -> <<"WEIDA_ZMQ_", Text/binary>>
        end,
    case constants() of
        #{Full := Value} -> Value;
        #{} -> erlang:error(badarg, [Name])
    end.

%% Every row of the library's option table (libzmq's zmq_setsockopt and
%% zmq_ctx_set options), in its order: honoured under its name with the
%% `binding` that says where it lives, or refused for one of five `reason`s
%% with the `refusal` in words.
-spec options() -> [option_row()].
options() ->
    maps:get(options, tables()).

%% One row by libzmq's name (an atom or a binary), `undefined` for a name
%% the table has not, which includes libzmq's read-only options.
-spec option(atom() | binary()) -> option_row() | undefined.
option(Name) when is_atom(Name) ->
    option(atom_to_binary(Name));
option(Name) when is_binary(Name) ->
    maps:get(Name, maps:get(option_rows, tables()), undefined);
option(Name) ->
    erlang:error(badarg, [Name]).

%% Where a ZAP handler binds its REP socket (27/ZAP): inproc://zeromq.zap.01.
-spec zap_endpoint() -> binary().
zap_endpoint() -> ?NIF:zap_endpoint().

%% The one-frame control message of a steerable proxy: <<"PAUSE">>,
%% <<"RESUME">>, <<"TERMINATE">> or <<"STATISTICS">> (the Python package's
%% CONTROL_*).
-spec steer_command(pause | resume | terminate | statistics) -> binary().
steer_command(pause) -> ?NIF:steer_command(constant(<<"STEER_PAUSE">>));
steer_command(resume) -> ?NIF:steer_command(constant(<<"STEER_RESUME">>));
steer_command(terminate) -> ?NIF:steer_command(constant(<<"STEER_TERMINATE">>));
steer_command(statistics) -> ?NIF:steer_command(constant(<<"STEER_STATISTICS">>));
steer_command(Other) -> erlang:error(badarg, [Other]).

%% Releases a handle of any kind at once (R1): a context, a socket, a half,
%% a monitor. Its pending waits end with the `'Closed'` error, and so does
%% every later call. Dropping twice does nothing.
-spec drop(socket() | handle()) -> ok.
drop(#weida_zmq_port{handle = H, state = State}) ->
    ok = ?NIF:drop(H),
    ?NIF:state_wake(State);
drop(H) ->
    ?NIF:drop(H).

%% ---- the context ----

%% A context with the library's defaults: ZMQ_MAX_SOCKETS 1023, one worker
%% thread per logical processor, a close budget (ZMQ_LINGER) of one second.
-spec context_new() -> {ok, handle()} | failure().
context_new() -> context_owned(#{}).

%% A context owning its reactor, configured by Options: `max_sockets`,
%% `worker_threads`, `close_budget_ms`, and libzmq's 'ZMQ_MAX_SOCKETS' and
%% 'ZMQ_LINGER' (milliseconds, finite: `none` is refused), the named keys
%% winning over libzmq's. A value the library refuses is 'EINVAL' here.
-spec context_owned(map()) -> {ok, handle()} | failure().
context_owned(Options) when is_map(Options) ->
    try context_options(Options) of
        {Max, Workers, Budget} -> result(?NIF:context_owned(Max, Workers, Budget))
    catch
        throw:{refused, Failure} -> Failure
    end;
context_owned(Options) ->
    erlang:error(badarg, [Options]).

%% Always 'EMTHREAD': libweida_zmq owns its reactor and joins no ambient one
%% (Python's Context.current()), kept so a caller who tries learns why.
-spec context_current() -> failure().
context_current() ->
    {error, #{
        kind => 'EMTHREAD',
        code => emthread,
        zmq_errno => <<"EMTHREAD">>,
        message =>
            <<"there is no ambient reactor in an Erlang node; a context owns its own "
                "(use context_new/0 or context_sharing/1)">>
    }}.

-spec context_sharing(handle()) -> {ok, handle()} | failure().
context_sharing(Other) -> context_sharing(Other, #{}).

%% A second context with its own inproc:// namespace and its own socket
%% ceiling, on a reactor of its own with Other's worker threads: the C ABI
%% shares no reactor between contexts (Python's Context.sharing).
-spec context_sharing(handle(), map()) -> {ok, handle()} | failure().
context_sharing(Other, Options) when is_map(Options) ->
    case context_worker_threads(Other) of
        Workers when is_integer(Workers) -> context_owned(Options#{worker_threads => Workers});
        Failure -> Failure
    end;
context_sharing(_Other, Options) ->
    erlang:error(badarg, [Options]).

%% ZMQ_MAX_SOCKETS: how many sockets the context may hold at once.
-spec context_max_sockets(handle()) -> non_neg_integer() | failure().
context_max_sockets(Context) -> result(?NIF:context_max_sockets(Context)).

%% The reactor's worker threads, which replace ZMQ_IO_THREADS.
-spec context_worker_threads(handle()) -> non_neg_integer() | failure().
context_worker_threads(Context) -> result(?NIF:context_worker_threads(Context)).

%% ZMQ_LINGER as a finite budget, in milliseconds.
-spec context_close_budget_ms(handle()) -> non_neg_integer() | failure().
context_close_budget_ms(Context) -> result(?NIF:context_close_budget_ms(Context)).

%% The sockets open on the context: a socket's slot comes back when its
%% handle is dropped or collected, not at close/1.
-spec context_socket_count(handle()) -> non_neg_integer() | failure().
context_socket_count(Context) -> result(?NIF:context_socket_count(Context)).

%% Whether a shutdown has begun.
-spec context_is_terminated(handle()) -> boolean() | failure().
context_is_terminated(Context) -> result(?NIF:context_is_terminated(Context)).

%% zmq_ctx_term with a bound: admits no further socket ('ETERM'), then waits
%% at most the close budget for the open ones to be dropped, and returns how
%% many were still open: a number, not a failure. It runs on a clone of the
%% handle, so it may run again and the context stays readable.
-spec context_shutdown(handle(), timeout()) -> {ok, non_neg_integer()} | failure().
context_shutdown(Context, Timeout) ->
    Deadline = deadline(Timeout),
    result(
        weida_core:op(?NIF, ?NIF:context_shutdown(Context), fun ?NIF:context_shutdown_op_wait/1, Deadline)
    ).

%% ---- sockets ----

-spec socket_new(handle(), socket_type()) -> {ok, socket()} | failure().
socket_new(Context, Type) -> socket_new(Context, Type, #{}).

%% Opens a socket of Type (req, rep, dealer, router, pub, sub, xpub, xsub,
%% push, pull, pair) on Context, against its ZMQ_MAX_SOCKETS ceiling
%% ('EMFILE'), configured by Options (the module's documentation). Every
%% option is honoured or refused here, where it is configured: a row the
%% library refuses, a value the row cannot take, an option that means
%% nothing for the type, a context option, 'ZMQ_SUBSCRIBE' on a type without
%% subscriptions, each 'EINVAL' saying why. Besides libzmq's names it takes
%% the library's own options by their field names: `max_message_frames`,
%% `max_subscriptions`, `max_subscription_bytes`, `max_peers`,
%% `max_resolved_addresses`, `outgoing_max_bytes`, `incoming_max_bytes`
%% (counts), `subscription_form` (`commands` or `legacy_message`) and
%% `router_bind_identity_to_user` (a boolean).
-spec socket_new(handle(), socket_type(), map()) -> {ok, socket()} | failure().
socket_new(Context, Type, Options) when is_map(Options) ->
    lists:member(Type, ?SOCKET_TYPES) orelse erlang:error(badarg, [Type]),
    try socket_options(Options) of
        {Rows, Own, Subscribe, Unsubscribe} ->
            Subscriptions = [{fun ?NIF:subscribe/2, P} || P <- Subscribe] ++
                [{fun ?NIF:unsubscribe/2, P} || P <- Unsubscribe],
            case Subscriptions =/= [] andalso not lists:member(Type, [sub, xpub, xsub]) of
                true ->
                    einval(
                        "ZMQ_SUBSCRIBE and ZMQ_UNSUBSCRIBE belong to a subscribing socket; a ~s socket "
                        "has no subscriptions, and libzmq refuses them here too",
                        [Type]
                    );
                false ->
                    opened(Type, result(?NIF:socket_new(Context, Type, Rows, Own)), Subscriptions)
            end
    catch
        throw:{refused, Failure} -> Failure
    end;
socket_new(_Context, _Type, Options) ->
    erlang:error(badarg, [Options]).

%% The socket made, with the subscriptions of its options applied, or
%% dropped when one is refused.
opened(Type, {ok, H}, Subscriptions) ->
    subscribed(port(Type, H), Subscriptions);
opened(_Type, Failure, _Subscriptions) ->
    Failure.

subscribed(Socket, []) ->
    {ok, Socket};
subscribed(#weida_zmq_port{handle = H} = Socket, [{Call, Prefix} | Rest]) ->
    case outcome([Socket], ready([Socket], fun() -> Call(H, Prefix) end, infinity)) of
        ok ->
            subscribed(Socket, Rest);
        Failure ->
            drop(Socket),
            Failure
    end.

%% The type of a socket (req, rep, ...) or of a half (dealer_send,
%% dealer_recv, router_send, router_recv, pair_send, pair_recv,
%% xpub_publish, xpub_recv, xsub_send, xsub_recv).
-spec socket_type(socket()) -> atom().
socket_type(Socket) -> (port(Socket))#weida_zmq_port.type.

%% Binds an endpoint (tcp://, ipc:// where Unix sockets exist, inproc://)
%% and returns the one bound: tcp://127.0.0.1:0 comes back with the port the
%% kernel chose. Another transport is 'EPROTONOSUPPORT'.
-spec bind(socket(), iodata(), timeout()) -> {ok, binary()} | failure().
bind(Socket, Endpoint, Timeout) ->
    #weida_zmq_port{handle = H} = P = port(Socket),
    Deadline = deadline(Timeout),
    outcome([P], op([P], fun() -> ?NIF:bind(H, Endpoint) end, fun ?NIF:bind_op_wait/1, Deadline)).

%% Connects an endpoint and returns as soon as the peer exists, as
%% zmq_connect: the queue is there and the dialling happens behind it.
-spec connect(socket(), iodata(), timeout()) -> ok | failure().
connect(Socket, Endpoint, Timeout) ->
    plain(Socket, fun(H) -> ?NIF:connect(H, Endpoint) end, Timeout).

%% Stops accepting on an endpoint ('ENOENT' for one not bound); peers
%% accepted there keep their connections.
-spec unbind(socket(), iodata(), timeout()) -> ok | failure().
unbind(Socket, Endpoint, Timeout) ->
    plain(Socket, fun(H) -> ?NIF:unbind(H, Endpoint) end, Timeout).

%% Disconnects an endpoint and returns what its queues held, in messages.
-spec disconnect(socket(), iodata(), timeout()) ->
    {ok, #{outgoing := non_neg_integer(), incoming := non_neg_integer()}} | failure().
disconnect(Socket, Endpoint, Timeout) ->
    plain(Socket, fun(H) -> ?NIF:disconnect(H, Endpoint) end, Timeout).

%% ZMQ_LAST_ENDPOINT: the last endpoint bound or connected, `undefined`
%% when there has been neither.
-spec last_endpoint(socket(), timeout()) -> {ok, binary() | undefined} | failure().
last_endpoint(Socket, Timeout) ->
    plain(Socket, fun ?NIF:last_endpoint/1, Timeout).

%% The peers the socket may send to right now.
-spec peer_count(socket(), timeout()) -> {ok, non_neg_integer()} | failure().
peer_count(Socket, Timeout) ->
    plain(Socket, fun ?NIF:peer_count/1, Timeout).

%% Every connection of the socket, connected or not, as a snapshot: what
%% the peer announced (`routing_id`), what a ZAP handler said about it
%% (`user_id`), what the kernel says about a local ipc:// one
%% (`credentials`, {Uid, Gid, Pid}: an observation, never a reason to
%% authorize), and the `endpoint` this socket dialled (`undefined` for one
%% that arrived on a bound endpoint). C `_connections`.
-spec peers(socket(), timeout()) -> {ok, [peer()]} | failure().
peers(Socket, Timeout) ->
    plain(Socket, fun ?NIF:connections/1, Timeout).

-spec monitor(socket(), timeout()) -> {ok, handle()} | failure().
monitor(Socket, Timeout) ->
    monitor(Socket, constant(<<"EVENTS_ALL">>), Timeout).

%% zmq_socket_monitor: the socket's connection lifecycle as a monitor of
%% typed events (monitor_recv/2), the events of the mask Events (libzmq's
%% ZMQ_EVENT_* bits, 0 to 65535; every one by default), replacing a monitor
%% made before.
-spec monitor(socket(), 0..65535, timeout()) -> {ok, handle()} | failure().
monitor(Socket, Events, Timeout) when is_integer(Events), Events >= 0, Events =< 65535 ->
    plain(Socket, fun(H) -> ?NIF:socket_monitor(H, Events) end, Timeout);
monitor(_Socket, Events, _Timeout) ->
    erlang:error(badarg, [Events]).

%% zmq_close: stops accepting and dialling and destroys every queue. A
%% receive, a send or a device waiting on the socket ends with 'ENOTSOCK',
%% as every later send and receive does; it never waits. The socket's slot
%% comes back when its handle is dropped or collected.
-spec close(socket()) -> ok | failure().
close(Socket) ->
    #weida_zmq_port{handle = H} = P = port(Socket),
    outcome([P], ?NIF:close(H)).

%% ---- the shapes ----

%% Receives the next message, whole: every socket type but PUB and PUSH,
%% and the receiving halves. Bounded by ZMQ_RCVTIMEO (the library's EAGAIN)
%% or by Timeout (the caller's, `expired => true`); a receive that gives up,
%% or whose process dies, leaves the socket usable and the message queued.
-spec recv(socket(), timeout()) -> {ok, frames()} | failure().
recv(Socket, Timeout) ->
    #weida_zmq_port{handle = H} = P = port(Socket),
    Deadline = deadline(Timeout),
    outcome([P], weida_core:wait(?NIF, H, fun() -> ?NIF:recv(H) end, Deadline)).

%% ZMQ_DONTWAIT: the message if one is queued, else the library's EAGAIN.
-spec recv_nowait(socket()) -> {ok, frames()} | failure().
recv_nowait(Socket) ->
    #weida_zmq_port{handle = H} = P = port(Socket),
    case ?NIF:recv(H) of
        again -> would_block(<<"no message is queued">>);
        Result -> outcome([P], Result)
    end.

%% XPUB's receive for a forwarding device (an XPUB and its receiving half):
%% the next subscription message, as the library's own proxy reads it.
-spec recv_forwarded(socket(), timeout()) -> {ok, frames()} | failure().
recv_forwarded(Socket, Timeout) ->
    #weida_zmq_port{handle = H} = P = port(Socket),
    Deadline = deadline(Timeout),
    outcome([P], weida_core:wait(?NIF, H, fun() -> ?NIF:recv_forwarded(H) end, Deadline)).

%% Sends a message, all frames or none, as the socket's type sends
%% (zmq_socket(3)'s action in mute state):
%%   - REQ, DEALER, PUSH, PAIR and the sending halves of DEALER and PAIR
%%     wait for room, bounded by ZMQ_SNDTIMEO or Timeout: `ok`;
%%   - REP, ROUTER and ROUTER's sending half drop and say so:
%%     {ok, queued | dropped};
%%   - PUB, XPUB, XSUB and the sending halves of XPUB and XSUB publish and
%%     never wait for room: {ok, #{delivered, dropped, unmatched}}.
%% A send given up on is not sent.
-spec send(socket(), message(), timeout()) ->
    ok | {ok, queued | dropped} | {ok, published()} | failure().
send(Socket, Message, Timeout) ->
    #weida_zmq_port{type = Type, handle = H} = P = port(Socket),
    Deadline = deadline(Timeout),
    case publisher(Type) of
        true ->
            outcome([P], ready([P], fun() -> ?NIF:publish(H, Message) end, Deadline));
        false ->
            outcome([P], op([P], fun() -> ?NIF:send(H, Message) end, fun ?NIF:send_op_wait/1, Deadline))
    end.

%% ZMQ_DONTWAIT's send: `ok` (or ROUTER's {ok, queued | dropped}, a
%% publisher's counters) or the library's EAGAIN, also while an op holds the
%% socket. A REP has none: its reply never waits for room.
-spec send_nowait(socket(), message()) ->
    ok | {ok, queued | dropped} | {ok, published()} | failure().
send_nowait(Socket, Message) ->
    #weida_zmq_port{type = Type, handle = H} = P = port(Socket),
    Sent =
        case publisher(Type) of
            true -> ?NIF:publish(H, Message);
            false -> ?NIF:try_send(H, Message)
        end,
    case Sent of
        again -> would_block(<<"another call holds the socket">>);
        Result -> outcome([P], Result)
    end.

%% Subscribes to a prefix (SUB, XPUB, XSUB, XPUB's receiving and XSUB's
%% sending half); an empty one matches everything. Subscriptions are
%% additive and not idempotent: two to one prefix need two cancellations.
-spec subscribe(socket(), iodata(), timeout()) -> ok | failure().
subscribe(Socket, Prefix, Timeout) ->
    plain(Socket, fun(H) -> ?NIF:subscribe(H, Prefix) end, Timeout).

%% Cancels one subscription to a prefix.
-spec unsubscribe(socket(), iodata(), timeout()) -> ok | failure().
unsubscribe(Socket, Prefix, Timeout) ->
    plain(Socket, fun(H) -> ?NIF:unsubscribe(H, Prefix) end, Timeout).

%% The prefixes a SUB, an XSUB or XSUB's sending half holds.
-spec subscriptions(socket(), timeout()) -> {ok, [binary()]} | failure().
subscriptions(Socket, Timeout) ->
    plain(Socket, fun ?NIF:subscriptions/1, Timeout).

%% The subscribers of a PUB, an XPUB or XPUB's publishing half.
-spec subscriber_count(socket(), timeout()) -> {ok, non_neg_integer()} | failure().
subscriber_count(Socket, Timeout) ->
    plain(Socket, fun ?NIF:subscriber_count/1, Timeout).

%% Whether a subscriber of the publisher would take Topic.
-spec anybody_wants(socket(), iodata(), timeout()) -> {ok, boolean()} | failure().
anybody_wants(Socket, Topic, Timeout) ->
    plain(Socket, fun(H) -> ?NIF:anybody_wants(H, Topic) end, Timeout).

%% A ROUTER's routing table (ROUTER and its halves): each peer's key, the
%% routing id it announced or one the socket generated. C `_peers`.
-spec routing_keys(socket(), timeout()) ->
    {ok, [#{key := binary(), generated := boolean()}]} | failure().
routing_keys(Socket, Timeout) ->
    plain(Socket, fun ?NIF:routing_keys/1, Timeout).

%% An XPUB's refusal of the subscription it received last, with Reason.
-spec refuse(socket(), iodata(), timeout()) -> ok | failure().
refuse(Socket, Reason, Timeout) ->
    plain(Socket, fun(H) -> ?NIF:refuse(H, Reason) end, Timeout).

%% Whether a REQ has sent a request whose reply it has not received.
-spec awaiting_reply(socket(), timeout()) -> {ok, boolean()} | failure().
awaiting_reply(Socket, Timeout) ->
    plain(Socket, fun ?NIF:awaiting_reply/1, Timeout).

%% Whether a REP has received a request it has not answered.
-spec owes_reply(socket(), timeout()) -> {ok, boolean()} | failure().
owes_reply(Socket, Timeout) ->
    plain(Socket, fun ?NIF:owes_reply/1, Timeout).

%% Whether a PAIR has its one peer.
-spec has_peer(socket(), timeout()) -> {ok, boolean()} | failure().
has_peer(Socket, Timeout) ->
    plain(Socket, fun ?NIF:has_peer/1, Timeout).

%% Splits a DEALER, ROUTER, PAIR, XPUB or XSUB into a sending and a
%% receiving half onto the same connections, {Send, Recv}, usable at the
%% same time from two processes: a receive in flight on one does not hold
%% up the other. It waits up to Timeout for the ops in flight on the socket
%% to end (nothing is split when it gives up), and retires the socket: every
%% later call on it is 'ENOTSOCK' naming the split, a split too. REQ and REP
%% have no halves: their two directions alternate.
-spec split(socket(), timeout()) -> {ok, {socket(), socket()}} | failure().
split(Socket, Timeout) ->
    #weida_zmq_port{type = Type, handle = H, state = State} = P = port(Socket),
    Halves = halves(Type),
    Deadline = deadline(Timeout),
    case idle([P], Deadline) of
        ok ->
            case ?NIF:split(H, State) of
                {ok, {Send, Recv}} ->
                    {SendType, RecvType} = Halves,
                    {ok, {port(SendType, Send), port(RecvType, Recv)}};
                Failure ->
                    outcome([P], Failure)
            end;
        expired ->
            expired()
    end.

halves(dealer) -> {dealer_send, dealer_recv};
halves(router) -> {router_send, router_recv};
halves(pair) -> {pair_send, pair_recv};
halves(xpub) -> {xpub_publish, xpub_recv};
halves(xsub) -> {xsub_send, xsub_recv};
halves(Type) -> erlang:error(badarg, [Type]).

publisher(Type) -> lists:member(Type, [pub, xpub, xsub, xpub_publish, xsub_send]).

%% ---- monitors ----

%% The next event of a monitor: #{id, name, endpoint, reason, value}, the
%% `name` libzmq's ZMQ_EVENT_* in lower case (connected, accepted,
%% handshake_succeeded, ...), `reason` the words of a failure; `eof` once
%% the monitored socket is gone (the end of the stream, not a failure). A
%% monitor that was not read fast enough drops the oldest events and
%% answers the library's EAGAIN once; the stream continues.
-spec monitor_recv(handle(), timeout()) -> {ok, event()} | eof | failure().
monitor_recv(Monitor, Timeout) ->
    Deadline = deadline(Timeout),
    event(weida_core:take(?NIF, Monitor, fun() -> event(?NIF:monitor_recv(Monitor)) end, Deadline)).

%% ZMQ_DONTWAIT: the next event if one is queued, else the library's EAGAIN.
-spec monitor_recv_nowait(handle()) -> {ok, event()} | eof | failure().
monitor_recv_nowait(Monitor) ->
    Taken =
        case ?NIF:take_kept(Monitor) of
            {ok, Kept} -> Kept;
            none -> event(?NIF:monitor_recv(Monitor))
        end,
    case Taken of
        again -> would_block(<<"no event is queued">>);
        Result -> event(Result)
    end.

%% A second receiver of the same stream, which sees the events that follow.
-spec monitor_resubscribe(handle()) -> {ok, handle()} | failure().
monitor_resubscribe(Monitor) -> result(?NIF:monitor_resubscribe(Monitor)).

%% The events of Monitor as messages to To (a pid or a registered name),
%% from a process of its own: {weida_zmq_monitor, Monitor, {ok, Event}} for
%% each, then {weida_zmq_monitor, Monitor, End} with what monitor_recv/2
%% ends with (`eof` or the failure). It ends then, or when To exits.
-spec monitor_deliver(handle(), pid() | atom()) -> {ok, pid()}.
monitor_deliver(Monitor, To) ->
    Pid =
        case To of
            Name when is_atom(Name) andalso Name =/= undefined -> whereis(Name);
            _ -> To
        end,
    is_pid(Pid) orelse erlang:error(badarg, [To]),
    weida_core:deliver(?NIF, Monitor, fun() -> event(?NIF:monitor_recv(Monitor)) end, Pid, weida_zmq_monitor).

%% Stops a monitor_deliver/2 process: once this returned it sends nothing
%% more, and an event it took but had not sent is the next one received.
-spec monitor_stop(pid()) -> ok.
monitor_stop(Pump) -> weida_core:stop(Pump).

%% Renders the monitor's events from now on onto a PAIR socket in libzmq's
%% two-frame inproc:// form (what the zguide's Espresso recipe reads),
%% holding the PAIR until the monitored socket is gone, when it returns
%% `ok`, or until Timeout, which gives the PAIR back.
-spec monitor_serve_pair(handle(), socket(), timeout()) -> ok | failure().
monitor_serve_pair(Monitor, Pair, Timeout) ->
    #weida_zmq_port{type = Type, handle = H} = P = port(Pair),
    Type =:= pair orelse erlang:error(badarg, [Pair]),
    Deadline = deadline(Timeout),
    outcome(
        [P],
        op(
            [P],
            fun() -> ?NIF:monitor_serve_pair(Monitor, H) end,
            fun ?NIF:monitor_serve_pair_op_wait/1,
            Deadline
        )
    ).

%% An event in libzmq's two-frame form read back.
-spec monitor_event_decode(message()) -> {ok, event()} | failure().
monitor_event_decode(Message) -> result(?NIF:monitor_event_decode(Message)).

event({error, #{code := enotsock}}) -> eof;
event(again) -> again;
event(Result) -> result(Result).

%% ---- devices ----

-spec proxy(socket(), socket(), timeout()) -> {ok, statistics()} | failure().
proxy(Frontend, Backend, Timeout) -> proxy(Frontend, Backend, undefined, Timeout).

%% zmq_proxy: moves messages both ways between Frontend and Backend, one at
%% a time, copying each to Capture (`undefined` for none), until a socket
%% ends (closing any of them ends it with 'ENOTSOCK') or Timeout, which ends
%% the device and gives the sockets back ('EAGAIN', expired). A side that
%% does not receive (PUSH, PUB) is never read, so PULL in and PUSH out is a
%% streamer. Each socket is held for the device's time: a plain call on one
%% waits for it. The ends are DEALER, ROUTER, PUB, SUB, XPUB, XSUB, PUSH,
%% PULL or PAIR sockets; REQ, REP and the halves are badarg.
-spec proxy(socket(), socket(), socket() | undefined, timeout()) -> {ok, statistics()} | failure().
proxy(Frontend, Backend, Capture, Timeout) ->
    device(Frontend, Backend, Capture, undefined, Timeout).

-spec proxy_steerable(socket(), socket(), socket(), timeout()) -> {ok, statistics()} | failure().
proxy_steerable(Frontend, Backend, Control, Timeout) ->
    proxy_steerable(Frontend, Backend, Control, undefined, Timeout).

%% zmq_proxy_steerable: proxy/4 with libzmq's control socket: PAUSE stops
%% reading both data sockets, RESUME reads again, STATISTICS replies on
%% Control with the eight counters (proxy_statistics_decode/1 reads them),
%% TERMINATE ends the device and returns its counters (steer_command/1
%% makes the words).
-spec proxy_steerable(socket(), socket(), socket(), socket() | undefined, timeout()) ->
    {ok, statistics()} | failure().
proxy_steerable(Frontend, Backend, Control, Capture, Timeout) ->
    Control =/= undefined orelse erlang:error(badarg, [Control]),
    device(Frontend, Backend, Capture, Control, Timeout).

device(Frontend, Backend, Capture, Control, Timeout) ->
    [F, B, C, S] = [device_end(End) || End <- [Frontend, Backend, Capture, Control]],
    (F =/= undefined andalso B =/= undefined) orelse erlang:error(badarg, [Frontend, Backend]),
    Ports = [P || P <- [F, B, C, S], P =/= undefined],
    Handle = fun
        (undefined) -> undefined;
        (#weida_zmq_port{handle = H}) -> H
    end,
    Deadline = deadline(Timeout),
    outcome(
        Ports,
        op(
            Ports,
            fun() -> ?NIF:proxy(Handle(F), Handle(B), Handle(C), Handle(S)) end,
            fun ?NIF:proxy_op_wait/1,
            Deadline
        )
    ).

device_end(undefined) ->
    undefined;
device_end(#weida_zmq_port{type = Type} = P) when
    Type =/= req, Type =/= rep, is_atom(Type)
->
    case lists:member(Type, ?SOCKET_TYPES) of
        true -> P;
        false -> erlang:error(badarg, [P])
    end;
device_end(Other) ->
    % REQ and REP drive an alternation only the application can drive, so
    % they are no device ends, nor are the halves.
    erlang:error(badarg, [Other]).

%% The counters of a reply to STATISTICS: libzmq's eight, `refused` 0.
-spec proxy_statistics_decode(message()) -> {ok, statistics()} | failure().
proxy_statistics_decode(Message) -> result(?NIF:proxy_statistics_decode(Message)).

%% ---- CURVE keys ----

%% A fresh CURVE key pair, {Public, Secret}, 32 octets each
%% (zmq_curve_keypair).
-spec curve_keypair() -> {ok, {binary(), binary()}} | failure().
curve_keypair() -> result(?NIF:curve_keypair()).

%% A key given as 32 octets or 40 characters of Z85, as its 32 octets;
%% 'EINVAL' for anything else.
-spec curve_public_key_parse(iodata()) -> {ok, binary()} | failure().
curve_public_key_parse(Key) -> result(?NIF:curve_public_key_parse(Key)).

%% A key in either form as its 40 characters of Z85.
-spec curve_public_key_to_z85(iodata()) -> {ok, binary()} | failure().
curve_public_key_to_z85(Key) -> result(?NIF:curve_public_key_to_z85(Key)).

-spec curve_secret_key_parse(iodata()) -> {ok, binary()} | failure().
curve_secret_key_parse(Key) -> result(?NIF:curve_secret_key_parse(Key)).

-spec curve_secret_key_to_z85(iodata()) -> {ok, binary()} | failure().
curve_secret_key_to_z85(Key) -> result(?NIF:curve_secret_key_to_z85(Key)).

%% The public key a secret key derives (X25519), which is why a CURVE server
%% needs no public key of its own.
-spec curve_secret_key_public_key(iodata()) -> {ok, binary()} | failure().
curve_secret_key_public_key(Key) -> result(?NIF:curve_secret_key_public_key(Key)).

%% ---- ZAP ----

%% A 27/ZAP request a handler's REP socket received, read: #{request_id,
%% domain, address, identity, mechanism, credentials, plain => {User,
%% Password} | undefined, local_principal => {Uid, Gid, Pid} | undefined}.
-spec zap_request_decode(message()) -> {ok, map()} | failure().
zap_request_decode(Message) -> result(?NIF:zap_request_decode(Message)).

-spec zap_reply_allowed(iodata(), iodata()) -> {ok, frames()} | failure().
zap_reply_allowed(RequestId, UserId) -> zap_reply_allowed(RequestId, UserId, undefined).

%% The frames of a 200 for RequestId with the user id the server's peer
%% will carry, and Metadata (`undefined` for none): the message a handler
%% sends back.
-spec zap_reply_allowed(iodata(), iodata(), iodata() | undefined) -> {ok, frames()} | failure().
zap_reply_allowed(RequestId, UserId, Metadata) ->
    result(?NIF:zap_reply_allowed(RequestId, UserId, Metadata)).

%% The frames of a refusal (Status 300, 400 or 500) with its text.
-spec zap_reply_refused(iodata(), integer(), iodata()) -> {ok, frames()} | failure().
zap_reply_refused(RequestId, Status, Text) ->
    result(?NIF:zap_reply_refused(RequestId, Status, Text)).

%% A reply read back: #{request_id, status, text, user_id, metadata,
%% allowed}.
-spec zap_reply_decode(message()) -> {ok, map()} | failure().
zap_reply_decode(Message) -> result(?NIF:zap_reply_decode(Message)).

%% ---- options ----

%% libzmq's rows of a socket's options by the kind of value each takes.
-define(COUNTS, [<<"ZMQ_SNDHWM">>, <<"ZMQ_RCVHWM">>, <<"ZMQ_MAXMSGSIZE">>, <<"ZMQ_BACKLOG">>]).
%% Milliseconds, `none` for libzmq's -1.
-define(MS_NEGATIVE, [<<"ZMQ_SNDTIMEO">>, <<"ZMQ_RCVTIMEO">>, <<"ZMQ_RECONNECT_IVL">>]).
%% Milliseconds, `none` for libzmq's 0.
-define(MS_ZERO, [
    <<"ZMQ_RECONNECT_IVL_MAX">>,
    <<"ZMQ_HANDSHAKE_IVL">>,
    <<"ZMQ_CONNECT_TIMEOUT">>,
    <<"ZMQ_HEARTBEAT_IVL">>,
    <<"ZMQ_HEARTBEAT_TIMEOUT">>,
    <<"ZMQ_HEARTBEAT_TTL">>
]).
%% Whole seconds, libzmq's unit for them, `none` for -1.
-define(SECONDS, [<<"ZMQ_TCP_KEEPALIVE_IDLE">>, <<"ZMQ_TCP_KEEPALIVE_INTVL">>]).
-define(FLAGS, [
    <<"ZMQ_IMMEDIATE">>,
    <<"ZMQ_ROUTER_MANDATORY">>,
    <<"ZMQ_ROUTER_HANDOVER">>,
    <<"ZMQ_PROBE_ROUTER">>,
    <<"ZMQ_REQ_CORRELATE">>,
    <<"ZMQ_REQ_RELAXED">>,
    <<"ZMQ_XPUB_VERBOSE">>,
    <<"ZMQ_XPUB_VERBOSER">>,
    <<"ZMQ_XPUB_MANUAL">>,
    <<"ZMQ_PLAIN_SERVER">>,
    <<"ZMQ_CURVE_SERVER">>,
    <<"ZMQ_ZAP_ENFORCE_DOMAIN">>
]).
-define(BYTES, [
    <<"ZMQ_ROUTING_ID">>,
    <<"ZMQ_IDENTITY">>,
    <<"ZMQ_XPUB_WELCOME_MSG">>,
    <<"ZMQ_CURVE_PUBLICKEY">>,
    <<"ZMQ_CURVE_SECRETKEY">>,
    <<"ZMQ_CURVE_SERVERKEY">>,
    <<"ZMQ_PLAIN_USERNAME">>,
    <<"ZMQ_PLAIN_PASSWORD">>,
    <<"ZMQ_ZAP_DOMAIN">>
]).
%% The library's own options, which libzmq has not, by their field names.
-define(OWN, [
    max_message_frames,
    max_subscriptions,
    max_subscription_bytes,
    max_peers,
    max_resolved_addresses,
    outgoing_max_bytes,
    incoming_max_bytes,
    subscription_form,
    router_bind_identity_to_user
]).

%% {Rows, Own, Subscribe, Unsubscribe} of a socket's options: the rows by
%% libzmq's name as the NIF sets them ({Name, Integer} or {Name, Binary}),
%% the library's own, and the prefixes of ZMQ_SUBSCRIBE and ZMQ_UNSUBSCRIBE,
%% applied once the socket exists. Throws {refused, Failure}.
socket_options(Options) ->
    maps:fold(
        fun
            (_Key, undefined, Acc) ->
                Acc;
            (Key, Value, {Rows, Own, Subscribe, Unsubscribe}) when is_atom(Key) ->
                case lists:member(Key, ?OWN) of
                    true -> {Rows, [{Key, own_value(Key, Value)} | Own], Subscribe, Unsubscribe};
                    false -> socket_row(atom_to_binary(Key), Value, {Rows, Own, Subscribe, Unsubscribe})
                end;
            (Key, Value, Acc) when is_binary(Key) ->
                socket_row(Key, Value, Acc);
            (Key, Value, _Acc) ->
                erlang:error(badarg, [{Key, Value}])
        end,
        {[], [], [], []},
        Options
    ).

socket_row(Name, Value, {Rows, Own, Subscribe, Unsubscribe}) ->
    verdict(Name, socket),
    case Name of
        <<"ZMQ_SUBSCRIBE">> -> {Rows, Own, Subscribe ++ prefixes(Name, Value), Unsubscribe};
        <<"ZMQ_UNSUBSCRIBE">> -> {Rows, Own, Subscribe, Unsubscribe ++ prefixes(Name, Value)};
        _ -> {[{Name, row_value(Name, Value)} | Rows], Own, Subscribe, Unsubscribe}
    end.

%% The value of an honoured socket row as the C setter by name takes it.
row_value(Name, Value) ->
    Kind = row_kind(Name),
    case {Kind, Value} of
        {count, N} when is_integer(N), N >= 0 -> N;
        {count, _} -> refuse_value("~s takes a non-negative whole number", [Name]);
        {{ms, None}, none} -> None;
        {{ms, _}, Ms} when is_integer(Ms), Ms >= 0 -> Ms;
        {{ms, _}, _} -> refuse_value("~s takes a non-negative number of milliseconds, or none", [Name]);
        {seconds, none} -> -1;
        {seconds, S} when is_integer(S), S >= 0 -> S;
        {seconds, _} -> refuse_value("~s takes whole seconds, or none", [Name]);
        {keepalive_count, none} -> -1;
        {keepalive_count, N} when is_integer(N), N >= 0 -> N;
        {keepalive_count, _} -> refuse_value("~s takes a non-negative whole number, or none", [Name]);
        {switch, none} -> -1;
        {switch, -1} -> -1;
        {switch, false} -> 0;
        {switch, 0} -> 0;
        {switch, true} -> 1;
        {switch, 1} -> 1;
        {switch, _} -> refuse_value("~s takes none or -1, false or 0, true or 1", [Name]);
        {flag, true} -> 1;
        {flag, false} -> 0;
        {flag, _} -> refuse_value("~s takes true or false", [Name]);
        {bytes, _} -> octets(Name, Value);
        {elsewhere, _} ->
            refuse_value(
                "~s is honoured by this library but not as a socket option; option(~s) names where it lives",
                [Name, Name]
            )
    end.

row_kind(Name) ->
    Lists = [
        {count, ?COUNTS},
        {{ms, -1}, ?MS_NEGATIVE},
        {{ms, 0}, ?MS_ZERO},
        {seconds, ?SECONDS},
        {keepalive_count, [<<"ZMQ_TCP_KEEPALIVE_CNT">>]},
        {switch, [<<"ZMQ_TCP_KEEPALIVE">>]},
        {flag, ?FLAGS},
        {bytes, ?BYTES}
    ],
    case [Kind || {Kind, Names} <- Lists, lists:member(Name, Names)] of
        [Kind] -> Kind;
        [] -> elsewhere
    end.

octets(Name, Value) ->
    try iolist_to_binary(Value) of
        Bytes -> Bytes
    catch
        error:badarg -> refuse_value("~s takes bytes", [Name])
    end.

%% One prefix (a binary) or a list of them.
prefixes(_Name, Prefix) when is_binary(Prefix) ->
    [Prefix];
prefixes(Name, Prefixes) when is_list(Prefixes) ->
    [octets(Name, P) || P <- Prefixes];
prefixes(Name, _Value) ->
    refuse_value("~s takes a prefix or a list of prefixes", [Name]).

%% Refuses a name the table has not, a refused row (in the library's
%% words), and a row of the other scope; ZMQ_LINGER is the context's here,
%% whatever libzmq's scope for it.
verdict(Name, Wanted) ->
    case option(Name) of
        undefined ->
            refuse_value(
                "~s is not an option this library records; options/0 is the whole table, and "
                "libzmq's read-only options are not in it because they are not set",
                [Name]
            );
        #{honoured := false} ->
            throw({refused, result(?NIF:option_refusal(Name))});
        #{name := <<"ZMQ_LINGER">>} ->
            scope(Name, context, Wanted);
        #{scope := Scope} ->
            scope(Name, Scope, Wanted)
    end.

scope(_Name, Same, Same) ->
    ok;
scope(Name, context, socket) ->
    refuse_value("~s is a context option here; give it in the options of context_owned/1", [Name]);
scope(Name, socket, context) ->
    refuse_value("~s is a socket option; give it in the options of socket_new/3", [Name]).

refuse_value(Format, Args) ->
    throw({refused, einval(Format, Args)}).

%% {MaxSockets, WorkerThreads, CloseBudgetMs} of a context's options, each
%% `undefined` for the library's default; the named keys win over
%% libzmq's. Throws {refused, Failure}.
context_options(Options) ->
    Named = [max_sockets, worker_threads, close_budget_ms],
    Settings = maps:fold(
        fun
            (_Key, undefined, Acc) ->
                Acc;
            (Key, Value, Acc) when is_atom(Key) ->
                case lists:member(Key, Named) of
                    true -> Acc#{Key => count(Key, Value)};
                    false -> context_row(atom_to_binary(Key), Value, Acc)
                end;
            (Key, Value, Acc) when is_binary(Key) ->
                context_row(Key, Value, Acc);
            (Key, Value, _Acc) ->
                erlang:error(badarg, [{Key, Value}])
        end,
        #{},
        Options
    ),
    Get = fun(Key, Row) ->
        maps:get(Key, Settings, maps:get(Row, Settings, undefined))
    end,
    {
        Get(max_sockets, <<"ZMQ_MAX_SOCKETS">>),
        Get(worker_threads, none),
        Get(close_budget_ms, <<"ZMQ_LINGER">>)
    }.

context_row(Name, Value, Acc) ->
    verdict(Name, context),
    case {Name, Value} of
        {<<"ZMQ_LINGER">>, none} ->
            refuse_value(
                "ZMQ_LINGER is finite here: libzmq's -1 (wait forever) is the default this library "
                "deliberately changed, so none is not a value it takes",
                []
            );
        _ ->
            Acc#{Name => count(Name, Value)}
    end.

count(_Key, N) when is_integer(N), N >= 0 -> N;
count(Key, _Value) -> refuse_value("~s must be a non-negative whole number", [Key]).

%% The value of one of the library's own options, as the NIF sets it.
own_value(subscription_form, Form) when Form =:= commands; Form =:= legacy_message -> Form;
own_value(subscription_form, _Value) ->
    refuse_value("subscription_form takes commands or legacy_message", []);
own_value(router_bind_identity_to_user, Flag) when is_boolean(Flag) -> Flag;
own_value(router_bind_identity_to_user, _Value) ->
    refuse_value("router_bind_identity_to_user takes true or false", []);
own_value(Key, Value) ->
    count(Key, Value).

%% ---- waiting ----

%% The socket or half a term is, else badarg.
port(#weida_zmq_port{} = P) -> P;
port(Other) -> erlang:error(badarg, [Other]).

port(Type, H) -> #weida_zmq_port{type = Type, handle = H, state = ?NIF:state_new()}.

%% A plain call on a socket: Call of its handle, made again while an op
%% holds the socket, up to Timeout.
plain(Socket, Call, Timeout) ->
    #weida_zmq_port{handle = H} = P = port(Socket),
    Deadline = deadline(Timeout),
    outcome([P], ready([P], fun() -> Call(H) end, Deadline)).

%% Runs Call, a NIF call on the sockets Ports, until it answers anything but
%% `again`, which means an op in flight holds one of them: then until one of
%% their ops ended, or after a pause where none of this module's is in
%% flight (the module's documentation, "Ops that hold a socket"). `expired`
%% once Deadline passed and the last call still found a socket held.
ready(Ports, Call, Deadline) ->
    ready(Ports, Call, weida_core:deadline(Deadline), 0).

ready(Ports, Call, Deadline, Pause) ->
    case Call() of
        again -> held(Ports, Call, Deadline, Pause);
        Result -> Result
    end.

held(Ports, Call, Deadline, Pause) ->
    case weida_core:remaining(Deadline) of
        0 ->
            expired;
        Remaining ->
            Ref = make_ref(),
            case watch(Ports, Ref) of
                true ->
                    receive
                        {weida_zmq_released, Ref} ->
                            unwatch(Ports, Ref),
                            ready(Ports, Call, Deadline, 0)
                    after Remaining ->
                        unwatch(Ports, Ref),
                        case Call() of
                            again -> expired;
                            Result -> Result
                        end
                    end;
                false ->
                    receive
                    after min(Pause, Remaining) -> ok
                    end,
                    ready(Ports, Call, Deadline, min(max(Pause * 2, 1), 10))
            end
    end.

%% Whether another process holds one of Ports: each one held then tells this
%% process {weida_zmq_released, Ref} once one of its ops ended.
watch(Ports, Ref) ->
    lists:foldl(
        fun(#weida_zmq_port{state = State}, Any) -> ?NIF:state_watch(State, Ref) =:= watching orelse Any end,
        false,
        Ports
    ).

unwatch(Ports, Ref) ->
    [ok = ?NIF:state_unwatch(State, Ref) || #weida_zmq_port{state = State} <- Ports],
    flush(Ref).

flush(Ref) ->
    receive
        {weida_zmq_released, Ref} -> flush(Ref)
    after 0 -> ok
    end.

%% `ok` once no other process has an op in flight on Ports, `expired` at
%% Deadline.
idle(Ports, Deadline) ->
    idle_until(Ports, weida_core:deadline(Deadline)).

idle_until(Ports, Deadline) ->
    Ref = make_ref(),
    case watch(Ports, Ref) of
        false ->
            ok;
        true ->
            receive
                {weida_zmq_released, Ref} ->
                    unwatch(Ports, Ref),
                    idle_until(Ports, Deadline)
            after weida_core:remaining(Deadline) ->
                unwatch(Ports, Ref),
                expired
            end
    end.

%% An op on Ports: Start (a plain call answering {ok, Op}) made once the
%% sockets are free, the op counted in flight on each until its wait, Wait,
%% ended and the op was dropped (weida_core:op/4), which cancels it when it
%% did not finish.
op(Ports, Start, Wait, Deadline) ->
    case ready(Ports, Start, Deadline) of
        {ok, _Op} = Started ->
            Holds = [{State, ?NIF:state_hold(State)} || #weida_zmq_port{state = State} <- Ports],
            try
                weida_core:op(?NIF, Started, Wait, Deadline)
            after
                [ok = ?NIF:state_release(State, Id) || {State, Id} <- Holds]
            end;
        Other ->
            Other
    end.

%% A call's outcome on Ports, classified (result/1): the end of a wait is the
%% caller's EAGAIN, and the `closed` of a socket a split retired is that
%% split's 'ENOTSOCK'.
outcome(_Ports, expired) ->
    expired();
outcome(Ports, {error, #{code := closed}} = Closed) ->
    Retired = lists:any(fun(#weida_zmq_port{state = State}) -> ?NIF:state_retired(State) end, Ports),
    case Retired of
        true -> retired();
        false -> result(Closed)
    end;
outcome(_Ports, Result) ->
    result(Result).

deadline(Timeout) when Timeout =:= infinity; is_integer(Timeout), Timeout >= 0 ->
    weida_core:deadline(Timeout);
deadline(Timeout) ->
    erlang:error(badarg, [Timeout]).

%% ---- errors ----

%% A NIF's or a wait's outcome with its failure classified, once: a failure
%% classified already is left as it is.
result({error, timeout}) ->
    expired();
result({error, #{kind := _}} = Classified) ->
    Classified;
result({error, #{code := _} = Raw}) ->
    {error, failure(Raw)};
result(Other) ->
    Other.

%% The error map of a failure the NIF recorded (`code`, `message`, the
%% record's `zmq_errno`): its `kind`, the Python package's _errors.class_of,
%% the `message` without the leading errno name the `zmq_errno` carries
%% already, and `expired => false` on the library's own EAGAIN.
-spec failure(#{code := atom() | integer(), message := binary(), atom() => term()}) -> error().
failure(#{code := Code, message := Message} = Raw) ->
    Words =
        case Raw of
            #{zmq_errno := Errno} -> without_errno(Message, Errno);
            #{} -> Message
        end,
    Error = Raw#{kind => kind(Code), message => Words},
    case Code of
        again -> Error#{expired => false};
        _ -> Error
    end.

without_errno(Message, Errno) ->
    Size = byte_size(Errno),
    case Message of
        <<Errno:Size/binary, ": ", Rest/binary>> -> Rest;
        _ -> Message
    end.

%% The Python package's class: the library's codes by libzmq's errno name
%% (WEIDA_ZMQ_EINVALID_VALUE is 'EINVAL', WEIDA_ZMQ_EINTERRUPTED 'EINTR'),
%% the ABI's own four by name, the base for a code this package does not
%% know.
kind(again) -> 'EAGAIN';
kind(intr) -> 'Interrupted';
kind(inval) -> 'InvalidArgument';
kind(closed) -> 'Closed';
kind(panic) -> 'Panic';
kind(einvalid_value) -> 'EINVAL';
kind(einterrupted) -> 'EINTR';
kind(Code) when is_atom(Code) -> binary_to_atom(string:uppercase(atom_to_binary(Code)));
kind(_Code) -> 'ZmqError'.

%% The caller's own wait giving up (R4).
expired() ->
    {error, #{
        kind => 'EAGAIN',
        code => again,
        expired => true,
        message => <<"the call's timeout ran out">>
    }}.

%% ZMQ_DONTWAIT's EAGAIN where the library answered "not ready" or "held":
%% the library's own, as the C ABI words a would-block.
would_block(Why) ->
    {error, #{
        kind => 'EAGAIN',
        code => again,
        expired => false,
        zmq_errno => <<"EAGAIN">>,
        message => Why
    }}.

%% Every call on a socket a split retired.
retired() ->
    {error, #{
        kind => 'ENOTSOCK',
        code => enotsock,
        zmq_errno => <<"ENOTSOCK">>,
        message =>
            <<"this socket was split into a sending and a receiving half; use the halves split/2 returned">>
    }}.

%% 'EINVAL' of this package's own checks, in the library's form.
einval(Format, Args) ->
    {error, #{
        kind => 'EINVAL',
        code => einvalid_value,
        zmq_errno => <<"EINVAL">>,
        message => iolist_to_binary(io_lib:format(Format, Args))
    }}.

%% The tables read from the library once: the constants and the option
%% table.
tables() ->
    case persistent_term:get({?MODULE, tables}, undefined) of
        undefined ->
            Rows = ?NIF:options(),
            Tables = #{
                constants => maps:from_list(?NIF:constants()),
                options => Rows,
                option_rows => maps:from_list([{Name, Row} || #{name := Name} = Row <- Rows])
            },
            persistent_term:put({?MODULE, tables}, Tables),
            Tables;
        Tables ->
            Tables
    end.
