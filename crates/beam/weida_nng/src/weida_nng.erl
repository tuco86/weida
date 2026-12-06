%% NNG's Scalability Protocols for Erlang and Elixir
%% (docs/libraries/nng-beam.md): the SP implementation of weida over its C
%% ABI libweida_nng, one function per function of the C ABI it maps
%% (docs/c/nng.md), named like it without the `weida_nng_` prefix. From
%% Elixir it is `:weida_nng`.
%%
%% A context owns a reactor; sockets of the eleven protocols are made on it
%% (req_socket_new/1,2 to bus_socket_new/1,2, and raw_socket_open/2,3), and
%% REQ, REP, SURVEYOR and RESPONDENT sockets hand out contexts (`nng_ctx`)
%% of their own. The C ABI writes the surface every socket shares once per
%% type (weida_nng_req_socket_dial, weida_nng_rep_socket_dial, ...): here it
%% is one function per C function name without the type, socket_dial/3,4
%% and so on, taking a socket of any type that has it; a socket of a type
%% that has not (a PUB's receive, a PULL's send) is badarg, NNG's direction
%% table at the call. A context's functions (ctx_*) take a context of any of
%% the four kinds the same way.
%%
%% A handle (a context, a socket, an `nng_ctx`, a pipe-event queue, the
%% question of a pipe event) is an opaque term. drop/1 releases it at once;
%% one that is never dropped is released when the garbage collector frees its
%% last term. A dropped handle answers every call with the `closed` error. A
%% body is a binary, both ways; the values a caller builds are maps (socket
%% options with their TLS terms, endpoint options, a context configuration,
%% a raw message), checked here and built by the C call that needs them; the
%% values a caller reads are maps copied out of the library when they arrive
%% (a pipe's facts, a pipe event, what a broadcast became, the options in
%% force). Durations given are milliseconds (`_ms`), durations read are the C
%% ABI's microseconds (`_us`), each named so.
%%
%% Every waiting function takes a trailing Timeout (milliseconds or
%% `infinity`; 0 tries once and does not wait). No call blocks a scheduler:
%% the NIF only ever tries, and the calling process waits in a `receive` for
%% the handle's readiness descriptor (weida_core). An operation (a dial, a
%% listen, a send, a device, a shutdown) is started once and dropped on every
%% return path, which cancels it when it did not finish (R3b): a send not yet
%% queued is withdrawn, a dial or listen stops, a device stops forwarding. A
%% receive that gives up loses nothing: the take stays in flight in the
%% library and the next receive continues it. Several processes may use one
%% socket at once.
%%
%% Every failure is {error, Error}: Error is a map with `kind`, the name of
%% the Python package's exception class for it as an atom (NNG's errno:
%% 'ESTATE', 'ETIMEDOUT', 'EPEERAUTH', ...; 'InvalidArgument', 'Closed' and
%% 'Panic' for the C ABI's own codes; 'NngError' for a code this package
%% does not know), `code`, the R9 code as a snake_case atom (`state`,
%% `timedout`, `object_closed`, ..., `again` for the caller's own wait that
%% gave up, which is 'ETIMEDOUT' too; an integer for a code this package does
%% not know), `message`, the library's text without its NNG prefix (Python's
%% `cause`), and where the library names one `condition`, NNG's name for the
%% failure (<<"NNG_ESTATE">>). A dial or listen that a pipe-event process
%% refused because it exited carries `cause`, its exit reason. A caller's
%% mistake (a term of the wrong shape, an unknown key, a value the C type
%% cannot hold, a negative count or duration, a socket of a type without the
%% function) is an error of class `error`: `badarg`.
%%
%% Pipe events: socket_pipe_events/2,3 installs a pipe-event queue on a
%% socket and serves it to a process (a pid or a registered name), which
%% receives each event of the socket's pipes as the message
%% {weida_nng_pipe_event, Queue, {ok, Event}}: an `add_pre` event is a
%% question (a connection that wants to become a pipe), answered with
%% pipe_event_accept/1 or pipe_event_reject/1,2 from any process; `add_post`
%% and `rem_post` are told. The events arrive while anything else waits, a
%% dial or a listen of the socket included, because a process of the
%% package's own (weida_core:serve/6) takes them from the queue; a process
%% that blocks in a dial of the socket and is also the one that answers
%% deadlocks the dial until the question's bound rejects the pipe. An
%% answering process that exits rejects the question it was sent last and
%% every later one, naming its exit reason; a question nobody answers
%% rejects the pipe when its bound runs out. The queue lives with the socket
%% until socket_pipe_events_close/1 or the socket is dropped, when the
%% process receives {weida_nng_pipe_event, Queue, {error, Closed}}.
-module(weida_nng).

-include("weida_nng.hrl").

-export([
    version/0,
    library_path/0,
    strerror/1,
    constants/0,
    constant/1,
    protocols/0,
    options/0,
    option/1,
    drop/1,
    context_new/0,
    context_new/1,
    context_owned/1,
    context_current/0,
    context_sharing/1,
    context_socket_count/1,
    context_is_closed/1,
    context_max_sockets/1,
    context_worker_threads/1,
    context_close_budget_us/1,
    context_max_inproc_name_bytes/1,
    context_shutdown/2,
    socket_options_validate/1,
    socket_options_validate_for/2,
    tls_config_validate/2,
    req_socket_new/1,
    req_socket_new/2,
    rep_socket_new/1,
    rep_socket_new/2,
    push_socket_new/1,
    push_socket_new/2,
    pull_socket_new/1,
    pull_socket_new/2,
    pub_socket_new/1,
    pub_socket_new/2,
    sub_socket_new/1,
    sub_socket_new/2,
    pair0_socket_new/1,
    pair0_socket_new/2,
    pair1_socket_new/1,
    pair1_socket_new/2,
    surveyor_socket_new/1,
    surveyor_socket_new/2,
    respondent_socket_new/1,
    respondent_socket_new/2,
    bus_socket_new/1,
    bus_socket_new/2,
    raw_socket_open/2,
    raw_socket_open/3,
    socket_dial/3,
    socket_dial/4,
    socket_listen/3,
    socket_listen/4,
    socket_dial_nonblocking/2,
    socket_pipe_count/1,
    socket_pipe_infos/1,
    socket_protocol/1,
    socket_options/1,
    socket_close/1,
    socket_send/3,
    socket_try_send/2,
    socket_recv/2,
    socket_recv_nowait/1,
    socket_context/1,
    socket_implicit_context/1,
    socket_dropped/1,
    socket_pipe_events/2,
    socket_pipe_events/3,
    socket_pipe_events_close/1,
    req_socket_resend_time_us/1,
    surveyor_socket_survey_time_us/1,
    surveyor_socket_discarded_late/1,
    pair1_socket_dropped_over_ttl/1,
    pair1_socket_max_ttl/1,
    sub_socket_subscribe/2,
    sub_socket_unsubscribe/2,
    sub_socket_subscriptions/1,
    sub_socket_discarded/1,
    ctx_id/1,
    ctx_send/3,
    ctx_recv/2,
    raw_socket_send_to/4,
    raw_socket_send_to_all/2,
    raw_socket_send_to_all_excluding/3,
    device/3,
    pipe_queue_dropped/1,
    pipe_queue_set_bound_ms/2,
    pipe_event_accept/1,
    pipe_event_reject/1,
    pipe_event_reject/2,
    pipe_event_answered/1
]).

-ifdef(TEST).
%% The classification of a failure and the checks of the values a caller
%% builds, for the unit tests.
-export([failure/1, socket_options_terms/1]).
-endif.

-export_type([
    handle/0,
    error/0,
    failure/0,
    protocol/0,
    socket_options/0,
    tls/0,
    endpoint_options/0,
    context_config/0,
    message/0,
    broadcast/0,
    pipe_info/0,
    pipe_event/0,
    nng_option/0
]).

-define(NIF, weida_nng_nif).
-define(TAG, weida_nng_pipe_event).

-type handle() :: reference().
-type error() :: #{
    kind := atom(),
    code := atom() | integer(),
    message := binary(),
    condition => binary(),
    cause => term()
}.
-type failure() :: {error, error()}.
-type protocol() ::
    pair0 | pair1 | pub | sub | req | rep | push | pull | surveyor | respondent | bus.
-type socket_options() :: #{
    recv_max_size => non_neg_integer(),
    send_depth => non_neg_integer(),
    recv_depth => non_neg_integer(),
    send_timeout_ms => non_neg_integer(),
    recv_timeout_ms => non_neg_integer(),
    reconnect_min_ms => non_neg_integer(),
    reconnect_max_ms => non_neg_integer(),
    max_pipes => non_neg_integer(),
    handshake_timeout_ms => non_neg_integer(),
    max_addresses => non_neg_integer(),
    max_pipes_per_peer => non_neg_integer(),
    max_tls_handshakes => non_neg_integer(),
    message_timeout_ms => non_neg_integer(),
    idle_timeout_ms => non_neg_integer(),
    sub_prefer_new => boolean(),
    resend_time_ms => non_neg_integer(),
    max_ttl => non_neg_integer(),
    survey_time_ms => non_neg_integer(),
    subscribe => binary() | [binary()],
    tls => tls()
}.
-type tls() :: #{
    ca => weida_core_tls:anchor() | [weida_core_tls:anchor()],
    identity => weida_core_tls:identity(),
    server_name => iodata(),
    auth_mode => none | optional | required
}.
-type endpoint_options() :: #{recv_max_size => non_neg_integer()}.
-type context_config() :: #{
    max_sockets => pos_integer(), worker_threads => pos_integer(), close_budget_ms => non_neg_integer()
}.
-type message() :: #{header => iodata(), body => iodata()}.
-type broadcast() :: #{queued := non_neg_integer(), dropped := non_neg_integer()}.
-type pipe_info() :: #{
    id := non_neg_integer(),
    role := dial | listen,
    peer := protocol() | undefined,
    url := binary() | undefined,
    local_addr := binary() | undefined,
    remote_addr := binary() | undefined,
    uid := non_neg_integer() | undefined,
    gid := non_neg_integer() | undefined,
    pid := non_neg_integer() | undefined,
    tls_verified := boolean() | undefined,
    tls_common_name := binary() | undefined,
    tls_alt_names := [binary()]
}.
-type pipe_event() :: #{kind := add_pre | add_post | rem_post, pipe := pipe_info(), event => handle()}.
-type nng_option() :: #{
    name := binary(),
    scope := socket | dialer | listener | pipe | transport,
    honoured := boolean(),
    note := binary(),
    refusal := binary() | undefined,
    honoured_by := binary() | undefined
}.

%% The keys of socket options the library takes, by what a value is.
-define(COUNT_KEYS, [
    recv_max_size,
    send_depth,
    recv_depth,
    max_pipes,
    max_addresses,
    max_pipes_per_peer,
    max_tls_handshakes,
    max_ttl
]).
-define(MS_KEYS, [
    send_timeout_ms,
    recv_timeout_ms,
    reconnect_min_ms,
    reconnect_max_ms,
    handshake_timeout_ms,
    message_timeout_ms,
    idle_timeout_ms,
    resend_time_ms,
    survey_time_ms
]).

%% ---- the library ----

%% The library's version, e.g. <<"0.1.0-alpha.18-dev">>.
-spec version() -> binary().
version() -> ?NIF:version().

%% The file of the C library the NIF opened: weida_native_full's
%% libweida_full when that application is present at weida_nng's version,
%% else weida_nng's own libweida_nng (the loader rule, weida_core_loader).
-spec library_path() -> binary().
library_path() -> ?NIF:library_path().

%% The description of a status code: an R9 atom or an integer of either
%% sign; <<"unknown error">> for an integer the library does not define.
-spec strerror(atom() | integer()) -> binary().
strerror(Code) -> ?NIF:strerror(Code).

%% Every WEIDA_NNG_* constant of weida_nng.h (R7) by name, e.g.
%% <<"WEIDA_NNG_DEFAULT_MAX_PIPES">> => 1024. include/weida_nng.hrl has the
%% Python package's ten and two more as macros.
-spec constants() -> #{binary() => integer()}.
constants() ->
    maps:get(constants, tables()).

%% One constant by name (a binary, a string or an atom, with or without the
%% WEIDA_NNG_ prefix); badarg for a name the header has not.
-spec constant(iodata() | atom()) -> integer().
constant(Name) when is_atom(Name) ->
    constant(atom_to_binary(Name));
constant(Name) ->
    Text = iolist_to_binary(Name),
    Full =
        case Text of
            <<"WEIDA_NNG_", _/binary>> -> Text;
            _ -> <<"WEIDA_NNG_", Text/binary>>
        end,
    case constants() of
        #{Full := Value} -> Value;
        #{} -> erlang:error(badarg, [Name])
    end.

%% The eleven protocols by the name this package gives them (Python's
%% PROTOCOLS, `pair0` where NNG says `pair`), each its WEIDA_NNG_PROTOCOL_*
%% constant, the wire value.
-spec protocols() -> #{protocol() => integer()}.
protocols() ->
    maps:get(protocols, tables()).

%% The 50 rows of nng_options(5) as the library answers them, in its order:
%% each with its `name`, `scope`, whether it is `honoured`, its `note`,
%% `honoured_by` (the Rust item that carries it, `undefined` for a refused
%% one) and its `refusal` (why it is refused, `undefined` for an honoured
%% one).
-spec options() -> [nng_option()].
options() ->
    maps:get(options, tables()).

%% One row of options/0 by NNG's name (<<"NNG_OPT_RECVMAXSZ">>, a string or
%% an atom too); `undefined` for a name NNG does not have.
-spec option(iodata() | atom()) -> nng_option() | undefined.
option(Name) when is_atom(Name) ->
    option(atom_to_binary(Name));
option(Name) ->
    Text = iolist_to_binary(Name),
    case [Row || #{name := N} = Row <- options(), N =:= Text] of
        [Row] -> Row;
        [] -> undefined
    end.

%% Releases a handle of any kind at once (R1); its pending waits end with
%% the `closed` error. Dropping a handle twice does nothing. Dropping a
%% socket ends its pipe-event queue; dropping a socket does not drop the
%% contexts made from it, nor a context the sockets made on it.
-spec drop(handle()) -> ok.
drop(H) -> ?NIF:drop(H).

%% ---- the context ----

%% A context with the library's defaults: one worker thread, 1023 sockets,
%% a close budget of one second.
-spec context_new() -> {ok, handle()} | failure().
context_new() -> context_new(#{}).

%% A context of Config: `max_sockets` (how many sockets it admits at once),
%% `worker_threads` (the reactor's threads) and `close_budget_ms` (how long
%% a shutdown waits for the open sockets); what it leaves out is the
%% library's default. 0 sockets or threads is the library's 'EINVAL'.
-spec context_new(context_config()) -> {ok, handle()} | failure().
context_new(Config) ->
    result(?NIF:context_owned_with(known_counts(Config, [max_sockets, worker_threads, close_budget_ms]))).

%% A context whose reactor has WorkerThreads threads and the library's
%% defaults otherwise (`Context::owned`). It shuts down in the background
%% once the context and every socket, context and op made from it are gone,
%% so dropping the context first is fine.
-spec context_owned(non_neg_integer()) -> {ok, handle()} | failure().
context_owned(WorkerThreads) when is_integer(WorkerThreads), WorkerThreads >= 0 ->
    result(?NIF:context_owned(WorkerThreads));
context_owned(WorkerThreads) ->
    erlang:error(badarg, [WorkerThreads]).

%% Always 'ESTATE': libweida_nng owns its reactor and has no constructor
%% that joins an ambient one (Python's Context.current()), kept so a caller
%% who tries learns why.
-spec context_current() -> failure().
context_current() ->
    {error, #{
        kind => 'ESTATE',
        code => state,
        message => <<"there is no ambient reactor: a context owns its own">>
    }}.

%% Always 'ENOTSUP': a second context on Other's reactor, with its own
%% inproc:// namespace and ceiling, is a constructor the C ABI does not
%% have (one reactor per context, Python's Context.sharing(other)).
-spec context_sharing(handle()) -> failure().
context_sharing(_Other) ->
    {error, #{
        kind => 'ENOTSUP',
        code => notsup,
        message =>
            <<"libweida_nng has no constructor that shares another context's reactor: a context owns its own">>
    }}.

%% The sockets open on the context now.
-spec context_socket_count(handle()) -> non_neg_integer() | failure().
context_socket_count(Context) -> result(?NIF:context_socket_count(Context)).

%% Whether the context's shutdown began; a context shut down with
%% context_shutdown/2 is consumed and answers 'Closed'.
-spec context_is_closed(handle()) -> boolean() | failure().
context_is_closed(Context) -> result(?NIF:context_is_closed(Context)).

-spec context_max_sockets(handle()) -> non_neg_integer() | failure().
context_max_sockets(Context) -> result(?NIF:context_max_sockets(Context)).

-spec context_worker_threads(handle()) -> non_neg_integer() | failure().
context_worker_threads(Context) -> result(?NIF:context_worker_threads(Context)).

%% How long a shutdown waits for the open sockets, in microseconds.
-spec context_close_budget_us(handle()) -> non_neg_integer() | failure().
context_close_budget_us(Context) -> result(?NIF:context_close_budget_us(Context)).

%% The longest inproc:// name the context takes, in bytes.
-spec context_max_inproc_name_bytes(handle()) -> non_neg_integer() | failure().
context_max_inproc_name_bytes(Context) -> result(?NIF:context_max_inproc_name_bytes(Context)).

%% Admits no further socket, then waits at most the close budget for the
%% open ones to be dropped, and returns how many were still open when it
%% ran out: a number to log, not a failure. The shutdown consumes the
%% context (R6): every later call on it, a second shutdown included, is
%% 'Closed'; a socket made before it stays usable.
-spec context_shutdown(handle(), timeout()) -> {ok, non_neg_integer()} | failure().
context_shutdown(Context, Timeout) ->
    Deadline = deadline(Timeout),
    op(?NIF:context_shutdown(Context), fun ?NIF:context_shutdown_op_wait/1, Deadline).

%% ---- options ----

%% Refuses an unusable configuration before a socket exists, as every
%% socket's constructor does ('EINVAL' with the library's reason), and
%% returns the options as the library holds them, defaults included: the
%% counts as given, durations in microseconds (`_us`), `undefined` where a
%% depth is the protocol's own or a timeout waits for ever, `tls` what the
%% TLS terms hold (`auth_mode` and `has_ca`, `has_cert`, `has_key`,
%% `has_server_name`: the key is write only), and `subscribe` the prefixes.
-spec socket_options_validate(socket_options()) -> {ok, #{atom() => term()}} | failure().
socket_options_validate(Options) ->
    built(
        fun() ->
            {Nif, Prefixes} = socket_options_terms(Options),
            case ?NIF:socket_options_validate(Nif) of
                {ok, Read} -> {ok, read_back(Read, Prefixes)};
                Failure -> result(Failure)
            end
        end
    ).

%% Refuses what only the protocol can judge, by NNG's name for the option:
%% 'ENOTSUP' naming NNG_OPT_SENDBUF for a send depth on REQ, NNG_OPT_RECVBUF
%% for a receive depth on PUSH, NNG_OPT_SUB_SUBSCRIBE for a subscription on
%% anything but SUB; else what socket_options_validate/1 refuses.
-spec socket_options_validate_for(socket_options(), protocol()) -> ok | failure().
socket_options_validate_for(Options, Protocol) ->
    Constant = protocol_constant(Protocol),
    built(
        fun() ->
            {Nif, Prefixes} = socket_options_terms(Options),
            case subscriptions_for(Protocol, Prefixes) of
                ok -> result(?NIF:socket_options_validate_for(Nif, Constant));
                Refused -> Refused
            end
        end
    ).

%% Refuses TLS terms that cannot do what they say, for a socket that will
%% `listen` (a certificate and its key needed) or `dial`: an authentication
%% mode with no CA, a certificate without its key, PEM that does not parse
%% ('EINVAL'). A dial and a listen judge the same.
-spec tls_config_validate(tls(), dial | listen) -> ok | failure().
tls_config_validate(Tls, Role) when Role =:= dial; Role =:= listen ->
    built(fun() -> result(?NIF:tls_config_validate(tls_terms(Tls), Role =:= listen)) end);
tls_config_validate(_Tls, Role) ->
    erlang:error(badarg, [Role]).

%% ---- sockets ----

%% A REQ socket: send a request, then receive its reply; resent until
%% answered (`resend_time_ms`).
-spec req_socket_new(handle()) -> {ok, handle()} | failure().
req_socket_new(Context) -> socket_new(req, Context, #{}).
-spec req_socket_new(handle(), socket_options()) -> {ok, handle()} | failure().
req_socket_new(Context, Options) -> socket_new(req, Context, Options).

%% A REP socket: receive a request, then answer it; an answer nobody asked
%% for is 'ESTATE'.
-spec rep_socket_new(handle()) -> {ok, handle()} | failure().
rep_socket_new(Context) -> socket_new(rep, Context, #{}).
-spec rep_socket_new(handle(), socket_options()) -> {ok, handle()} | failure().
rep_socket_new(Context, Options) -> socket_new(rep, Context, Options).

%% A PUSH socket: send only, round-robin over the pullers that can take a
%% message now; with none a send waits, and reports 'ETIMEDOUT' past
%% `send_timeout_ms`.
-spec push_socket_new(handle()) -> {ok, handle()} | failure().
push_socket_new(Context) -> socket_new(push, Context, #{}).
-spec push_socket_new(handle(), socket_options()) -> {ok, handle()} | failure().
push_socket_new(Context, Options) -> socket_new(push, Context, Options).

%% A PULL socket: receive only, fair-queued over its pipes.
-spec pull_socket_new(handle()) -> {ok, handle()} | failure().
pull_socket_new(Context) -> socket_new(pull, Context, #{}).
-spec pull_socket_new(handle(), socket_options()) -> {ok, handle()} | failure().
pull_socket_new(Context, Options) -> socket_new(pull, Context, Options).

%% A PUB socket: send only, a copy to every subscriber, best effort; a send
%% never waits and says what became of the copies.
-spec pub_socket_new(handle()) -> {ok, handle()} | failure().
pub_socket_new(Context) -> socket_new(pub, Context, #{}).
-spec pub_socket_new(handle(), socket_options()) -> {ok, handle()} | failure().
pub_socket_new(Context, Options) -> socket_new(pub, Context, Options).

%% A SUB socket: receive only, and only what matches a subscription
%% (`subscribe` in the options, or sub_socket_subscribe/2); nothing arrives
%% before the first.
-spec sub_socket_new(handle()) -> {ok, handle()} | failure().
sub_socket_new(Context) -> socket_new(sub, Context, #{}).
-spec sub_socket_new(handle(), socket_options()) -> {ok, handle()} | failure().
sub_socket_new(Context, Options) -> socket_new(sub, Context, Options).

%% A PAIR v0 socket: one peer at a time, both ways, no protocol header.
-spec pair0_socket_new(handle()) -> {ok, handle()} | failure().
pair0_socket_new(Context) -> socket_new(pair0, Context, #{}).
-spec pair0_socket_new(handle(), socket_options()) -> {ok, handle()} | failure().
pair0_socket_new(Context, Options) -> socket_new(pair0, Context, Options).

%% A PAIR v1 socket: one peer at a time, a hop count in front of every
%% body; a message past `max_ttl` hops is dropped.
-spec pair1_socket_new(handle()) -> {ok, handle()} | failure().
pair1_socket_new(Context) -> socket_new(pair1, Context, #{}).
-spec pair1_socket_new(handle(), socket_options()) -> {ok, handle()} | failure().
pair1_socket_new(Context, Options) -> socket_new(pair1, Context, Options).

%% A SURVEYOR socket: broadcast a survey, then collect the responses until
%% the deadline (`survey_time_ms` from the send), which ends a receive with
%% 'ETIMEDOUT'.
-spec surveyor_socket_new(handle()) -> {ok, handle()} | failure().
surveyor_socket_new(Context) -> socket_new(surveyor, Context, #{}).
-spec surveyor_socket_new(handle(), socket_options()) -> {ok, handle()} | failure().
surveyor_socket_new(Context, Options) -> socket_new(surveyor, Context, Options).

%% A RESPONDENT socket: receive a survey, then answer it, or do not.
-spec respondent_socket_new(handle()) -> {ok, handle()} | failure().
respondent_socket_new(Context) -> socket_new(respondent, Context, #{}).
-spec respondent_socket_new(handle(), socket_options()) -> {ok, handle()} | failure().
respondent_socket_new(Context, Options) -> socket_new(respondent, Context, Options).

%% A BUS socket: to and from every directly connected peer, one hop, best
%% effort.
-spec bus_socket_new(handle()) -> {ok, handle()} | failure().
bus_socket_new(Context) -> socket_new(bus, Context, #{}).
-spec bus_socket_new(handle(), socket_options()) -> {ok, handle()} | failure().
bus_socket_new(Context, Options) -> socket_new(bus, Context, Options).

%% The options are validated for the protocol here: 'EINVAL' for a value the
%% library refuses, 'ENOTSUP' naming the option a protocol does not have, a
%% subscription on anything but SUB refused before the socket opens, so a
%% refused socket holds no place in the context. 'ENOFILES' at the
%% context's ceiling; a context shut down or dropped is 'Closed'.
socket_new(Protocol, Context, Options) ->
    built(
        fun() ->
            {Nif, Prefixes} = socket_options_terms(Options),
            case subscriptions_for(Protocol, Prefixes) of
                ok ->
                    case ?NIF:socket_new(protocol_constant(Protocol), Context, Nif) of
                        {ok, Socket} = Made -> subscribed(Socket, Prefixes, Made);
                        Failure -> result(Failure)
                    end;
                Refused ->
                    Refused
            end
        end
    ).

subscribed(_Socket, [], Made) ->
    Made;
subscribed(Socket, [Prefix | Rest], Made) ->
    case sub_socket_subscribe(Socket, Prefix) of
        ok ->
            subscribed(Socket, Rest, Made);
        Failure ->
            ?NIF:drop(Socket),
            Failure
    end.

%% NNG_OPT_SUB_SUBSCRIBE is SUB's: a subscription for another protocol is
%% refused by its name, as the library refuses a buffer a protocol lacks.
subscriptions_for(_Protocol, []) ->
    ok;
subscriptions_for(sub, _Prefixes) ->
    ok;
subscriptions_for(Protocol, _Prefixes) ->
    {error, #{
        kind => 'ENOTSUP',
        code => notsup,
        message => iolist_to_binary([
            "NNG_OPT_SUB_SUBSCRIBE is a SUB option and a ",
            atom_to_binary(Protocol),
            " socket has no subscriptions"
        ])
    }}.

%% A raw socket of Protocol (a name of protocols/0 or its constant): the
%% wire with the pattern's state machine absent. A receive returns the
%% message exactly as it arrived, the protocol's header words (a request id,
%% a tag stack, a hop count) at the front of its `body`; a send takes the
%% header words in front of the body or as its `header`. It has no contexts.
-spec raw_socket_open(handle(), protocol() | integer()) -> {ok, handle()} | failure().
raw_socket_open(Context, Protocol) -> raw_socket_open(Context, Protocol, #{}).

-spec raw_socket_open(handle(), protocol() | integer(), socket_options()) ->
    {ok, handle()} | failure().
raw_socket_open(Context, Protocol, Options) ->
    Constant =
        case is_integer(Protocol) of
            true ->
                lists:member(Protocol, maps:values(protocols())) orelse
                    erlang:error(badarg, [Protocol]),
                Protocol;
            false ->
                protocol_constant(Protocol)
        end,
    built(
        fun() ->
            {Nif, Prefixes} = socket_options_terms(Options),
            case subscriptions_for(raw, Prefixes) of
                ok -> result(?NIF:raw_socket_open(Context, Constant, Nif));
                Refused -> Refused
            end
        end
    ).

%% ---- the surface every socket has ----

-spec socket_dial(handle(), iodata(), timeout()) -> {ok, binary()} | failure().
socket_dial(Socket, Url, Timeout) -> socket_dial(Socket, Url, #{}, Timeout).

%% Dials Url and returns once the peer's protocol header arrived, with the
%% URL; the dialler redials it whenever its pipe closes. EndpointOptions
%% (`recv_max_size`, this dialler's own receive limit, 0 for none) configure
%% this dialler only. 'ECONNREFUSED' when nothing listens, 'EPROTO' for a
%% peer that may not pair, 'EPEERAUTH' for a TLS peer that failed
%% verification or a pipe the pipe-event process rejected, 'ENOTSUP' and
%% 'EADDRINVAL' for a URL the library refuses.
-spec socket_dial(handle(), iodata(), endpoint_options(), timeout()) -> {ok, binary()} | failure().
socket_dial(Socket, Url, EndpointOptions, Timeout) ->
    Deadline = deadline(Timeout),
    gated(
        Socket,
        op(
            ?NIF:socket_dial(Socket, Url, endpoint_options(EndpointOptions)),
            fun ?NIF:socket_dial_op_wait/1,
            Deadline
        )
    ).

-spec socket_listen(handle(), iodata(), timeout()) -> {ok, binary()} | failure().
socket_listen(Socket, Url, Timeout) -> socket_listen(Socket, Url, #{}, Timeout).

%% Listens on Url and accepts automatically; returns the endpoint actually
%% bound, the only way to learn the port behind a `:0`. EndpointOptions
%% configure this listener only. 'EADDRINUSE' for an address bound already,
%% 'EINVAL' for a TLS listener whose terms the library refuses.
-spec socket_listen(handle(), iodata(), endpoint_options(), timeout()) -> {ok, binary()} | failure().
socket_listen(Socket, Url, EndpointOptions, Timeout) ->
    Deadline = deadline(Timeout),
    gated(
        Socket,
        op(
            ?NIF:socket_listen(Socket, Url, endpoint_options(EndpointOptions)),
            fun ?NIF:socket_listen_op_wait/1,
            Deadline
        )
    ).

%% NNG_FLAG_NONBLOCK: makes the dialler and returns at once with the URL;
%% the pipe appears whenever the peer does, retried with the reconnect
%% backoff.
-spec socket_dial_nonblocking(handle(), iodata()) -> {ok, binary()} | failure().
socket_dial_nonblocking(Socket, Url) -> result(?NIF:socket_dial_nonblocking(Socket, Url)).

%% The pipes the socket can talk to now.
-spec socket_pipe_count(handle()) -> non_neg_integer() | failure().
socket_pipe_count(Socket) -> result(?NIF:socket_pipe_count(Socket)).

%% What the socket knows of each of its pipes, a snapshot in id order: `id`,
%% `role` (`dial` or `listen`), `peer` (the peer's protocol once its header
%% arrived), `url`, `local_addr` and `remote_addr`; on an ipc:// pipe `uid`
%% and `gid`, what the kernel reported at connect time (what an allow-list
%% authorizes on), and `pid`, an observation never to authorize on; on a
%% tls+tcp:// pipe `tls_verified`, whether the peer presented a certificate
%% that validated, and `tls_common_name` and `tls_alt_names`, for display,
%% not for matching. A value a transport has not is `undefined`. No field is
%% a sender identity: SP has none.
-spec socket_pipe_infos(handle()) -> {ok, [pipe_info()]} | failure().
socket_pipe_infos(Socket) ->
    case ?NIF:socket_pipe_infos(Socket) of
        {ok, Infos} -> {ok, [pipe_info(I) || I <- Infos]};
        Failure -> result(Failure)
    end.

%% The protocol the socket speaks, by its name in protocols/0.
-spec socket_protocol(handle()) -> protocol() | failure().
socket_protocol(Socket) ->
    case ?NIF:socket_protocol(Socket) of
        Constant when is_integer(Constant) -> protocol_name(Constant);
        Failure -> result(Failure)
    end.

%% The options the socket runs under, read back as socket_options_validate/1
%% reads them (without `subscribe`: sub_socket_subscriptions/1 says what a
%% SUB socket holds).
-spec socket_options(handle()) -> {ok, #{atom() => term()}} | failure().
socket_options(Socket) ->
    case ?NIF:socket_options(Socket) of
        {ok, Read} -> {ok, maps:remove(subscribe, read_back(Read, []))};
        Failure -> result(Failure)
    end.

%% nng_close: stops dialling and accepting, closes every pipe and discards
%% what is queued; every wait on the socket then ends with 'ECLOSED'. The
%% handle stays valid until it is dropped.
-spec socket_close(handle()) -> ok | failure().
socket_close(Socket) -> result(?NIF:socket_close(Socket)).

%% Sends one message, whole. REQ, REP, PUSH, PAIR v0 and v1, SURVEYOR and
%% RESPONDENT take a body and wait for room under `send_timeout_ms`
%% ('ETIMEDOUT' past it) and Timeout: `ok` once it is queued; a REQ's
%% request, a SURVEYOR's survey (which starts its deadline), a REP's or a
%% RESPONDENT's answer to what it received last ('ESTATE' when nothing was).
%% PUB and BUS never wait and answer what became of the copies, #{queued,
%% dropped}: they are best effort, and this is the only place the second
%% number exists. A raw socket takes a message() and answers the pipe the
%% protocol chose, {ok, Pipe}.
-spec socket_send(handle(), iodata() | message(), timeout()) ->
    ok | {ok, broadcast()} | {ok, non_neg_integer()} | failure().
socket_send(Socket, Message, Timeout) when is_map(Message) ->
    Deadline = deadline(Timeout),
    {Header, Body} = message(Message),
    op(?NIF:raw_socket_send(Socket, Header, Body), fun ?NIF:socket_send_op_wait/1, Deadline);
socket_send(Socket, Body, Timeout) ->
    Deadline = deadline(Timeout),
    case ?NIF:socket_send(Socket, Body) of
        {ok, _Op} = Started ->
            op(Started, fun ?NIF:socket_send_op_wait/1, Deadline);
        {sent, Broadcast} ->
            {ok, Broadcast};
        Failure ->
            result(Failure)
    end.

%% Queues the body if a peer can take it now, 'ETIMEDOUT' when none can
%% (NNG's answer to a non-blocking send with no eligible peer): PUSH, PAIR v0
%% and PAIR v1. Python's send_nowait; PUB's and BUS's socket_send/3 never
%% waits.
-spec socket_try_send(handle(), iodata()) -> ok | failure().
socket_try_send(Socket, Body) -> result(?NIF:socket_try_send(Socket, Body)).

%% Receives the next message body, whole: REQ (the reply; 'ESTATE' with no
%% request outstanding), REP, PULL, SUB, PAIR v0 and v1, SURVEYOR (the next
%% response; 'ETIMEDOUT' once the survey's deadline passed, 'ESTATE' with
%% no survey), RESPONDENT and BUS. Bounded by `recv_timeout_ms` ('ETIMEDOUT',
%% code `timedout`) and by Timeout ('ETIMEDOUT', code `again`), which loses
%% nothing. A raw socket answers {ok, {Pipe, Message}}.
-spec socket_recv(handle(), timeout()) ->
    {ok, binary()} | {ok, {non_neg_integer(), #{header := binary(), body := binary()}}} | failure().
socket_recv(Socket, Timeout) ->
    Deadline = deadline(Timeout),
    result(weida_core:wait(?NIF, Socket, fun() -> ?NIF:socket_recv(Socket) end, Deadline)).

%% The message if one is queued, else 'EAGAIN' (NNG's own word, code
%% `would_block`): PULL, SUB, PAIR v0 and BUS, Python's recv_nowait.
-spec socket_recv_nowait(handle()) -> {ok, binary()} | failure().
socket_recv_nowait(Socket) ->
    case socket_protocol(Socket) of
        Protocol when Protocol =:= pull; Protocol =:= sub; Protocol =:= pair0; Protocol =:= bus ->
            case ?NIF:socket_recv(Socket) of
                again -> would_block();
                Taken -> result(Taken)
            end;
        {error, _} = Failure ->
            Failure;
        _Other ->
            erlang:error(badarg, [Socket])
    end.

%% A context of its own on a REQ, REP, SURVEYOR or RESPONDENT socket
%% (`nng_ctx_open`): one transaction (a request, a received request, a
%% survey with its own deadline), so several run at once over one socket.
-spec socket_context(handle()) -> {ok, handle()} | failure().
socket_context(Socket) -> result(?NIF:socket_context(Socket, false)).

%% The context the socket's own send and receive use, as a handle of its
%% own sharing that transaction.
-spec socket_implicit_context(handle()) -> {ok, handle()} | failure().
socket_implicit_context(Socket) -> result(?NIF:socket_context(Socket, true)).

%% The requests (REP) or surveys (RESPONDENT) the socket received and had
%% to discard.
-spec socket_dropped(handle()) -> non_neg_integer() | failure().
socket_dropped(Socket) -> result(?NIF:socket_dropped(Socket)).

%% ---- what one socket type adds ----

%% NNG_OPT_REQ_RESENDTIME in force, in microseconds.
-spec req_socket_resend_time_us(handle()) -> non_neg_integer() | failure().
req_socket_resend_time_us(Socket) -> result(?NIF:req_socket_resend_time_us(Socket)).

%% NNG_OPT_SURVEYOR_SURVEYTIME in force, in microseconds.
-spec surveyor_socket_survey_time_us(handle()) -> non_neg_integer() | failure().
surveyor_socket_survey_time_us(Socket) -> result(?NIF:surveyor_socket_survey_time_us(Socket)).

%% The responses discarded because their survey's deadline had passed.
-spec surveyor_socket_discarded_late(handle()) -> non_neg_integer() | failure().
surveyor_socket_discarded_late(Socket) -> result(?NIF:surveyor_socket_discarded_late(Socket)).

%% The messages dropped for having travelled more than `max_ttl` hops.
-spec pair1_socket_dropped_over_ttl(handle()) -> non_neg_integer() | failure().
pair1_socket_dropped_over_ttl(Socket) -> result(?NIF:pair1_socket_dropped_over_ttl(Socket)).

%% NNG_OPT_MAXTTL in force.
-spec pair1_socket_max_ttl(handle()) -> non_neg_integer() | failure().
pair1_socket_max_ttl(Socket) -> result(?NIF:pair1_socket_max_ttl(Socket)).

%% Subscribes to a byte prefix; <<>> admits everything. The match happens
%% here, at the receiver, which is where SP puts it: a publisher sends every
%% publication to every subscriber.
-spec sub_socket_subscribe(handle(), binary()) -> ok | failure().
sub_socket_subscribe(Socket, Prefix) when is_binary(Prefix) ->
    result(?NIF:sub_socket_subscribe(Socket, Prefix));
sub_socket_subscribe(_Socket, Prefix) ->
    erlang:error(badarg, [Prefix]).

%% Cancels one subscription; 'ENOENT' for a prefix the socket does not
%% hold.
-spec sub_socket_unsubscribe(handle(), binary()) -> ok | failure().
sub_socket_unsubscribe(Socket, Prefix) when is_binary(Prefix) ->
    result(?NIF:sub_socket_unsubscribe(Socket, Prefix));
sub_socket_unsubscribe(_Socket, Prefix) ->
    erlang:error(badarg, [Prefix]).

%% Every prefix the socket holds, in the order they were added.
-spec sub_socket_subscriptions(handle()) -> {ok, [binary()]} | failure().
sub_socket_subscriptions(Socket) -> result(?NIF:sub_socket_subscriptions(Socket)).

%% The publications the socket was sent and threw away: no subscription
%% matched, or its queue was full.
-spec sub_socket_discarded(handle()) -> non_neg_integer() | failure().
sub_socket_discarded(Socket) -> result(?NIF:sub_socket_discarded(Socket)).

%% ---- contexts ----

%% The context's number within its socket (`nng_ctx_id`).
-spec ctx_id(handle()) -> non_neg_integer() | failure().
ctx_id(Context) -> result(?NIF:ctx_id(Context)).

%% Sends on the context, as socket_send/3 does on its socket: a REQ
%% context's request (a second one cancels interest in the first reply), a
%% REP or RESPONDENT context's answer ('ESTATE' when it received nothing),
%% a SURVEYOR context's survey, which starts this context's own deadline.
-spec ctx_send(handle(), iodata(), timeout()) -> ok | failure().
ctx_send(Context, Body, Timeout) ->
    Deadline = deadline(Timeout),
    case ?NIF:ctx_send(Context, Body) of
        {ok, _Op} = Started -> op(Started, fun ?NIF:ctx_send_op_wait/1, Deadline);
        Failure -> result(Failure)
    end.

%% Receives on the context, as socket_recv/2 does on its socket. Two
%% processes receiving on one context handle take turns.
-spec ctx_recv(handle(), timeout()) -> {ok, binary()} | failure().
ctx_recv(Context, Timeout) ->
    Deadline = deadline(Timeout),
    result(weida_core:wait(?NIF, Context, fun() -> ?NIF:ctx_recv(Context) end, Deadline)).

%% ---- the raw socket ----

%% Sends Message to the pipe Pipe, which is how a reverse route is followed;
%% 'ECLOSED' when the pipe is gone.
-spec raw_socket_send_to(handle(), non_neg_integer(), message(), timeout()) -> ok | failure().
raw_socket_send_to(Socket, Pipe, Message, Timeout) ->
    Deadline = deadline(Timeout),
    {Header, Body} = message(Message),
    op(
        ?NIF:raw_socket_send_to(Socket, pipe_id(Pipe), Header, Body),
        fun ?NIF:raw_socket_send_to_op_wait/1,
        Deadline
    ).

%% Offers Message to every pipe (a raw PUB, BUS or SURVEYOR send) and
%% answers what became of the copies; never waits.
-spec raw_socket_send_to_all(handle(), message()) -> {ok, broadcast()} | failure().
raw_socket_send_to_all(Socket, Message) ->
    {Header, Body} = message(Message),
    result(?NIF:raw_socket_send_to_all(Socket, false, 0, Header, Body)).

%% raw_socket_send_to_all/2 to every pipe but Pipe, which is what a
%% forwarder wants for a message it just received on it.
-spec raw_socket_send_to_all_excluding(handle(), non_neg_integer(), message()) ->
    {ok, broadcast()} | failure().
raw_socket_send_to_all_excluding(Socket, Pipe, Message) ->
    {Header, Body} = message(Message),
    result(?NIF:raw_socket_send_to_all(Socket, true, pipe_id(Pipe), Header, Body)).

%% nng_device: forwards between two raw sockets, in both directions, until
%% either is closed, and returns what it did: #{forwarded, dropped}. It
%% keeps the tag stack, bounds the PAIR v1 hop count and excludes a BUS's
%% ingress pipe. 'ENOTSUP' when the protocols do not pair. A Timeout that
%% passes (or the waiting process exiting) stops it.
-spec device(handle(), handle(), timeout()) ->
    {ok, #{forwarded := non_neg_integer(), dropped := non_neg_integer()}} | failure().
device(First, Second, Timeout) ->
    Deadline = deadline(Timeout),
    op(?NIF:device(First, Second), fun ?NIF:device_op_wait/1, Deadline).

%% ---- pipe events ----

%% socket_pipe_events/3 with the question's bound the handshake timeout's
%% default, 10 s.
-spec socket_pipe_events(handle(), pid() | atom()) -> {ok, handle()} | failure().
socket_pipe_events(Socket, To) ->
    socket_pipe_events(Socket, To, ?WEIDA_NNG_DEFAULT_HANDSHAKE_TIMEOUT_MS).

%% Installs a pipe-event queue on Socket whose events To (a pid or a
%% registered name) receives (pipe events, above), and returns the queue.
%% BoundMs is how long an unanswered `add_pre` question waits before the
%% library rejects its pipe. 'ESTATE' where the socket has a queue already:
%% socket_pipe_events_close/1 it first.
-spec socket_pipe_events(handle(), pid() | atom(), non_neg_integer()) -> {ok, handle()} | failure().
socket_pipe_events(Socket, To, BoundMs) when is_integer(BoundMs), BoundMs >= 0 ->
    Pid = process(To),
    case gate(Socket) of
        {ok, _Queue} ->
            {error, #{
                kind => 'ESTATE',
                code => state,
                message => <<"this socket has a pipe-event queue already: close it first">>
            }};
        none ->
            case ?NIF:pipe_queue_new(BoundMs) of
                {ok, Queue} ->
                    case ?NIF:socket_notify(Socket, Queue) of
                        ok ->
                            % The queue lives with the socket: a dropped or
                            % collected socket ends it and its serving.
                            ok = ?NIF:attach(Socket, Queue),
                            ok = weida_core:serve(
                                ?NIF, Queue, fun() -> pipe_event(Queue) end, Pid, ?TAG, refusal(Queue)
                            ),
                            {ok, Queue};
                        Failure ->
                            ?NIF:drop(Queue),
                            result(Failure)
                    end;
                Failure ->
                    result(Failure)
            end;
        {error, _} = Failure ->
            Failure
    end;
socket_pipe_events(_Socket, _To, BoundMs) ->
    erlang:error(badarg, [BoundMs]).

%% Removes the socket's pipe-event gate, then drops its queue (a queue
%% dropped while installed would reject every new pipe): the process
%% serving it receives the end. Nothing to close is `ok`.
-spec socket_pipe_events_close(handle()) -> ok | failure().
socket_pipe_events_close(Socket) ->
    case gate(Socket) of
        {ok, Queue} ->
            case ?NIF:socket_notify(Socket, undefined) of
                ok ->
                    _ = ?NIF:attach(Socket, []),
                    ?NIF:drop(Queue);
                Failure ->
                    result(Failure)
            end;
        none ->
            ok;
        {error, _} = Failure ->
            Failure
    end.

%% The told events (`add_post`, `rem_post`) the queue did not hold because
%% WEIDA_NNG_PIPE_QUEUE_CAPACITY of them were unread.
-spec pipe_queue_dropped(handle()) -> non_neg_integer() | failure().
pipe_queue_dropped(Queue) -> result(?NIF:pipe_queue_dropped(Queue)).

%% The bound of every `add_pre` question asked from now on.
-spec pipe_queue_set_bound_ms(handle(), non_neg_integer()) -> ok | failure().
pipe_queue_set_bound_ms(Queue, BoundMs) when is_integer(BoundMs), BoundMs >= 0 ->
    result(?NIF:pipe_queue_set_bound_ms(Queue, BoundMs));
pipe_queue_set_bound_ms(_Queue, BoundMs) ->
    erlang:error(badarg, [BoundMs]).

%% Lets the pipe of an `add_pre` event into the socket. 'Closed' where the
%% event was answered already, asks no question, or its bound expired.
-spec pipe_event_accept(pipe_event() | handle()) -> ok | failure().
pipe_event_accept(Event) ->
    case question(Event) of
        none -> no_question();
        E -> result(?NIF:pipe_event_accept(E))
    end.

-spec pipe_event_reject(pipe_event() | handle()) -> ok | failure().
pipe_event_reject(Event) -> pipe_event_reject(Event, undefined).

%% Rejects the pipe of an `add_pre` event: the connection is closed and the
%% peer told nothing (SP has no way to say more); Cause (`undefined` for
%% none) becomes the text of the 'EPEERAUTH' the failing dial reports.
%% 'Closed' as for pipe_event_accept/1.
-spec pipe_event_reject(pipe_event() | handle(), iodata() | undefined) -> ok | failure().
pipe_event_reject(Event, Cause) ->
    case question(Event) of
        none -> no_question();
        E -> result(?NIF:pipe_event_reject(E, Cause))
    end.

%% Whether the event needs no more answer: told, or answered.
-spec pipe_event_answered(pipe_event() | handle()) -> boolean().
pipe_event_answered(Event) ->
    case question(Event) of
        none -> true;
        E -> not is_integer(?NIF:pipe_event_kind(E))
    end.

question(#{event := E}) -> E;
question(#{kind := _}) -> none;
question(E) when is_reference(E) -> E;
question(Other) -> erlang:error(badarg, [Other]).

no_question() ->
    {error, #{
        kind => 'Closed',
        code => closed,
        message => <<"the event asks no question: only add_pre is answered">>
    }}.

%% The queue installed on Socket: {ok, Queue}, none, or 'Closed' for a
%% dropped socket.
gate(Socket) ->
    case ?NIF:socket_pipe_count(Socket) of
        N when is_integer(N) ->
            case ?NIF:attached(Socket) of
                {ok, Queue} when is_reference(Queue) -> {ok, Queue};
                _ -> none
            end;
        Failure ->
            result(Failure)
    end.

%% The next event of Queue, as the serving process sends it.
pipe_event(Queue) ->
    case ?NIF:pipe_queue_recv(Queue) of
        again -> again;
        {ok, #{pipe := Info} = Event} -> {ok, Event#{pipe := pipe_info(Info)}};
        Failure -> result(Failure)
    end.

%% How the serving process answers a question its process can no longer:
%% it rejects the pipe, naming the exit reason.
refusal(Queue) ->
    fun
        (#{event := E}) ->
            Cause =
                case weida_core:cause(?NIF, Queue) of
                    {ok, Reason} -> io_lib:format("the pipe-event process exited: ~0p", [Reason]);
                    none -> "the pipe-event process exited"
                end,
            _ = ?NIF:pipe_event_reject(E, unicode:characters_to_binary(Cause)),
            ok;
        (_Told) ->
            ok
    end.

%% A dial's or a listen's failure, with the exit reason of the pipe-event
%% process whose exit rejected its pipe.
gated(Socket, {error, #{kind := 'EPEERAUTH'} = Error}) ->
    case gate(Socket) of
        {ok, Queue} ->
            case weida_core:cause(?NIF, Queue) of
                {ok, Reason} -> {error, Error#{cause => Reason}};
                none -> {error, Error}
            end;
        _ ->
            {error, Error}
    end;
gated(_Socket, Result) ->
    Result.

process(Name) when is_atom(Name), Name =/= undefined ->
    case whereis(Name) of
        undefined -> erlang:error(badarg, [Name]);
        Pid -> Pid
    end;
process(Pid) when is_pid(Pid) ->
    Pid;
process(Other) ->
    erlang:error(badarg, [Other]).

%% ---- values: checked and normalized for the NIF ----

%% {NifOptions, Prefixes}: the options the library takes, normalized, and
%% the subscription prefixes, which are SUB's own calls.
-spec socket_options_terms(socket_options()) -> {#{atom() => term()}, [binary()]}.
socket_options_terms(Options) when is_map(Options) ->
    maps:fold(
        fun
            (_Key, undefined, Acc) ->
                Acc;
            (subscribe, Prefixes, {Nif, _}) ->
                {Nif, prefixes(Prefixes)};
            (tls, Tls, {Nif, Prefixes}) ->
                {Nif#{tls => tls_terms(Tls)}, Prefixes};
            (sub_prefer_new, Flag, {Nif, Prefixes}) when is_boolean(Flag) ->
                {Nif#{sub_prefer_new => Flag}, Prefixes};
            (Key, N, {Nif, Prefixes}) when is_integer(N), N >= 0 ->
                (lists:member(Key, ?COUNT_KEYS) orelse lists:member(Key, ?MS_KEYS)) orelse
                    erlang:error(badarg, [{Key, N}]),
                {Nif#{Key => N}, Prefixes};
            (Key, Value, _Acc) ->
                erlang:error(badarg, [{Key, Value}])
        end,
        {#{}, []},
        Options
    );
socket_options_terms(Options) ->
    erlang:error(badarg, [Options]).

prefixes(Prefix) when is_binary(Prefix) ->
    [Prefix];
prefixes(Prefixes) when is_list(Prefixes) ->
    lists:all(fun is_binary/1, Prefixes) orelse erlang:error(badarg, [Prefixes]),
    Prefixes;
prefixes(Other) ->
    erlang:error(badarg, [Other]).

%% The TLS map as the NIF takes it: `ca` one PEM text (weida_core_tls's
%% anchors, a file read now, so a missing one fails where the options are
%% used), `cert` and `key` the identity's PEM, `server_name`, `auth_mode` the
%% library's constant.
tls_terms(Tls) when is_map(Tls) ->
    maps:fold(
        fun
            (_Key, undefined, Acc) ->
                Acc;
            (ca, Anchors, Acc) ->
                Acc#{ca => iolist_to_binary([pem_text(A) || A <- weida_core_tls:anchors(Anchors)])};
            (identity, Identity, Acc) ->
                {Chain, Key} = weida_core_tls:identity(Identity),
                Acc#{cert => iolist_to_binary(Chain), key => iolist_to_binary(Key)};
            (server_name, Name, Acc) ->
                Acc#{server_name => Name};
            (auth_mode, Mode, Acc) when Mode =:= none; Mode =:= optional; Mode =:= required ->
                Acc#{auth_mode => constant(<<"TLS_AUTH_MODE_", (string:uppercase(atom_to_binary(Mode)))/binary>>)};
            (Key, Value, _Acc) ->
                erlang:error(badarg, [{Key, Value}])
        end,
        #{},
        Tls
    );
tls_terms(Other) ->
    erlang:error(badarg, [Other]).

%% One anchor's PEM, ending in a line break so the next one starts a line.
pem_text({pem, Pem}) ->
    with_newline(iolist_to_binary(Pem));
pem_text({path, Path}) ->
    case file:read_file(Path) of
        {ok, Pem} -> with_newline(Pem);
        {error, Reason} -> throw({weida_nng_failure, file_failure(Path, Reason)})
    end.

with_newline(<<>>) -> <<>>;
with_newline(Pem) ->
    case binary:last(Pem) of
        $\n -> Pem;
        _ -> <<Pem/binary, "\n">>
    end.

%% A file the caller named that could not be read, as NNG names the failure.
file_failure(Path, Reason) ->
    {Kind, Code} =
        case Reason of
            enoent -> {'ENOENT', noent};
            eacces -> {'EPERM', perm};
            _ -> {'ESYSERR', syserr}
        end,
    {error, #{
        kind => Kind,
        code => Code,
        message => iolist_to_binary([Path, ": ", file:format_error(Reason)])
    }}.

%% Runs Build, which may throw a failure found while the terms were built.
built(Build) ->
    try
        Build()
    catch
        throw:{weida_nng_failure, Failure} -> Failure
    end.

endpoint_options(Options) -> known_counts(Options, [recv_max_size]).

%% A map whose keys are among Known with non-negative integer values,
%% without its `undefined` values.
known_counts(Map, Known) when is_map(Map) ->
    maps:filter(
        fun
            (_Key, undefined) ->
                false;
            (Key, N) when is_integer(N), N >= 0 ->
                lists:member(Key, Known) orelse erlang:error(badarg, [{Key, N}]);
            (Key, Value) ->
                erlang:error(badarg, [{Key, Value}])
        end,
        Map
    );
known_counts(Other, _Known) ->
    erlang:error(badarg, [Other]).

%% A raw message: {Header, Body}, each <<>> where the map has none.
message(Message) when is_map(Message) ->
    maps:foreach(
        fun
            (Key, _) when Key =:= header; Key =:= body -> ok;
            (Key, Value) -> erlang:error(badarg, [{Key, Value}])
        end,
        Message
    ),
    {maps:get(header, Message, <<>>), maps:get(body, Message, <<>>)};
message(Other) ->
    erlang:error(badarg, [Other]).

pipe_id(Pipe) when is_integer(Pipe), Pipe >= 0, Pipe =< 16#FFFFFFFF -> Pipe;
pipe_id(Other) -> erlang:error(badarg, [Other]).

%% What the NIF read of options, as the caller reads it.
read_back(#{tls := Tls} = Read, Prefixes) ->
    Read#{
        tls =>
            case Tls of
                undefined -> undefined;
                #{auth_mode := Mode} -> Tls#{auth_mode := auth_mode_name(Mode)}
            end,
        subscribe => Prefixes
    }.

auth_mode_name(Mode) ->
    case [M || M <- [none, optional, required], constant(auth_mode_constant(M)) =:= Mode] of
        [Name] -> Name;
        [] -> Mode
    end.

auth_mode_constant(Mode) ->
    <<"TLS_AUTH_MODE_", (string:uppercase(atom_to_binary(Mode)))/binary>>.

pipe_info(#{peer := Peer} = Info) when is_integer(Peer) ->
    Info#{peer := protocol_name(Peer)};
pipe_info(Info) ->
    Info.

protocol_constant(Protocol) ->
    case protocols() of
        #{Protocol := Constant} -> Constant;
        #{} -> erlang:error(badarg, [Protocol])
    end.

protocol_name(Constant) ->
    case maps:get(names, tables()) of
        #{Constant := Name} -> Name;
        #{} -> Constant
    end.

%% ---- errors and waiting ----

%% A NIF's or a wait's outcome with its failure classified, once: a failure
%% classified already is left as it is.
result({error, timeout}) ->
    {error, failure(#{code => again, message => ?NIF:strerror(again)})};
result({error, #{kind := _}} = Classified) ->
    Classified;
result({error, #{code := _} = Raw}) ->
    {error, failure(Raw)};
result(Other) ->
    Other.

%% NNG's own EAGAIN, for a non-blocking receive with nothing to take.
would_block() ->
    {error, #{
        kind => 'EAGAIN',
        code => would_block,
        message => <<"the operation would block">>,
        condition => <<"NNG_EAGAIN">>
    }}.

%% The error map of a failure the NIF recorded (`code`, `message`, and the
%% record's `condition`): its `kind`, the Python package's
%% _errors.class_of, and its message without the condition in front, which
%% is Python's `cause`.
-spec failure(#{code := atom() | integer(), message := binary(), atom() => term()}) -> error().
failure(#{code := Code, message := Message} = Raw) ->
    Stripped =
        case Raw of
            #{condition := Condition} ->
                Size = byte_size(Condition),
                case Message of
                    <<Condition:Size/binary, ": ", Rest/binary>> -> Rest;
                    _ -> Message
                end;
            #{} ->
                Message
        end,
    Raw#{kind => kind(Code), message => Stripped}.

kind(state) -> 'ESTATE';
kind(timedout) -> 'ETIMEDOUT';
kind(object_closed) -> 'ECLOSED';
kind(msgsize) -> 'EMSGSIZE';
kind(connrefused) -> 'ECONNREFUSED';
kind(connaborted) -> 'ECONNABORTED';
kind(connreset) -> 'ECONNRESET';
kind(unreachable) -> 'EUNREACHABLE';
kind(addrinuse) -> 'EADDRINUSE';
kind(addrinval) -> 'EADDRINVAL';
kind(notsup) -> 'ENOTSUP';
kind(invalid_value) -> 'EINVAL';
kind(would_block) -> 'EAGAIN';
kind(proto) -> 'EPROTO';
kind(peerauth) -> 'EPEERAUTH';
kind(perm) -> 'EPERM';
kind(noent) -> 'ENOENT';
kind(readonly) -> 'EREADONLY';
kind(writeonly) -> 'EWRITEONLY';
kind(canceled) -> 'ECANCELED';
kind(interrupted) -> 'EINTR';
kind(nofiles) -> 'ENOFILES';
kind(syserr) -> 'ESYSERR';
% The caller's own wait giving up is what ETIMEDOUT means to the caller of
% a receive with a deadline.
kind(again) -> 'ETIMEDOUT';
kind(intr) -> 'EINTR';
kind(inval) -> 'InvalidArgument';
kind(closed) -> 'Closed';
kind(panic) -> 'Panic';
kind(_Unknown) -> 'NngError'.

%% The tables read from the library once: its constants, the protocols by
%% this package's names (checked against the library's table, so a protocol
%% the library adds fails here rather than being unreachable), and the
%% option rows.
tables() ->
    case persistent_term:get({?MODULE, tables}, undefined) of
        undefined ->
            Constants = maps:from_list(?NIF:constants()),
            Protocols = maps:from_list([
                {Name, maps:get(<<"WEIDA_NNG_PROTOCOL_", (string:uppercase(atom_to_binary(Name)))/binary>>, Constants)}
             || Name <- [pair0, pair1, pub, sub, req, rep, push, pull, surveyor, respondent, bus]
            ]),
            lists:sort(?NIF:protocols()) =:= lists:sort(maps:values(Protocols)) orelse
                erlang:error({weida_nng, {protocols, ?NIF:protocols()}}),
            Tables = #{
                constants => Constants,
                protocols => Protocols,
                names => maps:from_list([{C, N} || {N, C} <- maps:to_list(Protocols)]),
                options => [option_row(I) || I <- lists:seq(0, ?NIF:option_count() - 1)]
            },
            persistent_term:put({?MODULE, tables}, Tables),
            Tables;
        Tables ->
            Tables
    end.

option_row(I) ->
    Row = ?NIF:option_row(I),
    Row#{
        refusal :=
            case maps:get(refusal, Row) of
                undefined -> undefined;
                Refused -> maps:get(message, element(2, result(Refused)))
            end
    }.

op(Started, Wait, Deadline) ->
    result(weida_core:op(?NIF, Started, Wait, Deadline)).

deadline(Timeout) when Timeout =:= infinity; is_integer(Timeout), Timeout >= 0 ->
    weida_core:deadline(Timeout);
deadline(Timeout) ->
    erlang:error(badarg, [Timeout]).
