%% Core NATS for Erlang and Elixir (docs/libraries/nats-beam.md): the Core
%% NATS client of weida over its C ABI libweida_nats, one function per
%% function of the C ABI it maps (docs/c/nats.md), named like it without
%% the `weida_nats_` prefix, beside connect/4 and connect_sharing/5, the
%% Python package's way in. From Elixir it is `:weida_nats`.
%%
%% A handle (a context, a connection, a subscription, a refusals reader, a
%% nonce request) is an opaque term. drop/1 releases it at once; one that is
%% never dropped is released when the garbage collector frees its last term.
%% A dropped handle answers every call with the `closed` error. The values a
%% caller builds are maps (the connection options with their TLS terms, the
%% optional parts of a publish), checked here and built by the C call that
%% needs them; the values a caller reads are maps copied out of the library
%% when they arrive (a message, the server's INFO, a state, a refusal).
%% Payloads, subjects as received and header names and values are binaries;
%% durations are whole milliseconds, each named so.
%%
%% Every waiting function takes a trailing Timeout (milliseconds or
%% `infinity`; 0 tries once and does not wait). No call blocks a scheduler:
%% the NIF only ever tries, and the calling process waits in a `receive` for
%% the handle's readiness descriptor (weida_core). An operation (a connect, a
%% publish, a subscribe, a request, ...) is started once and dropped on every
%% return path, which cancels it when it did not finish (R3b). A receive that
%% times out loses nothing. A request's window is an argument of its own,
%% another number than the Timeout of the wait.
%%
%% Every failure is {error, Error}: Error is a map with `kind`, the name of
%% the Python package's exception class for it as an atom ('NoResponders',
%% 'RequestTimeout', 'InvalidSubject', 'Configuration', ...; 'NatsError' for
%% a code this package does not know), `code`, the R9 code as a snake_case
%% atom (`no_responders`, `closed`, `again` for a wait that gave up, ...; an
%% integer for a code this package does not know), `message`, the library's
%% text, and where they apply `condition`, the rule or step that failed (a
%% subject's broken rule, the server's -ERR sentence, the handshake step that
%% was waiting), `max`, the bound that was exceeded, `os_code`, the OS error
%% of an 'Io' failure, and `cause`, the exit reason of a signer process that
%% ended (signers, below). A value this client will not send (an unknown
%% option, a number out of its range: a negative duration, a count beyond its
%% C type, a port above 65535) is the 'Configuration' failure naming it, as
%% the Python package raises it; a term of the wrong type (a string for a
%% number, a NUL in a string) is an error of class `error`: `badarg`.
%%
%% Signers: the options `signer` (with `jwt`) and `nkey_signer` take a
%% process (a pid or a registered name), which receives the server's nonce
%% request of the connect as the message {weida_nats_nonce, Queue, {ok,
%% Request}} while the connect is awaited, reads the nonce with
%% nonce_request_nonce/1 and answers with nonce_request_answer/2 (a JWT's
%% signature) or nonce_request_answer/3 (an NKey's signature and public key),
%% or refuses with nonce_request_refuse/1. Once the connect finished, it
%% receives {weida_nats_nonce, Queue, {error, Closed}}. A signer that exits
%% refuses: the connect fails with 'Signature', whose `cause` is its exit
%% reason.
-module(weida_nats).

-export([
    version/0,
    library_path/0,
    strerror/1,
    constants/0,
    constant/1,
    inbox_prefix/0,
    drop/1,
    context_owned/1,
    context_current/0,
    connect/4,
    connect_sharing/5,
    connection_connect/5,
    connection_options_validate/1,
    connection_options_credentials_kind/1,
    connection_info/1,
    connection_state/1,
    connection_refusals/1,
    connection_max_payload/1,
    connection_headers_supported/1,
    connection_is_lame_duck/1,
    connection_publish/4,
    connection_publish_with/4,
    connection_subscribe/3,
    connection_subscribe_with_queue_group/4,
    connection_request/5,
    connection_request_many/6,
    connection_flush/2,
    connection_close/2,
    connection_lame_duck_notice/2,
    connection_closed/2,
    subscription_next/2,
    subscription_unsubscribe/2,
    subscription_unsubscribe_after/3,
    subscription_sid/1,
    subscription_subject/1,
    subscription_queue_group/1,
    subscription_dropped/1,
    subscription_refusal/1,
    subscription_deliver/2,
    subscription_stop/1,
    refusals_next/2,
    refusals_lost/1,
    refusals_deliver/2,
    refusals_stop/1,
    nonce_request_nonce/1,
    nonce_request_answer/2,
    nonce_request_answer/3,
    nonce_request_refuse/1,
    subject_matches/2,
    check_publish_subject/1,
    check_subscribe_subject/1,
    check_queue_group/1
]).

-ifdef(TEST).
%% The classification of a failure and the header block of a publish, for
%% the unit tests.
-export([failure/1, publish_block/1]).
-endif.

-export_type([
    handle/0,
    error/0,
    failure/0,
    options/0,
    publish/0,
    headers/0,
    message/0,
    info/0,
    state/0,
    refusal/0
]).

-define(NIF, weida_nats_nif).

%% How long a nonce request waits for its answer before the library refuses
%% it (the Python package's BOUND_MS); the connect itself is bounded by its
%% handshake_timeout_ms first.
-define(BOUND_MS, 30000).

%% The largest queue length handed to the library (subscription_queue,
%% outgoing_queue, request_many's MaxReplies): a bounded channel holds at
%% most usize::MAX >> 3 (the Python package's MAX_QUEUE).
-define(MAX_QUEUE, (1 bsl 61) - 1).
-define(U32, 16#FFFFFFFF).
-define(U64, 16#FFFFFFFFFFFFFFFF).

%% The 26 options that are a setter of the C options, by how their value
%% is read; with the six credential keys, the Python package's 32 keywords.
-define(SETTERS, #{
    name => text,
    verbose => flag,
    pedantic => flag,
    headers => flag,
    no_responders => flag,
    echo => flag,
    require_tls => flag,
    tls_server_name => text,
    ping_interval_ms => u64,
    max_pings_out => u32,
    inbox_prefix => text,
    max_subscriptions => u64,
    max_pending_requests => u64,
    subscription_queue => queue,
    max_queued_bytes => u64,
    outgoing_queue => queue,
    refusal_queue => u64,
    max_connect_urls => u32,
    max_header_entries => u32,
    max_control_line => u64,
    max_inbound_control_line => u64,
    max_info_line => u64,
    max_inbound_payload => u64,
    handshake_timeout_ms => u64,
    write_timeout_ms => u64,
    max_resolved_addresses => u64
}).
-define(CREDENTIALS, [token, user, password, jwt, signer, nkey_signer]).

-type handle() :: reference().
-type error() :: #{
    kind := atom(),
    code := atom() | integer(),
    message := binary(),
    condition => binary(),
    max => non_neg_integer(),
    os_code => integer(),
    cause => term()
}.
-type failure() :: {error, error()}.
-type signer() :: pid() | atom().
-type options() :: #{
    name => iodata(),
    verbose => boolean(),
    pedantic => boolean(),
    headers => boolean(),
    no_responders => boolean(),
    echo => boolean(),
    require_tls => boolean(),
    tls_server_name => iodata(),
    ping_interval_ms => non_neg_integer(),
    max_pings_out => non_neg_integer(),
    inbox_prefix => iodata(),
    max_subscriptions => non_neg_integer(),
    max_pending_requests => non_neg_integer(),
    subscription_queue => non_neg_integer(),
    max_queued_bytes => non_neg_integer(),
    outgoing_queue => non_neg_integer(),
    refusal_queue => non_neg_integer(),
    max_connect_urls => non_neg_integer(),
    max_header_entries => non_neg_integer(),
    max_control_line => non_neg_integer(),
    max_inbound_control_line => non_neg_integer(),
    max_info_line => non_neg_integer(),
    max_inbound_payload => non_neg_integer(),
    handshake_timeout_ms => non_neg_integer(),
    write_timeout_ms => non_neg_integer(),
    max_resolved_addresses => non_neg_integer(),
    token => iodata(),
    user => iodata(),
    password => iodata(),
    jwt => iodata(),
    signer => signer(),
    nkey_signer => signer(),
    tls => #{atom() => term()},
    worker_threads => non_neg_integer()
}.
-type headers() :: [{iodata(), iodata()}] | #{iodata() => iodata()}.
-type publish() :: #{
    reply_to => iodata(),
    headers => headers(),
    status => non_neg_integer(),
    description => iodata(),
    payload => iodata()
}.
-type message() :: #{
    subject := binary(),
    sid := non_neg_integer(),
    reply_to := binary() | undefined,
    payload := binary(),
    headers := [{binary(), binary()}] | undefined,
    status := non_neg_integer() | undefined,
    description := binary() | undefined,
    is_no_responders := boolean()
}.
-type info() :: #{
    server_id := binary() | undefined,
    server_name := binary() | undefined,
    version := binary() | undefined,
    proto := non_neg_integer(),
    host := binary() | undefined,
    port := non_neg_integer() | undefined,
    max_payload := non_neg_integer(),
    headers := boolean(),
    auth_required := boolean(),
    tls_required := boolean(),
    tls_available := boolean(),
    tls_verify := boolean(),
    nonce := binary() | undefined,
    connect_urls := [binary()],
    lame_duck := boolean()
}.
-type state() :: #{name := connected | closed | failed, why := binary() | undefined, is_usable := boolean()}.
-type refusal() :: #{
    kind := permission_violation | invalid_subject | subscription_limit | unknown,
    subject := binary() | undefined,
    reason := binary()
}.

%% ---- the library ----

%% The library's version, e.g. <<"0.1.0-alpha.18-dev">>.
-spec version() -> binary().
version() -> ?NIF:version().

%% The file of the C library the NIF opened: weida_native_full's
%% libweida_full when that application is present at weida_nats's version,
%% else weida_nats's own libweida_nats (the loader rule, weida_core_loader).
-spec library_path() -> binary().
library_path() -> ?NIF:library_path().

%% The description of a status code: an R9 atom or an integer of either
%% sign; <<"unknown error">> for an integer the library does not define.
-spec strerror(atom() | integer()) -> binary().
strerror(Code) -> ?NIF:strerror(Code).

%% Every WEIDA_NATS_* constant of weida_nats.h (R7) by name, e.g.
%% <<"WEIDA_NATS_NO_RESPONDERS_STATUS">> => 503. include/weida_nats.hrl has
%% the Python package's three as macros.
-spec constants() -> #{binary() => integer()}.
constants() ->
    case persistent_term:get({?MODULE, constants}, undefined) of
        undefined ->
            Constants = maps:from_list(?NIF:constants()),
            persistent_term:put({?MODULE, constants}, Constants),
            Constants;
        Constants ->
            Constants
    end.

%% One constant by name (a binary, a string or an atom, with or without the
%% WEIDA_NATS_ prefix); badarg for a name the header has not.
-spec constant(iodata() | atom()) -> integer().
constant(Name) when is_atom(Name) ->
    constant(atom_to_binary(Name));
constant(Name) ->
    Text = iolist_to_binary(Name),
    Full =
        case Text of
            <<"WEIDA_NATS_", _/binary>> -> Text;
            _ -> <<"WEIDA_NATS_", Text/binary>>
        end,
    case constants() of
        #{Full := Value} -> Value;
        #{} -> erlang:error(badarg, [Name])
    end.

%% What an inbox subject starts with unless the `inbox_prefix` option says
%% otherwise (the Python package's INBOX_PREFIX; the header cannot carry a
%% string constant).
-spec inbox_prefix() -> binary().
inbox_prefix() -> <<"_INBOX.">>.

%% Releases a handle of any kind at once (R1); its pending waits end with
%% the `closed` error. Dropping a handle twice does nothing. A subscription
%% dropped unsubscribes, as the library's does.
-spec drop(handle()) -> ok.
drop(H) -> ?NIF:drop(H).

%% ---- the context ----

%% A context owning a reactor of WorkerThreads threads, on which every
%% connection made from it runs; 0 is the library's 'Runtime'. It shuts
%% down in the background once the context and every connection made from it
%% are gone.
-spec context_owned(non_neg_integer()) -> {ok, handle()} | failure().
context_owned(WorkerThreads) ->
    refusing(fun() -> result(?NIF:context_owned(count(worker_threads, WorkerThreads, ?U64))) end).

%% Always 'Runtime': libweida_nats owns its reactor and joins no ambient one
%% (Python's Connection.connect_current), kept so a caller who tries learns
%% why.
-spec context_current() -> failure().
context_current() ->
    {error, #{
        kind => 'Runtime',
        code => runtime,
        message => <<"there is no ambient reactor: a connection owns its own, or shares another's">>
    }}.

%% ---- connecting ----

%% Connects to Host (a name or an address) at Port and returns once the
%% server confirmed the CONNECT: the Python package's connect. The
%% connection owns a reactor of `worker_threads` threads (1 unless the
%% options say otherwise); `tls` asks for TLS whatever INFO says.
-spec connect(iodata(), 0..65535, options(), timeout()) -> {ok, handle()} | failure().
connect(Host, Port, Options, Timeout) ->
    refusing(fun() ->
        {Connect, Tls, Signer, Threads} = options(Options, [tls, worker_threads]),
        P = port(Port),
        Deadline = deadline(Timeout),
        case result(?NIF:context_owned(Threads)) of
            {ok, Context} ->
                case dial(Context, Host, P, Connect, Tls, Signer, Deadline) of
                    {ok, _} = Connected ->
                        Connected;
                    Failure ->
                        ?NIF:drop(Context),
                        Failure
                end;
            Failure ->
                Failure
        end
    end).

%% A second connection on the reactor of Other, a connection: Python's
%% connect_sharing. 'Closed' once Other was dropped; `worker_threads` is not
%% an option here.
-spec connect_sharing(handle(), iodata(), 0..65535, options(), timeout()) ->
    {ok, handle()} | failure().
connect_sharing(Other, Host, Port, Options, Timeout) ->
    case ?NIF:attached(Other) of
        {ok, {context, [Context]}} -> connection_connect(Context, Host, Port, Options, Timeout);
        _ -> {error, failure(#{code => closed, message => ?NIF:strerror(closed)})}
    end.

%% Connects on Context: weida_nats_connection_connect, or _connect_tls where
%% the options carry `tls`. The connect (resolving, dialling, the TLS
%% handshake, INFO, CONNECT and the PONG that confirms it) is bounded as a
%% whole by `handshake_timeout_ms`.
-spec connection_connect(handle(), iodata(), 0..65535, options(), timeout()) ->
    {ok, handle()} | failure().
connection_connect(Context, Host, Port, Options, Timeout) ->
    refusing(fun() ->
        {Connect, Tls, Signer, _} = options(Options, [tls]),
        P = port(Port),
        dial(Context, Host, P, Connect, Tls, Signer, deadline(Timeout))
    end).

dial(Context, Host, Port, Connect, Tls, undefined, Deadline) ->
    connected(
        Context,
        op(
            ?NIF:connection_connect(Context, Host, Port, Connect, Tls, undefined),
            fun ?NIF:connection_connect_op_wait/1,
            Deadline
        )
    );
dial(Context, Host, Port, Connect, Tls, Signer, Deadline) ->
    connected(Context, served(Context, Host, Port, Connect, Tls, signer(Signer), Deadline)).

%% A connection keeps the context it runs on (connect_sharing/5 reads it):
%% below the attachment's top level, so the context is released with the
%% last connection that holds it, not with the first one dropped.
connected(Context, {ok, Connection} = Connected) ->
    ok = ?NIF:attach(Connection, {context, [Context]}),
    Connected;
connected(_Context, Failure) ->
    Failure.

%% A connect whose nonce queue the signer To serves (weida_core:serve/6),
%% while the connect is awaited. The queue belongs to the connect op
%% (attach/2), so it ends with the connect on every path.
served(Context, Host, Port, Connect, Tls, To, Deadline) ->
    case ?NIF:nonce_queue_new(?BOUND_MS) of
        {ok, Queue} ->
            case ?NIF:connection_connect(Context, Host, Port, Connect, Tls, Queue) of
                {ok, Op} = Started ->
                    ok = ?NIF:attach(Op, Queue),
                    ok = weida_core:serve(
                        ?NIF, Queue, fun() -> nonce_request(Queue) end, To, weida_nats_nonce, fun refuse/1
                    ),
                    Wait = fun(O) ->
                        case ?NIF:connection_connect_op_wait(O) of
                            {error, #{code := signature} = Failed} -> {error, with_cause(Failed, Queue)};
                            Other -> Other
                        end
                    end,
                    op(Started, Wait, Deadline);
                Failure ->
                    ?NIF:drop(Queue),
                    result(Failure)
            end;
        Failure ->
            result(Failure)
    end.

signer(Name) when is_atom(Name) ->
    case whereis(Name) of
        undefined -> erlang:error(badarg, [Name]);
        Pid -> signer(Pid)
    end;
signer(Pid) when is_pid(Pid), Pid =/= self() ->
    Pid;
signer(Other) ->
    % The process that waits for the connect cannot answer its request.
    erlang:error(badarg, [Other]).

nonce_request(Queue) ->
    case ?NIF:nonce_queue_recv(Queue) of
        again -> again;
        Taken -> result(Taken)
    end.

refuse(Request) ->
    _ = ?NIF:nonce_request_refuse(Request),
    ?NIF:drop(Request).

%% Error, with the exit reason of the signer that refused it.
with_cause(Error, Queue) ->
    case weida_core:cause(?NIF, Queue) of
        {ok, Reason} -> Error#{cause => Reason};
        none -> Error
    end.

%% Refuses an unusable configuration before anything is dialled, as every
%% connect does (weida_nats_connection_options_validate), and builds the TLS
%% terms of `tls` (reading their anchor files): 'Configuration' naming the
%% rule. Verifying with no anchor is refused by the connect, not here.
-spec connection_options_validate(options()) -> ok | failure().
connection_options_validate(Options) ->
    refusing(fun() ->
        {Connect, Tls, _, _} = options(Options, [tls, worker_threads]),
        result(?NIF:connection_options_validate(Connect, Tls))
    end).

%% The credential form the library holds for Options: `none`, `token`,
%% `user_password`, `jwt` or `nkey`.
-spec connection_options_credentials_kind(options()) ->
    none | token | user_password | jwt | nkey | failure().
connection_options_credentials_kind(Options) ->
    refusing(fun() ->
        {Connect, _, _, _} = options(Options, [tls, worker_threads]),
        result(?NIF:connection_options_credentials_kind(Connect))
    end).

%% ---- the connection's getters ----

%% The server's INFO as it now stands: a snapshot. A later INFO merges into
%% it rather than replacing it, so a notice that mentions no max_payload
%% does not change one.
-spec connection_info(handle()) -> {ok, info()} | failure().
connection_info(Connection) -> result(?NIF:connection_info(Connection)).

%% Where the connection is, now: connected, closed, or failed with why.
-spec connection_state(handle()) -> {ok, state()} | failure().
connection_state(Connection) -> result(?NIF:connection_state(Connection)).

%% A reader of the refusals the server sends from now on: the -ERRs that
%% leave the connection alone (a publish or subscription outside the user's
%% permissions, a malformed subject, the subscription limit). Publishing
%% succeeds when the operation was queued, so this is where an application
%% learns that a publish was not accepted.
-spec connection_refusals(handle()) -> {ok, handle()} | failure().
connection_refusals(Connection) -> result(?NIF:connection_refusals(Connection)).

%% INFO.max_payload: every publish is checked against it before the wire.
-spec connection_max_payload(handle()) -> non_neg_integer() | failure().
connection_max_payload(Connection) -> result(?NIF:connection_max_payload(Connection)).

%% Whether headers were negotiated, which a header block needs.
-spec connection_headers_supported(handle()) -> boolean() | failure().
connection_headers_supported(Connection) -> result(?NIF:connection_headers_supported(Connection)).

%% Whether the server has said it is draining (INFO.ldm).
-spec connection_is_lame_duck(handle()) -> boolean() | failure().
connection_is_lame_duck(Connection) -> result(?NIF:connection_is_lame_duck(Connection)).

%% ---- the connection's operations ----

%% PUB: queued for the driver, which is all Core NATS offers; there is no
%% publish acknowledgement. A payload above max_payload is
%% 'PayloadTooLarge' before anything is written.
-spec connection_publish(handle(), iodata(), iodata(), timeout()) -> ok | failure().
connection_publish(Connection, Subject, Payload, Timeout) ->
    refusing(fun() ->
        Deadline = deadline(Timeout),
        op(
            ?NIF:connection_publish(Connection, Subject, Payload),
            fun ?NIF:connection_publish_op_wait/1,
            Deadline
        )
    end).

%% PUB or HPUB with the optional parts of Publish: `reply_to`, `headers`
%% (pairs in order, a name may repeat; or a map, sent in its key order),
%% the block's `status` and `description`, and `payload` (empty without).
-spec connection_publish_with(handle(), iodata(), publish(), timeout()) -> ok | failure().
connection_publish_with(Connection, Subject, Publish, Timeout) ->
    refusing(fun() ->
        #{reply_to := ReplyTo, payload := Payload} =
            P = publish_args(Publish),
        Block = block(P),
        Deadline = deadline(Timeout),
        op(
            ?NIF:connection_publish_with(Connection, Subject, ReplyTo, Block, Payload),
            fun ?NIF:connection_publish_op_wait/1,
            Deadline
        )
    end).

%% SUB: one copy of every matching publication, to the subscription it
%% returns.
-spec connection_subscribe(handle(), iodata(), timeout()) -> {ok, handle()} | failure().
connection_subscribe(Connection, Subject, Timeout) ->
    refusing(fun() ->
        Deadline = deadline(Timeout),
        op(
            ?NIF:connection_subscribe(Connection, Subject),
            fun ?NIF:connection_subscribe_op_wait/1,
            Deadline
        )
    end).

%% SUB with a queue group: one copy per publication between all members of
%% QueueGroup.
-spec connection_subscribe_with_queue_group(handle(), iodata(), iodata(), timeout()) ->
    {ok, handle()} | failure().
connection_subscribe_with_queue_group(Connection, Subject, QueueGroup, Timeout) ->
    refusing(fun() ->
        Deadline = deadline(Timeout),
        op(
            ?NIF:connection_subscribe_with_queue_group(Connection, Subject, QueueGroup),
            fun ?NIF:connection_subscribe_op_wait/1,
            Deadline
        )
    end).

%% Publishes a request and returns its reply. WindowMs, the request's
%% window, is mandatory: the reply, 'NoResponders' (the 503 that says nobody
%% was subscribed, now) or 'RequestTimeout' (the window closed); Timeout is
%% the caller's wait for that outcome (`infinity` lets the window decide),
%% and giving it up withdraws the request.
-spec connection_request(handle(), iodata(), iodata(), non_neg_integer(), timeout()) ->
    {ok, message()} | failure().
connection_request(Connection, Subject, Payload, WindowMs, Timeout) ->
    refusing(fun() ->
        Window = count(window_ms, WindowMs, ?U64),
        Deadline = deadline(Timeout),
        op(
            ?NIF:connection_request(Connection, Subject, Payload, Window),
            fun ?NIF:connection_request_op_wait/1,
            Deadline
        )
    end).

%% Publishes a request and collects the replies that arrive inside WindowMs,
%% up to MaxReplies, in the order they arrived: what arrived, which may be
%% nothing.
-spec connection_request_many(handle(), iodata(), iodata(), non_neg_integer(), pos_integer(), timeout()) ->
    {ok, [message()]} | failure().
connection_request_many(Connection, Subject, Payload, WindowMs, MaxReplies, Timeout) ->
    refusing(fun() ->
        Window = count(window_ms, WindowMs, ?U64),
        Most = count(max_replies, MaxReplies, ?MAX_QUEUE),
        Deadline = deadline(Timeout),
        op(
            ?NIF:connection_request_many(Connection, Subject, Payload, Window, Most),
            fun ?NIF:connection_request_many_op_wait/1,
            Deadline
        )
    end).

%% PING, answered when the PONG comes back: the proof that the server has
%% read what was written before it.
-spec connection_flush(handle(), timeout()) -> ok | failure().
connection_flush(Connection, Timeout) ->
    refusing(fun() ->
        Deadline = deadline(Timeout),
        op(?NIF:connection_flush(Connection), fun ?NIF:connection_flush_op_wait/1, Deadline)
    end).

%% Ends the connection, after writing what was queued. Idempotent.
-spec connection_close(handle(), timeout()) -> ok | failure().
connection_close(Connection, Timeout) ->
    refusing(fun() ->
        Deadline = deadline(Timeout),
        op(?NIF:connection_close(Connection), fun ?NIF:connection_close_op_wait/1, Deadline)
    end).

%% Waits for the server to enter Lame Duck Mode: {ok, true} for the notice,
%% {ok, false} when the connection ended first.
-spec connection_lame_duck_notice(handle(), timeout()) -> {ok, boolean()} | failure().
connection_lame_duck_notice(Connection, Timeout) ->
    refusing(fun() ->
        Deadline = deadline(Timeout),
        op(
            ?NIF:connection_lame_duck_notice(Connection),
            fun ?NIF:connection_lame_duck_notice_op_wait/1,
            Deadline
        )
    end).

%% Waits for the connection to stop being usable, and says why.
-spec connection_closed(handle(), timeout()) -> {ok, state()} | failure().
connection_closed(Connection, Timeout) ->
    refusing(fun() ->
        Deadline = deadline(Timeout),
        op(?NIF:connection_closed(Connection), fun ?NIF:connection_closed_op_wait/1, Deadline)
    end).

%% ---- subscriptions ----

%% The next message; `eof` once the subscription has ended (unsubscribed,
%% its count reached, refused, or its connection gone) and every message was
%% taken; 'RequestTimeout' (code `again`) when Timeout passed with the
%% subscription live. A Timeout of 0 takes a message already queued.
-spec subscription_next(handle(), timeout()) -> {ok, message()} | eof | failure().
subscription_next(Subscription, Timeout) ->
    refusing(fun() ->
        take(Subscription, fun() -> ?NIF:subscription_next(Subscription) end, deadline(Timeout))
    end).

%% UNSUB: removes the subscription now; messages the server had already
%% written stay readable. A receive waiting on it ends with `eof`.
-spec subscription_unsubscribe(handle(), timeout()) -> ok | failure().
subscription_unsubscribe(Subscription, Timeout) ->
    refusing(fun() ->
        wait(Subscription, fun() -> ?NIF:subscription_unsubscribe(Subscription) end, deadline(Timeout))
    end).

%% UNSUB with a count: the subscription ends once it has received MaxMsgs
%% messages in total, as the server counts and as this client counts.
-spec subscription_unsubscribe_after(handle(), non_neg_integer(), timeout()) -> ok | failure().
subscription_unsubscribe_after(Subscription, MaxMsgs, Timeout) ->
    refusing(fun() ->
        Most = count(max_msgs, MaxMsgs, ?U64),
        Deadline = deadline(Timeout),
        wait(Subscription, fun() -> ?NIF:subscription_unsubscribe_after(Subscription, Most) end, Deadline)
    end).

%% The sid every MSG for this subscription carries.
-spec subscription_sid(handle()) -> non_neg_integer() | failure().
subscription_sid(Subscription) -> result(?NIF:subscription_sid(Subscription)).

%% The subject or pattern this subscription asked for.
-spec subscription_subject(handle()) -> binary() | failure().
subscription_subject(Subscription) -> result(?NIF:subscription_subject(Subscription)).

%% The queue group this subscription joined, `undefined` for none.
-spec subscription_queue_group(handle()) -> binary() | undefined | failure().
subscription_queue_group(Subscription) -> result(?NIF:subscription_queue_group(Subscription)).

%% How many copies were dropped because the queue for this subscription
%% (subscription_queue messages, or max_queued_bytes over the connection)
%% was full: Core NATS is at-most-once. Exact while no receive is in flight;
%% while one is, as of the last receive that began or finished.
-spec subscription_dropped(handle()) -> non_neg_integer() | failure().
subscription_dropped(Subscription) -> result(?NIF:subscription_dropped(Subscription)).

%% The refusal that ended this subscription, `none` where it did not end
%% so.
-spec subscription_refusal(handle()) -> {ok, refusal()} | none | failure().
subscription_refusal(Subscription) -> result(?NIF:subscription_refusal(Subscription)).

%% The messages of Subscription as messages to To (a pid or a registered
%% name), from a process of its own: {weida_nats_message, Subscription, {ok,
%% Message}} for each, then {weida_nats_message, Subscription, End} with what
%% subscription_next/2 ends with (`eof` or the failure). It ends then, or
%% when To exits.
-spec subscription_deliver(handle(), pid() | atom()) -> {ok, pid()}.
subscription_deliver(Subscription, To) ->
    deliver(Subscription, fun() -> result(?NIF:subscription_next(Subscription)) end, To, weida_nats_message).

%% Stops a subscription_deliver/2 process: once this returned it sends
%% nothing more, and a message it took but had not sent is the next one
%% taken.
-spec subscription_stop(pid()) -> ok.
subscription_stop(Pump) -> weida_core:stop(Pump).

%% ---- refusals ----

%% The next refusal; `eof` once the connection has ended and every refusal
%% was taken; 'RequestTimeout' (code `again`) when Timeout passed first.
-spec refusals_next(handle(), timeout()) -> {ok, refusal()} | eof | failure().
refusals_next(Refusals, Timeout) ->
    refusing(fun() -> take(Refusals, fun() -> ?NIF:refusals_next(Refusals) end, deadline(Timeout)) end).

%% How many refusals were not kept because the reader was too far behind
%% (refusal_queue).
-spec refusals_lost(handle()) -> non_neg_integer() | failure().
refusals_lost(Refusals) -> result(?NIF:refusals_lost(Refusals)).

%% The refusals as messages to To: {weida_nats_refusal, Refusals, {ok,
%% Refusal}} for each, then {weida_nats_refusal, Refusals, End}.
-spec refusals_deliver(handle(), pid() | atom()) -> {ok, pid()}.
refusals_deliver(Refusals, To) ->
    deliver(Refusals, fun() -> result(?NIF:refusals_next(Refusals)) end, To, weida_nats_refusal).

%% Stops a refusals_deliver/2 process, as subscription_stop/1 does.
-spec refusals_stop(pid()) -> ok.
refusals_stop(Pump) -> weida_core:stop(Pump).

deliver(H, Attempt, To, Tag) ->
    Pid =
        case To of
            Name when is_atom(Name) andalso Name =/= undefined -> whereis(Name);
            _ -> To
        end,
    is_pid(Pid) orelse erlang:error(badarg, [To]),
    weida_core:deliver(?NIF, H, Attempt, Pid, Tag).

%% ---- signers ----

%% The server's nonce, the octets the signature is made over, unchanged.
-spec nonce_request_nonce(handle()) -> binary() | failure().
nonce_request_nonce(Request) -> result(?NIF:nonce_request_nonce(Request)).

%% Answers the request with Signature (CONNECT.sig, base64url text), for a
%% JWT whose identity is in the JWT; 'Closed' when it was answered or
%% refused already, or its bound expired.
-spec nonce_request_answer(handle(), iodata()) -> ok | failure().
nonce_request_answer(Request, Signature) ->
    result(?NIF:nonce_request_answer(Request, Signature, undefined)).

%% Answers with Signature and PublicKey (CONNECT.nkey), which an NKey needs:
%% the server verifies against that key.
-spec nonce_request_answer(handle(), iodata(), iodata()) -> ok | failure().
nonce_request_answer(Request, Signature, PublicKey) when PublicKey =/= undefined ->
    result(?NIF:nonce_request_answer(Request, Signature, PublicKey));
nonce_request_answer(_Request, _Signature, PublicKey) ->
    erlang:error(badarg, [PublicKey]).

%% Refuses the request: the connect fails with 'Signature'. A request
%% dropped unanswered is refused too.
-spec nonce_request_refuse(handle()) -> ok | failure().
nonce_request_refuse(Request) -> result(?NIF:nonce_request_refuse(Request)).

%% ---- subjects ----

%% Whether the subscription Pattern selects Subject, by the server's rule:
%% `*` is exactly one token and `>` one or more, last.
-spec subject_matches(iodata(), iodata()) -> boolean() | failure().
subject_matches(Pattern, Subject) -> result(?NIF:subject_matches(Pattern, Subject)).

%% `ok` for a subject this client publishes to, else 'InvalidSubject' with
%% the rule it broke as `condition` (wildcards are for subscriptions).
-spec check_publish_subject(iodata()) -> ok | failure().
check_publish_subject(Subject) -> result(?NIF:check_publish_subject(Subject)).

%% `ok` for a subscription pattern, else 'InvalidSubject'.
-spec check_subscribe_subject(iodata()) -> ok | failure().
check_subscribe_subject(Subject) -> result(?NIF:check_subscribe_subject(Subject)).

%% `ok` for a queue group name, else 'InvalidSubject'.
-spec check_queue_group(iodata()) -> ok | failure().
check_queue_group(Group) -> result(?NIF:check_queue_group(Group)).

%% ---- values: checked and normalized for the NIF ----

%% {Connect, Tls, Signer, WorkerThreads}: the C options of the SETTERS keys
%% and the credential form as `credentials`, the TLS terms (`undefined` for
%% none), the signer process the form needs (`undefined` for none), and the
%% reactor's threads (1 unless given). Extra names the keys beyond the 32
%% this call takes (`tls`, `worker_threads`). Refuses with 'Configuration'
%% where the Python package does.
options(Options, Extra) when is_map(Options) ->
    Given = maps:filter(fun(_Key, Value) -> Value =/= undefined end, Options),
    Setters = ?SETTERS,
    Connect = maps:fold(
        fun(Key, Value, Acc) ->
            case Setters of
                #{Key := Kind} ->
                    Acc#{Key => setting(Kind, Key, Value)};
                #{} ->
                    lists:member(Key, ?CREDENTIALS) orelse lists:member(Key, Extra) orelse
                        refuse_configuration(
                            "~p is not a connection option. The options are: ~s",
                            [Key, keywords()]
                        ),
                    Acc
            end
        end,
        #{},
        Given
    ),
    {Credentials, Signer} = credentials(Given),
    Tls =
        case Given of
            #{tls := T} -> weida_core_tls:terms(T);
            #{} -> undefined
        end,
    Threads = count(worker_threads, maps:get(worker_threads, Given, 1), ?U64),
    {Connect#{credentials => Credentials}, Tls, Signer, Threads};
options(Options, _Extra) ->
    erlang:error(badarg, [Options]).

keywords() ->
    lists:join(", ", [atom_to_list(K) || K <- lists:sort(maps:keys(?SETTERS)) ++ ?CREDENTIALS]).

setting(flag, _Key, Value) when is_boolean(Value) -> Value;
setting(text, _Key, Value) when is_binary(Value); is_list(Value) -> Value;
setting(u32, Key, Value) -> count(Key, Value, ?U32);
setting(u64, Key, Value) -> count(Key, Value, ?U64);
setting(queue, Key, Value) -> count(Key, Value, ?MAX_QUEUE);
setting(_Kind, Key, Value) -> erlang:error(badarg, [{Key, Value}]).

%% The credential form of the keys and the signer it needs: the reference's
%% four forms are alternatives, so at most one is given.
credentials(Given) ->
    Forms = [
        F
     || {F, Present} <- [
            {token, is_map_key(token, Given)},
            {user_password, is_map_key(user, Given) orelse is_map_key(password, Given)},
            {jwt, is_map_key(jwt, Given)},
            {nkey, is_map_key(nkey_signer, Given)}
        ],
        Present
    ],
    [process(K, maps:get(K, Given)) || K <- [signer, nkey_signer], is_map_key(K, Given)],
    case Forms of
        [] when is_map_key(signer, Given) ->
            refuse_configuration(
                "signer signs the nonce for a jwt credential; give jwt as well, or use nkey_signer "
                "for the NKey form",
                []
            );
        [] ->
            {none, undefined};
        [token] ->
            {{token, text(token, maps:get(token, Given))}, undefined};
        [user_password] ->
            case Given of
                #{user := User, password := Password} ->
                    {{user_password, text(user, User), text(password, Password)}, undefined};
                #{} ->
                    refuse_configuration(
                        "user and password go together: CONNECT.user without CONNECT.pass is a "
                        "credential the server cannot check",
                        []
                    )
            end;
        [jwt] ->
            Signer = maps:get(signer, Given, undefined),
            {{jwt, text(jwt, maps:get(jwt, Given)), Signer =/= undefined}, Signer};
        [nkey] ->
            {nkey, maps:get(nkey_signer, Given)};
        _ ->
            refuse_configuration(
                "a CONNECT carries one credential form: give token, or user and password, or jwt, "
                "or nkey_signer - not several",
                []
            )
    end.

%% A signer: a process, by pid or registered name.
process(_Key, Signer) when is_pid(Signer); is_atom(Signer) -> Signer;
process(Key, Signer) -> erlang:error(badarg, [{Key, Signer}]).

text(_Key, Value) when is_binary(Value); is_list(Value) -> Value;
text(Key, Value) -> erlang:error(badarg, [{Key, Value}]).

%% The block of a publish: undefined without headers, status and
%% description; else {Pairs, Status (-1 for none), Description}.
block(#{headers := undefined, status := undefined, description := undefined}) ->
    undefined;
block(#{headers := Headers, status := Status, description := Description}) ->
    {pairs(Headers), status(Status), Description}.

pairs(undefined) ->
    [];
pairs(Headers) when is_map(Headers) ->
    pairs(maps:to_list(Headers));
pairs(Headers) when is_list(Headers) ->
    [
        case Pair of
            {Name, Value} -> {text(header_name, Name), text(header_value, Value)};
            _ -> erlang:error(badarg, [Pair])
        end
     || Pair <- Headers
    ];
pairs(Other) ->
    erlang:error(badarg, [Other]).

status(undefined) -> -1;
status(Status) when is_integer(Status), Status >= 0 -> Status;
status(Other) -> erlang:error(badarg, [{status, Other}]).

%% The optional arguments of a publish, each `undefined` where absent or
%% `undefined` (`payload` the empty binary); badarg for another key.
publish_args(Map) when is_map(Map) ->
    Known = [reply_to, headers, status, description, payload],
    maps:foreach(
        fun(Key, Value) -> lists:member(Key, Known) orelse erlang:error(badarg, [{Key, Value}]) end, Map
    ),
    maps:merge(
        (maps:from_list([{K, undefined} || K <- Known]))#{payload => <<>>},
        maps:filter(fun(_K, V) -> V =/= undefined end, Map)
    );
publish_args(Other) ->
    erlang:error(badarg, [Other]).

%% An integer argument within 0..Max: a value outside is 'Configuration'
%% naming it, a value that is no integer badarg.
count(_Key, N, Max) when is_integer(N), N >= 0, N =< Max -> N;
count(Key, N, Max) when is_integer(N) -> refuse_configuration("~p is 0 to ~b, not ~b", [Key, Max, N]);
count(Key, Value, _Max) -> erlang:error(badarg, [{Key, Value}]).

port(Port) -> count(port, Port, 65535).

refuse_configuration(Format, Args) ->
    throw(
        {?MODULE, refused,
            {error, failure(#{code => configuration, message => iolist_to_binary(io_lib:format(Format, Args))})}}
    ).

%% Runs Fun, returning the 'Configuration' failure it threw instead.
refusing(Fun) ->
    try
        Fun()
    catch
        throw:{?MODULE, refused, Failure} -> Failure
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

%% The error map of a failure the NIF recorded (`code`, `message`, and the
%% record's `condition`, `max`, `os_code`) with its `kind`, the Python
%% package's _errors.class_of: each code of the library the CamelCase of its
%% name, the caller's own wait giving up (`again`) 'RequestTimeout', the
%% ABI's others their classes. `os_code` stays on an 'Io' failure only.
-spec failure(#{code := atom() | integer(), message := binary(), atom() => term()}) -> error().
failure(#{code := Code} = Raw) ->
    case kind(Code) of
        'Io' -> Raw#{kind => 'Io'};
        Kind -> maps:remove(os_code, Raw#{kind => Kind})
    end.

kind(again) -> 'RequestTimeout';
kind(intr) -> 'Interrupted';
kind(inval) -> 'InvalidArgument';
kind(closed) -> 'Closed';
kind(panic) -> 'Panic';
kind(Code) when is_atom(Code) -> camel(atom_to_binary(Code));
kind(_Unknown) -> 'NatsError'.

%% no_responders is 'NoResponders'.
camel(Name) ->
    binary_to_atom(
        iolist_to_binary([
            [string:uppercase(binary:part(W, 0, 1)), binary:part(W, 1, byte_size(W) - 1)]
         || W <- binary:split(Name, <<"_">>, [global])
        ])
    ).

op(Started, Wait, Deadline) ->
    result(weida_core:op(?NIF, Started, Wait, Deadline)).

wait(H, Attempt, Deadline) ->
    result(weida_core:wait(?NIF, H, Attempt, Deadline)).

take(H, Attempt, Deadline) ->
    result(weida_core:take(?NIF, H, Attempt, Deadline)).

%% A Timeout in milliseconds or `infinity`; a negative one is
%% 'Configuration', as the Python package refuses a bad timeout where it was
%% given, and one of another type badarg.
deadline(infinity) -> weida_core:deadline(infinity);
deadline(Ms) -> weida_core:deadline(count(timeout, Ms, ?U64)).

-ifdef(TEST).
publish_block(Publish) -> block(publish_args(Publish)).
-endif.
