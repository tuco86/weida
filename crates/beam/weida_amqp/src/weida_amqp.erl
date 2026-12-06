%% AMQP 1.0 for Erlang and Elixir (docs/libraries/amqp-beam.md): the AMQP 1.0
%% client of weida over its C ABI libweida_amqp, one function per function
%% of the C ABI it maps (docs/c/amqp.md), named like it without the
%% `weida_amqp_` prefix. From Elixir it is `:weida_amqp`.
%%
%% A program connects (connect/4, or context_owned/1 and
%% connection_connect/5), begins a session on the connection, attaches a link
%% on the session, and sends or receives messages on the link. A handle (a
%% context, a connection, a session, a link) is an opaque term. drop/1
%% releases it at once; one that is never dropped is released when the
%% garbage collector frees its last term. A dropped handle answers every
%% call with the 'HandleClosed' error. A session keeps its connection and a
%% link its session alive in the library, so dropping a connection's term
%% early is fine.
%%
%% The values a caller builds are maps (connection, session and link
%% options, a source, a target, a message, an outcome, TLS terms), checked
%% here and built by the C call that needs them; the values a caller reads
%% are maps copied out of the library when they arrive (a delivery, an
%% outcome, a state, an event, credit, windows, what the peer said). Names
%% the specification gives a value (a role, a settle mode, a durability, a
%% state, an outcome) are snake_case atoms. AMQP values the library carries
%% encoded (annotations, a footer, application property values, a filter, a
%% body that is not data) are Erlang terms, by the codec weida_amqp_value:
%% a binary is a string, {symbol, Text} a symbol, {binary, Bytes} binary.
%% Durations are milliseconds, named `_ms`, but a terminus timeout, which the
%% protocol counts in seconds.
%%
%% Every waiting function takes a trailing Timeout (milliseconds or
%% `infinity`; 0 tries once and does not wait). No call blocks a scheduler:
%% the NIF only ever tries, and the calling process waits in a `receive` for
%% the handle's readiness descriptor (weida_core). An operation (a connect, a
%% begin, an attach, a send, a settle, ...) is started once and dropped on
%% every return path, which cancels it when it did not finish (R3b). A
%% receive that times out loses nothing. A read of a link or a session
%% (credit, state, windows, ...) answers at once unless an operation of the
%% same object runs, and then asks again a millisecond later until it
%% answers (docs/c/amqp.md, "A link and a session hold their value in a
%% shared home").
%%
%% Every failure is {error, Error}: Error is a map with `kind`, the name of
%% the Python package's exception class for it as an atom ('NotFound',
%% 'LinkStolen', 'Configuration', 'Timeout', 'HandleClosed', ...;
%% 'AmqpError' for a code this package does not know), `code`, the R9 code
%% as a snake_case atom (`connection_closed`, `closed`, `again` for a wait
%% that gave up, ...; an integer for a code this package does not know),
%% `message`, the library's text, and where they apply `condition`, the
%% `amqp:...` symbol the peer or this client closed with (or the step a
%% handshake timed out in), `reason_code`, the SASL code of a 'Sasl', and
%% `os_code`, the OS error of an 'Io'. A name outside its set (a role, a
%% settle mode, an outcome, ...) and a SASL choice the protocol cannot
%% express are 'Configuration', as in Python. A caller's other mistakes (a
%% term of the wrong shape, an unknown key, a value the C type cannot hold, a
%% string with a NUL) raise `badarg`.
-module(weida_amqp).

-export([
    version/0,
    library_path/0,
    strerror/1,
    constants/0,
    constant/1,
    conditions/0,
    unmapped_channel_condition/0,
    drop/1,
    context_owned/1,
    connect/4,
    connection_connect/5,
    connection_options_validate/1,
    connection_begin/2,
    connection_begin/3,
    connection_close/2,
    connection_close/4,
    connection_closed/2,
    connection_state/1,
    connection_remote/1,
    connection_get_options/1,
    session_attach/5,
    session_attach/6,
    link_options_validate/4,
    session_options_new/1,
    session_flow/3,
    session_end/2,
    session_end/4,
    session_outgoing_channel/1,
    session_incoming_channel/1,
    session_get_state/1,
    session_windows/1,
    session_may_send/1,
    session_next_event/2,
    session_events_deliver/2,
    link_grant_credit/3,
    link_drain/2,
    link_stop/2,
    link_replenish_session_window/2,
    link_accept/3,
    link_reject/3,
    link_reject/5,
    link_release/3,
    link_modify/5,
    link_settle/5,
    link_settled/3,
    link_send/3,
    link_send_nowait/3,
    link_send_payload/3,
    link_detach/2,
    link_detach/5,
    link_name/1,
    link_role/1,
    link_output_handle/1,
    link_input_handle/1,
    link_get_state/1,
    link_negotiated/1,
    link_remote_source/1,
    link_remote_target/1,
    link_credit/1,
    link_may_send/1,
    link_unsettled/1,
    link_next_delivery/2,
    link_next_event/2,
    link_deliver/2,
    link_events_deliver/2,
    deliver_stop/1,
    delivery_sections/1,
    delivery_body/1,
    delivery_header/1,
    delivery_properties/1,
    delivery_application_properties/1,
    delivery_message_annotations/1,
    delivery_delivery_annotations/1,
    delivery_footer/1,
    delivery_bare_message/1,
    message_encode/1,
    message_decode/1,
    source_encode/1,
    source_decode/1,
    target_encode/1,
    target_decode/1,
    outcome_new/1
]).

-ifdef(TEST).
%% The classification of a failure, for the unit tests of the kinds.
-export([failure/1]).
-endif.

-export_type([
    handle/0,
    error/0,
    failure/0,
    connection_options/0,
    session_options/0,
    link_options/0,
    source/0,
    target/0,
    message/0,
    outcome/0,
    delivery/0,
    sections/0,
    condition/0
]).

-define(NIF, weida_amqp_nif).

%% A connection's container-id where the options name none (Python's is
%% "weida-amqp-py").
-define(CONTAINER_ID, <<"weida-amqp-beam">>).

%% The throw a check makes for a refusal of class 'Configuration'.
-define(REFUSED, weida_amqp_refused).

%% The enumerations of weida_amqp.h, each by the prefix of its constants.
-define(ENUMS, [
    {tls_mode, <<"TLS_MODE_">>},
    {role, <<"ROLE_">>},
    {snd_settle_mode, <<"SND_SETTLE_MODE_">>},
    {rcv_settle_mode, <<"RCV_SETTLE_MODE_">>},
    {durability, <<"DURABILITY_">>},
    {expiry_policy, <<"EXPIRY_POLICY_">>},
    {distribution_mode, <<"DISTRIBUTION_MODE_">>},
    {outcome, <<"OUTCOME_">>},
    {connection_state, <<"CONNECTION_STATE_">>},
    {session_state, <<"SESSION_STATE_">>},
    {link_state, <<"LINK_STATE_">>},
    {link_event, <<"LINK_EVENT_">>},
    {session_event, <<"SESSION_EVENT_">>},
    {body, <<"BODY_">>},
    {sasl_code, <<"SASL_CODE_">>}
]).

%% The error conditions of Part 2 sections 2.8.15 to 2.8.18 and Part 4
%% section 4.5.8, each the kind it is (Python's CONDITIONS).
-define(CONDITIONS, #{
    'InternalError' => <<"amqp:internal-error">>,
    'NotFound' => <<"amqp:not-found">>,
    'UnauthorizedAccess' => <<"amqp:unauthorized-access">>,
    'DecodeError' => <<"amqp:decode-error">>,
    'ResourceLimitExceeded' => <<"amqp:resource-limit-exceeded">>,
    'NotAllowed' => <<"amqp:not-allowed">>,
    'InvalidField' => <<"amqp:invalid-field">>,
    'NotImplemented' => <<"amqp:not-implemented">>,
    'ResourceLocked' => <<"amqp:resource-locked">>,
    'PreconditionFailed' => <<"amqp:precondition-failed">>,
    'ResourceDeleted' => <<"amqp:resource-deleted">>,
    'IllegalState' => <<"amqp:illegal-state">>,
    'FrameSizeTooSmall' => <<"amqp:frame-size-too-small">>,
    'ConnectionForced' => <<"amqp:connection:forced">>,
    'ConnectionFramingError' => <<"amqp:connection:framing-error">>,
    'ConnectionRedirect' => <<"amqp:connection:redirect">>,
    'SessionWindowViolation' => <<"amqp:session:window-violation">>,
    'SessionErrantLink' => <<"amqp:session:errant-link">>,
    'SessionHandleInUse' => <<"amqp:session:handle-in-use">>,
    'SessionUnattachedHandle' => <<"amqp:session:unattached-handle">>,
    'LinkDetachForced' => <<"amqp:link:detach-forced">>,
    'LinkTransferLimitExceeded' => <<"amqp:link:transfer-limit-exceeded">>,
    'LinkMessageSizeExceeded' => <<"amqp:link:message-size-exceeded">>,
    'LinkRedirect' => <<"amqp:link:redirect">>,
    'LinkStolen' => <<"amqp:link:stolen">>,
    'TransactionUnknownId' => <<"amqp:transaction:unknown-id">>,
    'TransactionRollback' => <<"amqp:transaction:rollback">>,
    'TransactionTimeout' => <<"amqp:transaction:timeout">>
}).

-type handle() :: reference().
-type error() :: #{
    kind := atom(),
    code := atom() | integer(),
    message := binary(),
    condition => binary(),
    reason_code => non_neg_integer(),
    os_code => integer(),
    delivery_id => non_neg_integer()
}.
-type failure() :: {error, error()}.
-type value() :: weida_amqp_value:value().
-type condition() :: #{condition := binary(), description := binary() | undefined}.
-type connection_options() :: #{
    container_id => iodata(),
    hostname => iodata(),
    max_frame_size => non_neg_integer(),
    channel_max => non_neg_integer(),
    idle_time_out_ms => non_neg_integer(),
    sasl_user => iodata(),
    sasl_password => iodata(),
    sasl_anonymous => boolean(),
    sasl_external => boolean() | iodata(),
    handshake_timeout_ms => non_neg_integer(),
    worker_threads => pos_integer(),
    tls => #{atom() => term()},
    tls_mode => layered | direct,
    tls_server_name => iodata(),
    offered_capabilities => [iodata()],
    desired_capabilities => [iodata()],
    close_budget_ms => non_neg_integer(),
    write_timeout_ms => non_neg_integer(),
    max_resolved_addresses => non_neg_integer()
}.
-type session_options() :: #{
    incoming_window => non_neg_integer(),
    outgoing_window => non_neg_integer(),
    handle_max => non_neg_integer(),
    offered_capabilities => [iodata()],
    desired_capabilities => [iodata()]
}.
-type link_options() :: #{
    snd_settle_mode => unsettled | settled | mixed,
    rcv_settle_mode => first | second,
    max_message_size => non_neg_integer(),
    dynamic => boolean(),
    source => source(),
    target => target(),
    initial_delivery_count => non_neg_integer(),
    offered_capabilities => [iodata()],
    desired_capabilities => [iodata()]
}.
-type source() :: #{
    address => iodata(),
    durable => none | configuration | unsettled_state,
    expiry_policy => link_detach | session_end | connection_close | never,
    timeout => non_neg_integer(),
    dynamic => boolean(),
    dynamic_node_properties => map(),
    distribution_mode => move | copy,
    filter => map(),
    default_outcome => value(),
    outcomes => [iodata()],
    capabilities => [iodata()]
}.
-type target() :: #{
    address => iodata(),
    durable => none | configuration | unsettled_state,
    expiry_policy => link_detach | session_end | connection_close | never,
    timeout => non_neg_integer(),
    dynamic => boolean(),
    dynamic_node_properties => map(),
    capabilities => [iodata()]
}.
-type message_id() :: binary() | non_neg_integer() | {binary, iodata()} | {uuid, binary()}.
-type message() ::
    iodata()
    | #{
        body => iodata(),
        text => boolean(),
        data => [iodata()],
        sequence => [[value()]],
        value => value(),
        durable => boolean(),
        priority => 0..255,
        ttl_ms => non_neg_integer(),
        first_acquirer => boolean(),
        delivery_count => non_neg_integer(),
        message_id => message_id(),
        correlation_id => message_id(),
        user_id => iodata(),
        to => iodata(),
        subject => iodata(),
        reply_to => iodata(),
        content_type => iodata(),
        content_encoding => iodata(),
        group_id => iodata(),
        reply_to_group_id => iodata(),
        group_sequence => non_neg_integer(),
        absolute_expiry_time => integer(),
        creation_time => integer(),
        application_properties => #{iodata() => value()} | [{iodata(), value()}],
        message_annotations => map(),
        delivery_annotations => map(),
        footer => map()
    }.
-type outcome_name() :: accepted | rejected | released | modified.
-type outcome() :: #{
    name := outcome_name(),
    may_be_redelivered := boolean(),
    increments_delivery_count := boolean(),
    error := condition() | undefined,
    delivery_failed := boolean() | undefined,
    undeliverable_here := boolean() | undefined,
    message_annotations := map() | undefined
}.
-type disposition() ::
    outcome_name()
    | #{
        name := outcome_name(),
        condition => iodata(),
        description => iodata(),
        delivery_failed => boolean(),
        undeliverable_here => boolean(),
        message_annotations => map()
    }.
-type delivery() :: #{
    delivery_id := non_neg_integer(),
    delivery_tag := binary(),
    message_format := non_neg_integer(),
    settled := boolean(),
    handle := non_neg_integer(),
    payload := binary()
}.
-type sections() :: #{
    header := map() | undefined,
    properties := map() | undefined,
    application_properties := #{binary() => value()} | undefined,
    message_annotations := map() | undefined,
    delivery_annotations := map() | undefined,
    footer := map() | undefined,
    body_kind := empty | data | sequence | value,
    body := term(),
    body_sections := [term()],
    bare_message := binary()
}.

%% ---- the library ----

%% The library's version, e.g. <<"0.1.0-alpha.18-dev">>.
-spec version() -> binary().
version() -> ?NIF:version().

%% The file of the C library the NIF opened: weida_native_full's
%% libweida_full when that application is present at weida_amqp's version,
%% else weida_amqp's own libweida_amqp (the loader rule, weida_core_loader).
-spec library_path() -> binary().
library_path() -> ?NIF:library_path().

%% The description of a status code: an R9 atom or an integer of either
%% sign; <<"unknown error">> for an integer the library does not define.
-spec strerror(atom() | integer()) -> binary().
strerror(Code) -> ?NIF:strerror(Code).

%% Every WEIDA_AMQP_* constant of weida_amqp.h (R7) by name, e.g.
%% <<"WEIDA_AMQP_PORT">> => 5672.
-spec constants() -> #{binary() => integer()}.
constants() ->
    maps:get(constants, tables()).

%% One constant by name (a binary, a string or an atom, with or without the
%% WEIDA_AMQP_ prefix); badarg for a name the header has not.
-spec constant(iodata() | atom()) -> integer().
constant(Name) when is_atom(Name) ->
    constant(atom_to_binary(Name));
constant(Name) ->
    Text = iolist_to_binary(Name),
    Full =
        case Text of
            <<"WEIDA_AMQP_", _/binary>> -> Text;
            _ -> <<"WEIDA_AMQP_", Text/binary>>
        end,
    case constants() of
        #{Full := Value} -> Value;
        #{} -> erlang:error(badarg, [Name])
    end.

%% Each condition kind and the `amqp:...` symbol it stands for (Python's
%% CONDITIONS): a kind cannot hold a colon, and a broker's documentation is
%% written in symbols.
-spec conditions() -> #{atom() => binary()}.
conditions() -> ?CONDITIONS.

%% The condition the library ends a link or a session with when the peer
%% names a channel or handle it never mapped.
-spec unmapped_channel_condition() -> binary().
unmapped_channel_condition() -> ?NIF:unmapped_channel_condition().

%% Releases a handle of any kind at once (R1); its pending waits end with
%% the 'HandleClosed' error. Dropping a handle twice does nothing.
-spec drop(handle()) -> ok.
drop(H) -> ?NIF:drop(H).

%% ---- connecting ----

%% A context owning a reactor of WorkerThreads (at least one) threads, on
%% which every connection made from it runs. It shuts down in the
%% background once the context and everything made from it are gone.
-spec context_owned(pos_integer()) -> {ok, handle()} | failure().
context_owned(WorkerThreads) when is_integer(WorkerThreads), WorkerThreads >= 1 ->
    result(?NIF:context_owned(WorkerThreads));
context_owned(WorkerThreads) ->
    erlang:error(badarg, [WorkerThreads]).

%% Python's connect(host, port, **options): a context of `worker_threads`
%% threads (1 by default), the connection made on it, and the context
%% dropped, which the connection keeps alive. Returns once the peer opened:
%% the protocol headers, TLS and SASL where asked for, and `open` exchanged.
-spec connect(iodata(), 0..65535, connection_options(), timeout()) -> {ok, handle()} | failure().
connect(Host, Port, Options, Timeout) when is_map(Options) ->
    refusing(fun() ->
        Threads =
            case maps:get(worker_threads, Options, undefined) of
                undefined -> 1;
                N when is_integer(N), N >= 1 -> N;
                N -> erlang:error(badarg, [{worker_threads, N}])
            end,
        Deadline = deadline(Timeout),
        Built = connection_options(maps:remove(worker_threads, Options)),
        case ?NIF:context_owned(Threads) of
            {ok, Context} ->
                try
                    connecting(Context, Host, Port, Built, Deadline)
                after
                    ?NIF:drop(Context)
                end;
            Failure ->
                result(Failure)
        end
    end);
connect(_Host, _Port, Options, _Timeout) ->
    erlang:error(badarg, [Options]).

%% Connects on Context to Host and Port (Python's connect, the context the
%% caller's). The options are built and validated first, so a refused
%% configuration opens no socket.
-spec connection_connect(handle(), iodata(), 0..65535, connection_options(), timeout()) ->
    {ok, handle()} | failure().
connection_connect(Context, Host, Port, Options, Timeout) ->
    refusing(fun() ->
        Deadline = deadline(Timeout),
        connecting(Context, Host, Port, connection_options(Options), Deadline)
    end).

connecting(Context, Host, Port, Built, Deadline) ->
    op(?NIF:connection_connect(Context, Host, Port, Built), fun ?NIF:connection_connect_op_wait/1, Deadline).

%% What a connect would use: the options built and validated as a connect
%% does, every value read back (the defaults filled in, the password never),
%% as connection_get_options/1 reads a connection's.
-spec connection_options_validate(connection_options()) -> {ok, map()} | failure().
connection_options_validate(Options) ->
    refusing(fun() -> mapped(?NIF:connection_options_validate(connection_options(Options)), fun settings_out/1) end).

%% ---- the connection ----

-spec connection_begin(handle(), timeout()) -> {ok, handle()} | failure().
connection_begin(Connection, Timeout) -> connection_begin(Connection, #{}, Timeout).

%% Begins a session and returns once the peer answered with its `begin`.
-spec connection_begin(handle(), session_options(), timeout()) -> {ok, handle()} | failure().
connection_begin(Connection, Options, Timeout) ->
    Deadline = deadline(Timeout),
    Built = session_options(Options),
    op(?NIF:connection_begin(Connection, Built), fun ?NIF:connection_begin_op_wait/1, Deadline).

-spec connection_close(handle(), timeout()) -> ok | failure().
connection_close(Connection, Timeout) -> connection_close(Connection, undefined, undefined, Timeout).

%% Closes the connection, with Condition (an `amqp:...` symbol) and
%% Description where they are not `undefined`. Idempotent.
-spec connection_close(handle(), iodata() | undefined, iodata() | undefined, timeout()) -> ok | failure().
connection_close(Connection, Condition, Description, Timeout) ->
    Deadline = deadline(Timeout),
    op(?NIF:connection_close(Connection, Condition, Description), fun ?NIF:connection_close_op_wait/1, Deadline).

%% Waits until the connection leaves `open` and returns the state it left
%% to (connection_state/1's map): `closed` with the condition the peer's
%% `close` carried, or `failed` with why.
-spec connection_closed(handle(), timeout()) -> {ok, map()} | failure().
connection_closed(Connection, Timeout) ->
    Deadline = deadline(Timeout),
    mapped(
        op(?NIF:connection_closed(Connection), fun ?NIF:connection_closed_op_wait/1, Deadline),
        fun connection_state_out/1
    ).

%% #{kind := open | closing | closed | failed, usable := boolean(),
%% condition := condition() | undefined, failure := binary() | undefined}.
-spec connection_state(handle()) -> map() | failure().
connection_state(Connection) -> value(?NIF:connection_state(Connection), fun connection_state_out/1).

%% What the peer said in its `open`: #{container_id, hostname,
%% max_frame_size, channel_max, idle_time_out_ms (undefined: none),
%% offered_capabilities, desired_capabilities, outgoing_frame_size}.
-spec connection_remote(handle()) -> map() | failure().
connection_remote(Connection) -> value(?NIF:connection_remote(Connection), fun(Remote) -> Remote end).

%% Every value the connection was made with (connection_options_validate/1's
%% map); the TLS terms were spent building it.
-spec connection_get_options(handle()) -> map() | failure().
connection_get_options(Connection) -> value(?NIF:connection_get_options(Connection), fun settings_out/1).

%% ---- the session ----

-spec session_attach(handle(), iodata(), sender | receiver, iodata() | undefined, timeout()) ->
    {ok, handle()} | failure().
session_attach(Session, Name, Role, Address, Timeout) ->
    session_attach(Session, Name, Role, Address, #{}, Timeout).

%% Attaches a link named Name in Role and returns once the peer answered
%% with its `attach`. A sender names a target and a receiver a source:
%% Address is that terminus's address, `undefined` for none, or the options'
%% `target` (`source`) is the whole terminus; `dynamic` asks the peer to
%% create the node. The other end's terminus is the library's default
%% unless the options give it.
-spec session_attach(handle(), iodata(), sender | receiver, iodata() | undefined, link_options(), timeout()) ->
    {ok, handle()} | failure().
session_attach(Session, Name, Role, Address, Options, Timeout) ->
    refusing(fun() ->
        Deadline = deadline(Timeout),
        Built = link_options(Name, Role, Address, Options),
        op(?NIF:session_attach(Session, Built), fun ?NIF:session_attach_op_wait/1, Deadline)
    end).

%% What an attach of these arguments would send: the link options built and
%% validated as an attach does, every value read back.
-spec link_options_validate(iodata(), sender | receiver, iodata() | undefined, link_options()) ->
    {ok, map()} | failure().
link_options_validate(Name, Role, Address, Options) ->
    refusing(fun() ->
        mapped(?NIF:link_options_validate(link_options(Name, Role, Address, Options)), fun link_settings_out/1)
    end).

%% What a begin of these session options would send: the options built as
%% connection_begin/3 builds them, every value read back (#{incoming_window,
%% outgoing_window, handle_max, offered_capabilities,
%% desired_capabilities}).
-spec session_options_new(session_options()) -> {ok, map()} | failure().
session_options_new(Options) ->
    Built =
        case session_options(Options) of
            undefined -> #{};
            O -> O
        end,
    mapped(?NIF:session_options_new(Built), fun same/1).

%% Replenishes the incoming window and tells the peer; Echo asks for its
%% `flow` back.
-spec session_flow(handle(), boolean(), timeout()) -> ok | failure().
session_flow(Session, Echo, Timeout) when is_boolean(Echo) ->
    Deadline = deadline(Timeout),
    op(?NIF:session_flow(Session, Echo), fun ?NIF:session_flow_op_wait/1, Deadline);
session_flow(_Session, Echo, _Timeout) ->
    erlang:error(badarg, [Echo]).

-spec session_end(handle(), timeout()) -> ok | failure().
session_end(Session, Timeout) -> session_end(Session, undefined, undefined, Timeout).

%% Ends the session, with a condition where it is not `undefined`.
%% Idempotent.
-spec session_end(handle(), iodata() | undefined, iodata() | undefined, timeout()) -> ok | failure().
session_end(Session, Condition, Description, Timeout) ->
    Deadline = deadline(Timeout),
    op(?NIF:session_end(Session, Condition, Description), fun ?NIF:session_end_op_wait/1, Deadline).

%% The channel this session writes into every frame it sends.
-spec session_outgoing_channel(handle()) -> non_neg_integer() | failure().
session_outgoing_channel(Session) -> result(?NIF:session_outgoing_channel(Session)).

%% The channel the peer writes into every frame it sends, `undefined` before
%% its `begin`.
-spec session_incoming_channel(handle()) -> non_neg_integer() | undefined | failure().
session_incoming_channel(Session) -> read(fun() -> ?NIF:session_incoming_channel(Session) end, fun same/1).

%% #{kind := beginning | begun | ending | discarding | ended, usable,
%% discarding, condition}.
-spec session_get_state(handle()) -> map() | failure().
session_get_state(Session) -> read(fun() -> ?NIF:session_get_state(Session) end, fun session_state_out/1).

%% The six flow-control variables of Part 2 section 2.5.6 and
%% `seen_remote_begin`, `may_send`, `wire_next_incoming_id`.
-spec session_windows(handle()) -> map() | failure().
session_windows(Session) -> read(fun() -> ?NIF:session_windows(Session) end, fun same/1).

%% Whether the session window has room for a frame.
-spec session_may_send(handle()) -> boolean() | failure().
session_may_send(Session) -> read(fun() -> ?NIF:session_may_send(Session) end, fun same/1).

%% The session's next event, #{kind := ended, error := condition() |
%% undefined}; `eof` after the last.
-spec session_next_event(handle(), timeout()) -> {ok, map()} | eof | failure().
session_next_event(Session, Timeout) ->
    Deadline = deadline(Timeout),
    result(weida_core:take(?NIF, Session, session_event(Session), Deadline)).

%% The session's events as messages to To (a pid or a registered name),
%% from a process of its own: {weida_amqp_session_event, Session, {ok,
%% Event}} for each, then {weida_amqp_session_event, Session, End} with what
%% session_next_event/2 ends with (`eof` or the failure). It ends then, when
%% To exits, or at deliver_stop/1.
-spec session_events_deliver(handle(), pid() | atom()) -> {ok, pid()}.
session_events_deliver(Session, To) ->
    weida_core:deliver(?NIF, Session, session_event(Session), pid(To), weida_amqp_session_event).

session_event(Session) ->
    fun() -> session_event_out(?NIF:session_next_event(Session)) end.

%% ---- the link: credit ----

%% A receiver: grants credit for Credit more messages. Sets rather than
%% adds: granting 10 twice grants 10. Nothing arrives before it.
-spec link_grant_credit(handle(), non_neg_integer(), timeout()) -> ok | failure().
link_grant_credit(Link, Credit, Timeout) ->
    Deadline = deadline(Timeout),
    op(?NIF:link_grant_credit(Link, Credit), fun ?NIF:link_grant_credit_op_wait/1, Deadline).

%% A receiver: asks the sender to consume the credit that is left and report.
-spec link_drain(handle(), timeout()) -> ok | failure().
link_drain(Link, Timeout) ->
    Deadline = deadline(Timeout),
    op(?NIF:link_drain(Link), fun ?NIF:link_drain_op_wait/1, Deadline).

%% A receiver: stops the link with flow(link-credit=0, echo=true).
-spec link_stop(handle(), timeout()) -> ok | failure().
link_stop(Link, Timeout) ->
    Deadline = deadline(Timeout),
    op(?NIF:link_stop(Link), fun ?NIF:link_stop_op_wait/1, Deadline).

%% A receiver: grows the session's incoming window back and tells the peer.
-spec link_replenish_session_window(handle(), timeout()) -> ok | failure().
link_replenish_session_window(Link, Timeout) ->
    Deadline = deadline(Timeout),
    op(?NIF:link_replenish_session_window(Link), fun ?NIF:link_replenish_session_window_op_wait/1, Deadline).

%% ---- the link: settling ----

%% A receiver: accepts a delivery.
-spec link_accept(handle(), non_neg_integer(), timeout()) -> ok | failure().
link_accept(Link, DeliveryId, Timeout) ->
    Deadline = deadline(Timeout),
    op(?NIF:link_accept(Link, DeliveryId), fun ?NIF:link_accept_op_wait/1, Deadline).

-spec link_reject(handle(), non_neg_integer(), timeout()) -> ok | failure().
link_reject(Link, DeliveryId, Timeout) -> link_reject(Link, DeliveryId, undefined, undefined, Timeout).

%% A receiver: rejects a delivery as invalid and unprocessable, with a
%% condition where it is not `undefined`.
-spec link_reject(handle(), non_neg_integer(), iodata() | undefined, iodata() | undefined, timeout()) ->
    ok | failure().
link_reject(Link, DeliveryId, Condition, Description, Timeout) ->
    Deadline = deadline(Timeout),
    op(?NIF:link_reject(Link, DeliveryId, Condition, Description), fun ?NIF:link_reject_op_wait/1, Deadline).

%% A receiver: releases a delivery, available again and not counted.
-spec link_release(handle(), non_neg_integer(), timeout()) -> ok | failure().
link_release(Link, DeliveryId, Timeout) ->
    Deadline = deadline(Timeout),
    op(?NIF:link_release(Link, DeliveryId), fun ?NIF:link_release_op_wait/1, Deadline).

%% A receiver: makes a delivery available again with a note; each flag
%% `undefined` leaves the node's policy in charge.
-spec link_modify(handle(), non_neg_integer(), boolean() | undefined, boolean() | undefined, timeout()) ->
    ok | failure().
link_modify(Link, DeliveryId, DeliveryFailed, UndeliverableHere, Timeout) ->
    Deadline = deadline(Timeout),
    op(
        ?NIF:link_modify(Link, DeliveryId, tristate(DeliveryFailed), tristate(UndeliverableHere)),
        fun ?NIF:link_modify_op_wait/1,
        Deadline
    ).

%% Settles the deliveries First to Last with one `disposition` of Outcome:
%% `accepted`, `rejected`, `released` or `modified`, or a map with `name`
%% and a rejection's `condition` and `description` or a modification's
%% `delivery_failed`, `undeliverable_here` and `message_annotations`.
-spec link_settle(handle(), non_neg_integer(), non_neg_integer(), disposition(), timeout()) -> ok | failure().
link_settle(Link, First, Last, Outcome, Timeout) ->
    refusing(fun() ->
        Deadline = deadline(Timeout),
        op(?NIF:link_settle(Link, First, Last, disposition(Outcome)), fun ?NIF:link_settle_op_wait/1, Deadline)
    end).

%% Waits for the terminal state of a delivery this end sent. 'Configuration'
%% for a delivery this end does not hold (settled on send, already settled,
%% never sent from here): an answer that cannot arrive is not waited for.
-spec link_settled(handle(), non_neg_integer(), timeout()) -> {ok, outcome()} | failure().
link_settled(Link, DeliveryId, Timeout) ->
    settled(Link, DeliveryId, deadline(Timeout)).

settled(Link, DeliveryId, Deadline) ->
    mapped(op(?NIF:link_settled(Link, DeliveryId), fun ?NIF:link_settled_op_wait/1, Deadline), fun outcome_out/1).

%% ---- the link: sending ----

%% A sender: sends Message (a map, or the bytes of one data section) and
%% returns its terminal state, the outcome the peer committed to;
%% `undefined` on a link that settles on send, where no answer is coming. A
%% send that times out once the message is on the wire carries its
%% `delivery_id`, for link_settled/3.
-spec link_send(handle(), message(), timeout()) -> {ok, outcome() | undefined} | failure().
link_send(Link, Message, Timeout) ->
    refusing(fun() ->
        Deadline = deadline(Timeout),
        Built = message(Message),
        sent(Link, op(?NIF:link_send(Link, Built), fun ?NIF:link_send_op_wait/1, Deadline), Deadline)
    end).

%% A sender: sends Message without waiting for its outcome: #{delivery_id,
%% delivery_tag, frames, settled}, for link_settled/3.
-spec link_send_nowait(handle(), message(), timeout()) -> {ok, map()} | failure().
link_send_nowait(Link, Message, Timeout) ->
    refusing(fun() ->
        Deadline = deadline(Timeout),
        Built = message(Message),
        op(?NIF:link_send(Link, Built), fun ?NIF:link_send_op_wait/1, Deadline)
    end).

%% A sender: sends an encoded message as its octets (a forwarder's send: the
%% bare message is not encoded again) and returns as link_send/3 does.
-spec link_send_payload(handle(), iodata(), timeout()) -> {ok, outcome() | undefined} | failure().
link_send_payload(Link, Octets, Timeout) ->
    Deadline = deadline(Timeout),
    sent(Link, op(?NIF:link_send_payload(Link, Octets), fun ?NIF:link_send_payload_op_wait/1, Deadline), Deadline).

sent(_Link, {ok, #{settled := true}}, _Deadline) ->
    {ok, undefined};
sent(Link, {ok, #{delivery_id := Id}}, Deadline) ->
    case settled(Link, Id, Deadline) of
        {error, #{kind := 'Timeout'} = Error} -> {error, Error#{delivery_id => Id}};
        Settled -> Settled
    end;
sent(_Link, Failure, _Deadline) ->
    Failure.

%% ---- the link: detaching ----

-spec link_detach(handle(), timeout()) -> ok | failure().
link_detach(Link, Timeout) -> link_detach(Link, true, undefined, undefined, Timeout).

%% Detaches the link: Closed `true` closes it, `false` keeps the terminus
%% (Part 2 section 2.6.4); with a condition where it is not `undefined`.
%% Idempotent.
-spec link_detach(handle(), boolean(), iodata() | undefined, iodata() | undefined, timeout()) ->
    ok | failure().
link_detach(Link, Closed, Condition, Description, Timeout) ->
    Deadline = deadline(Timeout),
    op(?NIF:link_detach(Link, Closed, Condition, Description), fun ?NIF:link_detach_op_wait/1, Deadline).

%% ---- the link: reads ----

%% The link's name, its identity between the two containers.
-spec link_name(handle()) -> binary() | failure().
link_name(Link) -> result(?NIF:link_name(Link)).

-spec link_role(handle()) -> sender | receiver | failure().
link_role(Link) ->
    case ?NIF:link_role(Link) of
        Role when is_integer(Role) -> name(role, Role);
        Failure -> result(Failure)
    end.

%% Our handle: the number this end writes into every frame it sends.
-spec link_output_handle(handle()) -> non_neg_integer() | failure().
link_output_handle(Link) -> result(?NIF:link_output_handle(Link)).

%% The peer's handle, `undefined` before its `attach`.
-spec link_input_handle(handle()) -> non_neg_integer() | undefined | failure().
link_input_handle(Link) -> read(fun() -> ?NIF:link_input_handle(Link) end, fun same/1).

%% #{kind := attaching | attached | detaching | detached, usable, condition}.
-spec link_get_state(handle()) -> map() | failure().
link_get_state(Link) -> read(fun() -> ?NIF:link_get_state(Link) end, fun link_state_out/1).

%% What the answering `attach` said, `undefined` before it: the settle
%% modes in force (`snd_settle_mode`, `rcv_settle_mode`), the termini the
%% peer created (`remote_source`, `remote_target`, and their addresses as
%% `source_address`, `target_address`), its `max_message_size` (`undefined`:
%% none) and `offered_capabilities`.
-spec link_negotiated(handle()) -> map() | undefined | failure().
link_negotiated(Link) -> read(fun() -> ?NIF:link_negotiated(Link) end, fun negotiated_out/1).

%% The source the peer's `attach` carried, `undefined` before it.
-spec link_remote_source(handle()) -> map() | undefined | failure().
link_remote_source(Link) -> read(fun() -> ?NIF:link_remote_source(Link) end, fun source_out/1).

%% The target the peer's `attach` carried, `undefined` before it.
-spec link_remote_target(handle()) -> map() | undefined | failure().
link_remote_target(Link) -> read(fun() -> ?NIF:link_remote_target(Link) end, fun target_out/1).

%% The link's credit: #{delivery_count, link_credit, available, drain, role,
%% delivery_limit, may_send}.
-spec link_credit(handle()) -> map() | failure().
link_credit(Link) -> read(fun() -> ?NIF:link_credit(Link) end, fun credit_out/1).

%% Whether a message could go out now: attached, link credit, and room in
%% the session window.
-spec link_may_send(handle()) -> boolean() | failure().
link_may_send(Link) -> read(fun() -> ?NIF:link_may_send(Link) end, fun same/1).

%% The deliveries this end holds state for: #{delivery_id, delivery_tag,
%% ours, theirs (outcomes or `undefined`), settled_here, settled_there}.
-spec link_unsettled(handle()) -> [map()] | failure().
link_unsettled(Link) ->
    read(fun() -> ?NIF:link_unsettled(Link) end, fun(Pending) -> [pending_out(P) || P <- Pending] end).

%% ---- the link: receiving ----

%% A receiver: the next delivery; `eof` once the link detached and every
%% delivery was taken. A wait that times out ('Timeout') leaves the link
%% usable and loses nothing.
-spec link_next_delivery(handle(), timeout()) -> {ok, delivery()} | eof | failure().
link_next_delivery(Link, Timeout) ->
    Deadline = deadline(Timeout),
    result(weida_core:take(weida_amqp_deliveries, Link, delivery(Link), Deadline)).

%% The link's next event: #{kind := delivery, delivery}, #{kind := outcome,
%% delivery_id, outcome, settled}, #{kind := flow, credit} or #{kind :=
%% detached, error}; `eof` after the last. Reading an outcome here takes it,
%% so a sender's outcomes are read either here or by link_send/3 and
%% link_settled/3.
-spec link_next_event(handle(), timeout()) -> {ok, map()} | eof | failure().
link_next_event(Link, Timeout) ->
    Deadline = deadline(Timeout),
    result(weida_core:take(?NIF, Link, link_event(Link), Deadline)).

%% The link's deliveries as messages to To (a pid or a registered name),
%% from a process of its own: {weida_amqp_delivery, Link, {ok, Delivery}}
%% for each, then {weida_amqp_delivery, Link, End} with what
%% link_next_delivery/2 ends with (`eof` or the failure). It ends then, when
%% To exits, or at deliver_stop/1.
-spec link_deliver(handle(), pid() | atom()) -> {ok, pid()}.
link_deliver(Link, To) ->
    weida_core:deliver(weida_amqp_deliveries, Link, delivery(Link), pid(To), weida_amqp_delivery).

%% The link's events as messages, as link_deliver/2 sends its deliveries:
%% {weida_amqp_link_event, Link, Result}.
-spec link_events_deliver(handle(), pid() | atom()) -> {ok, pid()}.
link_events_deliver(Link, To) ->
    weida_core:deliver(?NIF, Link, link_event(Link), pid(To), weida_amqp_link_event).

%% Stops a delivering process: once this returned it sends nothing more,
%% and what it took but had not sent is the next one taken.
-spec deliver_stop(pid()) -> ok.
deliver_stop(Pump) -> weida_core:stop(Pump).

delivery(Link) ->
    fun() -> result(?NIF:link_next_delivery(Link)) end.

link_event(Link) ->
    fun() -> link_event_out(?NIF:link_next_event(Link)) end.

%% ---- deliveries and messages ----

%% The sections of a delivery's payload, decoded (message_decode/1).
-spec delivery_sections(delivery()) -> {ok, sections()} | failure().
delivery_sections(#{payload := Payload}) -> message_decode(Payload);
delivery_sections(Other) -> erlang:error(badarg, [Other]).

%% The body: the bytes of its data sections joined, the value of an
%% amqp-value, the list of the amqp-sequence sections, `undefined` for none
%% (sections/1's `body_kind` says which). 'Decode' for a payload that does
%% not decode, which leaves the delivery settleable.
-spec delivery_body(delivery()) -> term() | failure().
delivery_body(Delivery) -> section(Delivery, body).

%% #{durable, priority, ttl_ms, first_acquirer, delivery_count}, or
%% `undefined` without a header section.
-spec delivery_header(delivery()) -> map() | undefined | failure().
delivery_header(Delivery) -> section(Delivery, header).

%% The properties that were present, or `undefined` for none.
-spec delivery_properties(delivery()) -> map() | undefined | failure().
delivery_properties(Delivery) -> section(Delivery, properties).

-spec delivery_application_properties(delivery()) -> map() | undefined | failure().
delivery_application_properties(Delivery) -> section(Delivery, application_properties).

-spec delivery_message_annotations(delivery()) -> map() | undefined | failure().
delivery_message_annotations(Delivery) -> section(Delivery, message_annotations).

-spec delivery_delivery_annotations(delivery()) -> map() | undefined | failure().
delivery_delivery_annotations(Delivery) -> section(Delivery, delivery_annotations).

-spec delivery_footer(delivery()) -> map() | undefined | failure().
delivery_footer(Delivery) -> section(Delivery, footer).

%% The octets of the bare message (properties, application properties and
%% the body, exactly as they arrived): what a signature covers.
-spec delivery_bare_message(delivery()) -> binary() | failure().
delivery_bare_message(Delivery) -> section(Delivery, bare_message).

section(Delivery, Key) ->
    case delivery_sections(Delivery) of
        {ok, #{Key := Value}} -> Value;
        Failure -> Failure
    end.

%% The octets a send of Message puts on the wire.
-spec message_encode(message()) -> {ok, binary()} | failure().
message_encode(Message) ->
    refusing(fun() -> result(?NIF:message_encode(message(Message))) end).

%% The sections of an encoded message ('Decode' where it does not decode).
-spec message_decode(iodata()) -> {ok, sections()} | failure().
message_decode(Octets) ->
    mapped(?NIF:message_decode(Octets), fun sections_out/1).

%% A source as the library encodes it (`to_value`).
-spec source_encode(source()) -> {ok, binary()} | failure().
source_encode(Source) ->
    refusing(fun() -> result(?NIF:source_encode(terminus(source, Source))) end).

%% An encoded source read back with every field (`from_value`).
-spec source_decode(iodata()) -> {ok, map()} | failure().
source_decode(Octets) ->
    mapped(?NIF:source_decode(Octets), fun source_out/1).

-spec target_encode(target()) -> {ok, binary()} | failure().
target_encode(Target) ->
    refusing(fun() -> result(?NIF:target_encode(terminus(target, Target))) end).

-spec target_decode(iodata()) -> {ok, map()} | failure().
target_decode(Octets) ->
    mapped(?NIF:target_decode(Octets), fun target_out/1).

%% The outcome a settle of Disposition would send, read back: its two
%% questions answered by the library (`may_be_redelivered`,
%% `increments_delivery_count`).
-spec outcome_new(disposition()) -> {ok, outcome()} | failure().
outcome_new(Disposition) ->
    refusing(fun() -> mapped(?NIF:outcome_new(disposition(Disposition)), fun outcome_out/1) end).

%% ---- values in: checked and normalized for the NIF ----

connection_options(Options) ->
    O = defined(Options),
    known(O, [
        container_id,
        hostname,
        max_frame_size,
        channel_max,
        idle_time_out_ms,
        sasl_user,
        sasl_password,
        sasl_anonymous,
        sasl_external,
        handshake_timeout_ms,
        tls,
        tls_mode,
        tls_server_name,
        offered_capabilities,
        desired_capabilities,
        close_budget_ms,
        write_timeout_ms,
        max_resolved_addresses
    ]),
    Base = maps:fold(fun connection_option/3, #{container_id => ?CONTAINER_ID}, O),
    WithSasl =
        case sasl(O) of
            undefined -> Base;
            Sasl -> Base#{sasl => Sasl}
        end,
    case O of
        #{tls_mode := Mode} ->
            WithSasl#{tls_mode => choice(tls_mode, "a TLS mode", Mode, [layered, direct])};
        #{tls := _} ->
            % `amqps`: TLS from the first octet, as on port 5671.
            WithSasl#{tls_mode => number(tls_mode, direct)};
        #{} ->
            WithSasl
    end.

connection_option(Key, Value, Acc) when
    Key =:= container_id; Key =:= hostname; Key =:= tls_server_name
->
    Acc#{Key => Value};
connection_option(idle_time_out_ms, Ms, Acc) ->
    % Zero is unset on the wire, so it is unset here: no idle time-out.
    case non_neg(idle_time_out_ms, Ms) of
        0 -> Acc#{idle_time_out_ms => -1};
        N -> Acc#{idle_time_out_ms => N}
    end;
connection_option(Key, N, Acc) when
    Key =:= max_frame_size;
    Key =:= channel_max;
    Key =:= handshake_timeout_ms;
    Key =:= close_budget_ms;
    Key =:= write_timeout_ms;
    Key =:= max_resolved_addresses
->
    Acc#{Key => non_neg(Key, N)};
connection_option(Key, List, Acc) when Key =:= offered_capabilities; Key =:= desired_capabilities ->
    Acc#{Key => texts(Key, List)};
connection_option(tls, Tls, Acc) ->
    Acc#{tls => weida_core_tls:terms(Tls)};
connection_option(_Key, _Value, Acc) ->
    % tls_mode and the SASL keys, which sasl/1 and the caller read.
    Acc.

%% The one SASL mechanism the options ask for, or `undefined` for none:
%% AMQP chooses one and does not negotiate, so two are refused.
sasl(O) ->
    Anonymous = flag(sasl_anonymous, maps:get(sasl_anonymous, O, false)),
    User = maps:get(sasl_user, O, undefined),
    Password = maps:get(sasl_password, O, undefined),
    External = maps:get(sasl_external, O, false),
    Chosen = [
        Name
     || {Name, true} <- [
            {"ANONYMOUS", Anonymous},
            {"PLAIN", User =/= undefined orelse Password =/= undefined},
            {"EXTERNAL", External =/= false}
        ]
    ],
    case Chosen of
        [_, _ | _] ->
            refuse([
                lists:join(" and ", Chosen),
                " are different SASL mechanisms; AMQP chooses one and does not negotiate: "
                "sasl_anonymous, a username with a password, or sasl_external are two different "
                "mechanisms"
            ]);
        ["PLAIN"] when User =:= undefined; Password =:= undefined ->
            refuse(
                io_lib:format("PLAIN needs both a username and a password; got user=~p password=~p", [
                    User =/= undefined, Password =/= undefined
                ])
            );
        ["PLAIN"] ->
            {plain, User, Password};
        ["ANONYMOUS"] ->
            anonymous;
        ["EXTERNAL"] when External =:= true ->
            {external, undefined};
        ["EXTERNAL"] ->
            {external, External};
        [] ->
            undefined
    end.

session_options(Options) ->
    O = defined(Options),
    known(O, [incoming_window, outgoing_window, handle_max, offered_capabilities, desired_capabilities]),
    case map_size(O) of
        0 ->
            undefined;
        _ ->
            maps:map(
                fun
                    (Key, List) when Key =:= offered_capabilities; Key =:= desired_capabilities ->
                        texts(Key, List);
                    (Key, N) ->
                        non_neg(Key, N)
                end,
                O
            )
    end.

%% The link options of an attach. The role decides which terminus the
%% address goes in: "the link is always considered to be between the source
%% as described by the sender and the target as described by the receiver".
link_options(Name, Role, Address, Options) ->
    RoleNumber = choice_text(
        role,
        Role,
        [sender, receiver],
        "~p is not a role; Part 2 section 2.7.3 names two: sender, receiver"
    ),
    O = defined(Options),
    known(O, [
        snd_settle_mode,
        rcv_settle_mode,
        max_message_size,
        dynamic,
        source,
        target,
        initial_delivery_count,
        offered_capabilities,
        desired_capabilities
    ]),
    Dynamic = flag(dynamic, maps:get(dynamic, O, false)),
    {OwnKey, OtherKey} =
        case Role of
            sender -> {target, source};
            receiver -> {source, target}
        end,
    Own =
        case O of
            #{OwnKey := Whole} when Address =/= undefined; Dynamic ->
                % The address and `dynamic` name the terminus of this end,
                % which was given whole too.
                erlang:error(badarg, [{OwnKey, Whole}]);
            #{OwnKey := Whole} ->
                terminus(OwnKey, Whole);
            #{} when Dynamic ->
                % A dynamic terminus asks the peer to create a node and report
                % its address, so an address given is not the one it will use.
                #{dynamic => true};
            #{} when Address =:= undefined ->
                #{};
            #{} ->
                #{address => Address}
        end,
    maps:fold(
        fun
            (Key, _, Acc) when Key =:= OwnKey; Key =:= dynamic ->
                Acc;
            (Key, Terminus, Acc) when Key =:= OtherKey ->
                Acc#{Key => terminus(Key, Terminus)};
            (snd_settle_mode, Mode, Acc) ->
                Acc#{
                    snd_settle_mode => choice_text(
                        snd_settle_mode,
                        Mode,
                        [unsettled, settled, mixed],
                        "~p is not a snd-settle-mode; Part 2 section 2.7.3 names three: unsettled, settled, mixed"
                    )
                };
            (rcv_settle_mode, Mode, Acc) ->
                Acc#{
                    rcv_settle_mode => choice_text(
                        rcv_settle_mode,
                        Mode,
                        [first, second],
                        "~p is not a rcv-settle-mode; Part 2 section 2.7.3 names two: first, second"
                    )
                };
            (Key, List, Acc) when Key =:= offered_capabilities; Key =:= desired_capabilities ->
                Acc#{Key => texts(Key, List)};
            (Key, N, Acc) ->
                Acc#{Key => non_neg(Key, N)}
        end,
        #{name => Name, role => RoleNumber, own => Own},
        O
    ).

-define(TERMINUS_KEYS, [address, durable, expiry_policy, timeout, dynamic, dynamic_node_properties, capabilities]).
-define(SOURCE_KEYS, [distribution_mode, filter, default_outcome, outcomes | ?TERMINUS_KEYS]).

%% A source or a target as the NIF builds it: the names as the header's
%% integers, the AMQP values encoded.
terminus(Kind, Terminus) when is_map(Terminus) ->
    T = defined(Terminus),
    known(
        T,
        case Kind of
            source -> ?SOURCE_KEYS;
            target -> ?TERMINUS_KEYS
        end
    ),
    maps:map(fun terminus_field/2, T);
terminus(_Kind, Other) ->
    erlang:error(badarg, [Other]).

terminus_field(address, Address) ->
    Address;
terminus_field(durable, Durable) ->
    choice(durability, "a terminus durability", Durable, [none, configuration, unsettled_state]);
terminus_field(expiry_policy, Policy) ->
    choice(expiry_policy, "an expiry policy", Policy, [link_detach, session_end, connection_close, never]);
terminus_field(distribution_mode, Mode) ->
    choice(distribution_mode, "a distribution mode", Mode, [move, copy]);
terminus_field(timeout, Seconds) ->
    non_neg(timeout, Seconds);
terminus_field(dynamic, Dynamic) ->
    flag(dynamic, Dynamic);
terminus_field(Key, Map) when Key =:= dynamic_node_properties; Key =:= filter ->
    encoded_map(Key, Map);
terminus_field(default_outcome, Value) ->
    weida_amqp_value:encode(Value);
terminus_field(Key, List) when Key =:= outcomes; Key =:= capabilities ->
    texts(Key, List).

-define(MESSAGE_KEYS, [
    body,
    text,
    value,
    data,
    sequence,
    durable,
    priority,
    ttl_ms,
    first_acquirer,
    delivery_count,
    message_id,
    correlation_id,
    user_id,
    to,
    subject,
    reply_to,
    content_type,
    content_encoding,
    group_id,
    reply_to_group_id,
    group_sequence,
    absolute_expiry_time,
    creation_time,
    application_properties,
    message_annotations,
    delivery_annotations,
    footer
]).

%% A message as the NIF builds it: `body` {data, Bytes}, {value, Encoded},
%% {data_sections, [Bytes]} or {sequence, [EncodedList]}; `durable` given
%% exactly when there is a header section (any header field set, or
%% durable true), so the defaults send none.
message(Message) when is_map(Message) ->
    M = defined(Message),
    known(M, ?MESSAGE_KEYS),
    Body = body(M),
    Fields = maps:without([body, text, value, data, sequence], M),
    Header =
        flag(durable, maps:get(durable, Fields, false)) orelse
            lists:any(fun(Key) -> is_map_key(Key, Fields) end, [priority, ttl_ms, first_acquirer, delivery_count]),
    WithHeader =
        case Header of
            true -> Fields#{durable => maps:get(durable, Fields, false)};
            false -> maps:remove(durable, Fields)
        end,
    (maps:map(fun message_field/2, WithHeader))#{body => Body};
message(Body) when is_binary(Body); is_list(Body) ->
    message(#{body => Body});
message(Other) ->
    erlang:error(badarg, [Other]).

%% The body, exactly one of: `body`, the bytes of one data section (with
%% `text => true` the text as an amqp-value string); `value`, any value as
%% an amqp-value; `data`, data sections, each kept as its own (the
%% boundaries are part of the message); `sequence`, amqp-sequence sections,
%% each a list. `data => []` is a message without a body.
body(M) ->
    Text = flag(text, maps:get(text, M, false)),
    Chosen = maps:with([body, value, data, sequence], M),
    map_size(Chosen) =:= 1 orelse erlang:error(badarg, [M]),
    case Chosen of
        #{body := Body} when Text ->
            {value, weida_amqp_value:encode(unicode:characters_to_binary(Body))};
        #{body := Body} ->
            {data, Body};
        #{value := Value} when not Text ->
            {value, weida_amqp_value:encode(Value)};
        #{data := Sections} when not Text, is_list(Sections) ->
            {data_sections, Sections};
        #{sequence := Sections} when not Text, is_list(Sections) ->
            {sequence, [sequence_section(S) || S <- Sections]};
        _ ->
            % None, two, or `text` with a body that is not one data section.
            erlang:error(badarg, [M])
    end.

sequence_section(List) when is_list(List) -> weida_amqp_value:encode(List);
sequence_section(Other) -> erlang:error(badarg, [{sequence, Other}]).

message_field(Key, Flag) when Key =:= durable; Key =:= first_acquirer ->
    flag(Key, Flag);
message_field(Key, N) when
    Key =:= priority; Key =:= ttl_ms; Key =:= delivery_count; Key =:= group_sequence
->
    non_neg(Key, N);
message_field(Key, Ms) when Key =:= absolute_expiry_time; Key =:= creation_time ->
    is_integer(Ms) orelse erlang:error(badarg, [{Key, Ms}]),
    Ms;
message_field(Key, Id) when Key =:= message_id; Key =:= correlation_id ->
    identifier(Key, Id);
message_field(application_properties, Properties) ->
    application_properties(Properties);
message_field(Key, Map) when
    Key =:= message_annotations; Key =:= delivery_annotations; Key =:= footer
->
    encoded_map(Key, Map);
message_field(_Key, Value) ->
    % user_id and the text properties, which the NIF checks.
    Value.

%% A message-id or a correlation-id in its four types.
identifier(_Key, N) when is_integer(N), N >= 0 -> N;
identifier(_Key, Text) when is_binary(Text) -> Text;
identifier(_Key, {binary, _Bytes} = Binary) -> Binary;
identifier(_Key, {uuid, <<_:16/binary>>} = Uuid) -> Uuid;
identifier(Key, Other) -> erlang:error(badarg, [{Key, Other}]).

%% Application properties as [{Key, Encoded}], in the order of a list given.
application_properties(Map) when is_map(Map) ->
    application_properties(maps:to_list(Map));
application_properties(List) when is_list(List) ->
    [
        case Pair of
            {Key, Value} when is_binary(Key); is_list(Key) -> {Key, weida_amqp_value:encode(Value)};
            _ -> erlang:error(badarg, [{application_properties, Pair}])
        end
     || Pair <- List
    ];
application_properties(Other) ->
    erlang:error(badarg, [{application_properties, Other}]).

%% An outcome as a settle sends it: the four names and nothing else.
disposition(Name) when is_atom(Name) ->
    disposition(#{name => Name});
disposition(#{name := Name} = Disposition) ->
    D = defined(Disposition),
    known(D, [name, condition, description, delivery_failed, undeliverable_here, message_annotations]),
    Kind =
        case Name of
            received ->
                refuse(
                    "`received` is not an outcome: it is the one non-terminal delivery state and "
                    "describes how far a partial body got, so settling with it would be settling on a "
                    "progress report"
                );
            _ ->
                choice_text(
                    outcome,
                    Name,
                    [accepted, rejected, released, modified],
                    "~p is not a delivery outcome; Part 3 section 3.4 names four: accepted, rejected, "
                    "released, modified"
                )
        end,
    case Name of
        rejected ->
            case D of
                #{condition := Condition} ->
                    #{kind => Kind, condition => Condition, description => maps:get(description, D, undefined)};
                #{} ->
                    #{kind => Kind}
            end;
        modified ->
            Modified = #{
                kind => Kind,
                delivery_failed => tristate(maps:get(delivery_failed, D, undefined)),
                undeliverable_here => tristate(maps:get(undeliverable_here, D, undefined))
            },
            case D of
                #{message_annotations := Annotations} ->
                    Modified#{message_annotations => encoded_map(message_annotations, Annotations)};
                #{} ->
                    Modified
            end;
        _ ->
            #{kind => Kind}
    end;
disposition(Other) ->
    erlang:error(badarg, [Other]).

%% `undefined` is the ABI's none (-1): the specification gives these flags
%% no default, and unset is not `false`.
tristate(undefined) -> -1;
tristate(true) -> 1;
tristate(false) -> 0;
tristate(Other) -> erlang:error(badarg, [Other]).

%% The encoding of a map-valued section (annotations, a footer, a filter):
%% binary keys are symbols.
encoded_map(_Key, Map) when is_map(Map) -> weida_amqp_value:encode(Map, true);
encoded_map(Key, Other) -> erlang:error(badarg, [{Key, Other}]).

%% The header's constant of a name of Names, or 'Configuration' naming them
%% (a name outside the set is refused, never defaulted).
choice(Table, What, Value, Names) ->
    Listed = lists:join(", ", [atom_to_list(N) || N <- Names]),
    choice_text(Table, Value, Names, ["~p is not ", What, "; the names are: ", Listed]).

choice_text(Table, Value, Names, Format) ->
    case is_atom(Value) andalso lists:member(Value, Names) of
        true -> number(Table, Value);
        false -> refuse(io_lib:format(lists:flatten(Format), [Value]))
    end.

%% A map without its `undefined` values; badarg for another term.
defined(Map) when is_map(Map) -> maps:filter(fun(_Key, Value) -> Value =/= undefined end, Map);
defined(Other) -> erlang:error(badarg, [Other]).

known(Map, Known) ->
    maps:foreach(
        fun(Key, Value) -> lists:member(Key, Known) orelse erlang:error(badarg, [{Key, Value}]) end,
        Map
    ).

non_neg(_Key, N) when is_integer(N), N >= 0 -> N;
non_neg(Key, Value) -> erlang:error(badarg, [{Key, Value}]).

flag(_Key, Flag) when is_boolean(Flag) -> Flag;
flag(Key, Value) -> erlang:error(badarg, [{Key, Value}]).

%% A list of strings; one string alone is not a list of them.
texts(_Key, List) when is_list(List) ->
    [
        case is_binary(Text) orelse is_list(Text) of
            true -> Text;
            false -> erlang:error(badarg, [List])
        end
     || Text <- List
    ];
texts(Key, Other) ->
    erlang:error(badarg, [{Key, Other}]).

pid(To) ->
    Pid =
        case To of
            Name when is_atom(Name) andalso Name =/= undefined -> whereis(Name);
            _ -> To
        end,
    is_pid(Pid) orelse erlang:error(badarg, [To]),
    Pid.

%% ---- values out: named and decoded ----

same(Value) -> Value.

%% `refusal` is the failure a call on the connection would get, `undefined`
%% while it is usable.
connection_state_out(#{kind := Kind, refusal := Refusal} = State) ->
    State#{
        kind => name(connection_state, Kind),
        refusal =>
            case Refusal of
                undefined -> undefined;
                {error, Raw} -> failure(Raw)
            end
    }.

session_state_out(#{kind := Kind} = State) -> State#{kind => name(session_state, Kind)}.

link_state_out(#{kind := Kind} = State) -> State#{kind => name(link_state, Kind)}.

credit_out(#{role := Role} = Credit) -> Credit#{role => name(role, Role)}.

settings_out(#{tls_mode := Mode} = Settings) -> Settings#{tls_mode => name(tls_mode, Mode)}.

link_settings_out(#{role := Role, snd_settle_mode := Snd, rcv_settle_mode := Rcv, source := S, target := T} = O) ->
    O#{
        role => name(role, Role),
        snd_settle_mode => name(snd_settle_mode, Snd),
        rcv_settle_mode => name(rcv_settle_mode, Rcv),
        source => source_out(S),
        target => target_out(T)
    }.

negotiated_out(undefined) ->
    undefined;
negotiated_out(#{snd_settle_mode := Snd, rcv_settle_mode := Rcv, remote_source := S, remote_target := T} = N) ->
    Source = source_out(S),
    Target = target_out(T),
    N#{
        snd_settle_mode => name(snd_settle_mode, Snd),
        rcv_settle_mode => name(rcv_settle_mode, Rcv),
        remote_source => Source,
        remote_target => Target,
        source_address => address(Source),
        target_address => address(Target)
    }.

address(undefined) -> undefined;
address(#{address := Address}) -> Address.

source_out(undefined) ->
    undefined;
source_out(#{distribution_mode := Mode, filter := Filter, default_outcome := Default} = Source) ->
    (terminus_out(Source))#{
        distribution_mode =>
            case Mode of
                -1 -> undefined;
                _ -> name(distribution_mode, Mode)
            end,
        filter => decoded(Filter),
        default_outcome => decoded(Default)
    }.

target_out(undefined) -> undefined;
target_out(Target) -> terminus_out(Target).

terminus_out(#{durable := Durable, expiry_policy := Policy, dynamic_node_properties := Properties} = T) ->
    T#{
        durable => name(durability, Durable),
        expiry_policy => name(expiry_policy, Policy),
        dynamic_node_properties => decoded(Properties)
    }.

decoded(undefined) -> undefined;
decoded(Encoded) -> weida_amqp_value:decode(Encoded).

outcome_out(undefined) ->
    undefined;
outcome_out(#{kind := Kind, message_annotations := Annotations} = Outcome) ->
    maps:remove(kind, Outcome#{name => name(outcome, Kind), message_annotations => decoded(Annotations)}).

pending_out(#{ours := Ours, theirs := Theirs} = Pending) ->
    Pending#{ours => outcome_out(Ours), theirs => outcome_out(Theirs)}.

%% A link event as link_next_event/2 returns it.
link_event_out({ok, #{kind := Kind} = Event}) ->
    case name(link_event, Kind) of
        outcome -> {ok, Event#{kind => outcome, outcome => outcome_out(maps:get(outcome, Event))}};
        flow -> {ok, Event#{kind => flow, credit => credit_out(maps:get(credit, Event))}};
        Named when is_atom(Named) -> {ok, Event#{kind => Named}};
        Unknown -> unknown_event("link", Unknown)
    end;
link_event_out(Taken) ->
    result(Taken).

session_event_out({ok, #{kind := Kind} = Event}) ->
    case name(session_event, Kind) of
        Named when is_atom(Named) -> {ok, Event#{kind => Named}};
        Unknown -> unknown_event("session", Unknown)
    end;
session_event_out(Taken) ->
    result(Taken).

unknown_event(What, Kind) ->
    {error,
        failure(#{
            code => configuration,
            message => iolist_to_binary(
                io_lib:format(
                    "this package does not know the ~s event kind ~b; weida_amqp is older than libweida_amqp",
                    [What, Kind]
                )
            )
        })}.

%% The sections of a decoded message: the properties section `undefined`
%% where no field of it was present (the library has no "section present"
%% question for it), the encoded values decoded, the body by its kind.
sections_out(
    #{
        properties := Properties,
        application_properties := Application,
        message_annotations := MessageAnnotations,
        delivery_annotations := DeliveryAnnotations,
        footer := Footer,
        body_kind := Kind,
        body := Parts
    } = Sections
) ->
    BodyKind = name(body, Kind),
    Sections#{
        properties =>
            case map_size(Properties) of
                0 -> undefined;
                _ -> Properties
            end,
        application_properties =>
            case Application of
                undefined -> undefined;
                _ -> maps:from_list([{Key, decoded(Value)} || {Key, Value} <- Application])
            end,
        message_annotations => decoded(MessageAnnotations),
        delivery_annotations => decoded(DeliveryAnnotations),
        footer => decoded(Footer),
        body_kind => BodyKind,
        body => body_out(BodyKind, Parts),
        body_sections => body_sections(BodyKind, Parts)
    }.

body_out(data, Parts) -> iolist_to_binary(Parts);
body_out(value, [Encoded]) -> weida_amqp_value:decode(Encoded);
% One entry per amqp-sequence section, each a list: flattening them would
% lose the boundaries the sender chose.
body_out(sequence, Parts) -> [weida_amqp_value:decode(P) || P <- Parts];
body_out(_Empty, _Parts) -> undefined.

%% Each section of the body as it arrived: data sections' bytes, sequence
%% sections' lists, the one value; [] for none.
body_sections(data, Parts) -> Parts;
body_sections(empty, _Parts) -> [];
body_sections(_Kind, Parts) -> [weida_amqp_value:decode(P) || P <- Parts].

%% The atom of a value of an enumeration (the lower case of its constant's
%% suffix), or the integer where this package does not know it.
name(Table, Number) ->
    maps:get(Number, maps:get(Table, maps:get(names, tables())), Number).

number(Table, Name) ->
    maps:get(Name, maps:get(Table, maps:get(numbers, tables()))).

%% The tables the names and the checks read, built once from the library's
%% constants.
tables() ->
    case persistent_term:get({?MODULE, tables}, undefined) of
        undefined ->
            Constants = maps:from_list(?NIF:constants()),
            Names = maps:from_list([{Table, enumeration(Constants, Prefix)} || {Table, Prefix} <- ?ENUMS]),
            Tables = #{
                constants => Constants,
                names => Names,
                numbers => maps:map(fun(_Table, ByNumber) -> maps:from_list([{A, N} || N := A <- ByNumber]) end, Names)
            },
            persistent_term:put({?MODULE, tables}, Tables),
            Tables;
        Tables ->
            Tables
    end.

enumeration(Constants, Prefix) ->
    Full = <<"WEIDA_AMQP_", Prefix/binary>>,
    Size = byte_size(Full),
    maps:from_list([
        {Value, binary_to_atom(string:lowercase(Suffix))}
     || <<P:Size/binary, Suffix/binary>> := Value <- Constants, P =:= Full
    ]).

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
%% record's `reason`, `condition`, `os_code`): its `kind`, Python's
%% _errors.class_of, and the `reason_code` of a 'Sasl'.
-spec failure(#{code := atom() | integer(), message := binary(), atom() => term()}) -> error().
failure(#{code := Code} = Raw) ->
    Kind = kind(Code, maps:get(condition, Raw, undefined)),
    Error = maps:remove(reason, Raw#{kind => Kind}),
    WithReason =
        case Code of
            sasl -> Error#{reason_code => maps:get(reason, Raw, 0)};
            _ -> Error
        end,
    case Kind of
        'Io' -> WithReason;
        _ -> maps:remove(os_code, WithReason)
    end.

%% A condition wins where the failure carries one of the specification's:
%% `connection_closed` and `local` are how a condition reaches a caller.
kind(Code, Condition) when (Code =:= connection_closed orelse Code =:= local), is_binary(Condition) ->
    case [Kind || Kind := Symbol <- ?CONDITIONS, Symbol =:= Condition] of
        [Kind] -> Kind;
        [] -> plain(Code)
    end;
kind(Code, _Condition) ->
    plain(Code).

plain(io) -> 'Io';
plain(runtime) -> 'Runtime';
plain(decode) -> 'Decode';
plain(encode) -> 'Encode';
plain(bad_protocol_header) -> 'BadProtocolHeader';
plain(security_layer_required) -> 'SecurityLayerRequired';
plain(version_mismatch) -> 'VersionMismatch';
plain(sasl) -> 'Sasl';
plain(no_shared_sasl_mechanism) -> 'NoSharedSaslMechanism';
plain(tls) -> 'Tls';
plain(connection_closed) -> 'Closed';
plain(local) -> 'Local';
plain(idle_timeout) -> 'IdleTimeout';
plain(write_timeout) -> 'WriteTimeout';
plain(handshake_timeout) -> 'HandshakeTimeout';
plain(connection_gone) -> 'ConnectionGone';
plain(configuration) -> 'Configuration';
% The caller's own wait giving up.
plain(again) -> 'Timeout';
plain(intr) -> 'Interrupted';
plain(inval) -> 'InvalidArgument';
% A dropped handle, not the peer closing the connection.
plain(closed) -> 'HandleClosed';
plain(panic) -> 'Panic';
plain(_Unknown) -> 'AmqpError'.

%% A refusal of class 'Configuration' by this package's own checks.
refuse(Message) ->
    throw({?REFUSED, failure(#{code => configuration, message => unicode:characters_to_binary(Message)})}).

refusing(Fun) ->
    try
        Fun()
    catch
        throw:{?REFUSED, Error} -> {error, Error}
    end.

%% An accessor of a link or a session: it answers `again` while an
%% operation of the same object runs, and there is no descriptor for that
%% operation's end, so it is asked again a millisecond later; Out names
%% what it read. A dropped handle ends it with 'HandleClosed'.
read(Read, Out) ->
    case Read() of
        again ->
            receive
            after 1 -> ok
            end,
            read(Read, Out);
        {ok, Value} ->
            Out(Value);
        Failure ->
            result(Failure)
    end.

value({ok, Value}, Out) -> Out(Value);
value(Failure, _Out) -> result(Failure).

mapped({ok, Value}, Out) -> {ok, Out(Value)};
mapped(Failure, _Out) -> result(Failure).

op(Started, Wait, Deadline) ->
    result(weida_core:op(?NIF, Started, Wait, Deadline)).

deadline(Timeout) when Timeout =:= infinity; is_integer(Timeout), Timeout >= 0 ->
    weida_core:deadline(Timeout);
deadline(Timeout) ->
    erlang:error(badarg, [Timeout]).
