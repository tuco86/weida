%% MQTT 5 for Erlang and Elixir (docs/libraries/mqtt-beam.md): the MQTT 5.0
%% client of weida over its C ABI libweida_mqtt, one function per function
%% of the C ABI it maps (docs/c/mqtt.md), named like it without the
%% `weida_mqtt_` prefix. From Elixir it is `:weida_mqtt`.
%%
%% A handle (a context, a client, its events, a session, an authentication
%% request) is an opaque term. drop/1 releases it at once; one that is never
%% dropped is released when the garbage collector frees its last term. A
%% dropped handle answers every call with the `closed` error. The values a
%% caller builds are maps (a message, a subscription, connect options with
%% their Will and TLS terms), checked here and built by the C call that needs
%% them; the values a caller reads are maps copied out of the library when
%% they arrive (a delivery, an event, a completion, the server's limits,
%% subscription records). Payloads and binary properties are binaries,
%% durations given are milliseconds and durations read are the C ABI's
%% microseconds, each named so.
%%
%% Every waiting function takes a trailing Timeout (milliseconds or
%% `infinity`; 0 tries once and does not wait). No call blocks a scheduler:
%% the NIF only ever tries, and the calling process waits in a `receive` for
%% the handle's readiness descriptor (weida_core). An operation (a connect, a
%% publish, a subscribe, ...) is started once and dropped on every return
%% path, which cancels it when it did not finish (R3b): a publish not yet on
%% the wire is withdrawn, one on the wire is session state and runs to its
%% end. A receive that times out loses nothing.
%%
%% Every failure is {error, Error}: Error is a map with `kind`, the name of
%% the Python package's exception class for it as an atom ('NotAuthorized',
%% 'RetainNotSupported', 'Timeout', 'InvalidTopic', ...; 'MqttError' for a
%% code this package does not know), `code`, the R9 code as a snake_case
%% atom (`connection_refused`, `closed`, `again` for a wait that gave up,
%% ...; an integer for a code this package does not know), `message`, the
%% library's text, and where they apply `reason_code`, the MQTT reason code
%% byte of the kind, `condition`, the rule or wait that failed, `os_code`, the
%% OS error of an 'Io' failure, and `cause`, the exit reason of an
%% authenticator process that ended (enhanced authentication, below). A
%% caller's mistake (a term of the wrong shape, an unknown key, a value the
%% C type or the protocol cannot hold) is an error of class `error`:
%% `badarg`.
%%
%% Enhanced authentication: client_connect_with/5 and client_connect_full/6
%% take an authenticator, a process (a pid or a registered name), which
%% receives each AUTH request of the connection as the message
%% {weida_mqtt_auth, Queue, {ok, Request}} and answers it with
%% auth_request_answer/2 or auth_request_refuse/1, from the connect on and
%% for every later client_reauthenticate/2, until the client is dropped,
%% when it receives {weida_mqtt_auth, Queue, {error, Closed}}. An
%% authenticator that exits refuses: the request it held and every later
%% one fails the connect or re-authentication with 'AuthenticationFailed',
%% whose `cause` is its exit reason.
-module(weida_mqtt).

-export([
    version/0,
    library_path/0,
    strerror/1,
    constants/0,
    constant/1,
    drop/1,
    context_new/0,
    context_owned/1,
    context_current/0,
    client_connect/4,
    client_connect_session/5,
    client_connect_with/5,
    client_connect_full/6,
    client_client_id/1,
    client_session_present/1,
    client_resumption/1,
    client_is_encrypted/1,
    client_keep_alive_us/1,
    client_response_information/1,
    client_response_topic/1,
    client_response_topic/2,
    client_server_limits/1,
    client_session/1,
    client_subscriptions/1,
    client_publish/3,
    client_subscribe/3,
    client_subscribe_with/4,
    client_unsubscribe/3,
    client_ping/2,
    client_disconnect/2,
    client_disconnect/3,
    client_disconnect_with/4,
    client_reauthenticate/2,
    completion_is_error/1,
    completion_accepted/1,
    events_next/2,
    events_recv/2,
    events_deliver/2,
    events_stop/1,
    delivery_origin/1,
    delivery_origin/2,
    message_delete_retained/1,
    message_delete_retained/2,
    subscription_is_shared/1,
    connect_options_validate/1,
    session_new/1,
    session_new/2,
    session_client_id/1,
    session_is_empty/1,
    session_in_flight/1,
    session_awaiting_pubrel/1,
    session_send_quota/1,
    session_receive_maximum/1,
    session_clear/1,
    session_subscriptions/1,
    session_matching/2,
    auth_request_kind/1,
    auth_request_data/1,
    auth_request_answer/2,
    auth_request_refuse/1,
    matches/2,
    check_topic_filter/1,
    check_topic_name/1,
    check_topic_name/2,
    split_shared/1
]).

-ifdef(TEST).
%% The classification of a failure, for the unit tests of the kinds.
-export([failure/1]).
-endif.

-export_type([
    handle/0,
    error/0,
    failure/0,
    message/0,
    subscription/0,
    connect_options/0,
    will/0,
    tls/0,
    delivery/0,
    event/0,
    completion/0,
    server_limits/0,
    subscription_record/0
]).

-define(NIF, weida_mqtt_nif).

%% How long an AUTH request waits for its answer before the library refuses
%% it (the Python package's BOUND_MS); the connect itself is bounded by its
%% connect_timeout_ms first.
-define(BOUND_MS, 30000).

-type handle() :: reference().
-type error() :: #{
    kind := atom(),
    code := atom() | integer(),
    message := binary(),
    reason_code => 0..255,
    condition => binary(),
    os_code => integer(),
    cause => term()
}.
-type failure() :: {error, error()}.
-type pairs() :: [{iodata(), iodata()}].
-type message() :: #{
    topic := iodata(),
    payload => iodata(),
    qos => 0..2,
    retain => boolean(),
    payload_format_utf8 => boolean(),
    message_expiry_ms => non_neg_integer(),
    content_type => iodata(),
    response_topic => iodata(),
    correlation_data => iodata(),
    user_properties => pairs()
}.
-type subscription() :: #{
    filter := iodata(),
    qos => 0..2,
    no_local => boolean(),
    retain_as_published => boolean(),
    retain_handling => 0..2
}.
-type will() :: #{
    topic := iodata(),
    payload => iodata(),
    qos => 0..2,
    retain => boolean(),
    delay_ms => non_neg_integer(),
    message_expiry_ms => non_neg_integer(),
    content_type => iodata(),
    response_topic => iodata(),
    correlation_data => iodata()
}.
-type anchor() :: binary() | {cacertfile, iodata()} | {cacerts, [binary()]}.
-type tls() :: #{
    ca => anchor() | [anchor()],
    identity => {iodata(), iodata()} | #{cert := binary() | [binary()], key := {atom(), binary()}},
    server_name => iodata(),
    verify => boolean()
}.
-type connect_options() :: #{
    client_id => iodata(),
    clean_start => boolean(),
    keep_alive_ms => non_neg_integer(),
    session_expiry_ms => non_neg_integer(),
    request_response_information => boolean(),
    request_problem_information => boolean(),
    user_name => iodata(),
    password => iodata(),
    authentication_method => iodata(),
    authentication_data => iodata(),
    will => will(),
    tls => tls(),
    user_properties => pairs(),
    connect_timeout_ms => non_neg_integer(),
    ping_timeout_ms => non_neg_integer(),
    write_timeout_ms => non_neg_integer(),
    receive_maximum => 0..65535,
    maximum_packet_size => non_neg_integer(),
    topic_alias_maximum => 0..65535,
    max_subscription_ids => non_neg_integer(),
    max_user_properties => non_neg_integer(),
    incoming_queue => non_neg_integer(),
    incoming_queue_bytes => non_neg_integer(),
    max_inflight => non_neg_integer(),
    max_inflight_bytes => non_neg_integer(),
    max_alias_bytes => non_neg_integer(),
    max_addresses => non_neg_integer()
}.
-type origin() :: retained | live | unknowable.
-type delivery() :: #{
    topic := binary(),
    payload := binary(),
    qos := 0..2,
    retain := boolean(),
    dup := boolean(),
    packet_id := pos_integer() | undefined,
    origin := origin(),
    origin_as_published := origin(),
    payload_format_utf8 := boolean() | undefined,
    message_expiry_us := non_neg_integer() | undefined,
    content_type := binary() | undefined,
    response_topic := binary() | undefined,
    correlation_data := binary() | undefined,
    user_properties := [{binary(), binary()}],
    subscription_ids := [pos_integer()],
    truncated := boolean()
}.
-type completion() :: #{
    kind := sent | acknowledged | complete | refused, reason_code := 0..255 | undefined
}.
-type event() ::
    #{kind := delivered, delivery := delivery()}
    | #{kind := completed, packet_id := pos_integer() | undefined, completion := completion()}
    | #{kind := abandoned, packet_id := pos_integer() | undefined, cause := binary()}.
-type server_limits() :: #{atom() => term()}.
-type subscription_record() :: #{
    filter := binary(),
    maximum_qos := 0..2,
    no_local := boolean(),
    retain_as_published := boolean(),
    retain_handling := 0..2,
    subscription_id := pos_integer() | undefined,
    granted := 0..255
}.

%% ---- the library ----

%% The library's version, e.g. <<"0.1.0-alpha.18-dev">>.
-spec version() -> binary().
version() -> ?NIF:version().

%% The file of the C library the NIF opened: weida_native_full's
%% libweida_full when that application is present at weida_mqtt's version,
%% else weida_mqtt's own libweida_mqtt (the loader rule, weida_core_loader).
-spec library_path() -> binary().
library_path() -> ?NIF:library_path().

%% The description of a status code: an R9 atom or an integer of either
%% sign; <<"unknown error">> for an integer the library does not define.
-spec strerror(atom() | integer()) -> binary().
strerror(Code) -> ?NIF:strerror(Code).

%% Every WEIDA_MQTT_* constant of weida_mqtt.h (R7) by name, e.g.
%% <<"WEIDA_MQTT_PUBACK_NO_MATCHING_SUBSCRIBERS">> => 16. include/weida_mqtt.hrl
%% has the Python package's six and the maxima as macros.
-spec constants() -> #{binary() => integer()}.
constants() ->
    maps:get(constants, tables()).

%% One constant by name (a binary, a string or an atom, with or without the
%% WEIDA_MQTT_ prefix); badarg for a name the header has not.
-spec constant(iodata() | atom()) -> integer().
constant(Name) when is_atom(Name) ->
    constant(atom_to_binary(Name));
constant(Name) ->
    Text = iolist_to_binary(Name),
    Full =
        case Text of
            <<"WEIDA_MQTT_", _/binary>> -> Text;
            _ -> <<"WEIDA_MQTT_", Text/binary>>
        end,
    case constants() of
        #{Full := Value} -> Value;
        #{} -> erlang:error(badarg, [Name])
    end.

%% Releases a handle of any kind at once (R1); its pending waits end with
%% the `closed` error. Dropping a handle twice does nothing.
-spec drop(handle()) -> ok.
drop(H) -> ?NIF:drop(H).

%% ---- context ----

%% A context with one worker thread per logical processor.
-spec context_new() -> {ok, handle()} | failure().
context_new() ->
    context_owned(
        case erlang:system_info(logical_processors_available) of
            N when is_integer(N) -> N;
            unknown -> erlang:system_info(schedulers_online)
        end
    ).

%% A context owning a reactor of WorkerThreads (at least one) threads, on
%% which every connection made from it runs. It shuts down in the
%% background once the context and everything made from it are gone; a
%% dropped context fails a connect with `closed`.
-spec context_owned(pos_integer()) -> {ok, handle()} | failure().
context_owned(WorkerThreads) when is_integer(WorkerThreads), WorkerThreads >= 1 ->
    result(?NIF:context_owned(WorkerThreads));
context_owned(WorkerThreads) ->
    erlang:error(badarg, [WorkerThreads]).

%% Always 'Runtime': libweida_mqtt owns its reactor and joins no ambient
%% one (Python's Context.current()), kept so a caller who tries learns why.
-spec context_current() -> failure().
context_current() ->
    {error, #{
        kind => 'Runtime',
        code => runtime,
        message => <<"there is no ambient reactor: a context owns its own">>
    }}.

%% ---- connecting ----

%% Connects to Address (<<"host:port">> or <<"[v6]:port">>) and returns on
%% the CONNACK with the connection's client and its events. The session is
%% the connection's own (client_session/1 hands it out for a later
%% client_connect_session/5).
-spec client_connect(handle(), iodata(), connect_options(), timeout()) ->
    {ok, {handle(), handle()}} | failure().
client_connect(Context, Address, Options, Timeout) ->
    client_connect_full(Context, Address, Options, undefined, undefined, Timeout).

%% client_connect/4 on a session the caller holds, which makes a reconnect a
%% resumption: the unacknowledged QoS 1 and 2 exchanges are the session's
%% and are retransmitted once, after a CONNACK with Session Present 1.
-spec client_connect_session(handle(), iodata(), connect_options(), handle(), timeout()) ->
    {ok, {handle(), handle()}} | failure().
client_connect_session(Context, Address, Options, Session, Timeout) when Session =/= undefined ->
    client_connect_full(Context, Address, Options, Session, undefined, Timeout);
client_connect_session(_Context, _Address, _Options, Session, _Timeout) ->
    erlang:error(badarg, [Session]).

%% client_connect/4 answering the server's AUTH rounds through
%% Authenticator, a process (enhanced authentication, above); the options
%% must name an authentication_method.
-spec client_connect_with(handle(), iodata(), connect_options(), pid() | atom(), timeout()) ->
    {ok, {handle(), handle()}} | failure().
client_connect_with(Context, Address, Options, Authenticator, Timeout) when
    Authenticator =/= undefined
->
    client_connect_full(Context, Address, Options, undefined, Authenticator, Timeout);
client_connect_with(_Context, _Address, _Options, Authenticator, _Timeout) ->
    erlang:error(badarg, [Authenticator]).

%% The connect the others are: Session and Authenticator `undefined` for
%% none.
-spec client_connect_full(
    handle(), iodata(), connect_options(), handle() | undefined, pid() | atom() | undefined, timeout()
) -> {ok, {handle(), handle()}} | failure().
client_connect_full(Context, Address, Options, Session, Authenticator, Timeout) ->
    {Connect, Limits} = connect_options(Options),
    To = authenticator(Authenticator),
    Deadline = deadline(Timeout),
    case To of
        undefined ->
            op(
                ?NIF:client_connect_full(Context, Address, Connect, Limits, Session, undefined),
                fun ?NIF:client_connect_op_wait/1,
                Deadline
            );
        _ ->
            connect_served(Context, Address, Connect, Limits, Session, To, Deadline)
    end.

%% A connect whose authentication queue To serves. The queue belongs to the
%% connect op while it runs (attach/2), so a connect that fails, times out
%% or whose process dies takes it along, and then to the client, so a
%% dropped or collected client ends it and its serving.
connect_served(Context, Address, Connect, Limits, Session, To, Deadline) ->
    case ?NIF:auth_queue_new(?BOUND_MS) of
        {ok, Queue} ->
            case ?NIF:client_connect_full(Context, Address, Connect, Limits, Session, Queue) of
                {ok, Op} = Started ->
                    ok = ?NIF:attach(Op, Queue),
                    serve(Queue, To),
                    Wait = fun(O) ->
                        case ?NIF:client_connect_op_wait(O) of
                            {ok, {Client, _Events}} = Connected ->
                                ok = ?NIF:attach(Client, Queue),
                                _ = ?NIF:attach(O, []),
                                Connected;
                            {error, #{code := authentication_failed} = Failed} ->
                                {error, with_cause(Failed, Queue)};
                            Other ->
                                Other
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

authenticator(undefined) ->
    undefined;
authenticator(Name) when is_atom(Name) ->
    case whereis(Name) of
        undefined -> erlang:error(badarg, [Name]);
        Pid -> authenticator(Pid)
    end;
authenticator(Pid) when is_pid(Pid), Pid =/= self() ->
    Pid;
authenticator(Other) ->
    % The process that waits for the connect cannot answer its requests.
    erlang:error(badarg, [Other]).

%% Serves Queue's requests as messages to To, from a process of its own
%% (the guard) that the pump of weida_core:deliver/5 delivers to and that
%% forwards each request, until the queue ends and the end is forwarded
%% too. It holds the latest request (an exchange asks one at a time), so a
%% To that exits holding it does not drop it: the guard notes the exit
%% reason on the queue first, for the failure it causes, then refuses that
%% request and every later one.
serve(Queue, To) ->
    spawn(fun() -> guard(Queue, To) end),
    ok.

guard(Queue, To) ->
    Monitor = monitor(process, To),
    {ok, _Pump} = weida_core:deliver(?NIF, Queue, fun() -> auth_request(Queue) end, self(), weida_mqtt_auth),
    forward(Queue, To, Monitor, undefined).

forward(Queue, To, Monitor, Held) ->
    receive
        {weida_mqtt_auth, Queue, {ok, Request}} = Asked ->
            To ! Asked,
            forward(Queue, To, Monitor, Request);
        {weida_mqtt_auth, Queue, _End} = Ended ->
            To ! Ended,
            ok;
        {'DOWN', Monitor, process, To, Reason} ->
            _ = ?NIF:attach(Queue, {cause, Reason}),
            refuse(Held),
            refuse_all(Queue)
    end.

refuse_all(Queue) ->
    receive
        {weida_mqtt_auth, Queue, {ok, Request}} ->
            refuse(Request),
            refuse_all(Queue);
        {weida_mqtt_auth, Queue, _End} ->
            ok
    end.

refuse(undefined) ->
    ok;
refuse(Request) ->
    _ = ?NIF:auth_request_refuse(Request),
    ?NIF:drop(Request).

auth_request(Queue) ->
    case ?NIF:auth_queue_recv(Queue) of
        again -> again;
        Taken -> result(Taken)
    end.

%% Error, with the exit reason of the authenticator that refused it.
with_cause(Error, Queue) ->
    case ?NIF:attached(Queue) of
        {ok, {cause, Reason}} -> Error#{cause => Reason};
        _ -> Error
    end.

%% ---- the client ----

%% The Client Identifier in force: the one sent, or the one the server
%% assigned to an empty one.
-spec client_client_id(handle()) -> binary() | failure().
client_client_id(Client) -> result(?NIF:client_client_id(Client)).

%% Session Present from CONNACK.
-spec client_session_present(handle()) -> boolean() | failure().
client_session_present(Client) -> result(?NIF:client_session_present(Client)).

%% What Session Present obliged the client to do.
-spec client_resumption(handle()) -> resumed | fresh | discarded | failure().
client_resumption(Client) -> result(?NIF:client_resumption(Client)).

%% Whether the transport is encrypted (TLS was given).
-spec client_is_encrypted(handle()) -> boolean() | failure().
client_is_encrypted(Client) -> result(?NIF:client_is_encrypted(Client)).

%% The Keep Alive in force in microseconds (the client's, or the server's
%% Server Keep Alive where it sent one); `undefined` when the mechanism is
%% off.
-spec client_keep_alive_us(handle()) -> non_neg_integer() | undefined | failure().
client_keep_alive_us(Client) -> result(?NIF:client_keep_alive_us(Client)).

%% Response Information from CONNACK, `undefined` where the server offered
%% none.
-spec client_response_information(handle()) -> binary() | undefined | failure().
client_response_information(Client) -> result(?NIF:client_response_information(Client)).

-spec client_response_topic(handle()) -> {ok, binary()} | none | failure().
client_response_topic(Client) -> client_response_topic(Client, <<>>).

%% A Response Topic under the namespace the server offered, joined to
%% Suffix with one `/`; `none` where it offered none, because inventing a
%% namespace the server never granted is no answer.
-spec client_response_topic(handle(), iodata()) -> {ok, binary()} | none | failure().
client_response_topic(Client, Suffix) -> result(?NIF:client_response_topic(Client, Suffix)).

%% What the server declared in CONNACK, with the protocol's defaults
%% applied to what it left out.
-spec client_server_limits(handle()) -> {ok, server_limits()} | failure().
client_server_limits(Client) -> result(?NIF:client_server_limits(Client)).

%% The session the connection runs on, as a new handle sharing its state:
%% the one given to client_connect_session/5, or the connection's own, which
%% a later client_connect_session/5 resumes.
-spec client_session(handle()) -> {ok, handle()} | failure().
client_session(Client) -> result(?NIF:client_session(Client)).

%% The client's mirror of what it is subscribed to.
-spec client_subscriptions(handle()) -> {ok, [subscription_record()]} | failure().
client_subscriptions(Client) -> result(?NIF:client_subscriptions(Client)).

%% ---- operations ----

%% Publishes Message and returns what the hop certified: QoS 0 at once, QoS
%% 1 on the PUBACK, QoS 2 on the PUBCOMP, or early on a PUBREC of 0x80 or
%% above (`refused`, returned and not a failure). A spent send quota stalls
%% the call rather than being exceeded.
-spec client_publish(handle(), message(), timeout()) -> {ok, completion()} | failure().
client_publish(Client, Message, Timeout) ->
    Built = message(Message),
    Deadline = deadline(Timeout),
    op(?NIF:client_publish(Client, Built), fun ?NIF:client_publish_op_wait/1, Deadline).

-spec client_subscribe(handle(), [subscription()], timeout()) -> {ok, [0..255]} | failure().
client_subscribe(Client, Subscriptions, Timeout) ->
    subscribing(Client, Subscriptions, -1, Timeout).

%% Subscribes and returns on the SUBACK with one code per filter, in order:
%% 0 to 2 the granted QoS, 0x80 or above a refusal of that filter alone.
%% Identifier (1 to 268,435,455) comes back on every delivery the
%% subscription causes.
-spec client_subscribe_with(handle(), [subscription()], non_neg_integer(), timeout()) ->
    {ok, [0..255]} | failure().
client_subscribe_with(Client, Subscriptions, Identifier, Timeout) when
    is_integer(Identifier), Identifier >= 0
->
    subscribing(Client, Subscriptions, Identifier, Timeout);
client_subscribe_with(_Client, _Subscriptions, Identifier, _Timeout) ->
    erlang:error(badarg, [Identifier]).

subscribing(Client, Subscriptions, Identifier, Timeout) when is_list(Subscriptions) ->
    Built = [subscription(S) || S <- Subscriptions],
    Deadline = deadline(Timeout),
    op(
        ?NIF:client_subscribe_with(Client, Built, Identifier),
        fun ?NIF:client_subscribe_op_wait/1,
        Deadline
    );
subscribing(_Client, Subscriptions, _Identifier, _Timeout) ->
    erlang:error(badarg, [Subscriptions]).

%% Unsubscribes and returns on the UNSUBACK with one code per filter, in
%% order (0x11, no subscription existed, is a success). A count of codes
%% that disagrees with the filters is 'AcknowledgementLengthMismatch'.
-spec client_unsubscribe(handle(), [iodata()], timeout()) -> {ok, [0..255]} | failure().
client_unsubscribe(Client, Filters, Timeout) ->
    Deadline = deadline(Timeout),
    op(?NIF:client_unsubscribe(Client, Filters), fun ?NIF:client_unsubscribe_op_wait/1, Deadline).

%% Sends PINGREQ now and returns on the PINGRESP.
-spec client_ping(handle(), timeout()) -> ok | failure().
client_ping(Client, Timeout) ->
    Deadline = deadline(Timeout),
    op(?NIF:client_ping(Client), fun ?NIF:client_ping_op_wait/1, Deadline).

%% client_disconnect/3 with Normal disconnection, which discards the Will.
-spec client_disconnect(handle(), timeout()) -> ok | failure().
client_disconnect(Client, Timeout) ->
    client_disconnect_with(Client, 0, undefined, Timeout).

%% Sends DISCONNECT with ReasonCode, a DISCONNECT reason code (badarg for
%% another byte), and closes the connection; the events then end.
-spec client_disconnect(handle(), 0..255, timeout()) -> ok | failure().
client_disconnect(Client, ReasonCode, Timeout) ->
    client_disconnect_with(Client, ReasonCode, undefined, Timeout).

%% client_disconnect/3 revising the Session Expiry Interval at close, in
%% milliseconds (`undefined` keeps it).
-spec client_disconnect_with(handle(), 0..255, non_neg_integer() | undefined, timeout()) ->
    ok | failure().
client_disconnect_with(Client, ReasonCode, SessionExpiryMs, Timeout) ->
    lists:member(ReasonCode, maps:get(disconnect_codes, tables())) orelse
        erlang:error(badarg, [ReasonCode]),
    Expiry =
        case SessionExpiryMs of
            undefined -> -1;
            Ms when is_integer(Ms), Ms >= 0 -> Ms;
            _ -> erlang:error(badarg, [SessionExpiryMs])
        end,
    Deadline = deadline(Timeout),
    op(
        ?NIF:client_disconnect_with(Client, ReasonCode, Expiry),
        fun ?NIF:client_disconnect_op_wait/1,
        Deadline
    ).

%% Re-authenticates on the live connection with the authenticator it was
%% made with; 'Configuration' where it named no authentication method.
-spec client_reauthenticate(handle(), timeout()) -> ok | failure().
client_reauthenticate(Client, Timeout) ->
    Deadline = deadline(Timeout),
    Wait = fun(Op) ->
        case ?NIF:client_reauthenticate_op_wait(Op) of
            {error, #{code := authentication_failed} = Failed} ->
                case ?NIF:attached(Client) of
                    {ok, Queue} -> {error, with_cause(Failed, Queue)};
                    none -> {error, Failed}
                end;
            Other ->
                Other
        end
    end,
    op(?NIF:client_reauthenticate(Client), Wait, Deadline).

%% Whether a completion (or its reason code) is a failure of the hop (the
%% 0x80 line of 2.4); 0x10, no matching subscribers, is a success.
-spec completion_is_error(completion() | integer() | undefined) -> boolean().
completion_is_error(#{reason_code := Reason}) -> completion_is_error(Reason);
completion_is_error(undefined) -> false;
completion_is_error(Reason) -> ?NIF:completion_is_error(Reason).

%% Whether the hop accepted the message: every completion but `refused`.
-spec completion_accepted(completion()) -> boolean().
completion_accepted(#{kind := Kind}) -> Kind =/= refused.

%% ---- events ----

%% The next event: a delivery, an exchange resumed from an earlier
%% connection that completed, or a message the session held that no longer
%% fits what the server accepts; `eof` once every event was taken after the
%% connection ended. The end of the connection is a failure: the kind of a
%% server's DISCONNECT, 'NotConnected' for an orderly end.
-spec events_next(handle(), timeout()) -> {ok, event()} | eof | failure().
events_next(Events, Timeout) ->
    take(Events, deadline(Timeout)).

%% The next delivery, the other events skipped; `eof` once the connection
%% ended in order and every delivery was taken; a server's DISCONNECT is
%% the failure of its reason code.
-spec events_recv(handle(), timeout()) -> {ok, delivery()} | eof | failure().
events_recv(Events, Timeout) ->
    recv(Events, deadline(Timeout)).

recv(Events, Deadline) ->
    case take(Events, Deadline) of
        {ok, #{kind := delivered, delivery := Delivery}} -> {ok, Delivery};
        {ok, _Resumed} -> recv(Events, Deadline);
        {error, #{kind := 'NotConnected'}} -> eof;
        End -> End
    end.

%% The events of Events as messages to To (a pid or a registered name),
%% from a process of its own: {weida_mqtt_event, Events, {ok, Event}} for
%% each, then {weida_mqtt_event, Events, End} with what events_next/2 ends
%% with (`eof` or the failure). It ends then, or when To exits.
-spec events_deliver(handle(), pid() | atom()) -> {ok, pid()}.
events_deliver(Events, To) ->
    Pid =
        case To of
            Name when is_atom(Name) andalso Name =/= undefined -> whereis(Name);
            _ -> To
        end,
    is_pid(Pid) orelse erlang:error(badarg, [To]),
    weida_core:deliver(?NIF, Events, fun() -> event(?NIF:events_next(Events)) end, Pid, weida_mqtt_event).

%% Stops an events_deliver/2 process: once this returned it sends nothing
%% more, and an event it took but had not sent is the next one taken.
-spec events_stop(pid()) -> ok.
events_stop(Pump) -> weida_core:stop(Pump).

take(Events, Deadline) ->
    result(weida_core:take(?NIF, Events, fun() -> event(?NIF:events_next(Events)) end, Deadline)).

%% What events_next/1 of the NIF returned, as events_next/2 returns it.
event({ok, #{kind := disconnected, error := Error}}) ->
    {error, failure(Error)};
event({ok, #{kind := Kind}}) when is_integer(Kind) ->
    {error,
        failure(#{
            code => configuration,
            message => iolist_to_binary(
                io_lib:format(
                    "this package does not know the event kind ~b; weida_mqtt is older than libweida_mqtt",
                    [Kind]
                )
            )
        })};
event(Taken) ->
    result(Taken).

%% Where the delivery came from, as far as the protocol can say: under a
%% subscription with Retain As Published, always `unknowable`.
-spec delivery_origin(delivery()) -> origin().
delivery_origin(Delivery) -> delivery_origin(Delivery, false).

-spec delivery_origin(delivery(), boolean()) -> origin().
delivery_origin(#{origin := Origin}, false) -> Origin;
delivery_origin(#{origin_as_published := Origin}, true) -> Origin.

%% ---- values a caller builds ----

%% The delete of Topic's retained message: RETAIN 1 and an empty payload, at
%% QoS 0 or Qos (a delete that must happen is one at QoS 1 or above).
-spec message_delete_retained(iodata()) -> message().
message_delete_retained(Topic) -> message_delete_retained(Topic, 0).

-spec message_delete_retained(iodata(), 0..2) -> message().
message_delete_retained(Topic, Qos) ->
    #{topic => Topic, payload => <<>>, retain => true, qos => Qos}.

%% Whether the subscription is a Shared Subscription ($share/...), as the
%% library parses its filter.
-spec subscription_is_shared(subscription()) -> boolean() | failure().
subscription_is_shared(Subscription) ->
    result(?NIF:subscription_is_shared(subscription(Subscription))).

%% Refuses an unusable configuration before a byte is sent, as every
%% connect does: 'Configuration', or 'InvalidTopic' for a Will's topic.
-spec connect_options_validate(connect_options()) -> ok | failure().
connect_options_validate(Options) ->
    {Connect, Limits} = connect_options(Options),
    result(?NIF:connect_options_validate(Connect, Limits)).

%% ---- sessions ----

-spec session_new(iodata()) -> {ok, handle()} | failure().
session_new(ClientId) -> session_new(ClientId, #{}).

%% A session for ClientId, the caller's to keep across connections, with
%% the limits of Options (connect options; the rest of them is the
%% connect's).
-spec session_new(iodata(), connect_options()) -> {ok, handle()} | failure().
session_new(ClientId, Options) ->
    {_Connect, Limits} = connect_options(Options),
    result(?NIF:session_new(ClientId, Limits)).

-spec session_client_id(handle()) -> binary() | failure().
session_client_id(Session) -> result(?NIF:session_client_id(Session)).

%% Whether nothing is held: no exchange in flight, no subscription.
-spec session_is_empty(handle()) -> boolean() | failure().
session_is_empty(Session) -> result(?NIF:session_is_empty(Session)).

%% The QoS 1 and 2 publishes awaiting their acknowledgement.
-spec session_in_flight(handle()) -> non_neg_integer() | failure().
session_in_flight(Session) -> result(?NIF:session_in_flight(Session)).

%% The QoS 2 deliveries awaiting their PUBREL.
-spec session_awaiting_pubrel(handle()) -> non_neg_integer() | failure().
session_awaiting_pubrel(Session) -> result(?NIF:session_awaiting_pubrel(Session)).

%% How many more QoS 1 or 2 publishes may be in flight before the next
%% stalls: the smaller of the server's Receive Maximum (this client's own
%% until a CONNACK declared one) and the library's in-flight ceiling, less
%% what is outstanding.
-spec session_send_quota(handle()) -> non_neg_integer() | failure().
session_send_quota(Session) -> result(?NIF:session_send_quota(Session)).

%% This client's own Receive Maximum.
-spec session_receive_maximum(handle()) -> non_neg_integer() | failure().
session_receive_maximum(Session) -> result(?NIF:session_receive_maximum(Session)).

%% Throws the whole session away, as Clean Start 1 does before connecting.
-spec session_clear(handle()) -> ok | failure().
session_clear(Session) -> result(?NIF:session_clear(Session)).

%% The filters the session believes it is subscribed to: a mirror of the
%% server's half, not an authority.
-spec session_subscriptions(handle()) -> {ok, [subscription_record()]} | failure().
session_subscriptions(Session) -> result(?NIF:session_subscriptions(Session)).

%% Which of the session's filters select Topic: MQTT's matcher run locally,
%% the answer where a server sends no Subscription Identifiers.
-spec session_matching(handle(), iodata()) -> {ok, [binary()]} | failure().
session_matching(Session, Topic) ->
    case session_subscriptions(Session) of
        {ok, Records} -> {ok, [F || #{filter := F} <- Records, matches(F, Topic) =:= true]};
        Failure -> Failure
    end.

%% ---- enhanced authentication ----

%% What the request asks: a `challenge` to answer with the client's
%% Authentication Data, or `finish`, the server's final data to verify (any
%% answer accepts the server).
-spec auth_request_kind(handle()) -> challenge | finish | failure().
auth_request_kind(Request) -> result(?NIF:auth_request_kind(Request)).

%% The server's Authentication Data, `undefined` when it sent none.
-spec auth_request_data(handle()) -> binary() | undefined | failure().
auth_request_data(Request) -> result(?NIF:auth_request_data(Request)).

%% Answers the request once; 'Closed' when it was answered or refused
%% already, or its bound expired.
-spec auth_request_answer(handle(), iodata()) -> ok | failure().
auth_request_answer(Request, Data) -> result(?NIF:auth_request_answer(Request, Data)).

%% Refuses the request: the connect, or the re-authentication, fails with
%% 'AuthenticationFailed'. A request dropped unanswered is refused too.
-spec auth_request_refuse(handle()) -> ok | failure().
auth_request_refuse(Request) -> result(?NIF:auth_request_refuse(Request)).

%% ---- topics ----

%% Whether Filter selects Topic (4.7): `#` matches its parent level, a
%% leading wildcard never matches a `$` topic, and $share/<name>/ is not
%% part of the match.
-spec matches(iodata(), iodata()) -> boolean() | failure().
matches(Filter, Topic) -> result(?NIF:matches(Filter, Topic)).

%% `ok` for a Topic Filter, else 'InvalidTopic' naming the rule.
-spec check_topic_filter(iodata()) -> ok | failure().
check_topic_filter(Filter) -> result(?NIF:check_topic_filter(Filter)).

-spec check_topic_name(iodata()) -> ok | failure().
check_topic_name(Topic) -> check_topic_name(Topic, false).

%% `ok` for a Topic Name (no wildcard; empty only with AllowEmpty, as an
%% established Topic Alias permits), else 'InvalidTopic'.
-spec check_topic_name(iodata(), boolean()) -> ok | failure().
check_topic_name(Topic, AllowEmpty) -> result(?NIF:check_topic_name(Topic, AllowEmpty)).

%% The ShareName and the filter of a Shared Subscription's filter; `none`
%% for one that is not shared.
-spec split_shared(iodata()) -> {ok, #{name := binary(), filter := binary()}} | none | failure().
split_shared(Filter) -> result(?NIF:split_shared(Filter)).

%% ---- values: checked and normalized for the NIF ----

-define(LIMIT_KEYS, [
    receive_maximum,
    maximum_packet_size,
    topic_alias_maximum,
    max_subscription_ids,
    max_user_properties,
    incoming_queue,
    incoming_queue_bytes,
    max_inflight,
    max_inflight_bytes,
    max_alias_bytes,
    max_addresses
]).

%% {Connect, Limits}: the options of the CONNECT and the limits, split.
connect_options(Options) when is_map(Options) ->
    maps:fold(
        fun
            (_Key, undefined, Acc) ->
                Acc;
            (Key, Value, {Connect, Limits}) ->
                case lists:member(Key, ?LIMIT_KEYS) of
                    true -> {Connect, Limits#{Key => non_neg(Key, Value)}};
                    false -> {Connect#{Key => connect_option(Key, Value)}, Limits}
                end
        end,
        {#{}, #{}},
        Options
    );
connect_options(Options) ->
    erlang:error(badarg, [Options]).

connect_option(will, Will) -> will(Will);
connect_option(tls, Tls) -> tls(Tls);
connect_option(Key, Ms) when
    Key =:= keep_alive_ms;
    Key =:= session_expiry_ms;
    Key =:= connect_timeout_ms;
    Key =:= ping_timeout_ms;
    Key =:= write_timeout_ms
->
    non_neg(Key, Ms);
connect_option(Key, Value) when
    Key =:= client_id;
    Key =:= clean_start;
    Key =:= request_response_information;
    Key =:= request_problem_information;
    Key =:= user_name;
    Key =:= password;
    Key =:= authentication_method;
    Key =:= authentication_data;
    Key =:= user_properties
->
    Value;
connect_option(Key, Value) ->
    erlang:error(badarg, [{Key, Value}]).

non_neg(_Key, N) when is_integer(N), N >= 0 -> N;
non_neg(Key, Value) -> erlang:error(badarg, [{Key, Value}]).

qos(_Key, Q) when Q =:= 0; Q =:= 1; Q =:= 2 -> Q;
qos(Key, Value) -> erlang:error(badarg, [{Key, Value}]).

%% A map whose keys are among Known, without its `undefined` values.
known(Map, Known) when is_map(Map) ->
    maps:filter(
        fun
            (_Key, undefined) ->
                false;
            (Key, Value) ->
                lists:member(Key, Known) orelse erlang:error(badarg, [{Key, Value}])
        end,
        Map
    );
known(Other, _Known) ->
    erlang:error(badarg, [Other]).

message(Message) ->
    M = known(Message, [
        topic,
        payload,
        qos,
        retain,
        payload_format_utf8,
        message_expiry_ms,
        content_type,
        response_topic,
        correlation_data,
        user_properties
    ]),
    is_map_key(topic, M) orelse erlang:error(badarg, [Message]),
    checked(M#{payload => maps:get(payload, M, <<>>)}).

subscription(Subscription) ->
    S = known(Subscription, [filter, qos, no_local, retain_as_published, retain_handling]),
    is_map_key(filter, S) orelse erlang:error(badarg, [Subscription]),
    checked(S#{qos => maps:get(qos, S, 0)}).

will(Will) ->
    W = known(Will, [
        topic,
        payload,
        qos,
        retain,
        delay_ms,
        message_expiry_ms,
        content_type,
        response_topic,
        correlation_data
    ]),
    checked(W).

%% The values of a message, a subscription or a Will that this side checks:
%% a QoS and a Retain Handling are 0 to 2 (Retain Handling 3 is a Protocol
%% Error, 3.8.3.1), durations are not negative.
checked(Map) ->
    maps:map(
        fun
            (Key, Q) when Key =:= qos; Key =:= retain_handling -> qos(Key, Q);
            (Key, Ms) when Key =:= message_expiry_ms; Key =:= delay_ms -> non_neg(Key, Ms);
            (_Key, Value) -> Value
        end,
        Map
    ).

%% TLS terms as the NIF takes them: `ca` a list of {pem, Bytes} and
%% {path, File}, `identity` {ChainPem, KeyPem}.
tls(Tls) ->
    T = known(Tls, [ca, identity, server_name, verify]),
    maps:map(
        fun
            (ca, Anchors) when is_list(Anchors) -> [anchor(A) || A <- Anchors];
            (ca, Anchor) -> [anchor(Anchor)];
            (identity, Identity) -> identity(Identity);
            (verify, Verify) when is_boolean(Verify) -> Verify;
            (server_name, Name) -> Name;
            (Key, Value) -> erlang:error(badarg, [{Key, Value}])
        end,
        T
    ).

anchor(Pem) when is_binary(Pem) -> {pem, Pem};
anchor({cacertfile, Path}) -> {path, Path};
anchor({cacerts, [_ | _] = Ders}) -> {pem, cert_pem(Ders)};
anchor(Other) -> erlang:error(badarg, [Other]).

identity({Chain, Key}) ->
    {Chain, Key};
identity(#{cert := Cert, key := Key} = Identity) when map_size(Identity) =:= 2 ->
    {cert_pem(Cert), key_pem(Key)};
identity(Identity) when is_list(Identity) ->
    identity(maps:from_list(Identity));
identity(Other) ->
    erlang:error(badarg, [Other]).

%% ssl's `cert` (a DER or a chain of them, leaf first) as PEM.
cert_pem(Der) when is_binary(Der) ->
    cert_pem([Der]);
cert_pem(Ders) when is_list(Ders), Ders =/= [] ->
    case lists:all(fun is_binary/1, Ders) of
        true -> public_key:pem_encode([{'Certificate', D, not_encrypted} || D <- Ders]);
        false -> erlang:error(badarg, [Ders])
    end;
cert_pem(Other) ->
    erlang:error(badarg, [Other]).

%% ssl's `key` ({Type, Der}) as PEM in its own encoding: libweida_mqtt reads
%% PKCS#1, SEC1 and PKCS#8.
key_pem({Type, Der}) when
    (Type =:= 'RSAPrivateKey' orelse Type =:= 'ECPrivateKey' orelse Type =:= 'PrivateKeyInfo'),
    is_binary(Der)
->
    public_key:pem_encode([{Type, Der, not_encrypted}]);
key_pem(Other) ->
    erlang:error(badarg, [Other]).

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
%% record's `reason`, `condition`, `os_code`): its `kind`, and the
%% `reason_code` of the kind, the Python package's _errors.class_of.
-spec failure(#{code := atom() | integer(), message := binary(), atom() => term()}) -> error().
failure(#{code := Code} = Raw) ->
    {Kind, Byte} = kind(Code, maps:get(reason, Raw, -1)),
    Error = maps:remove(reason, Raw#{kind => Kind}),
    WithByte =
        case Byte of
            undefined -> Error;
            _ -> Error#{reason_code => Byte}
        end,
    case Kind of
        'Io' -> WithByte;
        _ -> maps:remove(os_code, WithByte)
    end.

kind(connection_refused, Reason) ->
    by_byte(connect, Reason, {'UnspecifiedError', 16#80});
kind(server_disconnected, Reason) ->
    by_byte(disconnect, Reason, {'UnspecifiedError', 16#80});
kind(unavailable, Reason) ->
    % A refused feature is the kind of the code the server would have sent.
    case lists:member(Reason, maps:get(unavailable, tables())) of
        true -> by_byte(disconnect, Reason, {'Configuration', undefined});
        false -> {'Configuration', undefined}
    end;
kind(protocol, Reason) when Reason > 0 ->
    % The code this client would send in its DISCONNECT; 0 is none here.
    by_byte(disconnect, Reason, {'ProtocolError', 16#82});
kind(protocol, _Reason) ->
    {'ProtocolError', 16#82};
kind(receive_maximum_exceeded, _Reason) ->
    {'ReceiveMaximumExceeded', constant(<<"DISCONNECT_RECEIVE_MAXIMUM_EXCEEDED">>)};
kind(Code, _Reason) ->
    {plain(Code), undefined}.

plain(connection_closed) -> 'ConnectionClosed';
plain(unexpected_packet) -> 'UnexpectedPacket';
plain(authentication_method_mismatch) -> 'AuthenticationMethodMismatch';
plain(authentication_failed) -> 'AuthenticationFailed';
plain(session_present_without_state) -> 'SessionPresentWithoutState';
plain(quota_exhausted) -> 'QuotaExhausted';
plain(invalid_topic) -> 'InvalidTopic';
plain(acknowledgement_length_mismatch) -> 'AcknowledgementLengthMismatch';
plain(encode) -> 'EncodeError';
plain(configuration) -> 'Configuration';
plain(timeout) -> 'Timeout';
plain(not_connected) -> 'NotConnected';
plain(io) -> 'Io';
plain(runtime) -> 'Runtime';
% The caller's own wait giving up is what Timeout means to the caller of a
% receive with a deadline.
plain(again) -> 'Timeout';
plain(intr) -> 'Interrupted';
plain(inval) -> 'InvalidArgument';
plain(closed) -> 'Closed';
plain(panic) -> 'Panic';
plain(_Unknown) -> 'MqttError'.

by_byte(Packet, Reason, Fallback) ->
    maps:get(Reason, maps:get(Packet, tables()), Fallback).

%% The tables the classification and the checks read, built once from the
%% library's constants: the kind of every CONNACK and DISCONNECT code, the
%% CamelCase of its constant's name, so a code the library adds arrives
%% under its own name.
tables() ->
    case persistent_term:get({?MODULE, tables}, undefined) of
        undefined ->
            Constants = maps:from_list(?NIF:constants()),
            Tables = #{
                constants => Constants,
                connect => by_prefix(Constants, <<"WEIDA_MQTT_CONNECT_">>),
                disconnect => by_prefix(Constants, <<"WEIDA_MQTT_DISCONNECT_">>),
                disconnect_codes => [
                    V
                 || {<<"WEIDA_MQTT_DISCONNECT_", _/binary>>, V} <- maps:to_list(Constants)
                ],
                unavailable => [
                    maps:get(<<"WEIDA_MQTT_DISCONNECT_", Name/binary>>, Constants)
                 || Name <- [
                        <<"RETAIN_NOT_SUPPORTED">>,
                        <<"QOS_NOT_SUPPORTED">>,
                        <<"SHARED_SUBSCRIPTIONS_NOT_SUPPORTED">>,
                        <<"SUBSCRIPTION_IDENTIFIERS_NOT_SUPPORTED">>,
                        <<"WILDCARD_SUBSCRIPTIONS_NOT_SUPPORTED">>,
                        <<"TOPIC_ALIAS_INVALID">>
                    ]
                ]
            },
            persistent_term:put({?MODULE, tables}, Tables),
            Tables;
        Tables ->
            Tables
    end.

by_prefix(Constants, Prefix) ->
    Size = byte_size(Prefix),
    maps:from_list([
        {Value, {camel(Suffix), Value}}
     || {<<P:Size/binary, Suffix/binary>>, Value} <- maps:to_list(Constants), P =:= Prefix
    ]).

%% NOT_AUTHORIZED is 'NotAuthorized'.
camel(Suffix) ->
    Words = binary:split(Suffix, <<"_">>, [global]),
    binary_to_atom(
        iolist_to_binary([[string:uppercase(binary:part(W, 0, 1)), string:lowercase(binary:part(W, 1, byte_size(W) - 1))] || W <- Words])
    ).

op(Started, Wait, Deadline) ->
    result(weida_core:op(?NIF, Started, Wait, Deadline)).

deadline(Timeout) when Timeout =:= infinity; is_integer(Timeout), Timeout >= 0 ->
    weida_core:deadline(Timeout);
deadline(Timeout) ->
    erlang:error(badarg, [Timeout]).
