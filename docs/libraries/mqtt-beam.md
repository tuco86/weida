# MQTT 5 for Erlang and Elixir (`crates/beam/weida_mqtt`, against the C ABI `libweida_mqtt` and the Python package `weida_mqtt`) — feature parity

## 1. What a row means

The package is one OTP application, `weida_mqtt`, built with rebar3: a NIF written in C against
`weida_mqtt.h` (`c_src/weida_mqtt_nif.c`) and the module `weida_mqtt` on top, which Elixir calls
as `:weida_mqtt`: the MQTT 5.0 client of `crates/mqtt/weida-mqtt` over its C ABI
`libweida_mqtt` ([mqtt-c.md](mqtt-c.md), [../c/mqtt.md](../c/mqtt.md)). It has two references,
and every row is read against both:

- the **C ABI**: every function of `weida_mqtt.h` is mapped here or has a row in §9 saying why
  not. As in [weida-beam.md](weida-beam.md), the API is one function per C function, named like
  it without the `weida_mqtt_` prefix, with a trailing timeout on every waiting function;
- the **Python package** `weida_mqtt` ([mqtt-py.md](mqtt-py.md)), which is the API reference:
  its classes, methods and options are here in Erlang idiom (`{ok, _} | {error, Map}`, maps for
  options and values, binaries for payloads, processes and messages for what Python does with
  callbacks), and every deliberate difference is a row of §7.

The protocol-level parity against MQTT 5.0 itself is [mqtt.md](mqtt.md) and is not repeated. The
JVM and JavaScript packages ([mqtt-jvm.md](mqtt-jvm.md), [mqtt-js.md](mqtt-js.md)) made the same
choices where Erlang has the same reasons. Verdicts are **present** (with the test), **refused**
(with the reason) or **absent** (with the reason); there is no "partial".

The machinery every BEAM application shares (waiting, handles, attachments, the loader rule, the
application contract, the kind tables) is `weida_core` and
[crates/beam/shared](../../crates/beam/shared/README.md); [weida-beam.md](weida-beam.md) §2 to §5
describe it and hold here unless a row below says otherwise.

The tests are EUnit modules in `test/`: 65 unit tests (`weida_mqtt_errors_tests`,
`weida_mqtt_values_tests`, `weida_mqtt_session_tests`, `weida_mqtt_context_tests`,
`weida_mqtt_load_tests`: values, topics, errors, options, TLS terms, sessions, contexts; no
socket) and 54 integration tests (`*_io_tests`: `weida_mqtt_interop_io_tests`, 23 against
rumqttd 0.20.0; `weida_mqtt_auth_io_tests`, `weida_mqtt_tls_io_tests`,
`weida_mqtt_events_io_tests`, `weida_mqtt_hardening_io_tests` and `weida_mqtt_acks_io_tests`
against scripted peers on loopback, `test/weida_mqtt_peer.erl` over `gen_tcp` and `ssl`, TLS with
certificates from the `openssl` command line). No test has a time limit and none asserts a
wall-clock bound. `smoke.exs` runs from Elixir, `combination/weida_mqtt_combination.erl` in the
combination of every application (§8).

**Which broker.** One: **rumqttd 0.20.0** on `127.0.0.1:21884`, the listener of
`crates/mqtt/weida-mqtt/tests/interop/rumqttd.toml`, as for the other packages.
`weida_mqtt_broker:tests/2` probes the port once and skips the tests that need it, printing the
command that starts one, where nothing answers. Every publish a test must receive is at QoS 1
(rumqttd 0.20.0 can drop a QoS 0 one when concurrent runs share it).

### 1.1 How the package is built

`c_src/weida_mqtt_nif.c` (one NIF per `weida_mqtt.h` function the package uses, or per value it
builds) and `c_src/glue.h` (what the shared C side needs of `libweida_mqtt`) are compiled with
`crates/beam/shared/c_src` against the loader stub `weida_mqtt_dyn.h`: the NIF links no weida
library and opens `libweida_full` of `weida_native_full` when that application is present at this
version, else the `libweida_mqtt` in its `priv/<platform>/`. `c_src/kinds.txt` lists the 13 handle
kinds whose `_drop` and `_fd` the shared tools generate the table of. Every call passes
`timeout_ms = 0`. What a call hands out and the package only reads (an event, a delivery, the
server's limits, reason codes, a subscriptions snapshot, a text) is copied into Erlang terms in
the same NIF call and dropped. A value the package builds (a message, a Will, a subscription, the
TLS terms, the limits, the connect options) is built by one NIF call from all of its fields, used
by the call that needs it, and dropped. Each value read out through an out-pointer is read in a
statement after the call that wrote it (gcc on x86-64 evaluates an argument list in an order of
its own, [mqtt-js.md](mqtt-js.md) §8).

## 2. Functions

| C ABI | Erlang (`weida_mqtt`) | Python | Verdict |
| --- | --- | --- | --- |
| `weida_mqtt_context` | `context_new/0` (one worker thread per logical processor), `context_owned(N)` (`N >= 1`, else `badarg`), `context_current/0` (always `'Runtime'`) | `Context`, `Context.current()` | present; `weida_mqtt_context_tests` "a context owns a reactor, and its term is the reactor's", "the worker threads are at least one", "the ambient reactor is absent", "a dropped context refuses a connect with Closed" |
| `weida_mqtt_client_connect`, `_connect_session`, `_connect_with`, `_connect_full` and the connect op | `client_connect(Ctx, Address, Options, Timeout)`, `client_connect_session(.., Session, Timeout)`, `client_connect_with(.., Authenticator, Timeout)`, `client_connect_full(.., Session, Authenticator, Timeout)` (either `undefined`), each `{ok, {Client, Events}}`; the op is started, awaited and dropped on every path, which aborts an unfinished connect | `Context.connect(...) -> (client, events)` | present; every interop test, `weida_mqtt_context_tests` "a connect refuses what it cannot send before it starts", `weida_mqtt_auth_io_tests` |
| `weida_mqtt_client` getters | `client_client_id/1`, `client_session_present/1`, `client_resumption/1` (`resumed`, `fresh`, `discarded`), `client_is_encrypted/1`, `client_keep_alive_us/1`, `client_response_information/1` (`undefined` when none), `client_response_topic/1,2` (`none` without Response Information), `client_server_limits/1`, `client_session/1`, `client_subscriptions/1`: plain values, or a failure for a dropped client | `Client` properties | present; `weida_mqtt_interop_io_tests` "the connack reaches erlang", "a session survives a reconnect", `weida_mqtt_hardening_io_tests` "getters and disconnect do not wait for a stalled publish" |
| `weida_mqtt_client_publish` and its op | `client_publish(Client, Message, Timeout) -> {ok, Completion}` | `Client.publish` | present; "a qos 2 publish is awaited to its pubcomp", "a publish given up leaves the client usable" |
| `weida_mqtt_client_subscribe_with`, `_subscribe` and its op, `weida_mqtt_reason_codes` | `client_subscribe(Client, [Subscription], Timeout)`, `client_subscribe_with(.., SubscriptionId, Timeout)` -> `{ok, [Code]}`, one code per filter in order | `Client.subscribe(..., subscription_id=)` | present; "the whole round trip from erlang", "a subscription identifier names the filter that matched", `weida_mqtt_acks_io_tests` |
| `weida_mqtt_client_unsubscribe` and its op | `client_unsubscribe(Client, [Filter], Timeout) -> {ok, [Code]}` | `Client.unsubscribe` | present; "an unsubscribe length mismatch is reported and not guessed", `weida_mqtt_acks_io_tests` |
| `weida_mqtt_client_disconnect`, `_disconnect_with` and its op | `client_disconnect(Client, Timeout)`, `client_disconnect(Client, ReasonCode, Timeout)`, `client_disconnect_with(Client, ReasonCode, SessionExpiryMs \| undefined, Timeout)`; a byte that is no DISCONNECT code is `badarg` before anything starts | `Client.disconnect(reason_code, session_expiry=)` | present; "a session survives a reconnect", `weida_mqtt_hardening_io_tests` "bad arguments are refused before anything starts" |
| `weida_mqtt_client_ping`, `_reauthenticate` and their ops | `client_ping(Client, Timeout)`, `client_reauthenticate(Client, Timeout)` (answered by the connection's authenticator, §5) | the same | present; "the connack reaches erlang", `weida_mqtt_auth_io_tests` "a re-authentication asks the same authenticator again", "re-authenticating without a method is a configuration error" |
| `weida_mqtt_client_server_limits`, `weida_mqtt_server_limits` | a map of Python's 14 fields (`maximum_qos`, `retain_available`, `receive_maximum`, `maximum_packet_size`, `topic_alias_maximum`, `wildcard_subscription_available`, `subscription_identifiers_available`, `shared_subscription_available`, `server_keep_alive_us`, `session_expiry_interval_us`, `assigned_client_identifier`, `response_information`, `server_reference`, `reason_string`) and `send_packet_ceiling` | `Client.server` | present; "the connack reaches erlang", "the send quota is the server's receive maximum", `weida_mqtt_acks_io_tests` |
| `weida_mqtt_client_session` | `client_session/1`: the session given, or the connection's own (a handle sharing its state) | `Client.session`, `None` without one | present; "the session of a plain connect resumes"; §7 |
| `weida_mqtt_client_subscriptions`, `weida_mqtt_subscriptions` | `client_subscriptions/1`, `session_subscriptions/1`: lists of maps (`filter`, `maximum_qos`, `no_local`, `retain_as_published`, `retain_handling`, `subscription_id`, `granted`) | Python reads the session's triples | present; "a subscription identifier names the filter that matched" |
| `weida_mqtt_events`, `weida_mqtt_event` | `events_recv(Events, Timeout)`: `{ok, Delivery}` (deliveries only), `eof` once the connection ended in order, a server DISCONNECT its failure; `events_next(Events, Timeout)`: `{ok, Event}` (`#{kind := delivered, delivery}`, `#{kind := completed, packet_id, completion}`, `#{kind := abandoned, packet_id, cause}`), the end a failure (an orderly one `'NotConnected'`), then `eof`; `events_deliver(Events, Pid) -> {ok, Pump}` sends `{weida_mqtt_event, Events, Result}` until the end or `events_stop(Pump)` | `async for`, `next_event()`, `weida_mqtt.sync.Deliveries.recv(timeout=)` | present; "deliveries arrive as messages, and stopping leaves the stream usable", "next event reports the end as an error", "a use after disconnect is not connected", `weida_mqtt_events_io_tests` |
| `weida_mqtt_delivery` | a map: `topic`, `payload`, `qos`, `retain`, `dup`, `packet_id`, `origin`, `origin_as_published`, `payload_format_utf8`, `message_expiry_us`, `content_type`, `response_topic`, `correlation_data`, `user_properties` (pairs in order), `subscription_ids`, `truncated`; absent values `undefined`; `delivery_origin(D[, RetainAsPublished])` (`retained`, `live`, `unknowable`) | `Delivery` | present; "the whole round trip from erlang", "a retained value is stored and then deleted", "empty bytes arrive as empty bytes and not as undefined", `weida_mqtt_values_tests` "a delivery's origin depends on Retain As Published" |
| `weida_mqtt_message`, `weida_mqtt_message_delete_retained` | a map: `topic` and `payload`, `qos`, `retain`, `payload_format_utf8`, `message_expiry_ms`, `content_type`, `response_topic`, `correlation_data`, `user_properties`; `message_delete_retained(Topic[, Qos])` | `Message(topic, payload, **kw)`, `Message.delete_retained` | present; `weida_mqtt_values_tests` "a message is checked where it is published, before anything starts", "the delete is retain one and an empty payload", "a QoS outside 0, 1 and 2 is refused" |
| `weida_mqtt_subscription`, `weida_mqtt_subscription_is_shared` | a map: `filter`, `qos`, `no_local`, `retain_as_published`, `retain_handling`; `subscription_is_shared/1` | `Subscription` | present; "a subscription carries the four options of 3.8.3.1", "retain handling three is a protocol error and not a value", "a share prefix makes a subscription shared" |
| `weida_mqtt_will` | a map under `will`: `topic`, `payload`, `qos`, `retain`, `delay_ms`, `message_expiry_ms`, `content_type`, `response_topic`, `correlation_data` | `Will` | present; "a Will topic is a topic name", "every connect option is one the library takes" |
| `weida_mqtt_tls_client` | a map under `tls`: `ca` (PEM, `{cacertfile, Path}`, `{cacerts, [Der]}` or a list of them, in order), `identity` (`{ChainPem, KeyPem}` or ssl's `#{cert => Der \| [Der], key => {Type, Der}}`, PEM-encoded by `public_key`), `server_name`, `verify` | `Tls(ca, identity=, server_name=, verify=)` | present; `weida_mqtt_tls_io_tests` (all ten), `weida_mqtt_values_tests` "a trust anchor is enough to build TLS terms", "anchors are PEM, DER certificates or a list of them", "verifying with no anchor is refused where the options are checked", "not verifying needs no anchor", "text that is not PEM is refused", "a server name that is neither a DNS name nor an address is refused" |
| `weida_mqtt_connect_options`, `weida_mqtt_limits`, `_connect_options_validate` | a map (§6); `connect_options_validate(Options) -> ok \| {error, _}` builds and validates it as a connect does | `ConnectOptions(client_id, **kw)` | present; `weida_mqtt_values_tests` "every connect option is one the library takes", "an unusable option is refused where it is checked" |
| `weida_mqtt_session` | `session_new(ClientId[, Options])` (the limits validated), `session_client_id/1`, `session_is_empty/1`, `session_in_flight/1`, `session_awaiting_pubrel/1`, `session_send_quota/1`, `session_receive_maximum/1`, `session_clear/1`, `session_subscriptions/1`, `session_matching(Session, Topic)` | `Session` | present; `weida_mqtt_session_tests` (all six), "a session survives a reconnect", "the send quota is the server's receive maximum" |
| `weida_mqtt_auth_queue`, `weida_mqtt_auth_request` | the authenticator process of `client_connect_with/5` and `client_connect_full/6` (§5); a request is a handle: `auth_request_kind/1` (`challenge`, `finish`), `auth_request_data/1`, `auth_request_answer(Req, Data \| undefined)`, `auth_request_refuse/1` | `authenticator=`, `AuthRequest` | present; `weida_mqtt_auth_io_tests` (all fifteen), `weida_mqtt_context_tests` "an authenticator is another process, given by pid or registered name" |
| `weida_mqtt_matches`, `_check_topic_filter`, `_check_topic_name`, `_split_shared`, `weida_mqtt_shared` | `matches/2`, `check_topic_filter/1`, `check_topic_name(Topic[, AllowEmpty])` (`ok` or the failure), `split_shared/1` (`{ok, #{name, filter}}` or `none`) | `matches`, `check_topic_filter`, `check_topic_name` | present; "the specification's own worked examples match", "a leading wildcard never matches a dollar topic", "a shared filter matches on its filter alone", "the grammar of 4.7.1", "a topic name is not a pattern" |
| `weida_mqtt_completion_is_error`, the publish op's kind and reason | a map `#{kind := sent \| acknowledged \| complete \| refused, reason_code}`; `completion_accepted/1`, `completion_is_error/1` (a map or a byte) | `Completion` | present; "a completion says whether it was accepted and whether it is an error", "a qos 2 publish is awaited to its pubcomp" |
| `weida_mqtt_version`, `weida_mqtt_strerror` | `version/0`, `library_path/0`, `strerror(Code)` (an R9 atom or an integer of either sign) | `version()`, `library_path()` | present; `weida_mqtt_load_tests`, `weida_mqtt_errors_tests` "every status code is an atom carrying its R9 description", `smoke.exs` |
| the constants (R7) | `constants/0` (every `WEIDA_MQTT_*` of the header by name), `constant(Name)` (with or without the prefix; `badarg` for another), and `include/weida_mqtt.hrl` with Python's six and the maxima as macros | the six | present; "the constants are the header's" |
| the `_fd` functions, `weida_mqtt_poll` | not exposed: the NIF hands the descriptor to the VM's own poller (§5) | `fileno()` | refused: a process waits in `receive`, not on a descriptor |
| the ops (`*_op`) | not exposed: a function starts its op, waits, and drops it when the wait ends | `Op`, internal | refused: an op is the C caller's way to wait |

A handle is an opaque term. `drop/1` releases one of any kind at once; a dropped handle answers
every call with `#{kind := 'Closed', code := closed}` without calling C, and its pending waits, in
any process, end with it. A handle that is never dropped is released when the garbage collector
frees its last term. Present; `weida_mqtt_session_tests` "a dropped session is refused with
Closed", `weida_mqtt_interop_io_tests` "dropping the events ends their pending waits with closed".

## 3. Errors

A failure is `{error, Map}`, the map carrying:

- `kind`: what failed, **the name of the Python package's exception class for it** as an atom
  (`'NotAuthorized'`, `'RetainNotSupported'`, `'Timeout'`, `'InvalidTopic'`, ...;
  `'MqttError'` for a code this package does not know);
- `code`: the R9 code as a snake_case atom (`connection_refused` to `runtime`, then the ABI's
  `again`, `intr`, `inval`, `closed`, `panic`), an integer for a code this package does not know;
- `message`: the library's text (Python's `cause`);
- each only where it applies: `reason_code`, the MQTT reason code byte of the kind (Python's
  `reason_code`); `condition`, the rule or wait that failed; `os_code`, the OS error of an
  `'Io'` failure (Python's `os_errno`); `cause`, the exit reason of an authenticator process
  that ended (Python's `__cause__`, §5).

The NIF reads the thread-local record in the same call that failed. The classification is
Python's `_errors.class_of`, implemented once in `weida_mqtt`, with the CONNECT and DISCONNECT
tables derived from the header's `WEIDA_MQTT_CONNECT_*` and `WEIDA_MQTT_DISCONNECT_*` constants
(the CamelCase of each name), exactly as [mqtt-jvm.md](mqtt-jvm.md) §3 tabulates it: the 36
reason-code kinds, the 14 without a byte, the ABI's four and the base. A caller's own wait giving
up is `#{kind := 'Timeout', code := again}` with no `reason_code`. Present;
`weida_mqtt_errors_tests` (all nineteen), `weida_mqtt_values_tests` "every reason code is its own
kind under one map", "the failures with no reason code are kinds too",
`weida_mqtt_interop_io_tests` "a refusal carries the code the server would have sent".

A caller's mistake (a term of the wrong shape, an unknown key, a value the C type or the protocol
cannot hold, a string with a NUL) raises `badarg` before C sees it: Python's `TypeError` and
`ValueError` of the package's own checks. A refusal of the library (a filter the grammar forbids,
options it cannot use) is the failure map, with the library's code and text. Present;
`weida_mqtt_errors_tests` "a caller's mistake is badarg, an ABI refusal InvalidArgument",
`weida_mqtt_values_tests` "a NUL character is refused, not truncated", "integers are held to
their C type".

## 4. Waiting

| Behaviour | Verdict |
| --- | --- |
| No NIF call blocks a scheduler and none is dirty: every C call passes `timeout_ms = 0`, and the calling process waits in `receive` for the handle's descriptor through the VM's poller (`weida_core`, [weida-beam.md](weida-beam.md) §4) | present by construction; every io test past its first `again` |
| Every waiting function takes a trailing `Timeout` (milliseconds or `infinity`); a passed timeout drops the operation and returns `'Timeout'`: a publish not yet on the wire is withdrawn, one on the wire is session state and runs to its end | present; `weida_mqtt_context_tests` "every function that waits takes a trailing timeout", `weida_mqtt_interop_io_tests` "a publish given up leaves the client usable" |
| A timeout of 0 tries once and does not wait | present; "a timeout of zero tries once and does not wait" |
| A receive that times out, or whose process is killed while it waits, loses nothing: the take stays in the library, and an event taken in the instant the caller left goes back to `Events` for the next receive, also one already waiting on the descriptor | present; "a receive that times out loses nothing", "a receive whose process died leaves the delivery to the next" (interop and `weida_mqtt_events_io_tests`), `weida_mqtt_events_io_tests` "an event a stopped delivery took reaches the receive already waiting" |
| Deliveries as messages (`events_deliver/2`), Python's `async for`: stopping leaves the stream usable and loses nothing; a dead receiving process ends the pump | present; "deliveries arrive as messages, and stopping leaves the stream usable", `weida_mqtt_events_io_tests` "events arrive as messages, and a stop loses none" |
| One process publishes while another consumes on the same connection, and the same calls from any process | present; "one process publishes while another consumes", "the qos 2 round trip runs unchanged from a process of its own", "subscribe, publish and receive from processes of their own", "a refusal is the same from a process of its own" |
| The getters and `client_disconnect` never wait for an operation in progress | present; `weida_mqtt_hardening_io_tests` "getters and disconnect do not wait for a stalled publish" |

## 5. Enhanced authentication

| Behaviour | Verdict |
| --- | --- |
| The authenticator is a process, given by pid or registered name (resolved at the connect; the caller itself, an unregistered name or `undefined` is `badarg`). The connect makes the authentication queue (bound 30 s, Python's `BOUND_MS`), and a guard process serves it from the connect on: each request is the message `{weida_mqtt_auth, Queue, {ok, Request}}` to the authenticator, answered with `auth_request_answer/2` or `auth_request_refuse/1`, from any process | present; `weida_mqtt_auth_io_tests` "the rounds are answered by the authenticator", "a registered authenticator is found by its name", "an authenticator may wait for an answer another process computes", "an authenticator may hand the request to another process" |
| A refused round, a request dropped unanswered, a server that does not prove itself, and a challenge without an authenticator fail the connect with `'AuthenticationFailed'` | present; "a refused challenge fails the connect", "a request dropped unanswered is a refusal", "a server that does not prove itself is refused", "without an authenticator the server's challenge fails the connect" |
| An authenticator that exits refuses: the guard monitors it, attaches its exit reason to the queue before it refuses the request it held and every later one, so the failure's `cause` is that reason (Python's `__cause__`), also for a later re-authentication | present; "an authenticator that exits fails the connect with its exit reason as the cause", "an authenticator killed while it holds the request is the cause the same way", "an authenticator gone before a re-authentication is its cause" |
| The queue lives with the client: re-authentication asks the same authenticator again, and dropping the client (or the garbage collector freeing it) ends the queue, which the authenticator learns as `{weida_mqtt_auth, Queue, {error, #{kind := 'Closed'}}}`; a failed connect drops its queue | present; "a re-authentication asks the same authenticator again", "a re-authentication from another process with an authenticator that waits", "a dropped client ends the authenticator's requests"; the queue travels as an attachment of the op and then of the client (`weida_core` `attach/2`) |

## 6. Options

The connect options are a map; `undefined` values are left out. Durations given are whole
milliseconds (`_ms`), durations read are the C ABI's microseconds (`_us`). A key the package does
not know, or a value out of its C type, is `badarg`; a refusal of the library is the failure of
the connect or of `connect_options_validate/1` (kind `'Configuration'` or `'InvalidTopic'`).

| Python keyword | Erlang key | Verdict |
| --- | --- | --- |
| `client_id` | `client_id` (empty or absent asks the server to assign one) | present |
| `clean_start`, `request_response_information`, `request_problem_information` | the same | present; "every connect option is one the library takes" |
| `keep_alive` (seconds) | `keep_alive_ms`, whole seconds (the library refuses a rest), read as `client_keep_alive_us/1` | present; "keep alive zero is legal and means off", "a keep alive under a second is refused by the library" |
| `session_expiry`, `connect_timeout`, `ping_timeout` (seconds) | `session_expiry_ms`, `connect_timeout_ms`, `ping_timeout_ms` | present; "a negative interval is refused", "none and zero are different options" |
| — | `write_timeout_ms` | present, an addition (as the JVM's and JavaScript's) |
| `user_name`, `password`, `authentication_method`, `authentication_data` | the same, binaries | present; "an unusable option is refused where it is checked" |
| `will`, `tls`, `user_properties` | `will` (a map, §2), `tls` (a map, §2), `user_properties` (pairs, in order, repeatable names) | present |
| `receive_maximum`, `maximum_packet_size`, `topic_alias_maximum`, `max_subscription_ids`, `incoming_queue` | the same | present; "integers are held to their C type", `weida_mqtt_session_tests` "the limits come from the options" |
| — (six `Limits` fields with no keyword) | `max_user_properties`, `incoming_queue_bytes`, `max_inflight`, `max_inflight_bytes`, `max_alias_bytes`, `max_addresses` | present, an addition (as the JVM's and JavaScript's) |

## 7. Deliberate differences from the Python package

| Python | Erlang | Why |
| --- | --- | --- |
| two modules: asyncio and `weida_mqtt.sync` | one module; every waiting function blocks its calling process with a trailing timeout, and concurrency is processes | a waiting process is the BEAM's future; Python's sync tests are the interop tests run from processes of their own |
| 51 exception classes | one failure map with `kind` (§3) | `{error, _}` is the Erlang idiom; `except NotAuthorized` is a match on `#{kind := 'NotAuthorized'}` |
| a refusal of the library at construction raised as `ValueError(cause)` | the failure map with the library's code and text | it keeps the code and the rule, as the JVM and JavaScript packages do |
| `Context.connect` returns `(client, events)` | `{ok, {Client, Events}}` | the tuple is Erlang's own |
| keyword arguments, value classes | maps, checked at the call that uses them | the Erlang idiom for many optional fields |
| durations in seconds (floats) | milliseconds in (`_ms`), the ABI's microseconds out (`_us`) | integers, named by unit; no float rounding |
| a plain or a coroutine authenticator | a process receiving the requests as messages | a callback inside the NIF's wait would run on a scheduler; a message lets the authenticator be any process, block or delegate |
| `Deliveries.recv` raises `NotConnected` at an orderly end | `events_recv/2` returns `eof`; `events_next/2` returns the failure, then `eof` | an end of stream is a value in Erlang (`file:read/2`); "next event reports the end as an error" |
| `Client.session` is `None` without a session | the connection's own session | the C ABI hands it out for exactly that, as in the JVM and JavaScript packages |
| `Session.subscriptions` are triples | maps with every field of the snapshot | the snapshot has seven fields |
| `async for` over deliveries | `events_deliver/2` and `events_stop/1`, or a loop over `events_recv/2` | messages are a process's stream |
| an exception survives `pickle` | a failure map is a term | any term survives `term_to_binary/1`; nothing to promise |
| the GIL released while a sync call blocks, the Proactor fallback | — | no counterpart: no call waits inside C, and the VM's poller watches every descriptor |

What the package adds over Python, each from the C ABI (as the JVM and JavaScript packages):
`client_resumption/1`, `client_subscriptions/1`, `send_packet_ceiling`, `split_shared/1`,
`check_topic_name/2`'s `AllowEmpty`, `write_timeout_ms` and the six further limits,
`completion_is_error/1`, `strerror/1`, `constants/0`, the maxima, and the `code` of a failure.

## 8. Packaging

| Row | Verdict |
| --- | --- |
| One OTP application `weida_mqtt` over `weida_core`, by the application contract of `crates/beam/shared/README.md`: `c_src/build.sh` builds `priv/<platform>/weida_mqtt_nif.so` against `$WEIDA_LIB_DIR` and copies `libweida_mqtt` beside it; without `WEIDA_LIB_DIR` it takes the prebuilt `priv/` | present; `crates/beam/shared/check.sh` and the `beam-linux-*` jobs, which name no application |
| The NIF links no weida library and refuses a C library of another version | present; the build checks the NIF's `NEEDED` entries or load commands, `weida_mqtt_load_tests` "the library is of this application's version" |
| The loader rule: `libweida_full` of `weida_native_full` at exactly this version, else its own `libweida_mqtt`; `library_path/0` says which | present; `weida_mqtt_load_tests` "this node follows the loader rule", the combination |
| weida_mqtt, weida and weida_native_full in one node open `libweida_full` once and share its instance | present; `combination/weida_mqtt_combination.erl` under `crates/beam/shared/combine.sh`: both report weida_native_full's `library_path()`, weida's in-process round trip runs while an MQTT connect waits on its descriptor (the scripted broker answers only after it), a second consumer of the same path reads the error record a failing `check_topic_filter/1` left on the same scheduler thread, and the node maps exactly one weida library |
| The package runs alone with no Rust toolchain | present; `crates/beam/shared/package.sh` compiles the staged package in a fresh directory and runs `smoke.exs` there: the version, the values, the matcher and the refusals, a session and a context, and with `full` a connect to a closed port that fails as `'Io'` and a round trip against a scripted broker |
| The version is the workspace version, computed at compile time | present; `smoke.exs` checks `WEIDA_WORKSPACE_VERSION` |
| Elixir calls `:weida_mqtt` directly; no Elixir module | present; `smoke.exs` |
| Hex: `weida_mqtt` at the workspace version with the natives of linux-amd64 and linux-arm64, `weida_core` required and `weida_native_full` optional at exactly it, MIT and Apache-2.0 | present as the `publish-hex` dry run (`crates/beam/shared/README.md`, "Publishing") |
| macOS | present on arm64 by hand: both tiers, the smoke, the package and the combination on darwin-arm64; no job builds them there |
| Windows | absent: no Windows BEAM job, and the NIF selects POSIX descriptors |

## 9. What is not mapped

| C ABI | Verdict |
| --- | --- |
| `weida_mqtt_message_check`, `weida_mqtt_subscription_check`, `weida_mqtt_server_limits_require`, `_check_topic_alias` | absent: the publish and subscribe ops run the same checks against the same limits before the wire and fail with the same kinds; Python has no pre-check |
| `weida_mqtt_limits_validate` | absent as a function: `session_new/2` and every connect validate the limits with the rest of the options |
| `weida_mqtt_connect_options_keep_alive_seconds`, `_effective_ping_timeout_us`, `_effective_write_timeout_us` | absent: values derived for a C caller's own timers; `client_keep_alive_us/1` reads the one in force |
| `weida_mqtt_auth_queue_*`, `weida_mqtt_auth_queue_set_bound_ms` | absent: the queue is internal to the connect and its guard (§5); the bound is 30 s, as Python's |
| `weida_mqtt_subscriptions_find` and the per-index getters | present as the copied-out maps; `find` is a search of the list |
| `weida_mqtt_text` | present inside `client_response_topic/1,2`, copied out and dropped |

## 10. Sources

`crates/beam/weida_mqtt/`: `c_src/` (`weida_mqtt_nif.c`, `glue.h`, `kinds.txt`, `build.sh`),
`src/` (`weida_mqtt.erl`, `weida_mqtt_nif.erl`, `weida_mqtt.app.src`), `include/weida_mqtt.hrl`,
`rebar.config`, `develop.sh`, `smoke.exs`, `test/`, `combination/`; `crates/beam/weida_core/`,
`crates/beam/shared/` (its README.md is the application contract);
`crates/mqtt/weida-mqtt-c/include/weida_mqtt.h` and `weida_mqtt_dyn.h`; [mqtt-c.md](mqtt-c.md),
[../c/mqtt.md](../c/mqtt.md), [mqtt-py.md](mqtt-py.md), [mqtt-jvm.md](mqtt-jvm.md),
[mqtt-js.md](mqtt-js.md), [weida-beam.md](weida-beam.md), [mqtt.md](mqtt.md).
