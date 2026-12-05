# MQTT 5 for JavaScript (`crates/js/weida-mqtt`, against the C ABI `libweida_mqtt` and the Python package `weida_mqtt`) — feature parity

## 1. What a row means

The package `weida-mqtt` (npm) is one Node-API addon written in C against `weida_mqtt.h`,
serving Node, Bun and Deno, with an ES module and TypeScript types on top: the MQTT 5.0 client of
`crates/mqtt/weida-mqtt` for JavaScript, over its C ABI `libweida_mqtt`
([mqtt-c.md](mqtt-c.md), [../c/mqtt.md](../c/mqtt.md)). It has two references, and every row is
read against both:

- the **C ABI**: every function of `weida_mqtt.h` is mapped here or has a row in §10 saying why
  not;
- the **Python package** `weida_mqtt` ([mqtt-py.md](mqtt-py.md)), which is the API reference: its
  classes, methods and options are here in JavaScript idiom (classes, `async` methods, async
  iterators, `AbortSignal`, `Symbol.dispose`, camelCase), and every deliberate difference is a row
  of §7.

The protocol-level parity against MQTT 5.0 itself is [mqtt.md](mqtt.md) and is not repeated. Verdicts
are **present** (with the test), **refused** (with the reason) or **absent** (with the reason);
there is no "partial".

The tests are `crates/js/weida-mqtt/test/unit/` (81 tests: values, topics, errors, options,
sessions, contexts; no socket) and `test/integration/` (44 tests: 19 against rumqttd 0.20.0, the
rest against scripted peers on loopback, TLS with certificates from the `openssl` command line),
run with `node --test`; neither tier has a per-test time limit (`AGENTS.md`), and the integration
waits report "still waiting for ..." on stderr at every ten seconds instead
(`crates/js/shared/testing/waits.js`).
`smoke.mjs` runs under node, bun and deno, and `package.sh` runs it from a fresh project that
installed the packed tarball. Measured on Node 24, Bun 1.4.5 and Deno 2.9.8 on darwin-arm64,
locally, and in the four js jobs (§9).

**Which broker.** One: **rumqttd 0.20.0** on `127.0.0.1:21884`, the listener of
`crates/mqtt/weida-mqtt/tests/interop/rumqttd.toml`, as for the Python package.
`test/integration/broker.js` probes the port once per file and skips the tests that need it with
the command that starts one where nothing answers (`test({ skip })`). rumqttd 0.20.0 does not build
on rustc 1.100 (its `metrics` 0.22.1 fails borrow checking, E0521, with or without `--locked`);
`cargo +1.99.1 install rumqttd --version 0.20.0` builds it.

### 1.1 How the package is built

The addon is `src/addon.c` (one JS function per `weida_mqtt.h` function the package uses, named
camelCase without the prefix) and `src/addon.h` (what the shared machinery needs of
`libweida_mqtt`), compiled with `crates/js/shared/src` (the waiter, the loader, the handle wrapper,
the error object and the value conversions, [crates/js/shared/README.md](../../crates/js/shared/README.md))
against the loader stub `weida_mqtt_dyn.h`: it does not link the library, `lib/native.js` has it
open `libweida_full` of `weida-native-full` when that is installed at this version, else the
`libweida_mqtt` beside the addon. Every call passes `timeout_ms = 0`; a wait that would block
returns `AGAIN`, and the JS layer watches the handle's descriptor through the addon's waiter
thread (§4). What a call hands out and the package only reads (an event, a delivery, the server's
limits, reason codes, a subscriptions snapshot, a text) is copied out into plain JS values in the
same native call and dropped.

| File | What it holds |
| --- | --- |
| `lib/index.js` | every class and function below |
| `lib/errors.js` | `MqttError`, registered with the addon |
| `lib/native.js` | the one load: the addon and `libraryPath` |
| `lib/index.d.ts` | the types |
| `lib/shared/` | the copies of `crates/js/shared/lib` (`Handle`, `call`, `op`, the loader), written by the build |

## 2. Classes

| C ABI | JavaScript | Python | Verdict |
| --- | --- | --- | --- |
| `weida_mqtt_context` | `new Context({ workerThreads? })` (one per core by default), `Context.owned(n)`, `Context.sharing(other)` (the same handle: dropping either drops it), `Context.current()` (always throws kind `"Runtime"`), `.connect(address, options?, { authenticator?, signal? })`, `.connectSession(address, session, options?, { authenticator?, signal? })`, both resolving with a frozen `{ client, events }` | `Context`, `.connect(...) -> (client, events)` | present; `context.test.js` "a context owns a reactor and shares it", "the worker threads are at least one", "the ambient reactor is absent", "a connect refuses what it cannot send before it starts", "a dropped context refuses a connect with Closed", every round trip of `interop.test.js` |
| `weida_mqtt_client_connect_full` and its op | `Context.connect` / `connectSession`: the op started, awaited through its descriptor and dropped on every path (an abort drops it, which aborts the connect) | the same | present; `interop.test.js` "the whole round trip from javascript", "a session survives a reconnect", `auth.test.js` "the rounds are answered by the authenticator" |
| `weida_mqtt_client` | `Client`: `.publish(message, { signal })`, `.subscribe(subscriptions, { subscriptionId?, signal })`, `.unsubscribe(filters, { signal })`, `.disconnect({ reasonCode?, sessionExpiryMs?, signal })`, `.ping({ signal })`, `.reauthenticate({ signal })`; getters `clientId`, `sessionPresent`, `resumption`, `isEncrypted`, `keepAliveMs`, `responseInformation`, `server`, `session`, `subscriptions`; `.responseTopic(suffix?)`; `.drop()` | `Client` with the same operations and properties | present; `interop.test.js` (every test), `hardening.test.js` "getters and disconnect do not wait for a stalled publish" |
| `weida_mqtt_client_publish` and its op | `Client.publish(message) -> Completion` | `Client.publish` | present; `interop.test.js` "a qos 2 publish is awaited to its pubcomp", "an aborted publish leaves the client usable" |
| `weida_mqtt_client_subscribe_with` and its op, `weida_mqtt_reason_codes` | `Client.subscribe(subscriptions, { subscriptionId }) -> number[]`, one code per filter in order (the codes copied out and dropped) | `Client.subscribe(..., subscription_id=)` | present; `interop.test.js` "the whole round trip from javascript", "a subscription identifier names the filter that matched", "a refusal carries the code the server would have sent" |
| `weida_mqtt_client_unsubscribe` and its op | `Client.unsubscribe(filters) -> number[]` | `Client.unsubscribe` | present; `interop.test.js` "an unsubscribe length mismatch is reported and not guessed" |
| `weida_mqtt_client_disconnect_with` and its op | `Client.disconnect({ reasonCode, sessionExpiryMs })`; a byte that is not a DISCONNECT code is a RangeError before anything starts | `Client.disconnect(reason_code, session_expiry=)` | present; `interop.test.js` "a session survives a reconnect", `hardening.test.js` "bad durations are refused before anything starts" |
| `weida_mqtt_client_ping`, `_reauthenticate` and their ops | `Client.ping()`, `Client.reauthenticate()` (served by the connection's authenticator, §4) | the same | present; `interop.test.js` "the connack reaches javascript", `auth.test.js` "a re-authentication asks the same authenticator again", "re-authenticating without a method is a configuration error" |
| `weida_mqtt_client_server_limits`, `weida_mqtt_server_limits` | `Client.server`: a frozen object of 15 keys, Python's 14 (`maximumQos`, `retainAvailable`, `receiveMaximum`, `maximumPacketSize`, `topicAliasMaximum`, `wildcardSubscriptionAvailable`, `subscriptionIdentifiersAvailable`, `sharedSubscriptionAvailable`, `serverKeepAliveMs`, `sessionExpiryIntervalMs`, `assignedClientIdentifier`, `responseInformation`, `serverReference`, `reasonString`) and `sendPacketCeiling` | `Client.server`, a dict of 14 keys | present; `interop.test.js` "the connack reaches javascript" |
| `weida_mqtt_client_resumption` | `Client.resumption`: `"resumed"`, `"fresh"` or `"discarded"` | — | present, an addition to Python's; `interop.test.js` "a session survives a reconnect", "the session of a plain connect resumes" |
| `weida_mqtt_client_session` | `Client.session`: the Session given to `connectSession`, or the connection's own (a handle sharing its state), the same object on every read | `Client.session`: the session given, else `None` | present; `interop.test.js` "the session of a plain connect resumes", "the connack reaches javascript"; a deliberate difference, §7 |
| `weida_mqtt_client_subscriptions`, `weida_mqtt_subscriptions` | `Client.subscriptions`, as `Session.subscriptions` | — (Python reads the session's) | present; `interop.test.js` "a subscription identifier names the filter that matched" |
| `weida_mqtt_events`, `weida_mqtt_event` | `Events`: `.recv({ signal }) -> Delivery \| null` (deliveries only; null once the connection ended in order; a server DISCONNECT throws its MqttError), `.nextEvent({ signal })` (a frozen `{ kind: "delivered", delivery }`, `{ kind: "completed", packetId, completion }`, `{ kind: "abandoned", packetId, cause }` or null; the end throws, an orderly one kind `"NotConnected"`), `[Symbol.asyncIterator]` over `recv` | `Events`: `async for`, `next_event()` | present; `interop.test.js` "the async iterator yields deliveries", "next event reports the end as an error", "a use after disconnect is not connected", "an aborted receive gives the delivery back", "a receive that times out loses nothing", "one task publishes while another consumes" |
| `weida_mqtt_delivery` | `Delivery`, frozen: `topic`, `payload`, `qos`, `retain`, `dup`, `packetId`, `subscriptionIds`, `properties` (`payloadFormatUtf8`, `messageExpiryMs`, `contentType`, `responseTopic`, `correlationData`, `userProperties`, `subscriptionIds`, `truncated`), `.origin(retainAsPublished?)`; no public constructor | `Delivery` | present; `interop.test.js` "the whole round trip from javascript", "a retained value is stored and then deleted", "empty bytes arrive as empty bytes and not as none" |
| `weida_mqtt_message` | `new Message(topic, payload?, { qos, retain, contentType, responseTopic, correlationData, messageExpiryMs, payloadFormatUtf8, userProperties })`, frozen; `Message.deleteRetained(topic, { qos })`; built into the C message for each publish and dropped | `Message(topic, payload, **kw)`, `Message.delete_retained` | present; `values.test.js` "a message carries what a publisher sets", "the delete is retain one and an empty payload", `convert.test.js` "the payload is the Uint8Array given" |
| `weida_mqtt_subscription` | `new Subscription(filter, { qos, noLocal, retainAsPublished, retainHandling })`, frozen; `.shared` asks the library | `Subscription(filter, qos, **kw)` | present; `values.test.js` "a subscription carries the four options of 3.8.3.1", "retain handling three is a protocol error and not a value", "a share prefix makes a subscription shared" |
| `weida_mqtt_will` | `new Will(topic, payload?, { qos, retain, delayMs, messageExpiryMs, contentType, responseTopic, correlationData })`, frozen | `Will` | present; `options.test.js` "a will is read back as written", `values.test.js` "a will topic is a topic name" |
| `weida_mqtt_tls_client` | `new Tls({ ca, identity, serverName, verify })`, frozen: `ca` PEM bytes, an `X509Certificate`, a path (string or `file:` URL) or an array of those; `identity` `{ cert, key }` with `cert` PEM bytes, an `X509Certificate` or an array of them and `key` PEM bytes or a private `KeyObject` | `Tls(ca, identity=(chain, key), server_name=, verify=)` | present; `tls.test.js` (all ten), `options.test.js` "a trust anchor is enough to build the options", "an X509Certificate is an anchor", "verifying with no anchor is refused where the options are built" |
| `weida_mqtt_connect_options`, `weida_mqtt_limits` | `new ConnectOptions({ ... })`, frozen, validated at construction (§5) | `ConnectOptions(client_id, **kw)` | present; `options.test.js` (all) |
| `weida_mqtt_session` | `new Session(clientId, options?)`: `clientId`, `inFlight`, `awaitingPubrel`, `isEmpty`, `receiveMaximum`, `sendQuota`, `subscriptions` (frozen records `{ filter, maximumQos, noLocal, retainAsPublished, retainHandling, subscriptionId, granted }`), `.matching(topic)`, `.clear()`, `.drop()`, `using` | `Session` | present; `session.test.js` (all), `interop.test.js` "a session survives a reconnect", "the send quota is the server's receive maximum" |
| `weida_mqtt_auth_queue`, `weida_mqtt_auth_request` | the `authenticator` of `connect` and `connectSession` (§4); `AuthRequest`: `kind` (`"challenge"`, `"finish"`), `data`, `.respond(data?)`, `.refuse()` | `authenticator=`, `AuthRequest` | present; `auth.test.js` (all twelve) |
| `weida_mqtt_matches`, `_check_topic_filter`, `_check_topic_name`, `_split_shared`, `weida_mqtt_shared` | `matches(filter, topic)`, `checkTopicFilter(filter)`, `checkTopicName(topic, { allowEmpty? })`, `splitShared(filter) -> { name, filter } \| null` | `matches`, `check_topic_filter`, `check_topic_name` | present; `values.test.js` "the specification's own worked examples match", "a leading wildcard never matches a dollar topic", "a shared filter matches on its filter alone", "the grammar of 4.7.1", "a topic name is not a pattern", "a share prefix makes a subscription shared" |
| `weida_mqtt_completion_is_error`, the publish op's kind and reason | `Completion` (`new Completion(kind, reasonCode?)`, frozen): `kind`, `reasonCode`, `accepted`, `isError` | `Completion` (no `is_error`) | present; `context.test.js` "a completion is one of four kinds and says whether it was accepted", `interop.test.js` "a qos 2 publish is awaited to its pubcomp" |
| `weida_mqtt_version`, `weida_mqtt_strerror` | `version()`, `strerror(code)`, `libraryPath()` | `version()`, `library_path()` | present; `load.test.js`, `errors.test.js` "every status code is an MqttError carrying its R9 name and description", `smoke.mjs` |
| the constants (R7) | `CONSTANTS` (every `WEIDA_MQTT_*` of the header by name, frozen), and Python's six: `NORMAL_DISCONNECTION`, `DISCONNECT_WITH_WILL_MESSAGE`, `DEFAULT_RECEIVE_MAXIMUM`, `DEFAULT_TOPIC_ALIAS_MAXIMUM`, `MAX_TOPIC_BYTES`, `SHARE_PREFIX`; and `MAX_PACKET_SIZE`, `MAX_KEEP_ALIVE_MS`, `MAX_INTERVAL_MS`, `MAX_TIMEOUT_MS` | the six | present; `context.test.js` "the constants are the header's" |
| the `_fd` functions, `weida_mqtt_poll` | not exposed: the addon's waiter thread polls the descriptors (§4) | `fileno()` on each handle | refused: no JavaScript runtime can watch a raw descriptor itself |
| the ops (`*_op`) | not exposed: a method starts its op, waits, and drops it in `finally` | `Op`, internal | refused: an op is the C caller's way to wait |

Every handle class (`Context`, `Client`, `Events`, `Session`, `AuthRequest`) releases its handle
when the garbage collector finalizes it, and `.drop()` and `[Symbol.dispose]()` (`using`) release
it at once; a dropped object throws kind `"Closed"` (`WEIDA_MQTT_ECLOSED`) without calling C, and
its pending waits reject with it before its descriptor closes. Present; `session.test.js` "a
dropped session is refused with Closed", "a session is disposable", `interop.test.js` "dropping a
client ends its pending waits with Closed".

## 3. Errors

One class, `MqttError`, extending the base every weida package's error shares
(`crates/js/shared/lib/errors.js`, `code` and `errno`), with:

- `code`: the R9 constant name, `"WEIDA_MQTT_ECONNECTION_REFUSED"` (null for a code this package
  does not know);
- `errno`: the positive status code;
- `kind`: what failed, **the name of the Python package's exception class for it**:
  `"NotAuthorized"`, `"RetainNotSupported"`, `"Timeout"`, `"InvalidTopic"`, ...; `"MqttError"` for
  an unknown code;
- `reasonCode`: the MQTT reason code byte of `kind` (`0x87` for `"NotAuthorized"`), null for a
  failure MQTT gives no byte (Python's `reason_code`);
- `condition`: the rule or wait that failed, when the library names one (Python's `condition`);
- `osCode`: the raw OS error of an `"Io"` failure (Python's `os_errno`);
- `message`: the library's text (Python's `cause`); `cause`, for a failed connect or
  re-authentication, what the authenticator threw (Python's `__cause__`).

The addon fills them from the thread-local record of the call that failed, read before any
JavaScript runs, or from the event that ended a connection.

**Python's 51 exception classes are `kind` here.** A JavaScript caller branches on a field, as on
Node's own `SystemError.code`, and `weida` (the JavaScript package) has one error class too; so
`except weida_mqtt.NotAuthorized` is `if (error.kind === "NotAuthorized")`. The mapping is
Python's `_errors.class_of`, implemented once in the addon (`classify` in `src/addon.c`):

| Library code | `kind` |
| --- | --- |
| `WEIDA_MQTT_ECONNECTION_REFUSED` | the class of its CONNACK code (22 `WEIDA_MQTT_CONNECT_*` names), `"UnspecifiedError"` for a byte no name has |
| `WEIDA_MQTT_ESERVER_DISCONNECTED` | the class of its DISCONNECT code (29 `WEIDA_MQTT_DISCONNECT_*` names), `"UnspecifiedError"` likewise |
| `WEIDA_MQTT_EUNAVAILABLE` | the code the server would have sent: `"RetainNotSupported"`, `"QosNotSupported"`, `"SharedSubscriptionsNotSupported"`, `"SubscriptionIdentifiersNotSupported"`, `"WildcardSubscriptionsNotSupported"`, `"TopicAliasInvalid"`; else `"Configuration"` |
| `WEIDA_MQTT_EPROTOCOL` | the code this client would send (`"MalformedPacket"` 0x81, `"ProtocolError"` 0x82, or another DISCONNECT name); `"ProtocolError"` with no byte |
| `WEIDA_MQTT_ERECEIVE_MAXIMUM_EXCEEDED` | `"ReceiveMaximumExceeded"` (0x93) |
| the other 14 library codes | `"ConnectionClosed"`, `"UnexpectedPacket"`, `"AuthenticationMethodMismatch"`, `"AuthenticationFailed"`, `"SessionPresentWithoutState"`, `"QuotaExhausted"`, `"InvalidTopic"`, `"AcknowledgementLengthMismatch"`, `"EncodeError"`, `"Configuration"`, `"Timeout"`, `"NotConnected"`, `"Io"`, `"Runtime"` |
| the ABI's codes | `EAGAIN` `"Timeout"` (the caller's own wait giving up), `EINTR` `"Interrupted"`, `EINVAL` `"InvalidArgument"`, `ECLOSED` `"Closed"`, `EPANIC` `"Panic"` |

So the 36 reason-code kinds, the 14 without a byte, the four of the ABI and the base: Python's
family, every name. Present; `errors.test.js` "the family is the 51 kinds of the Python package
and the ABI codes", "every CONNECT and DISCONNECT constant is the kind of its name and byte" (the
addon's tables held to the header's constants, the check Python makes at import), "a coded kind
carries its byte", "a refused feature is the kind of the code the server would have sent", "a
protocol failure is the code this client would send", "a code this package does not know is the
base and says so", "the abi codes record nothing and are not confused with an earlier failure",
`interop.test.js` "a refusal carries the code the server would have sent".

## 4. Waiting

| Behaviour | Verdict |
| --- | --- |
| The JS thread never blocks: every native call passes `timeout_ms = 0`, a wait that would block returns `AGAIN`, and the handle's descriptor is watched through the addon's waiter thread (`crates/js/shared/src/waiter.c`, the same as `weida`'s; one thread per package and runtime environment, its cost in [weida-js.md](weida-js.md) §4) | present by construction; every integration test |
| Every waiting method takes `{ signal }`; aborting rejects with `signal.reason` and drops the operation: a publish not yet on the wire is withdrawn, one on the wire is session state and runs to its end (the caller only stops waiting), as in Python's cancelled task. `AbortSignal.timeout(ms)` is the timeout, and where Python's blocking `Deliveries.recv(timeout=)` raises `Timeout`, `recv({ signal: AbortSignal.timeout(ms) })` rejects with the signal's `TimeoutError` | present; `interop.test.js` "an aborted publish leaves the client usable", "a receive that times out loses nothing", "the async iterator yields deliveries", "a retained value is stored and then deleted" (a negative window) |
| An aborted receive loses nothing: `weida_mqtt_events_next` is tried with timeout 0, and a try that gives up leaves the take in flight in the library, so the next receive gets the delivery. Python needs a kept-event buffer for a take that finished as its waiter was cancelled; a JavaScript try returns its event to the same synchronous call, so there is no such instant | present; `interop.test.js` "an aborted receive gives the delivery back" |
| Leaving a `for await` loop early leaves `Events` usable (as Python's `async for ... break`); `weida`'s iterators drop their reader instead, because there a reader is one of many and here `Events` is the connection's only stream | present; `interop.test.js` "the async iterator yields deliveries" |
| The authentication queue is served **while the operation that needs it is awaited** (`docs/c/mqtt.md`): `connect` with an `authenticator` creates a queue (bound 30 s, Python's `BOUND_MS`), and the queue's descriptor is watched beside the op's for as long as the connect, and later each `reauthenticate`, is awaited; each request is answered by the authenticator, which may return its answer or a promise of it (one surface for Python's plain and coroutine handlers). A Client keeps the queue and `drop()` drops both | present; `auth.test.js` (all twelve) |
| An idle process exits: a watch keeps the process alive only while it is pending | present; `smoke.mjs` exits on its own under all three runtimes |

## 5. Options

`new ConnectOptions({ ... })` takes one object of named options (an unknown name is a TypeError,
so a misspelling cannot pass silently), validates them at construction by building the C options
(every setter, the TLS terms included) and running `weida_mqtt_connect_options_validate`, and is
frozen; every option is read back as a field. The defaults are the protocol's and Python's.

| Python keyword | JavaScript option | Verdict |
| --- | --- | --- |
| `client_id` (positional) | `clientId` | present |
| `clean_start`, `request_response_information`, `request_problem_information` | `cleanStart`, `requestResponseInformation`, `requestProblemInformation` | present |
| `keep_alive` (seconds, 60.0) | `keepAliveMs` (60000; 0 disables the mechanism) | present; `values.test.js` "keep alive zero is legal and means off" |
| `session_expiry`, `connect_timeout`, `ping_timeout` (seconds) | `sessionExpiryMs`, `connectTimeoutMs`, `pingTimeoutMs` (milliseconds, rounded, not truncated) | present; `convert.test.js` "milliseconds round, not truncate", "bad milliseconds are exceptions" |
| — | `writeTimeoutMs` (`weida_mqtt_connect_options_set_write_timeout_ms`) | present, an addition: how long a write may make no progress; `options.test.js` "every option is read back as written" |
| `user_name`, `password` (bytes), `authentication_method`, `authentication_data` (bytes) | `userName`, `password`, `authenticationMethod`, `authenticationData` (bytes: a Uint8Array, another view or an ArrayBuffer; a string is a TypeError) | present; `values.test.js` "an unusable option is refused where it is written" |
| `will`, `tls`, `user_properties` | `will` (a `Will`), `tls` (a `Tls`), `userProperties` (an array of `[name, value]` pairs) | present |
| `receive_maximum`, `maximum_packet_size`, `topic_alias_maximum`, `max_subscription_ids`, `incoming_queue` | `receiveMaximum`, `maximumPacketSize`, `topicAliasMaximum`, `maxSubscriptionIds`, `incomingQueue` | present; `options.test.js` "a value the C type cannot hold is refused", "a receive maximum of zero is refused by the library" |
| — (Python's §5 row: six `Limits` fields with no keyword) | `maxUserProperties`, `incomingQueueBytes`, `maxInflight`, `maxInflightBytes`, `maxAliasBytes`, `maxAddresses` (a number or a BigInt) | present, an addition: every setter of `weida_mqtt_limits` has an option; `options.test.js` "every option is read back as written" |

## 6. Functions and values a caller reads

`version()`, `libraryPath()`, `strerror(code)`, `matches`, `checkTopicFilter`, `checkTopicName`,
`splitShared` (§2); `Delivery`, `Completion`, the `Client.server` and subscription records, the
events of `nextEvent`: every one copied out when it arrives and frozen, so holding one pins nothing
of the connection.

## 7. Deliberate differences from the Python package

| Python | JavaScript | Why |
| --- | --- | --- |
| two surfaces: `weida_mqtt` (asyncio) and `weida_mqtt.sync` (blocking, `Deliveries.recv(timeout=)`, `publish` without a timeout) | one: every waiting method returns a Promise | a JavaScript thread must not block, and the runtimes have no blocking idiom; the sync surface's tests (`test_sync.py`) map onto the asynchronous one where they have a JavaScript meaning (§8), the rest (the GIL released while blocked, the same session object in both surfaces, `publish` taking no `timeout`) have no counterpart |
| `Context.connect` returns a tuple `(client, events)` | a frozen `{ client, events }` | destructuring by name is the JavaScript idiom |
| durations in seconds (floats) | milliseconds (`...Ms`), rounded | `weida`, `setTimeout` and `AbortSignal.timeout` count milliseconds; a negative, infinite or NaN one is a RangeError |
| keyword arguments | one options object, an unknown key a TypeError | the JavaScript idiom; the TypeError is what Python's keyword check gives |
| 51 exception classes | one `MqttError` with `kind` (§3) | as `weida`; the class name is the `kind` |
| a refusal of the library at construction (`ConnectOptions`, `check_topic_filter`, `check_topic_name`) raised as `ValueError(cause)` | the `MqttError` itself (`kind` `"Configuration"` or `"InvalidTopic"`, the same text, `condition` the rule) | it keeps the code and the rule; checks the package makes itself throw TypeError (the wrong kind of value) or RangeError (one the C type or the protocol cannot hold), Python's TypeError and ValueError |
| `MqttError.reason_code` is the class's byte | `reasonCode` is the kind's byte | the same values: a CONNACK byte no name has is `"UnspecifiedError"` 0x80, a protocol failure with no byte `"ProtocolError"` 0x82 |
| a `bytes` payload is kept, other bytes-likes are copied | a Uint8Array is kept and read when the message is published; another view or an ArrayBuffer is viewed, not copied | JavaScript has no immutable bytes, so a copy would only add one: a caller that changes the array before the publish publishes the change |
| `Client.session` is `None` for a connect without a session | the connection's own session (`weida_mqtt_client_session`), which a later `connectSession` resumes | the C ABI hands it out for exactly that; `interop.test.js` "the session of a plain connect resumes" |
| `Session.subscriptions` are `(filter, granted_qos, subscription_id)` triples | records with every field of the snapshot, `granted` the SUBACK byte | the snapshot has seven fields, a record names them |
| `__repr__` of every class; an exception survives `pickle` | — | no JavaScript counterpart: Node's `util.inspect` shows a value's fields, and `structuredClone` keeps an error's message but not its class or fields |
| `Events` keeps an event taken as its waiter was cancelled | no buffer | not needed (§4) |
| a coroutine authenticator needs the asyncio surface | an authenticator may always return a promise | one surface |
| the Proactor fallback (`test_proactor.py`) | — | it serves an asyncio loop that cannot watch a descriptor (Windows); here the addon's waiter thread watches every descriptor with the library's own `weida_mqtt_poll` on every platform, so there is one path, run by `js-windows-amd64` |

What the package adds over Python, each from the C ABI: `Client.resumption`,
`Client.subscriptions`, `server.sendPacketCeiling`, `splitShared`, `checkTopicName`'s
`allowEmpty`, `writeTimeoutMs` and the six further `Limits` options, `Completion.isError`,
`strerror`, `CONSTANTS`, and the maxima constants.

## 8. Test evidence

Every case of the Python suite has a JavaScript test, in the tier Python has it in, except the
rows of §7 that have no counterpart. 125 tests: 81 unit, 44 integration.

**Against rumqttd 0.20.0**, this client on both sides of the broker (`interop.test.js`, 19 tests,
all run in the acceptance with the broker started): "a qos 2 publish is awaited to its pubcomp",
"the whole round trip from javascript", "empty bytes arrive as empty bytes and not as none", "the
async iterator yields deliveries", "a subscription identifier names the filter that matched", "a
retained value is stored and then deleted", "the session of a plain connect resumes", "a session
survives a reconnect", "the send quota is the server's receive maximum", "the connack reaches
javascript", "a refusal carries the code the server would have sent", "an unsubscribe length
mismatch is reported and not guessed" (rumqttd 0.20.0's measured disagreement,
[mqtt-py.md](mqtt-py.md) §8), "a use after disconnect is not connected", "next event reports the
end as an error", "an aborted publish leaves the client usable", "an aborted receive gives the
delivery back", "a receive that times out loses nothing", "one task publishes while another
consumes", "dropping a client ends its pending waits with Closed".

**Against scripted peers** (`peer.js`, a node:net or node:tls listener answering packet by packet):
TLS with trusted and untrusted authorities, a certificate for another name, no verification, and a
client identity the server asks for (`tls.test.js`, 10); the AUTH rounds, a refused round, a
throwing and a rejecting authenticator as the failure's `cause`, an asynchronous authenticator and
a re-authentication (`auth.test.js`, 12); a publish that is never acknowledged and arguments
refused before anything starts (`hardening.test.js`, 2); the codes of a SUBACK (one a refusal) and
an UNSUBACK, a QoS 1 delivery's packet identifier and its PUBACK, and the CONNACK's Maximum Packet
Size (`acks.test.js`, 1). The CI has no rumqttd, so this test is what checks those values on all
four platforms; each is read through an out-pointer, and an addon that read one in the same
argument list as the call writing it got it before the call when gcc built it on x86-64 (an empty
array of codes), which only `js-linux-amd64` showed.

The Python suite's wall-clock bound (`test_the_deadline_is_where_cancellation_goes` asserts the
receive waited more than 0.2 s) is not ported: `AGENTS.md` forbids asserting a wall-clock bound,
and the test keeps what it is about, that the expiry leaves the connection alone.

## 9. Packaging

| Row | Verdict |
| --- | --- |
| One package `weida-mqtt` for every platform: `lib/`, and per platform `prebuilds/<platform>-<arch>/weida_mqtt.node` with `libweida_mqtt` beside it; it keeps the package contract of [crates/js/shared/README.md](../../crates/js/shared/README.md), so the js jobs build, test, smoke, pack and publish it with no job naming it | present; `crates/js/shared/check.mjs` |
| `weida-native-full` is an optional peer dependency at this version: installed, the addon opens its `libweida_full`, the library `weida` opens too, and `weida/mqtt` is this package | present; `combination.mjs`: weida, weida-mqtt and `weida/mqtt` report weida-native-full's `libraryPath()`, weida's in-process round trip runs while an MQTT connect waits on its descriptor, and the process maps exactly one weida library (under node on every platform through `process.report`, under bun on Linux through `/proc/self/maps`) |
| The tarball installs offline into a fresh project and runs with no Rust toolchain on `PATH` | present; `package.sh` (`package.ps1`): `smoke.mjs` there under node, bun and deno, without an argument (values, the matcher, the refusals, a session and a context; no socket) and with `full` (a connect to a closed port fails with a named MqttError, and a round trip against a scripted broker) |
| The smoke's round trip under deno | absent from the package check: its scripted broker is a JavaScript listener, which deno runs only with `--allow-net`, and the contract's deno runs with `--allow-read --allow-env --allow-ffi` (the package needs no more: its sockets are the library's). `full` under deno runs the closed-port connect, which crosses the waiter, and says the round trip was not run; with `--allow-net` added it runs (measured locally) |
| The packed version is the workspace version; the committed `package.json` says `0.0.0-dev` | present; `package.mjs` checks the installed version, `smoke.mjs` the library's |
| Node 20 and up (`engines`), Bun and Deno load the same addon | present; the four js jobs |

## 10. What is not mapped

| C ABI | Verdict |
| --- | --- |
| `weida_mqtt_client_connect`, `_connect_session`, `_connect_with` | present through `weida_mqtt_client_connect_full`, which takes the session and the queue as NULL where these leave them out |
| `weida_mqtt_client_subscribe`, `weida_mqtt_client_disconnect` | present through `_subscribe_with` (identifier -1 for none) and `_disconnect_with` (expiry -1 for none) |
| `weida_mqtt_message_delete_retained` | present as `Message.deleteRetained`, a Message with RETAIN 1 and an empty payload, built like any other |
| `weida_mqtt_message_check`, `weida_mqtt_subscription_check`, `weida_mqtt_server_limits_require`, `_check_topic_alias` | absent: the publish and subscribe ops run the same checks against the same limits before the wire and reject with the same kinds (`interop.test.js` "a refusal carries the code the server would have sent"); a separate pre-check is the C caller's way to ask before building an op, and Python has none |
| `weida_mqtt_limits_validate` | absent: `ConnectOptions` validates the limits with the rest of the options at construction |
| `weida_mqtt_connect_options_keep_alive_seconds`, `_effective_ping_timeout_us`, `_effective_write_timeout_us` | absent: values derived from the options for a C caller's own timers; the library applies them, and `Client.keepAliveMs` reads the one in force |
| `weida_mqtt_auth_queue_set_bound_ms` | absent: the bound is 30 s, as Python's, and the connect is bounded by `connectTimeoutMs` first |
| `weida_mqtt_subscriptions_find` and the per-index getters | present as the copied-out records; `find` is `Array.prototype.find` |
| `weida_mqtt_text` | present inside `Client.responseTopic`, copied out and dropped |

## 11. Sources

`crates/js/weida-mqtt/` (`src/addon.c`, `src/addon.h`, `lib/`, `test/`, `smoke.mjs`,
`combination.mjs`, `build.sh`, `build.ps1`, `package.sh`, `package.ps1`, `package.json`,
`README.md`); `crates/js/shared/` (its README: the package contract, the loader rule, an addon's
C side); `crates/mqtt/weida-mqtt-c/include/weida_mqtt.h` and `weida_mqtt_dyn.h`;
[mqtt-c.md](mqtt-c.md), [../c/mqtt.md](../c/mqtt.md), [mqtt-py.md](mqtt-py.md),
[weida-js.md](weida-js.md), [mqtt.md](mqtt.md).
