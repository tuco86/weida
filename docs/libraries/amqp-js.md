# AMQP 1.0 for JavaScript (`crates/js/weida-amqp`, against the C ABI `libweida_amqp` and the Python package `weida_amqp`) — feature parity

## 1. What a row means

The package `weida-amqp` (npm) is one Node-API addon written in C against `weida_amqp.h`,
serving Node, Bun and Deno, with an ES module and TypeScript types on top: the AMQP 1.0 client of
`crates/amqp/weida-amqp` for JavaScript, over its C ABI `libweida_amqp`
([amqp-c.md](amqp-c.md), [../c/amqp.md](../c/amqp.md)). It has two references, and every row is
read against both:

- the **C ABI**: every function of `weida_amqp.h` is mapped here or has a row in §10 saying why
  not;
- the **Python package** `weida_amqp` ([amqp-py.md](amqp-py.md)), which is the API reference: its
  functions, classes, methods and keywords are here in JavaScript idiom (classes, `async` methods,
  async iterators, `AbortSignal`, `Symbol.dispose`, camelCase, one options object), and every
  deliberate difference is a row of §7.

The protocol-level parity against the OASIS standard is [amqp.md](amqp.md), and the comparison
with python-qpid-proton is [amqp-py.md](amqp-py.md); neither is repeated. Verdicts are
**present** (with the test), **refused** (with the reason) or **absent** (with the reason); there
is no "partial".

The tests are `crates/js/weida-amqp/test/unit/` (168 tests: the codec, the values, the errors,
the options, the conversions, the surface, the loader; no socket) and `test/integration/` (49
tests: 3 against fe2o3-amqp 0.18.4, the rest against a scripted peer on loopback, TLS with
certificates from the `openssl` command line), run with `node --test`; neither tier has a
per-test time limit (`AGENTS.md`), and the integration waits report "still waiting for ..." on
stderr at every ten seconds instead (`crates/js/shared/testing/waits.js`). `smoke.mjs` runs under
node, bun and deno, and
`package.sh` runs it from a fresh project that installed the packed tarball. Measured on Node 24,
Bun 1.4.5 and Deno 2.9.8 on darwin-arm64, locally, and in the four js jobs (§9).

**Which peer.** The foreign one is **fe2o3-amqp 0.18.4**, the Rust example
`crates/amqp/weida-amqp/examples/fe2o3_peer.rs` run as a child process for one connection, as for
the Python package: `test/integration/fe2o3.js` finds it under `$CARGO_TARGET_DIR`, else the
workspace's `target/`, in the debug or the release profile, and the three tests skip with the one
command that builds it (`cargo build -p weida-amqp --example fe2o3_peer`) where it is absent. The
CI's js jobs do not build it (WP-32): js-darwin-arm64 and js-windows-amd64 found one their
workspace's other jobs built and ran all three (217 passed, none skipped, at the ci tier), the two
Linux js containers have none and skip them (214 passed, 3 skipped); the acceptance also runs them
locally.

### 1.1 How the package is built

The addon is `src/addon.c` (one JS function per `weida_amqp.h` function the package uses, named
camelCase without the prefix) and `src/addon.h` (what the shared machinery needs of
`libweida_amqp`), compiled with `crates/js/shared/src` (the waiter, the loader, the handle wrapper,
the error object and the value conversions, [crates/js/shared/README.md](../../crates/js/shared/README.md))
against the loader stub `weida_amqp_dyn.h`: it does not link the library, `lib/native.js` has it
open `libweida_full` of `weida-native-full` when that is installed at this version, else the
`libweida_amqp` beside the addon. Every call passes `timeout_ms = 0`; a wait that would block
returns `AGAIN`, and the JS layer watches the handle's descriptor through the addon's waiter
thread (§5). What a call hands out and the package only reads (a delivery, an outcome, a terminus
the peer sent, a credit or window snapshot, a state, an event, the sections of a decoded message,
the peer's `open`) is copied out into plain JS values in the same native call and dropped.

| File | What it holds |
| --- | --- |
| `lib/index.js` | `connect`, `Connection`, `Session`, `Link`, the constants, `version`, `libraryPath`, `strerror` |
| `lib/values.js` | `Message`, `Source`, `Target`, `TlsClient`, `Delivery`, `Outcome`, `Credit`, `Windows`, `Negotiated`, `decodeMessage`, the builders of the C handles (as the Python package's `_values.py`) |
| `lib/amqp-value.js` | the small AMQP codec for what the library carries as encoded bytes: `encode`, `decode`, `AmqpSymbol`, `Described`, `Uuid` (as `_amqp_value.py`) |
| `lib/errors.js` | `AmqpError`, registered with the addon, and `CONDITIONS` |
| `lib/native.js` | the one load: the addon and `libraryPath` |
| `lib/index.d.ts` | the types |
| `lib/shared/` | the copies of `crates/js/shared/lib` (`Handle`, `call`, `op`, the conversions, the loader), written by the build |

## 2. Connections, sessions and links

| C ABI | JavaScript | Python | Verdict |
| --- | --- | --- | --- |
| `weida_amqp_context_owned`, `weida_amqp_connection_connect` and its op | `connect(host, port, { containerId, hostname, maxFrameSize, channelMax, idleTimeOutMs, saslUser, saslPassword, saslAnonymous, saslExternal, handshakeTimeoutMs, workerThreads, tls, tlsMode, tlsServerName, offeredCapabilities, desiredCapabilities, closeBudgetMs, writeTimeoutMs, maxResolvedAddresses, signal })`: the options built and validated, a context of `workerThreads` (1) made, the connect op awaited through its descriptor, the context dropped once the connect ended (the connection keeps the reactor) | `connect(host, port, **kw)`, the same keywords | present; `options.test.js` (the refusals before a socket), every test of `link.test.js`, `messages.test.js`, `sasl.test.js`, `tls.test.js`, `interop.test.js` |
| `weida_amqp_connection` | `Connection`: `.begin({ incomingWindow, outgoingWindow, handleMax, offeredCapabilities, desiredCapabilities, signal })`, `.close({ condition, description, signal })`, `.closed({ signal })` ("closed", "closed: <condition>", "failed: <reason>"), `.remote()`, `.state()`, `.isUsable()`, `.options()`, `.drop()` | `Connection` with the same methods; no `options()` | present; `messages.test.js` "the connection reports what the peer opened with", "the connection reads back the options it was made with", `link.test.js` "a condition is its own kind", "detaching, ending and closing say why" |
| `weida_amqp_connection_remote`, `weida_amqp_remote_open_*` | `Connection.remote()`: a frozen `{ containerId, hostname, maxFrameSize, channelMax, idleTimeOutMs, offeredCapabilities, desiredCapabilities, outgoingFrameSize }` | `remote()`, a dict of the same eight (`idle_time_out` in seconds) | present; `messages.test.js` "the connection reports what the peer opened with" |
| `weida_amqp_connection_state`, `weida_amqp_state_kind`, `_is_usable`, `_condition`, `_failure`; `weida_amqp_connection_closed` and its op | `state()`, `isUsable()`, `closed()` | the same | present; as above |
| `weida_amqp_connection_get_options`, the getters of `weida_amqp_connection_options` | `Connection.options()`: every value the connection was made with, frozen (the TLS terms were spent building it; the password is never handed back) | — | present, an addition; `messages.test.js` "the connection reads back the options it was made with", `sasl.test.js`, `tls.test.js` |
| `weida_amqp_connection_begin` and its op, `weida_amqp_session_options` | `Connection.begin(...)`; NULL options where none is given | `begin(**kw)` | present; `link.test.js` (every test) |
| `weida_amqp_session` | `Session`: `.attach(name, role, address?, { sndSettleMode, rcvSettleMode, maxMessageSize, dynamic, source, target, initialDeliveryCount, offeredCapabilities, desiredCapabilities, signal })`, `.flow({ echo, signal })`, `.end({ condition, description, signal })`, `.outgoingChannel()`, `.incomingChannel()`, `.windows()`, `.state()`, `.maySend()`, `.nextEvent({ signal })`, `.events()` | `Session`; no events, no link capabilities or initial delivery count | present; `link.test.js` "the session windows are readable", "a session reports how it ended", `options.test.js` (the link options) |
| `weida_amqp_session_attach` and its op, `weida_amqp_link_options` | `Session.attach`: a sender names a target and a receiver a source; a whole `Source`/`Target` takes the address's place; a role or settle mode outside the set is refused (kind "Configuration") with the names | `attach(name, role, address=None, **kw)` | present; `options.test.js` (the eight tests of the attach options, from "a role outside the set is refused"), `link.test.js` "the answering attach is data and is readable" |
| `weida_amqp_session_events_fd`, `_next_event`, `weida_amqp_session_event_*` | `Session.nextEvent()`: `{ kind: "ended", error }` or null; `Session.events()`, an async iterator | — | present, an addition from the C ABI; `link.test.js` "a session reports how it ended" |
| `weida_amqp_link` | `Link`: reads `name()`, `role()`, `outputHandle()`, `inputHandle()`, `negotiated()`, `remoteSource()`, `remoteTarget()`, `credit()`, `state()`, `maySend()`, `unsettled()`; credit `grantCredit(n)`, `drain()`, `stop()`, `replenishSessionWindow()`; sending `send(body, options)`, `sendNowait(body, options)`, `sendPayload(octets)`, `settled(deliveryId)`; receiving `nextDelivery()`, `for await`, `nextEvent()`, `events()`; settling `accept(id)`, `reject(id, { condition, description })`, `release(id)`, `modify(id, { deliveryFailed, undeliverableHere })`, `settleRange(first, last, outcome, options)`; `detach({ closed, condition, description })` | `Link` with the same, but no `remote_source`, `remote_target`, `send_payload`, events | present; `link.test.js` (all seventeen), `messages.test.js`, `interop.test.js` |
| `weida_amqp_link_send` and its op, `weida_amqp_sent` | `Link.send(body, options)` resolves with the delivery's terminal state, an Outcome (null on a link that settles on send); `sendNowait` with a frozen `{ deliveryId, deliveryTag, frames }` | `send`, `send_nowait` | present; `link.test.js` "await send returns the outcome the peer committed to", "a rejection arrives as an outcome with its reason", `messages.test.js` "send nowait returns the delivery and settled waits for its outcome", "a sender in settled mode has no outcome to wait for", `interop.test.js` "a send is accepted by a fe2o3 receiver", "a pipelined send is settled by the same peer" |
| `weida_amqp_link_send_payload` and its op | `Link.sendPayload(octets)`: an encoded message sent as its octets (a forwarder's send: the bare message is not re-encoded) | — | present, an addition; `messages.test.js` "an encoded message is sent as its octets" |
| `weida_amqp_link_settled` and its op | `Link.settled(deliveryId)`; a delivery this end does not hold is kind "Configuration"; an outcome the op took as an aborted wait gave up is kept for the next `settled` of that delivery (Python's salvage) | `settled` | present; `messages.test.js` "send nowait returns the delivery and settled waits for its outcome" |
| `weida_amqp_link_next_delivery`, `_events_fd`, `weida_amqp_delivery` | `Link.nextDelivery()`, `for await (const d of link)` | `next_delivery()`, `async for` | present; `link.test.js` "nothing arrives before credit is granted", "the delivery stream is an async iterator", "a receive aborted while waiting loses no delivery", "a receive that times out loses nothing and leaves the link usable", `interop.test.js` "a delivery from a fe2o3 sender is settled from javascript" |
| `weida_amqp_link_next_event`, `weida_amqp_link_event_*` | `Link.nextEvent()`: `{ kind: "delivery", delivery }`, `{ kind: "outcome", deliveryId, outcome, settled }`, `{ kind: "flow", credit }`, `{ kind: "detached", error }` or null; `Link.events()`. Reading an outcome here takes it, so a link is read either through the events or through `send`/`settled`, not both | — | present, an addition from the C ABI; `link.test.js` "the link events report the flow, the outcome and the detach" |
| `weida_amqp_link_grant_credit`, `_drain`, `_stop`, `_replenish_session_window` and their ops | `grantCredit(n)` (sets, does not add), `drain()`, `stop()` (link-credit 0 with echo), `replenishSessionWindow()` | the same | present; `link.test.js` "nothing arrives before credit is granted", "a drain and a stop go out as flows" |
| `weida_amqp_link_accept`, `_reject`, `_release`, `_modify`, `_settle` and their ops, `weida_amqp_outcome_new` and setters | `accept`, `reject`, `release`, `modify` (tri-state flags: null leaves the node's policy in charge), `settleRange(first, last, "accepted" \| "rejected" \| "released" \| "modified", ...)`; "received" and a misspelled name are refused (kind "Configuration") | the same | present; `link.test.js` "the settling calls reach the peer as their dispositions" (each disposition read off the wire), `values.test.js` "received is not an outcome", "a misspelled name is refused, not defaulted" |
| `weida_amqp_link_detach`, `weida_amqp_session_end`, `weida_amqp_connection_close` and their ops | `detach({ closed, condition, description })`, `end({ condition, description })`, `close({ condition, description })` | the same | present; `link.test.js` "detaching, ending and closing say why" (each performative read off the wire) |
| the link accessors (`_name`, `_role`, `_output_handle`, `_input_handle`, `_get_state`, `_negotiated`, `_remote_source`, `_remote_target`, `_credit`, `_may_send`, `_unsettled`), the session accessors (`_outgoing_channel`, `_incoming_channel`, `_get_state`, `_windows`, `_may_send`) | async methods; an accessor that answers `EAGAIN` while an operation of the same object runs is asked again a millisecond later (§5) | the same, coroutines | present; `link.test.js` "the answering attach is data and is readable", "the session windows are readable", "nothing arrives before credit is granted" |
| `weida_amqp_link_unsettled`, `weida_amqp_unsettled`, `weida_amqp_pending` | `Link.unsettled()`: frozen `{ deliveryId, deliveryTag, ours, theirs, settledHere, settledThere }` records (`ours`/`theirs` an outcome's name or null) | `unsettled()`: `(id, tag, ours, theirs, settled_here)` tuples | present; `messages.test.js` "send nowait returns the delivery and settled waits for its outcome", `link.test.js` "the settling calls reach the peer as their dispositions" |
| the `_fd` functions, `weida_amqp_poll` | not exposed: the addon's waiter thread polls the descriptors (§5) | `fileno()` | refused: no JavaScript runtime can watch a raw descriptor itself |
| the ops (`*_op`) | not exposed: a method starts its op, waits, and drops it in `finally` | `Op`, internal | refused: an op is the C caller's way to wait |

Every handle class (`Connection`, `Session`, `Link`) releases its handle when the garbage
collector finalizes it, and `.drop()` and `[Symbol.dispose]()` (`using`) release it at once; a
dropped object throws kind `"HandleClosed"` (`WEIDA_AMQP_ECLOSED`) without calling C, and its
pending waits reject with it before its descriptor closes. A session keeps its connection object
and a link its session (as Python's `_parent`), so a connection object that is unreachable is
not finalized while its links are used. Present; `surfaces.test.js` "a dropped handle refuses
what is asked of it", "the handles have no public constructor and are disposable", `link.test.js`
"dropping a link ends its pending receive with HandleClosed".

## 3. Messages and values

| C ABI | JavaScript | Python | Verdict |
| --- | --- | --- | --- |
| `weida_amqp_message_new_data`, `_new_value` and the setters of the header, the properties, the application properties (`_set_property_encoded`), the annotations and the footer | `new Message(body, { text, value, durable, priority, ttlMs, firstAcquirer, deliveryCount, messageId, correlationId, userId, to, subject, replyTo, contentType, contentEncoding, groupId, replyToGroupId, groupSequence, absoluteExpiryTime, creationTime, applicationProperties, messageAnnotations, deliveryAnnotations, footer })`, frozen; built into the C message for each send and dropped. `body` is bytes (one `data` section); a string is refused unless `text: true` (an `amqp-value` string); `value` sends any value `encode` spells | `Message(body, **kw)` | present; `values.test.js` (the message tests), `convert.test.js`, `messages.test.js` "every field of a send reaches the wire", "a message built once is sent as it is", "a message and its fields are not both given" |
| the identifiers in four types (`_set_message_id_ulong`, `_uuid`, `_binary`, `_string`, and the correlation id's) | `messageId`, `correlationId`: a string, an integer (a number or a BigInt, ulong), bytes or a `Uuid` | `str`, `int`, `bytes`, `uuid.UUID` | present; `values.test.js` "an identifier is one of four types" |
| `weida_amqp_message_encode`, `weida_amqp_bytes` | `Message.encode()`: the octets a send puts on the wire | — (internal) | present, an addition; `values.test.js` (every message test reads its encoding back), `messages.test.js` "a message built once is sent as it is" |
| `weida_amqp_message_decode` and the getters of a message | `decodeMessage(octets)`: the frozen sections (`header`, `properties`, `applicationProperties`, `messageAnnotations`, `deliveryAnnotations`, `footer`, `body`) and `bareMessage`, the octets of the bare message (what a signature covers) | `_values.decode_sections`, internal | present, public here; `values.test.js` "the bare message is the octets after the header and the annotations", "octets that are not a message are a decode failure" |
| `weida_amqp_delivery` | `Delivery`, frozen: `deliveryId`, `deliveryTag`, `messageFormat`, `settled`, `handle`, `payload`; the sections by method (`body()`, `header()`, `properties()`, `applicationProperties()`, `messageAnnotations()`, `deliveryAnnotations()`, `footer()`, `bareMessage()`), decoded once on the first and kept; a payload that does not decode throws kind "Decode" from each and stays settleable | `Delivery` with the same, no `bare_message()` | present; `messages.test.js` "the sections a peer wrote are read once and kept", "a message that does not decode is a decode failure and stays settleable", `link.test.js` "a delivery hands back the same objects on every access" |
| `weida_amqp_outcome` getters | `Outcome`, frozen: `name`, `mayBeRedelivered`, `incrementsDeliveryCount`, `error` (`{ condition, description }`), `deliveryFailed`, `undeliverableHere` (null where unset), `messageAnnotations`; `String(outcome)` is the name | `Outcome`, equal to its name | present; `values.test.js` "the four states", "a rejection carries its reason", "a modification's flags are tri-state", "a modification carries annotations" |
| `weida_amqp_source`, `weida_amqp_target` setters, getters, `_encode`, `_decode` | `new Source(address?, { durable, expiryPolicy, timeoutSeconds, dynamic, dynamicNodeProperties, distributionMode, filter, defaultOutcome, outcomes, capabilities })`, `new Target(address?, { ... })`, frozen; `.encode()`, `Source.decode(octets)`, `Target.decode(octets)`; read back from a peer's attach with every field set | `Source`, `Target` (no public encode or decode) | present; `values.test.js` "a source with everything set", "a dynamic target", "what is not set reads as the library's default", "a name outside the set is refused with the names", "a terminus is a value" |
| `weida_amqp_negotiated` | `Negotiated`, frozen: `sndSettleMode`, `rcvSettleMode`, `sourceAddress`, `targetAddress`, `remoteSource`, `remoteTarget`, `maxMessageSize`, `offeredCapabilities` | `Negotiated` | present; `link.test.js` "the answering attach is data and is readable" |
| `weida_amqp_credit` | `Credit`, frozen: `deliveryCount`, `linkCredit`, `available`, `drain`, and from the C ABI `role`, `deliveryLimit`, `maySend` | `Credit` (the first four) | present; `link.test.js` "nothing arrives before credit is granted", "the link events report the flow, the outcome and the detach" |
| `weida_amqp_windows` | `Windows`, frozen: the six variables, and from the C ABI `seenRemoteBegin`, `maySend`, `wireNextIncomingId` | `Windows` (the six, `as_dict()`) | present; `link.test.js` "the session windows are readable" |
| `weida_amqp_tls_client` | `new TlsClient({ ca, identity, serverName, verify })`, frozen: `ca` PEM bytes, an `X509Certificate`, a path (a string or a `file:` URL) or an array of those; `identity` `{ cert, key }` with `cert` PEM bytes, an `X509Certificate` or an array of them and `key` PEM bytes or a private `KeyObject` | `TlsClient(ca, identity=(chain, key), server_name=, verify=)` | present; `tls.test.js` (all sixteen), `values.test.js` "an authority is bytes, a path or a list", "an identity is a chain and a key", "what is not pem is refused where the connection is configured" |
| the encoded values of the C ABI (annotations, footer, filters, node properties, default outcome, a value body) | `encode(value, { symbolKeys })`, `decode(octets)`, `AmqpSymbol`, `Described`, `Uuid` (§7 for the shapes) | `encode`, `decode`, `Symbol`, `Described` | present; `amqp-value.test.js` (thirty-two) |
| the constants (R7) | `CONSTANTS` (every `WEIDA_AMQP_*` of the header by name, frozen), Python's `PORT`, `SECURE_PORT`, `DEFAULT_MAX_FRAME_SIZE`, `DEFAULT_CHANNEL_MAX`, `DEFAULT_WINDOW`, `DEFAULT_HANDLE_MAX`, `DEFAULT_IDLE_TIME_OUT_MS`, `DEFAULT_HANDSHAKE_TIMEOUT_MS`, and `DEFAULT_CLOSE_BUDGET_MS`, `DEFAULT_WRITE_TIMEOUT_MS`, `DEFAULT_MAX_RESOLVED_ADDRESSES`, `DEFAULT_MAX_MESSAGE_SIZE`, `MAX_TIMEOUT_MS`, `UNMAPPED_CHANNEL_CONDITION` (`weida_amqp_unmapped_channel_condition`) | eight constants | present; `options.test.js` "the defaults are the library's" |
| `weida_amqp_version`, `weida_amqp_strerror` | `version()`, `libraryPath()`, `strerror(code)` | `version()`, `library_path()` | present; `load.test.js`, `errors.test.js` "every status code has a description", `smoke.mjs` |

## 4. Options

`connect`, `begin` and `attach` take one object of named options (an unknown name is a TypeError,
so a misspelling cannot pass silently); every value is checked where it is written and the
library's validation runs before a socket is opened. The defaults are the library's, and
Python's where Python chose one (`workerThreads` 1).

| Python keyword | JavaScript option | Verdict |
| --- | --- | --- |
| `container_id` (`"weida-amqp-py"`) | `containerId` (`"weida-amqp-js"`) | present; `messages.test.js` "the connection reads back the options it was made with" |
| `hostname`, `max_frame_size`, `channel_max`, `offered_capabilities`, `desired_capabilities`, `max_resolved_addresses`, `worker_threads` | `hostname`, `maxFrameSize`, `channelMax`, `offeredCapabilities`, `desiredCapabilities`, `maxResolvedAddresses`, `workerThreads` | present; `options.test.js` "a frame size below the minimum names it", "the types are held", `messages.test.js` (read back) |
| `idle_time_out`, `handshake_timeout`, `close_budget`, `write_timeout` (seconds) | `idleTimeOutMs`, `handshakeTimeoutMs`, `closeBudgetMs`, `writeTimeoutMs` (milliseconds, rounded); `idleTimeOutMs` null leaves the library's 60 s and 0 advertises none | present; `options.test.js` "a duration the clock cannot express is an exception", `messages.test.js` (read back) |
| `sasl_user` + `sasl_password`, `sasl_anonymous`, `sasl_external` (True or an authorization identity) | `saslUser` + `saslPassword`, `saslAnonymous`, `saslExternal` (true or an identity); two mechanisms, or PLAIN with half its pair, are kind "Configuration" before a socket | present; `options.test.js` "two sasl mechanisms are refused", "plain needs both a user and a password", `sasl.test.js`, `tls.test.js` "a client identity is presented and external authenticates with it", "an external authorization identity is the initial response" |
| `tls`, `tls_mode` ("direct" with `tls`, "layered"), `tls_server_name` | `tls`, `tlsMode`, `tlsServerName` | present; `tls.test.js` |
| `begin(incoming_window=, outgoing_window=, handle_max=, offered_capabilities=, desired_capabilities=)` | the same, camelCase | present; `link.test.js` (every begin) |
| `attach(..., snd_settle_mode=, rcv_settle_mode=, max_message_size=, dynamic=, source=, target=)` | the same, camelCase; and `initialDeliveryCount`, `offeredCapabilities`, `desiredCapabilities` from the link options of the C ABI | present; `options.test.js` "every settle mode is accepted", "the further options of an attach are read back as written" |
| `Source(timeout=)` (whole seconds) | `timeoutSeconds` | present; `values.test.js` "a source with everything set" (§7: the one duration that is not milliseconds, because the protocol counts it in seconds) |

## 5. Waiting

| Behaviour | Verdict |
| --- | --- |
| The JS thread never blocks: every native call passes `timeout_ms = 0`, a wait that would block returns `AGAIN`, and the handle's descriptor is watched through the addon's waiter thread (`crates/js/shared/src/waiter.c`; one thread per package and runtime environment, its cost in [weida-js.md](weida-js.md) §4) | present by construction; every integration test |
| Every waiting method takes `{ signal }`; aborting rejects with `signal.reason` and drops the operation, which cancels it in the library (as Python's cancelled task). `AbortSignal.timeout(ms)` is the timeout, and where Python's blocking `next_delivery(timeout=)` returns None, `nextDelivery({ signal: AbortSignal.timeout(ms) })` rejects with the signal's `TimeoutError` | present; `link.test.js` "a receive that times out loses nothing and leaves the link usable", "an aborted connect leaves nothing behind", `options.test.js` "an aborted connect starts nothing" |
| An aborted receive loses nothing: `weida_amqp_link_next_delivery` is tried with timeout 0, and a try that gives up leaves the take in flight in the library, so the next receive gets the delivery. Python keeps a delivery taken as its waiter was cancelled; a JavaScript try returns its delivery to the same synchronous call, so there is no such instant | present; `link.test.js` "a receive aborted while waiting loses no delivery" |
| An aborted `settled` keeps an outcome its op took (Python's salvage): the op is waited once more before it is dropped, and an outcome found is the next `settled` of that delivery's | present by construction (`lib/index.js`, `Link.settled`) |
| A read of a link or a session (`credit()`, `negotiated()`, `state()`, `windows()`, `maySend()`, `unsettled()`, `inputHandle()`, `incomingChannel()`) answers `EAGAIN` while an operation of the same object runs ([../c/amqp.md](../c/amqp.md), "A link and a session hold their value in a shared home"); there is no descriptor for "the operation ended", so the read asks again a millisecond later until it answers, as Python's `Read` does. The alternative, a failure, would turn a read that races a send into an error | present; `link.test.js` (every read) |
| Leaving a `for await` loop early leaves the link usable (as Python's `async for ... break`) | present; `link.test.js` "the delivery stream is an async iterator" |
| An idle process exits: a watch keeps the process alive only while it is pending | present; `smoke.mjs` exits on its own under all three runtimes |

## 6. Errors

One class, `AmqpError`, extending the base every weida package's error shares
(`crates/js/shared/lib/errors.js`, `code` and `errno`), with:

- `code`: the R9 constant name, `"WEIDA_AMQP_ECONNECTION_CLOSED"` (null for a code this package
  does not know);
- `errno`: the positive status code;
- `kind`: what failed, **the name of the Python package's exception class for it**;
- `condition`: the `amqp:...` symbol the peer or this client closed with, as it appeared on the
  wire, or the step a handshake timed out in (Python's `condition`);
- `reasonCode`: the SASL code of kind "Sasl" (Python's `reason_code`);
- `osCode`: the raw OS error of kind "Io" (Python's `os_errno`);
- `message`: the library's text (Python's `cause`).

The addon fills them from the thread-local record of the call that failed, read before any
JavaScript runs. `CONDITIONS` maps each condition kind to its symbol, frozen (Python's
`CONDITIONS`), from the same table the addon classifies with.

**Python's 50 exception classes are `kind` here.** A JavaScript caller branches on a field, as on
Node's own `SystemError.code`, and `weida` and `weida-mqtt` have one error class each too; so
`except weida_amqp.LinkStolen` is `if (error.kind === "LinkStolen")`. The mapping is Python's
`_errors.class_of`, implemented once in the addon (`classify` in `src/addon.c`):

| Library code | `kind` |
| --- | --- |
| `WEIDA_AMQP_ECONNECTION_CLOSED`, `WEIDA_AMQP_ELOCAL` with one of the 28 conditions of Part 2 §2.8.15-§2.8.18 and Part 4 §4.5.8 | the condition's: `"InternalError"`, `"NotFound"`, `"UnauthorizedAccess"`, `"DecodeError"`, `"ResourceLimitExceeded"`, `"NotAllowed"`, `"InvalidField"`, `"NotImplemented"`, `"ResourceLocked"`, `"PreconditionFailed"`, `"ResourceDeleted"`, `"IllegalState"`, `"FrameSizeTooSmall"`, `"ConnectionForced"`, `"ConnectionFramingError"`, `"ConnectionRedirect"`, `"SessionWindowViolation"`, `"SessionErrantLink"`, `"SessionHandleInUse"`, `"SessionUnattachedHandle"`, `"LinkDetachForced"`, `"LinkTransferLimitExceeded"`, `"LinkMessageSizeExceeded"`, `"LinkRedirect"`, `"LinkStolen"`, `"TransactionUnknownId"`, `"TransactionRollback"`, `"TransactionTimeout"`. A condition wins, because it is the part a program can branch on |
| the same with any other symbol (`com.example:...`), or none | `"Closed"`, `"Local"`, the symbol kept in `condition` |
| the 17 library codes | `"Io"`, `"Runtime"`, `"Decode"`, `"Encode"`, `"BadProtocolHeader"`, `"SecurityLayerRequired"`, `"VersionMismatch"`, `"Sasl"`, `"NoSharedSaslMechanism"`, `"Tls"`, `"Closed"`, `"Local"`, `"IdleTimeout"`, `"WriteTimeout"`, `"HandshakeTimeout"`, `"ConnectionGone"`, `"Configuration"` |
| the ABI's codes | `EAGAIN` `"Timeout"` (the caller's own wait giving up), `EINTR` `"Interrupted"`, `EINVAL` `"InvalidArgument"`, `ECLOSED` `"HandleClosed"` (a dropped handle, not `"Closed"`, the peer closing), `EPANIC` `"Panic"` |
| a code this package does not know | `"AmqpError"` (Python's base class) |

Present; `errors.test.js` "the family is the 17 variants, the 28 conditions and the abi codes",
"the condition table is the specification's", "a condition is its own kind" (28 tests), "a failure
of the client has no condition" (22 tests), "a condition beats the variant that carried it", "a
vendor condition falls back to the variant", "a condition means nothing to a failure that is not
a close", "a client-side failure keeps its variant name", "the names that read alike stay apart",
"a refused sasl carries its code", "a code this package does not know is the base and says so",
"an io failure carries the os error", "every constant of the header has a kind" (the addon's
table held to the header's constants, the check Python makes at import), "the abi codes record
nothing and are not confused with an earlier failure"; `link.test.js` "a condition is its own
kind" (a peer's close), `sasl.test.js` "a peer that offers another mechanism is a named failure".

## 7. Deliberate differences from the Python package

| Python | JavaScript | Why |
| --- | --- | --- |
| two surfaces: `weida_amqp` (asyncio) and `weida_amqp.sync` (blocking, `next_delivery(timeout=)`) | one: every waiting method returns a Promise | a JavaScript thread must not block, and the runtimes have no blocking idiom; the sync surface's tests (`test_sync.py`) map onto the asynchronous one where they have a JavaScript meaning (§8), the rest (the GIL released while blocked, Ctrl-C ending a wait, the two surfaces raising the same classes) have no counterpart; an abort is what Ctrl-C and the timeout are |
| the reads of `name()`, `role()`, `output_handle()`, `outgoing_channel()` are coroutines | async methods too | one shape for every read of a link and a session, as in Python; `Connection.remote()`, `state()`, `isUsable()` answer at once, as there |
| durations in seconds (floats): `idle_time_out`, `handshake_timeout`, `close_budget`, `write_timeout`, `ttl` | milliseconds (`...Ms`), rounded; the header's read-back `ttlMs`, the peer's `idleTimeOutMs` | `setTimeout` and `AbortSignal.timeout` count milliseconds, as `weida` and `weida-mqtt` do; a negative, infinite or NaN one is a RangeError |
| `Source(timeout=)`, whole seconds | `timeoutSeconds` | the protocol counts a terminus timeout in seconds, and the name says so where every other duration is milliseconds |
| keyword arguments | one options object, an unknown key a TypeError | the JavaScript idiom; the TypeError is what Python's keyword check gives |
| 50 exception classes | one `AmqpError` with `kind` (§6) | as `weida` and `weida-mqtt`; the class name is the `kind` |
| `ValueError` for a value the package refuses (a negative duration, an integer out of range, conflicting termini) | RangeError; `TypeError` stays TypeError; a refusal that is kind "Configuration" in Python is an AmqpError of kind "Configuration" here | the mapping `weida-mqtt` set; `InvalidArgument` is no ValueError subclass, as JavaScript has none to extend |
| `Symbol`, a `str` subclass | `AmqpSymbol`, a frozen object with `value` and `toString()` | `Symbol` is a JavaScript global, and a string cannot carry a type |
| a decoded map is a `dict` keyed by any value, symbol keys `Symbol`s that equal their text | a plain object keyed by the text where every key is a string or a symbol (no two alike), else a `Map` | a JavaScript object key is a string, and an annotation's or a filter's keys are symbols: the plain object is what a caller reads (`annotations["x-opt-route"]`); encoding writes the keys of an annotation-like map as symbols again |
| `int` encodes as `long` (`ulong` above), `float` as `double` | a safe integer number as `long`, any other number as `double`, a BigInt as `long` or `ulong`; decoding gives a number, a long past `Number.MAX_SAFE_INTEGER` a BigInt | JavaScript has one number type; 3.0 is 3 |
| `uuid.UUID` in, the 16 bytes out (a `message_id` read back as bytes) | `Uuid` in and out (`.bytes`, `toString()`) | JavaScript has no uuid type, and the round trip keeps the type the sender chose |
| `datetime` with a time zone for a timestamp | a `Date` or milliseconds | the JavaScript time type |
| `Outcome == "accepted"` | `outcome.name === "accepted"`, `String(outcome)` | no operator overloading; the same for `Source == Source` (`assert.deepStrictEqual` compares the frozen values) |
| `Windows.as_dict()` | the frozen object's own fields (`{ ...windows }`) | a JavaScript object is the dict |
| a `Delivery` tuple of `unsettled()` | a record with every field of `weida_amqp_pending`, `settledThere` added | a record names them |
| `Connection.close()` and friends take `condition=`, `description=` | `{ condition, description }` | the options object |
| `__repr__`, pickling of an exception | — | no JavaScript counterpart: `util.inspect` shows a value's fields, `structuredClone` keeps an error's message but not its class |
| the Proactor fallback (`test_proactor.py`) | — | it serves an asyncio loop that cannot watch a descriptor (Windows); here the waiter thread watches every descriptor with `weida_amqp_poll` on every platform, so there is one path, run by `js-windows-amd64`; its two round trips are kept (§8) |

What the package adds over Python, each from the C ABI: `Connection.options()`, session and link
events, `Link.sendPayload`, `remoteSource()`, `remoteTarget()`, `Delivery.bareMessage()`,
`decodeMessage`, `Message.encode()`, `Source`/`Target` `encode()` and `decode()`, the link's
`initialDeliveryCount` and capabilities, the `Credit` and `Windows` fields past Python's, `Uuid`,
`strerror`, `CONSTANTS`, `UNMAPPED_CHANNEL_CONDITION` and the further defaults.

## 8. Test evidence

Every case of the Python suite has a JavaScript test, in the tier Python has it in or a lower one,
except the rows of §7 that have no counterpart. 217 tests: 168 unit, 49 integration, none skipped
in the acceptance run (fe2o3_peer built, `openssl` present).

**Against fe2o3-amqp 0.18.4** (`interop.test.js`, 3, run in the acceptance with the example
built): "a send is accepted by a fe2o3 receiver", "a delivery from a fe2o3 sender is settled from
javascript" (the peer's own send returns only once the accept has landed, so the assertion is the
peer's), "a pipelined send is settled by the same peer" (Python's third case runs the first on its
synchronous surface; this package has one surface, so the third runs `sendNowait` and `settled`).

**Against the scripted peer** (`peer.js`, a node:net or node:tls listener answering frame by frame,
its encoder written by hand and independent of the package's): the cases of `test_asyncio.py`
(`link.test.js`: the outcome of a send, a rejection with its reason, no delivery before credit,
the async iterator, the answering attach, the windows, a condition as its kind, an aborted
receive, the same objects on every access), of `test_sync.py` and `test_proactor.py` with a
meaning here (a receive that times out three times and loses nothing, the credit still there; an
aborted connect closing its socket), and what is new: the link and session events, every settling
call read off the wire as its disposition, drain and stop read as flows, detach, end and close
read with their conditions, a dropped link ending its receive; `messages.test.js` (the cases of
`test_messages.py`, and the pipelined send, a payload sent as its octets, a sender in settled
mode, the options read back); `sasl.test.js` (`test_sasl.py`); `tls.test.js` (`test_tls.py`, with
an X509Certificate, a file URL and a KeyObject as well, certificates from
`crates/js/shared/testing/tls-material.js`).

**In process** (`test/unit/`): `amqp-value.test.js` (`test_amqp_value.py`, and a uuid, a map of
integer keys, a BigInt long), `values.test.js` (`test_values.py`, through the library's encoder and
decoder), `errors.test.js` (`test_errors.py`), `options.test.js` (`test_options.py`, and the
refusals of `test_asyncio.py` and `test_tls.py` that open no socket), `convert.test.js`
(`test_convert.py`, through the package's API), `surfaces.test.js` (`test_surfaces.py`'s claims
that hold for one surface), `load.test.js` (`test_load.py`).

The Python suite's wall-clock bound (`test_next_delivery_takes_a_timeout...` asserts the receive
waited 0.2 s or more) is not ported: `AGENTS.md` forbids asserting a wall-clock bound, and the test
keeps what it is about, that the expiry leaves the link alone.

**What `closed()` reports after this end closed with a condition.** A connection's closed state
keeps the condition the peer's `close` carried (or the one this end refused the peer with), not
one the caller gave `close` ([../c/amqp.md](../c/amqp.md), Connecting): a connection this end
closed with a condition, answered by a plain `close`, reports `closed`. `link.test.js` "detaching,
ending and closing say why" asserts that and reads the condition this end sent off the wire.

## 9. Packaging

| Row | Verdict |
| --- | --- |
| One package `weida-amqp` for every platform: `lib/`, and per platform `prebuilds/<platform>-<arch>/weida_amqp.node` with `libweida_amqp` beside it; it keeps the package contract of [crates/js/shared/README.md](../../crates/js/shared/README.md), so the js jobs build, test, smoke, pack and publish it with no job naming it | present; `crates/js/shared/check.mjs` |
| `weida-native-full` is an optional peer dependency at this version: installed, the addon opens its `libweida_full`, the library `weida` opens too, and `weida/amqp` is this package | present; `combination.mjs`: weida, weida-amqp and `weida/amqp` report weida-native-full's `libraryPath()`, weida's in-process round trip runs while an AMQP connect to a closed port waits on its descriptor, and the process maps exactly one weida library (under node through `process.report`, under bun on Linux through `/proc/self/maps`) |
| The tarball installs offline into a fresh project and runs with no Rust toolchain on `PATH` | present; `package.sh` (`package.ps1`): `smoke.mjs` there under node, bun and deno, without an argument (the values, the codec, the refusals, an aborted connect; no socket) and with `full` (a connect to a closed port fails with a named AmqpError, and a send awaited to its outcome against a scripted peer) |
| The smoke's round trip under deno | absent from the package check: its scripted peer is a JavaScript listener, which deno runs only with `--allow-net`, and the contract's deno runs with `--allow-read --allow-env --allow-ffi` (the package needs no more: its sockets are the library's). `full` under deno runs the closed-port connect, which crosses the waiter, and says the round trip was not run; with `--allow-net` added it runs (measured locally) |
| The packed version is the workspace version; the committed `package.json` says `0.0.0-dev` | present; `package.mjs` checks the installed version, `smoke.mjs` the library's |
| Node 20 and up (`engines`), Bun and Deno load the same addon | present; the four js jobs |

## 10. What is not mapped

| C ABI | Verdict |
| --- | --- |
| `weida_amqp_message_set_property_null`, `_boolean`, `_long`, `_ulong`, `_double`, `_string`, `_symbol`, `_binary`; `_property_kind` and the typed property getters; `_body_value_kind`, `_body_value_string` | present through `_set_property_encoded`, `_property_encoded` and `_body_encoded` with the package's codec, which spell every simple value the typed calls do |
| `weida_amqp_message_set_body_data`, `_add_body_data`, `_set_body_value`, `_add_body_sequence`, `_clear_body` | absent: a Message has one body, made by `_new_data` or `_new_value`, as Python's; several `data` sections or `amqp-sequence` sections to send are not expressible in either package (they are read: `body()` joins `data` sections and lists the sequences). `sendPayload` sends any encoding a caller made |
| `weida_amqp_message_clear_header`, `_clear_absolute_expiry_time`, `_clear_creation_time`, `_clear_group_sequence`, `_clear_message_id`, `_clear_correlation_id`, `_remove_property`, `_clear_properties_section`, `weida_amqp_message_copy` | absent: a Message is immutable and built into a fresh C message for each send, so nothing is cleared or copied |
| `weida_amqp_message_new`, `weida_amqp_delivery_message` | absent: a message is made from its body (`_new_data`, `_new_value`), and a delivery's sections are decoded from its payload with `_decode`, which also says where the bare message lies |
| `weida_amqp_source_at`, `_new_dynamic`, `weida_amqp_target_at`, `_anonymous`; the `_clear_*` of the termini and the options; `weida_amqp_link_options_set_name`, `_set_role` | absent: the conveniences of a C caller; `_new` and the setters build every terminus, and the link options' constructors take the name and the role |
| `weida_amqp_outcome_copy`, `weida_amqp_condition_new` | absent: an outcome is copied out into a frozen value, and a condition is passed to every call as its symbol and description |
| `weida_amqp_remote_open_offers` | absent: `remote().offeredCapabilities.includes(name)` |
| `weida_amqp_state_refusal` | absent: `closed()` says why in its text, as Python's |
| the getters of `weida_amqp_session_options` | absent: the options a caller gave are its own values; `weida_amqp_link_options`'s and `weida_amqp_connection_options`'s are read by the tests (`linkOptionsRead`, `connectionOptionsRead`) and, for a connection, by `Connection.options()` |
| the `_drop` functions | present through each handle's finalizer and `drop()` |

## 11. Sources

`crates/js/weida-amqp/` (`src/addon.c`, `src/addon.h`, `lib/`, `test/`, `smoke.mjs`,
`combination.mjs`, `build.sh`, `build.ps1`, `package.sh`, `package.ps1`, `package.json`,
`README.md`); `crates/js/shared/` (its README: the package contract, the loader rule, an addon's
C side; `testing/tls-material.js`); `crates/amqp/weida-amqp-c/include/weida_amqp.h` and
`weida_amqp_dyn.h`; `crates/amqp/weida-amqp-py/` (the API and the suite ported);
`crates/amqp/weida-amqp/examples/fe2o3_peer.rs`; [amqp-c.md](amqp-c.md),
[../c/amqp.md](../c/amqp.md), [amqp-py.md](amqp-py.md), [mqtt-js.md](mqtt-js.md),
[weida-js.md](weida-js.md), [amqp.md](amqp.md).
