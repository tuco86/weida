# ZeroMQ for JavaScript (`crates/js/weida-zmq`, against the C ABI `libweida_zmq` and the Python package `weida_zmq`) — feature parity

## 1. What a row means

The package `weida-zmq` (npm) is one Node-API addon written in C against `weida_zmq.h`, serving
Node, Bun and Deno, with an ES module and TypeScript types on top: the ZeroMQ (ZMTP 3.1) library of
`crates/zmq/weida-zmq` for JavaScript, over its C ABI `libweida_zmq`
([zmq-c.md](zmq-c.md), [../c/zmq.md](../c/zmq.md)), with no libzmq in it. It has two references,
and every row is read against both:

- the **C ABI**: every function of `weida_zmq.h` is mapped here or has a row in §10 saying why
  not;
- the **Python package** `weida_zmq` ([zmq-py.md](zmq-py.md)), which is the API reference: its
  classes, methods and options are here in JavaScript idiom (classes, `async` methods, async
  iterators, `AbortSignal`, `Symbol.dispose`, camelCase), and every deliberate difference is a row
  of §7.

The protocol-level parity against libzmq itself is [zmq.md](zmq.md), and what a caller who knows
pyzmq gets is [zmq-py.md](zmq-py.md) §2 to §7; neither is repeated. Verdicts are **present** (with
the test), **refused** (with the reason) or **absent** (with the reason); there is no "partial".

The tests are `crates/js/weida-zmq/test/unit/` (56 tests: errors, the option table, values,
identities, ZAP's messages, shapes, conversions, the loader; no socket beyond what a context makes,
no wait) and `test/integration/` (113 tests: every socket type over `inproc://`, `tcp://` and
`ipc://`, the waits, security, the monitor and the devices, and 37 against libzmq through pyzmq),
run with `node --test`; neither tier has a per-test time limit (`AGENTS.md`), and the integration
waits report "still waiting for ..." on stderr at every ten seconds instead
(`crates/js/shared/testing/waits.js`, every package's, and `test/integration/settle.js`).
`smoke.mjs` runs under node, bun and deno, and `package.sh` runs it from a fresh project that
installed the packed tarball. Measured on Node 24.22, Bun 1.4.5 and Deno 2.9.8 on darwin-arm64,
locally, and in the four js jobs (§9).

### 1.1 How the package is built

The addon is `src/addon.c` (one JS function per `weida_zmq.h` function the package uses, named
camelCase without the prefix: `reqSocketRecv` is `weida_zmq_req_socket_recv`) and `src/addon.h`
(what the shared machinery needs of `libweida_zmq`), compiled with `crates/js/shared/src` (the
waiter, the loader, the handle wrapper, the error object and the value conversions,
[crates/js/shared/README.md](../../crates/js/shared/README.md)) against the loader stub
`weida_zmq_dyn.h`: it does not link the library, `lib/native.js` has it open `libweida_full` of
`weida-native-full` when that is installed at this version, else the `libweida_zmq` beside the
addon. The eleven socket types and ten halves share their shapes (an endpoint surface, a receive,
three kinds of send, subscriptions, a split, a device end), so `addon.c` writes each shape once,
as a macro over the type's stem, and `lib/index.js` builds each class from a table of its shape's
flags, as the Python package's `_sockets.py` does. Every call passes `timeout_ms = 0`; a wait that
would block returns `AGAIN`, and the JS layer watches the handle's descriptor through the addon's
waiter thread (§4). What a call hands out and the package only reads (a message, an endpoint, a
peer list, an event, the counters of a send or a device, a ZAP request) is copied out into plain JS
values in the same native call and dropped.

| File | What it holds |
| --- | --- |
| `lib/index.js` | every class and function below |
| `lib/errors.js` | `ZmqError`, registered with the addon |
| `lib/native.js` | the one load: the addon and `libraryPath` |
| `lib/index.d.ts` | the types |
| `lib/shared/` | the copies of `crates/js/shared/lib` (`Handle`, `call`, `op`, the conversions, the loader), written by the build |

## 2. Classes

| C ABI | JavaScript | Python | Verdict |
| --- | --- | --- | --- |
| `weida_zmq_context`, `weida_zmq_context_config`, `_owned`, `_clone` and the getters | `new Context({ options?, maxSockets?, workerThreads?, closeBudgetMs? })`, `Context.owned(...)`, `Context.sharing(other, {...})` (its own context and reactor of `other`'s worker threads), `Context.current()` (always throws kind `"EMTHREAD"`); getters `maxSockets`, `workerThreads`, `closeBudgetMs`, `socketCount`, `terminated`; `.drop()`, `using` | `Context(...)`, `owned`, `sharing`, `current`, the same properties | present; `surface.test.js` "the close budget is finite by default", "a refused option is refused where it is configured", "the socket ceiling is the context's", `shapes.test.js` "current and sharing are the constructors the abi has", `sockets.test.js` "the context has the three constructors" |
| `weida_zmq_context_shutdown` and its op | `await context.shutdown({ signal })` → the sockets still open; on a clone of the handle (`_clone`), so it may run again and the context stays readable | `await Context.shutdown()` | present; `sockets.test.js` "the context may shut down twice and stays readable", "req rep round trip over tcp" (2, then 0 once the sockets are dropped) |
| the eleven `weida_zmq_<t>_socket` types: `_new`, `_bind` (op), `_connect`, `_unbind`, `_disconnect`, `_last_endpoint`, `_peer_count`, `_connections`, `_socket_type`, `_monitor`, `_close` | `ReqSocket`, `RepSocket`, `DealerSocket`, `RouterSocket`, `PubSocket`, `SubSocket`, `XPubSocket`, `XSubSocket`, `PushSocket`, `PullSocket`, `PairSocket`: `new XSocket(context, options?)`; `socketType`; `await bind(endpoint)` → the endpoint bound (`tcp://127.0.0.1:0` comes back with the port), `connect`, `unbind`, `disconnect` → `Discarded`, `lastEndpoint()` → string or null, `peerCount()`, `peers()` → frozen `Peer[]`, `monitor(events?)` → `Monitor`, `close()`; each takes `{ signal }` | the same classes and methods | present; `sockets.test.js` "<Type> binds, connects and disconnects" (all eleven), "a bound tcp endpoint reports the port the kernel chose", `shapes.test.js` "a socket says what it is" |
| `_fd`, `_recv` of the nine receiving types and the five receiving halves | `await recv({ timeoutMs?, signal? })` → `Multipart`; `recvNowait()`; `for await (const message of socket)` until the socket is closed or split | `recv(timeout=)`, `recv_nowait()` | present; `messages.test.js` (all), `waits.test.js`; the iteration is an addition, "a socket is an async iterator of its messages until it is closed" |
| `_send` (op) and `_try_send` of REQ, DEALER, PUSH, PAIR and the sending halves of DEALER and PAIR | `await send(message, { timeoutMs?, signal? })`, `sendNowait(message)` | `send(message, timeout=)`, `send_nowait` | present; `messages.test.js` "req rep", "push pull", "send nowait reports eagain with nowhere to send", `waits.test.js` "a timeout on a send that has no room is eagain and the message is still the caller's", "a send that waited zmq_sndtimeo is the library's eagain", "an aborted send is not sent" |
| `_send` (op, its wait writing `WEIDA_ZMQ_SENT_*`) of REP, ROUTER, ROUTER's sending half; `_try_send` of the last two | `await send(message, { signal })` → `Sent` (`queued`, `dropped`); `sendNowait(message)` → `Sent` (not on REP: its reply never waits for room) | the same | present; `messages.test.js` "req rep", "dealer router carry the routing id", `shapes.test.js` "each send answers as its shape does where there is no peer" |
| `_publish` of PUB, XPUB, XPUB's publishing half; `_send` of XSUB and its sending half (`weida_zmq_published`) | `await send(message, { signal })` → `Published` (`delivered`, `dropped`, `unmatched`); `sendNowait(message)` → `Published` | the same | present; `messages.test.js` "pub sub with prefix matching", "xpub xsub carry the subscription itself", `shapes.test.js` "each send answers as its shape does where there is no peer" |
| `_subscribe`, `_unsubscribe` of SUB, XPUB, XSUB, XPUB's receiving and XSUB's sending half | `await subscribe(prefix)`, `await unsubscribe(prefix)` (bytes) | the same | present; `messages.test.js` "pub sub with prefix matching", `waits.test.js` "a parked receive does not stop connect or subscribe on the same socket" |
| `_split` of DEALER, ROUTER, PAIR, XPUB, XSUB (**consumes**, R6; waits for an op in flight) and the ten halves | `await split()` → frozen `[send, recv]`: `DealerSend`/`DealerRecv`, `RouterSend`/`RouterRecv`, `PairSend`/`PairRecv`, `XPubPublish`/`XPubRecv`, `XSubSend`/`XSubRecv`; the object is retired (kind `"ENOTSOCK"` naming the split). The C call waits for an op in flight, so it runs as async work on the runtime's thread pool, and an op this object started runs to its end first | `await split()` → `(send, recv)` | present; `split.test.js` (all six), `smoke.mjs` (the async work under all three runtimes) |
| `_as_device`, `weida_zmq_device`, `weida_zmq_proxy`, `_proxy_steerable`, the proxy op, `weida_zmq_steer_command` | `await proxy(frontend, backend, { capture?, signal? })`, `await proxySteerable(frontend, backend, control, { capture?, signal? })` → `ProxyStatistics`; aborting ends the device and gives the sockets back; `CONTROL_PAUSE`, `CONTROL_RESUME`, `CONTROL_TERMINATE`, `CONTROL_STATISTICS` (Uint8Arrays of libzmq's words); REQ and REP are a TypeError | `proxy`, `proxy_steerable`, `CONTROL_*` (bytes) | present; `monitor.test.js` "an xsub xpub proxy with a capture socket", "a steerable proxy pauses, resumes, reports and terminates", "a streamer device forwards", "req and rep are not device ends" |
| `weida_zmq_proxy_statistics_decode` | `ProxyStatistics.decode(message)`: the counters of a STATISTICS reply | — (Python's test unpacks the frames itself) | present, an addition; `values.test.js` "the statistics of a steerable proxy read as counters" |
| `weida_zmq_monitor`: `_fd`, `_recv`, `_resubscribe`, `_serve_pair` and its op; `weida_zmq_monitor_event` | `Monitor`: `await recv({ signal })` → `MonitorEvent` or null at the end, `recvNowait()`, `for await`, `resubscribe()`, `await servePair(pair, { signal })` | `Monitor`: `async for`, `recv`, `recv_nowait`, `serve_pair` | present; `monitor.test.js` "the monitor is an async iterator of typed events", "the monitor ends the iteration when its socket is gone", "the same events arrive over the inproc pair form"; `resubscribe` is an addition, "a second receiver of the same stream sees what follows" |
| `weida_zmq_monitor_event_decode` | `MonitorEvent` (`id`, `name`, `endpoint`, `reason`, `value`, frozen), `MonitorEvent.decode(message)` (libzmq's two-frame form) | `MonitorEvent` | present; `values.test.js` "a monitor event is typed and reads libzmq's two-frame form", `monitor.test.js` "the same events arrive over the inproc pair form" |
| `weida_zmq_message`: `_new`, `_single`, `_add_frame`, `_len`, `_frame_data` | `Multipart`: `new Multipart(...frames)` or `new Multipart(frames)`, frozen, `frames`, `length`, `at(i)`, iteration, `equals(other)`; a send takes a Multipart, one frame or an iterable of frames | `Multipart` | present; `values.test.js` "a multipart is a sequence of frames", "a message of no frames does not exist", "a frame is bytes and never a string", "a message is a multipart, one frame or an iterable of frames", `messages.test.js` "a message crosses a c handle whole" |
| `weida_zmq_endpoint_text` | the string `bind` and `lastEndpoint` resolve with | the same | present |
| `weida_zmq_peers`, `weida_zmq_peer` (`_id`, `_connected`, `_attempts`, `_announced`, `_endpoint`, `_identity`, `_user_id`, `_credentials`) | `Peer`, frozen: `id`, `connected`, `announced`, `attempts`, `endpoint`, `routingId` (`RoutingId` or null), `userId` (`ZapUserId` or null), `credentials` (`{ uid, gid, pid }` or null) | `Peer` (`credentials` a tuple) | present; `sockets.test.js` "a peer snapshot says what the handshake and the kernel say", `security.test.js` "a javascript zap handler answers 200 and the message flows" |
| `weida_zmq_router_socket_peers` (and the halves'), `weida_zmq_routing_keys`, `weida_zmq_routing_key_data`, `_is_generated` | `await routingKeys()` on ROUTER and its halves → frozen `{ key, generated }[]` | — | present, an addition; `sockets.test.js` "a peer snapshot says what the handshake and the kernel say" |
| `_subscriptions` of SUB, XSUB and XSUB's sending half, `weida_zmq_byte_list` | `await subscriptions()` → the prefixes | — | present, an addition; `options.test.js` (integration) "a subscription set as an option is applied at construction" |
| `_subscriber_count`, `_anybody_wants` of PUB, XPUB, XPUB's publishing half | `await subscriberCount()`, `await anybodyWants(topic)` | — | present, an addition; `split.test.js` "xpub publishes while subscriptions arrive" |
| `weida_zmq_pair_socket_has_peer`, `weida_zmq_req_socket_awaiting_reply`, `weida_zmq_rep_socket_owes_reply` | `await hasPeer()`, `await awaitingReply()`, `await owesReply()` | — | present, additions; `sockets.test.js` "the req state machine reports efsm" |
| `_recv_forwarded`, `_refuse` of XPUB and its receiving half | `await recvForwarded({ timeoutMs?, signal? })`, `await refuse(reason)` | — | present, additions; installed and typed, used by no test of this package (they are a forwarding device's, the library's own `proxy` uses them) |
| `weida_zmq_curve_keypair`, `_public_key_parse`, `_public_key_to_z85`, `_secret_key_public_key` | `curveKeypair()` → frozen `{ publicKey, secretKey }`; `CurveKey` (`new CurveKey(bytes | z85 | key)`, `bytes` (a copy), `z85`, `publicKey()`, `equals`; `toString`, `toJSON` and the inspection of Node, Bun and Deno show no octet) | `curve_keypair()` → a tuple, `CurveKey` | present; `identity.test.js` (all four), `security.test.js` "curve authenticates both ends and zap sees the client's key", `interop.test.js` "curve with ..." |
| — | `RoutingId` (1 to 255 octets, the first not zero; `bytes`, `equals`), `ZapUserId` (`text`, `equals`) | the same | present; `identity.test.js` "the three identities are three types that convert to nothing else", `security.test.js` "a routing id set as an option is what the peer announces" |
| `weida_zmq_zap_endpoint` | `ZAP_ENDPOINT` | the same | present; `security.test.js` (every handler) |
| `weida_zmq_zap_request_*`, `weida_zmq_zap_reply_*` (`_decode`, the fields, `_allowed`, `_refused`, `_encode`, `_drop`) | `ZapRequest.decode(message)` (`requestId`, `domain`, `address`, `identity`, `mechanism`, `credentials`, `plain`, `localPrincipal`), `ZapReply.allowed(requestId, { userId, metadata })`, `ZapReply.refused(requestId, status, text)`, `ZapReply.decode(message)` (`status`, `text`, `userId`, `metadata`, `isAllowed`, `frames`) | — (a handler reads and writes the frames) | present, an addition; `zap.test.js` (four), `security.test.js` "a handler that has the library read and write zap authorizes by credentials". A handler may still read the frames itself, as every Python one does and the ported tests do |
| `weida_zmq_socket_options`, `_set` and `_set_bytes` by libzmq's name, and the option table (`weida_zmq_option_count`, `_name`, `_scope`, `_honoured`, `_binding`, `_refusal_kind`, `_refusal`) | `SocketOptions` (`set(name, value)`, `subscriptions`), `ContextOptions` (`set`, `maxSockets`, `closeBudgetMs`), `OPTIONS` (98 frozen `ZmqOption`s), `option(name)` (§5) | the same | present; `options.test.js` (unit: all nine; integration: both) |
| the typed setters of the nine fields libzmq does not have (`_set_max_message_frames`, `_max_subscriptions`, `_max_subscription_bytes`, `_max_peers`, `_max_resolved_addresses`, `_outgoing_max_bytes`, `_incoming_max_bytes`, `_subscription_form`, `_router_bind_identity_to_user`) | `SocketOptions.set` by the field's name: `"maxPeers"`, ...; `"subscriptionForm"` is `"commands"` or `"legacyMessage"` | — (zmq-py.md §9 item 7 calls them settable; the Python package has no name for them) | present, an addition; `zap.test.js` "the library's own options are set by their own names" |
| `weida_zmq_version`, `weida_zmq_strerror` | `version()`, `strerror(code)`, `libraryPath()` | `version()`, `library_path()` | present; `load.test.js`, `errors.test.js` "every status code has a description, either sign", `smoke.mjs` |
| the constants (R7) | `CONSTANTS` (every `WEIDA_ZMQ_*` of the header by name, frozen), and Python's: `DEFAULT_CLOSE_BUDGET_MS` (Python's `DEFAULT_CLOSE_BUDGET`, seconds), `DEFAULT_MAX_MESSAGE_SIZE`, `DEFAULT_MAX_SOCKETS`, `ZAP_ENDPOINT`, `CONTROL_*` | the named ones | present; `surface.test.js` "the module names what it exports" |
| the `_fd` functions, `weida_zmq_poll` | not exposed: the addon's waiter thread polls the descriptors (§4) | `fileno()` on each receiving socket and half | refused: no JavaScript runtime can watch a raw descriptor itself (Python's `test_the_readiness_descriptor_wakes_a_selector_...` has no counterpart) |
| the ops (`*_op`) | not exposed: a method starts its op, waits, and drops it in `finally` | `Op`, internal | refused: an op is the C caller's way to wait |

Every handle class (`Context`, the sockets, the halves, `Monitor`) releases its handle when the
garbage collector finalizes it, and `.drop()` and `[Symbol.dispose]()` (`using`) release it at
once; a dropped object throws kind `"Closed"` (`WEIDA_ZMQ_ECLOSED`) without calling C, and its
pending waits reject with it before its descriptor closes. Present; `shapes.test.js` "a dropped
object is refused without calling the library", "a socket and a context are disposable".

## 3. Errors

One class, `ZmqError`, extending the base every weida package's error shares
(`crates/js/shared/lib/errors.js`, `code` and `errno`), with:

- `code`: the R9 constant name, `"WEIDA_ZMQ_EFSM"` (null for a code this package does not know);
- `errno`: the positive status code;
- `kind`: what failed, **the name of the Python package's exception class for it**: libzmq's errno
  name for each of the library's 18 codes and its would-block (`"EAGAIN"`, `"EFSM"`, `"ETERM"`,
  `"EHOSTUNREACH"`, `"EMFILE"`, `"EINVAL"`, `"EPROTONOSUPPORT"`, `"ENOCOMPATPROTO"`, `"EACCES"`,
  `"EADDRINUSE"`, `"EADDRNOTAVAIL"`, `"ENOTSOCK"`, `"EINTR"`, `"EMTHREAD"`, `"EMSGSIZE"`,
  `"ENOTSUP"`, `"ETIMEDOUT"`, `"ENOENT"`, `"EIO"`: `WEIDA_ZMQ_EINVALID_VALUE` is `"EINVAL"` and
  `WEIDA_ZMQ_EINTERRUPTED` is `"EINTR"`), `"InvalidArgument"`, `"Closed"`, `"Panic"` and
  `"Interrupted"` for the C ABI's own four, `"ZmqError"` for an unknown code;
- `zmqErrno`: libzmq's errno name the thread-local record carries (`weida_zmq_last_error_errno`),
  null for a failure of the ABI's own and for a caller's wait giving up;
- `expired`: true for the EAGAIN of the caller's own `timeoutMs` (Python's `EAGAIN.expired`),
  false for the library's (`ZMQ_SNDTIMEO`, `ZMQ_RCVTIMEO`, `ZMQ_DONTWAIT`, a lagging monitor);
- `message`: the library's text without its leading errno name (Python's `cause`).

The addon fills them from the record of the call that failed, read before any JavaScript runs.
Every failure of this library records, the ABI's own included, so the record is read for every
code (where `weida-mqtt` reads none for the ABI's). **Python's 23 exception classes are `kind`
here**, as `weida-mqtt` and `weida` have one error class each: `except weida_zmq.EFSM` is
`if (error.kind === "EFSM")`. Present; `errors.test.js` "the family is the 19 errnos and the abi
codes", "every errno is a kind named for it", "the library's names that the abi renamed map back",
"a caller's own wait giving up is an eagain that says so", "a code this package does not know is
the base and says so", "a malformed endpoint is the library's einval with its words", "the
library's eagain under zmq_rcvtimeo is not the caller's own", `waits.test.js` "a receive's own
timeout is an eagain that says it expired".

**The two EAGAINs.** The C library gives the caller's wait running out and its own would-block one
code and tells them apart by the record's errno ([../c/zmq.md](../c/zmq.md), "Names that read like
an ABI code"); the shared waiter takes `AGAIN` as "not ready". So the addon answers `AGAIN` only for
`-WEIDA_ZMQ_EAGAIN` with no errno name (not ready yet, or the socket held by an op in flight) and
throws the library's own (an expired `ZMQ_RCVTIMEO` or `ZMQ_SNDTIMEO`, a lagging monitor) as the
error it is, where the Python package swaps it for a deferred code (`telling_the_library_apart`).

## 4. Waiting

| Behaviour | Verdict |
| --- | --- |
| The JS thread never blocks: every native call passes `timeout_ms = 0`, a wait that would block returns `AGAIN`, and the handle's descriptor (a socket's, a monitor's, an op's) is watched through the addon's waiter thread (`crates/js/shared/src/waiter.c`, one thread per package and runtime environment, its cost in [weida-js.md](weida-js.md) §4), asked for once per wait | present by construction; every integration test, `waits.test.js` "the event loop runs while a receive waits" |
| **The per-socket timeouts stay** (rule 2): `ZMQ_SNDTIMEO` and `ZMQ_RCVTIMEO` are options, enforced by the library, and their expiry is kind `"EAGAIN"` with `expired` false; the per-call `timeoutMs` of a receive and of a blocking send is the caller giving up (R4), kind `"EAGAIN"` with `expired` true, and loses nothing: a receive in flight is resumed by the next one, a send given up on is not sent | present; `options.test.js` (integration) "an honoured row changes what the socket does", `waits.test.js` "a send that waited zmq_sndtimeo is the library's eagain", "a receive's own timeout is an eagain that says it expired", "a timeout on a send that has no room is eagain and the message is still the caller's", "a receive that times out loses nothing" |
| **A send is not starved by a receive parked on the same socket.** A receive is a try at timeout 0 and a watch, never a held wait; a send (or any other call) on the socket takes the library's ticket and goes first ([../c/zmq.md](../c/zmq.md), "Sockets and threads", `held.rs`), which is how the Python wave resolved it (zmq-py.md §9.6): no usage rule, and `split()` is for a receive and a send **in flight at once**, not for a send to get through | present; `waits.test.js` "a send is not held up by a receive parked on the same socket", "sends get through a receive that is parked again and again", "a parked receive does not stop connect or subscribe on the same socket" |
| A plain call (`connect`, `subscribe`, `peers`, a publish, the start of a send or a bind, ...) that finds the socket held by an op in flight (a send waiting for room, a device, `servePair`) answers `AGAIN`, which nothing signals the end of; the call is repeated after a pause growing from 1 to 10 ms, as the Python package's asyncio surface does (`_Awaiting._ready`) | present; `monitor.test.js` "a steerable proxy pauses, resumes, reports and terminates" (calls on the sockets after the device gave them back) |
| Every waiting method takes `{ signal }`; aborting rejects with `signal.reason` and drops the operation: a receive leaves the message queued for the next one, a send that has not left is withdrawn, a device ends and gives its sockets back | present; `messages.test.js` "an aborted receive leaves the socket usable", "an aborted receive does not swallow the message it did not take", `waits.test.js` "an aborted send is not sent", `monitor.test.js` (the devices and `servePair` end by abort) |
| An aborted receive loses nothing: a try that gives up leaves the take in flight in the library, and a JavaScript try returns its message to the same synchronous call, so there is no instant where a message was taken and its caller gone (the Python package keeps such a message in a buffer) | present; `messages.test.js` "an aborted receive does not swallow the message it did not take", "two receives parked on one socket share it" |
| `close()` ends a receive or a send parked on the socket with kind `"ENOTSOCK"`, and every later call on it is `"ENOTSOCK"`, as libzmq answers | present, from the library: `_close` ends a take in flight with `-WEIDA_ZMQ_ENOTSOCK` and raises its descriptor, and every send, receive and publish on a closed socket answers it (§10.1); no package-side flag; `waits.test.js` "close ends a receive parked on the socket with enotsock", "close ends a send that has no room with enotsock", `messages.test.js` "a socket is an async iterator of its messages until it is closed" |
| An idle process exits: a watch keeps the process alive only while it is pending | present; `smoke.mjs` exits on its own under all three runtimes |

## 5. Options

Every one of the library's 98 option rows is reachable: `OPTIONS`, `option(name)`, and
`SocketOptions.set(name, value)` / `ContextOptions.set(...)`. An option this library does not
implement **throws kind `"EINVAL"` at the `set` call** with one of five reasons (no transport,
draft only, deprecated in favour of ZAP, replaced by a weida-runtime construct, absent), read from
the C setter, and never silently does nothing; a context option on `SocketOptions` and a socket
option on `ContextOptions` say where they live; `ZMQ_SUBSCRIBE` and `ZMQ_UNSUBSCRIBE` are held and
applied when a socket is made, refused there for a type without subscriptions. Present;
`options.test.js` (unit) walks all 98 rows.

| | Python | JavaScript |
| --- | --- | --- |
| Naming | `options.set("ZMQ_SNDHWM", 1000)` | the same; and the library's own ceilings by their field names (`"maxPeers"`, §2) |
| Durations | **seconds**, `None` for libzmq's sentinels | libzmq's own **milliseconds** (and whole seconds for `ZMQ_TCP_KEEPALIVE_IDLE` and `_INTVL`, libzmq's unit for them), `null` for the sentinels (`-1` for the timeouts, the reconnect interval and the keepalive rows, `0` for `ZMQ_RECONNECT_IVL_MAX`, the handshake and connect bounds and the heartbeats), rounded, not truncated |
| `ZMQ_TCP_KEEPALIVE` | `None` or `-1`, `False` or `0`, `True` or `1` | `null` or `-1`, `false` or `0`, `true` or `1`; a tuning option without the keepalive on is refused where the socket is made |
| A value the row cannot take | `EINVAL` | kind `"EINVAL"`, the same rows (`options.test.js` "a value the option cannot take is refused where it is given") |
| `ZMQ_LINGER` | `ContextOptions`, seconds; `None` refused | `ContextOptions`, milliseconds; `null` refused ("finite") |
| Context options | `Context(options=, max_sockets=, worker_threads=, close_budget=)`, the keyword winning | `new Context({ options, maxSockets, workerThreads, closeBudgetMs })`, the named option winning |
| Reading back | absent | absent: the library has no getter beyond the table's binding |

## 6. Functions and values a caller reads

`version()`, `libraryPath()`, `strerror(code)`, `option(name)`, `curveKeypair()` (§2); `Multipart`,
`Sent`, `Published`, `Discarded`, `ProxyStatistics`, `MonitorEvent`, `Peer`, `ZmqOption`,
`ZapRequest`, `ZapReply`: every one copied out when it arrives and frozen, so holding one pins
nothing of the library.

## 7. Deliberate differences from the Python package

| Python | JavaScript | Why |
| --- | --- | --- |
| two surfaces: `weida_zmq` (asyncio) and `weida_zmq.sync` (blocking `Sync*` classes, the same eleven types without `split` and `monitor`) | one: every waiting method returns a Promise | a JavaScript thread must not block, and the runtimes have no blocking idiom. The sync surface's tests map onto the asynchronous one where they have a JavaScript meaning (§8); the rest (the GIL released while a call blocks, Ctrl-C ending a blocking receive, the same objects on both surfaces) have no counterpart |
| durations in seconds (floats) | milliseconds, as libzmq's own option units (`timeoutMs`, `closeBudgetMs`, `DEFAULT_CLOSE_BUDGET_MS`) | `weida`, `setTimeout`, `AbortSignal.timeout` and libzmq count milliseconds |
| keyword arguments; `timeout=` | one options object, an unknown key a TypeError; `timeoutMs` | the JavaScript idiom |
| 23 exception classes under `ZmqError` | one `ZmqError` with `kind` (§3) | as `weida` and `weida-mqtt` |
| `errno` is the class name, `cause` the words | `kind` the class name, `zmqErrno` the record's errno name, `message` the words; `errno` is the base's status code | the shared base already names `code` and `errno` |
| the package's own checks of a value of the wrong kind: `TypeError`; of a timeout, a duration or a count out of range, and of a string with a null byte: `EINVAL` | `TypeError` for the wrong kind, `RangeError` for a timeout, a duration, a count or a string the C types cannot hold (`crates/js/shared/lib/convert.js`, every package's); kind `"EINVAL"` stays for what is the library's rule: an option's value at `set`, an empty message, a routing id, a CURVE key | one convention for every JavaScript package; `convert.test.js` "a timeout is milliseconds that are a bound, or none", "a string with a null byte is refused, not truncated" |
| `Multipart` slices return lists; `message[3]` raises `IndexError`; `==` against a list | `frames` (a frozen array), `at(i)` (undefined past the end), `equals(other)` | JavaScript has no operator overloading; `at` is the array idiom |
| `bytes` are immutable | a Uint8Array given as a frame is kept, not copied; the frames received are fresh | JavaScript has no immutable bytes, so a copy would only add one |
| `split()` returns a tuple; `curve_keypair()` a tuple | a frozen array `[send, recv]`; a frozen `{ publicKey, secretKey }` | array destructuring keeps the order the C call has; `public` is a reserved word in strict code |
| `CurveKey`'s `hash()` keyed per process (`test_a_curve_keys_hash_is_keyed_per_process`), `==` | `equals`, comparing every octet; no hash | JavaScript has no hashing protocol: a Map of keys is keyed by `z85` |
| `__repr__` of every class; an exception survives `pickle` | `toString` where Python's says something (`Multipart`, `RoutingId`, a redacted `CurveKey`); no pickling | Node's `util.inspect` shows a value's fields, and `structuredClone` keeps an error's message but not its class or fields |
| `sock.fileno()` | — | refused, §2 |
| the Proactor fallback (`test_proactor.py`) | — | it serves an asyncio loop that cannot watch a descriptor (Windows); here the waiter thread watches every descriptor with the library's own `weida_zmq_poll` on every platform, one path, run by `js-windows-amd64`. Its cases are here where they are not already: "an aborted send is not sent" |
| the readiness descriptor's stale wakes are the caller's (`fileno`) | not visible | the shared waiter tries again after every wake |

What the package adds over Python, each from the C ABI: `routingKeys`, `subscriptions`,
`subscriberCount`, `anybodyWants`, `hasPeer`, `awaitingReply`, `owesReply`, `recvForwarded`,
`refuse`, `Monitor.resubscribe`, `MonitorEvent.decode`, `ProxyStatistics.decode`, `ZapRequest`,
`ZapReply`, the library's nine own options by name, the iteration over a socket's messages,
`strerror` and `CONSTANTS`.

## 8. Test evidence

Every case of the Python suite has a JavaScript test, in the tier Python has it in where that tier
needs no wait (a JavaScript wait starts the waiter thread and its wake pipe, so a case that waits
is an integration test here), except the rows of §7 that have no counterpart. 169 tests: 56 unit,
113 integration.

- `test_errors.py`, `test_identity.py`, `test_option_table.py`, `test_values.py`, `test_surface.py`,
  `test_shapes.py`, `test_load.py`, `test_convert.py`: `errors.test.js`, `identity.test.js`,
  `options.test.js`, `values.test.js`, `surface.test.js`, `shapes.test.js`, `load.test.js`,
  `convert.test.js`; the message's round trip through a C handle is `messages.test.js` "a message
  crosses a c handle whole", the expired half of "the library's eagain is told from the caller's
  own" is `waits.test.js` "a receive's own timeout is an eagain that says it expired", the sync
  context's shutdown is `sockets.test.js` "the context may shut down twice and stays readable".
  Not ported: the PEP 440 version (no counterpart), pickling and `repr` (§7).
- `test_messages.py`, `test_sockets.py`, `test_monitor.py`, `test_security.py`, `test_split.py`,
  `test_options.py`, `test_waits.py`: the files of the same names, every case.
- `test_sync.py`, where it has a JavaScript meaning: "lazy pirate gets the reply to its own
  request", "lazy pirate abandons rather than hanging" (its wall-clock lower bound is not ported:
  `AGENTS.md` forbids asserting one), "close ends a receive parked on the socket with enotsock",
  "close ends a send that has no room with enotsock", "the event loop runs while a receive waits"
  (the GIL test's meaning), "a receive loop and a send loop run at once" (a thread per socket),
  "sends get through a receive that is parked again and again" (the send from another thread).
  The rest are the synchronous surface itself (§7) or covered by the asynchronous tests.
- `test_proactor.py`: §7.

**Against libzmq** (`interop.test.js`, 37 tests): pyzmq 27.3.0 over libzmq 4.3.5 with CURVE, the
reference of the Python package's interop suite, as a subprocess speaking one JSON line per call
(`test/integration/pyzmq_peer.py`, driven by `pyzmq.js`). The peer is chosen conservatively: no
npm `zeromq` (a second native addon to install and trust), and no network at test time: the
Python is `WEIDA_ZMQ_PYTHON` where set, else `uv run --offline --no-project --with pyzmq python`,
which answers only from uv's cache; where neither imports `zmq`, every interop test skips naming
how to get it (`uv run --no-project --with pyzmq python -c 'import zmq'` once). The CI's js jobs
have no pyzmq and skip them, as the Python package's do (WP-32). Run locally for this document, all
37 passed: the 32 pairings (REQ/REP, DEALER/ROUTER, DEALER/REP, REQ/ROUTER, PUSH/PULL, PUB/SUB,
XPUB/XSUB, PAIR/PAIR, each with this package as the initiator and as the responder, binding and
connecting), "plain with this package as the server", "plain with libzmq as the server", "curve
with this package as the server", "curve with libzmq as the server", "a rep of this package
answers a libzmq req". Nothing disagreed.

In the CI's `ci` tier the four js jobs run all 169: on linux-x64, linux-arm64 and darwin-arm64 132
pass and the 37 interop tests skip; on win32-x64 118 pass and 51 skip, the 37 and the 14 that bind
`ipc://` (Unix only in the library), named in `sockets.test.js`. The default tier runs the 56 unit
tests on all four.

### 8.1 What a round trip costs

`crates/js/weida-zmq/roundtrip_cost.mjs`, the shape of the Python package's `roundtrip_cost.py`
(the median of 2000 REQ/REP round trips, `ns`), run on darwin-arm64 (Apple silicon) under
Node 24.22, Bun 1.4.5 and Deno 2.9.8; pyzmq 27.3.0 measured on the same machine at the same time by
the pyzmq half of `roundtrip_cost.py`. The machine was not idle (other builds ran; load average
about 30 on 12 cores), so the figures are an upper bound and the ratios are what to read:

| | node | bun | deno | pyzmq |
| --- | --- | --- | --- | --- |
| `inproc://`, empty payload | 96.4 µs | 113.7 µs | 112.1 µs | 19.2 µs |
| `inproc://`, 1 KiB | 93.1 µs | 116.2 µs | 120.7 µs | 20.5 µs |
| loopback `tcp://`, empty payload | 154.3 µs | 209.9 µs | 180.3 µs | 181.4 µs |
| loopback `tcp://`, 1 KiB | 175.1 µs | 184.9 µs | 199.2 µs | 157.4 µs |

A round trip is four waits (the send op, the receive, the reply's op, the receive), each a wake
of the waiter thread handed to the JavaScript thread, so `inproc://` costs the four wakes where
pyzmq stays on one thread; over loopback `tcp://` the wire dominates and the package is within
pyzmq's range. The Python package's asyncio surface measured 86 µs (`inproc://`) and 90 µs
(`tcp://`) on Linux x86-64 (zmq-py.md §8.1), the same order.

## 9. Packaging

| Row | Verdict |
| --- | --- |
| One package `weida-zmq` for every platform: `lib/`, and per platform `prebuilds/<platform>-<arch>/weida_zmq.node` with `libweida_zmq` beside it; it keeps the package contract of [crates/js/shared/README.md](../../crates/js/shared/README.md), so the js jobs build, test, smoke, pack and publish it with no job naming it | present; `crates/js/shared/check.mjs` |
| `weida-native-full` is an optional peer dependency at this version: installed, the addon opens its `libweida_full`, the library `weida` opens too, and `weida/zmq` is this package | present; `combination.mjs`: weida, weida-zmq and `weida/zmq` report weida-native-full's `libraryPath()`, weida's in-process round trip runs while a ZeroMQ receive waits on its descriptor, and the process maps exactly one weida library (under node on every platform through `process.report`, under bun on Linux through `/proc/self/maps`) |
| The tarball installs offline into a fresh project and runs with no Rust toolchain on `PATH` | present; `package.sh` (`package.ps1`): `smoke.mjs` there under node, bun and deno, without an argument (the option table, values, refusals, the sends that answer without a peer, a context and a split, the addon's async work) and with `full` (a REQ/REP round trip over loopback `tcp://`, a timeout, the monitor's events) |
| The smoke's sockets under deno | present: the sockets are the library's, not Deno's, so the contract's `deno run --allow-read --allow-env --allow-ffi` runs all of `full` |
| The packed version is the workspace version; the committed `package.json` says `0.0.0-dev` | present; `package.mjs` checks the installed version, `smoke.mjs` the library's |
| Node 20 and up (`engines`), Bun and Deno load the same addon | present; the four js jobs |

## 10. What is not mapped

| C ABI | Verdict |
| --- | --- |
| the typed setters of the libzmq-named rows (`weida_zmq_socket_options_set_sndhwm`, `_set_send_timeout_ms`, `_set_routing_id`, `_set_curve_publickey`, ... 37 of them) | present through `weida_zmq_socket_options_set` and `_set_bytes`, which land on the same fields and validate as they do, by the name a refusal can name (§5) |
| `weida_zmq_socket_options_validate`, `_validate_for`, `_subscription_limits`, `_security`, `_authorizes`, `_message_limits`, `_next_reconnect_ivl_ms`; `weida_zmq_security_as_server`, `_encrypts`, `_mechanism` | absent: the pure methods of the options, which the socket's constructor runs (every refusal arrives there); the Python package has none either |
| `weida_zmq_option_find`, `weida_zmq_option_honoured_binding` | present as `option(name)` over the table read once at import |
| `weida_zmq_endpoint_parse` and the endpoint accessors (`_transport`, `_tcp_host`, `_tcp_host_kind`, `_tcp_port`, `_ipc_path`, `_inproc_name`, `_has_wildcard_port`) | absent: an endpoint crosses as its text, checked where it is bound or connected (`errors.test.js` "a malformed endpoint is the library's einval with its words"); the parts of a URL are the caller's `new URL()` |
| `weida_zmq_routing_key_announced`, `_generated`, `_from_wire` | absent: a ROUTER's first frame is the routing id's bytes already; `routingKeys()` reads the table |
| `weida_zmq_message_total_bytes` | absent: the sum of `frames`' lengths |
| `weida_zmq_monitor_event_encode`, `weida_zmq_proxy_statistics_encode`, `weida_zmq_steer_parse` | absent: the library writes those forms (`servePair`, a steerable proxy) and reads the control words; the package reads the first two back (`MonitorEvent.decode`, `ProxyStatistics.decode`) |
| `weida_zmq_subscriptions_*`, `weida_zmq_subscription_counts_*`, `weida_zmq_peer_subscriptions`, `weida_zmq_subscription_write_message_form`, `_read_message_form`, `weida_zmq_upstream_share` | absent: the subscription table as a value of its own, for a device written in C; the library's `proxy` and XPUB/XSUB keep it, a socket's own prefixes are `subscriptions()`, and the one-frame form is `\x01` or `\x00` and the prefix |
| `weida_zmq_curve_secret_key_parse`, `_secret_key_to_z85` | present through `_public_key_parse` and `_to_z85`, which read and write any 32 octets: `CurveKey` is one type for both halves, as the Python package's is |
| `weida_zmq_zap_name`, `_zap_version`, `_zap_status_parse`, `_zap_status_code`, `_zap_status_is_allowed` | present inside `ZapRequest` and `ZapReply` (`status` a number, `isAllowed`); the `"ZAP"` name and `"1.0"` are the library's to write |

### 10.1 A finding in the C library, fixed there

**A receive or a send on a closed socket never ended.** Reproducer (C):
`weida_zmq_pull_socket_new`; `_bind(s, "inproc://x")`; `_recv(s, 0, &m)` → `-WEIDA_ZMQ_EAGAIN`
(a take in flight); `_close(s)` → 0; `_recv(s, 0, &m)` → `-WEIDA_ZMQ_EAGAIN` again, and the take
started after the close waited forever: `engine.rs`'s `alive()` refused a bind or connect with
`ENOTSOCK` after a close, the receive and the send did not ask. libzmq answers `ENOTSOCK`. Fixed in
the library (`crates/zmq/weida-zmq/tests/close.rs`): send, receive and publish on a closed socket
answer `ENOTSOCK`, and a close ends the takes in flight and raises their descriptors, which is
what the Python package's synchronous surface now relies on too (zmq-py.md §4). The tests of §4's
close row expect libzmq's behaviour and pass with no workaround in this package.

## 11. Sources

`crates/js/weida-zmq/` (`src/addon.c`, `src/addon.h`, `lib/`, `test/`, `smoke.mjs`,
`combination.mjs`, `roundtrip_cost.mjs`, `build.sh`, `build.ps1`, `package.sh`, `package.ps1`,
`package.json`, `README.md`); `crates/js/shared/` (its README: the package contract, the loader
rule, an addon's C side); `crates/zmq/weida-zmq-c/include/weida_zmq.h` and `weida_zmq_dyn.h`;
[zmq-c.md](zmq-c.md), [../c/zmq.md](../c/zmq.md), [zmq-py.md](zmq-py.md), [weida-js.md](weida-js.md),
[mqtt-js.md](mqtt-js.md), [zmq.md](zmq.md).
