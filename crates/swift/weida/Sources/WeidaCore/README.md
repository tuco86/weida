# crates/swift/weida/Sources/WeidaCore

The infrastructure every Swift target of the package shares: `Weida` and the protocol targets
`Weida<P>` (MQTT, NATS, AMQP, NNG, ZMQ, HTTP), each a module over its library's functions in the
one `libweida_full.a` (the C module `CWeida`; Swift links no other archive, since two Rust
archives in one binary collide). Its API is `package`-level: the targets of this package use it,
no consumer sees it, but for the few value types a target names in its own API (TLS terms, a
serving loop's cause). [weida-swift.md](../../../../../docs/libraries/weida-swift.md) is the
user's side; this file is the contract a target follows.

| File | What |
| --- | --- |
| `Library.swift` | `Library` (a target's C library: its error, "not yet", its record), `ABI` (the codes every library shares), `check`, `pending`, `closed`, `inval` |
| `Handle.swift` | `Handle<L>`: `call`, `callAll`, `consume`, `close`, `isClosed`, `waiting`, `attach`, `giveBack`, `opStarted` (`OpMark`); `Closable` |
| `Wait.swift` | `Library.wait` (ops), `Handle.wait` (tries), `Handle.take` (tries with give-back), `Handle.access` (plain calls an op holds), `Handle.startOp` (an op counted with its start), `Handle.accessIdle` (a consuming call after the ops ended), `stream` (an `AsyncThrowingStream` over a take), `Readiness` |
| `Queue.swift` | `RequestQueue`: `requests()`, `fail`, `cause`; `ServingStopped` (public) |
| `TLS.swift` | `TLSClient` and `TLSIdentity` (public), `TLSClientFunctions`, `Library.withTLSClient`, `identityPEM`, `anchorsPEM` |
| `KeyMaterial.swift` | `pemEncode`, `Library.pemCertificates`, `certificate`, `pkcs8PEM` (decision 0047) |
| `Values.swift` | `Library.withCString`, `withOptionalCString`, `withCStrings`, `withFilePath`, `millis`, `optionalMillis`; `micros`, `string`, `bytes`, `optionalBytes`, `withBytes`, `withOptionalBytes`, `list`, `present`, `takeString`, `takeBytes` |

## A target

A protocol target is `crates/swift/weida/Sources/Weida<P>/` (module `Weida<P>`) with its tests
in `Tests/Weida<P>Tests/`; it is one line in `Package.swift`'s `protocols` list (`"MQTT"`), which
makes the product, the target, the test target and the combination's dependency. Nothing in
`.zeughaus-ci/`, `check.sh` or `develop.sh` names it: `swift test` runs every test target, and
the iOS build covers every scheme.

| File | What |
| --- | --- |
| `Library.swift` | `enum Lib: Library` (below), `typealias Handle = WeidaCore.Handle<Lib>`, `func check`, `func pending` (one line each, forwarding to `Lib`), the public `version` (`weida_<p>_version()`) |
| `Errors.swift` | the public error (`MQTTError`): `code` (its `Code`, the library's codes in their R9 order and the five ABI codes, `description` from `weida_<p>_strerror`), `message` and the fields of its record, `init(status:)` reading the record |
| the API | the Python package's in Swift idiom: one final class per handle with `close()`, `async throws` on every method that waits, `AsyncThrowingStream` for events and deliveries, values copied out at once |
| `Tests/Weida<P>Tests/` | swift-testing; the unit tier needs no environment, the integration tier is a suite `.enabled(if: WEIDA_INTEGRATION == "1")` |
| `Sources/WeidaCombination/<P>Part.swift` | its part of the combination (below), and one line in `main.swift`'s `parts` |
| `docs/libraries/<p>-swift.md` | its parity document |

`Lib` names the library to WeidaCore: `name` (`"weida_mqtt"`), `failure(status:)` (the public
error from the thread's record), `failure(code:message:)` (an error of the Swift side's own:
`ABI.inval`, `ABI.closed`); zmq's also overrides `notYet` (Waiting, below). Weida's
`Sources/Weida/Library.swift` is the reference.

## Calling C

- **One synchronous function from the call to the record.** A task may change threads at every
  suspension point, so the record of a failure (R9) is read in the synchronous function that
  made the call: `try check(weida_mqtt_x(p, &out))` throws `Lib.failure(status:)`, which reads
  it, before anything can suspend. `pending(status)` is the same for a try: nil for "not yet".
- **Call, check, read.** Call the C function in a statement (or an argument of `check`) of its
  own, then read what it wrote: `var out: OpaquePointer?; try check(f(p, &out)); use(out)`. An
  op's result is read in the attempt after the call: `try pending(f_op_wait(op, 0, &out)).map {
  _ in out! }`. Never a C expression that reads an out-value beside the call writing it.
- **`timeout_ms = 0` everywhere** but a `_set_` function: no Swift task blocks in C. A getter
  that returns a value (an enum, a count, -1 for none) is called directly.
- **Strings and bytes in** go through `Lib.withCString(s, argument: "a topic")` (a NUL is
  EINVAL naming the argument), `withOptionalCString`, `withCStrings`, `withFilePath`,
  `withBytes` and `withOptionalBytes`; out, through `string(p, n)`, `bytes(p, n)` and
  `optionalBytes(p, n)`, copied at once. Optional bytes keep R7's distinction both ways: nil is
  NULL, an empty `Data` a non-NULL pointer with length 0.

## Handles

A Swift class keeps one `Handle` (`let handle: Handle`) made from the C pointer and its drop
(`Handle(out) { weida_mqtt_client_drop($0) }`). `handle.call` runs a C call under the handle's
lock and throws `Lib.closed` without calling C once it is closed; `handle.consume` runs a
consuming call (R6) and marks it closed; `handle.close()` drops it once and ends every wait
suspended on it with `Lib.closed`. A handle never closed is dropped with its last reference.
`Handle.callAll` locks an array of handles in one global order (mqtt's subscriptions).
`handle.attach(other)` makes another handle live and die with this one (a request queue with
the connection it serves). The public `close()` of a class calls its handle's.

## Waiting

- **An op** (`_op_fd`, `_op_wait(op, 0, outs...)`, `_op_drop`): start it under the owner's
  `call`, `defer { <op>_drop(op) }`, then `try await Lib.wait(owner: handle, fd: { _, fd in
  <op>_fd(op, fd) }) { try pending(<op>_wait(op, 0, ...)) }` (`owner: nil` after a consuming
  call). Closing the owner ends the wait with `Lib.closed`.
- **A try** (a receive, an accept, a read): `handle.wait(fd: weida_<p>_<t>_fd) { p in ... }`,
  the attempt given the pointer under the lock. The readiness function is whichever the handle
  has: `_fd`, `_recv_fd` (nng's sockets and contexts) or `_events_fd` (amqp's links and
  sessions, for both of their takes). Every suspension watches a duplicate of the descriptor in
  a `DispatchSource` of its own, so tasks waiting on one handle both wake on news, and a stale
  wake (R11) only tries again.
- **A take with a result** (an event, a delivery, a message, a request): `handle.take(fd:)`,
  which returns a result of its type given back to the handle (`handle.giveBack(value)`) before
  asking the library, and is woken by one given back while it waits. Give back what a take
  took but could not hand on (the loser of a race between waits, a consumer that went away).
- **Cancellation loses nothing.** Cancelling the waiting task ends a wait after one last
  attempt: what it yields is returned (a result that arrived in that instant is not dropped
  with the op), and otherwise the wait throws `CancellationError`. Timeouts are the caller's (a
  task it cancels).
- **A stream** (events, deliveries, pipe events) is `stream { try await take() }`, an
  `AsyncThrowingStream` whose `next()` takes on the consuming task: nothing is taken that is
  not handed on, and a loop that breaks asks for no more.
- **A plain call an op holds** (zmq's socket accesses, amqp's link accessors: `-EAGAIN` while an
  op in flight holds the handle, no descriptor, B-402): `handle.access { p in try
  pending(...) }`. Mark each op the target starts on the handle with `let mark =
  handle.opStarted()`, or start it with `handle.startOp { p in ... }`, which counts it in the
  same hold of the lock, and `defer { mark.end() }` where the op is waited on or dropped;
  `access` waits for those, and for one it cannot see retries after 1 to 10 ms. A call that
  consumes the handle while such ops may run (zmq's split) is `handle.accessIdle`: the library
  lets go of the handle before the op's own wait has taken its result, and consuming the handle
  ends that wait, so it waits for the marks to end first; ops the caller keeps from starting
  meanwhile must be started with `startOp`.
- **"Not yet" is `-EAGAIN` without an errno name.** libweida_zmq's own EAGAIN (an expired
  `ZMQ_RCVTIMEO` or `ZMQ_SNDTIMEO`, a `ZMQ_DONTWAIT` call that found nothing, a lagging monitor)
  carries libzmq's errno name (`weida_zmq_last_error_errno()`), and is the failure it is: zmq's
  `Lib.notYet` is `status == -ABI.again && weida_zmq_last_error_errno() == nil`, so every wait
  and `access` throws it.

## Request queues

`RequestQueue(handle:fd:receive:make:refuse:)` keeps one queue handle (mqtt's `auth_queue`,
nats's `nonce_queue`, nng's `pipe_queue`): `receive` is the queue's `_recv` with `timeout_ms =
0` (`{ weida_mqtt_auth_queue_recv($0, 0, $1) }`; 0 and NULL is the queue's end), `make` the
target's request class from a received pointer and the queue (`{ AuthRequest($0, queue: $1) }`:
a request keeps it for `fail`), `refuse` its refusal (ignoring the ECLOSED of a
request answered already). `queue.requests()` is the `AsyncThrowingStream` the target exposes:
the caller loops over it in a task of its own while the operation that needs the queue waits
(a connect, a dial, a socket taking connections), answering each request in the loop's body or
from another task while the loop runs. When the loop goes away (its task is cancelled, the body
leaves it), the queue is closed (the library refuses what waits and everything later), the
request handed last is refused unless answered, and `queue.cause` says why
(`CancellationError`, `ServingStopped`, or the failure that ended it), for the error the target
throws from the operation the refusal failed. A request the caller refuses for a cause of its
own (a signer that failed) goes through `queue.fail(cause)` on the queue `make` handed it before
the target refuses it, and `cause` reports that; the first cause recorded wins. A queue is served
once.

## TLS

`TLSClient` is the client terms of the four libraries with the core's builder (mqtt, amqp,
nats, http): `anchors: [SecCertificate]`, `anchorsPEM: [Data]`, `anchorFiles: [URL]`,
`identity: TLSIdentity?`, `serverName`, `verify`. `TLSIdentity` is `.certificates([SecCertificate],
privateKey: SecKey)`, `.identity(SecIdentity, chain:)` or `.pem(certificates:privateKey:)`; a
key must be exportable (decision 0047, case 2 otherwise). A target exposes the terms and the
identity under its own names (`public typealias TLS = TLSClient`, `public typealias TLSIdentity =
WeidaCore.TLSIdentity`: WeidaCore is no product, so a consumer is not meant to import it, and a
type a target's API takes needs the target's name), keeps its seven functions in a global
`TLSClientFunctions` (`setServerName: nil` for http), and builds them for the call that copies
them: `try Lib.withTLSClient(terms, tlsFunctions) { try check(weida_mqtt_connect_options_set_tls(o, $0)) }`.
`Lib.identityPEM(identity)` and `Lib.anchorsPEM(certificates)` give the PEM for the libraries
that take PEM otherwise (nng's `tls_config`, http's server terms); the caller wipes the key's
PEM once the library copied it. Two targets' aliases of one public type are not ambiguous: a
program importing `WeidaMQTT` and `WeidaNATS` writes `TLS(...)` and hands the value to either
(tried with two probe targets; `ServingStopped` behaves the same). Network.framework's recent
SDKs have a `TLS` of their own, so a file importing Network names the target's: `WeidaMQTT.TLS`.

## The survey of the protocol headers

What the six headers (`crates/*/weida-*-c/include/weida_*.h`, `0.1.0-alpha.18-dev`, as
`crates/weida-full-c/include/` copies them) need of a Swift target beyond one method per
function, and the helper for each:

| Shape | Where | Helper |
| --- | --- | --- |
| the record of a failure | weida: message, loss_cause, fingerprint, max, os_code; mqtt and amqp: message, os_code, reason, condition; nats: message, os_code, condition, max; nng: message, condition; zmq: message, errno; http: message, os_code, reason, condition, max | the target's `Errors.swift`, through `Lib.failure(status:)` |
| the ABI's own codes | `EAGAIN` .. `EPANIC` = 100 .. 104 in all seven libraries | `ABI` (checked by a unit test) |
| an op, with one or more outs | every library; two outs: mqtt `client_connect_op_wait` (client, events), http `server_bind_*_op_wait` (port, address text) | `Library.wait` |
| a try handle with `_fd` | mqtt `events`, `auth_queue`; nats `subscription`, `refusals`, `nonce_queue`; zmq's receiving sockets (all but `pub` and `push`), their receiving halves (`dealer_recv`, `router_recv`, `pair_recv`, `xpub_recv`, `xsub_recv`) and `monitor`; http `server`, `body_reader`; weida's | `Handle.wait`, `Handle.take` |
| a try handle with only `_recv_fd` | nng's sockets but `pub` and `push`, and its four contexts (`req_ctx`, `rep_ctx`, `surveyor_ctx`, `respondent_ctx`) | `Handle.wait`, `Handle.take`, with `fd: weida_nng_<t>_recv_fd` |
| a try handle with only `_events_fd` | amqp `link` (`next_event`, `next_delivery`), `session` (`next_event`) | `Handle.take`, with `fd: weida_amqp_<t>_events_fd` for both takes |
| a plain call that answers EAGAIN while an op holds the handle | zmq socket accesses (B-402), amqp link accessors | `Handle.access`, `Handle.opStarted`, `Handle.startOp`; zmq's split `Handle.accessIdle` |
| EAGAIN that is a failure | zmq: an errno name in the record (`ZMQ_RCVTIMEO`, `ZMQ_DONTWAIT`, a lagging monitor) | `Library.notYet` |
| a request queue | mqtt `auth_queue` (`client_connect_with`, `_full`; asked again by `reauthenticate`), nats `nonce_queue` (`connection_connect`, `_tls`), nng `pipe_queue` (`<socket>_notify`; `ADD_POST` and `REM_POST` are told, not asked; `_dropped`) | `RequestQueue`, `Handle.attach` |
| a callback that is no queue | zmq ZAP: a REP socket the application serves (`zap_request_decode`, `zap_reply_*`) | none: a socket |
| client TLS terms | mqtt, amqp (with a TLS mode and an options server name), nats (with an options server name), http (no server name) | `TLSClient`, `TLSClientFunctions`, `withTLSClient` |
| PEM TLS | nng `tls_config` (auth mode, one CA PEM, cert and key PEM, server name, `validate`; files are not read); http `tls_server` (identity PEM, client anchors PEM, client auth) | `TLSIdentity`, `identityPEM`, `anchorsPEM` |
| a handle array in | mqtt `client_subscribe` (`const weida_mqtt_subscription *const *`) | `Handle.callAll` |
| a string array in | mqtt `client_unsubscribe`; weida `identity_generate_for` | `withCStrings` |
| an optional string in | NULL arguments across all libraries | `withOptionalCString` |
| a string argument the caller named | every library's strings in: the EINVAL of a NUL in it names the argument | `withCString(_:argument:_:)` |
| a path in | mqtt, amqp, nats, http `tls_client_add_anchors_path`; weida's identity and anchor files | `withFilePath` (a file `URL`) |
| a duration in (`_ms`, -1 none) and out (`_us`) | every library's timeouts, intervals and expiries | `millis` (rounded to the nearest millisecond; a negative duration is EINVAL naming the argument), `optionalMillis`, `micros` |
| a string or bytes a handle lends | `const char *x(h, size_t *len_out)`, `const uint8_t *`: every library; nng's message pointers are valid until the message changes | `string`, `bytes`, `optionalBytes` where NULL is absent and empty is empty (R7; copied at once) |
| optional bytes in | NULL for none, a non-NULL pointer with length 0 for empty (R7): mqtt's correlation data, password and authentication data, and the like in every library | `withOptionalBytes`; `withBytes` never passes NULL |
| string and bytes out-parameters | zmq `option_honoured_binding` (`const char **`), `subscription_read_message_form`, `zap_request_plain_credentials` (`const uint8_t **`) | `string`, `bytes`, read after the call |
| an owned text or bytes handle | mqtt `text`, http `text`, amqp `bytes` (`_data`, `_drop`) | `takeString`, `takeBytes` |
| a list handle | zmq `byte_list`, http `field_list`, nng `pipe_infos`, `pipe_info` alt names, weida's peer chain | `list` |
| an optional value out (1 or 0 and `*out`, R2) | every library's getters | `present` |
| key material out | weida `pem` (wiped on drop) | `bytes`, then the drop, in one `call` |
| a stream of events or deliveries | mqtt `events`, amqp link and session events, nats `subscription`, zmq `monitor`, nng pipe events | `stream` over a `Handle.take` |

## Tests and the combination

`Tests/WeidaCoreTests/` tests this module: `CoreTests.swift` is the unit tier (the shared codes,
values, handles that never reach C, the TLS terms built with libweida_mqtt's and libweida_http's
builders in memory), `WaitTests.swift` the integration tier (waits, takes, give-back,
cancellation, accesses and request queues over a pipe that stands in for a readiness
descriptor). A test waits on a condition (`until`), never on a time limit (`AGENTS.md`).

`Sources/WeidaCombination` is one program importing every target: each target adds
`<P>Part.swift` with `func <p>Part() async throws -> String`, which exercises it in-process and
returns its library's version, and a line in `main.swift`'s `parts`; every version must equal
weida's. `check.sh` builds it, checks that it links no weida dynamic library and defines each
library's `_version` once, and runs it on every tier.
