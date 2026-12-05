# Core NATS for JavaScript (`crates/js/weida-nats`, against the C ABI `libweida_nats` and the Python package `weida_nats`) — feature parity

## 1. What a row means

The package `weida-nats` (npm) is one Node-API addon written in C against `weida_nats.h`, serving
Node, Bun and Deno, with an ES module and TypeScript types on top: the Core NATS client of
`crates/nats/weida-nats` for JavaScript, over its C ABI `libweida_nats`
([nats-c.md](nats-c.md), [../c/nats.md](../c/nats.md)). It has two references, and every row is
read against both:

- the **C ABI**: every function of `weida_nats.h` is mapped here or has a row in §10 saying why
  not;
- the **Python package** `weida_nats` ([nats-py.md](nats-py.md)), which is the API reference: its
  functions, classes and options are here in JavaScript idiom (classes, `async` methods, async
  iterators, `AbortSignal`, `Symbol.dispose`, camelCase), and every deliberate difference is a row
  of §7.

The protocol-level parity against the NATS client protocol is [nats.md](nats.md) and is not
repeated; the comparison with nats-py is [nats-py.md](nats-py.md)'s. Verdicts are **present**
(with the test), **refused** (with the reason) or **absent** (with the reason); there is no
"partial".

The tests are `crates/js/weida-nats/test/unit/` (74 tests: errors, options, conversions, values,
subjects, the surface, the loader; no socket) and `test/integration/` (79 tests: 8 against a real
`nats-server`, the rest against scripted servers on loopback, TLS with certificates from the
`openssl` command line), run with `node --test`; neither tier has a per-test time limit
(`AGENTS.md`), and the integration waits report "still waiting for ..." on stderr at every ten
seconds instead (`crates/js/shared/testing/waits.js`). `smoke.mjs` runs under node, bun and deno,
and `package.sh` runs it from a fresh project that installed the packed tarball. Measured on Node
24.22, Bun 1.4.5 and Deno 2.9.8 on darwin-arm64 with nats-server 2.15.3, locally, and in the four
js jobs (§9).

### 1.1 How the package is built

The addon is `src/addon.c` (one JS function per `weida_nats.h` function the package uses, named
camelCase without the prefix) and `src/addon.h` (what the shared machinery needs of
`libweida_nats`), compiled with `crates/js/shared/src` (the waiter, the loader, the handle wrapper,
the error object and the value conversions, [crates/js/shared/README.md](../../crates/js/shared/README.md))
against the loader stub `weida_nats_dyn.h`: it does not link the library, `lib/native.js` has it
open `libweida_full` of `weida-native-full` when that is installed at this version, else the
`libweida_nats` beside the addon. Every call passes `timeout_ms = 0`; a wait that would block
returns `AGAIN`, and the JS layer watches the handle's descriptor through the addon's waiter
thread (§4). What a call hands out and the package only reads (a message, the replies of a
scatter-gather, the server's INFO, a state, a refusal) is copied out into plain JS values in the
same native call and dropped.

| File | What it holds |
| --- | --- |
| `lib/index.js` | every class and function below |
| `lib/arguments.js` | the arguments of the calls: the connect options (Python's `_options.py`), subjects, header blocks, durations and counts, and the C builders of the options, the headers and the TLS terms |
| `lib/signers.js` | the nonce queue, served while a connect is awaited (Python's `_nonce.py`) |
| `lib/errors.js` | `NatsError`, registered with the addon |
| `lib/native.js` | the one load: the addon and `libraryPath` |
| `lib/index.d.ts` | the types |
| `lib/shared/` | the copies of `crates/js/shared/lib` (`Handle`, `call`, `op`, the argument conversions, the loader), written by the build |

## 2. Classes and functions

| C ABI | JavaScript | Python | Verdict |
| --- | --- | --- | --- |
| `weida_nats_context`, `weida_nats_connection_connect`, `_connect_tls` and the connect op | `connect(host, port, { workerThreads?, tls?, signal?, ...options })` resolving with a Connection that owns a reactor of `workerThreads` threads (1 by default, as Python's); `connect_tls` when `tls` is given | `await weida_nats.connect(host, port, worker_threads=1, tls=None, **options)` | present; every test of `test/integration/`, `surface.test.js` "a reactor needs a worker thread", "a connect refuses what it cannot send before it starts" |
| the context shared | `Connection.connectSharing(other, host, port, options?)`: a second connection on `other`'s reactor | `Connection.connect_sharing` | present; `connection.test.js` "a second connection can share the first one's reactor", `interop.test.js` "a responder on one connection answers a requester on another" |
| — | `Connection.connectCurrent()`: always rejects with kind `"Runtime"` naming the absent ambient reactor | `Connection.connect_current` | present as Python's refusal; `surface.test.js` "the ambient reactor is absent", `connection.test.js` "the ambient reactor is absent" |
| `weida_nats_connection` getters | `Connection`: `info()`, `maxPayload()`, `headersSupported()`, `isLameDuck()`, `state()`, `refusals()`; `drop()`, `using` | the same methods | present; `connection.test.js` "a publish reaches a subscription", "info is a snapshot of every field the server sent", "a later info carries the lame duck notice" |
| `weida_nats_connection_publish`, `_publish_with` and their op | `publish(subject, payload, { signal })`, `publishWith(subject, { replyTo?, headers?, payload?, signal })` | `publish`, `publish_with` | present; `connection.test.js` "headers cross in both directions", "a publish with a reply subject carries it", "a payload above max payload is refused before the wire", `interop.test.js` "headers and a reply subject cross nats-server" |
| `weida_nats_connection_subscribe`, `_subscribe_with_queue_group` and their op | `subscribe(subject, { signal })`, `subscribeWithQueueGroup(subject, queueGroup, { signal })` | the same | present; `connection.test.js` "the two wildcards reach the right subscription", "a queue group travels in the sub line", `interop.test.js` "a queue group gets one copy per publication from nats-server" |
| `weida_nats_connection_request` and its op | `request(subject, payload, timeoutMs, { signal })`: the window mandatory; a Message, kind `"NoResponders"` or kind `"RequestTimeout"` | `request(subject, payload, timeout)` | present; `connection.test.js` "a request is answered", "a request answered by the server's own responder", "a request without a responder times out", "a 503 is no responders and not the timeout kind", `surface.test.js` "a request has a window and no default for it" |
| `weida_nats_connection_request_many`, its op, `weida_nats_replies` | `requestMany(subject, payload, timeoutMs, maxReplies, { signal })` resolving with a frozen array of Messages in arrival order | `request_many` | present; `connection.test.js` "request many collects what arrived in the window", "request many collects the server's responders' replies", `interop.test.js` "request many collects every responder of nats-server" |
| `weida_nats_connection_flush`, `_close`, `_lame_duck_notice`, `_closed` and their ops | `flush()`, `close()` (idempotent), `lameDuckNotice()` (a boolean), `closed()` (the State it left to), each with `{ signal }` | the same | present; `connection.test.js` "closing twice is not a failure", "a later info carries the lame duck notice", "the connection ends when the server goes away", "a failed connection keeps the reason in its state", `interop.test.js` "the connection ends when nats-server goes away" |
| `weida_nats_subscription` | `Subscription`: `next({ signal })` (a Message, or null once ended), `tryNext()`, `for await`, `unsubscribe({ signal })`, `unsubscribeAfter(maxMsgs, { signal })`, `subject()`, `queueGroup()` (octets), `sid()`, `dropped()`, `refusal()`; `drop()` unsubscribes, `using` | `Subscription` with the same | present; `connection.test.js` "a subscription is an async iterator", "unsubscribe after one ends the subscription", "an aborted next leaves the subscription usable", "a message taken by an aborted next is not lost", `refusals.test.js` "a full queue drops a copy and counts it", "a refusal that ends a subscription is on the subscription" |
| `weida_nats_refusals`, `weida_nats_refusal` | `Refusals`: `next({ signal })`, `tryNext()`, `for await`, `lost()`; `Refusal` (frozen: `kind`, `subject`, `reason`); `RefusalKind` (`PERMISSION_VIOLATION`, `INVALID_SUBJECT`, `SUBSCRIPTION_LIMIT`, `UNKNOWN`, and `RefusalKind.of(code)`) | `Refusals`, `Refusal`, `RefusalKind` | present; `refusals.test.js` (all eight), `values.test.js` "a refusal kind the package does not know is unknown", "every refusal kind of the header has a member" |
| `weida_nats_message`, `weida_nats_header_block` | `Message` (frozen, no constructor): `subject` and `replyTo` as octets, `subjectStr`, `sid`, `payload`, `headers` (frozen `[name, value]` pairs or null), `status`, `isNoResponders` | `Message` | present; `connection.test.js` "a publish reaches a subscription", "headers cross in both directions", "a subject may be octets and a payload any bytes", "empty bytes arrive as empty bytes", "message bytes are one object per message" |
| `weida_nats_info` | `RemoteInfo` (frozen): the fifteen INFO fields, `connectUrls` a frozen array | `RemoteInfo` | present; `connection.test.js` "info is a snapshot of every field the server sent", `interop.test.js` "the round trip against nats-server" |
| `weida_nats_state` | `State` (frozen): `name` (`"connected"`, `"closed"`, `"failed"`), `why`, `isUsable` | `State` | present; `connection.test.js` "a failed connection keeps the reason in its state" |
| `weida_nats_connection_options` | the options of `connect` (§5) | `**options` | present; `options.test.js` (all) |
| `weida_nats_headers` | the `headers` of `publishWith`: an array of pairs, a Map or an object | a mapping or a list of pairs | present; `values.test.js` "a map or an object keeps its insertion order", "a list of pairs can repeat a name", "a block is built from the pairs" |
| `weida_nats_tls_client` | `new TlsConfig({ ca, identity, serverName, verify })`, frozen: `ca` PEM bytes, an `X509Certificate`, a path (string or `file:` URL) or an array of those; `identity` `{ cert, key }` | `TlsConfig(ca, identity=(chain, key), server_name=, verify=)` | present; `tls.test.js` (all fourteen), `values.test.js` "anchors are bytes, a path, a file URL or a list of those", "anchors that are not PEM certificates are refused where the terms are built" |
| `weida_nats_nonce_queue`, `weida_nats_nonce_request` | the `signer` (JWT) and `nkeySigner` options (§4) | `signer=`, `nkey_signer=` | present; `credentials.test.js` (all twelve) |
| `weida_nats_subject_matches`, `_check_publish_subject`, `_check_subscribe_subject`, `_check_queue_group` | `matches(pattern, subject)`, `checkPublishSubject`, `checkSubscribeSubject`, `checkQueueGroup` | the same | present; `values.test.js` "matches follows the server's rule" and the four subject tests |
| `weida_nats_version`, `weida_nats_strerror` | `version()`, `libraryPath()`, `strerror(code)` | `version()`, `library_path()` | present; `load.test.js`, `errors.test.js` "every status code is a NatsError carrying its R9 name and description", `smoke.mjs` |
| the constants (R7) | `CONSTANTS` (every `WEIDA_NATS_*` of the header by name, frozen), `NO_RESPONDERS`, `DEFAULT_PORT`, `INBOX_PREFIX` | the last three | present; `surface.test.js` "the module constants are the library's" |
| the `_fd` functions, `weida_nats_poll` | not exposed: the addon's waiter thread polls the descriptors (§4) | `fileno()` on each handle | refused: no JavaScript runtime can watch a raw descriptor itself |
| the ops (`*_op`) | not exposed: a method starts its op, waits, and drops it in `finally` | `Op`, internal | refused: an op is the C caller's way to wait |

Every handle class (`Connection`, `Subscription`, `Refusals`) releases its handle when the garbage
collector finalizes it, and `.drop()` and `[Symbol.dispose]()` (`using`) release it at once; a
dropped object throws kind `"Closed"` (`WEIDA_NATS_ECLOSED`) without calling C, and its pending
waits reject with it before its descriptor closes. Present; `connection.test.js` "dropping a
connection ends its pending waits with Closed". A Subscription and a Refusals keep their
Connection object alive, so a program that keeps a subscription and lets go of the connection
still has its messages (Python's parent link); present, `connection.test.js` "a subscription
outlives the caller's connection object".

## 3. Errors

One class, `NatsError`, extending the base every weida package's error shares
(`crates/js/shared/lib/errors.js`, `code` and `errno`), with:

- `code`: the R9 constant name, `"WEIDA_NATS_ENO_RESPONDERS"` (null for a code this package does
  not know);
- `errno`: the positive status code;
- `kind`: what failed, **the name of the Python package's exception class for it**:
  `"NoResponders"`, `"RequestTimeout"`, `"InvalidSubject"`, ...; `"NatsError"` for an unknown code;
- `condition`: the rule or step that failed, where the library names one (Python's `condition`);
- `max`: the bound that was exceeded, where there is one (Python's `max`);
- `osCode`: the raw OS error of an `"Io"` failure (Python's `os_errno`);
- `message`: the library's text (Python's `cause`); `cause`, for a failed connect with a signer,
  what the signer threw or the TypeError of its answer (Python's `__cause__`).

The addon fills them from the thread-local record of the call that failed, read before any
JavaScript runs.

**Python's 29 exception classes under `NatsError` are `kind` here.** A JavaScript caller branches
on a field, as on Node's own `SystemError.code`, and every weida package for JavaScript has one
error class; so `except weida_nats.NoResponders` is `if (error.kind === "NoResponders")`. The
mapping is Python's `_errors.class_of`, implemented once in the addon (`kind_name` in
`src/addon.c`): each of the library's 25 codes is the CamelCase of its constant's name (`Io`,
`Runtime`, `Decode`, `Encode`, `Protocol`, `Server`, `AuthenticationRequired`, `NonceMissing`,
`Signature`, `TlsRequired`, `TlsUnsupported`, `Tls`, `PayloadTooLarge`, `ControlLineTooLong`,
`HeadersUnsupported`, `NoResponders`, `RequestTimeout`, `StaleConnection`, `HandshakeTimeout`,
`WriteTimeout`, `ConnectionGone`, `TooManySubscriptions`, `TooManyPendingRequests`,
`InvalidSubject`, `Configuration`), and the ABI's are `EAGAIN` `"RequestTimeout"` (the caller's
own wait giving up), `EINTR` `"Interrupted"`, `EINVAL` `"InvalidArgument"`, `ECLOSED` `"Closed"`,
`EPANIC` `"Panic"`. Present; `errors.test.js` "the family is the library's enum and the abi
codes", "a library constant is the kind of its name" (the addon's table held to the header's
constants, the check Python makes at import), "the codes are the library's declaration order", "a
code this package does not know is the base and says so", "the abi codes record nothing and are
not confused with an earlier failure".

## 4. Waiting, and the signers

| Behaviour | Verdict |
| --- | --- |
| The JS thread never blocks: every native call passes `timeout_ms = 0`, a wait that would block returns `AGAIN`, and the handle's descriptor is watched through the addon's waiter thread (`crates/js/shared/src/waiter.c`; one thread per package and runtime environment, its cost in [weida-js.md](weida-js.md) §4). The descriptor is asked once per wait (`crates/js/shared/lib/wait.js`), so a pending receive costs no CPU | present by construction; every integration test |
| Every waiting method takes `{ signal }`; aborting rejects with `signal.reason` and drops the operation (a request is withdrawn). `AbortSignal.timeout(ms)` is a deadline: where Python's blocking `next_msg(timeout)` raises `RequestTimeout`, `next({ signal: AbortSignal.timeout(ms) })` rejects with the signal's `TimeoutError` | present; `connection.test.js` "a receive with a deadline rejects rather than blocking forever", "an aborted request leaves the connection usable", `refusals.test.js` "the reader waits with a deadline and ends with the connection" |
| An aborted receive loses nothing: `weida_nats_subscription_next` is tried with timeout 0, and a try that gives up leaves the take in flight in the library, so the next receive gets the message. Python needs a kept-message buffer for a take that finished as its waiter was cancelled; a JavaScript try returns its message to the same synchronous call, so there is no such instant | present; `connection.test.js` "a message taken by an aborted next is not lost", "a receive that times out loses nothing" |
| One reader at a time: while a `next()` waits, `tryNext()` throws an Error with `code` `"EAGAIN"` rather than say "no message" about a subscription (or a refusals reader) that may have one | present; `connection.test.js` "an aborted next leaves the subscription usable" |
| `unsubscribe()` does not wait behind a pending `next()`, which resolves with null; messages the server had already written stay readable | present; `connection.test.js` "a subscription is an async iterator" |
| Leaving a `for await` loop early leaves the subscription usable (Python's `async for ... break`) | present by construction (the iterator only calls `next()`) |
| **The nonce queue is served while the connect that needs it is awaited** (`docs/c/nats.md`): a connect with `signer` or `nkeySigner` creates a queue (bound 30 s, Python's `BOUND_MS`), and the queue's descriptor is watched beside the connect op's, through the same waiter thread, for as long as the connect is awaited; the queue is dropped after it. Each request is answered by the signer on the JavaScript thread: it gets the nonce as a Uint8Array, unchanged, and returns or resolves with the base64url signature or a `[signature, publicKey]` pair. A throw, a rejection or another shape refuses the request, and the connect rejects with kind `"Signature"`, its `cause` what was thrown or the TypeError of the shape | present; `credentials.test.js` "an nkey signer gets the nonce unchanged and answers a pair", "a jwt signer answers a bare signature", "an asynchronous signer is awaited", "an asynchronous nkey signer is awaited", "a signer that throws fails the connect with what it threw as the cause", "a rejected signer is the cause the same way", "an answer of another shape fails the connect", "an nkey answer without a public key fails the connect" |
| An idle process exits: a watch keeps the process alive only while it is pending | present; `smoke.mjs` exits on its own under all three runtimes |

## 5. Options

`connect(host, port, options)` takes one object of named options. An unknown name is refused
with kind `"Configuration"` naming every real one (Python's keyword check, kept: an option that a
typo turns into "the default, forever" is the failure it prevents); the options are built into the
C options and checked by `weida_nats_connection_options_validate` before anything is dialled. The
defaults are the library's. An `undefined` value is an absent option.

| Python keyword | JavaScript option | Verdict |
| --- | --- | --- |
| `name`, `verbose`, `pedantic`, `headers`, `no_responders`, `echo`, `require_tls`, `tls_server_name`, `inbox_prefix` | `name`, `verbose`, `pedantic`, `headers`, `noResponders`, `echo` (null sends nothing), `requireTls`, `tlsServerName`, `inboxPrefix` | present; `options.test.js` "every option with a valid value builds", "an echo of null sends nothing, and undefined is absent", `connection.test.js` "a connection option reaches the connect line", `tls.test.js` "the options' server name is the name when the terms have none" |
| `ping_interval`, `handshake_timeout`, `write_timeout` (seconds) | `pingIntervalMs`, `handshakeTimeoutMs`, `writeTimeoutMs` (milliseconds, rounded, not truncated) | present; `convert.test.js` "milliseconds round, not truncate", `options.test.js` "a duration is milliseconds and a bad one is a configuration error" |
| `max_pings_out`, `max_subscriptions`, `max_pending_requests`, `subscription_queue`, `max_queued_bytes`, `outgoing_queue`, `refusal_queue`, `max_connect_urls`, `max_header_entries`, `max_control_line`, `max_inbound_control_line`, `max_info_line`, `max_inbound_payload`, `max_resolved_addresses` | the camelCase of each (a number or a BigInt) | present; `options.test.js` "an integer is held to its C type", "an unbounded queue is a configuration error", "the library's validation has the last word" |
| `token`, `user` and `password`, `jwt` with `signer`, `nkey_signer` | `token`, `user` and `password`, `jwt` with `signer`, `nkeySigner` | present; at most one form, `options.test.js` "two forms are a contradiction, not an order of options", "a user without a password is refused", "a signer without a jwt is refused", `credentials.test.js` |
| `tls`, `worker_threads` | `tls`, `workerThreads`, and `signal` | present |

32 options, as Python's 32 keywords, plus `tls`, `workerThreads` and `signal`; `options.test.js`
"there are 32 options", "every C setter has an option or is a credential" (the addon's setters and
this table cannot drift apart unnoticed).

## 6. Values a caller reads

`Message`, `RemoteInfo`, `State`, `Refusal` and the replies of `requestMany` are copied out when
they arrive and frozen, so holding one pins nothing of the connection; none has a public
constructor (`values.test.js` "what arrives is not built").

## 7. Deliberate differences from the Python package

| Python | JavaScript | Why |
| --- | --- | --- |
| two surfaces: `weida_nats` (asyncio) and `weida_nats.sync` (blocking: `sync.connect`, `next_msg(timeout)`, `Refusals.next(timeout)`, `sync.connect_sharing`) | one: every waiting method returns a Promise, and a deadline is `{ signal: AbortSignal.timeout(ms) }` | a JavaScript thread must not block, and the runtimes have no blocking idiom. `test_sync.py`'s cases map onto the one surface where they have a JavaScript meaning (§8); the rest (no event loop needed, the GIL released while blocked, the importable submodule, the two surfaces agreeing, Ctrl-C ending a blocking wait, a coroutine signer needing the asyncio surface) have no counterpart |
| durations in seconds | milliseconds (`...Ms`), rounded | `setTimeout` and `AbortSignal.timeout` count milliseconds; a negative, infinite, NaN or too large one is kind `"Configuration"`, as Python's |
| keyword arguments | one options object; an unknown name is kind `"Configuration"`, as Python's | the JavaScript idiom, with Python's refusal kept |
| 29 exception classes | one `NatsError` with `kind` (§3); `errno` is the number and `kind` the class name (Python's `errno` is the class name) | as every weida package for JavaScript |
| a refusal of a subject helper raised as `ValueError(cause)` | the `NatsError` itself (kind `"InvalidSubject"`, `condition` the rule) | it keeps the code and the rule; a check the package makes itself throws TypeError (the wrong kind of value) or RangeError (a NUL in a string), Python's TypeError and ValueError |
| `try_next` raises `BlockingIOError` while another coroutine reads | `tryNext` throws an Error with `code` `"EAGAIN"` | the same fact, Node's spelling of EAGAIN |
| `Message.subject` and `reply_to` are `bytes`, `subject_str` the text | `subject` and `replyTo` are Uint8Arrays, `subjectStr` the text | the same decision (a subject is octets on the wire); camelCase |
| `Message.headers` is a fresh list on every access | a frozen array of frozen pairs | immutable instead of copied |
| `RefusalKind` is an `IntEnum`, `RefusalKind(99)` is `UNKNOWN` | `RefusalKind` names strings (`"permissionViolation"`, ...), `RefusalKind.of(99)` is `"unknown"` | the JavaScript idiom for an enumeration; the constants are in `CONSTANTS` |
| a signer answers a `str` or a `(signature, public_key)` tuple; a list is refused | a string or a `[signature, publicKey]` array of two strings | JavaScript has no tuple; an array of two strings is the pair |
| on the asyncio surface a signer runs on the loop, one task per request | on the JavaScript thread, one request after the other | NATS asks one nonce per handshake |
| `subject()`, `queue_group()` and `sid()` of a subscription are read once and cached | read from the handle on each call; a dropped subscription throws kind `"Closed"` | no second copy of the library's state |
| `TlsConfig(ca, identity=(chain, key))` | `new TlsConfig({ ca, identity: { cert, key } })`, which also takes an `X509Certificate`, a `file:` URL and a private `KeyObject` | the options-object idiom of `weida-mqtt`'s `Tls`; the class keeps Python's name |
| `__repr__` of every class; an exception survives `pickle` | — | no JavaScript counterpart: Node's `util.inspect` shows a value's fields, and `structuredClone` keeps an error's message but not its class or fields. `test_asyncio.py`'s `"failed" in repr(state)` and `test_refusals.py`'s `"secret.x" in repr(refusal)` assert `state.name` and `refusal.subject` here |
| a stream keeps a message taken as its waiter was cancelled | no buffer | not needed (§4) |
| the Proactor fallback (`test_proactor.py`) | — | it serves an asyncio loop that cannot watch a descriptor (Windows); here the addon's waiter thread watches every descriptor with the library's own `weida_nats_poll` on every platform, so there is one path, run by `js-windows-amd64`. Its two cases about what an aborted wait leaves behind are ported ("a receive that times out loses nothing", "an aborted request leaves the connection usable") |

What the package adds over Python, each from the C ABI: `strerror`, `CONSTANTS`, `RefusalKind.of`,
and BigInt counts where a number cannot hold the value.

## 8. Test evidence

Every case of the Python suite has a JavaScript test, in the tier Python has it in, except the rows
of §7 that have no counterpart. 153 tests: 74 unit, 79 integration.

**Against nats-server 2.15.3** (`interop.test.js`, 8 tests, each starting its own server on a port
it chooses; all run in the acceptance, skipped with the install routes where `nats-server` is not
on `PATH`): "the round trip against nats-server", "a responder on one connection answers a
requester on another", "headers and a reply subject cross nats-server", "a queue group gets one
copy per publication from nats-server", "unsubscribe after a count is honoured by nats-server and
the client", "request many collects every responder of nats-server", "a payload above
nats-server's max payload is refused before the wire", "the connection ends when nats-server goes
away". The server starts with `-a 127.0.0.1 -p -1` only: nats-server 2.15 has no
`--no_sys_acc` flag, which the Python package's interop fixture passes.

**Against the scripted server** (`scripted.js`, a node:net listener that routes: it records SUB,
delivers a publication to every matching subscription by its own sid, one copy per queue group,
answers a request nobody subscribed to with the 503 where the client negotiated it, and honours
`UNSUB <sid> <max>`): `connection.test.js` (37: Python's `test_asyncio.py`, the cases of
`test_sync.py` with a JavaScript meaning, two of `test_proactor.py`, and "dropping a connection
ends its pending waits with Closed", "empty bytes arrive as empty bytes"), `credentials.test.js`
(12: a token, a user and password, a JWT on the CONNECT line; signers that answer, are awaited,
throw, reject or answer in the wrong shape; the nonce queue's descriptor), `refusals.test.js` (8).

**Against a TLS peer** (`tls-peer.js`, node:tls upgrading the connection in place after its INFO,
with certificates from `crates/js/shared/testing/tls-material.js`, made with the `openssl` command
line, on Windows the one Git for Windows ships): `tls.test.js` (14): trusted and untrusted
authorities, an authority as a path, a `file:` URL, an `X509Certificate` or a list, the default and
the options' server name, a certificate for another name, no verification, a client identity as
PEM or as an `X509Certificate` and a `KeyObject`, a key that is not a key, and the `TlsRequired` of
a client that gave none.

**Ported with a changed assertion.** `test_sync.py`'s `next_msg(0.25)` asserted that it waited more
than 0.2 s; `AGENTS.md` forbids asserting a wall-clock bound, and the test keeps what it is about,
that the deadline rejects rather than blocks. Python's unit test of a missing authority file opens a
file, which is I/O here, so it is part of `tls.test.js` "a missing authority file is refused". The
nonce queue's descriptor is a socket pair, so Python's unit test of it is in `credentials.test.js`.

## 9. Packaging

| Row | Verdict |
| --- | --- |
| One package `weida-nats` for every platform: `lib/`, and per platform `prebuilds/<platform>-<arch>/weida_nats.node` with `libweida_nats` beside it; it keeps the package contract of [crates/js/shared/README.md](../../crates/js/shared/README.md), so the js jobs build, test, smoke, pack and publish it with no job naming it | present; `crates/js/shared/check.mjs` |
| `weida-native-full` is an optional peer dependency at this version: installed, the addon opens its `libweida_full`, the library `weida` opens too, and `weida/nats` is this package | present; `combination.mjs`: weida, weida-nats and `weida/nats` report weida-native-full's `libraryPath()`, weida's in-process round trip runs while a NATS connect to a closed port waits on its descriptor, and the process maps exactly one weida library (under node on every platform, under bun on Linux) |
| The tarball installs offline into a fresh project and runs with no Rust toolchain on `PATH` | present; `package.sh` (`package.ps1`): `smoke.mjs` there under node, bun and deno, without an argument (the subject helpers, the refusals of a connect that dials nothing, the values, the error kinds; no socket) and with `full` (a connect to a closed port fails with a named NatsError, and a round trip against a scripted server) |
| The smoke's round trip under deno | absent from the package check: its scripted server is a JavaScript listener, which deno runs only with `--allow-net`, and the contract's deno runs with `--allow-read --allow-env --allow-ffi` (the package needs no more: its sockets are the library's). `full` under deno runs the closed-port connect, which crosses the waiter, and says the round trip was not run; with `--allow-net` added it runs (measured locally) |
| The packed version is the workspace version; the committed `package.json` says `0.0.0-dev` | present; `package.mjs` checks the installed version, `smoke.mjs` the library's |

## 10. What is not mapped

| C ABI | Verdict |
| --- | --- |
| `weida_nats_connection_options_set_credentials_none` | absent: no credentials is the options' default, and one connect reads one form |
| `weida_nats_connection_options_credentials_kind` | present in the addon for `options.test.js`, which holds the form the library keeps to the one given; not part of the API, as in Python |
| `weida_nats_headers_set_status`, `_set_description`, `weida_nats_header_block_status`, `_description`, `_find` | absent: a block to publish carries name-value pairs only, as Python's; a received message's status is `Message.status` (`weida_nats_message_status`), and `find` is `Array.prototype.find` over `Message.headers` |
| `weida_nats_headers_len` | present in the addon for `values.test.js` "a block is built from the pairs" |
| `weida_nats_nonce_queue_set_bound_ms` | absent: the bound is 30 s, as Python's, and the connect is bounded by `handshakeTimeoutMs` first |
| `weida_nats_connection_publish`, `_subscribe` | present through `connectionPublishWith` and `connectionSubscribe` of the addon, which call them where no reply subject, header block or queue group is given |

## 11. Sources

`crates/js/weida-nats/` (`src/addon.c`, `src/addon.h`, `lib/`, `test/`, `smoke.mjs`,
`combination.mjs`, `build.sh`, `build.ps1`, `package.sh`, `package.ps1`, `package.json`,
`README.md`); `crates/js/shared/` (its README: the package contract, the loader rule, an addon's
C side); `crates/nats/weida-nats-c/include/weida_nats.h` and `weida_nats_dyn.h`;
[nats-c.md](nats-c.md), [../c/nats.md](../c/nats.md), [nats-py.md](nats-py.md),
[weida-js.md](weida-js.md), [mqtt-js.md](mqtt-js.md), [nats.md](nats.md).
