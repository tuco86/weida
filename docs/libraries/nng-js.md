# NNG for JavaScript (`crates/js/weida-nng`, against the C ABI `libweida_nng` and the Python package `weida_nng`) — feature parity

## 1. What a row means

The package `weida-nng` (npm) is one Node-API addon written in C against `weida_nng.h`, serving
Node, Bun and Deno, with an ES module and TypeScript types on top: the Scalability Protocols of
`crates/nng/weida-nng` for JavaScript, over its C ABI `libweida_nng` ([nng-c.md](nng-c.md),
[../c/nng.md](../c/nng.md)). It has two references, and every row is read against both:

- the **C ABI**: every function of `weida_nng.h` is mapped here or has a row in §10 saying why
  not;
- the **Python package** `weida_nng` ([nng-py.md](nng-py.md)), which is the API reference: its
  classes, methods and options are here in JavaScript idiom (classes, `async` methods, async
  iterators, `AbortSignal`, `Symbol.dispose`, camelCase), and every deliberate difference is a row
  of §7.

The protocol-level parity against NNG itself is [nng.md](nng.md) and is not repeated. Verdicts are
**present** (with the test), **refused** (with the reason) or **absent** (with the reason); there
is no "partial".

The tests are `crates/js/weida-nng/test/unit/` (73 tests: values, options, errors, the surface,
the context, the loader; no socket beyond `inproc://`) and `test/integration/` (79 tests: the
eleven protocols, contexts, pipes and the pipe-event gate, raw sockets and the device, TLS,
per-endpoint options, refusals, lifecycle, and six against the NNG C library), run with
`node --test`; neither tier has a per-test time limit (`AGENTS.md`), and the integration waits
report "still waiting for ..." on stderr at every ten seconds instead (`crates/js/shared/testing/waits.js`). The TLS tests
take their throwaway certificates from `crates/js/shared/testing/tls-material.js` (the `openssl`
command line, Git for Windows' on the Windows runner), so they run on all four platforms.
`smoke.mjs` runs under node, bun and deno, and `package.sh` runs it from a fresh project that
installed the packed tarball. Measured on Node 24.22.3, Bun 1.4.5 and Deno 2.9.8 on darwin-arm64,
locally, and in the four js jobs (§9).

**Which peer for the interop.** The NNG C library through **pynng 0.9.0 over NNG 1.11.0**, the
peer of the Python package's interop suite ([nng-py.md](nng-py.md) §8), run as a subprocess:
`test/integration/pynng-peer.py` plays the C library's side of each scenario under
`uv run --offline --no-project --with pynng python`. `--offline` keeps the suite off the network:
pynng comes from uv's cache, which `uv run --no-project --with pynng python -c "import pynng"`
fills. Where `uv` or a cached pynng is absent (the CI, plan README §5 answer 4), every interop
test skips with that command in its reason. This is the conservative choice: the same build of
the C library the Python package measured, no package to install into the repository, and no
test that reaches the network; the versions are asserted, not assumed ("the c library is the
one this test claims"). The pynng version is not pinned, as in Python.

### 1.1 How the package is built

The addon is `src/addon.c` (one JS function per `weida_nng.h` function the package uses, named
camelCase without the prefix) and `src/addon.h` (what the shared machinery needs of
`libweida_nng`), compiled with `crates/js/shared/src` (the waiter, the loader, the handle wrapper,
the error object and the value conversions, [crates/js/shared/README.md](../../crates/js/shared/README.md))
against the loader stub `weida_nng_dyn.h`: it does not link the library, `lib/native.js` has it
open `libweida_full` of `weida-native-full` when that is installed at this version, else the
`libweida_nng` beside the addon. The eleven socket types and the raw socket share one surface,
which the C ABI writes once per type (docs/c/nng.md, "one handle type per socket type"); the addon
generates each type's functions from one macro per capability and exports them as one object per
type, `native.req`, `native.rep`, ..., `native.raw`, holding the functions without the type's
prefix (`native.req.dial` is `weida_nng_req_socket_dial`, `native.req.ctxSend`
`weida_nng_req_ctx_send`); the rest of the exports are flat. Every call passes `timeout_ms = 0`; a
wait that would block returns `AGAIN`, and the JS layer watches the handle's descriptor through
the addon's waiter thread (§4). A call that writes an out-parameter runs in a statement of its
own and the value is read after it (C leaves argument order unspecified). What a call hands out
and the package only reads (a message's bytes, a pipe's facts, a dialler's URL, a subscriptions
snapshot, a broadcast's counts) is copied out into plain JS values in the same native call and
dropped.

| File | What it holds |
| --- | --- |
| `lib/index.js` | every class and function below |
| `lib/errors.js` | `NngError`, registered with the addon |
| `lib/native.js` | the one load: the addon and `libraryPath` |
| `lib/index.d.ts` | the types |
| `lib/shared/` | the copies of `crates/js/shared/lib` (`Handle`, `call`, `op`, the conversions, the loader), written by the build |

## 2. Classes

| C ABI | JavaScript | Python | Verdict |
| --- | --- | --- | --- |
| `weida_nng_context`, `_context_config`, `_owned_with` | `new Context({ maxSockets?, workerThreads?, closeBudgetMs? })` (the library's defaults where omitted), `Context.owned(options)`; `maxSockets`, `workerThreads`, `closeBudgetMs`, `maxInprocNameBytes`, `socketCount`, `closed`; `Context.current()` throws kind `"ESTATE"`, `Context.sharing(other)` kind `"ENOTSUP"` | `Context(max_sockets=, worker_threads=, close_budget=)` and the same properties | present; `surfaces.test.js` "a context reads its configuration back", "the defaults are the library's", "owned is the constructor by name", "the ambient reactor is absent", "sharing a reactor is refused with a reason", "the context's numbers are integers", `options.test.js` "a context of no worker threads is refused by the library", "a negative close budget is refused, not a panic" |
| `weida_nng_context_shutdown` and its op | `await context.shutdown({ signal })` → the sockets still open when the budget ran out; consumes the handle (R6); a second call answers the first's number; a socket made afterwards is kind `"ECLOSED"` | `await ctx.shutdown()` | present; `lifecycle.test.js` "a shutdown reports the sockets still open and refuses new ones", "a shutdown with every socket dropped reports none" |
| the eleven `weida_nng_<t>_socket` | `ReqSocket`, `RepSocket`, `PushSocket`, `PullSocket`, `PubSocket`, `SubSocket`, `Pair0Socket`, `Pair1Socket`, `SurveyorSocket`, `RespondentSocket`, `BusSocket`: `new <T>Socket(context, options?)` | the same eleven classes | present; `lifecycle.test.js` "the protocol names", every test of `sockets.test.js` |
| `_dial`, `_dial_with` and the dial op | `await socket.dial(url, endpointOptions?, { signal })` → the URL, once the peer's protocol header arrived; the dialler handle is dropped at once | `await socket.dial(url, options)` | present; `sockets.test.js` (every test), `endpoints.test.js` "a dialler takes endpoint options too", `refusals.test.js` "a wrong protocol pairing is refused by the dial", "nothing listening is a refused connection" |
| `_listen`, `_listen_with` and the listen op | `await socket.listen(url, endpointOptions?, { signal })` → the endpoint actually bound | `await socket.listen(url, options)` | present; `sockets.test.js` "a wildcard listen reports the port it got", `endpoints.test.js` "a listener with a receive limit of its own ends a connection that exceeds it", `refusals.test.js` "a second listener on one address is in use" |
| `_dial_nonblocking` | `socket.dialNowait(url)` → the URL | `dial_nowait` | present; `surfaces.test.js` "what never waits is a plain method"; `smoke.mjs` |
| `_pipe_count`, `_pipe_infos`, `weida_nng_pipe_infos`, `weida_nng_pipe_info` | `socket.pipeCount`, `socket.pipes()` → frozen `PipeInfo` snapshots in id order: `id`, `role`, `peer`, `url`, `localAddr`, `remoteAddr`, `uid`, `gid`, `pid`, `tlsVerified`, `tlsCommonName`, `tlsAltNames` | `pipe_count`, `pipes()`, `PipeInfo` | present; `pipes.test.js` "a pipe says who it is and where it goes", "an ipc pipe carries the peer credentials the kernel reported", "the pipes of a socket are a snapshot in id order", `tls.test.js` "a listener that asks for a client certificate sees it" |
| `_protocol` | `socket.protocol` → `"req"`, `"pair0"`, ... | `protocol` | present; `lifecycle.test.js` "the protocol names" |
| `_close`, `_drop` | `socket.close()` (`nng_close`; every wait ends kind `"ECLOSED"`), `socket.drop()` / `[Symbol.dispose]()` | `close()`, `drop()` | present; `sockets.test.js` "a closed socket says so rather than hanging", `lifecycle.test.js` "a closed socket says so on every call that waits", "a dropped handle is closed and not undefined", "a drop ends a pending receive with Closed", `surfaces.test.js` "every socket class is disposable and refuses use once dropped" |
| `_send` and the send op (REQ, REP, PUSH, PAIR v0/v1, SURVEYOR, RESPONDENT) | `await socket.send(body, { signal })` | `await send(body)` | present; `sockets.test.js` (every exchange) |
| `_try_send` (PUSH, PAIR v0/v1) | `socket.sendNowait(body)` | `send_nowait` | present; `sockets.test.js` "a message taken by an aborted receive is read by the next one" |
| `_send` of PUB and BUS (two out-parameters) | `await socket.send(body)` and `socket.sendNowait(body)` → `Broadcast` | `send`, `send_nowait` → `Broadcast` | present; `sockets.test.js` "a publication with no subscriber reaches nobody and succeeds", "a bus message reaches every directly connected peer", "a subscriber is sent only what it asked for" |
| `_recv`, `_recv_fd` | `await socket.recv({ signal })` → Uint8Array | `await recv()` | present; every exchange; `sockets.test.js` "an aborted receive leaves the socket usable", "a receive with a deadline of the caller's own loses nothing", "two calls may use one socket at once" |
| `_recv` at timeout 0 (PULL, SUB, PAIR v0, BUS) | `socket.recvNowait()`, kind `"EAGAIN"` when nothing is queued | `recv_nowait` | present; `errors.test.js` "a receive that would block is nng's eagain", `raw.test.js` "a raw pub sends to every pipe or all but one" |
| `weida_nng_sub_socket_subscribe`, `_unsubscribe`, `_subscriptions`, `weida_nng_subscriptions`, `_discarded` | `subscribe(prefix)`, `unsubscribe(prefix)` (kind `"ENOENT"` for a prefix not held), `subscriptions` (frozen Uint8Arrays), `discarded`; and `SocketOptions({ subscribe })` | the same | present; `sockets.test.js` "a subscriber is sent only what it asked for", `convert.test.js` "empty bytes are not none", `interop.test.js` "a publication from the c library is filtered by this subscriber" |
| `_dropped` (REP, RESPONDENT), `_discarded_late` (SURVEYOR), `_dropped_over_ttl` (PAIR v1) | `dropped`, `discardedLate`, `droppedOverTtl` | the same | present; `lifecycle.test.js` "the counters the library keeps are fields and start at zero" |
| `_resend_time_us` (REQ), `_survey_time_us` (SURVEYOR), `_max_ttl` (PAIR v1) | `resendTimeMs`, `surveyTimeMs`, `maxTtl` | — | present, an addition (Python's §6 lists them absent); `lifecycle.test.js` "the readings of the protocols are the options in force" |
| `weida_nng_<c>_ctx` (REQ, REP, SURVEYOR, RESPONDENT), `_context` | `socket.context()` → `ReqContext`, `ReplyContext` (REP and RESPONDENT), `SurveyContext`: `id`, `await send(body, { signal })`, `await recv({ signal })`, `drop()` | `context()`, the same three classes | present; `contexts.test.js` (all), `lifecycle.test.js` "a context object is named and counted", "an aborted receive on a context leaves it usable" |
| `_implicit_context` | `socket.implicitContext()` | — | present, an addition; `contexts.test.js` "the implicit context is the one the socket's own send and recv use" |
| `weida_nng_raw_socket` (`_open`, the endpoint surface, `_recv`, `_send`, `_send_to`, `_send_to_all`, `_send_to_all_excluding`) | `new RawSocket(context, protocol, options?)` (`protocol` a name of `PROTOCOLS` or its constant): `await send(message)` → the pipe id, `await sendTo(pipe, message)`, `sendToAll(message)` and `sendToAllExcluding(pipe, message)` → `Broadcast`, `await recv()` → frozen `{ pipe, message }` | `RawSocket`, `recv()` → `(pipe, Message)` | present; `raw.test.js` (all), `values.test.js` "a message goes out header first and comes back as it arrived" |
| `weida_nng_device` and its op | `await device(first, second, { signal })` → frozen `{ forwarded, dropped }`; aborting it stops the forwarding | `await device(first, second)` → `(forwarded, dropped)` | present; `raw.test.js` "a device forwards a request and its answer between two raw sockets", "a device refuses protocols that do not pair", "a device stops when it is aborted" |
| `weida_nng_pipe_queue`, `weida_nng_pipe_event`, `_notify` | `socket.pipeEvents({ boundMs? })` → `PipeEvents` (`for await`, `nextEvent({ signal })`, `dropped`, `close()`); `PipeEvent`: `kind` (`"addPre"`, `"addPost"`, `"remPost"`), `pipe`, `answered`, `accept()`, `reject(cause?)` (§4) | `pipe_events(bound=)`, `PipeEvents`, `PipeEvent` | present; `pipes.test.js` (all eleven), `smoke.mjs` |
| `weida_nng_socket_options` (19 setters, `_validate`, the getters) | `new SocketOptions({ ... })`, validated and read back at construction (§5) | `SocketOptions(**kw)` | present; `options.test.js` (all) |
| `weida_nng_endpoint_options` | `new EndpointOptions({ recvMaxSize })` | `EndpointOptions(recv_max_size=)` | present; `endpoints.test.js` (all), `options.test.js` "an endpoint option is a receive limit or nothing" |
| `weida_nng_tls_config` | `new Tls({ ca, cert, key, serverName, authMode })`, `AuthMode` (§5) | `Tls(ca, cert=, key=, server_name=, auth_mode=)`, `AuthMode` | present; `tls.test.js` (all seven), `values.test.js` "tls defaults to required authentication and nothing else", "the modes are the library's constants", "a ca that holds no pem certificate is refused where it is written", "the key is write only" |
| `weida_nng_message_from_parts`, `_header`, `_body` | `new Message(body?, { header? })`, frozen; built from parts for each raw send and copied out of each raw receive | `Message(body, header=)` | present; `values.test.js` "a message is a header and a body", "messages compare by value", "a message goes out header first and comes back as it arrived" |
| `weida_nng_option_count`, `_name`, `_scope`, `_is_honoured`, `_honoured_by`, `_note`, `_check` | `OPTIONS` (50 frozen `NngOption` rows: `name`, `scope`, `honoured`, `note`, `refusal`, `honouredBy`), `option(name)` | `OPTIONS`, `option()` | present; `options.test.js` "the option table answers for every name it carries", "the table is the library's fifty rows, honoured and refused", "a name nng does not have is not in the table", "a refused option says why" |
| `weida_nng_protocol_count`, `_at` | `PROTOCOLS` (name to constant), checked against the library's table at import | `PROTOCOLS` | present; `values.test.js` "the protocol names are the eleven the library has", "the protocol constants are the wire values" |
| `weida_nng_version`, `weida_nng_strerror` | `version()`, `strerror(code)`, `libraryPath()` | `version()`, `library_path()` | present; `load.test.js`, `errors.test.js` "every status code carries its R9 name and description", `smoke.mjs` |
| the constants (R7) | `CONSTANTS` (every `WEIDA_NNG_*` of the header by name, frozen), and Python's ten: `DEFAULT_MAX_SOCKETS`, `DEFAULT_MAX_PIPES`, `DEFAULT_RECV_MAX_SIZE`, `MAX_QUEUE_DEPTH`, `NNG_MAX_TTL`, `SPEC_MAX_TTL`, `NNG_MAXADDRLEN`, `DEFAULT_CLOSE_BUDGET_MS`, `DEFAULT_SURVEY_TIME_MS`, `DEFAULT_RESEND_TIME_MS`; and `DEFAULT_HANDSHAKE_TIMEOUT_MS`, `PIPE_QUEUE_CAPACITY` | the ten | present; `options.test.js` "the defaults are the library's own numbers" |
| the `_fd` functions, `weida_nng_poll` | not exposed: the addon's waiter thread polls the descriptors (§4) | `fileno()` on each handle | refused: no JavaScript runtime can watch a raw descriptor itself |
| the ops (`*_op`) | not exposed: a method starts its op, waits, and drops it in `finally` | `Op`, internal | refused: an op is the C caller's way to wait |

Every handle class (`Context`, the sockets, the contexts, `PipeEvents`) releases its handle when
the garbage collector finalizes it, and `.drop()` and `[Symbol.dispose]()` (`using`) release it at
once; a dropped object throws kind `"Closed"` (`WEIDA_NNG_ECLOSED`) without calling C, and its
pending waits reject with it before its descriptor closes. A socket's `drop()` closes its
pipe-event stream first (a queue dropped while installed would reject every new pipe). A context
or a `PipeEvents` keeps the socket it was made from alive. Present; `surfaces.test.js` "every
socket class is disposable and refuses use once dropped", "a dropped context refuses a socket
with Closed", `lifecycle.test.js` "a drop ends a pending receive with Closed", `pipes.test.js` "a
dropped socket closes its stream first".

## 3. Errors

One class, `NngError`, extending the base every weida package's error shares
(`crates/js/shared/lib/errors.js`, `code` and `errno`), with:

- `code`: the R9 constant name, `"WEIDA_NNG_ESTATE"` (null for a code this package does not
  know);
- `errno`: the positive status code;
- `kind`: what failed, **the name of the Python package's exception class for it**, which is
  NNG's errno: `"ESTATE"`, `"ETIMEDOUT"`, `"EPEERAUTH"`, ...; `"NngError"` for an unknown code;
- `condition`: NNG's name for the failure (`"NNG_ESTATE"`), null for the ABI's own codes;
- `message`: the library's text without its `NNG_E...: ` prefix, which is `condition` (Python's
  `cause`, and what `str()` of its exception is).

The addon fills them from the thread-local record of the call that failed, read before any
JavaScript runs.

**Python's 26 exception classes are `kind` here**, as for `weida-mqtt` and `weida`: `except
weida_nng.ESTATE` is `if (error.kind === "ESTATE")`. The mapping is Python's `_errors`, implemented
once in the addon (`kind_of` in `src/addon.c`):

| Library code | `kind` |
| --- | --- |
| the 19 variants named as NNG names them (`WEIDA_NNG_ESTATE`, `_ETIMEDOUT`, `_EMSGSIZE`, `_ECONNREFUSED`, `_ECONNABORTED`, `_ECONNRESET`, `_EUNREACHABLE`, `_EADDRINUSE`, `_EADDRINVAL`, `_ENOTSUP`, `_EPROTO`, `_EPEERAUTH`, `_EPERM`, `_ENOENT`, `_EREADONLY`, `_EWRITEONLY`, `_ECANCELED`, `_ENOFILES`, `_ESYSERR`) | the name without the prefix |
| the four named like ABI codes (`docs/c/nng.md`, "Errors") | `WEIDA_NNG_EOBJECT_CLOSED` `"ECLOSED"`, `_EINVALID_VALUE` `"EINVAL"`, `_EWOULD_BLOCK` `"EAGAIN"`, `_EINTERRUPTED` `"EINTR"` |
| the ABI's codes | `EAGAIN` `"ETIMEDOUT"` (the caller's own wait giving up), `EINTR` `"EINTR"`, `EINVAL` `"InvalidArgument"`, `ECLOSED` `"Closed"`, `EPANIC` `"Panic"` |

Python fails its import on a `WEIDA_NNG_E*` constant with no class; here `errors.test.js` "the
family is the 23 kinds and the abi codes" holds every status constant of the header to a kind
that is not the base. Present; `errors.test.js` (all fifteen), `refusals.test.js` (every refusal
asserts its kind and its text).

## 4. Waiting

| Behaviour | Verdict |
| --- | --- |
| The JS thread never blocks: every native call passes `timeout_ms = 0`, a wait that would block returns `AGAIN`, and the handle's descriptor is watched through the addon's waiter thread (`crates/js/shared/src/waiter.c`; one thread per package and runtime environment, its cost in [weida-js.md](weida-js.md) §4) | present by construction; every integration test |
| Every waiting method takes `{ signal }`; aborting rejects with `signal.reason` and drops the operation: a send not yet queued is withdrawn, a dial or listen stops, a device stops. `AbortSignal.timeout(ms)` is a deadline of the caller's own beside the socket's `recvTimeoutMs` and `sendTimeoutMs`, whose expiry is the library's kind `"ETIMEDOUT"` | present; `sockets.test.js` "an aborted receive leaves the socket usable", "a receive with a deadline of the caller's own loses nothing", `raw.test.js` "a device stops when it is aborted" |
| An aborted receive loses nothing, on every protocol: the receive is a try (R3a) and a take that gives up stays in flight in the library's handle, so the next receive gets the message. Python keeps a message taken in the instant its waiter was cancelled ([nng-py.md](nng-py.md) §9.3); a JavaScript try returns its message to the same synchronous call, so there is no such instant and no buffer | present; `sockets.test.js` "a message taken by an aborted receive is read by the next one", `lifecycle.test.js` "an aborted receive on a context leaves it usable", `pipes.test.js` "an aborted wait for an event loses nothing" |
| Two calls may use one socket at once: a receive parked on a socket does not hold it against a send | present; `sockets.test.js` "two calls may use one socket at once" |
| **The pipe-event queue is served while the operations that need it are awaited** (`docs/c/implementing.md`, "the rule for bindings"): a `for await` loop over `socket.pipeEvents()` started before `await socket.dial(...)` (its own async function, as `weida-mqtt`'s authenticator serves its queue) waits on the queue's descriptor while the dial waits on the op's, both registered with the one waiter thread, so the `"addPre"` question the dial raises is answered while the dial is awaited. A dial awaited before the stream is iterated waits until the queue's bound (`boundMs`, the handshake timeout's default) rejects the pipe, which is the C library's rule and is documented on `pipeEvents`; an unanswered question never hangs | present; `pipes.test.js` "an addPre question is answered and the pipe is told of afterwards", "a rejected pipe never becomes one and the dial says why", "a question nobody answers rejects the pipe when its bound runs out", `smoke.mjs` (under node, bun and deno) |
| The stream is the application's to iterate, with the verdict on the event, as in Python: an `"addPre"` arrives when a connection does, which for a listener is after `listen` resolved, at no operation anyone awaits, so a handler served only during waits would answer some questions and not others ([nng-py.md](nng-py.md) §9.8) | present; as above |
| An idle process exits: a watch keeps the process alive only while it is pending | present; `smoke.mjs` exits on its own under all three runtimes |

## 5. Options

`new SocketOptions({ ... })` takes one object of named options (an unknown name is a TypeError),
validates them at construction by building the C options and running
`weida_nng_socket_options_validate`, and is frozen; **every field is read back from the library**,
defaults included, so no default is typed twice. Durations are milliseconds (`...Ms`), with null
where NNG waits forever.

| Python keyword | JavaScript option | Verdict |
| --- | --- | --- |
| `recv_max_size`, `send_depth`, `recv_depth`, `max_pipes`, `max_addresses`, `max_pipes_per_peer`, `max_tls_handshakes`, `max_ttl` | `recvMaxSize`, `sendDepth`, `recvDepth`, `maxPipes`, `maxAddresses`, `maxPipesPerPeer`, `maxTlsHandshakes`, `maxTtl` (a number, or a BigInt past a safe integer) | present; `options.test.js` "every option is read back as written", "an impossible configuration is refused at configuration time", `convert.test.js` "integers are held to their c type" |
| `send_timeout`, `recv_timeout`, `reconnect_min`, `reconnect_max`, `handshake_timeout`, `message_timeout`, `idle_timeout`, `resend_time`, `survey_time` (seconds) | `sendTimeoutMs`, `recvTimeoutMs`, `reconnectMinMs`, `reconnectMaxMs`, `handshakeTimeoutMs`, `messageTimeoutMs`, `idleTimeoutMs`, `resendTimeMs`, `surveyTimeMs` (milliseconds, rounded, not truncated) | present; `options.test.js` "the connection bounds default to the library's own and are settable", `convert.test.js` "milliseconds round, not truncate", "null is the abi's none" |
| `sub_prefer_new`, `subscribe` (a prefix or a list), `tls` | `subPreferNew`, `subscribe` (bytes or an array of them; a string is a TypeError), `tls` (a `Tls`) | present; `options.test.js` "one prefix or an array of them is a subscription", "tls must be a Tls" |
| An option a protocol does not have | refused when the socket opens, by NNG name: kind `"ENOTSUP"` naming `NNG_OPT_SENDBUF` for a `sendDepth` on REQ, `NNG_OPT_SUB_SUBSCRIBE` for a `subscribe` on anything but SUB | present; `refusals.test.js` "a buffer a protocol does not have is refused when the socket opens", "a subscription on a socket without subscriptions is refused by name", "a refused socket does not hold a place in the context" |
| `EndpointOptions(recv_max_size=)` | `new EndpointOptions({ recvMaxSize })`, frozen; `dial(url, options)`, `listen(url, options)` | present; `endpoints.test.js` (all) |
| `Tls(ca, cert=, key=, server_name=, auth_mode=)`: PEM bytes or a path (read at construction), `ca` also a list | `new Tls({ ca, cert, key, serverName, authMode })`: `ca` and `cert` PEM bytes, a path (a string or a file: URL, read at construction), an `X509Certificate`, or an array of those; `key` PEM bytes, a path or a private `KeyObject`. The key is write only (`hasKey`; held in a WeakMap, so no inspection shows it), and a CA that holds no PEM certificate is refused where it is written (kind `"EINVAL"`) | present; `tls.test.js` "the terms are read from paths, keys and certificates as objects", `values.test.js` "a ca as pem bytes, a certificate object or an array of them is accepted", "the key is write only" |
| `Context(max_sockets=, worker_threads=, close_budget=)` | `new Context({ maxSockets, workerThreads, closeBudgetMs })` | present; §2 |

## 6. Values a caller reads

`version()`, `libraryPath()`, `strerror(code)`, `PROTOCOLS`, `OPTIONS`, `option(name)` (§2);
`PipeInfo`, `PipeEvent`, `Broadcast`, `NngOption`, the `{ pipe, message }` of a raw receive and
the `{ forwarded, dropped }` of a device: every one copied out when it arrives and frozen, so
holding one pins nothing of the connection.

## 7. Deliberate differences from the Python package

| Python | JavaScript | Why |
| --- | --- | --- |
| two surfaces: `weida_nng` (asyncio) and `weida_nng.sync` (blocking, `PipeEvents.recv(timeout=)`, a blocking `device`) | one: every waiting method returns a Promise | a JavaScript thread must not block, and the runtimes have no blocking idiom. `test_sync.py`'s cases map onto the asynchronous surface where they have a JavaScript meaning (§8); the rest (the GIL released while blocked, no event loop in the process, the two surfaces talking to each other, Ctrl-C ending a blocked receive) have no counterpart |
| durations in seconds (floats) | milliseconds (`...Ms`), rounded | `weida`, `setTimeout` and `AbortSignal.timeout` count milliseconds |
| a duration no clock can hold is `EINVAL` | a RangeError (a non-number a TypeError) | the shared conversions of every JavaScript package (`crates/js/shared/lib/convert.js`), as in `weida-mqtt`; a value the library itself refuses is still kind `"EINVAL"` |
| an integer the C type cannot hold, a protocol name it does not have, an `auth_mode` that is not one: `ValueError` | RangeError | Python's TypeError and ValueError are TypeError and RangeError here |
| keyword arguments | one options object, an unknown key a TypeError | the JavaScript idiom; the TypeError is what Python's keyword check gives |
| 26 exception classes with `errno`, `cause`, `condition` | one `NngError` with `kind`, `message`, `condition` (§3) | as `weida` and `weida-mqtt`; the class name is the `kind`, `cause` is `message` (JavaScript's `Error.cause` is the chaining field) |
| a payload is `bytes` | a Uint8Array (another view or an ArrayBuffer is viewed, not copied); a string is a TypeError | JavaScript has no immutable bytes; the body is copied by the library when the send starts |
| a raw receive answers `(pipe, Message)`, a device `(forwarded, dropped)` | frozen `{ pipe, message }`, `{ forwarded, dropped }` | destructuring by name is the JavaScript idiom |
| `PipeEvent.kind` `"add_pre"`, `"add_post"`, `"rem_post"` | `"addPre"`, `"addPost"`, `"remPost"` | camelCase |
| `pipe_events(bound=)`, `PipeEvents.next_event()` | `pipeEvents({ boundMs })`, `nextEvent({ signal })` | camelCase, milliseconds, the abort signal |
| `Message` and `Broadcast` compare with `==` | frozen values compared by deep equality (`assert.deepStrictEqual`, `util.isDeepStrictEqual`) | JavaScript has no value equality to override |
| `__repr__` of every class; an exception survives `pickle` | — | no JavaScript counterpart: `util.inspect` shows a value's fields, and `structuredClone` keeps an error's message but not its class or fields (as `weida-mqtt`) |
| a cancelled receive keeps the message it had taken (`_kept`) | no buffer | not needed (§4) |
| the Proactor fallback (`test_proactor.py`) | — | it serves an asyncio loop that cannot watch a descriptor (Windows); here the addon's waiter thread watches every descriptor with the library's own `weida_nng_poll` on every platform, so there is one path, run by `js-windows-amd64` |
| `PAIR v1` has `send_nowait` and no `recv_nowait` | the same | kept as Python has it |

What the package adds over Python, each from the C ABI: `implicitContext()`, `resendTimeMs`,
`surveyTimeMs`, `maxTtl`, `Context.maxInprocNameBytes`, `strerror`, `CONSTANTS`,
`DEFAULT_HANDSHAKE_TIMEOUT_MS`, `PIPE_QUEUE_CAPACITY`, `shutdown({ signal })`; and `Tls` takes
`X509Certificate`, `KeyObject` and `file:` URLs beside PEM bytes and paths.

## 8. Test evidence

Every case of the Python suite has a JavaScript test, in the tier Python has it in, except the
rows of §7 that have no counterpart and one tier move (Python's `TestTls::test_a_path_is_read_when_the_object_is_built`
reads a file, which is the integration tier here). 152 tests: 73 unit, 79 integration.

| Python | JavaScript |
| --- | --- |
| `tests/unit/test_convert.py` (9) | `test/unit/convert.test.js` (9) |
| `tests/unit/test_errors.py` (16; pickling has no counterpart) | `test/unit/errors.test.js` (15, and "every status code carries its R9 name and description") |
| `tests/unit/test_load.py` (3; the PEP 440 version has no counterpart: `package.mjs` checks the packed version) | `test/unit/load.test.js` (2) |
| `tests/unit/test_options.py` (17) | `test/unit/options.test.js` (17) |
| `tests/unit/test_surfaces.py` (16; the four about two surfaces have no counterpart) | `test/unit/surfaces.test.js` (15) |
| `tests/unit/test_values.py` (16; the path read is in `tls.test.js`) | `test/unit/values.test.js` (15) |
| `tests/integration/test_contexts.py` (4) | `test/integration/contexts.test.js` (6: the four, `test_sync.py`'s two transactions on one socket, the implicit context) |
| `tests/integration/test_endpoints.py` (3) | `test/integration/endpoints.test.js` (3; the blocking surface's case is "a dialler takes endpoint options too") |
| `tests/integration/test_interop.py` (6) | `test/integration/interop.test.js` (6, all run in the acceptance, §1) |
| `tests/integration/test_lifecycle.py` (10; the blocking shutdown is the second call of the first test, `repr` has no counterpart) | `test/integration/lifecycle.test.js` (11, with "the readings of the protocols are the options in force") |
| `tests/integration/test_pipes.py` (11; the blocking iterator is "closing the stream ends a waiting iteration and a waiting nextEvent", the blocking receive with a deadline "an aborted wait for an event loses nothing") | `test/integration/pipes.test.js` (11) |
| `tests/integration/test_raw.py` (9; the blocking device is the device test) | `test/integration/raw.test.js` (8) |
| `tests/integration/test_refusals.py` (10) | `test/integration/refusals.test.js` (10) |
| `tests/integration/test_sockets.py` (15 with the three transports) | `test/integration/sockets.test.js` (17: the fifteen, `test_sync.py`'s stalled receive, and a deadline of the caller's own) |
| `tests/integration/test_sync.py` (10) | the stalled receive and send, the two transactions, the subscription filter and the refusal are in `sockets.test.js`, `contexts.test.js` and `refusals.test.js`; the five about a blocking surface have no counterpart (§7) |
| `tests/integration/test_tls.py` (7; the blocking surface's case is the first test) | `test/integration/tls.test.js` (7, with the path read of `test_values.py`) |
| `tests/integration/test_proactor.py` (1) | no counterpart (§7) |

**Against the NNG C library** (pynng 0.9.0 over NNG 1.11.0, `interop.test.js`, all six run in the
acceptance on darwin-arm64): "the c library is the one this test claims", "a request from the c
library is answered by this package" (REP bound, the C library dialling), "a request from this
package is answered by the c library" (REQ dialling), "a publication from the c library is
filtered by this subscriber" (the prefix filter and the `discarded` count asserted), "work pushed
by this package is pulled by the c library", "a survey from the c library is answered by this
respondent". REQ/REP in both roles and on both sides of the bind; the rest in one role each, over
loopback TCP. Not covered, as in Python: PAIR v0, PAIR v1 and BUS against the C library, `ipc://`
against it, and TLS against it (every TLS test is this package on both sides).

No test asserts a wall-clock bound.

## 9. Packaging

| Row | Verdict |
| --- | --- |
| One package `weida-nng` for every platform: `lib/`, and per platform `prebuilds/<platform>-<arch>/weida_nng.node` with `libweida_nng` beside it; it keeps the package contract of [crates/js/shared/README.md](../../crates/js/shared/README.md), so the js jobs build, test, smoke, pack and publish it with no job naming it | present; `crates/js/shared/check.mjs` |
| `weida-native-full` is an optional peer dependency at this version: installed, the addon opens its `libweida_full`, the library `weida` opens too, and `weida/nng` is this package | present; `combination.mjs`: weida, weida-nng and `weida/nng` report weida-native-full's `libraryPath()`, weida's in-process round trip runs while an NNG REQ/REP round trip runs over `inproc://`, and the process maps exactly one weida library (under node on every platform through `process.report`, under bun on Linux through `/proc/self/maps`) |
| The tarball installs offline into a fresh project and runs with no Rust toolchain on `PATH` | present; `package.sh` (`package.ps1`): `smoke.mjs` there under node, bun and deno, without an argument (the values, the option table, the refusals, a REQ/REP round trip with its pipe gated over `inproc://`, an aborted receive) and with `full` (the same over loopback TCP, a survey, and a dial to a closed port failing with a named NngError) |
| The smoke under deno | present, `full` included: both ends of every connection are the library's sockets, so the contract's `deno run --allow-read --allow-env --allow-ffi` suffices |
| The packed version is the workspace version; the committed `package.json` says `0.0.0-dev` | present; `package.mjs` checks the installed version, `smoke.mjs` the library's |
| Node 20 and up (`engines`), Bun and Deno load the same addon | present; the four js jobs |

## 10. What is not mapped

| C ABI | Verdict |
| --- | --- |
| `weida_nng_context_owned` | present through `_owned_with`, with a configuration that sets only what was given |
| `weida_nng_endpoint` and its accessors (`_parse`, `_url`, `_transport`, `_transport_name`, `_host_kind`, `_host`, `_port`, `_ipc_path`, `_inproc_name`, `_tls_server_name`, `_has_wildcard_port`, `_enforces_recv_max_size`) | absent, as in Python: a URL is a string, `dial` and `listen` parse and refuse it, and a pipe's `url` is `_endpoint_url` of its endpoint |
| `weida_nng_dialer_id`, `_endpoint`, `_close`; `weida_nng_listener_id`, `_endpoint`, `_close` | absent, as in Python ([nng-py.md](nng-py.md) §6): `dial` and `listen` answer the URL and drop the handle; closing one endpoint without the socket is not offered |
| `weida_nng_message_new`, `_from_body`, `_clone`, `_len`, `_is_empty`, `_wire_len`, the four `_header_u32` functions, `_split_header_off_body`, `_encoded_len`, `_encode`, `_equals`, `weida_nng_declared_len` | absent, as in Python: a `Message` is a frozen header and body, built from parts for each raw send; the header words are bytes the application reads and writes itself |
| `weida_nng_socket_options_clone`, `_validate_for`, `_reconnect_delay_us`, `_tls`, `_pipe_config`; a socket's `_options` | absent: the `SocketOptions` value is the caller's copy, validated for the protocol where the socket opens |
| `weida_nng_pipe_config` and its functions | absent, as in Python: the queue sizes a protocol derives from the options |
| `weida_nng_endpoint_options_with_recv_max_size`, `_recv_max_size` | absent: the JavaScript value holds the limit |
| `weida_nng_tls_config_validate`, `_auth_mode`, `_has_ca`, `_has_cert`, `_has_key`, `_has_server_name` | absent: the JavaScript value holds them; a dial or listen validates for its role |
| `weida_nng_pipe_queue_set_bound_ms` | absent, as in Python: the bound is set when the stream is made (`boundMs`) |
| `weida_nng_protocol_name`, `_wire_id`, `_peer`, `_can_send`, `_can_recv`, `_has_contexts`, `_has_buffers`, `_full_when_sending`, `_full_when_receiving`, `_require_contexts`, `_require_buffers`, `_require_direction` | absent, as in Python: the classes are the direction table (a PUB has no `recv`), and an option a protocol lacks is refused where the socket opens |
| `weida_nng_option_lookup`, `_require_honoured`, `_refusal`, `weida_nng_refusal_reason` | present as `option(name)` and each row's `refusal` (the text of `_check`) |
| `weida_nng_polyamorous_absent` | refused, as in Python: no option or keyword asks for polyamorous PAIR v1 |
| `weida_nng_bus_socket_send_excluding`, `_rebroadcast`, `weida_nng_bus_ingress_of` | absent, as in Python ([nng-py.md](nng-py.md) §6): a cooked BUS receive does not name its pipe; `RawSocket("bus")` with `sendToAllExcluding` is a forwarder's shape |
| `weida_nng_context_shutdown` on a context that sockets outlive | present; the number of them is the answer, not an error |

## 11. Sources

`crates/js/weida-nng/` (`src/addon.c`, `src/addon.h`, `lib/`, `test/`, `smoke.mjs`,
`combination.mjs`, `build.sh`, `build.ps1`, `package.sh`, `package.ps1`, `package.json`,
`README.md`); `crates/js/shared/` (its README: the package contract, the loader rule, an addon's
C side); `crates/nng/weida-nng-c/include/weida_nng.h` and `weida_nng_dyn.h`;
[nng-c.md](nng-c.md), [../c/nng.md](../c/nng.md), [nng-py.md](nng-py.md),
[weida-js.md](weida-js.md), [nng.md](nng.md).
