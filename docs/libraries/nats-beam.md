# Core NATS for Erlang and Elixir (`crates/beam/weida_nats`, against the C ABI `libweida_nats` and the Python package `weida_nats`) — feature parity

## 1. What a row means

The package is one OTP application, `weida_nats`, built with rebar3: a NIF written in C against
`weida_nats.h` (`c_src/weida_nats_nif.c`) and the module `weida_nats` on top, which Elixir calls
as `:weida_nats`: the Core NATS client of `crates/nats/weida-nats` over its C ABI
`libweida_nats` ([nats-c.md](nats-c.md), [../c/nats.md](../c/nats.md)). It has two references,
and every row is read against both:

- the **C ABI**: every function of `weida_nats.h` is mapped here or has a row in §9 saying why
  not. As in [mqtt-beam.md](mqtt-beam.md), the API is one function per C function, named like it
  without the `weida_nats_` prefix, with a trailing timeout on every waiting function;
- the **Python package** `weida_nats` ([nats-py.md](nats-py.md)), which is the API reference: its
  functions, classes and options are here in Erlang idiom (`{ok, _} | {error, Map}`, maps for
  options and values, binaries for payloads and subjects, processes and messages for what Python
  does with callables and async iterators), and every deliberate difference is a row of §7.

The protocol-level parity against the NATS client protocol is [nats.md](nats.md) and the
comparison with nats-py is [nats-py.md](nats-py.md)'s; neither is repeated. The JVM and
JavaScript packages ([nats-jvm.md](nats-jvm.md), [nats-js.md](nats-js.md)) made the same choices
where Erlang has the same reasons; the reference application of the BEAM wave is `weida_mqtt`
([mqtt-beam.md](mqtt-beam.md)), whose structure this application copies. Verdicts are
**present** (with the test), **refused** (with the reason) or **absent** (with the reason); there
is no "partial".

The machinery every BEAM application shares (waiting, handles, attachments, the request-queue
guard, the client TLS terms, the loader rule, the application contract, the kind tables) is
`weida_core` and [crates/beam/shared](../../crates/beam/shared/README.md);
[weida-beam.md](weida-beam.md) §2 to §5 describe it and hold here unless a row below says
otherwise.

The tests are EUnit modules in `test/`: 56 unit tests (`weida_nats_errors_tests`,
`weida_nats_options_tests`, `weida_nats_values_tests`, `weida_nats_surface_tests`,
`weida_nats_load_tests`: errors, options, header blocks, subjects, TLS terms, constants, the
surface, the loader; no socket) and 87 integration tests (`*_io_tests`:
`weida_nats_connection_io_tests`, `weida_nats_credentials_io_tests` and
`weida_nats_refusals_io_tests` against the scripted routing server `test/weida_nats_server.erl`
over `gen_tcp`, `weida_nats_tls_io_tests` against a TLS peer over OTP's `ssl` that upgrades in
place with certificates from the `openssl` command line, and `weida_nats_interop_io_tests`, 9
against a real `nats-server`). No test has a time limit and none asserts a wall-clock bound.
`smoke.exs` runs from Elixir, `combination/weida_nats_combination.erl` in the combination of
every application (§8).

**Which server.** The interop tests start their own **nats-server** (2.15.3 when measured) per
test on `127.0.0.1` at a port it chooses (`-a 127.0.0.1 -p -1`, read back from its log,
readiness observed in the log rather than slept on), as the JavaScript and JVM packages' do, and
stop it on every path; where `nats-server` is not on `PATH` they are left out with a line naming
the ways to install it. No CI image has one ([../BACKLOG.md](../BACKLOG.md) B-400), so in the CI
they are left out.

### 1.1 How the package is built

`c_src/weida_nats_nif.c` (one NIF per `weida_nats.h` function the package uses, or per value it
builds) and `c_src/glue.h` (what the shared C side needs of `libweida_nats`, and its client TLS
terms through the shared `tls.h`) are compiled with `crates/beam/shared/c_src` against the loader
stub `weida_nats_dyn.h`: the NIF links no weida library and opens `libweida_full` of
`weida_native_full` when that application is present at this version, else the `libweida_nats`
in its `priv/<platform>/`. `c_src/kinds.txt` lists the 15 handle kinds whose `_drop` and `_fd` the
shared tools generate the table of. Every call passes `timeout_ms = 0`. What a call hands out and
the package only reads (a message with its header block, the replies of a scatter-gather, the
server's INFO, a state, a refusal) is copied into Erlang terms in the same NIF call and dropped. A
value the package builds (the connection options with their credential form, the TLS terms, a
header block) is built by one NIF call from all of its fields, used by the call that needs it, and
dropped. Each value read out through an out-pointer is read in a statement after the call that
wrote it (gcc on x86-64 evaluates an argument list in an order of its own,
[mqtt-js.md](mqtt-js.md) §8).

## 2. Functions

| C ABI | Erlang (`weida_nats`) | Python | Verdict |
| --- | --- | --- | --- |
| `weida_nats_context` | `context_owned(N)` (0 is the library's `'Runtime'`, a negative `N` `'Configuration'`), `context_current/0` (always `'Runtime'`, naming the absent ambient reactor) | `worker_threads=`, `Connection.connect_current` | present; `weida_nats_surface_tests` "a reactor needs a worker thread", "the ambient reactor is absent", "a dropped context refuses a connect with Closed" |
| `weida_nats_connection_connect`, `_connect_tls` and the connect op | `connect(Host, Port, Options, Timeout)`, Python's `connect`: a context of its own of `worker_threads` threads (1 unless the options say otherwise); `connection_connect(Context, Host, Port, Options, Timeout)` on a context the caller holds; both `{ok, Connection}`, `_connect_tls` where the options carry `tls`. The op is started, awaited and dropped on every path, which aborts an unfinished connect | `await weida_nats.connect(host, port, worker_threads=1, tls=None, **options)`, `sync.connect` | present; every io test, `weida_nats_surface_tests` "a connect refuses what it cannot send before it starts", `weida_nats_connection_io_tests` "a connect to a closed port fails with a named kind" |
| the context shared | `connect_sharing(Other, Host, Port, Options, Timeout)`: a second connection on `Other`'s reactor (each connection keeps the context it runs on, below the top level of its attachment, so the reactor is released with the last connection that holds it); `'Closed'` once `Other` was dropped; `worker_threads` among its options is `'Configuration'` | `Connection.connect_sharing`, `sync.connect_sharing` | present; "a second connection can share the first one's reactor", `weida_nats_interop_io_tests` "a responder on one connection answers a requester on another" |
| `weida_nats_connection` getters | `connection_info/1` (`{ok, Info}`), `connection_state/1` (`{ok, State}`), `connection_refusals/1` (`{ok, Refusals}`), `connection_max_payload/1`, `connection_headers_supported/1`, `connection_is_lame_duck/1` | the same methods | present; "a publish reaches a subscription", "info is a snapshot of every field the server sent", "a later INFO carries the lame duck notice" |
| `weida_nats_connection_publish`, `_publish_with` and their op | `connection_publish(C, Subject, Payload, Timeout)`, `connection_publish_with(C, Subject, #{reply_to, headers, status, description, payload}, Timeout)`, each key optional | `publish`, `publish_with(subject, *, reply_to=, headers=, payload=)` | present; "headers cross in both directions", "a block's status and description reach the wire and come back", "a publish with a reply subject carries it", "a payload above max payload is refused before the wire", "empty bytes arrive as empty bytes", `weida_nats_interop_io_tests` "headers and a reply subject cross nats-server" |
| `weida_nats_connection_subscribe`, `_subscribe_with_queue_group` and their op | `connection_subscribe(C, Subject, Timeout)`, `connection_subscribe_with_queue_group(C, Subject, QueueGroup, Timeout)`, each `{ok, Subscription}` | the same | present; "the two wildcards reach the right subscription", "a queue group travels in the SUB line", `weida_nats_interop_io_tests` "a queue group gets one copy per publication from nats-server" |
| `weida_nats_connection_request` and its op | `connection_request(C, Subject, Payload, WindowMs, Timeout)`: the window mandatory; `{ok, Message}`, `'NoResponders'` or `'RequestTimeout'` (code `request_timeout`); `Timeout` the caller's wait, `infinity` to let the window decide | `request(subject, payload, timeout)` | present; "a request is answered", "a request answered by the server's own responder", "a request without a responder times out", "a 503 is NoResponders and not the timeout kind", "a request given up leaves the connection usable", "requests from processes of their own are each answered", `weida_nats_surface_tests` "a request has a window and no default for it" |
| `weida_nats_connection_request_many`, its op, `weida_nats_replies` | `connection_request_many(C, Subject, Payload, WindowMs, MaxReplies, Timeout)`: `{ok, [Message]}` in arrival order, which may be empty | `request_many(subject, payload, timeout, max_replies)` | present; "request many collects what arrived in the window", "request many collects the server's responders' replies", "an unbounded scatter-gather is a configuration error", `weida_nats_interop_io_tests` "request many collects every responder of nats-server" |
| `weida_nats_connection_flush`, `_close`, `_lame_duck_notice`, `_closed` and their ops | `connection_flush(C, Timeout)`, `connection_close(C, Timeout)` (idempotent), `connection_lame_duck_notice(C, Timeout)` (`{ok, true}` for the notice, `{ok, false}` when the connection ended first), `connection_closed(C, Timeout)` (`{ok, State}` it left to) | the same | present; "closing twice is not a failure", "a later INFO carries the lame duck notice", "the connection ends when the server goes away", "a failed connection keeps the reason in its state", "closing a connection ends its pending waits, and a dropped one is Closed", `weida_nats_interop_io_tests` "the connection ends when nats-server goes away" |
| `weida_nats_subscription` | `subscription_next(S, Timeout)` (`{ok, Message}`, `eof` once ended), `subscription_unsubscribe(S, Timeout)`, `subscription_unsubscribe_after(S, MaxMsgs, Timeout)`, `subscription_sid/1`, `subscription_subject/1`, `subscription_queue_group/1` (`undefined` for none), `subscription_dropped/1`, `subscription_refusal/1` (`{ok, Refusal}` or `none`); `subscription_deliver(S, To)` and `subscription_stop(Pump)`; `drop/1` unsubscribes | `Subscription` | present; "a subscription ends with eof after its unsubscribe", "unsubscribe after one ends the subscription", "an unsubscribe does not wait behind a pending receive", "messages arrive as messages, and a stop loses none", `weida_nats_refusals_io_tests` "a full queue drops a copy and counts it", "a refusal that ends a subscription is on the subscription" |
| `weida_nats_refusals`, `weida_nats_refusal` | `refusals_next(R, Timeout)` (`{ok, Refusal}`, `eof` once the connection ended), `refusals_lost/1`, `refusals_deliver(R, To)`, `refusals_stop(Pump)`; a refusal is `#{kind := permission_violation \| invalid_subject \| subscription_limit \| unknown, subject, reason}` | `Refusals`, `Refusal`, `RefusalKind` | present; `weida_nats_refusals_io_tests` (all nine), `weida_nats_values_tests` "every refusal kind of the header has an atom" |
| `weida_nats_message`, `weida_nats_header_block` | a map: `subject` (octets), `sid`, `reply_to` (`undefined` for none), `payload`, `headers` (`[{Name, Value}]` in order, `undefined` without a block), `status` and `description` (`undefined` for none), `is_no_responders` | `Message` | present; "a publish reaches a subscription", "headers cross in both directions", "a subject that is not UTF-8 reads back unchanged" |
| `weida_nats_info` | a map of the fifteen INFO fields, `port` `undefined` where absent, `connect_urls` a list | `RemoteInfo` | present; "info is a snapshot of every field the server sent", `weida_nats_interop_io_tests` "the round trip against nats-server" |
| `weida_nats_state` | `#{name := connected \| closed \| failed, why, is_usable}` | `State` | present; "a failed connection keeps the reason in its state" |
| `weida_nats_connection_options` | the options map (§6); `connection_options_validate(Options) -> ok \| {error, _}` builds and validates it as a connect does, and builds its TLS terms; `connection_options_credentials_kind(Options)` the credential form the library holds (`none`, `token`, `user_password`, `jwt`, `nkey`) | `**options` | present; `weida_nats_options_tests` (all eighteen) |
| `weida_nats_headers` | the `headers`, `status` and `description` of `connection_publish_with/4`: a list of `{Name, Value}` (which can repeat a name) or a map (sent in its key order) | a mapping or a list of pairs | present; `weida_nats_values_tests` "a list of pairs can repeat a name and keeps its order", "a map is sent in its key order", "a block is built from the pairs, its status and description" |
| `weida_nats_tls_client` | a map under `tls`: `ca` (PEM, `{cacertfile, Path}`, `{cacerts, [Der]}` or a list of them, in order), `identity` (`{ChainPem, KeyPem}` or ssl's `#{cert => Der \| [Der], key => {Type, Der}}`), `server_name`, `verify` (`weida_core_tls`, the shared C builder) | `TlsConfig(ca, identity=, server_name=, verify=)` | present; `weida_nats_tls_io_tests` (all fourteen), `weida_nats_values_tests` "anchors that are not PEM certificates are refused where the options are checked", "a server name that is neither a DNS name nor an address is refused", "verifying with no anchor is refused by the connect, not here" |
| `weida_nats_nonce_queue`, `weida_nats_nonce_request` | the signer processes of the `signer` (with `jwt`) and `nkey_signer` options (§5); a request is a handle: `nonce_request_nonce/1`, `nonce_request_answer(Req, Signature)`, `nonce_request_answer(Req, Signature, PublicKey)`, `nonce_request_refuse/1` | `signer=`, `nkey_signer=` | present; `weida_nats_credentials_io_tests` (all fifteen), `weida_nats_surface_tests` "a signer is another process, given by pid or registered name" |
| `weida_nats_subject_matches`, `_check_publish_subject`, `_check_subscribe_subject`, `_check_queue_group` | `subject_matches/2`, `check_publish_subject/1`, `check_subscribe_subject/1`, `check_queue_group/1` (`ok` or the `'InvalidSubject'` failure with the rule as `condition`) | `matches`, the three checks | present; `weida_nats_values_tests` "matches follows the server's rule" and the three subject tests, `weida_nats_errors_tests` "a refused subject carries the rule it broke" |
| `weida_nats_version`, `weida_nats_strerror` | `version/0`, `library_path/0`, `strerror(Code)` (an R9 atom or an integer of either sign) | `version()`, `library_path()` | present; `weida_nats_load_tests`, `weida_nats_errors_tests` "every status code is an atom carrying its R9 description", `smoke.exs` |
| the constants (R7) | `constants/0` (every `WEIDA_NATS_*` of the header by name), `constant(Name)` (with or without the prefix; `badarg` for another), `inbox_prefix/0`, and `include/weida_nats.hrl` with Python's `NO_RESPONDERS`, `DEFAULT_PORT` and `INBOX_PREFIX` as macros | the three | present; `weida_nats_values_tests` "the constants are the header's" |
| the `_fd` functions, `weida_nats_poll` | not exposed: the NIF hands the descriptor to the VM's own poller (§4) | `fileno()` | refused: a process waits in `receive`, not on a descriptor |
| the ops (`*_op`) | not exposed: a function starts its op, waits, and drops it when the wait ends | `Op`, internal | refused: an op is the C caller's way to wait |

A handle is an opaque term. `drop/1` releases one of any kind at once; a dropped handle answers
every call with `#{kind := 'Closed', code := closed}` without calling C, and its pending waits, in
any process, end with it. A wait of a connection function is a wait on its operation, a handle of
its own that holds the connection in the library until it finishes (R3b), as the Python package's
`Op`: dropping the connection does not end it (§4). A handle that is never dropped is released
when the garbage collector frees its last term. A subscription keeps its connection in the
library, so a subscription whose connection term is gone still receives (Python's parent link).
Present; "closing a connection ends its pending waits, and a dropped one is Closed", "a wait
that began before the connection was dropped runs to its own end, as Python's", "a subscription
outlives the caller's connection term".

## 3. Errors

A failure is `{error, Map}`, the map carrying:

- `kind`: what failed, **the name of the Python package's exception class for it** as an atom:
  each of the library's 25 codes the CamelCase of its constant's name (`'Io'`, `'Runtime'`,
  `'Decode'`, `'Encode'`, `'Protocol'`, `'Server'`, `'AuthenticationRequired'`,
  `'NonceMissing'`, `'Signature'`, `'TlsRequired'`, `'TlsUnsupported'`, `'Tls'`,
  `'PayloadTooLarge'`, `'ControlLineTooLong'`, `'HeadersUnsupported'`, `'NoResponders'`,
  `'RequestTimeout'`, `'StaleConnection'`, `'HandshakeTimeout'`, `'WriteTimeout'`,
  `'ConnectionGone'`, `'TooManySubscriptions'`, `'TooManyPendingRequests'`, `'InvalidSubject'`,
  `'Configuration'`), the ABI's `EAGAIN` `'RequestTimeout'` (the caller's own wait giving up, what
  Python's blocking `next_msg` has always raised), `EINTR` `'Interrupted'`, `EINVAL`
  `'InvalidArgument'`, `ECLOSED` `'Closed'`, `EPANIC` `'Panic'`; `'NatsError'` for a code this
  package does not know;
- `code`: the R9 code as a snake_case atom (`io` to `configuration`, then `again`, `intr`,
  `inval`, `closed`, `panic`), an integer for a code this package does not know;
- `message`: the library's text (Python's `cause`);
- each only where the library recorded it: `condition`, the rule or step that failed (a subject's
  broken rule, the server's `-ERR` sentence, the handshake step that was waiting); `max`, the
  bound that was exceeded; `os_code`, the OS error of an `'Io'` failure (Python's `os_errno`);
  and `cause`, the exit reason of a signer process that ended (Python's `__cause__`, §5).

The NIF reads the thread-local record in the same call that failed. The classification is
Python's `_errors.class_of`, implemented once in `weida_nats`. Present;
`weida_nats_errors_tests` (all fourteen), among them "the family is the library's error enum and
the ABI codes", "a library constant is the kind of its name" (each constant's atom is the NIF's,
the check Python makes at import), "the two failures of request reply are distinct kinds", "the
ABI codes record nothing and are not confused with an earlier failure".

**What the package refuses itself**, where the value is given, as Python does: a value this client
will not send (an unknown option, naming every real one; a number outside its range: a negative
duration, window or timeout, a count beyond its C type, a queue above 2^61 - 1, a port above
65535; two credential forms, a user without a password, a signer without a JWT) is the
`'Configuration'` failure naming it, returned before anything starts; a term of the wrong type (a
string for a number, a float for milliseconds, a NUL in a string, a non-process signer) is an
error of class `error`, `badarg` (Python's `TypeError` and `ValueError`). Octets that are not
UTF-8 in a subject reach C, whose refusal is `'InvalidArgument'`. Present;
`weida_nats_options_tests`, `weida_nats_surface_tests` "every function that waits takes a
trailing timeout", `weida_nats_errors_tests` "a caller's mistake is badarg, an ABI refusal
InvalidArgument", `weida_nats_connection_io_tests` "a subject this client will not send is
refused", "a bad window or timeout is a configuration error".

## 4. Waiting

| Behaviour | Verdict |
| --- | --- |
| No NIF call blocks a scheduler and none is dirty: every C call passes `timeout_ms = 0`, and the calling process waits in `receive` for the handle's descriptor through the VM's poller (`weida_core`, [weida-beam.md](weida-beam.md) §4) | present by construction; every io test past its first `again` |
| Every waiting function takes a trailing `Timeout` (milliseconds or `infinity`); a passed timeout drops the operation and returns `'RequestTimeout'` with code `again`; a request is withdrawn | present; `weida_nats_surface_tests` "every function that waits takes a trailing timeout", "a request given up leaves the connection usable" |
| A request's window and the caller's wait are two numbers: `connection_request/5` takes `WindowMs` (the request's, with no default) and `Timeout` (the wait's), so the window's `'RequestTimeout'` (code `request_timeout`) and the wait's (code `again`) stay apart | present; "a request without a responder times out", "a request has a window and no default for it" |
| A timeout of 0 tries once and does not wait: Python's `try_next` | present; "a timeout of zero tries once and does not wait" |
| A receive that times out, or whose process is killed while it waits, loses nothing: the take stays in the library, and a message taken in the instant the caller left goes back to the subscription for the next receive | present; "a receive that times out loses nothing", "a message taken as a receive gave up is not lost", "a receive whose process was killed leaves the subscription usable" |
| Messages and refusals as messages (`subscription_deliver/2`, `refusals_deliver/2`), Python's `async for`: stopping leaves the stream usable and loses nothing; a dead receiving process ends the pump; the end is the message `eof` | present; "messages arrive as messages, and a stop loses none", `weida_nats_refusals_io_tests` "refusals arrive as messages", `weida_nats_interop_io_tests` "messages of nats-server arrive as messages" |
| An unsubscribe does not wait behind a receive in another process: the receive ends with `eof` | present; "an unsubscribe does not wait behind a pending receive" |
| The same calls from any process, concurrently | present; "requests from processes of their own are each answered" |
| A wait of a connection function is on its operation, which holds the connection until it finishes (R3b), as the Python package's `Op` beside `Connection._ptr`: closing the connection ends such a wait (a lame duck notice answers `{ok, false}`), dropping the connection term does not (a notice that arrives later is still `{ok, true}`). The JavaScript and JVM packages differ: their `op` registers each wait on the connection object, whose drop rejects it with `Closed`; doing the same here needs a link from a handle to the operations started on it in the shared waiting code (`crates/beam/shared/c_src/waiting.c`), which no BEAM application has | present as Python's; "closing a connection ends its pending waits, and a dropped one is Closed", "a wait that began before the connection was dropped runs to its own end, as Python's" |

## 5. Signers

| Behaviour | Verdict |
| --- | --- |
| A signer is a process, given by pid or registered name (resolved at the connect; the caller itself, an unregistered name or any other term is `badarg`). A connect whose credentials sign (`nkey_signer`, or `jwt` with `signer`) makes the nonce queue (bound 30 s, Python's `BOUND_MS`), and a guard process (`weida_core:serve/6`) serves it **while the connect is awaited**: the request is the message `{weida_nats_nonce, Queue, {ok, Request}}` to the signer, answered with `nonce_request_answer/2,3` or `nonce_request_refuse/1`, from any process | present; `weida_nats_credentials_io_tests` "an nkey signer gets the nonce unchanged and answers a pair", "a jwt signer answers a bare signature", "a registered signer is found by its name", "a signer may wait for an answer another process computes", "a signer may hand the request to another process" |
| The nonce arrives as the octets INFO carried, unchanged; the answer is the base64url signature, and for an NKey also the public key the server verifies against | present; the same tests (the CONNECT line's `sig`, `nkey` and `jwt` asserted on the scripted server) |
| A refused request, an NKey answer without a public key, and a signer that exits fail the connect with `'Signature'`; a signer that exits (an exception in it, a `badarg` of an answer of the wrong shape, a kill) is the failure's `cause`, its exit reason (Python's `__cause__`): the guard notes it on the queue before it refuses | present; "a refused nonce fails the connect with Signature", "a signer that exits fails the connect with its exit reason as the cause", "a signer killed while it holds the request is the cause the same way", "an answer of the wrong shape fails the connect, its badarg the cause", "an nkey answer without a public key fails the connect" |
| The queue belongs to the connect op (an attachment of it), so it ends with the connect on every path (success, failure, timeout, a dead caller): the signer then receives `{weida_nats_nonce, Queue, {error, #{kind := 'Closed'}}}` | present; "a signer learns the end of its queue once the connect finished", "a nonce queue answers again with nothing waiting and closed once dropped" |

## 6. Options

The options are a map; `undefined` values are left out (Python's `None`). Durations are whole
milliseconds (`_ms`). A key the package does not know is `'Configuration'` naming every real one,
as Python's unknown keyword; a value out of its range `'Configuration'` naming it; one of the wrong
type `badarg`. The defaults are the library's (`ConnectionOptions::new`, the
`WEIDA_NATS_DEFAULT_*` constants), not written in the package, and the library's own validation
runs before anything is dialled.

| Python keyword | Erlang key | Verdict |
| --- | --- | --- |
| `name`, `verbose`, `pedantic`, `headers`, `no_responders`, `echo`, `require_tls`, `tls_server_name`, `inbox_prefix` | the same; the flags `true` or `false` (`echo` left out sends nothing, Python's `echo=None`) | present; "there are 32 options, every one taken with a valid value", "no_responders needs headers", "a flag is a boolean, and undefined is no option", `weida_nats_connection_io_tests` "a connection option reaches the CONNECT line, and an unset echo sends nothing", `weida_nats_tls_io_tests` "the options' server name is the name when the terms have none" |
| `ping_interval`, `handshake_timeout`, `write_timeout` (seconds) | `ping_interval_ms`, `handshake_timeout_ms`, `write_timeout_ms` | present; "a duration is whole milliseconds, a negative one a configuration error" |
| `max_pings_out`, `max_subscriptions`, `max_pending_requests`, `subscription_queue`, `max_queued_bytes`, `outgoing_queue`, `refusal_queue`, `max_connect_urls`, `max_header_entries`, `max_control_line`, `max_inbound_control_line`, `max_info_line`, `max_inbound_payload`, `max_resolved_addresses` | the same, each held to its C type (`max_pings_out`, `max_connect_urls`, `max_header_entries` a `uint32_t`; `subscription_queue`, `outgoing_queue` at most 2^61 - 1) | present; "an integer is held to its C type", "an unbounded queue is a configuration error", "the library's validation has the last word", `weida_nats_refusals_io_tests` "a reader that falls behind counts what it lost", "a full queue drops a copy and counts it" |
| `token`, `user` and `password`, `jwt` with `signer`, `nkey_signer` | the same; one form, a user with its password, a signer with a JWT, else `'Configuration'`; a signer is a process | present; "a token", "a user and a password", "a jwt without a signer signs nothing, with one signs the nonce", "an nkey always signs", "two forms are a contradiction, not an order of options", "a user without a password is refused, and the other way round", "a signer without a jwt is refused", "a signer is a process", `weida_nats_credentials_io_tests` |
| `tls`, `worker_threads` | `tls` (a map, §2), `worker_threads` (`connect/4` only: `connection_connect/5` and `connect_sharing/5` run on a reactor that exists) | present; "tls and worker_threads are options of a connect besides the 32" |

32 options, as Python's 32 keywords, plus `tls` and `worker_threads`; "there are 32 options, every
one taken with a valid value" holds the refusal's list of names to them.

## 7. Deliberate differences from the Python package

| Python | Erlang | Why |
| --- | --- | --- |
| two modules: `weida_nats` (asyncio) and `weida_nats.sync` | one module; every waiting function blocks its calling process with a trailing timeout, and concurrency is processes | a waiting process is the BEAM's future, as in [mqtt-beam.md](mqtt-beam.md); Python's sync tests are the io tests, the asyncio ones run from processes of their own |
| no context object: `connect` makes a reactor, `connect_sharing` reuses another's | `connect/4` and `connect_sharing/5` as Python's, and the C ABI's `context_owned/1` and `connection_connect/5` beside them | one function per C function; the explicit context is what `connect_sharing` reads off a connection |
| `request(subject, payload, timeout)`: the window is the only number | `connection_request(C, Subject, Payload, WindowMs, Timeout)`: the window and the trailing wait | every waiting function of the BEAM applications takes a trailing timeout; `infinity` lets the window decide, and the two outcomes keep their codes (`request_timeout`, `again`) |
| 29 exception classes | one failure map with `kind` (§3) | `{error, _}` is the Erlang idiom; `except NoResponders` is a match on `#{kind := 'NoResponders'}` |
| a refusal of the subject helpers raised as `ValueError(cause)` | the failure map (`'InvalidSubject'`, `condition` the rule) | it keeps the code and the rule, as the JVM and JavaScript packages do |
| keyword arguments, `TlsConfig`, value classes | maps, checked at the call that uses them | the Erlang idiom for many optional fields; `TlsConfig` is the map under `tls` |
| durations in seconds (floats) | whole milliseconds (`_ms`), integers | no float rounding; a negative one is `'Configuration'` as in Python, a float `badarg` |
| `next_msg(timeout)` returns `None` at the end; `try_next()` returns `None` for nothing queued | `subscription_next/2` returns `eof` at the end; a timeout of 0 is the try, and nothing queued is `'RequestTimeout'` with code `again` | an end of stream is a value in Erlang (`file:read/2`), and one function with a timeout is the try and the wait; "a timeout of zero tries once and does not wait" |
| `try_next` raises `BlockingIOError` while another coroutine reads | no such state: any number of processes may wait on one subscription, served in the order they waited, and a try takes what is queued | the waits are processes, not one coroutine holding a stream |
| a signer is a callable (a coroutine function on the asyncio surface), its exception the connect's `__cause__` | a process receiving the request as a message, its exit reason the failure's `cause` | a callback inside the NIF's wait would run on a scheduler; a message lets the signer be any process, block or delegate, as mqtt's authenticator |
| `Message.subject` bytes and `subject_str` text | `subject` a binary of the octets | a binary is both; `unicode:characters_to_binary/1` tells whether it is UTF-8 |
| `headers` a mapping or a list of pairs, a mapping sent in its insertion order | a list of pairs, or a map sent in its key order | Erlang maps have no insertion order; the list is the spelling that keeps order and repeats |
| `State.name` a string, `RefusalKind` an `IntEnum` | atoms | the Erlang idiom for a closed set |
| `async for` over messages and refusals | `subscription_deliver/2`, `refusals_deliver/2` and their stops, or a loop over `subscription_next/2` | messages are a process's stream |
| an exception survives `pickle` | a failure map is a term | any term survives `term_to_binary/1`; nothing to promise |
| the GIL released while a sync call blocks, the Proactor fallback (`test_proactor.py`) | — | no counterpart: no call waits inside C, and the VM's poller watches every descriptor; of its four cases, the two about what a cancelled wait leaves behind are ported ("a receive that times out loses nothing", "a request given up leaves the connection usable") |

What the package adds over Python, each from the C ABI: `context_owned/1` and
`connection_connect/5`, `connection_options_validate/1`, `connection_options_credentials_kind/1`,
the header block's `status` and `description` both ways, `strerror/1`, `constants/0`,
`constant/1`, and the `code` of a failure.

## 8. Packaging

| Row | Verdict |
| --- | --- |
| One OTP application `weida_nats` over `weida_core`, by the application contract of `crates/beam/shared/README.md`: `c_src/build.sh` builds `priv/<platform>/weida_nats_nif.so` against `$WEIDA_LIB_DIR` and copies `libweida_nats` beside it; without `WEIDA_LIB_DIR` it takes the prebuilt `priv/` | present; `crates/beam/shared/check.sh` and the `beam-linux-*` jobs, which name no application |
| The NIF links no weida library and refuses a C library of another version | present; the build checks the NIF's `NEEDED` entries or load commands, `weida_nats_load_tests` "the library is of this application's version" |
| The loader rule: `libweida_full` of `weida_native_full` at exactly this version, else its own `libweida_nats`; `library_path/0` says which | present; `weida_nats_load_tests` "this node follows the loader rule", the combination |
| weida_nats, weida and weida_native_full in one node open `libweida_full` once and share its instance | present; `combination/weida_nats_combination.erl` under `crates/beam/shared/combine.sh`: both report weida_native_full's `library_path()`, weida's in-process round trip runs while a NATS connect waits on its descriptor (the scripted server sends its INFO only after it), a second consumer of the same path reads the error record a failing `check_publish_subject/1` left on the same scheduler thread, and the node maps exactly one weida library |
| The package runs alone with no Rust toolchain | present; `crates/beam/shared/package.sh` compiles the staged package in a fresh directory and runs `smoke.exs` there: the version, the subject helpers, the refusals, the options and a context, and with `full` a connect to a closed port that fails as `'Io'` and a round trip against a scripted server (a subscription, a publish with a header block, a request answered, the 503 of a request nobody answers) |
| The version is the workspace version, computed at compile time | present; `smoke.exs` checks `WEIDA_WORKSPACE_VERSION` |
| Elixir calls `:weida_nats` directly; no Elixir module | present; `smoke.exs` |
| Hex: `weida_nats` at the workspace version with the natives of linux-amd64 and linux-arm64, `weida_core` required and `weida_native_full` optional at exactly it, MIT and Apache-2.0 | present as the `publish-hex` dry run (`crates/beam/shared/README.md`, "Publishing") |
| macOS | present on arm64 by hand: both tiers (with nats-server 2.15.3), the smoke, the package and the combination on darwin-arm64; no job builds them there |
| Windows | absent: no Windows BEAM job, and the NIF selects POSIX descriptors |

## 9. What is not mapped

| C ABI | Verdict |
| --- | --- |
| `weida_nats_connection_options_set_credentials_none` | absent: no credentials is the options' default, and one map carries one form |
| `weida_nats_header_block_find` | absent: a search of the `headers` list |
| `weida_nats_headers_len` | present in the NIF for `weida_nats_values_tests` "a block is built from the pairs, its status and description"; not part of the API, as in the JVM package |
| `weida_nats_nonce_queue_*`, `weida_nats_nonce_queue_set_bound_ms` | absent as functions: the queue is internal to the connect and its guard (§5); the bound is 30 s, given when the queue is made, as Python's; the connect is bounded by `handshake_timeout_ms` first |
| `weida_nats_replies_*` | present inside `connection_request_many/6`, copied out and dropped |
| `weida_nats_info_*`, `weida_nats_state_*`, `weida_nats_refusal_*`, `weida_nats_message_*` getters | present as the copied-out maps |

## 10. Sources

`crates/beam/weida_nats/`: `c_src/` (`weida_nats_nif.c`, `glue.h`, `kinds.txt`, `build.sh`),
`src/` (`weida_nats.erl`, `weida_nats_nif.erl`, `weida_nats.app.src`), `include/weida_nats.hrl`,
`rebar.config`, `develop.sh`, `smoke.exs`, `test/`, `combination/`; `crates/beam/weida_core/`
(`weida_core:serve/6`, `weida_core_tls`), `crates/beam/shared/` (its README.md is the
application contract; `c_src/tls.h`); `crates/nats/weida-nats-c/include/weida_nats.h` and
`weida_nats_dyn.h`; [nats-c.md](nats-c.md), [../c/nats.md](../c/nats.md), [nats-py.md](nats-py.md),
[nats-jvm.md](nats-jvm.md), [nats-js.md](nats-js.md), [mqtt-beam.md](mqtt-beam.md),
[weida-beam.md](weida-beam.md), [nats.md](nats.md).
