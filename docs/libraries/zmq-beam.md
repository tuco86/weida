# ZeroMQ for Erlang and Elixir (`crates/beam/weida_zmq`, against the C ABI `libweida_zmq` and the Python package `weida_zmq`) — feature parity

## 1. What a row means

The package is one OTP application, `weida_zmq`, built with rebar3: a NIF written in C against
`weida_zmq.h` (`c_src/weida_zmq_nif.c`) and the module `weida_zmq` on top, which Elixir calls as
`:weida_zmq`: the ZeroMQ implementation of `crates/zmq/weida-zmq` over its C ABI `libweida_zmq`
([zmq-c.md](zmq-c.md), [../c/zmq.md](../c/zmq.md)). It has two references, and every row is read
against both:

- the **C ABI**: every function family of `weida_zmq.h` is mapped here or has a row in §10 saying
  why not. As in [weida-beam.md](weida-beam.md), the API is one function per C function (one per
  family where the header repeats a function for each of the eleven socket types and ten halves),
  named like it without the `weida_zmq_` prefix, with a trailing timeout on every waiting
  function;
- the **Python package** `weida_zmq` ([zmq-py.md](zmq-py.md)), which is the API reference: its
  classes, methods and options are here in Erlang idiom (`{ok, _} | {error, Map}`, maps for
  options and values, binaries for frames and keys, processes and messages for what Python does
  with tasks and iterators), and every deliberate difference is a row of §8.

The protocol-level parity against libzmq itself is [zmq.md](zmq.md) and is not repeated. The JVM
and JavaScript packages ([zmq-jvm.md](zmq-jvm.md), [zmq-js.md](zmq-js.md)) made the same choices
where Erlang has the same reasons. Verdicts are **present** (with the test), **refused** (with the
reason) or **absent** (with the reason); there is no "partial".

The machinery every BEAM application shares (waiting, handles, attachments, the loader rule, the
application contract) is `weida_core` and [crates/beam/shared](../../crates/beam/shared/README.md);
[weida-beam.md](weida-beam.md) §2 to §5 describe it and hold here unless a row below says
otherwise.

The tests are EUnit modules in `test/`: 54 unit tests (`weida_zmq_load_tests`,
`weida_zmq_errors_tests`, `weida_zmq_identity_tests`, `weida_zmq_options_tests`,
`weida_zmq_surface_tests`, `weida_zmq_values_tests`, `weida_zmq_zap_tests`: no socket binds or
connects) and 111 integration tests (`*_io_tests`: `weida_zmq_messages_io_tests`,
`weida_zmq_sockets_io_tests`, `weida_zmq_waits_io_tests`, `weida_zmq_split_io_tests`,
`weida_zmq_monitor_io_tests`, `weida_zmq_security_io_tests` over `inproc://`, `ipc://` and
loopback `tcp://`; `weida_zmq_interop_io_tests`, 37 against libzmq through pyzmq). No test has a
time limit and none asserts a wall-clock bound: a parked call is asserted as waiting in its
`receive`, never as done within a time. `smoke.exs` runs from Elixir,
`combination/weida_zmq_combination.erl` in the combination of every application (§9).

**Which libzmq.** pyzmq in a Python subprocess (`test/weida_zmq_pyzmq.erl`, the JVM package's
line protocol): the one `WEIDA_ZMQ_PYTHON` names, else `uv run --offline --no-project --with pyzmq
python`, which answers only from uv's cache. Where neither imports zmq the interop tests are left
out, printing the command that puts pyzmq in the cache; the CURVE ones also where libzmq has no
CURVE. Measured against pyzmq 27.3.0 over libzmq 4.3.5.

### 1.1 How the package is built

`c_src/weida_zmq_nif.c` and `c_src/glue.h` (what the shared C side needs of `libweida_zmq`) are
compiled with `crates/beam/shared/c_src` against the loader stub `weida_zmq_dyn.h`: the NIF links
no weida library and opens `libweida_full` of `weida_native_full` when that application is present
at this version, else the `libweida_zmq` in its `priv/<platform>/`. `c_src/kinds.txt` lists the 46
handle kinds (the context and its shutdown op, the monitor and its serving op, the device op, the
eleven sockets, their bind and send ops, the ten halves) whose `_drop` and `_fd` the shared tools
generate the table of. The header's per-type functions are reached through one NIF each, which
switches on the handle's kind (X-macro tables): a kind that has no such function is `badarg`
before C is called. Every call passes `timeout_ms = 0`. What a call hands out and the package only
reads (a message, a peer snapshot, a routing table, an event, the counters) is copied into Erlang
terms in the same NIF call and dropped. Each value read out through an out-pointer is read in a
statement after the call that wrote it ([mqtt-js.md](mqtt-js.md) §8).

## 2. Functions

| C ABI | Erlang (`weida_zmq`) | Python | Verdict |
| --- | --- | --- | --- |
| `weida_zmq_context_owned`, `_context_config_*` | `context_new/0`, `context_owned(#{max_sockets, worker_threads, close_budget_ms, 'ZMQ_MAX_SOCKETS', 'ZMQ_LINGER'})`: the configuration is built, used and dropped in one NIF call | `Context(max_sockets=, worker_threads=, close_budget=)` | present; `weida_zmq_surface_tests` "the socket ceiling is the context's", "a refused option is refused where it is configured", `weida_zmq_sockets_io_tests` "the context has the three constructors" |
| `weida_zmq_context_current` | `context_current/0`: always `'EMTHREAD'`, an Erlang node has no ambient reactor | `Context.current()` | present; "current and sharing are the constructors the abi has" |
| `weida_zmq_context_clone` and a context of its own on a shared reactor | `context_sharing(Context, Options)`: its own ceiling and `inproc://` namespace | `Context.sharing(...)` | present; "the context has the three constructors" |
| the context getters | `context_max_sockets/1`, `context_worker_threads/1`, `context_close_budget_ms/1`, `context_socket_count/1`, `context_is_terminated/1` | properties | present; "a context may shut down twice and stays readable" |
| `weida_zmq_context_shutdown` and its op | `context_shutdown(Context, Timeout) -> {ok, Outstanding}`, on a clone each time, so a context shuts down twice and stays readable | `Context.shutdown()` | present; "a context may shut down twice and stays readable" (unit and io) |
| `weida_zmq_<type>_socket_new` (eleven types) | `socket_new(Context, Type[, Options])`, `Type` one of `req`, `rep`, `dealer`, `router`, `pub`, `sub`, `xpub`, `xsub`, `push`, `pull`, `pair`; `socket_type/1` | `ReqSocket(context, options)` and ten more | present; "a socket type has what its pattern has", "a socket says what it is" |
| `_bind` and its op, `_connect`, `_unbind`, `_disconnect`, `_last_endpoint`, `_peer_count` | `bind/3` (`{ok, Bound}`, the port the kernel chose), `connect/3`, `unbind/3`, `disconnect/3` (`{ok, #{outgoing, incoming}}`), `last_endpoint/2` (`undefined` before a bind or connect), `peer_count/2` | the same methods | present; `weida_zmq_sockets_io_tests` "every socket type binds, connects and disconnects", "a bound tcp endpoint reports the port the kernel chose", "an ipc endpoint is a path that exists" |
| `_connections` | `peers/2`: maps of `connected`, `announced`, `routing_id`, `user_id`, `credentials` (`{Uid, Gid, Pid}` of a local `ipc://` peer), `endpoint` | `Socket.peers()` | present; "a peer snapshot says what the handshake and the kernel say" |
| `_recv`, `_recv_forwarded` | `recv/2`, `recv_nowait/1` (`ZMQ_DONTWAIT`), `recv_forwarded/2` (XPUB's subscription messages as a device reads them) | `recv()`, `recv_nowait()` | present; `weida_zmq_messages_io_tests` (all fifteen) |
| `_send`, `_try_send`, `_publish` and the send ops | `send/3`: `ok` for the types that wait for room, `{ok, queued \| dropped}` for REP and ROUTER, `{ok, #{delivered, dropped, unmatched}}` for the publishers; `send_nowait/2` | `send()`, `send_nowait()` | present; "each send answers as its shape does where there is no peer", "pub sub with prefix matching", "a timeout on a send that has no room is eagain" |
| `_subscribe`, `_unsubscribe`, `_subscriptions`, `_subscriber_count`, `_anybody_wants`, `_refuse` | the same names, `/3` and `/2` | the same | present; "a subscription set as an option is applied at construction", "xpub publishes while subscriptions arrive" |
| `_peers` (ROUTER's table), `_awaiting_reply`, `_owes_reply`, `_has_peer` | `routing_keys/2` (`#{key, generated}`), `awaiting_reply/2`, `owes_reply/2`, `has_peer/2` | the same | present; "a req, a rep and a pair say where their pattern stands", "a peer snapshot says what the handshake and the kernel say" |
| `_split` (DEALER, ROUTER, PAIR, XPUB, XSUB) and the ten halves | `split(Socket, Timeout) -> {ok, {Send, Recv}}`; the halves are sockets of the types `dealer_send`, `dealer_recv`, `router_send`, `router_recv`, `pair_send`, `pair_recv`, `xpub_publish`, `xpub_recv`, `xsub_send`, `xsub_recv` | `Socket.split()` | present; `weida_zmq_split_io_tests` (all eight), "a half has the operations of its direction only" |
| `_close` | `close/1`: never waits; what waits on the socket ends with `'ENOTSOCK'` | `close()` | present; "close ends a receive parked on the socket with enotsock", "close ends a send that has no room with enotsock"; §8 |
| `_socket_monitor`, `weida_zmq_monitor_*`, `weida_zmq_monitor_event_*` | `monitor(Socket[, Events], Timeout)`, `monitor_recv/2` (`{ok, Event}` or `eof`), `monitor_recv_nowait/1`, `monitor_resubscribe/1`, `monitor_deliver(Monitor, Pid)` and `monitor_stop/1` (`{weida_zmq_monitor, Monitor, Result}` messages), `monitor_serve_pair/3` (libzmq's two-frame form on a PAIR), `monitor_event_decode/1`; an event is `#{id, name, endpoint, reason, value}`, `name` the lower-case atom of `ZMQ_EVENT_*` | `Socket.monitor()`, `async for`, `serve_pair`, `MonitorEvent.decode` | present; `weida_zmq_monitor_io_tests` "the monitor gives typed events", "the monitor ends with eof when its socket is gone", "a second receiver of the same stream sees what follows", "the events arrive as messages to a process", "the same events arrive over the inproc pair form" |
| `weida_zmq_proxy`, `_proxy_steerable`, the `_as_device` ends and the device op, `weida_zmq_proxy_statistics_*` | `proxy(Frontend, Backend[, Capture], Timeout)`, `proxy_steerable(Frontend, Backend, Control[, Capture], Timeout)` -> `{ok, Statistics}`; `steer_command/1`; `proxy_statistics_decode/1` | `proxy()`, `proxy_steerable()`, `ProxyStatistics` | present; "an xsub xpub proxy with a capture socket", "a steerable proxy pauses, resumes, reports and terminates", "a streamer device forwards and a plain call waits for it", "a device given up on gives its sockets back", "closing the end a device reads ends it with enotsock", "closing the end a device only writes to ends it with enotsock", "req and rep are not device ends" |
| `weida_zmq_curve_*` | `curve_keypair/0` (`{ok, {Public, Secret}}`), `curve_public_key_parse/1`, `curve_public_key_to_z85/1`, `curve_secret_key_parse/1`, `curve_secret_key_to_z85/1`, `curve_secret_key_public_key/1`: keys are 32-octet binaries | `curve_keypair()`, `CurveKey` | present; `weida_zmq_identity_tests`, `weida_zmq_security_io_tests` "curve authenticates both ends and zap sees the client's key" |
| `weida_zmq_zap_request_*`, `weida_zmq_zap_reply_*` | `zap_request_decode/1`, `zap_reply_allowed/2,3`, `zap_reply_refused/3`, `zap_reply_decode/1`, `zap_endpoint/0` | — (Python's handlers read the frames) | present, an addition from the C ABI (as the JVM's and JavaScript's); `weida_zmq_zap_tests` (all four), "a handler that has the library read and write zap authorizes by credentials" |
| the option table (`weida_zmq_option_*`, 98 rows) | `options/0`, `option/1`; options as a map (§6) | `SocketOptions` | present; `weida_zmq_options_tests` (all ten) |
| `weida_zmq_version`, `_strerror`, `_last_error_*` | `version/0`, `library_path/0`, `strerror/1`; the error record is read in the NIF call that failed (§3) | `version()`, `library_path()` | present; `weida_zmq_load_tests`, `weida_zmq_errors_tests` |
| the constants (R7) | `constants/0` (107), `constant(Name)` (with or without the `WEIDA_ZMQ_` prefix), `include/weida_zmq.hrl` with Python's `DEFAULT_*`, `ZAP_ENDPOINT`, `CONTROL_*` and `EVENTS_ALL` | the same names | present; `weida_zmq_values_tests` "the constants are the header's", "the named constants are the library's" |
| the `_fd` functions | not exposed: the NIF hands the descriptor to the VM's own poller | `fileno()` | refused: a process waits in `receive`, not on a descriptor |
| the ops (`*_op`) | not exposed: a function starts its op, waits, and drops it when the wait ends | internal | refused: an op is the C caller's way to wait |

A handle is an opaque term (a socket or half is a record naming its type; §8). `drop/1` releases
one of any kind at once; a dropped handle answers every call with `#{kind := 'Closed', code :=
closed}` without calling C. A handle that is never dropped is released when the garbage collector
frees its last term: a socket with it, and what it has not sent yet. Present;
`weida_zmq_surface_tests` "a dropped object is refused without calling the library",
`weida_zmq_split_io_tests` "a dropped half is refused with closed".

## 3. Errors

A failure is `{error, Map}`, the map carrying:

- `kind`: what failed, **the name of the Python package's exception class for it** as an atom:
  libzmq's errno names (`'EAGAIN'`, `'EFSM'`, `'ETERM'`, `'ENOTSOCK'`, `'EINVAL'`, `'EMFILE'`,
  `'EMTHREAD'`, `'EPROTONOSUPPORT'`, `'ENOCOMPATPROTO'`, `'EADDRINUSE'`, `'ENOENT'`, ...;
  `WEIDA_ZMQ_EINVALID_VALUE` is `'EINVAL'`, `WEIDA_ZMQ_EINTERRUPTED` `'EINTR'`), the ABI's own
  `'Interrupted'`, `'InvalidArgument'`, `'Closed'`, `'Panic'`, and `'ZmqError'` for a code this
  package does not know;
- `code`: the code as a snake_case atom (`efsm`, `eagain`, `einvalid_value`, ..., then the ABI's
  `again`, `intr`, `inval`, `closed`, `panic`), an integer for a code this package does not know;
- `message`: the library's text without the leading errno name (Python's `cause`);
- `zmq_errno`: the record's errno name (`<<"EFSM">>`), where the library recorded one;
- `expired`, on `'EAGAIN'` only: `false` for the library's own (`ZMQ_DONTWAIT`, `ZMQ_RCVTIMEO`,
  `ZMQ_SNDTIMEO`), `true` for the caller's `Timeout` running out (no `zmq_errno` then).

A caller's mistake (a term of the wrong shape, an unknown key, a value its C type cannot hold, a
string with a NUL, a function the socket type has not) raises `badarg` before C sees it: Python's
`TypeError`, `ValueError` and `AttributeError`. A refusal of the library (an option it will not
take, an endpoint it cannot use, a message of no frames) is the failure map with its code and
text. Present; `weida_zmq_errors_tests` (all eleven), `weida_zmq_values_tests` "a string with a nul
is refused, not truncated", "integers are held to their c types", "a message of no frames does
not exist", `weida_zmq_surface_tests` "every failure is its own kind".

## 4. Waiting

| Behaviour | Verdict |
| --- | --- |
| No NIF call blocks a scheduler: every C call passes `timeout_ms = 0`, and the calling process waits in `receive` for the handle's descriptor through the VM's poller (`weida_core`). The one dirty call is `split/2` (dirty I/O), whose C function blocks while an op is in flight; the package calls it only once no op of its own holds the socket | present by construction; every io test past its first `again`, "a split waits for a send in flight to end" |
| Every waiting function takes a trailing `Timeout` (milliseconds or `infinity`); a negative, a float or another atom is `badarg`; 0 tries once | present; "every function that waits takes a trailing timeout", "a receive's own timeout is an eagain that says it expired" |
| The per-socket timeouts are libzmq's: `ZMQ_RCVTIMEO` and `ZMQ_SNDTIMEO` end a receive or a send with the library's `'EAGAIN'` (`expired => false`), the caller's `Timeout` with `expired => true` | present; "a send that waited zmq_sndtimeo is the library's eagain", "an honoured row changes what the socket does" |
| A receive is a try and a watch, never a held wait: a send, a connect or a subscribe on the same socket from another process goes first, and the parked receive resumes | present; "a send is not held up by a receive parked on the same socket", "a send from another process goes through a receive parked again and again" (five rounds), "a parked receive does not stop connect or subscribe on the same socket" |
| A receive that times out, or whose process is killed, loses nothing and leaves the socket usable, proved by the next message on it | present; "a receive that times out loses nothing", "a receive whose process died leaves the socket usable", "a receive given up on does not swallow the message it did not take" |
| A send that waits for room is an op holding the socket; one whose process dies, or whose `Timeout` runs out, is withdrawn and not sent | present; "a send whose process died is not sent", "a timeout on a send that has no room is eagain" |
| A plain call (connect, a getter, a subscription) on a socket an op of this package holds waits for that op's end, in `receive`, with no timer (B-402: the C ABI has no release signal, so the package keeps one per socket in a NIF resource: each op holds it, and its release, also by a dying process, wakes the waiters); a plain call that finds the C lock taken without such an op (a receive's try in the same instant) tries again after 1 to 10 ms, as the JVM package does | present; "a plain call waits for the send that holds the socket", "a plain call waits for a send that is given up on", "a plain call gives up at its own timeout while a send holds the socket", "a streamer device forwards and a plain call waits for it" |
| The nowait calls never wait for a socket an op holds: the library's `'EAGAIN'` | present; "the nowait calls do not wait for a send that holds the socket" |
| `close/1` never waits and ends a parked receive, a parked send and a running device with `'ENOTSOCK'`, also a device's write-only end | present; "close ends a receive parked on the socket with enotsock", "close ends a send that has no room with enotsock", "closing the end a device only writes to ends it with enotsock" |
| Lazy Pirate: a REQ that timed out is discarded and a new one gets the reply to its own request, or the client abandons | present; "lazy pirate gets the reply to its own request", "lazy pirate abandons rather than hanging" |
| Other processes run while a call waits | present; "other processes run while a receive waits" |

## 5. Security

| Behaviour | Verdict |
| --- | --- |
| A ZAP handler is a REP socket of this package bound to `zap_endpoint/0` in a process of its own; its 200 carries the user id the server's peer reports in `peers/2` | present; `weida_zmq_security_io_tests` "an erlang zap handler answers 200 and the message flows" |
| A refusal (300, 400, 500) stops the connection before any message flows, proved by the absence of the message | present; "a refusal 400 stops the connection before any message flows" and 300 and 500 |
| CURVE with keys as binaries (32 octets or 40 characters of Z85 in an option); the handler sees the client's public key | present; "curve authenticates both ends and zap sees the client's key" |
| PLAIN without a handler refuses rather than admits | present; "plain without a handler refuses rather than admits" |
| A routing id set as an option is what the peer announces | present; "a routing id set as an option is what the peer announces" |

## 6. Options

A socket's options are a map given to `socket_new/3`: a key is libzmq's option name (an atom such
as `'ZMQ_SNDHWM'` or a binary), the value in libzmq's units (milliseconds for durations, octets
for sizes, `true`/`false` for flags, binaries for keys, names and ids), `none` where libzmq takes
a sentinel (-1 or 0) for "off". `ZMQ_SUBSCRIBE` and `ZMQ_UNSUBSCRIBE` take a prefix or a list and
are applied after the socket exists, refused for a type that does not subscribe. Each of the 98
rows of the header's table is honoured or refused, never ignored: a refused row is the failure
map naming the option and why (`ZMQ_TOS is refused - absent: ...`), and the library's own rules
hold (keepalive tuning needs `ZMQ_TCP_KEEPALIVE`, heartbeat timeouts need `ZMQ_HEARTBEAT_IVL`,
a CURVE public key must belong to its secret key, `ZMQ_ZAP_ENFORCE_DOMAIN` needs a domain). A
context's options are `max_sockets`, `worker_threads`, `close_budget_ms` and the context rows
`ZMQ_MAX_SOCKETS` and `ZMQ_LINGER` (finite only). Present; `weida_zmq_options_tests` "every row is
honoured or refused and never ignored" and nine more, `weida_zmq_sockets_io_tests` "an honoured
row changes what the socket does", "a subscription set as an option is applied at construction".

## 7. Values

| Value | Erlang | Verdict |
| --- | --- | --- |
| A message | a list of frames, each a binary or an iolist; a single binary is a one-frame message; a received message is a list of binaries; `[]` is the library's `'EINVAL'`, `[<<>>]` the smallest message | present; "a message is a binary or a list of frames", "a multipart message crosses whole or not at all", "a message crosses a c handle whole" |
| A monitor event | `#{id, name, endpoint, reason, value}` | present; "a monitor event is typed and reads libzmq's two-frame form" |
| A device's counters | `#{frontend_messages_in, frontend_bytes_in, frontend_messages_out, frontend_bytes_out, backend_messages_in, ..., refused}` | present; "the statistics of a steerable proxy read as counters" |
| A ZAP request and reply | maps (`request_id`, `domain`, `address`, `identity`, `mechanism`, `credentials`, `plain`, `local_principal`; `status`, `text`, `user_id`, `metadata`, `allowed`) | present; `weida_zmq_zap_tests` |

## 8. Deliberate differences from the Python package

| Python | Erlang | Why |
| --- | --- | --- |
| an asyncio surface and `weida_zmq.sync` | one module; every waiting function blocks its calling process with a trailing timeout, and concurrency is processes | a waiting process is the BEAM's future; Python's sync and thread tests are the io tests run from processes of their own |
| eleven socket classes and ten half classes | one opaque record per socket or half naming its type, and one function per operation; an operation the type has not is `badarg` | Erlang has no methods; the type is checked where Python has no attribute |
| exception classes | one failure map with `kind` the class name (§3) and `expired` | `{error, _}` is the Erlang idiom; `except Again` is a match on `#{kind := 'EAGAIN'}` |
| `SocketOptions`, typed option values | a map keyed by libzmq's option names, values in libzmq's units, `none` for its "off" sentinel | the names and units a libzmq user already knows, checked at the call that uses them |
| `CurveKey`, `RoutingId`, `ZapUserId` with their repr, hash and equality | binaries; Z85 through `curve_*_to_z85/1` | a binary compares, hashes and prints by value already |
| `close()` | `close/1` is `zmq_close` (connections gone, every later call `'ENOTSOCK'`); `drop/1` releases the handle and gives its slot under `ZMQ_MAX_SOCKETS` back | a term may be shared between processes, so its release is explicit (or the garbage collector's) |
| a socket lives while a variable refers to it | a socket is a handle like any other: collected once no live term refers to it, with what it has not sent ([crates/beam/shared](../../crates/beam/shared/README.md), "Handles and the garbage collector"); the tests keep theirs until their end (`weida_zmq_helpers:socket/2`) | Erlang's liveness is exact: a variable not used again is no reference |
| `async for event in monitor` | `monitor_recv/2` returning `eof` at the end, or `monitor_deliver/2` messages | an end of stream is a value in Erlang; messages are a process's stream |
| a task cancelled | the process killed, or the call's `Timeout` | a waiting process is the unit of cancellation |
| `serve_pair` and `proxy` stopped by cancelling | their `Timeout`, or killing the process that runs them; the sockets come back either way | as above; "a device given up on gives its sockets back" |
| `Context.current()` the running loop's reactor | `context_current/0` is `'EMTHREAD'` | an Erlang node has no ambient reactor |
| `fileno()` | — | refused: no descriptor is a process's to poll |
| the GIL released while a sync call blocks, the Proactor fallback | — | no counterpart: no call waits inside C, and the VM's poller watches every descriptor |

What the package adds over Python, each from the C ABI (as the JVM and JavaScript packages):
`zap_request_decode/1` and the `zap_reply_*` functions, `recv_forwarded/2`, `routing_keys/2`,
`strerror/1`, `constants/0`, `options/0`, `option/1`, and the `code` and `zmq_errno` of a failure.

## 9. Packaging and evidence

| Row | Verdict |
| --- | --- |
| One OTP application `weida_zmq` over `weida_core`, by the application contract of `crates/beam/shared/README.md`: `c_src/build.sh` builds `priv/<platform>/weida_zmq_nif.so` against `$WEIDA_LIB_DIR` and copies `libweida_zmq` beside it; without `WEIDA_LIB_DIR` it takes the prebuilt `priv/` | present; `crates/beam/shared/check.sh` and the `beam-linux-*` jobs, which name no application |
| The NIF links no weida library and refuses a C library of another version | present; the build checks the NIF's `NEEDED` entries or load commands, `weida_zmq_load_tests` "the library is of this application's version" |
| The loader rule: `libweida_full` of `weida_native_full` at exactly this version, else its own `libweida_zmq`; `library_path/0` says which | present; `weida_zmq_load_tests`, the combination |
| weida_zmq, weida and weida_native_full in one node open `libweida_full` once and share its instance | present; `combination/weida_zmq_combination.erl` under `crates/beam/shared/combine.sh`: both report weida_native_full's `library_path()`, weida's in-process round trip runs while a ZeroMQ receive waits on its descriptor (the request sent only after it), a second consumer of the same path reads the error record a failing `unbind/3` left on the same scheduler thread (its errno name and words), and the node maps exactly one weida library |
| The package runs alone with no Rust toolchain | present; `crates/beam/shared/package.sh` runs `smoke.exs` in a fresh directory: the version, the values and refusals, CURVE keys, ZAP's frames, a context and an `inproc://` round trip with REQ's `'EFSM'`, and with `full` a bind to a port in use that fails as `'EADDRINUSE'` and a REQ/REP round trip over `tcp://` whose monitor's events arrive as messages |
| Elixir calls `:weida_zmq` directly; no Elixir module | present; `smoke.exs` |
| Hex: `weida_zmq` at the workspace version with the natives of linux-amd64 and linux-arm64, `weida_core` required and `weida_native_full` optional at exactly it | present as the `publish-hex` dry run (`crates/beam/shared/README.md`, "Publishing") |
| macOS | present on arm64 by hand: both tiers, both parts of the smoke, the package and the combination on darwin-arm64 (`crates/beam/shared/check.sh ci`); no job builds them there |
| Windows | absent: no Windows BEAM job, and the NIF selects POSIX descriptors |

**Against libzmq** (`weida_zmq_interop_io_tests`, 37 runs): the 32 pairings (REQ/REP,
DEALER/ROUTER, DEALER/REP, REQ/ROUTER, PUSH/PULL, PUB/SUB, XPUB/XSUB, PAIR/PAIR, each with this
package as initiator and responder, binding and connecting), PLAIN and CURVE with the security
server on each side, and a REP of this package answering a libzmq REQ. All 37 passed against
pyzmq 27.3.0 over libzmq 4.3.5 on darwin-arm64 by hand; nothing disagreed. The `beam-linux-*`
jobs leave them out, printing why: their image has no pyzmq, so on Linux the integration tier is
the other 74 tests (both platforms green, the tier forced to `ci` by hand).

### 9.1 What a round trip costs

`crates/beam/weida_zmq/roundtrip_cost.exs`, the shape of the Python package's `roundtrip_cost.py`,
the JavaScript package's `roundtrip_cost.mjs` and the JVM package's `RoundtripCost.java` (the
median of 2000 REQ/REP round trips after 200 to warm up, one process driving both sockets), run on
darwin-arm64 (Apple silicon, Erlang/OTP 29) with pyzmq 27.3.0 over libzmq 4.3.5 measured right
after it in the same shape (a REQ and a REP on one thread). The machine was loaded (load average
45 on 12 cores, other builds ran), so the figures are an upper bound and the ratios are what to
read:

| | weida_zmq (BEAM) | pyzmq |
| --- | --- | --- |
| `inproc://`, empty payload | 65.5 µs | 4.9 µs |
| `inproc://`, 1 KiB | 60.3 µs | 5.0 µs |
| loopback `tcp://`, empty payload | 103.2 µs | 97.3 µs |
| loopback `tcp://`, 1 KiB | 107.8 µs | 100.1 µs |

A round trip is four waits (the send op, the receive, the reply's send, the receive). Where the
`inproc://` round trip's 65 µs goes is an inference, not measured step by step: each message costs
two NIF calls (the try that finds nothing, then the try after the wake) plus an `enif_select` on
the handle's descriptor, the VM's poller seeing it ready and the process being scheduled again,
where pyzmq calls libzmq directly and blocks in it on its one thread (its whole round trip, four
such calls, measured about 5 µs). Over loopback `tcp://` the wire dominates and the package is
level with pyzmq. The JVM
package measured 60 to 65 µs over `inproc://` and 97 to 106 µs over `tcp://` on the same machine
([zmq-jvm.md](zmq-jvm.md) §9.1), the same order.

## 10. What is not mapped

| C ABI | Verdict |
| --- | --- |
| `weida_zmq_context_config_*`, `weida_zmq_byte_list_*` and the other builders and readers of values | present inside the NIF call that needs them, built from a map or copied out and dropped |
| the per-type `_as_device` functions | present inside `proxy/3,4` and `proxy_steerable/4,5`, which make the ends and drop them once the device op holds its own |
| `weida_zmq_poll` and the `_fd` functions | absent: the VM's poller watches the descriptors (§2) |

## 11. Sources

`crates/beam/weida_zmq/`: `c_src/` (`weida_zmq_nif.c`, `glue.h`, `kinds.txt`, `build.sh`), `src/`
(`weida_zmq.erl`, `weida_zmq_nif.erl`, `weida_zmq.app.src`), `include/weida_zmq.hrl`,
`rebar.config`, `develop.sh`, `smoke.exs`, `roundtrip_cost.exs`, `test/`, `combination/`;
`crates/beam/weida_core/`, `crates/beam/shared/` (its README.md is the application contract);
`crates/zmq/weida-zmq-c/include/weida_zmq.h` and `weida_zmq_dyn.h`; [zmq-c.md](zmq-c.md),
[../c/zmq.md](../c/zmq.md), [zmq-py.md](zmq-py.md), [zmq-jvm.md](zmq-jvm.md), [zmq-js.md](zmq-js.md),
[weida-beam.md](weida-beam.md), [zmq.md](zmq.md); `docs/BACKLOG.md` B-402.
