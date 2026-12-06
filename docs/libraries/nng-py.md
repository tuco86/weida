# NNG for Python (pynng 0.9.0 over NNG 1.11.0) — feature parity

The parity document of `weida-nng` for Python, the package `crates/nng/weida-nng-py` (import `weida_nng`): the
Python binding over `libweida_nng`, the C ABI of the `weida-nng` library ([`../c/nng.md`](../c/nng.md)), loaded
through cffi. Its reference implementation is **pynng**, because that is what a Python program that speaks the
Scalability Protocols uses today; the protocol-level parity against NNG itself is [`nng.md`](nng.md) and is not
repeated here — this document cites its sections instead. One question per row: *what does a Python caller who
knows pynng get, and what does that caller not get.* The package is copied from the reference package
`weida-mqtt-py` ([`mqtt-py.md`](mqtt-py.md)); its layout, module split, scripts and test tiers are that
package's ([`crates/py/shared/README.md`](../../crates/py/shared/README.md), "Reference package").

## 1. What a row means

Three verdicts and no others:

- **present** — implemented, with the module or the test that proves it;
- **refused** — the call exists and fails at configuration time with a reason the code gives;
- **absent** — not implemented, with what is missing named.

"Partial" is not a verdict ([0013](../decisions/0013-competitor-libraries.md) §4.7 clause 6).
Where this binding's shape differs from pynng's the row says so and §9 states why.

**Two C releases, and every row says which one it was measured against.** This library is
measured against two different builds of the NNG C implementation, which is worth more than
either alone:

| Suite | C release | How it is reached |
| --- | --- | --- |
| `crates/nng/weida-nng/tests/io/interop_nng.rs` (Rust) | **NNG 1.4.0-rc.0** | vendored by `nng-sys` under the `nng` crate 1.0.1 ([`nng.md`](nng.md) §1) |
| `crates/nng/weida-nng-py/tests/integration/test_interop.py` (this binding) | **NNG 1.11.0** | bundled and built by **pynng 0.9.0**, which is the peer in §8 |

The 1.11.0 figure is not assumed: `pynng.ffi.string(pynng.lib.nng_version())` answers `1.11.0` in the repository
virtualenv, and pynng reports `0.9.0` (§11 names the command). **The pynng version is not pinned anywhere**:
`develop.sh` installs `pynng` unpinned into the repository virtualenv (`WEIDA_PY_EXTRA`), `pyproject.toml` declares
no dependency on it, and `tests/integration/test_interop.py::test_the_c_library_is_the_one_this_test_claims`
asserts only that the C library is an NNG 1.x. A later `develop.sh` run may therefore measure a different 1.x, and
the test will still pass — which is the honest bound on every claim in §8. On PyPy `pynng` does not build (its
cmake step fails), so the interop module skips there with its install command.

Everything else was measured against: `libweida_nng` of this checkout on Linux x86-64, on CPython 3.13, free-threaded
CPython 3.14t and PyPy 3.11. Rows about the Rust side cite `crates/nng/weida-nng/src/`; rows about SP itself cite
[`nng.md`](nng.md) and, through it, [`../research/nanomsg-nng.md`](../research/nanomsg-nng.md).

### 1.1 How the package is built

cffi in ABI mode over `libweida_nng`; no C compiler at install, no Rust toolchain for a wheel (`py3-none-<platform>`,
one wheel for CPython 3.9 and later, free-threaded CPython and PyPy). The cdef `src/weida_nng/_cdef.h` is generated
by `crates/nng/weida-nng-c/header.sh` and committed; the build hook (`hatch_build.py`, a call to
`crates/py/shared/hatch_build_cffi.py`) builds the library with cargo, emits the cffi module `_ffi.py`, writes
`_version.py` and copies the shared `_load.py` and `_wait.py` in. The loader (`_load.py`) opens `libweida_full` when
`weida-native-full` is installed at exactly this version, the bundled `libweida_nng` otherwise, and refuses a
library whose `weida_nng_version()` differs.

| Module | What it holds |
| --- | --- |
| `__init__` | the public names, the constants, `version()`, `library_path()`; `weida.nng` is this module |
| `_native` | `ffi`, `lib` and `LIBRARY_PATH`: the one load |
| `_errors` | `NngError` and its classes; `class_of(code)`, `check(rc)`; the names `_wait.py` imports |
| `_convert` | Python values to the ABI's argument shapes (strings, bytes, durations, integers) and getters back |
| `_handle` | `Handle`: one C handle, released by the garbage collector or `drop()` |
| `_values` | `SocketOptions`, `EndpointOptions`, `Tls`, `AuthMode`, `Message`, `Broadcast`, `NngOption` with `OPTIONS`, `PROTOCOLS` |
| `_pipes` | `PipeInfo`, `PipeEvent` and the pipe-event queue both surfaces share |
| `_ops` | `Spec` and `Op`: start an op by stem, wait for it blocking or on the loop |
| `_connection` | `ContextBase`, the socket base and its mixins (`Sends`, `Receives`, `TryReceives`, `Broadcasts`, `Subscribes`, `WithContexts`), the context handle, the raw socket base: everything that starts an operation or reads a getter |
| `asyncio`, `sync` | the two surfaces: they add **only the waiting** |

There is no `_auth`: the protocol has no callback of its own to serve; the one callback of the library, the pipe
event (§6, §9.8), is a stream the application iterates.

The values a caller builds are immutable Python objects that become a C builder handle for the call that needs one
and are dropped after it (the library copies its inputs); the values a caller reads are copied out of the library's
handle when they arrive, so holding a `PipeInfo` pins nothing of the connection.

## 2. Socket and protocol types

Eleven protocol classes in pynng, eleven here — each a short composition of the mixins of `_connection.py` in
`asyncio.py` and again in `sync.py` for the synchronous surface (§9.5).

| pynng | This binding | Verdict |
| --- | --- | --- |
| `pynng.Req0` | `ReqSocket` | present — `tests/integration/test_sockets.py::test_a_request_reaches_a_replier_and_the_reply_comes_back` |
| `pynng.Rep0` | `RepSocket` | present, and an answer nobody asked for is `ESTATE` — `test_a_reply_nobody_asked_for_is_refused_by_name` |
| `pynng.Push0` | `PushSocket` | present, `send`/`send_nowait`; a send with no eligible peer waits and then reports `ETIMEDOUT` — `test_work_reaches_a_puller_and_a_push_without_one_times_out` |
| `pynng.Pull0` | `PullSocket` | present, `recv`/`recv_nowait` |
| `pynng.Pub0` | `PubSocket` | present, and `send` answers a `Broadcast(queued, dropped)` — the count of lost copies, which pynng has nowhere (§6) |
| `pynng.Sub0` | `SubSocket` | present, with `subscribe`, `unsubscribe`, the `subscriptions` list and the `discarded` counter — `test_a_subscriber_is_sent_only_what_it_asked_for` |
| `pynng.Pair0` | `Pair0Socket` | present, one peer at a time |
| `pynng.Pair1` | `Pair1Socket` | present, with the hop count — `test_a_pair_talks_both_ways` |
| `pynng.Surveyor0` | `SurveyorSocket` | present, deadline from `survey_time` — `test_a_survey_reaches_every_respondent_and_the_deadline_ends_it` |
| `pynng.Respondent0` | `RespondentSocket` | present |
| `pynng.Bus0` | `BusSocket` | present, one hop — `test_a_bus_message_reaches_every_directly_connected_peer` |
| `pynng.Socket(opener=...)`, the instantiable base class | — | absent, deliberately: there is no base socket class to construct. A PUB has no `recv` here and a PULL has no `send`, so `nng(7)`'s own direction table is a `AttributeError` at the call instead of `NNG_ENOTSUP` on the wire — `tests/unit/test_surfaces.py::test_a_pub_has_no_recv_and_a_pull_has_no_send` |
| `Socket(raw=True)` | `RawSocket(context, protocol, options=None)` | **present, and new**: pynng 0.9.0 does not have it (`pynng/nng.py:217` says "pynng does not support `raw` mode sockets"). One class for all eleven protocols, with `dial`, `listen`, `send(message)` → the pipe id the protocol chose, `send_to(pipe, message)`, `send_to_all`, `send_to_all_excluding`, `recv()` → `(pipe, Message)` and the pipe surface of §6 — `tests/integration/test_raw.py`. §7 |
| `sock.new_context()` → `pynng.Context` | `socket.context()` on REQ, REP, SURVEYOR, RESPONDENT | present as **three** classes, `ReqContext`, `ReplyContext`, `SurveyContext` — REP and RESPONDENT share one because `RepCtx` is one library type for both. Two contexts have two transactions outstanding at once: `tests/integration/test_contexts.py::test_two_contexts_have_two_requests_outstanding_at_once` |
| `ctx.close()` | `ctx.drop()` | present, under the name every handle of the package has: the context is closed by dropping it (`nng_ctx_close`), by `drop()` or when it is collected. `ctx.id` — `test_lifecycle.py::test_a_context_object_is_named_and_counted` |
| `Pair1(polyamorous=True)` | — | refused: `NNG_OPT_PAIR1_POLY` is refused by the library itself, deprecated by NNG's own manual ([`nng.md`](nng.md) §5; `weida_nng_polyamorous_absent` in the C library says why), and the binding offers no keyword for it |
| `sock.send_msg`, `recv_msg`, `asend_msg`, `arecv_msg`, `pynng.Message` | `weida_nng.Message` on `RawSocket` only | absent on the eleven classes: a message is `bytes` in and `bytes` out. What `Message` adds in pynng is the owning pipe, and a raw receive answers it as the first member of `(pipe, Message)` |
| `sock.send(data)` / `recv()` blocking, `asend`/`arecv` on the same object | `await socket.send(...)` / `await socket.recv()`, and `weida_nng.sync.<Class>.send`/`recv` | present, as **two surfaces rather than two method names**: asyncio in `weida_nng`, blocking in `weida_nng.sync`, over one set of sockets (§9.5) |
| `sock.send(data, block=False)` | `send_nowait` / `recv_nowait` | present where the protocol permits it — `EAGAIN` for an empty receive, `ETIMEDOUT` for a PUSH or PAIR with no eligible peer |
| `str` passed as a payload | — | refused: `binary()` accepts `bytes`, `bytearray` and `memoryview` and answers a `TypeError` naming what it takes (`tests/unit/test_convert.py::test_a_str_is_not_a_payload`); pynng refuses the same mistake with a `ValueError` (`pynng/nng.py:54-57`). Neither guesses an encoding |
| — | `weida_nng.Context`, with `Context()` and `Context.owned()` | present, and pynng has **no counterpart**: NNG's reactor, `inproc` namespace and resource ceiling are process-global. They are explicit here. `Context.current()` raises `ESTATE` and `Context.sharing(other)` raises `ENOTSUP` (§9.9) |
| `sock.protocol`, `sock.protocol_name` | `socket.protocol` | present as one string, and it **differs from NNG's spelling for PAIR v0**: NNG's `protocol_name` answers `pair` (measured through pynng, §11), this binding answers `"pair0"`. The other ten agree — `req`, `rep`, `push`, `pull`, `pub`, `sub`, `pair1`, `surveyor`, `respondent`, `bus`. `weida_nng.PROTOCOLS` maps each name to the library's wire constant |
| `sock.peer`, `sock.peer_name` | `PipeInfo.peer` | present per pipe, as the peer's protocol name where the handshake told it (§6); there is no socket-level answer, because a socket has as many peers as pipes |

## 3. Transports

The binding exposes what the library parses; a URL is bounded by `NNG_MAXADDRLEN` = 128 before
anything else happens (`tests/integration/test_refusals.py::test_a_url_past_nng_maxaddrlen_is_refused_before_it_is_parsed`).
The pynng column is measured against its bundled NNG 1.11.0 by attempting a
listen on each scheme (§11).

| pynng / NNG 1.11.0 | This binding | Verdict |
| --- | --- | --- |
| `tcp://` | `tcp://` | present — `test_a_request_reaches_a_replier_and_the_reply_comes_back[tcp]`, and every interop test of §8 |
| `ipc://` | `ipc://` | present on Unix — `[ipc]` of the same parametrized test, and the peer credentials of §4 |
| `inproc://` | `inproc://` | present, and **context-scoped** rather than process-global, which is the `Context` object of §2 — `[inproc]` |
| `tls+tcp://`, configured by `pynng.TLSConfig(mode, ...)` and `sock.tls_config` | `SocketOptions(tls=Tls(ca, cert=, key=, server_name=, auth_mode=))` | **present, and new** — the first of the PyO3 binding's two named absences is gone. TLS 1.2 and 1.3 through the library's rustls (`tokio-rustls`), both roles, the three `AuthMode`s, CA and certificate/key material as PEM bytes or a path read at construction, the server name a certificate must carry — `tests/integration/test_tls.py`. Without a `Tls` a `tls+tcp://` endpoint is refused with `EINVAL` ("a tls+tcp endpoint needs `SocketOptions::tls`; a TLS transport with no configuration is a TCP transport with a longer name") — `test_refusals.py::test_a_tls_endpoint_with_no_tls_configured_is_refused`. What TLS established about a peer is on its pipe (§4, §6). §9.1 |
| `ws://`, `wss://` — both accepted a listen in pynng's bundled build | — | refused with a reason by the library: the WebSocket mapping needs an HTTP server ([`nng.md`](nng.md) §3). From Python the refusal is `ENOTSUP` naming the transport — `test_an_unknown_transport_is_refused_with_what_this_library_speaks` |
| `abstract://` — accepted a listen in pynng's bundled build | — | refused with a reason: the Linux abstract `AF_UNIX` namespace has no filesystem permissions, so the one authorization `ipc://` offers is gone ([`nng.md`](nng.md) §3) |
| `udp://` — **`NotSupported` in pynng's bundled build too**, measured | — | refused with a reason: SP's UDP mapping has no pipe and every pattern here is written on one ([`nng.md`](nng.md) §3) |
| `zt://`, `socket://`, `tcp4://`, `tcp6://`, `tls+tcp4://`, `tls+tcp6://` | — | refused with a reason each, from the library's `ABSENT_TRANSPORTS` table ([`nng.md`](nng.md) §3). A scheme the table does not know is refused too, naming what this library speaks |

## 4. Mechanisms and authentication

SP has **no** authentication of its own, and that is a property of the protocol rather than a
gap in either implementation: no mechanism negotiation, no credential frame, no signature
([`nng.md`](nng.md) §4). What remains is what the transport can prove.

| pynng | This binding | Verdict |
| --- | --- | --- |
| Message-level authentication | — | **absent in SP itself**; no option in pynng turns one on either ([`nng.md`](nng.md) §4) |
| Sender identity on a message | — | **absent in SP itself**: the tag stack is a routing breadcrumb, not an identity. No attribute of `PipeInfo` is one either |
| TLS, the only mechanism SP has: `pynng.TLSConfig`, `NNG_OPT_TLS_*` | `Tls`, `PipeInfo.tls_verified`, `tls_common_name`, `tls_alt_names` | **present**, §3. `tls_verified` says whether the peer presented a certificate that validated (`None` on a pipe that is not TLS), `tls_common_name` and `tls_alt_names` what it carried, **for display and not for matching** — `test_tls.py::test_a_listener_that_asks_for_a_client_certificate_sees_it` |
| IPC peer credentials (uid, gid, pid) | `PipeInfo.uid`, `gid`, `pid` | **present, and new**: what the kernel reported at connect time for an `ipc://` pipe (`None` on any other transport). `uid` and `gid` are what an allow-list authorizes on; `pid` is an observation, reusable and racy, **never** the basis for authorization — `test_pipes.py::test_an_ipc_pipe_carries_the_peer_credentials_the_kernel_reported` |
| An admission decision per connection | `socket.pipe_events()` with `event.accept()` / `event.reject(cause)` | **present, and new** (§6): an application-side gate that sees the pipe (its TLS verdict, its credentials, its addresses) before it becomes a pipe |
| A ZAP-like authorization dialog | — | **absent in SP itself**: inventing one would be a private protocol no NNG peer could speak |

## 5. Options

Two surfaces, answering two questions, and both are the library's own table rather than a
retyped copy.

- **`weida_nng.OPTIONS` and `weida_nng.option(name)`** are all **50 rows** of `nng_options(5)`
  as `weida-nng`'s `optiontable.rs` answers them through `weida_nng_option_*` — **34 honoured, 16 refused**
  (§11 gives the commands). Each row is an `NngOption` with `name`, `scope`, `honoured`, `note`, `honoured_by`
  (the Rust item that carries it) and `refusal`; a refused row always carries the reason and an honoured one
  never does, which a test walks over the whole table
  (`tests/unit/test_options.py::test_the_option_table_answers_for_every_name_it_carries`). A name NNG does not
  have answers `None`.
- **`weida_nng.SocketOptions(**kwargs)`** is what a socket is opened with: **nineteen keyword
  arguments plus `tls`** (`_values.py`), immutable, validated at construction by the library's own
  `weida_nng_socket_options_validate`, and **read back from the library**: every attribute is the library's value,
  defaults included, so no default is typed twice.

The refusal vocabulary a Python caller sees is the library's errno classes, not a string:

| What is wrong | What is raised | Evidence |
| --- | --- | --- |
| A value no configuration can hold — `max_ttl` 0 or 256, a depth past `MAX_QUEUE_DEPTH`, `max_pipes` 0, `max_pipes_per_peer` 0, `max_tls_handshakes` 0, `handshake_timeout`, `message_timeout` or `idle_timeout` 0, `max_addresses` 0, a negative duration | `EINVAL` at the `SocketOptions(...)` call | `tests/unit/test_options.py::test_an_impossible_configuration_is_refused_at_configuration_time` (11 parametrized rows), `test_a_negative_duration_is_not_a_duration` |
| An option this protocol does not have — a `send_depth` on REQ | `ENOTSUP` **naming `NNG_OPT_SENDBUF`**, at the socket constructor | `tests/integration/test_refusals.py::test_a_buffer_a_protocol_does_not_have_is_refused_when_the_socket_opens` |
| A subscription on a socket with no subscriptions | `ENOTSUP` **naming `NNG_OPT_SUB_SUBSCRIBE`**, at the socket constructor (`EndpointBase._subscribe_all`) | `test_a_subscription_on_a_socket_without_subscriptions_is_refused_by_name` |
| A transport the library does not implement | `ENOTSUP` naming what it does speak | `test_an_unknown_transport_is_refused_with_what_this_library_speaks` |
| A `tls+tcp://` endpoint with no `Tls` | `EINVAL` naming the missing configuration | §3 |
| A CA that holds no PEM certificate | `EINVAL` where the `Tls` is written | `tests/unit/test_values.py::TestTls` |

Twelve of the nineteen keywords are NNG options under NNG's own semantics — `recv_max_size`
(`NNG_OPT_RECVMAXSZ`), `send_depth` (`SENDBUF`), `recv_depth` (`RECVBUF`), `send_timeout`
(`SENDTIMEO`), `recv_timeout` (`RECVTIMEO`), `reconnect_min`/`reconnect_max`
(`RECONNMINT`/`RECONNMAXT`), `max_ttl` (`MAXTTL`), `resend_time` (`REQ_RESENDTIME`),
`survey_time` (`SURVEYOR_SURVEYTIME`), `sub_prefer_new` (`SUB_PREFNEW`), `subscribe`
(`SUB_SUBSCRIBE`). The other seven — `max_pipes`, `max_pipes_per_peer`, `max_tls_handshakes`,
`max_addresses`, `handshake_timeout`, `message_timeout`, `idle_timeout` — are bounds NNG has no
option for (§9.8); the three timeouts follow the same rule as `send_timeout`: seconds as floats,
and `None` for no limit.

Differences from pynng's option surface:

| | pynng | This binding |
| --- | --- | --- |
| Where | descriptor properties on a live socket: `sock.recv_timeout = 500`, or keywords on the constructor | one frozen `SocketOptions` object passed to the constructor. An option that cannot be delivered fails before the socket exists |
| Durations | **milliseconds**, as integers | **seconds**, as floats, with `None` for `NNG_DURATION_INFINITE`. NNG's default is to wait forever, which is why every test helper sets both timeouts |
| Reading back | every option is a readable property | **every** keyword has an attribute now (`tests/unit/test_options.py::test_every_option_is_read_back_as_written`): the PyO3 binding had getters for thirteen of the nineteen; `reconnect_min`, `reconnect_max`, `handshake_timeout`, `max_addresses`, `max_tls_handshakes` and `subscribe` were absent and are present. The TLS key is not readable: it is write only, as in the library |
| Per-endpoint options | `dialer`/`listener` objects carry their own | `dial(url, options)` and `listen(url, options)` take an `EndpointOptions(recv_max_size=...)`, the one option NNG allows per endpoint ([`nng.md`](nng.md) §5): **present, and new** — `tests/integration/test_endpoints.py`. The endpoint objects themselves are absent (§6) |
| `sock.name` (`NNG_OPT_SOCKNAME`) | present | refused by the library — absent, with `tracing` spans carrying the endpoint and pipe id instead ([`nng.md`](nng.md) §5) |
| `sock.recv_fd`, `sock.send_fd` | present, for `select`/`poll` | refused by the library as an NNG socket option. Each receivable object has `fileno()` here, the readiness descriptor of the C ABI (R11), which is what the asyncio surface registers with the loop |
| `sock.tcp_nodelay` | settable | honoured as **always on**: SP's patterns are round-trip shaped ([`nng.md`](nng.md) §5) |
| `sock.tcp_keepalive` | settable | honoured as **always on**: SP has no heartbeat, so the kernel's probes are how a dead peer is found ([`nng.md`](nng.md) §5) |
| `sock.tls_config` | present | `SocketOptions(tls=...)` (§3); present as an attribute, with the key withheld |
| Module constants to compare a configuration against | — | present, and pynng has none: `DEFAULT_MAX_SOCKETS`, `DEFAULT_MAX_PIPES`, `DEFAULT_RECV_MAX_SIZE`, `MAX_QUEUE_DEPTH`, `NNG_MAX_TTL`, `SPEC_MAX_TTL`, `NNG_MAXADDRLEN`, `DEFAULT_CLOSE_BUDGET`, `DEFAULT_SURVEY_TIME`, `DEFAULT_RESEND_TIME`, all taken from the library's header and asserted by `test_the_defaults_are_the_librarys_own_numbers` |

## 6. Observability

| pynng | This binding | Verdict |
| --- | --- | --- |
| `sock.add_pre_pipe_connect_cb`, `add_post_pipe_connect_cb`, `add_post_pipe_remove_cb` and their `remove_*` counterparts | `socket.pipe_events()` → `PipeEvents`, an async iterator (`async for`) on `weida_nng` and an iterator (`for`, `recv(timeout=)`) on `weida_nng.sync`; `PipeEvent.kind` is `"add_pre"`, `"add_post"` or `"rem_post"` | **present, and new**: the library delivers all three `NNG_PIPE_EV_*` events to one callback and lets `AddPre` reject a connection ([`nng.md`](nng.md) §6); a C ABI takes no callback, so the events are a queue and the `add_pre` ones are *questions* the application answers with `event.accept()` or `event.reject(cause)`. A rejected pipe never becomes one and the dial reports `EPEERAUTH` with the cause; a question left unanswered (its last reference dropped, or the queue's `bound` running out) rejects. `events.close()` removes the gate; `events.dropped` counts the told events a full queue (1024) refused. §9.8 — `tests/integration/test_pipes.py` |
| `pynng.Pipe`, `sock.pipes`, `msg.pipe`, `pipe.local_address`, `pipe.remote_address`, `pipe.close()` | `socket.pipe_count` and `socket.pipes()` → `PipeInfo` snapshots (`id`, `role`, `peer`, `url`, `local_addr`, `remote_addr`, the credentials and the TLS facts of §4) | present as **snapshots, not objects**: the pipe is named by its id and `pipe.close()` is absent (the library's `Pipe` is the queue pair a session drives). A raw receive names the pipe a message arrived on, and `send_to(pipe, ...)` sends to one |
| `pynng.Dialer`, `pynng.Listener`, `sock.dialers`, `sock.listeners`, `dialer.close()` | `await socket.dial(url)` / `listen(url)` returning the URL actually used | present as the one fact a caller needs — a wildcard listen reports its port (`test_a_wildcard_listen_reports_the_port_it_got`), which is `NNG_OPT_URL`/`NNG_OPT_TCP_BOUND_PORT`. What is missing: the endpoint objects and closing one without closing the socket (the C library has `weida_nng_dialer_close` and `weida_nng_listener_close`; the package drops the handle at once) |
| `sock.dial(addr, block=False)` | `socket.dial_nowait(url)` | present, `NNG_FLAG_NONBLOCK`, retrying in the background with the reconnect backoff |
| `nng_stats` | — | absent in **both**: NNG's statistics tree is a snapshot API over counters this library does not keep ([`nng.md`](nng.md) §6), and pynng exports nothing for it either |
| — | `SubSocket.discarded` | present, and pynng has no counterpart: publications this subscriber threw away, filtered out or dropped for a full queue. Asserted across implementations — `tests/integration/test_interop.py` checks `subscriber.discarded == 1` after the C library published one non-matching topic |
| — | `Broadcast(queued, dropped)` from `PubSocket.send`, `BusSocket.send`, `RawSocket.send_to_all` | present, and pynng has no counterpart: PUB, BUS and SURVEYOR are best effort and NNG's own send reports success either way. This is the only place the second number exists |
| — | `RepSocket.dropped`, `RespondentSocket.dropped`, `SurveyorSocket.discarded_late`, `Pair1Socket.dropped_over_ttl` | **present, and new** (the PyO3 binding exposed only `SubSocket.discarded`): the library's counters of requests or surveys discarded, responses that came after their survey ended and messages past the hop limit — `test_lifecycle.py::test_the_counters_the_library_keeps_are_attributes_and_start_at_zero` |
| — | `BusSocket.send_excluding` / `rebroadcast`, `socket.implicit_context`, the `weida_nng_*_resend_time_us` and `survey_time_us` getters | **absent**: the C library exports them, **the PyO3 binding exposed none of them** (nothing it had disappears), and the Python classes have no attribute for them; each is one line in `_connection.py` the day one is wanted |
| — | `Context.socket_count`, `max_sockets`, `worker_threads`, `close_budget`, `closed`, and `await ctx.shutdown()` returning the sockets still open when the budget ran out | present, no counterpart in pynng, which has no context object at all |
| — | `ReqContext.id` / `ReplyContext.id` / `SurveyContext.id` | present — `nng_ctx_id()` as a property |

## 7. Devices and helpers

| NNG / pynng | This binding | Verdict |
| --- | --- | --- |
| **Raw sockets** (`NNG_OPT_RAW`) | `RawSocket(context, protocol)`, both surfaces | **present, and new** — the first half of the PyO3 binding's second named absence is gone. A raw receive answers `(pipe, Message)` with the message **exactly as it arrived**: the protocol's header words (a request id, a tag stack, a hop count) are the front of `Message.body` and `Message.header` is empty; a raw send takes the header words either in front of the body or as `Message.header`, which go out in that order (`test_raw.py::test_a_raw_rep_sees_the_request_id_a_cooked_req_put_in_front_of_the_body`). **pynng 0.9.0 does not offer it either**: `pynng/nng.py:217` documents `raw` as unsupported |
| **`nng_device()`** between two raw sockets | `device(first, second)` → `(forwarded, dropped)`, an awaitable on `weida_nng` and a blocking call on `weida_nng.sync` | **present, and new** — the second half. It forwards in both directions until either socket is closed, with the tag stack passed through and the PAIR v1 hop count bounded by `NNG_OPT_MAXTTL` ([`nng.md`](nng.md) §7); `ENOTSUP` when the protocols do not pair, and cancelling the awaiting task stops it — `test_a_device_forwards_a_request_and_its_answer_between_two_raw_sockets`. **pynng 0.9.0 has no device either** — `pynng/nng.py:270` reads "We're not supporting `nng_device` yet" — so an SP broker in Python is possible with this package alone |
| the single-socket loopback form of `nng_device` | — | absent in the library too, with its reason ([`nng.md`](nng.md) §7) |
| `pynng.Message`, `msg.bytes`, `msg.pipe` | `weida_nng.Message`, on `RawSocket` | present for raw sockets (§2); the eleven classes take and give `bytes` |
| a `send_string`/`send_json` convenience | — | absent, as in pynng: neither library guesses an encoding or a serialization for somebody else's wire format |
| `pynng`'s Trio backend (`async_backend=`) | — | absent: the asyncio surface registers the C library's readiness descriptors with the running loop (`add_reader`). What is missing: any second event-loop flavour |

## 8. Interop evidence

`crates/nng/weida-nng-py/tests/integration/test_interop.py` — **six tests**, against **pynng** over the NNG
C library it bundles, which is **1.11.0** in the repository virtualenv (§1). Where pynng is absent the module
skips with its install command in the skip message. Every pynng call is blocking and runs
in a worker thread through `asyncio.to_thread`, because a blocking C call on the event-loop
thread would deadlock against the coroutine it waits for.

| Test | Pairing | Which side is this binding | Transport |
| --- | --- | --- | --- |
| `test_the_c_library_is_the_one_this_test_claims` | — | — | asserts `nng_version()` is 1.x, so the peer is named rather than assumed |
| `test_a_request_from_the_c_library_is_answered_by_this_binding` | REQ/REP | REP, **bound** (the C library dials) | `tcp://127.0.0.1:0` |
| `test_a_request_from_this_binding_is_answered_by_the_c_library` | REQ/REP | REQ, **dialling** (the C library listens) | loopback `tcp` |
| `test_a_publication_from_the_c_library_is_filtered_by_this_subscriber` | PUB/SUB | SUB, dialling — and the prefix filter *and* the `discarded` count are asserted, not just arrival | loopback `tcp` |
| `test_work_pushed_by_this_binding_is_pulled_by_the_c_library` | PUSH/PULL | PUSH, dialling | loopback `tcp` |
| `test_a_survey_from_the_c_library_is_answered_by_this_respondent` | SURVEYOR/RESPONDENT | RESPONDENT, dialling | loopback `tcp` |

**REQ/REP is exercised in both roles and on both sides of the bind**; PUB/SUB, PUSH/PULL and
SURVEYOR/RESPONDENT are exercised in one role each. **Nothing disagreed** in the recorded
run: all six pass on CPython 3.13 and 3.14t.

**The suite is 204 collected tests in two tiers** (`tests/unit/`: **115**, run under `pytest-socket` with
sockets disabled and no per-test time limit; `tests/integration/`: **89**, loopback, `ipc://` paths and
`inproc://` names). Of the 89, 6 need `pynng` and 7 need the `openssl` command line (the throwaway certificates of
`tls_material.py`, since the package has no `cryptography` dependency); the other 76 need nothing. The recorded
runs, each of both tiers: CPython 3.13 **204 passed**, free-threaded CPython 3.14t **204 passed**, PyPy 3.11
**198 passed, 1 skipped** (the interop module, `pynng` does not build there). `package.sh` builds the `py3-none`
wheel, refuses a name that is not, installs it into a fresh virtualenv and runs `smoke.py` with `PATH` scrubbed to
`/usr/bin:/bin`, so "the wheel needs no Rust toolchain" is established rather than expected. Neither tier has a
time limit (`AGENTS.md`: the CI job budget is the hang guard).

What the suite exercises beyond the interop (all this binding on both sides):

- the TLS handshakes of §3 in both roles on both surfaces — a trusted server, an untrusted authority
  (`EPEERAUTH`), a certificate for another name, a client certificate the listener requires and what it then reads
  off the pipe (`test_tls.py`);
- the pipe-event gate: an `add_pre` question accepted and the pipe told of afterwards, one rejected with its cause
  reaching the dial, one left unanswered until its bound, a cancelled wait that loses nothing, the blocking
  iterator on a thread of its own (`test_pipes.py`);
- raw sockets and the device on both surfaces (`test_raw.py`), per-endpoint receive limits (`test_endpoints.py`),
  the shutdown report and a drop ending a blocked thread's wait (`test_lifecycle.py`);
- the waits of a loop that cannot watch a descriptor, forced on Linux by making `proactor` answer yes
  (`test_proactor.py`).

What the interop does **not** cover, named rather than implied:

- **PAIR v0, PAIR v1 and BUS against the C library.** They are covered only between two
  sockets of this binding (`tests/integration/test_sockets.py`). A hop-count or PAIR-v0 header
  disagreement with NNG would not be caught here.
- **`ipc://` and `inproc://` against the C library.** All six tests use loopback TCP.
  `inproc://` cannot cross implementations by construction; `ipc://` could and is not tested.
- **TLS against the C library.** Both sides of every TLS test are this package; pynng's bundled build is not
  asked for a certificate.
- **The synchronous surface against pynng.** `tests/integration/test_sync.py::test_the_two_surfaces_talk_to_each_other`
  crosses `weida_nng.sync` with `weida_nng`, which proves one implementation underneath, not
  the C library's agreement.
- **Any cost measurement.** There is no `roundtrip_cost.py` for this binding, so unlike
  [`zmq-py.md`](zmq-py.md) §8 this document quotes no microseconds.
- **Windows.** The Proactor path is forced on Linux; nothing here ran on Windows (WP-31 runs the packages on the
  four platforms).

## 9. Deliberate deviations, and bounds NNG does not have

1. **Two coroutines may use one socket at once** — *unlike* this workspace's ZeroMQ binding
   ([`zmq-py.md`](zmq-py.md) §9.1), and not a limitation here. A `weida-nng` socket's `send`
   and `recv` take `&self` and the socket is `Sync`, so a receive parked on an empty socket
   does not hold it against a send: `tests/integration/test_sockets.py::test_two_coroutines_may_use_one_socket_at_once`.
   Where a protocol *does* need one transaction at a time it says so per **context**, with
   `ESTATE`, which is SP's own answer — `test_contexts.py::test_a_context_that_answers_out_of_turn_is_refused_and_its_neighbour_is_not`.
2. **Every call that can wait is a coroutine**, including `dial`, `listen` and
   `Context.shutdown`. `dial_nowait`, `send_nowait` and `recv_nowait` are synchronous because
   they never wait. A cancelled task leaves the socket usable —
   `test_a_cancelled_receive_leaves_the_socket_usable`.
3. **Seconds, not milliseconds**, for every duration, with `None` where NNG writes
   `NNG_DURATION_INFINITE` (§5). pynng takes milliseconds as integers. A duration no clock can hold (negative,
   NaN, infinite, past what the C type holds) is `EINVAL` at the line that wrote it, the class the library itself
   uses, and not a `ValueError`.
4. **A payload is `bytes`**, both ways, and a `str` is refused rather than encoded (§2).
5. **The synchronous surface implements nothing.** `weida_nng.sync` is the same eleven protocols and the same three
   context classes: `ContextBase`, `EndpointBase` and the mixins of `_connection.py` start every operation, decode
   its result and read every getter, and the two surfaces add only the waiting (`op.result()` against `await
   op.result_async()`). No protocol behaviour exists twice, which is why the two surfaces cannot disagree and why a
   `sync` socket and an asyncio socket exchange a message in the suite
   (`test_the_two_surfaces_talk_to_each_other`; `tests/unit/test_surfaces.py` asserts which methods are
   coroutines on one and not the other, and that the value classes and the exceptions are the same objects in
   both). **The GIL is released** — cffi releases it around every C call, and the blocking waits are C waits, of
   at most 100 ms per try so that a `drop()` on another thread lands ([`crates/py/shared/README.md`](../../crates/py/shared/README.md),
   "Handles and threads") — so one thread parked in `recv` does not stop another (`test_a_blocked_thread_does_not_hold_the_gil`), and no
   asyncio loop exists in such a process (`test_no_event_loop_is_running_while_this_suite_runs`). Ctrl-C ends a wait
   (`test_ctrl_c_ends_a_receive_with_no_peer_and_no_deadline`).
6. **`weida_nng.sync.Context` is the owned constructor, as the asyncio one is.** Both have the same constructor and
   the same six properties now (`max_sockets`, `worker_threads`, `close_budget`, `socket_count`, `closed`,
   `shutdown`); the PyO3 binding's synchronous one had four. Neither has `current()` or `sharing(other)` (§9.9).
7. **Failures are classes, not numbers** — **23** exception classes under `weida_nng.NngError`, one per
   `weida_nng::Error` variant, each carrying `errno`, `cause` and `condition` (NNG's name for it, `"NNG_ESTATE"`),
   plus **three for the C ABI's own codes** that have no NNG name: `InvalidArgument` (also a `ValueError`: a value
   the ABI refuses before the library sees it), `Closed` (the object was dropped) and `Panic`. The ABI's `EAGAIN`,
   the caller's own wait giving up, is `ETIMEDOUT`, and its `EINTR` is `EINTR`. **Four of the library's variants are
   named like ABI codes and mean something else** (`docs/c/nng.md`, "Errors"): the classes are named for NNG, so
   `WEIDA_NNG_EOBJECT_CLOSED` is `ECLOSED`, `WEIDA_NNG_EINVALID_VALUE` is `EINVAL`, `WEIDA_NNG_EWOULD_BLOCK` is
   `EAGAIN` and `WEIDA_NNG_EINTERRUPTED` is `EINTR`, and `Closed` and `InvalidArgument` are the ABI's own
   (`tests/unit/test_errors.py`). The table is derived at import from the header's `WEIDA_NNG_E*` constants, and a
   constant with no class fails the import — a variant added to the library and not here is an `ImportError`
   rather than an errno that silently arrives as the base class. pynng has **31** classes under
   `pynng.NNGException`; the nine it has that this does not are `ENOMEM`, `EBUSY`, `ENOSPC`, `EEXIST`, `ECRYPTO`,
   `ENOARG`, `EAMBIGUOUS`, `EBADTYPE` and `EINTERNAL` — conditions of the C implementation the Rust library has no
   variant for — and the one this has that pynng does not is `ESYSERR`. `cause` is the library's text without its
   `NNG_E...: ` prefix, which is `condition`.
8. **Bounds NNG does not have**, all inherited from the library, all settable, all readable from Python as module
   constants (§5): pipes per socket (`max_pipes`, 1024), addresses one name may resolve to (`max_addresses`, 8),
   sockets per context (`max_sockets`, 1023), queue depth (`MAX_QUEUE_DEPTH`, 8192), and the handshake timeout,
   which NNG has no option for at all. [`nng.md`](nng.md) §9 lists them with their reasons.
9. **Two defaults differ from NNG**, both inherited and both settable back: `NNG_OPT_RECVMAXSZ` is 1 MiB where
   NNG's is unlimited (`0` is unlimited), and a context's close budget is finite (1 s, `DEFAULT_CLOSE_BUDGET`)
   where `nng_close` waits for its own drain ([`nng.md`](nng.md) §9).
10. **`shutdown` reports rather than raises.** `await ctx.shutdown()` answers how many sockets were still open when
    the budget ran out — a number to log or retry against, because a peer that will not go away is not that call's
    failure. A second call answers the same number. Shutdown consumes the C context handle (R6): a socket made
    before it stays an object, and a socket made after it is refused with `ECLOSED`
    (`test_lifecycle.py::test_a_shutdown_reports_the_sockets_still_open_and_refuses_new_ones`).

### 9.1 TLS is present, and the trust is the caller's

`weida_nng.Tls(ca, *, cert, key, server_name, auth_mode)` is the library's one `TlsConfig` for both roles: a
listener needs a certificate and a key, a dialler needs an authority, and which of the three a socket needs is
judged when it dials or listens (`weida_nng_tls_config_validate`), because the same value serves both. There is
no default trust store: a dialler that verifies must be given the authorities it trusts, and **the default
`auth_mode` is the library's `AuthMode.REQUIRED`**, which needs an authority even on a listener, so a server that
asks no client for a certificate says `auth_mode=AuthMode.NONE` (the library's refusal reads "NNG_OPT_TLS_AUTH_MODE
is Required and no CA is configured"). The CA is checked as PEM where the object is written (`EINVAL`); paths are
read at construction, because the library takes PEM and files are the caller's. The key is write only
(`EWRITEONLY` in the library): there is no attribute for it, `has_key` says one was given, and the library's copy
is wiped when it is dropped. What the library cannot change is that `TlsConfig::key_pem` is a plain `Vec<u8>` in
the Rust crate, not wiped when the socket options holding it are dropped ([`../c/nng.md`](../c/nng.md), a finding
for `weida-nng`); Python's own copy of the key bytes is an immutable `bytes` object the package does not wipe.

### 9.2 What a refusal looks like for a certificate

A server whose certificate the dialler does not trust, or one issued for another name, fails the **dial** with
`EPEERAUTH`; a listener that requires a client certificate and a dialler that has none fails the dial with
`EINVAL` whose cause carries the peer's TLS alert (`CertificateRequired`), because the alert is what the library
holds — `test_tls.py`. Nothing becomes a pipe in either case.

### 9.3 Receives lose nothing, on every protocol

The library's receive is a try (R3a) and a take that gives up stays in flight in the handle, so a timeout loses
nothing. What Python can still lose is a take that finished in the instant its waiter was cancelled: `Receives`
keeps that message and hands it out first on the next receive (`_connection.py`, as `_events.py` does in the
reference package). **The PyO3 binding kept the message only for PULL, SUB, PAIR and BUS**, and dropped it for
REQ, REP, SURVEYOR and RESPONDENT, on the argument that the request or reply belonged to a transaction whose state
the receive had already advanced. The conservative reading of the C ABI is the other one: by then the message is
the library's, handed over, and the state it advanced is the state the next receive continues from; keeping the
message and giving it back first leaves the transaction exactly where the library left it. Both directions are
recorded in §9.9.

### 9.4 No error class for what NNG does not say

A receive made with `recv_nowait` that has nothing to take is `EAGAIN`, NNG's own word (`EWOULD_BLOCK` of the
library). The *caller's wait giving up*, which only a call with a deadline of its own can reach, is `ETIMEDOUT`
(`sync.PipeEvents.recv(timeout=...)`): the two are different failures of different calls and have different
classes. A `send_nowait` on a socket that has been closed answers the library's `ETIMEDOUT` ("no peer can accept a
message right now"), not `ECLOSED`, as a non-blocking send always did.

### 9.5 The shape of the surfaces

The asyncio classes are the top-level names of the package, as in the PyO3 binding; `weida_nng.sync` is a real
submodule, importable under both spellings. The three handles that differ are the contexts and sockets and the
pipe-event stream (`PipeEvents`, `sync.PipeEvents`); every value class and the exception family is shared.

### 9.6 What a Python caller does not get

- **No second reactor to share** (§9.9), and no ambient one.
- **No polyamorous PAIR v1.**
- **The BUS extras and `implicit_context`** (§6); the counters are present.
- **No dialler or listener objects** (§6).

### 9.7 Open questions

1. **The pynng column of the interop is unpinned** (§1): `0.9.0` over NNG `1.11.0` is what the repository
   virtualenv holds, and nothing fixes it.
2. **Windows is not run.** The Proactor path is forced on Linux (`test_proactor.py`); WP-31 runs the packages on
   the four platforms.
3. **TLS is not measured against the NNG C library**, only between two sockets of this package (§8).
4. **Whether the pipe-event handler should be served during other waits.** See §9.8.

### 9.8 The pipe-event gate: the shape, and why

The library's `PipeCallback` is a synchronous callback and cannot cross a C ABI; `docs/c/nng.md` makes it a queue
with a capacity and a bound, in which `AddPre` is a question and `AddPost`/`RemPost` are told. The shape chosen is
the conservative one and the smaller change: **a stream of events the application iterates**, with the verdict on
the event (`accept()`, `reject(cause)`), and the stream is a try handle shared by both surfaces
(`_pipes.PipeEventsBase`). The alternative is the reference package's authenticator shape: a callable passed in and
served *while an operation is awaited*, with both descriptors in one wait. It is not offered, for a reason that is
particular to this protocol: an `AddPre` question arrives when a connection does, which for a listener is *after*
`listen` has returned, at no operation anyone is awaiting, so a handler served only during waits would answer
some questions and not others, and one served during every wait would put the queue into the receive path of every
socket. So whoever iterates the stream answers, and **the C library's rule holds and is documented on the
class**: a task that awaits a dial or a listen and is also the only one that could answer deadlocks it until the
question's bound rejects the pipe, so the stream is iterated by its own task (asyncio) or thread (blocking). The
bound (`bound=` seconds, default the handshake timeout's default, `_connection._DEFAULT_BOUND`) makes that
deadlock a rejected pipe and not a hang. A queue is installed once per socket (`ESTATE` otherwise) and removed by
`events.close()`, which also ends a waiting iteration: dropping a queue while it is installed would reject every
new pipe (the library fails closed), so the socket keeps the queue alive, removes the gate before it drops it, and
`events.close()` does the same in the other order. If a handler served during waits is wanted, it is an additive
`admit=` keyword on `pipe_events`; nothing here forecloses it.

### 9.9 What changed from the PyO3 binding

Every case of the PyO3 binding's suite is kept (moved between tiers where it needs no socket: `test_options.py`
splits into `tests/unit/test_options.py` and `tests/integration/test_refusals.py`); what each deliberate change
asserts differently is a row here.

| Change | Why |
| --- | --- |
| cffi over `libweida_nng`; a `py3-none-<platform>` wheel, not `abi3` | the C ABI is the boundary ([0045](../decisions/0045-the-c-abi-is-the-boundary.md)); the wheel carries the library |
| `Context.current()` raises `ESTATE` as before; **`Context.sharing(other)` raises `ENOTSUP`** where it made a second context on the first's reactor | the C ABI has `weida_nng_context_owned` and `_owned_with` only, one reactor per context (plan README, rule 5). Two `inproc://` namespaces and two ceilings over one thread pool cannot be built from it, and returning the same context would be a context with the wrong ceiling |
| `Context.shutdown` consumes the C handle; a second call answers the first's number; a socket made afterwards is `ECLOSED` | R6; the PyO3 `shutdown` was idempotent on a clone |
| a cancelled receive hands back the message it had taken on REQ, REP, SURVEYOR and RESPONDENT too | §9.3 |
| `SocketOptions` attributes are read back from the library, and every keyword has one | §5; the PyO3 binding had thirteen getters |
| `SocketOptions(tls=Tls(...))`, `Tls`, `AuthMode`; `tests/integration/test_refusals.py::test_a_tls_endpoint_with_no_tls_configured_is_refused` replaces `test_a_tls_endpoint_is_refused_because_this_binding_configures_none` and asserts the same `EINVAL` naming TLS, then also the listen | the library has the transport; the PyO3 binding had no certificate API (§3) |
| `dial(url, options)` and `listen(url, options)`; `EndpointOptions` | per-endpoint options (§5) |
| `RawSocket`, `Message`, `device`, `PROTOCOLS` | raw mode and `nng_device` (§7) |
| `socket.pipes()`, `PipeInfo`, `socket.pipe_events()`, `PipeEvent`, `PipeEvents` | pipes, credentials, the gate (§4, §6) |
| `EAGAIN` class for `recv_nowait`; `ETIMEDOUT` for the ABI's own `EAGAIN`; three classes (`InvalidArgument`, `Closed`, `Panic`) and the attribute `condition`; `cause` without the `NNG_E...: ` prefix | the ABI's codes and records (§9 item 7, §9.4) |
| `sync.Context` has `worker_threads`, `close_budget`, `closed` too | one `ContextBase` for both surfaces |
| `ctx.drop()` where the PyO3 contexts had `__del__` only | every handle of the package has `drop()` |
| `weida_nng.asyncio`, `version()`, `library_path()`, `combination.py`, `combine.sh` | the reference package's layout |
| `test_no_event_loop_is_running_while_this_suite_runs` stays in `test_sync.py` and `tests/unit/test_surfaces.py::test_no_event_loop_exists_in_this_process` states it for the unit tier | tier move |

### 9.10 What the C library lacked

Nothing: `libweida_nng` already exports everything the package reads and writes, and `header.sh` and the committed
`_cdef.h` are unchanged by this work. The one finding is a docs row, not a change: `weida_nng_option_check` answers a
refused row with the library's message *including* its option name (`NNG_OPT_ZT_HOME: the feature is experimental
...`), which is what `NngOption.refusal` carries.

## 10. The definition of done

The acceptance clauses of the asyncio surface, the synchronous surface and this document, each with its verdict.

| Clause | Verdict | Where |
| --- | --- | --- |
| One Python class per SP protocol with `dial`, `listen`, `close`, `await send`, `await recv` | yes, eleven asyncio classes and eleven synchronous ones | §2 |
| Contexts as their own Python objects, so concurrent requests are concurrent | yes, three classes for the four protocols that have one, two transactions outstanding at once in a test | §2, §6 |
| `NNG_E*` names as distinct exception classes | yes, 23 under one base plus three for the ABI's own codes, derived from the header's constants | §9 item 7 |
| Options refused at configuration time exactly as the Rust table refuses them | yes, `EINVAL` for an impossible value and `ENOTSUP` naming the NNG option | §5 |
| An asyncio REQ/REP round trip and a SUB prefix match, from Python | yes, over all three transports for the round trip | §2, §3 |
| One exchange against the C library, proving the binding on the wire | yes — six tests, REQ/REP in both roles, against NNG 1.11.0 | §8 |
| A synchronous surface with no event loop in the process and no second implementation | yes, over the shared bases, with the GIL released | §9 item 5 |
| Send and receive timeouts turning a stalled exchange into an exception | yes, `ETIMEDOUT` on both surfaces | §9 item 5, `test_sync.py` |
| TLS, configured from Python | yes, both roles, both surfaces, with what TLS verified on the pipe | §3, §4, §9.1 |
| Pipe events as an iterator with a verdict | yes, asyncio and blocking | §6, §9.8 |
| Raw sockets, `device`, per-endpoint options, IPC peer credentials | yes | §4, §5, §7 |
| `develop.sh` passes both tiers on CPython, 3.14t and PyPy 3.11 | yes: 204, 204 and 198 passed with the one skip listed | §8 |
| The wheel builds and runs with no Rust toolchain | yes: `package.sh`, `smoke.py` with `PATH` scrubbed | §8 |
| `weida`, `weida-native-full` and `weida-nng` share one `libweida_full` | yes: `combine.sh` builds the three wheels, `combination.py` shows both packages loading the one `libweida_full` and using it, and the unit tier (115) passes there; the unit tier also passes in an editable install under `WEIDA_NATIVE_FULL=1` | §8 |
| Which C release each claim was measured against | yes, and the pynng version is recorded as **unpinned** | §1 |
| No row says "partial" | yes: §3, §6 and §9.6 name what a caller does not get | §3, §6, §9.6 |

## 11. Sources, and the commands behind every count

- Code: `crates/nng/weida-nng-py/src/weida_nng/` (§1.1 names each module) with `pyproject.toml` and `hatch_build.py`
  for the wheel, and `crates/nng/weida-nng-c` with [`../c/nng.md`](../c/nng.md) for the library. The Rust library:
  `crates/nng/weida-nng/src/` (`optiontable.rs`, `options.rs`, `engine.rs`, `raw.rs`).
- Tests: `crates/nng/weida-nng-py/tests/unit/` and `tests/integration/` (`conftest.py` holds the certificate
  fixture and `run`, `tls_material.py` the certificates, `waits.py` the reporting waits); `smoke.py` and
  `combination.py` for the wheel; `develop.sh`, `package.sh` and `combine.sh` for how each is run. `develop.sh`
  installs `pynng`, the interop peer.
- pynng's surface is read from the copy in the repository virtualenv:
  `.venv/lib/python3.14t/site-packages/pynng/` — `nng.py`, `exceptions.py`, `tls.py`, `__init__.py`.

Every count in this document, with the command that produces it:

| Claim | Command | Result |
| --- | --- | --- |
| The peer's versions (§1, §8) | `.venv/bin/python -c "import pynng; print(pynng.__version__, pynng.ffi.string(pynng.lib.nng_version()).decode())"` | `0.9.0 1.11.0` |
| Collected tests, unit tier (§8) | `./crates/nng/weida-nng-py/develop.sh tests/unit --collect-only -q` | **115** |
| Collected tests, integration tier (§8) | `./crates/nng/weida-nng-py/develop.sh tests/integration --collect-only -q` | **89**, 6 of them needing `pynng` and 7 `openssl` |
| Eleven socket classes (§2) | `grep -cE '^class [A-Za-z0-9]+Socket\(' crates/nng/weida-nng-py/src/weida_nng/asyncio.py` and the same on `sync.py` | 12 each: the eleven and `RawSocket` |
| Three context classes (§2) | `grep -cE '^class [A-Za-z]+Context\(' crates/nng/weida-nng-py/src/weida_nng/asyncio.py` | 3 |
| 23 exception classes and three for the ABI (§9 item 7) | the `NNG` and `ABI` lists of `tests/unit/test_errors.py` | 23 and 3 |
| 31 pynng exception classes (§9 item 7) | `grep -c '^class [A-Za-z]*(NNGException):' .venv/lib/python3.14t/site-packages/pynng/exceptions.py` | 31 |
| Nineteen option keywords and `tls` (§5) | the signature of `SocketOptions.__init__` in `_values.py` | 19 and `tls` |
| 50 option rows, 34 honoured, 16 refused (§5) | `tests/unit/test_options.py::test_the_table_is_the_librarys_fifty_rows_honoured_and_refused` | 50, 34, 16 |
| pynng's transports (§3) | a listen attempt per scheme through `.venv/bin/python` against `pynng.Pull0` | `ws`, `wss`, `tls+tcp`, `inproc`, `ipc`, `abstract` accepted; `udp` raised `NotSupported` |
| NNG's protocol names (§2) | `protocol_name` read from each of pynng's eleven classes | `pair` for `Pair0`, where this binding answers `pair0`; the other ten agree |
| The recorded runs (§8) | `./develop.sh -q -rs` on CPython 3.13 (`UV_PYTHON=3.13`), 3.14t and PyPy 3.11 (`UV_PYTHON=pypy3.11`), one `WEIDA_PY_VENV` each | 204 passed; 204 passed; 198 passed, 1 skipped |

- Decisions: [0014](../decisions/0014-parallel-libraries.md) §2 (asyncio first, the synchronous surface second and
  over the same code, the bytes boundary), [0013](../decisions/0013-competitor-libraries.md) §4.4 (options
  honoured or refused at configuration time, no second implementation in the binding) and §4.7 clause 6 (no
  "partial"), [0045](../decisions/0045-the-c-abi-is-the-boundary.md) (the C ABI is the boundary).
- The library's own parity table: [`nng.md`](nng.md) — §2 protocols, §3 transports, §4 mechanisms, §5 the 50 option
  rows, §6 pipes and events, §7 raw mode and `nng_device`, §9 bounds. The protocol sheet it cites:
  [`../research/nanomsg-nng.md`](../research/nanomsg-nng.md).

**What this document does not check, stated rather than guessed:**

1. **The pynng version is unpinned.** `0.9.0` over NNG `1.11.0` is what the repository virtualenv holds; nothing in
   the repository fixes it, and the suite asserts only `1.x`. Any §8 claim is a claim about that build.
2. **The pynng probes of §3 record that pynng's bundled build accepted a `listen` call** on `ws://`, `wss://`
   and `tls+tcp://`, not that a handshake completes on them. Only `udp://`'s refusal is a completed negative.
3. **The counts of §8 are the runs of the day the package was written**, from the commands above; the CI's
   four-platform runs are WP-31's.
