# NNG for Erlang and Elixir (`crates/beam/weida_nng`, against the C ABI `libweida_nng` and the Python package `weida_nng`) — feature parity

## 1. What a row means

The package is one OTP application, `weida_nng`, built with rebar3: a NIF written in C against
`weida_nng.h` (`c_src/weida_nng_nif.c`) and the module `weida_nng` on top, which Elixir calls as
`:weida_nng`: the Scalability Protocols of `crates/nng/weida-nng` over its C ABI `libweida_nng`
([nng-c.md](nng-c.md), [../c/nng.md](../c/nng.md)). It has two references, and every row is read
against both:

- the **C ABI**: every function of `weida_nng.h` is mapped here or has a row in §9 saying why
  not. As in [weida-beam.md](weida-beam.md), the API is one function per C function, named like
  it without the `weida_nng_` prefix, with a trailing timeout on every waiting function;
- the **Python package** `weida_nng` ([nng-py.md](nng-py.md)), which is the API reference: its
  classes, methods and options are here in Erlang idiom (`{ok, _} | {error, Map}`, maps for
  options and values, binaries for bodies, processes and messages for what Python does with an
  async iterator), and every deliberate difference is a row of §7.

The protocol-level parity against NNG itself is [nng.md](nng.md) and is not repeated. The
JavaScript and JVM packages ([nng-js.md](nng-js.md), [nng-jvm.md](nng-jvm.md)) made the same
choices where Erlang has the same reasons. Verdicts are **present** (with the test), **refused**
(with the reason) or **absent** (with the reason); there is no "partial".

The machinery every BEAM application shares (waiting, handles, attachments, the request-queue
guard `weida_core:serve/6`, the TLS terms of `weida_core_tls`, the loader rule, the application
contract) is `weida_core` and [crates/beam/shared](../../crates/beam/shared/README.md);
[weida-beam.md](weida-beam.md) §2 to §5 describe it and hold here unless a row below says
otherwise.

The tests are EUnit modules in `test/`: 67 unit tests (`weida_nng_errors_tests`,
`weida_nng_options_tests`, `weida_nng_values_tests`, `weida_nng_surfaces_tests`,
`weida_nng_load_tests`: the error vocabulary, the option table, values and TLS terms, NNG's
direction table at the call, contexts; no socket beyond `inproc://`) and 86 integration tests
(`*_io_tests`: sockets, contexts, lifecycle, pipes and pipe events, raw sockets and `device`,
refusals, endpoints, TLS with certificates from the `openssl` command line, and interop against
pynng). No test has a time limit and none asserts a wall-clock bound. `smoke.exs` runs from
Elixir, `combination/weida_nng_combination.erl` in the combination of every application (§8).

**Which peer.** The library has both sides of every protocol, so every test but six runs two
sockets of this package against each other. The six of `weida_nng_interop_io_tests` run
**pynng** (which bundles and builds the NNG C library, asserted to be 1.x) as a subprocess through
`uv run --offline --no-project --with pynng python`, the scenarios of the JavaScript package's
`test/integration/pynng-peer.py` written to a temporary file. Where uv or a cached pynng is
absent the six are skipped with a line naming the command that fills the cache.

### 1.1 How the package is built

`c_src/weida_nng_nif.c` and `c_src/glue.h` (what the shared C side needs of `libweida_nng`) are
compiled with `crates/beam/shared/c_src` against the loader stub `weida_nng_dyn.h`: the NIF
links no weida library and opens `libweida_full` of `weida_native_full` when that application is
present at this version, else the `libweida_nng` in its `priv/<platform>/`. `c_src/kinds.txt`
lists the 61 handle kinds (the context and its shutdown op, the pipe-event queue and its event,
the device op, and for each socket type its socket, dial, listen and send ops, a context and its
send op where the type has contexts, the raw socket and its ops). A handle carries its kind, and
one NIF per shared C function name (`socket_send`, `socket_recv`, `socket_dial`, ...) switches on
it over the capability lists of the socket types, so a call a socket type does not have is
`badarg` before C is reached (NNG's direction table at the call). Every call passes
`timeout_ms = 0`. What a call hands out and the package only reads (pipe infos, options read
back, a pipe event's kind and pipe, subscriptions, counters, a text) is copied into Erlang terms
in the same NIF call and dropped. A value the package builds (the socket options, the TLS
configuration, the endpoint options, the context configuration) is built by one NIF call from
all of its fields, used by the call that needs it, and dropped. Each value read out through an
out-pointer is read in a statement after the call that wrote it.

## 2. Functions

| C ABI | Erlang (`weida_nng`) | Python | Verdict |
| --- | --- | --- | --- |
| `weida_nng_context_new`, `_owned`, `_owned_with`, the context config | `context_new/0,1` (map: `max_sockets`, `worker_threads`, `close_budget_ms`), `context_owned/1` | `Context(...)` | present (`weida_nng_surfaces_tests`) |
| `weida_nng_context_current`, `_sharing` | `context_current/0` ('ESTATE'), `context_sharing/1` ('ENOTSUP') | `Context.current()`, sharing | present, refused as in Python: no ambient reactor on the BEAM |
| `weida_nng_context_socket_count`, `_is_closed`, `_max_sockets`, `_worker_threads`, `_close_budget_us`, `_max_inproc_name_bytes` | `context_*` of the same names | `Context` properties | present |
| `weida_nng_context_shutdown` and its op | `context_shutdown/2` → `{ok, OpenSockets}`; consumes the context (R6) | `await ctx.shutdown()` | present (`weida_nng_lifecycle_io_tests`) |
| `weida_nng_<type>_socket_new` (11 types) and `_with` | `req_socket_new/1,2`, `rep_`, `push_`, `pull_`, `pub_`, `sub_`, `pair0_`, `pair1_`, `surveyor_`, `respondent_`, `bus_socket_new` | `ReqSocket(ctx, options)`, ... | present |
| `weida_nng_raw_socket_open` | `raw_socket_open/2,3` (protocol name or constant) | `RawSocket` | present (`weida_nng_raw_io_tests`) |
| `weida_nng_socket_dial`, `_listen`, `_with` endpoint options, their ops | `socket_dial/3,4`, `socket_listen/3,4` → `{ok, Url}` (the bound URL) | `dial`, `listen` | present |
| `weida_nng_socket_dial_nonblocking` | `socket_dial_nonblocking/2` | `dial(..., block=False)` | present |
| `weida_nng_<type>_socket_send` and its op; PUB/BUS broadcast | `socket_send/3` (`ok`; `{ok, #{queued, dropped}}` for PUB and BUS; `{ok, Pipe}` for a raw socket) | `send` | present |
| `weida_nng_<type>_socket_try_send` | `socket_try_send/2` (PUSH, PAIR v0 and v1) | `send_nowait` | present |
| `weida_nng_<type>_socket_recv` | `socket_recv/2`, `socket_recv_nowait/1` ('EAGAIN', PULL, SUB, PAIR v0, BUS) | `recv`, `recv_nowait` | present |
| `weida_nng_<type>_socket_context`, the implicit context | `socket_context/1`, `socket_implicit_context/1` | `context()`, `implicit_context` | present (`weida_nng_contexts_io_tests`) |
| `weida_nng_<type>_ctx_id`, `_send`, `_recv` | `ctx_id/1`, `ctx_send/3`, `ctx_recv/2` | `Ctx` | present |
| pipe count, pipe infos, protocol, options read back, close | `socket_pipe_count/1`, `socket_pipe_infos/1`, `socket_protocol/1`, `socket_options/1`, `socket_close/1` | `pipe_count`, `pipes()`, `protocol`, `options`, `close()` | present (`weida_nng_pipes_io_tests`) |
| per-type readings and counters | `req_socket_resend_time_us/1`, `surveyor_socket_survey_time_us/1`, `surveyor_socket_discarded_late/1`, `pair1_socket_max_ttl/1`, `pair1_socket_dropped_over_ttl/1`, `socket_dropped/1`, `sub_socket_discarded/1` | attributes | present |
| SUB subscriptions | `sub_socket_subscribe/2`, `sub_socket_unsubscribe/2`, `sub_socket_subscriptions/1` | `subscribe`, ... | present |
| raw `send_to`, `send_to_all`, `send_to_all_excluding` | `raw_socket_send_to/4`, `raw_socket_send_to_all/2`, `raw_socket_send_to_all_excluding/3` | `RawSocket` methods | present |
| `weida_nng_device` and its op | `device/3` → `{ok, #{forwarded, dropped}}` | `device` | present |
| `weida_nng_socket_notify`, the pipe queue, `pipe_event_accept`, `_reject` | `socket_pipe_events/2,3`, `socket_pipe_events_close/1`, `pipe_event_accept/1`, `pipe_event_reject/1,2`, `pipe_event_answered/1`, `pipe_queue_dropped/1`, `pipe_queue_set_bound_ms/2` | `pipe_events()` | present (§5) |
| options validation, option table, TLS config | `socket_options_validate/1`, `socket_options_validate_for/2`, `tls_config_validate/2`, `options/0`, `option/1` | `SocketOptions`, `OPTIONS`, `Tls` | present (`weida_nng_options_tests`, `weida_nng_values_tests`) |
| constants, protocols, `strerror`, version | `constants/0`, `constant/1`, `protocols/0`, `strerror/1`, `version/0`, `library_path/0`; `include/weida_nng.hrl` | module constants | present |
| `_drop` of every handle | `drop/1`; a collected handle is dropped too | `close()`, GC | present |
| the ops (`*_op`) | not exposed: a function starts its op, waits, and drops it when the wait ends | internal | refused: an op is the C caller's way to wait |

## 3. Errors

A failure is `{error, #{kind, code, message, condition}}`: `code` is the atom of the C status
(the constant's name after `WEIDA_NNG_E`, lower case: `state`, `timedout`, `object_closed`, ...),
`kind` is the Python class name (`'ESTATE'`, `'ETIMEDOUT'`, `'ECLOSED'`, ..., the 23 of NNG's
errno family), `condition` NNG's name (`<<"NNG_ESTATE">>`), and `message` the library's text
without the `"<condition>: "` it starts with. The four codes whose names read like an ABI code
map to the NNG name (`object_closed` → `'ECLOSED'`, `invalid_value` → `'EINVAL'`,
`would_block` → `'EAGAIN'`, `interrupted` → `'EINTR'`); the ABI's own codes are `again` →
`'ETIMEDOUT'` (the caller's own timeout passed, which loses nothing), `inval` →
`'InvalidArgument'`, `closed` → `'Closed'` (a dropped handle), `panic` → `'Panic'`; a code this
package does not know is `'NngError'` with the number. A term of the wrong shape (a negative
duration, a key the map does not have, a call the socket type does not have) is `badarg`, never
a C call. Tests: `weida_nng_errors_tests`.

## 4. Waiting

Every waiting function takes a trailing `Timeout` (`infinity` or milliseconds): `context_shutdown`,
`socket_dial`, `socket_listen`, `socket_send`, `socket_recv`, `ctx_send`, `ctx_recv`,
`raw_socket_send_to`, `device`. The wait is `weida_core`'s: no NIF call blocks a scheduler, a
process blocked in a receive does not stop another, two processes use one socket at once, and a
timeout that passes or a waiting process that exits cancels the op without losing a message (a
take the library started is finished by the next receive). `socket_recv/2`'s own timeout is code
`again`; the socket's `recv_timeout_ms` is code `timedout`. Tests:
`weida_nng_sockets_io_tests`, `weida_nng_contexts_io_tests`.

## 5. Pipe events

`socket_pipe_events(Socket, To[, BoundMs])` installs the library's pipe-event queue on the socket
and makes `To` (a pid or a registered name) receive each event as
`{weida_nng_pipe_event, Queue, {ok, Event}}`, `Event` being
`#{kind := add_pre | add_post | rem_post, pipe := PipeInfo}`; an `add_pre` event is a question
the process answers with `pipe_event_accept/1` or `pipe_event_reject/2` from any process, while
the dial or listen that made the pipe waits. The queue is served by `weida_core:serve/6`, so the
events arrive while every other wait of the node runs. An unanswered question is rejected by the
library when `BoundMs` (default 10000, the handshake timeout) runs out. When `To` exits, every
held and later question is rejected with "the pipe-event process exited: Reason", and the dial's
or listen's 'EPEERAUTH' carries `cause => Reason`. The end is
`{weida_nng_pipe_event, Queue, {error, Closed}}`, after `socket_pipe_events_close/1` or once the
socket was dropped (the queue is attached to the socket). One queue per socket: a second is
'ESTATE'. Tests: `weida_nng_pipes_io_tests`.

A socket is a handle like any other: collected once no live code refers to it, and dropped with
the queue attached to it ([crates/beam/shared](../../crates/beam/shared/README.md), "Handles and
the garbage collector"); the tests hold their handles until they end (`test/weida_nng_io.erl`,
`held/1`).

## 6. Options

The socket options are one map (`recv_max_size`, `send_depth`, `recv_depth`, `send_timeout_ms`,
`recv_timeout_ms`, `reconnect_min_ms`, `reconnect_max_ms`, `max_pipes`, `handshake_timeout_ms`,
`max_addresses`, `max_pipes_per_peer`, `max_tls_handshakes`, `message_timeout_ms`,
`idle_timeout_ms`, `sub_prefer_new`, `resend_time_ms`, `max_ttl`, `survey_time_ms`, `subscribe`,
`tls`), refused at configuration time (`socket_options_validate/1`, the socket's constructor:
`send_depth` on REQ names `NNG_OPT_SENDBUF`, `subscribe` on a non-SUB names
`NNG_OPT_SUB_SUBSCRIBE`). They read back (`socket_options/1`, `socket_options_validate/1`) with
durations in microseconds (`_us`) and `undefined` for none. The endpoint options of
`socket_dial/4` and `socket_listen/4` are `#{recv_max_size}`. TLS is
`#{ca, identity, server_name, auth_mode => none | optional | required}`, with `ca` and
`identity` in the forms of `weida_core_tls` (PEM, `{cacertfile, Path}`, `{cacerts, [Der]}`, a
list; `{ChainPem, KeyPem}` or ssl's `#{cert, key}`) and read back as
`#{auth_mode, has_ca, has_cert, has_key, has_server_name}`. The option table (`options/0`) is the
library's 50 rows, 34 honoured and 16 refused with the reason. Tests: `weida_nng_options_tests`,
`weida_nng_values_tests`, `weida_nng_refusals_io_tests`, `weida_nng_endpoints_io_tests`,
`weida_nng_tls_io_tests`.

## 7. Deliberate differences from the Python package

| Python | Erlang | Why |
| --- | --- | --- |
| an asyncio and a blocking surface (`weida_nng.sync`) | one module whose functions wait with a trailing timeout | a process waits without blocking a scheduler; one surface |
| durations in seconds as floats | `_ms` integers in, `_us` integers read back | the C ABI's units; no float rounding |
| exception classes | `{error, #{kind, code, message, condition}}` with `kind` the class name | Erlang idiom (§3) |
| `pipe_events()` as an async iterator | messages to a process, answered from any process (§5) | the mailbox is Erlang's stream |
| cancelling a task | the caller's timeout or its exit | Erlang has no task to cancel |
| `close()` and garbage collection | `socket_close/1` closes, `drop/1` releases; collection drops | the handle's two ends of the C ABI |
| `SocketOptions(recv_timeout=-1)` → `EINVAL` | `badarg` | a negative duration is no duration in Erlang |
| the proactor fallback (`test_proactor.py`) | not applicable | the BEAM waits on descriptors on every platform through `enif_select` |
| `Message` objects | `#{header, body}` maps | maps for values |
| message, dialer, listener and endpoint objects | absent, as in the JavaScript and JVM packages | a dial or listen answers its bound URL; the endpoint options are a map |

## 8. Packaging

`rebar3 compile` builds the NIF and copies `libweida_nng` into `priv/<platform>/` from
`WEIDA_LIB_DIR`; `crates/beam/shared/check.sh` checks the application on the default tier (unit
tests, the in-process smoke) and the ci tier (integration tests, `smoke.exs full`,
`package.sh`), and `combine.sh` runs `combination/weida_nng_combination.erl` with every
application in one node: `weida_nng`, `weida` and `weida_native_full` open the one
`libweida_full`, an NNG receive waits while weida's round trip runs, a failing call's record is
read by a second consumer of the same file, and the node maps one weida library. The Hex package
carries prebuilt `priv/` libraries for Linux amd64 and arm64 (`crates/beam/shared/README.md`).

## 9. What is not mapped

| C ABI | Why |
| --- | --- |
| the `*_op_fd`, `*_op_wait`, `*_op_drop` functions | the wait of §4 calls them; not API |
| `weida_nng_last_error_*` | read by the NIF into every failure (§3) |
| the option and TLS builder setters one by one | the maps of §6 call them in one NIF call |

## 10. Sources

`crates/beam/weida_nng/`, `crates/nng/weida-nng-c/include/weida_nng.h`,
`crates/nng/weida-nng-py/`, [nng-py.md](nng-py.md), [nng-js.md](nng-js.md),
[nng-jvm.md](nng-jvm.md), [weida-beam.md](weida-beam.md), [nng.md](nng.md).
