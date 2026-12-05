# libweida_nng: the nanomsg Scalability Protocols

`libweida_nng` (`crates/nng/weida-nng-c`, header `crates/nng/weida-nng-c/include/weida_nng.h`) is
the C ABI of [`weida-nng`](../libraries/nng.md), the SP protocols: eleven socket types over `tcp`,
`tls+tcp`, `ipc` and `inproc`. It is standalone: no weida in it, and the same functions are in
`libweida_full` next to weida's own. The rules R1 to R13 of [README.md](README.md) hold with
`weida_nng_` in place of `weida_` and `WEIDA_NNG_` in place of `WEIDA_`; this page is the library's
own tables and the decisions its mapping took. What of the Rust crate is mapped, refused or absent
is [libraries/nng-c.md](../libraries/nng-c.md). How the crate is built, and what the other protocol
libraries copy from it, is [implementing.md](implementing.md).

The shape of a program: make a **context** (a reactor, the `inproc://` namespace and the socket
ceiling), make **sockets** on it, **listen** on one and **dial** the other, and send and receive.
Every send is an op, every receive a try, every dial and listen an op; every handle is usable from
any thread (R5).

```c
weida_nng_context *ctx;                weida_nng_context_owned(1, &ctx);
weida_nng_rep_socket *rep;             weida_nng_rep_socket_new(ctx, NULL, &rep);
weida_nng_rep_socket_listen_op *lop;   weida_nng_rep_socket_listen(rep, "tcp://127.0.0.1:0", &lop);
weida_nng_listener *listener;          weida_nng_rep_socket_listen_op_wait(lop, -1, &listener);
weida_nng_req_socket *req;             weida_nng_req_socket_new(ctx, NULL, &req);
weida_nng_req_socket_dial_op *dop;     weida_nng_req_socket_dial(req, weida_nng_listener_url(listener, NULL), &dop);
```

## Handles

| Handle | Rust | Kind | Made by |
| --- | --- | --- | --- |
| `weida_nng_context` | `Context` | the reactor | `weida_nng_context_owned`, `_owned_with` |
| `weida_nng_context_config` | `ContextConfig` | builder | `weida_nng_context_config_new` |
| `weida_nng_socket_options` | `SocketOptions` | builder | `weida_nng_socket_options_new`, a socket's `_options` |
| `weida_nng_endpoint_options` | `EndpointOptions` | builder | `weida_nng_endpoint_options_new`, `_with_recv_max_size` |
| `weida_nng_tls_config` | `TlsConfig` | builder | `weida_nng_tls_config_new`, `weida_nng_socket_options_tls` |
| `weida_nng_pipe_config` | `PipeConfig` | read only | `weida_nng_pipe_config_of`, `weida_nng_socket_options_pipe_config` |
| `weida_nng_message` | `Message` | value | `weida_nng_message_new`, `_from_body`, `_from_parts`, a receive |
| `weida_nng_endpoint` | `Endpoint` | read only | `weida_nng_endpoint_parse`, `weida_nng_dialer_endpoint`, `weida_nng_listener_endpoint`, `weida_nng_pipe_info_endpoint` |
| `weida_nng_dialer`, `weida_nng_listener` | `Dialer`, `Listener` | shared state | a dial or listen op's wait, `_dial_nonblocking` |
| `weida_nng_pipe_info`, `weida_nng_pipe_infos` | `PipeInfo`, `Vec<PipeInfo>` | read only | a socket's `_pipe_infos`, a pipe event |
| `weida_nng_pipe_queue`, `weida_nng_pipe_event` | `PipeCallback` | event queue | `weida_nng_pipe_queue_new`, `_recv` |
| `weida_nng_req_socket`, `_rep_socket`, `_push_socket`, `_pull_socket`, `_pub_socket`, `_sub_socket`, `_pair0_socket`, `_pair1_socket`, `_surveyor_socket`, `_respondent_socket`, `_bus_socket` | the eleven socket types | thread-safe object | `weida_nng_<t>_socket_new` |
| `weida_nng_raw_socket` | `RawSocket` | thread-safe object | `weida_nng_raw_socket_open` |
| `weida_nng_req_ctx`, `_rep_ctx`, `_surveyor_ctx`, `_respondent_ctx` | `ReqCtx`, `RepCtx`, `SurveyorCtx`, `RespondentCtx` | thread-safe object | a socket's `_context`, `_implicit_context` |
| `weida_nng_subscriptions` | `Vec<Vec<u8>>` | read only | `weida_nng_sub_socket_subscriptions` |
| `weida_nng_<t>_socket_dial_op`, `_listen_op`, `_send_op`; `weida_nng_<c>_ctx_send_op`; `weida_nng_raw_socket_send_op`, `_send_to_op`; `weida_nng_device_op`; `weida_nng_context_shutdown_op` | the `async fn`s | ops (R3b) | the matching start function |

A builder is a value under a mutex with one setter per Rust field; the call that takes it copies it,
so it may be changed or dropped afterwards and used again. Releasing is always `_drop`, which does
nothing for NULL. The receive of a socket or context is a **try** (R3a) with a `_recv_fd`.

## The context

| Function | Returns |
| --- | --- |
| `int weida_nng_context_owned(uint64_t worker_threads, weida_nng_context **out)` | 0; `-WEIDA_NNG_EINVALID_VALUE` for 0 workers, `-WEIDA_NNG_ENOFILES` when the OS refuses the threads |
| `int weida_nng_context_owned_with(const weida_nng_context_config *config, weida_nng_context **out)` | as above; NULL is the default configuration |
| `int weida_nng_context_config_set_max_sockets`, `_set_worker_threads`, `_set_close_budget_ms` | 0 |
| `size_t weida_nng_context_socket_count`, `int _is_closed`, `size_t _max_sockets`, `_worker_threads`, `uint64_t _close_budget_us`, `size_t _max_inproc_name_bytes` | `Context::socket_count`, `is_closed`, `config`, `max_inproc_name_bytes` |
| `int weida_nng_context_shutdown(weida_nng_context *ctx, weida_nng_context_shutdown_op **out)` | consumes `ctx` (R6); the op's wait yields `size_t outstanding` |
| `void weida_nng_context_drop(weida_nng_context *ctx)` | |

`Context::owned` only: `Context::new` and `Context::with_handle` take a Tokio runtime a C caller
does not have. The context is the core's `Reactor` with the library's own `Context` made on it, so
its threads block every asynchronous signal (R12), and the reactor shuts down in the background
once the context handle **and every socket, op and queue made from it** are dropped (R13):
dropping the context first is fine. The reactor is a multi-thread runtime whatever the worker
count, which the pipe-event queue's blocking bridge needs. A shutdown is `Context::shutdown`: the
context admits no further socket, then waits, for at most the close budget, for its sockets to be
dropped; `outstanding` is how many were not, a number to log and not an error.

`Context::open_socket`, `SocketSlot` and `SocketId` are the accounting a socket type keeps for
itself: a socket is opened by its own `_new`, and no accessor of the Rust crate reads a socket's id.

## Errors

The codes are the 23 variants of `Error` in declaration order, from 1; the five ABI codes are
`WEIDA_NNG_EAGAIN` 100, `_EINTR` 101, `_EINVAL` 102, `_ECLOSED` 103 and `_EPANIC` 104 (R9). A
failing call returns the negative code and records its failure on the calling thread.

| Variant | Constant | Value |
| --- | --- | --- |
| `ESTATE` | `WEIDA_NNG_ESTATE` | 1 |
| `ETIMEDOUT` | `WEIDA_NNG_ETIMEDOUT` | 2 |
| `ECLOSED` | `WEIDA_NNG_EOBJECT_CLOSED` | 3 |
| `EMSGSIZE` | `WEIDA_NNG_EMSGSIZE` | 4 |
| `ECONNREFUSED` | `WEIDA_NNG_ECONNREFUSED` | 5 |
| `ECONNABORTED` | `WEIDA_NNG_ECONNABORTED` | 6 |
| `ECONNRESET` | `WEIDA_NNG_ECONNRESET` | 7 |
| `EUNREACHABLE` | `WEIDA_NNG_EUNREACHABLE` | 8 |
| `EADDRINUSE` | `WEIDA_NNG_EADDRINUSE` | 9 |
| `EADDRINVAL` | `WEIDA_NNG_EADDRINVAL` | 10 |
| `ENOTSUP` | `WEIDA_NNG_ENOTSUP` | 11 |
| `EINVAL` | `WEIDA_NNG_EINVALID_VALUE` | 12 |
| `EAGAIN` | `WEIDA_NNG_EWOULD_BLOCK` | 13 |
| `EPROTO` | `WEIDA_NNG_EPROTO` | 14 |
| `EPEERAUTH` | `WEIDA_NNG_EPEERAUTH` | 15 |
| `EPERM` | `WEIDA_NNG_EPERM` | 16 |
| `ENOENT` | `WEIDA_NNG_ENOENT` | 17 |
| `EREADONLY` | `WEIDA_NNG_EREADONLY` | 18 |
| `EWRITEONLY` | `WEIDA_NNG_EWRITEONLY` | 19 |
| `ECANCELED` | `WEIDA_NNG_ECANCELED` | 20 |
| `EINTR` | `WEIDA_NNG_EINTERRUPTED` | 21 |
| `ENOFILES` | `WEIDA_NNG_ENOFILES` | 22 |
| `ESYSERR` | `WEIDA_NNG_ESYSERR` | 23 |

The thread-local record is read with `const char *weida_nng_last_error_message(void)` (the `Display`
text, `NNG_ESTATE: this context has no outstanding request ...`) and
`const char *weida_nng_last_error_condition(void)` (the variant's NNG name, `"NNG_ESTATE"`, NULL
when the failure was the ABI's own); `const char *weida_nng_strerror(int code)` takes either
sign. The library has no reason code, OS code, loss cause, fingerprint or size limit to record, so
those getters of `libweida` are not exported: every error carries its cause in the message.

**Names that read like an ABI code mean something else, and the library does not blur them.** Four
variants of the Rust crate are named like an ABI code. The ABI codes describe the caller's wait and
handle; the variants describe what the library did, and the two can come from one call (an op's
`_wait` returning `-WEIDA_NNG_EAGAIN` means "not finished yet, wait again", never "the operation
would have blocked"). So none of the four takes the ABI's number:

| Rust variant | Means | Code | The ABI code | Means |
| --- | --- | --- | --- | --- |
| `EAGAIN` | an io error of kind `WouldBlock`: the operation would have blocked and the caller asked not to | `WEIDA_NNG_EWOULD_BLOCK` | `WEIDA_NNG_EAGAIN` | the caller's own wait gave up (R4) |
| `EINTR` | an io error of kind `Interrupted`: the operation was interrupted | `WEIDA_NNG_EINTERRUPTED` | `WEIDA_NNG_EINTR` | a signal reached the waiting thread; recompute and call again |
| `EINVAL` | a value the library refuses, raised where the owning call runs (`validate`, a TLS configuration) | `WEIDA_NNG_EINVALID_VALUE` | `WEIDA_NNG_EINVAL` | a NULL, a string that is not UTF-8 or an argument outside what the C type holds, refused by the ABI before the library sees it |
| `ECLOSED` | the socket, pipe, context or dialler was closed by its `_close` or by a shutdown; the handle is still valid | `WEIDA_NNG_EOBJECT_CLOSED` | `WEIDA_NNG_ECLOSED` | the handle was dropped, spent or consumed |

`Error::ETIMEDOUT` (a bound the library kept ran out: `send_timeout`, `recv_timeout`, a survey's
deadline, the handshake) is `WEIDA_NNG_ETIMEDOUT`, never `WEIDA_NNG_EAGAIN`. A value above the C
type is `-WEIDA_NNG_EINVAL`; a value of the right type that the library refuses is
`-WEIDA_NNG_EINVALID_VALUE`, from the call that owns it (`_socket_new`, a dial, `_validate`), not
from the setter.

## Constants

Enumerations are `int`s taking a `WEIDA_NNG_<TYPE>_<VARIANT>` constant (R7); the value is the wire
value where there is one, NNG's own constant where NNG numbers it, otherwise the declaration order
from 0.

| Type | Constants |
| --- | --- |
| protocol (`EndpointType`, the 16-bit type field) | `WEIDA_NNG_PROTOCOL_PAIR0` 0x10, `_PAIR1` 0x11, `_PUB` 0x20, `_SUB` 0x21, `_REQ` 0x30, `_REP` 0x31, `_PUSH` 0x50, `_PULL` 0x51, `_SURVEYOR` 0x62, `_RESPONDENT` 0x63, `_BUS` 0x70 |
| `AuthMode` | `WEIDA_NNG_TLS_AUTH_MODE_NONE` 0, `_OPTIONAL` 1, `_REQUIRED` 2 |
| `Role` | `WEIDA_NNG_ROLE_DIAL` 0, `_LISTEN` 1 |
| `PipeEvent` | `WEIDA_NNG_PIPE_EV_ADD_PRE` 0, `_ADD_POST` 1, `_REM_POST` 2 |
| `FullAction` | `WEIDA_NNG_FULL_BLOCK` 0, `_DROP` 1, `_DROP_OLDEST` 2, `_REJECT_NEWEST` 3 |
| `Endpoint` | `WEIDA_NNG_TRANSPORT_TCP` 0, `_TLS_TCP` 1, `_IPC` 2, `_INPROC` 3 |
| `TcpHost` | `WEIDA_NNG_HOST_ANY` 0, `_IP` 1, `_NAME` 2 |
| `Scope` | `WEIDA_NNG_SCOPE_SOCKET` 0, `_DIALER` 1, `_LISTENER` 2, `_PIPE` 3, `_TRANSPORT` 4 |
| `Refusal` | `WEIDA_NNG_REFUSAL_NO_SUCH_TRANSPORT` 0, `_NOT_THIS_PROTOCOL` 1, `_EXPERIMENTAL_UPSTREAM` 2, `_REPLACED_BY_RUNTIME` 3, `_ABSENT` 4 |

**Numbers** of the Rust crate, as `#define`s, asserted equal to it at compile time:
`WEIDA_NNG_MAXADDRLEN`, `_MAX_LEGACY_IPC_PATH_BYTES`, `_MAX_INPROC_NAME_BYTES`,
`_INPROC_BUFFER_BYTES`, `_DEFAULT_RECV_MAX_SIZE`, `_RECV_MAX_SIZE_UNLIMITED`,
`_DEFAULT_RECONNECT_MIN_MS`, `_DEFAULT_RECONNECT_MAX_MS`, `_DEFAULT_MAX_PIPES`,
`_DEFAULT_HANDSHAKE_TIMEOUT_MS`, `_DEFAULT_MAX_ADDRESSES`, `_DEFAULT_MAX_PIPES_PER_PEER`,
`_DEFAULT_MAX_TLS_HANDSHAKES`, `_DEFAULT_RESEND_TIME_MS`, `_DEFAULT_MAX_TTL`, `_SPEC_MAX_TTL`,
`_NNG_MAX_TTL`, `_DEFAULT_SURVEY_TIME_MS`, `_RESEND_GRANULARITY_MS`, `_MAX_QUEUE_DEPTH`,
`_DEFAULT_SEND_DEPTH`, `_DEFAULT_RECV_DEPTH`, `_DEFAULT_BROADCAST_SEND_DEPTH`,
`_DEFAULT_QUEUE_BYTES`, `_DEFAULT_MAX_SOCKETS`, `_DEFAULT_CLOSE_BUDGET_MS`,
`_TCP_KEEPALIVE_IDLE_S` and `_TCP_KEEPALIVE_INTERVAL_S`. The one number of this library's own is
`WEIDA_NNG_PIPE_QUEUE_CAPACITY` (below). A test compares the protocol constants with the Rust
crate's table, so a protocol the codec adds fails it.

**The tables of the Rust crate** are functions. `weida_nng_protocol_count` and `_at(i)` walk
`PROTOCOLS`; for a protocol constant, `_name`, `_wire_id`, `_peer`, `_can_send`, `_can_recv`,
`_has_contexts`, `_has_buffers`, `_full_when_sending` and `_full_when_receiving` read a row, and
`_require_contexts`, `_require_buffers(protocol, option)` and `_require_direction(protocol, option,
has, direction)` are the refusals a configuration surface makes (`-WEIDA_NNG_ENOTSUP`, naming the
option and the protocol). `weida_nng_option_count` and, per index, `_name`, `_scope`, `_is_honoured`,
`_honoured_by`, `_refusal`, `_note` and `_check` walk the 50 rows of `OPTIONS`;
`weida_nng_option_lookup(name, &index)` and `weida_nng_option_require_honoured(name)` are `lookup`
and `require_honoured`, and `weida_nng_refusal_reason(refusal)` is `Refusal::reason`.

## TLS

`weida_nng_tls_config` is `TlsConfig`, which serves both roles: a listener needs a certificate and
key, a dialler needs a CA, and `_validate(c, listening)` (`TlsConfig::validate`) says which.

| Function | Returns |
| --- | --- |
| `int weida_nng_tls_config_new(weida_nng_tls_config **out)` | 0; authentication mode `WEIDA_NNG_TLS_AUTH_MODE_REQUIRED`, nothing else set |
| `int weida_nng_tls_config_set_auth_mode(c, int mode)` | 0; `-WEIDA_NNG_EINVAL` for a value not `WEIDA_NNG_TLS_AUTH_MODE_*` |
| `int weida_nng_tls_config_set_ca_pem(c, const uint8_t *pem, size_t len)` | 0; NULL with 0 is none; `-WEIDA_NNG_EINVALID_VALUE` for text that holds no PEM certificate, the value left as it was |
| `int weida_nng_tls_config_set_cert_pem(c, pem, len)`, `_set_key_pem(c, pem, len)` | 0; NULL with 0 is none; checked together by `_validate` |
| `int weida_nng_tls_config_set_server_name(c, const char *name)` | 0; NULL is none |
| `int weida_nng_tls_config_validate(c, int listening)` | 0; `-WEIDA_NNG_EINVALID_VALUE`: a mode with no CA, a certificate without its key or the reverse, a listener with no certificate, PEM that does not parse |
| `int _auth_mode(c)`, `_has_ca`, `_has_cert`, `_has_key`, `_has_server_name` | the value, or 1 or 0 |
| `void weida_nng_tls_config_drop(c)` | wipes the handle's copy of the key |

The key is **write only**, as in the Rust library (`EWRITEONLY`): nothing reads it back, not even
through `weida_nng_socket_options_tls`, and the handle holds its copy in memory wiped on drop. The
CA text is checked when it is set by the core's TLS builders (`ClientTlsBuilder::add_anchors_pem`),
the identity when `_validate` runs, so a text that is not PEM is refused where it is configured.
Paths are not taken: a caller that has a file reads it, as the Rust library says.
`weida_nng_socket_options_set_tls(options, tls)` copies the configuration at that call; NULL is no
TLS, which refuses a `tls+tcp://` endpoint. What TLS established about a peer is read from the
pipe's `weida_nng_pipe_info_tls_*` getters; **no function turns it into a sender identity**, SP
has none.

## Options

Every setter returns 0, or `-WEIDA_NNG_EINVAL` for a NULL handle or an enumeration outside its
constants. Durations in are milliseconds (`_ms`), durations out microseconds (`_us`); an optional
number or duration is `int64_t` and a negative value is none (R7); a flag is an `int` (0 false). A
setter takes any value of its C type: the Rust library judges at `_validate`, `_validate_for` or
the owning call.

**`weida_nng_socket_options`** (`SocketOptions`): `_new`, `_clone`, `_set_recv_max_size`,
`_set_send_depth`, `_set_recv_depth`, `_set_send_timeout_ms`, `_set_recv_timeout_ms`,
`_set_reconnect_min_ms`, `_set_reconnect_max_ms`, `_set_max_pipes`, `_set_handshake_timeout_ms`,
`_set_max_addresses`, `_set_max_pipes_per_peer`, `_set_max_tls_handshakes`,
`_set_message_timeout_ms`, `_set_idle_timeout_ms`, `_set_sub_prefer_new`, `_set_resend_time_ms`,
`_set_max_ttl`, `_set_survey_time_ms`, `_set_tls`, `_validate` (`SocketOptions::validate`),
`_validate_for(o, protocol)` (`validate_for`: `-WEIDA_NNG_ENOTSUP` for a send depth on REQ or a
receive depth on PUSH, naming the option), `_reconnect_delay_us(o, attempt)`, `_pipe_config(o,
protocol, &out)`, and one getter per field (`_recv_max_size`, `_send_depth(o, &out)` 1 or 0, ...,
`_tls(o, &out)` a copy), `_drop`. `NNG_OPT_RECVTIMEO` and `NNG_OPT_SENDTIMEO` stay options beside
the `timeout_ms` of each call (R4): the option ends a receive with `-WEIDA_NNG_ETIMEDOUT` and the
call's own timeout gives up with `-WEIDA_NNG_EAGAIN`, losing nothing.

**`weida_nng_endpoint_options`** (`EndpointOptions`): `_new`, `_with_recv_max_size(bytes, &out)`,
`_set_recv_max_size` (negative is the socket's), `_recv_max_size(o, &out)`, `_drop`: the per-dialler
or per-listener limit, "set before endpoint creation, ideally per listener".

**`weida_nng_pipe_config`** (`PipeConfig`): `_of(protocol, &out)`, then `_send_depth`,
`_send_max_bytes`, `_send_full_action`, `_recv_depth`, `_recv_max_bytes`, `_recv_full_action`;
`_receives(protocol)` and `_default_send_depth(protocol)` are the two pure functions.

**`weida_nng_context_config`** is above.

## Sockets

Every one of the eleven types has the same surface, as `weida_nng_<t>_socket_...`; the type-specific
rows follow. `weida_nng_raw_socket` has it too, with `_open(ctx, protocol, options, &out)` in place
of `_new`.

| Function | Rust | Notes |
| --- | --- | --- |
| `_new(ctx, const weida_nng_socket_options *options, &out)` | `new`, `with_options` | NULL options are the defaults, validated here for the protocol: `-WEIDA_NNG_EINVALID_VALUE`, `-WEIDA_NNG_ENOTSUP`; `-WEIDA_NNG_ENOFILES` at the context's ceiling; `-WEIDA_NNG_EOBJECT_CLOSED` after a shutdown |
| `_dial(h, url, &op)`, `_dial_with(h, url, const weida_nng_endpoint_options *, &op)` | `dial`, `dial_with` | one op type `_dial_op`; its wait yields a `weida_nng_dialer` |
| `_listen(h, url, &op)`, `_listen_with(h, url, options, &op)` | `listen`, `listen_with` | one op type `_listen_op`; its wait yields a `weida_nng_listener` |
| `_dial_nonblocking(h, url, &dialer)` | `dial_nonblocking` | returns at once; the pipe appears whenever the peer does |
| `_notify(h, const weida_nng_pipe_queue *queue)` | `notify` | NULL removes the gate |
| `size_t _pipe_count(h)`, `_pipe_infos(h, &out)` | `pipe_count`, `pipe_infos` | a snapshot in id order |
| `int _protocol(h)`, `_options(h, &out)` | `protocol`, `options` | a `WEIDA_NNG_PROTOCOL_*` constant, a copy of the options |
| `_close(h)`, `_drop(h)` | `close`, `Drop` | `_close` discards what is queued; dropping the last reference closes the socket after the messages already queued have been written, as the Rust socket does |

A dial op's wait fails with `-WEIDA_NNG_ECONNREFUSED` (nothing listening; no retry starts),
`-WEIDA_NNG_EADDRINVAL` and `-WEIDA_NNG_ENOTSUP` for a URL the library refuses,
`-WEIDA_NNG_EPROTO` for a peer that may not pair, `-WEIDA_NNG_EPEERAUTH` for a TLS peer that failed
verification, `-WEIDA_NNG_ETIMEDOUT` past the handshake timeout. A listen op's wait fails with
`-WEIDA_NNG_EADDRINUSE`, `-WEIDA_NNG_EADDRINVAL`, `-WEIDA_NNG_EINVALID_VALUE` for a TLS listener
with a configuration the library refuses. `weida_nng_listener_url` is the endpoint actually bound,
the only way to learn the port behind a `:0`. A dialler and a listener have `_id`, `_url`,
`_endpoint`, `_close` and `_drop`; dropping the handle does not stop it (`_close` does).

**Send** is an op, `_send(h, const uint8_t *data, size_t len, &op)` with `_send_op_fd`, `_wait(op,
timeout_ms)` and `_drop`: the body is copied before the call returns and the send waits in the op
for room under `send_timeout`; dropping the op before the message is queued withdraws it. The
types that send: REQ, REP, PUSH, PAIR v0, PAIR v1, SURVEYOR, RESPONDENT. PUB and BUS send without
waiting and so with a plain function (below). **Receive** is a try, `_recv(h, timeout_ms, &message)`
with `_recv_fd(h, &fd)`: R3a, R4, R11; a take that gives up (`-WEIDA_NNG_EAGAIN`) stays in flight and
the next call resumes it. The types that receive: REQ, REP, PULL, SUB, PAIR v0, PAIR v1, SURVEYOR,
RESPONDENT, BUS.

| Type | What its functions add |
| --- | --- |
| `req_socket` | `_send` the request on the socket's implicit context (a second send cancels interest in the first reply), `_recv` its reply (`-WEIDA_NNG_ESTATE` with no request outstanding), `_context`, `_implicit_context`, `_resend_time_us` |
| `rep_socket` | `_recv` a request, `_send` the reply (`-WEIDA_NNG_ESTATE` when nothing was received; a reply whose requester has gone is discarded, not reported), `_context`, `_implicit_context`, `_dropped` |
| `push_socket` | `_send` (waits for a puller with room under `send_timeout`), `_try_send` (`-WEIDA_NNG_ETIMEDOUT` when none can take a message now) |
| `pull_socket` | `_recv` |
| `pub_socket` | `_send(h, data, len, &queued, &dropped)`: never waits; how many copies were queued and dropped |
| `sub_socket` | `_recv`, `_subscribe(h, prefix, len)`, `_unsubscribe` (`-WEIDA_NNG_ENOENT` for a prefix not held), `_subscriptions` (a `weida_nng_subscriptions` snapshot: `_len`, `_at(l, i, &len)`, `_drop`), `_discarded` |
| `pair0_socket`, `pair1_socket` | `_send`, `_try_send`, `_recv`; PAIR v1 adds `_dropped_over_ttl` and `_max_ttl` |
| `surveyor_socket` | `_send` the survey on the implicit context and start its deadline, `_recv` the next response (`-WEIDA_NNG_ESTATE` with no survey, `-WEIDA_NNG_ETIMEDOUT` once the deadline passes and `-WEIDA_NNG_ESTATE` after that), `_context`, `_implicit_context`, `_survey_time_us`, `_discarded_late` |
| `respondent_socket` | as REP: `_recv` a survey, `_send` the response or not, `_dropped` |
| `bus_socket` | `_send(h, data, len, &queued, &dropped)`, `_send_excluding(h, pipe, ...)`, `_rebroadcast(h, message, &queued, &dropped)` (`-WEIDA_NNG_EPROTO` for a message that did not come from `_recv`), `_recv`; `weida_nng_bus_ingress_of(message, &pipe)` reads the pipe the message's header carries |
| `raw_socket` | `_open(ctx, protocol, options, &out)`; `_send(h, message, &op)` (the op's wait yields the pipe id), `_send_to(h, pipe, message, &op)`, `_send_to_all(h, message, &queued, &dropped)`, `_send_to_all_excluding`, `_recv(h, timeout_ms, &pipe, &message)`; no contexts |
| `weida_nng_device(first, second, &op)` | `device`: forwards between two raw sockets until either is closed; the op's wait yields `uint64_t forwarded, dropped`; `-WEIDA_NNG_ENOTSUP` when the protocols do not pair |

**Contexts** (`weida_nng_req_ctx`, `_rep_ctx`, `_surveyor_ctx`, `_respondent_ctx`): `_id`, `_send`
(an op, as above), `_recv` (a try) with `_recv_fd`, `_drop`. Made by the socket's `_context`
(`nng_ctx_open`: its own request, resend deadline or survey) or `_implicit_context` (a handle on
the context the socket's own `_send` and `_recv` use). Rust's second concurrent receive on one
context is `NNG_ESTATE`; here concurrent callers on one handle serialise on its lock (R5), and
two handles of one context get the Rust answer.

## Messages

`weida_nng_message` is `Message`, a value under a mutex: `_new`, `_from_body(data, len, &out)`,
`_from_parts(header, hlen, body, blen, &out)`, `_clone` (the body is shared), `_header(m,
&len)` and `_body(m, &len)` (never NULL for a live message), `_len`, `_is_empty`, `_wire_len`,
`_append_header_u32`, `_insert_header_u32`, `_trim_header_u32(m, &word)` and `_chop_header_u32` (1
or 0), `_split_header_off_body(m, len)` (`-WEIDA_NNG_EPROTO`, the message unchanged),
`_encoded_len`, `_encode(m, buf, cap, &len)` (the whole wire form, `-WEIDA_NNG_EINVAL` for a
buffer too small), `_equals(a, b)` and `_drop`. The bytes getters return pointers valid **until
the message is changed by one of the `_header_u32` functions or `_split_header_off_body`, or dropped**:
a message is a buffer, and do not change one while another thread reads it.
`weida_nng_declared_len(size_field, max_body_bytes, &out)` is `declared_len`. A receive returns a
message whose body is what the application sent, and whose header is what the protocol took off
the front (a tag stack, a hop count, a BUS ingress pipe); a raw receive returns the body exactly as
it arrived.

## Pipes

`weida_nng_pipe_info` is `PipeInfo`, read only: `_id`, `_role`, `_peer(p, &protocol)` (1 or 0),
`_endpoint(p, &out)`, `_local_addr`, `_remote_addr`, `_credentials(p, &uid, &gid)` (an `ipc://` pipe:
the user and group the kernel reported at connect time), `_credentials_pid` (an observation, never
to authorize on), `_tls_verified(p, &flag)`, `_tls_common_name` (for display, not for matching),
`_tls_alt_name_count` and `_tls_alt_name(p, i, &len)`. A `weida_nng_pipe_infos` snapshot has `_len`
and `_at(l, i, &out)`. The pipe itself is not a handle: `Pipe` is the queue pair a session drives,
and the application names a pipe by its id (`uint32_t`).

## The pipe-event queue

`PipeCallback` is a **synchronous callback** on the reactor (`nng_pipe_notify`): it is told of three
events, and for `AddPre` its answer decides whether the connection becomes a pipe. A C ABI takes no
callback (decision 10 of [0045](../decisions/0045-the-c-abi-is-the-boundary.md)); the events become
a queue, the shape of [implementing.md](implementing.md#synchronous-callbacks-the-request-queue)
with one addition: `AddPost` and `RemPost` are told, not asked.

| Function | Returns |
| --- | --- |
| `int weida_nng_pipe_queue_new(uint64_t bound_ms, weida_nng_pipe_queue **out)` | 0; `AddPre` questions expire after `bound_ms` |
| `int weida_nng_pipe_queue_set_bound_ms(q, uint64_t ms)` | 0; for later questions |
| `int weida_nng_pipe_queue_fd(q, int64_t *out)` | 0; readable when a `_recv` will not block |
| `int weida_nng_pipe_queue_recv(q, int64_t timeout_ms, weida_nng_pipe_event **out)` | 0 and an event; `-WEIDA_NNG_EAGAIN`; `-WEIDA_NNG_ECLOSED` once dropped |
| `uint64_t weida_nng_pipe_queue_dropped(q)` | the `AddPost` and `RemPost` events not queued because the queue was full |
| `void weida_nng_pipe_queue_drop(q)` | refuses what waits and everything that comes |
| `int weida_nng_<t>_socket_notify(h, q)` | installs the queue's callback on a socket; NULL removes it |
| `int weida_nng_pipe_event_kind(e)` | `WEIDA_NNG_PIPE_EV_ADD_PRE`, `_ADD_POST` or `_REM_POST` |
| `int weida_nng_pipe_event_info(e, weida_nng_pipe_info **out)` | the pipe the event is about |
| `int weida_nng_pipe_event_accept(e)` | 0; answers an `AddPre` event once, the pipe enters the socket |
| `int weida_nng_pipe_event_reject(e, const char *cause)` | 0; the connection is closed and the peer told nothing (SP has no way to say more); `cause` (NULL for none) becomes the text of the `-WEIDA_NNG_EPEERAUTH` the library reports. `-WEIDA_NNG_EINVAL` for another kind of event, `-WEIDA_NNG_ECLOSED` when already answered or no longer waiting |
| `void weida_nng_pipe_event_drop(e)` | rejects an `AddPre` event not answered |

- **Serve the queue while a dial or listen op runs, or while the socket takes connections.** An
  `AddPre` question holds one reactor thread until it is answered or its bound expires (Tokio hands
  the worker's other tasks to another thread, so the reactor's I/O keeps running). Put the queue's
  descriptor in the same `weida_nng_poll` set as the ops', or serve it on another thread: a
  caller that only waits on a dial deadlocks it until the bound rejects the pipe. Every language
  binding says so.
- **The bound** is per queue, with a default the caller chooses (the connect timeout is a
  reasonable value). An expired question rejects the pipe.
- **A gate that is gone fails closed.** Dropping the queue while a socket still has it installed
  rejects every new pipe; remove the gate first with `_notify(h, NULL)`.
- **The queue holds at most `WEIDA_NNG_PIPE_QUEUE_CAPACITY` (1024) events unread.** Past it a told
  event is dropped and counted (`_dropped`) and an `AddPre` question is rejected at once: a remote
  peer opening and closing connections cannot grow it without bound. One queue may serve several
  sockets, but an event does not say which; a socket per queue is the clean shape.
- **`AddPre` is the only event whose answer matters.** Every pipe a queue sees has its `AddPre`
  first; `AddPost` follows once the pipe is in the socket and `RemPost` when it is gone (only for a
  pipe that was admitted).

## Readiness and threads

Every op, every try (`_recv_fd`) and the pipe-event queue have a descriptor (R11) usable in
`int weida_nng_poll(weida_nng_poll_item *items, size_t n, int64_t timeout_ms)` with
`WEIDA_NNG_POLLIN`; the contract and the item's layout are [poll.md](poll.md)'s, with the prefix.
A `_recv_fd` is raised once when first asked for (a take that has not started registers no
waker), so a message that arrived before the first try is not missed: that first try may find
nothing, which R11 allows. Any handle may be used from any thread (R5); `_drop` wakes every wait on
it with `-WEIDA_NNG_ECLOSED`. `weida_nng_version(void)` is the workspace version every library of
one build carries, and `weida_nng_strerror(int)` describes a code of either sign.

## Decisions this mapping took

- **One handle type per socket type, with the endpoint surface repeated.** The Rust crate writes
  `dial`, `listen`, `notify`, `pipe_count`, `pipe_infos`, `protocol`, `options` and `close` once, in
  a macro, for eleven types; cbindgen does not see macro output and R1 names a handle after its
  Rust type, so the C crate has the eleven copies, each a one-line delegation to the private
  `socket` module. The alternative, one `weida_nng_socket` handle with a protocol field, would
  have given up the one thing the Rust crate is built on (a PUB socket cannot receive, and the type
  says so) for some 250 fewer functions. A binding generates its per-type classes from the header.
- **Dial and listen ops are one type per socket type** (R1: one type per method), and `dial` and
  `dial_with` share one: `dial` is `dial_with` with default endpoint options, so `_dial` passes none.
- **A receive is a try, a send is an op.** `recv` takes the next item of a queue, which is what R3a
  means; the Rust `recv` is `&self` and a future, so its in-flight take is kept in the handle
  (`Lent` over a clone of the socket) and a try that gives up resumes it. `send` waits for room
  under `send_timeout` and is a one-shot future: an op. `try_recv` has no counterpart (`_recv` at
  timeout 0), `try_send` has (its error is `NNG_ETIMEDOUT`, not `EAGAIN`).
- **`recv_timeout` and `send_timeout` stay options** beside the per-call timeout. A receive that
  ends with `-WEIDA_NNG_ETIMEDOUT` is the library's bound; one that ends with
  `-WEIDA_NNG_EAGAIN` is the caller's, and loses nothing.
- **`PipeCallback` is a queue with a gate and a capacity** (above): the core's request queue only
  asks, and two of the three events are told; this library's own `gate` module adds `post` and a
  capacity to it. The module is private and written to be hoisted into `weida-c-core`.
- **The four error names that read like ABI codes are distinct** (Errors): the two sets answer
  different questions of one call.
- **TLS is one handle, not a client and a server pair.** The Rust value is one struct for both
  roles. The core's TLS builders produce rustls configurations, and `TlsConfig` is PEM, so they
  validate the PEM here (a CA when it is set, an identity at `_validate`) and the handle keeps the
  PEM itself, the key in memory wiped on drop. Files are not read.
- **`TlsConfig::key_pem` is a plain `Vec<u8>` in the Rust library**, not wiped when the socket
  options holding it are dropped. The C layer cannot change that: a finding for `weida-nng`.
- **`Context::owned` only**, with `worker_threads` also a field of the configuration. A context
  made with `weida_nng_context_owned(0, ..)` fails as `Context::owned` does, with
  `-WEIDA_NNG_EINVALID_VALUE`, not as a reactor that could not be built.
- **A message is a value with pointer getters valid until it is changed.** Copying the bytes out
  would cost a receive its allocation; documenting that a message is a buffer costs nothing. The
  changing functions are the four `_header_u32` functions and `_split_header_off_body`.
- **Absent, with the reason in the parity document:** `Pipe`, `Queue`, `Engine`, `Session`,
  `SpSession`, `Connection` and the other internals a custom transport would use; the `blocking`
  facade (R3 and R4 replace it); polyamorous PAIR v1 (`weida_nng_polyamorous_absent` says why).
