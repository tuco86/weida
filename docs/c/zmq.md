# libweida_zmq: ZeroMQ

`libweida_zmq` (`crates/zmq/weida-zmq-c`, header `crates/zmq/weida-zmq-c/include/weida_zmq.h`) is
the C ABI of [`weida-zmq`](../libraries/zmq.md), the ZeroMQ (ZMTP 3.1) library: the eleven stable
socket types over `tcp`, `ipc` and `inproc`, PLAIN and CURVE with a ZAP handler, monitors and
devices. It is standalone: no weida in it, and the same functions are in `libweida_full` next to
weida's own. The rules R1 to R13 of [README.md](README.md) hold with `weida_zmq_` in place of
`weida_` and `WEIDA_ZMQ_` in place of `WEIDA_`; this page is the library's own tables and the
decisions its mapping took. What of the Rust crate is mapped, refused or absent is
[libraries/zmq-c.md](../libraries/zmq-c.md). How the crate is built, and what the other protocol
libraries copy from it, is [implementing.md](implementing.md).

The shape of a program: make a **context** (a reactor), make **sockets** on it, **bind** (an op) and
**connect**, then **receive** (a try) and **send** (an op). Messages are handles of frames; every
handle is usable from any thread (R5).

```c
weida_zmq_context *ctx;      weida_zmq_context_owned(NULL, &ctx);
weida_zmq_rep_socket *rep;   weida_zmq_rep_socket_new(ctx, NULL, &rep);
weida_zmq_rep_socket_bind_op *bind;   weida_zmq_rep_socket_bind(rep, "tcp://127.0.0.1:*", &bind);
weida_zmq_endpoint *where;            weida_zmq_rep_socket_bind_op_wait(bind, -1, &where);

weida_zmq_message *request;
weida_zmq_rep_socket_recv(rep, -1, &request);          /* a try with a timeout (R3a, R4) */
weida_zmq_message *reply = ...;                        /* weida_zmq_message_single(data, len, &reply) */
weida_zmq_rep_socket_send_op *send;   weida_zmq_rep_socket_send(rep, reply, &send);
int sent;                             weida_zmq_rep_socket_send_op_wait(send, -1, &sent);
```

## Handles

| Handle | Rust | Kind | Made by |
| --- | --- | --- | --- |
| `weida_zmq_context_config` | `ContextConfig` | builder | `weida_zmq_context_config_new` |
| `weida_zmq_context` | `Context` | the reactor | `weida_zmq_context_owned` |
| `weida_zmq_socket_options` | `SocketOptions` | builder | `weida_zmq_socket_options_new` |
| `weida_zmq_message` | `Multipart` (`Message` frames) | frames, built or received | `weida_zmq_message_new`, `_single`, a receive |
| `weida_zmq_endpoint` | `Endpoint` | read only | `weida_zmq_endpoint_parse`, a bind op, `_last_endpoint` |
| `weida_zmq_req_socket`, `_rep_socket`, `_dealer_socket`, `_router_socket`, `_pub_socket`, `_sub_socket`, `_xpub_socket`, `_xsub_socket`, `_push_socket`, `_pull_socket`, `_pair_socket` | the eleven socket types | thread-safe object with a try for receives | `weida_zmq_<type>_new` |
| `weida_zmq_dealer_send`, `_dealer_recv`, `_router_send`, `_router_recv`, `_pair_send`, `_pair_recv`, `_xpub_publish`, `_xpub_recv`, `_xsub_send`, `_xsub_recv` | the halves `split` makes (`DealerSend`, ...) | as the sockets | `weida_zmq_<type>_socket_split` |
| `weida_zmq_<type>_socket_bind_op`, `_send_op` | `bind`, `send` | ops (R3b) | the matching start function |
| `weida_zmq_context_shutdown_op` | `Context::shutdown` | op | `weida_zmq_context_shutdown` |
| `weida_zmq_monitor`, `weida_zmq_monitor_event` | `Monitor`, `MonitorEvent` | try handle, read only | `weida_zmq_<type>_socket_monitor`, `_monitor_recv` |
| `weida_zmq_monitor_serve_pair_op` | `serve_pair` | op | `weida_zmq_monitor_serve_pair` |
| `weida_zmq_device`, `weida_zmq_proxy_op` | `Device`, `proxy`, `proxy_steerable` | device end, op | `weida_zmq_<type>_socket_as_device`, `weida_zmq_proxy`, `weida_zmq_proxy_steerable` |
| `weida_zmq_peer`, `weida_zmq_peers` | `Peer`, `connections()` | read only snapshot, list | `weida_zmq_<type>_socket_connections` |
| `weida_zmq_subscriptions`, `weida_zmq_subscription_counts` | `Subscriptions` | shared state, snapshot | `weida_zmq_subscriptions_new`, `weida_zmq_peer_subscriptions`, `_counted` |
| `weida_zmq_routing_key`, `weida_zmq_routing_keys` | `RoutingKey`, `RouterSocket::peers` | read only, list | `weida_zmq_routing_key_announced`, a ROUTER's `_peers` |
| `weida_zmq_zap_request`, `weida_zmq_zap_reply` | `ZapRequest`, `ZapReply` | read only | `weida_zmq_zap_request_decode`, `weida_zmq_zap_reply_allowed`, `_refused`, `_decode` |
| `weida_zmq_byte_list` | `Vec<Vec<u8>>` | read only list | `weida_zmq_<type>_socket_subscriptions`, `weida_zmq_subscriptions_prefixes` |

Plain numbers that belong together cross as C structs (R7, values), not handles:
`weida_zmq_published` (`Published`: delivered, dropped, unmatched), `weida_zmq_discarded`
(`Discarded`: outgoing, incoming) and `weida_zmq_proxy_statistics` (the eight counters of
`ProxyStatistics` and `refused`). A builder is a value under a mutex with one setter per Rust field;
the call that takes it copies it, so it may be changed or dropped afterwards and used again.
Releasing is always `_drop`, which does nothing for NULL.

## The context

| Function | Returns |
| --- | --- |
| `int weida_zmq_context_owned(const weida_zmq_context_config *config, weida_zmq_context **out)` | 0; `-WEIDA_ZMQ_EINVALID_VALUE` for 0 sockets or 0 workers, `-WEIDA_ZMQ_EMTHREAD` when the OS refuses the threads |
| `int weida_zmq_context_clone(const weida_zmq_context *ctx, weida_zmq_context **out)` | 0; another handle to the same context (same reactor, namespace and ceiling), so one that must be shut down more than once, or read after a shutdown, hands `_shutdown` a clone each time |
| `int weida_zmq_context_shutdown(weida_zmq_context *ctx, weida_zmq_context_shutdown_op **out)` | **consumes** `ctx` (R6); the op's wait writes how many sockets were still open |
| `void weida_zmq_context_drop(weida_zmq_context *ctx)` | |

`Context::owned` only: `Context::new` and `Context::with_handle` take a Tokio runtime a C caller
does not have. NULL `config` is `ContextConfig::default()`; the builder has `_set_max_sockets`,
`_set_worker_threads` and `_set_close_budget_ms`, and the context has the getters
`_max_sockets`, `_worker_threads`, `_close_budget_ms`, `_socket_count` and `_is_terminated`. The
context is the core's `Reactor` with the library's own `Context` made on it, so its threads block
every asynchronous signal (R12), and the reactor shuts down in the background once the context
handle **and every socket, op, monitor and device made from it** are dropped (R13): dropping the
context first is fine. Shutdown admits no further socket (`-WEIDA_ZMQ_ETERM`) and waits at most
the close budget, which is **finite by default** (one second), where libzmq's `ZMQ_LINGER` is
infinite.

## Errors

The codes are the 19 variants of `Error` in declaration order, from 1, with the one that is the
ABI's own; the five ABI codes are `WEIDA_ZMQ_EAGAIN` 100, `_EINTR` 101, `_EINVAL` 102, `_ECLOSED`
103 and `_EPANIC` 104 (R9). A failing call returns the negative code and records its failure on the
calling thread.

| Variant | Constant | Value | Records |
| --- | --- | --- | --- |
| `EAGAIN` | `WEIDA_ZMQ_EAGAIN` | 100 (the ABI's) | errno `EAGAIN` |
| `EFSM` | `WEIDA_ZMQ_EFSM` | 1 | errno `EFSM` |
| `ETERM` | `WEIDA_ZMQ_ETERM` | 2 | errno `ETERM` |
| `EHOSTUNREACH` | `WEIDA_ZMQ_EHOSTUNREACH` | 3 | errno `EHOSTUNREACH` |
| `EMFILE` | `WEIDA_ZMQ_EMFILE` | 4 | errno `EMFILE` |
| `EINVAL` | `WEIDA_ZMQ_EINVALID_VALUE` | 5 | errno `EINVAL` |
| `EPROTONOSUPPORT` | `WEIDA_ZMQ_EPROTONOSUPPORT` | 6 | errno `EPROTONOSUPPORT` |
| `ENOCOMPATPROTO` | `WEIDA_ZMQ_ENOCOMPATPROTO` | 7 | errno `ENOCOMPATPROTO` |
| `EACCES` | `WEIDA_ZMQ_EACCES` | 8 | errno `EACCES` |
| `EADDRINUSE` | `WEIDA_ZMQ_EADDRINUSE` | 9 | errno `EADDRINUSE` |
| `EADDRNOTAVAIL` | `WEIDA_ZMQ_EADDRNOTAVAIL` | 10 | errno `EADDRNOTAVAIL` |
| `ENOTSOCK` | `WEIDA_ZMQ_ENOTSOCK` | 11 | errno `ENOTSOCK` |
| `EINTR` | `WEIDA_ZMQ_EINTERRUPTED` | 12 | errno `EINTR` |
| `EMTHREAD` | `WEIDA_ZMQ_EMTHREAD` | 13 | errno `EMTHREAD` |
| `EMSGSIZE` | `WEIDA_ZMQ_EMSGSIZE` | 14 | errno `EMSGSIZE` |
| `ENOTSUP` | `WEIDA_ZMQ_ENOTSUP` | 15 | errno `ENOTSUP` |
| `ETIMEDOUT` | `WEIDA_ZMQ_ETIMEDOUT` | 16 | errno `ETIMEDOUT` |
| `ENOENT` | `WEIDA_ZMQ_ENOENT` | 17 | errno `ENOENT` |
| `EIO` | `WEIDA_ZMQ_EIO` | 18 | errno `EIO` |

The thread-local record is read with `const char *weida_zmq_last_error_message(void)` (the
`Display` text, `EFSM: a REQ socket must ...`), `const char *weida_zmq_last_error_errno(void)`
(libzmq's errno name of the failure: the one name a ZeroMQ program branches on, whatever code the
ABI gave it; NULL for a failure of the ABI's own) and `const char *weida_zmq_strerror(int code)`,
which takes either sign. The library has no OS code, reason code, loss cause or limit to record,
so only the condition field of the core's record is used, for the errno name.

**Names that read like an ABI code, and what the mapping did with each.**

- `Error::EAGAIN` is the ABI's own `WEIDA_ZMQ_EAGAIN`: "the operation would have blocked"
  (`ZMQ_DONTWAIT` on a full or empty queue, an expired `ZMQ_SNDTIMEO` or `ZMQ_RCVTIMEO`) is the same
  fact as a caller's wait giving up (R4), so there is one code for both. A caller that must tell
  them apart reads `weida_zmq_last_error_errno`: it is `"EAGAIN"` when the library said so and NULL
  when the wait did.
- `Error::EINVAL` means something else: an endpoint, an option name or an option value the library
  refuses, with a message naming it. It is `WEIDA_ZMQ_EINVALID_VALUE`, never `WEIDA_ZMQ_EINVAL`,
  which is the ABI's check of a NULL, a string that is not UTF-8 or an argument outside what the C
  type holds. Its errno name is still `"EINVAL"`.
- `Error::EINTR` is a call of the library that the operating system interrupted. It is
  `WEIDA_ZMQ_EINTERRUPTED`, never `WEIDA_ZMQ_EINTR`, which is a signal reaching the thread that
  waits in a try or in `weida_zmq_poll`, and which the caller answers by calling again (R4).
- `Error::ENOTSOCK` is what a call finds when its socket was split into halves while it waited, or
  closed: every send and receive after `_close`, and one in flight at the close, ends with it, as
  libzmq's do.
- `Error::ETIMEDOUT` (a connect or a handshake ran out its bound) is not `WEIDA_ZMQ_EAGAIN`.

## Constants

Enumerations are `int`s taking a `WEIDA_ZMQ_<TYPE>_<VARIANT>` constant (R7); the value is libzmq's or
the specification's own number where there is one, otherwise the declaration order from 0.

| Type | Constants |
| --- | --- |
| `Sent` | `WEIDA_ZMQ_SENT_QUEUED` 0, `_DROPPED` 1 |
| `SocketType` | `WEIDA_ZMQ_SOCKET_TYPE_PAIR` 0, `_PUB` 1, `_SUB` 2, `_REQ` 3, `_REP` 4, `_DEALER` 5, `_ROUTER` 6, `_PULL` 7, `_PUSH` 8, `_XPUB` 9, `_XSUB` 10 (libzmq's `ZMQ_*` numbers; the draft types are absent) |
| `SubscriptionForm` | `WEIDA_ZMQ_SUBSCRIPTION_FORM_COMMANDS` 0, `_LEGACY_MESSAGE` 1 |
| `Security` | `WEIDA_ZMQ_SECURITY_NULL` 0, `_PLAIN_SERVER` 1, `_PLAIN_CLIENT` 2, `_CURVE_SERVER` 3, `_CURVE_CLIENT` 4 |
| `ZapStatus` | `WEIDA_ZMQ_ZAP_STATUS_ALLOWED` 200, `_TEMPORARY_ERROR` 300, `_AUTHENTICATION_FAILURE` 400, `_INTERNAL_ERROR` 500 |
| `Scope` | `WEIDA_ZMQ_SCOPE_SOCKET` 0, `_CONTEXT` 1 |
| `Refusal` | `WEIDA_ZMQ_REFUSAL_NO_TRANSPORT` 0, `_DRAFT_ONLY` 1, `_ZAP_INSTEAD` 2, `_RUNTIME_INSTEAD` 3, `_ABSENT` 4 |
| `TcpHost` | `WEIDA_ZMQ_TCP_HOST_ANY` 0, `_IP` 1, `_NAME` 2 |
| `Steer` | `WEIDA_ZMQ_STEER_PAUSE` 0, `_RESUME` 1, `_TERMINATE` 2, `_STATISTICS` 3 |
| monitor events | `WEIDA_ZMQ_EVENT_CONNECTED` 0x1, `_CONNECT_DELAYED` 0x2, `_CONNECT_RETRIED` 0x4, `_LISTENING` 0x8, `_BIND_FAILED` 0x10, `_ACCEPTED` 0x20, `_ACCEPT_FAILED` 0x40, `_CLOSED` 0x80, `_CLOSE_FAILED` 0x100, `_DISCONNECTED` 0x200, `_MONITOR_STOPPED` 0x400, `_HANDSHAKE_FAILED_NO_DETAIL` 0x800, `_HANDSHAKE_SUCCEEDED` 0x1000, `_HANDSHAKE_FAILED_PROTOCOL` 0x2000, `_HANDSHAKE_FAILED_AUTH` 0x4000; `WEIDA_ZMQ_EVENTS_ALL` 0xFFFF (`ZMQ_EVENT_ALL`) |

The library's defaults and limits are constants too, named as the Rust constant with the prefix:
`WEIDA_ZMQ_DEFAULT_MAX_SOCKETS`, `_DEFAULT_CLOSE_BUDGET_MS`, `_DEFAULT_RECONNECT_IVL_MS`,
`_DEFAULT_HANDSHAKE_IVL_MS`, `_DEFAULT_BACKLOG`, `_DEFAULT_MAX_RESOLVED_ADDRESSES`,
`_DEFAULT_MAX_PEERS`, `_DEFAULT_MAX_MESSAGE_SIZE`, `_DEFAULT_MAX_MESSAGE_FRAMES`, `_DEFAULT_SNDHWM`,
`_DEFAULT_RCVHWM`, `_DEFAULT_QUEUE_BYTES`, `_DEFAULT_MAX_SUBSCRIPTIONS`,
`_DEFAULT_MAX_SUBSCRIPTION_BYTES`, `_MAX_HEARTBEAT_TTL_MS`, `_MAX_TCP_KEEPALIVE_SECS`,
`_MAX_TCP_KEEPALIVE_CNT`, `_MAX_ZAP_DOMAIN_BYTES`, `_MAX_ROUTING_ID_BYTES`,
`_MAX_INPROC_NAME_BYTES`, `_MAX_IPC_ENDPOINT_BYTES`, `_UPSTREAM_SHARE_DIVISOR`, `_UPSTREAM_SHARE_FLOOR`,
`_COOKIE_LIFETIME_MS`, `_CURVE_KEY_LEN`, `_CURVE_KEY_TEXT_LEN`, `_SUBSCRIBE_PREFIX`,
`_CANCEL_PREFIX` and `_MONITOR_CAPACITY`. A unit test compares every one with the Rust value. The
strings the Rust crate has as constants are functions, because cbindgen has no string constants:
`weida_zmq_zap_endpoint()` (`inproc://zeromq.zap.01`), `_zap_name()`, `_zap_version()` and
`weida_zmq_steer_command(steer)` (`PAUSE`, `RESUME`, `TERMINATE`, `STATISTICS`).

## TLS

None: ZeroMQ has CURVE, PLAIN and ZAP instead, below.

## Options

`weida_zmq_socket_options` has one setter per public field of `SocketOptions`, named by R1 and R7:
a duration is `_set_<field>_ms(int64_t)` with a negative value for none (libzmq's `-1` or `0`
sentinel, which the setter's documentation names per field), a flag is an `int`, a count a
`uint64_t`, an optional string is NULL for none, optional bytes are NULL with a length of 0 for none,
an enumeration a constant. The fields that nest are flat: `PipeConfig`'s high-water marks are
`_set_sndhwm` and `_set_rcvhwm`, its byte ceilings `_set_outgoing_max_bytes` and
`_set_incoming_max_bytes`. The keys are bytes: `_set_curve_publickey`, `_set_curve_secretkey` and
`_set_curve_serverkey` take 32 binary octets or 40 characters of Z85, as `zmq_setsockopt` does, and
`_set_routing_id` runs `RoutingId::new`. `_validate`, `_validate_for(socket_type)`,
`_subscription_limits`, `_security`, `_authorizes`, `_message_limits` and `_next_reconnect_ivl_ms`
are the pure methods of `SocketOptions`, as getters on the builder.

A value the library refuses is refused **where the socket is made**, which runs `with_options`'s
validation: an option that means nothing for the socket type (`ZMQ_ROUTER_MANDATORY` on a DEALER,
`ZMQ_PROBE_ROUTER` on a PUB, the `ZMQ_XPUB_*` options off an XPUB) fails with
`-WEIDA_ZMQ_EINVALID_VALUE` and a message naming it. Nothing is silently ignored.

The option table is the library's answer for every `zmq_setsockopt` and `zmq_ctx_set` option:
`weida_zmq_option_count()` rows, each read by index (`_name`, `_scope`, `_honoured`, `_binding` for an
honoured row, `_refusal_kind` and `_refusal` for a refused one) and found by libzmq's name
(`weida_zmq_option_find`). `weida_zmq_option_honoured_binding(name, ...)` is `optiontable::honoured`:
the binding, or the refusal as `-WEIDA_ZMQ_EINVALID_VALUE`.

`weida_zmq_socket_options_set(o, name, value)` sets an integer or boolean row by libzmq's name, as
`zmq_setsockopt` does and in its units: milliseconds, except `ZMQ_TCP_KEEPALIVE_IDLE` and `_INTVL`,
which are seconds; a boolean is 0 or 1; `-1` is none for `ZMQ_SNDTIMEO`, `ZMQ_RCVTIMEO`,
`ZMQ_RECONNECT_IVL` and the `ZMQ_TCP_KEEPALIVE*` rows, and `0` is none for `ZMQ_RECONNECT_IVL_MAX`,
`ZMQ_HANDSHAKE_IVL`, `ZMQ_CONNECT_TIMEOUT` and `ZMQ_HEARTBEAT_*`. `weida_zmq_socket_options_set_bytes(o,
name, data, len)` sets the byte rows (`ZMQ_ROUTING_ID` and `ZMQ_IDENTITY`, `ZMQ_XPUB_WELCOME_MSG`,
`ZMQ_PLAIN_USERNAME`, `ZMQ_PLAIN_PASSWORD`, `ZMQ_ZAP_DOMAIN`, `ZMQ_CURVE_PUBLICKEY`, `_SECRETKEY`,
`_SERVERKEY`), NULL with a length of 0 being none. Both land on the field of the typed setter and
validate as it does; a value out of the row's range, a row of the other kind, a refused row
and an unknown name are `-WEIDA_ZMQ_EINVALID_VALUE` naming the reason, and nothing is changed.

## Endpoints and connecting

An endpoint is text (`tcp://host:port`, `ipc://path`, `inproc://name`); `weida_zmq_endpoint_parse`
checks one under libzmq's length rules and the handle reads it back (`_text`, `_transport`,
`_tcp_host`, `_tcp_host_kind`, `_tcp_port`, `_ipc_path`, `_inproc_name`, `_has_wildcard_port`). Every
other ZeroMQ transport is `-WEIDA_ZMQ_EPROTONOSUPPORT`. **`ipc://` exists where Unix sockets do**;
on Windows a bind or connect of one fails with the library's own error.

| Function (each socket type) | Rust | Returns |
| --- | --- | --- |
| `weida_zmq_<t>_socket_bind(s, endpoint, &op)`, `_bind_op_wait(op, timeout_ms, &endpoint)` | `bind` (op) | the endpoint actually bound: `tcp://127.0.0.1:*` comes back with the port |
| `_connect(s, endpoint)` | `connect` | 0; returns as soon as the peer exists |
| `_unbind(s, endpoint)` | `unbind` | 0, `-WEIDA_ZMQ_ENOENT` |
| `_disconnect(s, endpoint, &discarded)` | `disconnect` | what the queue held |
| `_last_endpoint(s, &endpoint)` | `last_endpoint` | 1 and a handle, or 0 |
| `_peer_count(s, &n)`, `_connections(s, &peers)` | `peer_count`, `connections` | the count; a snapshot list |
| `_socket_type(s)` | `socket_type` | the `WEIDA_ZMQ_SOCKET_TYPE_*` constant |
| `_monitor(s, events, &monitor)`, `_close(s)` | `monitor`, `close` | |

## Sockets and threads

A Rust socket is `Send` and not `Sync`, and its sends and receives take `&mut self`: libzmq's rule
is "one thread at a time, or undefined behaviour". R5 requires every handle to be usable from any
thread, so a C socket holds the Rust socket behind a lock and the ZeroMQ rule becomes "the C layer
serialises", without changing the Rust library (`src/held.rs`):

- **A receive is a try (R3a).** `_recv(s, timeout_ms, &message)` polls a take whose future owns the
  lock; a try that gave up leaves the take in flight and the next try resumes it, so nothing already
  received is lost. `_try_recv` is `_recv` at a timeout of 0. A take that waits for a message holds
  the socket, so **any other call on the socket cancels it first**, which is safe because the
  library's receives are cancellation safe: that is what lets a thread poll a socket with a timeout
  and still call `connect` or `subscribe` between two polls. The readiness descriptor is raised
  again after the cancellation, so a thread waiting on it starts a new take.
- **A send is an op (R3b).** `_send(s, message, &op)` copies the message and starts the send on the
  reactor; the op's task owns the lock while the send waits for room (`ZMQ_SNDTIMEO` bounds it), and
  dropping the op before it finished cancels the send: the message is not sent. The op takes its
  turn at the lock in `_send` itself, before the task runs, so the socket is the op's (or the op is
  queued for it, behind the ops started before) from `_send`'s return; a device and `serve_pair`
  take their sockets the same way. `_try_send` is `ZMQ_DONTWAIT`'s form, a plain function. A send
  that waited `ZMQ_SNDTIMEO` fails with the library's own `EAGAIN`; the Rust per-call
  `send_timeout` is the op wait's `timeout_ms` (R4).
- **Everything else is a short synchronous access** that cancels a take that waits and tries the
  lock. **While an op in flight holds the socket the call answers `-WEIDA_ZMQ_EAGAIN`** (`errno`
  NULL): wait for the op or drop it, then call again. Nothing ever blocks on the lock except
  `_split`, which waits for an op in flight because the handle it consumes cannot be given back.
- **A close needs no lock.** `_close(s)` closes the Rust socket through the `Closer` the handle
  keeps beside the lock, so it never answers `-WEIDA_ZMQ_EAGAIN` and never waits: a take or an op
  in flight on the socket (a send, a proxy holding it, whichever way the proxy uses it) ends with
  `-WEIDA_ZMQ_ENOTSOCK`, the take's descriptor raised (R11), and so does every send and receive
  after it. That is how a thread parked in a receive with no deadline is stopped from another
  (`abi::a_close_ends_the_receive_in_flight_and_raises_its_descriptor`).
- **A call that needs the socket goes first.** A send, an access or a split takes a ticket before it
  cancels the take, and a receive try that finds a ticket outstanding neither starts nor resumes a take: it
  waits (within its timeout) with its waker registered, and the ticket's drop wakes it and raises the
  descriptor. A thread that re-arms its receive at once, in a loop of short tries, therefore cannot win the
  lock back from the call it made wait (`held::tests::a_send_gets_the_socket_from_a_receive_that_re_arms_at_once`).
- **Concurrent send and receive on one socket: split it.** The halves of DEALER, ROUTER, PAIR, XPUB
  and XSUB (`weida_zmq_<t>_socket_split(s, &first, &second)`, **consumes** `s`, R6) are handles with
  locks of their own, so a receive in flight on one does not hold up the other. REQ and REP have no
  halves: their two directions alternate, which a split would promise away.

## The eleven sockets

What each socket type exports besides the endpoint functions above (`<t>` is the type's C name,
`weida_zmq_<t>_...`; a half has the functions of its direction only):

| Socket | Receives | Sends | Also |
| --- | --- | --- | --- |
| `req_socket` | `_fd`, `_recv` | op `_send`, `_try_send` | `_awaiting_reply` |
| `rep_socket` | `_fd`, `_recv` | op `_send` reporting a drop | `_owes_reply` |
| `dealer_socket` | `_fd`, `_recv` | op `_send`, `_try_send` | `_split`, `_as_device` |
| `router_socket` | `_fd`, `_recv` | op `_send` and `_try_send`, both reporting a drop | `_peers`, `_split`, `_as_device` |
| `pub_socket` | | `_publish` | `_subscriber_count`, `_anybody_wants`, `_as_device` |
| `sub_socket` | `_fd`, `_recv` | | `_subscribe`, `_unsubscribe`, `_subscriptions`, `_as_device` |
| `xpub_socket` | `_fd`, `_recv`, `_recv_forwarded` | `_publish` | `_subscribe`, `_unsubscribe`, `_refuse`, `_subscriber_count`, `_anybody_wants`, `_split`, `_as_device` |
| `xsub_socket` | `_fd`, `_recv` | `_send` (publish-shaped) | `_subscribe`, `_unsubscribe`, `_subscriptions`, `_split`, `_as_device` |
| `push_socket` | | op `_send`, `_try_send` | `_as_device` |
| `pull_socket` | `_fd`, `_recv` | | `_as_device` |
| `pair_socket` | `_fd`, `_recv` | op `_send`, `_try_send` | `_has_peer`, `_split`, `_as_device` |

Halves: `dealer_send` (send), `dealer_recv` (receive), `router_send` (reporting send and `_try_send`,
`_peers`), `router_recv` (receive, `_peers`), `pair_send`, `pair_recv`, `xpub_publish` (`_publish`,
`_subscriber_count`, `_anybody_wants`), `xpub_recv` (receive, `_recv_forwarded`, `_subscribe`,
`_unsubscribe`, `_refuse`) and `xsub_send` (`_send`, `_subscribe`, `_unsubscribe`, `_subscriptions`),
`xsub_recv` (receive). A half's method is named after the half, so a DEALER's sending half sends with
`weida_zmq_dealer_send_send`.

Three shapes of send, as the library has them (`zmq_socket(3)`'s "action in mute state"):

- **Blocking** (REQ, DEALER, PUSH, PAIR): the op yields nothing; a full queue or no peer waits, and
  `ZMQ_SNDTIMEO` turns the wait into the library's `EAGAIN`.
- **Reporting** (REP, ROUTER): the op's wait writes `WEIDA_ZMQ_SENT_QUEUED` or `_DROPPED` to an
  `int`: the message was thrown away because the queue was full, a peer was gone or an id was
  unknown, which libzmq reports as success. With `ZMQ_ROUTER_MANDATORY` an unroutable message is
  `-WEIDA_ZMQ_EHOSTUNREACH` instead.
- **Publishing** (PUB, XPUB, XSUB, XPUB's and XSUB's halves): never blocks and never fails on a full
  queue, so it is a plain function writing a `weida_zmq_published`; a closed socket is
  `-WEIDA_ZMQ_ENOTSOCK`.

REQ's alternation is the library's: a second request before the reply is `-WEIDA_ZMQ_EFSM` (errno
`"EFSM"`), a receive with none outstanding too, unless `ZMQ_REQ_RELAXED` lifts it.

## Messages

A message is a handle of frames: `weida_zmq_message_new` (no frames yet), `weida_zmq_message_single`
(one frame), `weida_zmq_message_add_frame`, and what every receive returns. `_len` is the number of
frames, `_frame_data(m, index, &len)` the bytes of one (NULL past the end, a non-NULL pointer with a
length of 0 for an empty frame, valid until the message is dropped), `_total_bytes` the payload.
A send copies the message (a frame is reference counted, so the copy is of references), so the
handle may be changed, sent again or dropped afterwards. A message of no frames does not exist in
ZMTP: sending one is `-WEIDA_ZMQ_EINVALID_VALUE`.

## Subscriptions

SUB and XSUB take prefixes (`_subscribe`, `_unsubscribe`, `_subscriptions`): subscriptions are
additive and not idempotent, so two subscriptions to one prefix need two cancellations. A
publisher matches the first frame against each peer's table. `weida_zmq_subscriptions` is the table
as a handle (`_new`, `_subscribe` and `_cancel` returning 1 with whether it was the first or last,
or 0 for a refusal, `_matches`, `_len`, `_is_empty`, `_refused`, `_max_bytes`, `_prefixes`,
`_counted`), shared with the live connection when it comes from `weida_zmq_peer_subscriptions`.
`weida_zmq_subscription_write_message_form` and `_read_message_form` are the helpers of the
ZMTP 2.0 one-frame form, and `weida_zmq_upstream_share` the share a forwarding table gives one
subscriber. An XPUB receives its subscribers' subscriptions as messages (`%x01` or `%x00` and the
prefix); `_recv_forwarded` is the receive a forwarding device uses.

## Peers and identities

`_connections` is a snapshot: `weida_zmq_peer_id`, `_connected`, `_attempts`, `_announced`,
`_endpoint` (1 and a handle for a peer this socket dialled, 0 for one that arrived on a bound
endpoint), `_identity` (the routing id it announced), `_user_id` (what a ZAP handler returned),
`_credentials` (what the kernel says about a local `ipc://` peer: uid, gid, pid, which is an
observation and never to authorize on) and `_subscriptions`. A ROUTER addresses peers by
`weida_zmq_routing_key`: the id the peer announced (`ZMQ_ROUTING_ID` on the peer, set with
`weida_zmq_socket_options_set_routing_id`) or one the socket generated; `_peers` lists them.

## CURVE keys

Keys are bytes: `weida_zmq_curve_keypair(public32, secret32)` is `zmq_curve_keypair`, and
`_public_key_parse`, `_public_key_to_z85`, `_secret_key_parse`, `_secret_key_public_key`,
`_secret_key_to_z85` convert between the 32 binary octets and the 40-character Z85 form (with a
terminating NUL in the 41 bytes written). The socket options take either form. The secret key is the
caller's to protect and to wipe; the library wipes its own copy.

## ZAP

ZAP needs no callback: a handler is an ordinary REP socket bound to `weida_zmq_zap_endpoint()`
(`inproc://zeromq.zap.01`) on the context whose sockets it serves. It receives a request, reads it
with `weida_zmq_zap_request_decode` (`_request_id`, `_domain`, `_address`, `_identity`, `_mechanism`,
`_credential_count` and `_credential`, `_plain_credentials`, `_local_principal`), answers with
`weida_zmq_zap_reply_allowed(request_id, ..., user_id, metadata, ...)` or `_refused(request_id, ...,
status, text)` and sends `weida_zmq_zap_reply_encode`'s message back. A PLAIN server
(`weida_zmq_socket_options_set_plain_server`) always asks the handler; NULL and CURVE servers ask
when a ZAP domain is set (`_set_zap_domain`) or a handler is bound. A refused connection never
delivers a message: the socket's monitor reports `WEIDA_ZMQ_EVENT_HANDSHAKE_FAILED_AUTH`.

```c
/* the handler thread */
weida_zmq_rep_socket_recv(zap, -1, &wire);                      /* a request */
weida_zmq_zap_request_decode(wire, &request);
weida_zmq_zap_request_plain_credentials(request, &user, &ulen, &pass, &plen);
/* ... decide ... */
weida_zmq_zap_reply_allowed(id, id_len, "admin", NULL, 0, &reply);
weida_zmq_zap_reply_encode(reply, &answer);                     /* then send it on `zap` */
```

## Monitoring

`weida_zmq_<t>_socket_monitor(s, events, &monitor)` is `zmq_socket_monitor`: a try handle of typed
events (`weida_zmq_monitor_recv(m, timeout_ms, &event)`, `_fd`), each with `_id` (a
`WEIDA_ZMQ_EVENT_*`), `_endpoint`, `_reason` and `_value`. A monitor ends when its socket is closed
or gone (one made of a closed socket at once), which a receive reports as `-WEIDA_ZMQ_ENOTSOCK`
after a last `WEIDA_ZMQ_EVENT_MONITOR_STOPPED` where the mask asks for it: the end of the stream,
not a failure. One that was not read fast enough holds `WEIDA_ZMQ_MONITOR_CAPACITY` events and
drops the oldest: the receive that finds it answers `-WEIDA_ZMQ_EAGAIN` **with
`weida_zmq_last_error_errno` non-NULL**, and the
stream continues. `weida_zmq_monitor_serve_pair(m, pair, &op)` renders the same stream onto a PAIR
socket in libzmq's two-frame `inproc://` form (what the zguide's Espresso recipe reads), holding the
PAIR socket until the op is dropped or the monitored socket is gone; `_event_encode` and
`_event_decode` are that two-frame form.

## Devices

`weida_zmq_<t>_socket_as_device(s, &device)` makes a device end of a DEALER, ROUTER, PUB, SUB, XPUB,
XSUB, PUSH, PULL or PAIR socket (REQ and REP are not device ends: their alternation is the
application's to drive; nor are halves). `weida_zmq_proxy(front, back, capture_or_NULL, &op)` and
`weida_zmq_proxy_steerable(front, back, capture_or_NULL, control, &op)` run `proxy` and
`proxy_steerable` as an op: each socket is held for the op's time (calls on it answer
`-WEIDA_ZMQ_EAGAIN`, except `_close`), dropping the op ends the device and gives the sockets back,
and the sockets are not consumed. The wait writes a `weida_zmq_proxy_statistics`. A device ends
with `-WEIDA_ZMQ_ETERM` or `-WEIDA_ZMQ_ENOTSOCK` when its sockets go away (the ordinary endings)
and, steerable, with 0 on `TERMINATE`. The `_close` of any of its sockets ends it with
`-WEIDA_ZMQ_ENOTSOCK` at once, whichever way the device uses the socket: a side it only writes to
(a PUSH, a PUB), the capture socket, the control socket, and the data sockets of a paused device,
which it does not read (`abi::the_close_of_any_socket_of_a_device_ends_it`). The control messages
are `weida_zmq_steer_command(WEIDA_ZMQ_STEER_*)` and the reply to `STATISTICS` is read with
`weida_zmq_proxy_statistics_decode`. One socket cannot be two ends of one device
(`-WEIDA_ZMQ_EINVAL`).

## Readiness

Every try and op has a descriptor (R11): `weida_zmq_<t>_socket_fd` for a receiving socket or half,
`weida_zmq_monitor_fd`, and `_op_fd` for each op, all for `weida_zmq_poll`. A receive's descriptor is
raised once when first asked for and stays raised until a try returns `-WEIDA_ZMQ_EAGAIN`, so a
message that arrived before the first try is not missed; that first try may find nothing, the stale
wake R11 allows. A try on a socket another call has cancelled raises it again.

## Decisions this mapping took

- **A socket handle holds the Rust socket behind a lock; a receive is a try whose take is cancelled
  by any other call; a send is an op.** The plan said the C socket "holds the Rust socket behind
  its lock, so concurrent C callers serialise". Three things follow that it did not say. A take
  that waits holds the lock, so a caller that polls with a timeout would otherwise be unable to call
  `connect` or `subscribe` between two polls: the access cancels the take, which is safe because the
  receives are cancellation safe, and `Lent` (which keeps the state inside the future) could not do
  that. A send is an op because R3b says so for a one-shot future, and because a send that waits
  must hold the socket; the op's drop is the cancellation of a send, and `ZMQ_SNDTIMEO` stays an
  option (below).
  And an access while an op in flight holds the socket answers `-WEIDA_ZMQ_EAGAIN` instead of
  blocking, so a caller can never deadlock itself on its own op. `src/held.rs` is private to the
  crate and is the one helper a later core could hoist (the same shape serves any library whose
  receive takes `&mut self` and whose accessors must not wait for it).
- **`_close` is not an access.** It used to be one, so it answered `-WEIDA_ZMQ_EAGAIN` while a
  send waited for room, and a close that cancelled a waiting take left a socket whose next take
  waited for ever. A close has to reach the socket that a waiting call holds, because ending that
  call is what a close from another thread is for, so the handle keeps the Rust socket's `Closer`
  (`closer()`, a weak handle that closes without the socket) and `_close` takes no lock. The Rust
  library ends every send and receive of a closed socket with `ENOTSOCK`, and a device at the close
  of any of its sockets (it waits on each socket's close beside its loop, so one it only writes to
  is no exception), so what was in flight ends there and not in this layer. A device end hands the
  device its socket's own `Closer` for that.
- **Halves are handles of their own.** The Rust `split` gives two values that share the connections
  and not the pattern state; each is a handle with its own lock, which is how concurrent send and
  receive is offered. A half has no endpoint functions (the Rust halves have none).
- **`proxy` over device handles.** `Device` is a trait the socket types implement and `proxy` is
  generic over it, so a C socket becomes a `weida_zmq_device` (a type-erased end that borrows the
  socket's lock for the op's time) and the generic function is instantiated once. The plan said the
  ops would "consume" the sockets for the duration; the sockets are not consumed here, they are
  held, so they are usable again when the op ends, as in Rust where `proxy` borrows them.
  Custom devices are refused.
- **ZAP is a REP socket, as in Rust.** No callback is needed, so there is no request queue in this
  library; `weida_zmq_zap_*` are the value types a handler reads and writes.
- **The option table maps to typed setters and to a generic setter by name.** The typed setters are
  one per field, in the units R7 gives (milliseconds, negative for none). Beside them
  `weida_zmq_socket_options_set(opts, name, value)` and `_set_bytes(opts, name, data, len)` take
  the table's row by libzmq's name (`"ZMQ_SNDHWM"`) in libzmq's own units. The plan said "by option
  number": the Rust table is keyed by name and records no option numbers, and numbers are libzmq's
  C constants that a binding takes from `zmq.h`, so the ABI takes the name, which is what
  `weida_zmq_option_find` and the table already use; a number-keyed setter would need a second
  table that can drift. A refused row answers with the row's own refusal, a name the table has not
  with the table's message. Two honoured rows are not options of a socket and say where they go:
  `ZMQ_MAX_SOCKETS` and `ZMQ_LINGER` are the context's (`weida_zmq_context_config_set_*`),
  `ZMQ_SUBSCRIBE` and `ZMQ_UNSUBSCRIBE` are socket methods.
- **Error names.** `EAGAIN` is the ABI's, `EINVAL` and `EINTR` are `WEIDA_ZMQ_EINVALID_VALUE` and
  `WEIDA_ZMQ_EINTERRUPTED` (above), and the errno name is recorded as the record's condition and
  read with `weida_zmq_last_error_errno`.
- **Plain numbers are C structs** (`weida_zmq_published`, `_discarded`, `_proxy_statistics`): they
  have no state and a handle per number would be a drop per message.
- **One message handle for both directions.** A received message and a message to send are the same
  type, since a frame list is all either is.
- **Names of the XPUB and XSUB types** are `xpub` and `xsub`, not `x_pub` and `x_sub`: the snake case
  of an acronym followed by a word is the word's own, as `weida_runtime` is not `weida_r_untime`.
- **Two timeouts, as in the plan's rule 2.** `ZMQ_SNDTIMEO` and `ZMQ_RCVTIMEO` are socket options
  (`weida_zmq_socket_options_set_send_timeout_ms`, `_set_recv_timeout_ms`, and the generic setter by
  name), enforced by the library: a send or a receive that waited that long ends with the library's
  own `EAGAIN`, which is `-WEIDA_ZMQ_EAGAIN` **with `weida_zmq_last_error_errno` non-NULL**, and the
  message is not sent. The per-call `timeout_ms` of a try or op wait (R4) is the caller giving up:
  `-WEIDA_ZMQ_EAGAIN` with the errno NULL, and nothing is lost: a receive in flight is resumed by
  the next try and a send in flight keeps going until it is waited on again or dropped. The
  Rust per-call methods `send_timeout(msg, duration)` and `recv_timeout(duration)` have no
  counterpart, since `timeout_ms` is exactly that. `try_recv` is `recv` at a timeout of 0.
- **`ipc://` is Unix only**, as in the Rust library; tests of it are `cfg(unix)`.
- **String constants are functions**, because cbindgen cannot emit them.
