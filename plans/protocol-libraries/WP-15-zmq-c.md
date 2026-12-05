# WP-15: libweida_zmq

Read [WP-10](WP-10-protocol-c-common.md) and the reference crate of WP-11 first. The largest
surface of the six; budget accordingly.

## The library

`crates/zmq/weida-zmq`: ZeroMQ (ZMTP 3.1). Features `blocking`, `libzmq-interop`; no TLS (CURVE,
PLAIN, ZAP instead). Parity document `docs/libraries/zmq.md` (complete).

Surface (about 115 types, 300-400 `pub fn`):

- `Context` (`context.rs:150`; `owned` :204; `shutdown` consumes it), `ContextConfig
  {max_sockets, worker_threads, close_budget}` (:51).
- Eleven sockets: Req, Rep, Dealer, Router, Pub, Sub, XPub, XSub, Push, Pull, Pair. Shared
  operations (`socket.rs:112-207`): `connect`, `bind` (async: an op), `unbind`, `disconnect`,
  `last_endpoint`, `peer_count`, `connections`, `socket_type`, `monitor`, `close`; per socket
  `send`/`try_send`/`send_timeout`, `recv`/`try_recv`/`recv_timeout` (`&mut self`).
- Pub/Sub `subscribe`, `unsubscribe`, `subscriptions`; Router `peers`; `split()` into send and
  receive halves for Dealer, Router, Pair, XPub, XSub (`split.rs`).
- `Multipart`/`Message` (`message.rs`), `Endpoint`.
- `SocketOptions` (43+ fields, `options.rs:141`; `validate` :589, `validate_for` :842), the
  98-row `OPTIONS` table (42 honoured, 56 refused), `Security` (:95).
- CURVE: `CurvePublicKey` (`curve.rs:221`), `CurveSecretKey` (:276), `keypair()` (:351); PLAIN;
  ZAP value types `ZapRequest`, `ZapReply`, `ZapStatus`, `ZapUserId` (`zap.rs:145-372`).
- Monitoring: `socket.monitor(MonitorEvents) -> Monitor`; `Monitor::recv`, `try_recv`,
  `resubscribe` (`monitor.rs:487-517`); `MonitorEvent` (:208-263).
- Devices: `proxy<F, B, C: Device>` (`proxy.rs:489`) and `proxy_steerable` (:531),
  `ProxyStatistics` (8 counters).
- Errors: 19 errno-named variants (`error.rs:46-115`), `errno()`, `cause()`.

## Decisions this package makes

- **`!Sync` sockets at a thread-safe ABI.** `SocketCore` is `Send + !Sync` on purpose, enforced
  by trybuild tests (`tests/thread_rule/`). R5 requires any handle usable from any thread: the C
  socket holds the Rust socket behind its lock, so concurrent C callers serialise, and the
  ZeroMQ rule ("one thread at a time") becomes "the C layer serialises" without changing the
  Rust library. Split halves are separate handles with separate locks, which is how concurrent
  send and receive is offered.
- **Devices.** `proxy` is generic over a `Device` trait; the C ABI offers `weida_zmq_proxy` and
  `_proxy_steerable` over two (three) socket handles as ops, consuming them for the duration;
  custom devices are refused.
- **ZAP needs no callback**: it is an ordinary REP socket on `inproc://zeromq.zap.01`; document
  it in `docs/c/zmq.md` with an example.
- **Options:** the table of 98 rows maps to `weida_zmq_socket_options_set(opts, name, value)` by
  option number plus typed setters for the honoured rows, as the Python binding did with
  `set(name, value)` and `OPTIONS`.
- **Errno names:** `EINVAL` and `EINTR` (`error.rs:66`, `:93`) are named like ABI codes: apply
  WP-10 rule 7 and write the mapping into `docs/c/zmq.md`.

## Tests

Unit tier: the mapping at the Rust level and the exports at timeout 0. `inproc`, `tcp` and `ipc`
round trips per socket pair through the exports in `mod io`; the zeromq-rs interop
(`tests/io/interop_zmqrs.rs`, always run) as the model for an interop C smoke.
