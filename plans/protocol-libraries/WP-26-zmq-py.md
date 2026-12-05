# WP-26: weida-zmq for Python on cffi

Read [WP-21](WP-21-python-protocol-common.md) and the reference package of WP-22 first. Depends
on WP-15. The largest Python surface; budget accordingly.

## What exists

`crates/zmq/weida-zmq-py` (PyO3; `weida-zmq` with `blocking`). Import `weida_zmq`. Parity
document `docs/libraries/zmq-py.md`.

- `Context`, `ContextOptions`, `SocketOptions` (all 98 table rows settable through
  `set(name, value)`, with `OPTIONS` and `option()`), `PyZmqOption`.
- Eleven sockets (`Req`, `Rep`, `Dealer`, `Router`, `Pub`, `Sub`, `XPub`, `XSub`, `Push`,
  `Pull`, `Pair`) and ten split halves (`halves.rs:269-278`).
- `Multipart`, `Sent`, `Published`, `Discarded`; `CurveKey`, `RoutingId`, `ZapUserId`, `Peer`,
  `curve_keypair`; `Monitor`, `MonitorEvent`; `proxy`, `proxy_steerable`, `ProxyStatistics`,
  `CONTROL_*`; `DEFAULT_*`, `ZAP_ENDPOINT`; 19 exception classes under `ZmqError`.
- Asyncio is the main surface; `weida_zmq.sync` has `Sync*` classes.
- Tests: `tests/test_{sync,options,messages,interop,security,monitor,split,sockets}.py`,
  `waits.py`, `roundtrip_cost.py` at the crate root; interop through pyzmq
  (`pytest.importorskip("zmq")`, `WEIDA_PY_EXTRA=pyzmq`).

## What changes and what is new

- **Concurrency:** the C layer serialises callers of one socket (WP-15); the Python package keeps
  the documented rule (`zmq-py.md:135-146`) and the split halves as the concurrent path.
- **New, as far as WP-15 maps them:** option getters; `sock.fd`-style readiness exposure is
  refused unless WP-15 offers it.
- `roundtrip_cost.py` is re-measured on the cffi package and the result recorded in
  `docs/libraries/zmq-py.md` beside the PyO3 figure.
