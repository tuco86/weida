# WP-24: weida-amqp for Python on cffi

Read [WP-21](WP-21-python-protocol-common.md) and the reference package of WP-22 first. Depends
on WP-13.

## What exists

`crates/amqp/weida-amqp-py` (PyO3; `sync` implemented in the binding). Import `weida_amqp`.
Parity document `docs/libraries/amqp-py.md`.

- `connect(host, port, *, container_id, hostname, max_frame_size, channel_max, idle_time_out,
  sasl_user, sasl_password, sasl_anonymous, handshake_timeout, worker_threads)` (async; 9 of the
  library's 14 connection options).
- `Connection`, `Session`, `Windows`, `Link`, `Negotiated`, `Credit`, `Delivery`, `Outcome`;
  `CONDITIONS` mapping; 45 exception classes under `AmqpError` (client errors and AMQP
  conditions).
- Sync: `weida_amqp.sync` with `Connection`, `Session`, `Link`, `connect`.
- Tests: `tests/{conftest,broker,test_sync,test_interop,test_asyncio}.py`; interop needs the Rust
  example `fe2o3_peer` (`cargo build -p weida-amqp --example fe2o3_peer`), found through
  `CARGO_TARGET_DIR` or the target directory (`test_interop.py:36-40`); skipped otherwise.
  `pytest-asyncio` is required.

## What is new

- **TLS** (`TlsMode` layered and direct, `tls=` on connect) and SASL `EXTERNAL`.
- The rest of the connection options (capabilities, `close_budget`, `write_timeout`,
  `max_resolved_addresses`), terminus filters and durability, and the six message properties
  the binding left out, as far as WP-13's message builder makes them expressible.

**Acceptance runs the interop:** build `fe2o3_peer` before the suite so `test_interop.py` runs.
