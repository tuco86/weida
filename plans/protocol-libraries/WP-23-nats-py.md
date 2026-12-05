# WP-23: weida-nats for Python on cffi

Read [WP-21](WP-21-python-protocol-common.md) and the reference package of WP-22 first. Depends
on WP-12.

## What exists

`crates/nats/weida-nats-py` (PyO3; its `sync` module is implemented in the binding, since the
library has no blocking facade). Import `weida_nats`. Parity document `docs/libraries/nats-py.md`.

- `connect(host, port, **29 options)` (async); `Connection.connect_current`,
  `connect_sharing`.
- `Connection`: `info`, `max_payload`, `headers_supported`, `is_lame_duck`, `lame_duck_notice`,
  `state`, `closed`, `publish`, `publish_with`, `subscribe`, `subscribe_with_queue_group`,
  `request`, `request_many`, `flush`, `close`.
- `Subscription` (with `unsubscribe_after`), `Message`, `RemoteInfo`, `State`; constants
  `NO_RESPONDERS`, `INBOX_PREFIX`, `DEFAULT_PORT`; `__all__` set.
- Signers as Python callables. 25 exception classes under `NatsError` (`NoResponders`,
  `RequestTimeout` distinct).
- Sync: `weida_nats.sync` with `Connection`, `Subscription`, `connect`, `connect_sharing`.
- Tests: `tests/{test_interop,test_asyncio,test_sync}.py`, `scripted.py` (a Python scripted
  server in a daemon thread), `waits.py`; interop skips unless `nats-server` is on `PATH`.

## What changes and what is new

- **Signers** stay Python callables at the API: the package answers the C nonce queue by calling
  the callable (on the waiting thread for sync, in the event loop for asyncio; a coroutine
  function is awaited). Record the threading in the parity document.
- **`connect_current` and `connect_sharing`** existed to share the PyO3 binding's reactor; map
  them onto the C context (sharing a `weida_nats_context`), or retire them with a row in the
  parity document if the C context makes them meaningless.
- **New:** TLS (`connect(..., tls=...)`), `Connection.refusals()` with `Refusal` and
  `RefusalKind`, `Subscription.dropped` and `refusal`, the subject helpers.
