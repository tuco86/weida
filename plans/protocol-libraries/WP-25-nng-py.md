# WP-25: weida-nng for Python on cffi

Read [WP-21](WP-21-python-protocol-common.md) and the reference package of WP-22 first. Depends
on WP-14.

## What exists

`crates/nng/weida-nng-py` (PyO3; `weida-nng` with `blocking`). Import `weida_nng`. Parity
document `docs/libraries/nng-py.md`.

- `Context`, `SocketOptions` (19 keywords, `tls` not among them), `NngOption`, `Broadcast`,
  `ReqContext`, `ReplyContext`, `SurveyContext`.
- Sockets `Req`, `Rep`, `Push`, `Pull`, `Pub`, `Sub`, `Pair0`, `Pair1`, `Surveyor`,
  `Respondent`, `Bus`; `option()`, `OPTIONS` (the 50-row table, read only), `DEFAULT_*`
  constants; 23 exception classes under `NngError`.
- Asyncio plus `weida_nng.sync`.
- Tests: `tests/{test_interop,test_contexts,test_sockets,test_options,test_sync}.py`,
  `waits.py`; interop through `pynng` (`pytest.importorskip`, `develop.sh` installs it with
  `WEIDA_PY_EXTRA=pynng`). `smoke.py` asserts 15 module attributes exist.

## What is new

- **TLS** (`tls+tcp://`): `SocketOptions(tls=...)` with `AuthMode`; today such a URL fails with
  `EINVAL`.
- **Pipe events**: the pipe-event queue of WP-14 as an async iterator (and a sync one), with an
  `AddPre` verdict the application gives.
- `RawSocket` and `device`, per-endpoint options, IPC peer credentials, as WP-14 maps them.
