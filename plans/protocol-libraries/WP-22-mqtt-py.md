# WP-22: weida-mqtt for Python on cffi

Read [WP-21](WP-21-python-protocol-common.md) first. **Runs first and alone**: the reference for
WP-23..27. Depends on WP-11.

## What exists

`crates/mqtt/weida-mqtt-py` (PyO3; `weida-mqtt` with `default-features = false` plus
`blocking`, so no TLS). Import `weida_mqtt`. Parity document `docs/libraries/mqtt-py.md`.

- Classes: `Context`, `Client`, `Events`, `Session`, `ConnectOptions` (19 keywords), `Will`,
  `Message`, `Delivery`, `Subscription`, `Completion`.
- Functions: `matches`, `check_topic_filter`, `check_topic_name`. Constants:
  `NORMAL_DISCONNECTION`, `DISCONNECT_WITH_WILL_MESSAGE`, `DEFAULT_RECEIVE_MAXIMUM`,
  `DEFAULT_TOPIC_ALIAS_MAXIMUM`, `MAX_TOPIC_BYTES`, `SHARE_PREFIX`.
- 51 exception classes under `MqttError`.
- Asyncio: `await context.connect(addr, options)` returns `(client, events)`. Sync:
  `weida_mqtt.sync` with `Context`, `Client`, `Deliveries` (`recv(timeout=...)`, iteration;
  `publish` has no timeout by design); `sync` is registered in `sys.modules` as a submodule.
- Tests: `tests/{conftest,test_sync,test_hardening,test_interop,test_values}.py`, `waits.py`.
  The `broker` fixture (`conftest.py:36-41`) skips unless rumqttd 0.20.0 answers on
  `127.0.0.1:21884` (config `crates/mqtt/weida-mqtt/tests/interop/rumqttd.toml`), and not only
  `test_interop.py` uses it: nine tests in `test_sync.py` and `test_hardening.py:100` do too.
  The only broker-free peer answers CONNECT and nothing else.

**Acceptance needs a broker:** install rumqttd locally (`cargo install rumqttd --version 0.20.0`,
as `develop.sh:7-9` documents) and start it before the suite, so the acceptance runs every
round trip instead of skipping it; the report lists the tests that ran against it.

## What is new

- **TLS:** `ConnectOptions(tls=...)` with a TLS value built from CA PEM (bytes or path), optional
  client identity PEM, server name; `Client.is_encrypted` becomes meaningful.
- **Enhanced authentication:** the `Authenticator` the PyO3 binding could not express
  (`connect_with`, `reauthenticate`), as the C request queue: proposed API, an async iterator of
  challenges on the connect call (`async for challenge in context.authenticate(addr, options,
  method)` answering with `challenge.respond(data)`), and the sync equivalent. Decide and record
  the final shape in the parity document.

## Notes

The 51 exception classes map from `WEIDA_MQTT_E*` codes and the reason-code record field; keep
the class names and hierarchy exactly (tests assert on them).

## The combination test (moved here from WP-20)

With the package, `weida` and `weida-native-full` installed from local wheels into one fresh
venv: `weida` and `weida_mqtt` both load `libweida_full` (each exposes its loaded library path;
assert they are equal), and the package's unit tier passes in that environment.
