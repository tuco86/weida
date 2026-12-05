# WP-32: interop peers in the CI images

**Deferred** by the owner (README §5 answer 4): not part of the current waves. When it is taken
up: **Worker:** fast. **Depends on:** WP-28 and WP-31 merged (both edit files this package owns);
it runs between two waves, never while a language wave holds `.zeughaus-ci/build.sh`.

## Goal

The interop tests that today are `#[ignore]`d or skip because their peer is absent run in the
nightly, so the parity documents' clause 6 ("backed by interop against a named upstream
version") holds for every protocol, in Rust and in Python.

## Peers (from the survey)

| Protocol | Peer and pinned version | Tests |
| --- | --- | --- |
| mqtt | rumqttd 0.20.0 on 21884, rmqtt 0.23.1 on 21885 (configs in `crates/mqtt/weida-mqtt/tests/interop/`) | `tests/io/interop_rumqttd.rs`, `interop_mqtt5.rs` (12 each), `weida-mqtt-py/tests/test_interop.py` |
| nats | `nats-server` (harness port 14222) | `tests/io/interop_nats_server.rs` (8), Python `test_interop.py` |
| nng | NNG via `nng-sys` (vendored, needs cmake) behind `nng-interop`; pynng for Python | `tests/io/interop_nng.rs` (11) |
| zmq | libzmq 4.3.5 via the `zmq` crate behind `libzmq-interop`; pyzmq for Python | `tests/io/interop_libzmq.rs` (19) |
| amqp | RabbitMQ 4.x | `tests/io/interop_rabbitmq.rs` (4) |

## Owns

`.zeughaus-ci/trixie.Containerfile`, `.zeughaus-ci/python.Containerfile` (a changed file is a new
image tag), the integration-tier invocation in `.zeughaus-ci/build.sh` for the `--ignored`
interop suites and the extra features, `docs/libraries/{mqtt,nats,nng,zmq,amqp}.md` §interop.

## Change

Install the peers in the images (pinned versions, checksums where downloaded), start them in the
nightly's integration tier, run the ignored suites by name; RabbitMQ only if it fits the image
budget (otherwise record why not). Never in the push tier.

## Acceptance

`run_jobs` of `check-linux-amd64` with its test command switched to the integration tier and
filtered to the interop suites (temporary edit, reverted before commit) runs every suite of the
table; each parity document names the version it ran against.
