# WP-90: Rust features and crates.io

**Worker:** fast. **Depends on:** WP-00 with a yes to README §5 question 3. **Parallel with:**
anything (it touches no C or language package).

## Goal

The Rust half of the shape: `weida-mqtt` is usable on its own, or through `weida` with the
`mqtt` feature, sharing the caller's Tokio runtime as Rust crates always do.

## Owns

- `Cargo.toml` (root): `[workspace.dependencies]` entries for every protocol crate that lacks
  one (`weida-mqtt` has none today)
- `crates/weida/Cargo.toml` (`[features]`, optional dependencies), `crates/weida/src/lib.rs`
  (the re-exports), `crates/weida/README.md` (features table)
- the `publish = false` lines of `weida-zmtp`, `weida-zmq`, `weida-sp`, `weida-nng`,
  `weida-mqtt-codec`, `weida-mqtt`, `weida-amqp-codec`, `weida-amqp`, `weida-nats-codec`,
  `weida-nats`, and their `README.md` (crates.io renders it)
- the CI feature rows: `.zeughaus-ci/build.sh:53` (`features=`) and the twin in
  `.zeughaus-ci/check-windows-amd64.ps1` (send these two lines to the director if a wave holds
  those files), and `docs/LOOP.md` §6 (WP-28 sends its LOOP.md line here)
- `AGENTS.md` "Version cycle" (the protocol crates; WP-28 changes the `weida-mqtt-py` line of the
  same section, so the director merges the two)

## Change

1. Features on `weida`: `mqtt = ["dep:weida-mqtt"]`, `amqp`, `nats`, `nng`, `zmq`, `http`, and
   `full` (all six); `#[cfg(feature = "mqtt")] pub use weida_mqtt as mqtt;` and so on. The
   protocol crates' own features (`tls`, `blocking`) are reachable as `weida-mqtt/tls` through
   the dependency's features or passthrough features (`mqtt-blocking`), decided and documented
   in the README table.
2. Remove `publish = false` from the ten crates; check each has `description`, `license`,
   `repository`, `readme` through `[workspace.package]`; `weida-zmtp` already has a crates.io
   release (alpha.2), the others are new names: check availability with `cargo search`, and
   rename a taken one by run policy 5 (README §5) before anything is published.
3. `AGENTS.md` "Version cycle" lists the places a release touches; add the protocol crates if
   they need anything beyond `[workspace.dependencies]`.
4. The root `README.md` published-crates paragraph changes with step 2: send the new text to the
   director.

## Acceptance

- `cargo publish --workspace --dry-run --locked` passes (the director runs it; the worker runs
  `cargo package -p <crate> --list` for each of the ten).
- Clippy and the unit tier for `weida` with `--features full`, and the feature rows in the CI
  lists.
