# WP-28: retire PyO3

**Worker:** fast. **Depends on:** WP-22..26 accepted, WP-30 merged (it owns
`.zeughaus-ci/windows.ps1` before this). **Parallel with:** WP-31.

## Goal

Remove the five PyO3 crates and their foundation, now that each directory holds a cffi package,
and every reference to them.

## Owns

- the Rust sources of `crates/{zmq,nng,mqtt,amqp,nats}/weida-*-py` (`Cargo.toml`, `src/*.rs`,
  Rust tests and benches), `crates/py/weida-py-core/**`, `crates/py/develop.sh`,
  `crates/py/package.sh` (the maturin-only shared scripts)
- root `Cargo.toml`: the five `-py` members, the `weida-py-core` member and
  `[workspace.dependencies]` entry, `pyo3`, and the lint exemptions for the PyO3 crates
- `crates/weida/tests/io/unsafe_guard.rs` (its assertion at :155, `allowing.len() >= 6`, counts
  "the six PyO3 crates"; after this package no crate outside the C ABI crates and
  `weida-winpipe` allows unsafe code: assert the new set)
- `.zeughaus-ci/check-darwin-arm64.sh` (`--exclude` line at :15), `.zeughaus-ci/windows.ps1`
  (:67-71), `.zeughaus-ci/trixie.Containerfile` (`python3-dev` and its comment, if nothing else
  needs libpython)
- `AGENTS.md` (the "Version cycle" line naming `crates/mqtt/weida-mqtt-py/Cargo.toml`)
- `docs/ARCHITECTURE.md` (crate list around :461-503), `docs/IMPLEMENTATION.md` (:466-490),
  `deny.toml` if it names pyo3

Lines for `docs/LOOP.md` (owned by WP-90) and `docs/libraries/README.md` (the director) go into
the report.

## Change

Delete, then fix every reference a **case-insensitive** grep for `pyo3`, `weida-py-core`,
`weida_py_core`, `maturin` and `abi3` finds outside `docs/decisions/` (decision notes stay as
records), `docs/BACKLOG.md` and `docs/NIGHTLOG.md` (logs stay as written). `cargo update -w
--offline` for the lockfile.

## Acceptance

- The grep of the change step finds nothing outside the excluded files.
- `cargo metadata` lists no `-py` crate and no `pyo3`; `cargo check --workspace --all-targets`
  passes; the director's workspace gate covers clippy.
- `unsafe_guard` passes: through `run_jobs` of `check-linux-amd64` with the integration tier
  filtered to `test(unsafe_guard)` (temporary job edit, reverted before the last commit).
- Each `crates/<family>/weida-<p>-py` still builds its wheel (`package.sh`).
