# WP-01: the C ABI core crate

**Worker:** good. **Depends on:** WP-00. **Blocks:** WP-11..17, WP-20.

## Goal

Move the protocol-agnostic C ABI machinery out of `crates/weida-c` into a new crate
`crates/weida-c-core`, generic over the library's error type, so that every protocol C library
(WP-11..16) is a thin layer of its own API over it, and `libweida`'s ABI does not change by a
single byte.

## Owns

- `crates/weida-c-core/**` (new)
- `crates/weida-c/src/**`, `crates/weida-c/Cargo.toml`, `crates/weida-c/build.rs`
- root `Cargo.toml`: the `members` line `crates/weida-c-core` and a `[workspace.dependencies]`
  entry for `weida-c-core` (each protocol C crate adds its own explicit member line later; no
  glob: cargo fails on a glob that matches no directory yet)
- `docs/c/implementing.md` (new): how a protocol C crate is built on the core

## Inputs to read first

- `docs/c/README.md` (R1-R13) and `docs/c/resolver.md` (a queue answered by the caller)
- `crates/weida-c/src/{handle,error,ready,try_handle,op,poll}.rs`,
  `crates/weida-c/src/runtime.rs:42-114` (`AsOp`, `op_fd`, `op_wait`, `op_drop`),
  `crates/weida-c/src/config.rs:112-175` (value helpers), `crates/weida-c/src/resolver.rs`,
  `crates/weida-c/Cargo.toml` (the `doc = false` reasoning, the Windows PDB note, the lint table)
- `crates/runtime/src/exec.rs` (`Exec`, `Exec::owned`, `OwnedReactor`),
  `crates/runtime/src/resolve.rs:76-84` (the resolver trait returns a future)
- the three synchronous callbacks the core must serve: `crates/mqtt/weida-mqtt/src/connection.rs:100-128`
  (`Authenticator`), `crates/nats/weida-nats/src/options.rs:321` (`SignNonce`),
  `crates/nng/weida-nng/src/engine.rs:235` and `:979-982` (`PipeCallback`)
- `crates/mqtt/weida-mqtt/src/client.rs:3-91` (a protocol `Context`)

## Change

1. **The crate.** `weida-c-core`, `publish = false`, `crate-type = ["rlib"]`, lint table as
   `weida-c`'s (unsafe allowed, `unsafe_op_in_unsafe_fn` forbidden). Dependencies as the moved
   code uses them: `weida-core`, `weida-runtime`, `tokio`, `nix` (unix), `windows-sys` (Windows:
   `poll.rs` uses `WSAPoll`), `zeroize` (step 8), and `rustls`/`rustls-pki-types` behind a `tls`
   feature.
2. **Errors.** A trait the library implements, roughly
   `trait AbiError { fn code(&self) -> c_int; fn record(&self, r: &mut Record); }`, and a
   `Record` that keeps every field `libweida` reports today (message, loss cause, fingerprint,
   max, os code) and room for a library's own detail (a reason code, a condition name: an
   integer and a string field are enough for the six libraries). The thread-local record, `fail`,
   `fail_abi`, `null_arg`, `closed`, the panic guards (R10) and `description` become generic over
   it. The ABI codes 100-104 are constants of the core. `weida-c` implements the trait for
   `weida_core::Error` with its existing table (`error.rs:118-142`), unchanged.
3. **Handles, readiness, tries, ops, poll, value helpers**: moved as they are, made generic where
   they name `weida_rs::Error` (`Op<T>` becomes generic over the error; the OS error wrapping in
   `ready.rs`/`poll.rs` goes through a core error).
4. **The prefixed exports.** cbindgen does not see macro-generated items (its `parse.expand`
   needs a nightly compiler), so the core does not emit `#[no_mangle]` functions by macro. It
   provides generic Rust functions, and each C crate has one file, `src/machinery.rs`, of explicit
   one-line `#[unsafe(no_mangle)]` exports under its prefix delegating to them: `<p>_version`,
   `<p>_strerror`, `<p>_last_error_{message,os_code,...}`, `<p>_poll` and the `<p>_poll_item`
   struct, and the `<P>_E*` ABI constants. `docs/c/implementing.md` carries that file as a
   template a protocol worker copies.
5. **Synchronous callbacks as a request queue with a blocking bridge.** The three callbacks the
   libraries take are synchronous and run on a reactor thread, unlike the resolver's future. The
   core provides a request queue the C side serves (take a request with a try or an op, read its
   fields, answer it, or drop it, which answers with a refusal) and the bridge that implements the
   library's synchronous trait: it enqueues the request and blocks the calling reactor thread in
   `tokio::task::block_in_place` until the answer arrives or a bound expires (then it refuses).
   Specify, test and document in `docs/c/implementing.md`:
   - the bound: a per-queue setting with a default the protocol worker chooses (mqtt AUTH rounds
     and nats nonce signing are interactive; nng `AddPre` gates a connection);
   - the rule for bindings: a caller waiting on an op whose progress needs an answer must serve
     the queue at the same time (its readiness descriptor in the same `<p>_poll` set); a blocking
     single-threaded caller that only waits on the op deadlocks until the bound refuses, and the
     documentation says so;
   - that contexts are multi-thread runtimes (`Exec::owned` builds one), which `block_in_place`
     requires, and that each pending request holds one reactor thread.
   WP-11 (mqtt `Authenticator`), WP-12 (nats `SignNonce`) and WP-14 (nng `PipeCallback`) use it.
6. **Locks for `&mut self` takes.** Document (and provide if a helper is needed) the pattern that
   maps a `&mut self` receive (zmq sockets, mqtt `Events::next`, nats `Subscription::next`, amqp
   `Link::next_event`) to a try under the handle's mutex, so R5 (any handle usable from any
   thread) holds: concurrent callers serialise; nothing is `!Sync` at the ABI.
7. **A context base.** A `Reactor` value (`Exec` plus `Option<Arc<OwnedReactor>>`), constructed
   owned with a worker count (R12 holds through `Exec::owned`) or from an existing `Exec`, which
   every protocol's `<p>_context` wraps. Keep the `from Exec` path internal for now: it is the
   door to sharing weida's reactor inside `libweida_full` later (README §2 rule 5).
8. **TLS values** (feature `tls`): a client builder (anchors from PEM bytes or a path, optional
   client identity as PEM cert chain plus key held in zeroizing memory, server name, and a
   verification mode with exactly the modes the libraries need: verify, and nng's
   `AuthMode::None`), and a server builder (identity, optional client verification), each
   producing `Arc<rustls::ClientConfig>` / `Arc<rustls::ServerConfig>` on
   `rustls::crypto::aws_lc_rs::default_provider()`, named explicitly (decision 0048). Protocol
   crates export them under their prefix (`<p>_tls_client_*`), so the same Rust code backs every
   library's TLS.
9. **weida-c on the core.** `weida-c` depends on `weida-c-core`, keeps every export it has today,
   and delegates.

## Tests

Unit tier (no I/O): the error record, the panic guard, tries and op waits at timeout 0, the
request queue and its bridge driven on a runtime without sockets. Anything that blocks in `poll(2)`
on the readiness pair or round-trips through the exports is I/O: `mod io`, as `weida-c` keeps its
ABI round trips in `crates/weida-c/tests/io/`.

## Acceptance

- `crates/weida-c/header.sh --verify` passes: `weida.h` and the cffi cdef are unchanged.
- `cargo clippy -p weida-c-core -p weida-c --all-targets -- -D warnings` and
  `cargo clippy -p weida-c-core --no-default-features --all-targets -- -D warnings` are clean;
  `cargo doc -p weida-c-core --no-deps` builds.
- `cargo nextest run -p weida-c-core -p weida-c` passes (unit tier).
- `crates/weida-c/smoke.sh` passes against the new library.
- `crates/py/weida-py`: `./develop.sh tests/unit` passes against the rebuilt library.
- Through `run_jobs` (temporary edit of the check jobs on the worker's branch, reverted before its
  last commit): `check-linux-amd64` and `check-windows-amd64` with the test command switched to
  the integration tier and filtered to `-p weida-c -p weida-c-core` pass, which also compiles the
  moved Windows code.
- `docs/c/implementing.md` contains the `machinery.rs` template and the patterns of steps 5-8.
