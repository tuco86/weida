# WP-10: what every protocol C library does (shared brief for WP-11..16)

Not a work package of its own: WP-11 (mqtt), WP-12 (nats), WP-13 (amqp), WP-14 (nng),
WP-15 (zmq) and WP-16 (http) each read this file and their own. Run WP-11 alone first; the
director reviews it, and its crate becomes the reference the others copy.

**Worker:** good for WP-11, fast or good for the rest. **Depends on:** WP-01.

## Each package owns

- `crates/<family>/weida-<p>-c/**` (new crate) and its own `members` line in the root
  `Cargo.toml` (its worktree; the director merges the lines)
- `docs/c/<p>.md` (new: the library's own R9 table, the mapping decisions, the callback queues)
  and, if one page is too long, `docs/c/<p>-<area>.md` pages beside it; **flat files only**, the
  website imports only files directly in `docs/c/`
- `docs/libraries/<p>-c.md` (new parity document: every public item of the Rust library as
  present, refused or absent with a reason, in the style of `docs/libraries/weida-c.md`)
- the library's own `header.sh`, `cbindgen.toml`, `cbindgen-cffi.toml`, and the cffi cdef it
  writes to `crates/<family>/weida-<p>-py/src/weida_<p>/_cdef.h` (the Python package of WP-22..27
  reads it; create only that file there)

and nothing else; lines for other files go to the director in the report.

## The crate

- `name = "weida-<p>-c"`, `publish = false`, and a `[lib]` section as `weida-c` has it:
  `name = "weida_<p>"`, `crate-type = ["cdylib", "rlib"]`, `doc = false`, `doctest = false`
  (a lib named like the library crate it wraps collides with it in `cargo doc --workspace`,
  which every push runs; `crates/weida-c/Cargo.toml:24-34` documents the same case).
- The Rust library as a renamed dependency (`weida_<p>_rs = { package = "weida-<p>", ... }`, as
  `weida-c` renames `weida`), with the features the C surface needs (`tls` where it exists; never
  `blocking`: R3/R4 replace it). `weida-c-core` with `tls` where the library has TLS.
- `build.rs` copying `crates/weida-c/build.rs`'s two cases with the library's own names (MSVC
  PDB path, macOS install name `@rpath/libweida_<p>.dylib`).
- `src/machinery.rs` copied from `docs/c/implementing.md` with the prefix `weida_<p>`.
- One module per area of the Rust API; one opaque struct per handle type, named exactly as its C
  type (R1); every export `#[unsafe(no_mangle)] pub unsafe extern "C" fn`.

## Mapping rules (on top of R1-R13 and `docs/c/implementing.md`)

1. **Every public operation of the Rust library is mapped, refused with a reason, or absent with
   a reason** in the parity document. Internal-facing public items (engines, wire state machines,
   `Session` traits that exist for testing) are refused as "not a user API", with the item named.
2. **Async becomes tries and ops (R3).** A `&self` queue take is a try; a `&mut self` take is a
   try under the handle's lock (WP-01 step 6). A one-shot future is an op.
3. **Synchronous callbacks become the core request queue** (WP-01 step 5): the application takes
   a request and answers it; the bound and the "serve the queue while waiting" rule are documented
   in `docs/c/<p>.md`.
4. **Values cross as C values (R7):** options as a builder handle with `_set_x` setters,
   validated when the owning object is created (the Rust `validate()`); messages as bytes plus
   accessor functions; codec enums as `WEIDA_<P>_<TYPE>_<VARIANT>` constants.
5. **The context** wraps the core `Reactor`: `weida_<p>_context_owned(worker_threads, out)`;
   there is no ambient-runtime constructor at the C ABI (there is no caller's Tokio runtime).
6. **TLS** through the core builders, exported as `weida_<p>_tls_client_*` (and `_tls_server_*`
   where the library serves).
7. **Errors:** the library's own table, codes from 1, one code per Rust error variant, the
   library's own detail in the record (reason codes, conditions); the ABI codes 100-104 under the
   prefix. Where the library has a variant named like an ABI code (`EAGAIN`, `EINTR`, `EINVAL`,
   `ECLOSED`): the same meaning maps to the ABI code, a different meaning gets a distinct name;
   the mapping table goes into `docs/c/<p>.md`.
8. **Tests:** unit tier (no I/O) for the mapping at the Rust level and the exports at timeout 0;
   every round trip through the exports in `mod io`; a C smoke `tests/c/smoke.c` (with a
   `smoke.sh` like `crates/weida-c/smoke.sh`) that runs one real round trip of the protocol over
   loopback against the library's own server side or the scripted peer its Rust tests already
   use (never an external server).

## Acceptance (each package)

- `header.sh --verify` passes and the header is committed.
- `cargo clippy -p weida-<p>-c --all-targets -- -D warnings` clean;
  `cargo nextest run -p weida-<p>-c` passes; `cargo doc --workspace --no-deps` builds (the
  collision check).
- `nm -D --defined-only libweida_<p>.so` lists only `weida_<p>_*` symbols (plus the toolchain's
  own unmangled ones such as `rust_eh_personality`, listed in the report).
- `smoke.sh` passes against the release build.
- Through `run_jobs` (temporary edits on the worker's branch, reverted before its last commit):
  `check-linux-amd64` with the integration tier filtered to `-p weida-<p>-c`, and
  `check-windows-amd64` and `check-darwin-arm64` building the crate and running its unit tier.
- The parity document has a row for every public item of the Rust library.
- The report lists anything in the Rust library's public API that the C ABI cannot express, and
  why, and the lines for files the package does not own (`.gitignore`, index rows).
