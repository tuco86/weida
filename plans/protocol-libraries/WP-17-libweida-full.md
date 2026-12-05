# WP-17: libweida_full

**Worker:** good. **Depends on:** WP-11 for the first cut (weida plus mqtt), WP-11..16 for the
complete library; it adds each protocol as its branch is merged. **Blocks:** WP-20 (first cut),
WP-30, WP-70, WP-80 (complete).

## Goal

One library carrying weida and every protocol, exporting `weida_*` and every `weida_<p>_*` with
the machinery compiled once, as a dynamic library (Python, JS, JVM, BEAM) and a static archive
(Go, Swift).

## Owns

- `crates/weida-full-c/**` (new) and its `members` line in the root `Cargo.toml`
- `crates/weida-full-c/include/` (copies of every header, refreshed by its `header.sh`, and
  verified identical to the sources)

## Change

1. Crate `weida-full-c`, `publish = false`, `[lib]` with `name = "weida_full"`,
   `crate-type = ["cdylib", "rlib"]`, `doc = false`, `doctest = false`; `build.rs` with the two
   platform cases (macOS install name `@rpath/libweida_full.dylib`, MSVC PDB path). Dependencies:
   `weida-c` and every `weida-<p>-c` as rlibs. `src/lib.rs` references each dependency (for
   example `extern crate` or a `use` of one item per crate) so each is linked.
2. **Verify the export first**, with `weida-c` and `weida-mqtt-c` only: a cdylib exports the
   `#[no_mangle]` functions of the rlibs it links. Check with `nm -D --defined-only` on linux,
   `nm -gU` on macOS and `dumpbin /exports` on Windows (the last two through `run_jobs`). If a
   platform drops them, the fallback is to compile each library's export modules into
   `weida-full-c` from source (`#[path = "../../mqtt/weida-mqtt-c/src/..."] mod ...`), with the
   protocol crates' `cdylib` builds unchanged; report which was needed.
3. **One copy of the machinery:** both `weida-c` and the protocol crates depend on the same
   `weida-c-core`, so the thread-local error record exists once. Verify with an I/O test in C
   (`tests/c/`) that calls a failing `weida_mqtt_*` function and reads the detail through
   `weida_mqtt_last_error_message`, and a failing `weida_*` call through
   `weida_last_error_message`, on one thread.
4. The static archive: `cargo rustc --release --locked -p weida-full-c --lib --crate-type
   staticlib`, as `.zeughaus-ci/build.sh` does for `weida-c` (the manifest must not list
   `staticlib`: the Windows PDB clash, `crates/weida-c/Cargo.toml` comment).
5. **Measure**, by the method of README §6 (release build, stripped copies, `nm --size-sort`
   summed per crate prefix): the size of `libweida_full`, and the size of a C program that links
   `libweida_full.a` and calls only weida's smoke against the same program linking `libweida.a`
   (both linked with `-Wl,--gc-sections`; how Go's and Xcode's linkers behave is measured in
   WP-70 and WP-80 themselves). Record both in `docs/libraries/weida-c.md`; README §2 rule 4
   refers to them.

## Acceptance

- `nm -D --defined-only` of `libweida_full.so` lists every symbol of `libweida.so` and of every
  `libweida_<p>.so`, and nothing beyond them (toolchain symbols listed in the report).
- The C smokes of weida and of each protocol pass against `libweida_full` unchanged (built with
  `-lweida_full`).
- The error-record test of step 3 passes.
- The report gives the measured sizes of step 5.
