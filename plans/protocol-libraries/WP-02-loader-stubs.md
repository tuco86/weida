# WP-02: dynamic loader stubs for C glue

**Worker:** good. **Depends on:** the Python wave being done (WP-11..17 headers exist).
**Blocks:** WP-40, WP-50, WP-60.

## Goal

The JS addon, the JNI library and the BEAM NIF are C glue linked at build time against one
library by name (`-lweida`, `DT_NEEDED libweida.so`; Windows delay-loads `weida.dll` by literal,
`crates/js/weida-js/src/win32.c:34,52`). The loader rule (README §1) needs that glue to pick
`libweida_full` or its own library **at run time**. This package generates, from each library's
header, a C stub that loads a library by path and resolves every function into a table, so the
glue calls through the table with its call sites unchanged.

## Owns

- `crates/weida-c-core/tools/dynload/**` (new): the generator
- the generated `include/<lib>_dyn.h` and `src/<lib>_dyn.c` beside each header
  (`crates/weida-c/include/`, each `crates/<family>/weida-<p>-c/include/`)
- each header script (`header.sh`): a `--verify` mode for the generated stub

## Change

1. A generator (Python, standard library only, run by `header.sh`; or Rust if the owner of
   WP-01 has a build tool there) that reads the cbindgen header and writes:
   - a struct with one function pointer per exported function;
   - `int <p>_dyn_load(const char *path, char *err, size_t errlen)`, using `dlopen`/`dlsym`
     on POSIX and `LoadLibraryW`/`GetProcAddress` on Windows (UTF-8 path converted), failing
     with a message that names the first missing symbol;
   - `const char *<p>_dyn_version(void)` reading `<p>_version` after a load, and a check that
     refuses a library whose version differs from a compile-time string (README §2 rule 6);
   - a header that `#define`s every function name to its table entry, so existing glue that calls
     `weida_runtime_owned(...)` compiles unchanged when it includes `<p>_dyn.h` instead of
     `<p>.h`.
   Constants, enums and types come from the original header, included by the stub header.
2. Load the same path twice from two glue libraries in one process and verify it is one instance
   (POSIX `dlopen` and Windows `LoadLibraryW` refcount by path); write that down as the reason
   two packages share `libweida_full`.
3. A C test per library: load by path, call `<p>_version`, run the C smoke through the table.

## Acceptance

- `header.sh --verify` fails when a stub is stale, for every library.
- The C test passes on linux-amd64 locally and on darwin-arm64 and windows-amd64 through
  `run_jobs` (a temporary job edit running only the test, reverted before commit,
  `skill://zeughaus-ci` §4).
- A glue file that included `weida.h` compiles unchanged against `weida_dyn.h` (checked with
  `crates/weida-c/tests/c/smoke.c` built both ways).
