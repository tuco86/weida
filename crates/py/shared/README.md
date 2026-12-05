# crates/py/shared

The sources every cffi package of the workspace shares. Not a package itself.

| File | What |
| --- | --- |
| `hatch_build_cffi.py` | the hatch hook: metadata (version, extras) and the cargo build of the native library, `_ffi.py`, `_version.py`, and the copies below |
| `_load.py` | the loader: `load(ffi, own_dir, own_name, prefix, cargo_version)` |
| `_wait.py` | blocking and asyncio waiting on the C ABI (R4, R11); imports `AGAIN`, `INTERRUPTED`, `check` from the package's own `_errors.py` |
| `pep440.py` | the Cargo to PEP 440 version spelling, used by the hook and by the smoke scripts |

A package's `hatch_build.py` is a call to `hatch_build_cffi.hooks(here=..., package=..., crate=...,
library=..., extras=...)` (see `weida-py/hatch_build.py`). The hook copies `_load.py` and `_wait.py` into
`src/<package>/` on every build (git-ignored there, listed in the package's `artifacts`); there is one
source of each, here.

## The loader rule

`load` opens `weida_native_full.library_path()` when `weida_native_full` is importable and its
`CARGO_VERSION` equals the package's; otherwise the bundled library
(`lib<own_name>.so`, `lib<own_name>.dylib`, `<own_name>.dll` in the package directory). A full package at
another version is ignored. Then it calls `<prefix>_version()` and raises `ImportError` naming both versions
when it differs from the package's Cargo version. The version compared is the Cargo spelling
(`0.1.0-alpha.18-dev`), which every native library reports and the hook writes to `_version.py`
(`CARGO_VERSION`, with `__version__` in PEP 440).

A protocol package (WP-22 on) calls `load(ffi, dir, "weida_<p>", "weida_<p>", CARGO_VERSION)` from its own
`_native.py`; `_version.py` and the library come from the same hook call.

## Decisions

- `CARGO_TARGET_DIR` relative: taken from the workspace root (where cargo runs), by the hook and by the
  `develop.sh` / `package.sh` scripts. Unset: `<root>/target`.
- A package with no `_cdef.h` (`weida-native-full`) gets no `_ffi.py`; its hook call passes `shared=()`.
- The build hooks load by `sys.path` insertion of this directory; building an sdist of a package would
  not carry it, and none is built (wheels are built from the directory).
- `weida.<p>` re-exports with `from weida_<p> import *` only; submodules of the protocol package
  (`weida_<p>.asyncio`) are imported under their own name.
- A copy of `_load.py` or `_wait.py` in a package that differs from this directory is a build
  artifact gone stale; WP-31 checks them in CI.
