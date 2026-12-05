# WP-20: the Python loader, `weida-native-full`, and weida's extras

**Worker:** good. **Depends on:** WP-01, WP-17 first cut (weida plus mqtt). **Blocks:** WP-22..27
(they use the shared loader, wait module and build hook), WP-31.

## Goal

The Python half of README §1: one loader rule, one wait module and one build hook shared by every
cffi package, a wheel that carries only `libweida_full`, and `weida`'s extras and `weida.<p>`
modules.

## Owns

- `crates/py/shared/**` (new): `_load.py` (the loader), `_wait.py` (moved from weida-py),
  `hatch_build_cffi.py` (the build hook every cffi package uses), `pep440.py`
- `crates/py/weida-native-full/**` (new distribution `weida-native-full`, import
  `weida_native_full`)
- `crates/py/weida-py/**`: `_native.py`, `_wait.py`, `hatch_build.py`, `pyproject.toml`,
  `smoke.py`, new `src/weida/<p>.py` re-export modules

## Inputs to read first

- `crates/py/weida-py/hatch_build.py` (builds `-p weida-c`, copies the library from the target
  directory, emits `_ffi.py` in cffi ABI mode, sets the `py3-none-<platform>` tag, maps the
  version with `pep440()`; lines 80-89 resolve `CARGO_TARGET_DIR` relative to the package
  directory, which breaks with a relative value)
- `crates/py/weida-py/src/weida/_native.py` (22 lines, the only load site) and `_wait.py` (it
  imports `from weida._errors import ...` at line 16)
- `crates/py/weida-py/smoke.py`, `.zeughaus-ci/publish-pypi.sh` (its `sed` copy of `pep440`)

## Change

1. **The build hook** (`crates/py/shared/hatch_build_cffi.py`): the logic of today's
   `hatch_build.py` parameterised by crate (`-p weida-c`), library name (`weida`), cdef path and
   module name. It resolves a relative `CARGO_TARGET_DIR` against the workspace root (not the
   package directory), copies `crates/py/shared/_load.py` and `_wait.py` into the package (one
   source each; WP-31 verifies the copies in CI), and writes `_version.py` with the PEP 440 and
   the Cargo version. `weida-py`'s `hatch_build.py` becomes a thin call into it. `pep440()` lives
   in `crates/py/shared/pep440.py`, used by the hook and by `smoke.py` (WP-31 switches
   `publish-pypi.sh` to it).
2. **The wait module**: `_wait.py` moves to `crates/py/shared/`, its error import made relative
   to the package it is copied into (each package provides `_errors.py` with the names it uses),
   and weida-py takes its copy through the hook.
3. **The loader** (`_load.py`): `load(ffi, own_dir, own_name, prefix, cargo_version)` returns the
   `lib` to use: if `weida_native_full` is importable and its version equals this package's, open
   `weida_native_full.library_path()`; otherwise (absent, or another version) open the bundled
   library. Then call `<prefix>_version()` and refuse a library whose version differs from
   `cargo_version`, naming both. Both `weida` and every protocol package call it; cffi's `dlopen`
   of the same path from two `FFI` objects shares one loaded library.
4. **`weida-native-full`**: a distribution with `weida_native_full/__init__.py`
   (`library_path()`, `__version__`) and `libweida_full` built by the hook from
   `-p weida-full-c`; `py3-none-<platform>` wheel; no other code.
5. **`weida`'s extras**: `[project.optional-dependencies]` with one extra per protocol,
   `mqtt = ["weida-native-full==<v>", "weida-mqtt==<v>"]` and so on, plus `full` (all of them),
   the exact version written by the metadata hook. `src/weida/mqtt.py` (one per protocol) is
   `from weida_mqtt import *` with an `ImportError` that names `pip install weida[mqtt]`.

## Tests

Unit tier (no sockets; no per-test time limit in new tests): the loader's choice with
`weida_native_full` absent, present at the same version, and present at another version
(falls back), and the refusal of a bundled library whose `weida_version()` differs (a fake
library path or a monkeypatched version). The combination test with a real protocol package
belongs to WP-22 and WP-31.

## Acceptance

- `crates/py/weida-py`: `./develop.sh tests/unit` passes with and without `weida-native-full`
  installed (the loader's choice asserted).
- Wheels of `weida` and `weida-native-full` build on linux-amd64 (`uv build --wheel`), and
  `package.sh` with its scrubbed `PATH` passes.
- `./develop.sh` works with `CARGO_TARGET_DIR` unset, absolute, and relative.
