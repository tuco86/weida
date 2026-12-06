# crates/py/shared

The sources every cffi package of the workspace shares. Not a package itself.

| File | What |
| --- | --- |
| `hatch_build_cffi.py` | the hatch hook: metadata (version, extras) and the cargo build of the native library, `_ffi.py`, `_version.py`, and the copies below |
| `_load.py` | the loader: `load(ffi, own_dir, own_name, prefix, cargo_version)` |
| `_wait.py` | holding a C pointer for each call (`Owner`, `held`; R5) and blocking and asyncio waiting on the C ABI (R4, R11); imports `AGAIN`, `INTERRUPTED`, `check`, `closed` from the package's own `_errors.py` |
| `pep440.py` | the Cargo to PEP 440 version spelling, used by the hook and by the smoke scripts |
| `testing/tls_material.py` | test code for the packages' integration tests, never copied by the hook nor packed in a wheel (each `tests/integration/conftest.py` puts the directory on `sys.path`): `find_openssl()` and `make(directory, client_subject)`, throwaway authorities and server, client and other-name certificates made with the `openssl` command line (on Windows without one on `PATH`, the one Git for Windows ships) |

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

## Reference package

`crates/mqtt/weida-mqtt-py` (WP-22) is the package the other protocol packages (`weida-nats`,
`weida-amqp`, `weida-nng`, `weida-zmq`, `weida-http`) copy, file for file; its parity document
`docs/libraries/mqtt-py.md` is the shape of theirs. What is copied and what is adapted:

- **Layout.** `pyproject.toml` (hatchling, the shared hooks, `artifacts` naming `_ffi.py`, `_load.py`,
  `_wait.py`, `_version.py` and the three library file names), `hatch_build.py` (the one call to
  `hatch_build_cffi.hooks(...)`), `.gitignore` (what the hook writes), `develop.sh`, `package.sh`,
  `smoke.py`, `combine.sh` and `combination.py` (the combination test with `weida` and
  `weida-native-full`), `README.md`, `src/weida_<p>/`, `tests/unit/`, `tests/integration/`.
- **Scripts.** `develop.sh` installs editable into a uv venv (`WEIDA_PY_VENV`, `UV_PYTHON` for 3.14t and
  PyPy, `WEIDA_NATIVE_FULL=1` for the shared library) and runs both tiers, or the pytest arguments given.
  `package.sh` builds the wheel, refuses a name that is not `py3-none`, installs it into a fresh venv and
  runs `smoke.py` with `PATH=/usr/bin:/bin`. `smoke.py` needs no peer: metadata against the workspace
  version and `<p>_version()`, the surface, the refusals, a connect to nothing raising a *named* failure,
  and a round trip on both surfaces against a scripted peer of a few packets.
- **Module split** (`src/weida_<p>/`): `__init__` (public names, constants, `version()`, `library_path()`),
  `_native` (`ffi`, `lib`, `LIBRARY_PATH` from `_load.choose` then `_load.load`), `_errors` (the exception
  family, `class_of(code, reason)`, `check`, `closed`, `AGAIN`, `INTERRUPTED`, the names `_wait.py` imports),
  `_convert` (Python values to the ABI's argument shapes and its getters back), `_handle` (`Handle`: one C
  handle under `ffi.gc` on `_wait.Owner`, `drop()`, `fileno()`, per-handle `Waiters`), `_values` (immutable values:
  `_Value`, and `_Builder` for those that become a C builder for one call), `_ops` (`Spec` and `Op`: start
  an op by name, `result()` blocking and `await result_async()` on the loop), `_events` (a try handle's
  stream shared by both surfaces), `_auth` (a request queue served while an op is awaited; the protocols
  with a callback copy it), `_connection` (the base classes: every start and every getter, once), and
  `asyncio.py` and `sync.py`, which add **only the waiting**. The top-level names of the package are the
  asyncio classes, as in the previous bindings; `weida_<p>.sync` is a real submodule.
- **Errors.** One class per name under `<P>Error`, each with `errno` (the class name, set by
  `__init_subclass__`), `cause`, `reason_code` and `condition`; the class is chosen from the library's
  positive code and the reason it recorded, read right after the failing call on the same thread, and ABI
  codes (>= 100) read no record. `closed()` is the refusal of a call on a dropped object, raised without
  calling C. Tables derived from the header's constants at import fail the import on a constant with no
  class. An orderly end of a stream is `StopAsyncIteration` / `StopIteration`, not a raise.
- **Handles and threads.** Every object that owns a C pointer (a `Handle`, an op) is a `_wait.Owner`,
  and every C call that takes the pointer goes through `held(fn, *args)`, which holds each `Owner` among
  `args` until `fn` returns. `drop()` refuses every later call at once and calls the C `_drop` when no
  call holds the pointer: then, or when the last call in flight returns. A call on another thread that
  has read the pointer and not yet taken its own reference inside C never meets a freed object (R5,
  B-404). A call that consumes the handle (R6) takes the pointer with `_consume()`, which waits for the
  calls in flight. Since only the C `_drop` wakes a wait inside C, every blocking wait waits in C for at
  most `SLICE_MS` per try (`call_sync`), so a drop during a wait lands within that and the wait ends with
  `Closed`.
- **Waiting.** Every wait goes through `_wait.py`: blocking `call_sync(attempt, timeout)`, asyncio
  `Waiters` over the descriptor. A try handle that can lose a take to a cancel keeps the taken event and
  hands it out first; the loop that cannot watch a descriptor (Windows Proactor) has its own path, forced
  on Linux in `tests/integration/test_proactor.py` by making `proactor` answer yes. The two waits that
  serve something besides one descriptor (`_events.py`, `_auth.py`) import the public `proactor`,
  `SLICE_MS`, `WINDOWS` and `run_signal_handlers` from `_wait.py` (documented in its docstring); a
  package that has neither needs none of them.
- **Tests.** `tests/unit/` runs under `pytest-socket` with sockets disabled and calls the library in
  process; `tests/integration/` has the broker fixture that skips with the command that starts it, scripted
  peers (`peer.py`: a socket and a few packets), throwaway certificates made with `openssl`
  (`testing/tls_material.py`, shared; the packages have no `cryptography` dependency), and `waits.py`. No per-test time
  limit anywhere. Each test of the previous suite is kept; each changed assertion is a row of the parity
  document.
- **What differs per protocol:** the C crate and its prefix, the error table, the values, the ops and their
  out-parameters (`Spec`), the events, whether a callback queue exists, and the peer the integration tier
  scripts.
