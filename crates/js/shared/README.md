# crates/js/shared

The sources and scripts every npm package of the workspace shares. Not a package itself.

| File | What |
| --- | --- |
| `lib/load.js` | the loader: `loadAddon(base, stem)` loads the package's addon and has it open the library `choose(require, version, own)` names |
| `lib/handle.js` | `Handle` (the base of a package's handle classes), `HANDLE`, `init`, `adopt`, `consume`, `handleOf`, `noConstructor` |
| `lib/wait.js` | waiting on the C ABI from the JS thread (R3, R4, R11): `call`, `op`, `cancelWaits`, `WAITS` |
| `lib/errors.js` | `WeidaError`, the base of each package's error class, and `closed()` |
| `src/shared.h` | the headers every addon includes first, the waiter's types, and what a package's `addon.h` provides |
| `src/waiter.c` | the waiter: one thread per addon and `napi_env` polling the descriptors of the pending waits |
| `src/load.c` | `load(path)` and `VERSION`: the addon's library opened through its loader stub |
| `src/win32.c` | Windows: binds the delay-loaded `node.exe` to the running executable |
| `build.sh`, `build.ps1` | the build of every package: `prebuilds/<platform>-<arch>/` with the library and the addon, and `lib/shared/` |
| `package.mjs` | packs a package at the workspace version, installs the tarball offline into a fresh project and runs its `smoke.mjs` under node, bun and deno |
| `combine.mjs` | the combination: every package from its tarball in one project, each package's `combination.mjs` under all three runtimes |
| `tools.mjs` | what the scripts share; as a script `version`, `copy <package-dir>` and `check <package-dir>` (a package's `lib/shared/`) |
| `test/` | the loader's unit tests (`node --test 'test/*.test.js'`) |

The scripts are plain Node, so one script serves every platform; a package's `package.sh` and
`package.ps1` are one-line calls of `package.mjs`, its `build.sh` and `build.ps1` of the shared
build with the package's library and sources.

## The copies

A package with an addon (its C sources in `src/`) imports the files of `lib/` as
`lib/shared/*.js`. They are copies, written by the shared build on every build (so the tests in
the package directory run against them) and by `package.mjs` and `combine.mjs` into what they pack,
whatever the package directory holds; each package's `.gitignore` names `lib/shared/`, so there is
one source of each, here. The shared files import the package's own `../native.js` (its addon:
`AGAIN`, `watch`, `unwatch`, `drop`, `error`), as `crates/py/shared/_wait.py` imports the package's
`_errors.py`. The CI checks the copies the tests ran against (`tools.mjs check`) and the copies in
every installed tarball (`package.mjs`, `combine.mjs`).

## The loader rule

`loadAddon` requires `prebuilds/<platform>-<arch>/<stem>.node`, then resolves
`weida-native-full/package.json` from the package (with the package's own `require`, so strict
layouts find it through the optional peer dependency). When that package is installed at exactly
the version the addon was built for (`VERSION`), the addon opens its `libraryPath()`, the shared
`libweida_full`; otherwise the library beside the addon (`lib<stem>.so`, `lib<stem>.dylib`,
`<stem>.dll`). A `weida-native-full` of another version is ignored, not an error. The addon's
`load(path)` opens the library through the loader stub generated from its C header
(`<stem>_dyn.h`, `crates/weida-c-core/tools/dynload`) and refuses one whose version differs from
`VERSION`, naming both. The stub keeps one library per addon and process, so a second `napi_env`
(a worker thread) opens the same path again, which succeeds. `weida-native-full` is CommonJS, so
the loader reads it with a synchronous `require` and no package needs a top-level `await` (which
would break `require` of an ES module).

Two addons that open the same path share one instance of the library (`dlopen` and
`LoadLibraryExW` count references by path), each with its own table: `combine.mjs` proves it with
a round trip between two packages over an in-process bus, which exists only inside the library.

## An addon's C side

A package's `src/addon.h` includes `shared.h` first, then its library's stub header
(`<stem>_dyn.h`, in place of `<stem>.h`), defines `WAITER_POLL`, `WAITER_POLL_ITEM`,
`WAITER_POLLIN` and `WAITER_EINTR` to its library's poll and `LOADER_LOAD` and `LOADER_VERSION`
to its stub's `<stem>_dyn_load` and `<STEM>_DYN_EXPECTED_VERSION`, and declares `struct addon`
(the instance data: an `int owners` and the `struct waiter waiter`). Its `addon.c` defines
`addon_of`, `addon_release`, `throw_napi` and `throw_type`, puts `watch` and `unwatch`
(`waiter_watch`, `waiter_unwatch`) on its exports, calls `loader_define` for `load` and
`VERSION`, and calls nothing of its library at module load. Under the stub every function name is
a table entry, not a constant: a static table of functions holds the entries' addresses
(`&weida_connection_stats_age_us`) and calls through them. Each addon runs its own waiter thread;
the cost is in `docs/libraries/weida-js.md` section 4.

## Decisions

- Every peer dependency of a package is a package of this workspace; `package.mjs` pins each to the
  packed version, as npm has no extras (`weida` lists every `weida-<p>` and `weida-native-full`
  as optional peers).
- `CARGO_TARGET_DIR` relative: taken from the workspace root. Unset: `<root>/target`. The
  tarballs go to `$CARGO_TARGET_DIR/npm`.
- Candidates to move here once a protocol addon needs them: the handle wrapper of `addon.c`
  (`struct wh`, its type tag, `wrap`, `unwrap`, `live`, `take`, `optional`, `drop`), the instance
  data's ownership (`addon_release`, the finalizer) and the error object's construction
  (`make_error`, `AGAIN`).
