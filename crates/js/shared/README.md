# crates/js/shared

The sources and scripts every npm package of the workspace shares. Not a package itself.

| File | What |
| --- | --- |
| `lib/load.js` | the loader: `loadAddon(base, stem)` loads the package's addon and has it open the library `choose(require, version, own)` names |
| `lib/handle.js` | `Handle` (the base of a package's handle classes), `HANDLE`, `init`, `adopt`, `consume`, `handleOf`, `noConstructor` |
| `lib/wait.js` | waiting on the C ABI from the JS thread (R3, R4, R11): `call`, `op`, `cancelWaits`, `WAITS` |
| `lib/errors.js` | `WeidaError`, the base of each package's error class, and `closed()` |
| `lib/convert.js` | the argument conversions of a package's API, each refusing what it cannot take where it is written and naming the argument: `describe`, `text`, `optionalText`, `bytes`, `optionalBytes`, `isBytes`, `millis`, `optionalMillis`, `duration`, `integer`, `optionalInteger`, `optionsOf`; the C option builders `withBuilt` and `configured`; TLS material as PEM, `isCrypto`, `isAnchor`, `certPem`, `keyPem`; and `defaultThreads` |
| `src/shared.h` | the headers every addon includes first, the declarations of `src/*.c`, and what a package's `addon.h` and `addon.c` provide |
| `src/shared.c` | the rest of an addon's machinery: the instance data and the exports every addon has (`addon_init`), the handle wrapper (`wrap`, `live`, `take`, `optional`, `drop`), the error object (`error_new`, `throw_rc`, `AGAIN`, `outcome`) and the value conversions |
| `src/waiter.c` | the waiter: one thread per addon and `napi_env` polling the descriptors of the pending waits |
| `src/load.c` | `load(path)` and `VERSION`: the addon's library opened through its loader stub |
| `src/win32.c` | Windows: binds the delay-loaded `node.exe` to the running executable |
| `build.sh`, `build.ps1` | the build of every package: `prebuilds/<platform>-<arch>/` with the library and the addon, and `lib/shared/` |
| `package.mjs` | packs a package at the workspace version, installs the tarball offline into a fresh project and runs its `smoke.mjs` under node, bun and deno |
| `combine.mjs` | the combination: every package from its tarball in one project, each package's `combination.mjs` under all three runtimes |
| `tools.mjs` | what the scripts share; as a script `version`, `copy <package-dir>` and `check <package-dir>` (a package's `lib/shared/`) |
| `test/` | the unit tests of `lib/`, the loader's and the waits' (`node --test 'test/*.test.js'`) |
| `native.js` | what `lib/`'s `../native.js` is in those tests: a stand-in addon with no library and no waiter thread |
| `testing/tls-material.js` | test code for the packages' integration tests, never copied or packed: `certificates()`, throwaway authorities and server, client and other-name certificates made with the `openssl` command line (on Windows without one on `PATH`, the one Git for Windows ships), and `CLIENT_SUBJECT` |
| `testing/waits.js` | test code for the packages' integration tests, never copied or packed: the waits that report instead of killing (`within`, `scenario`, `EXPECTED_MS`), `deferred` and `turns` |

The scripts are plain Node, so one script serves every platform; a package's `package.sh` and
`package.ps1` are one-line calls of `package.mjs`, its `build.sh` and `build.ps1` of the shared
build with the package's library and sources.

## The package contract

A package is a directory `crates/js/<dir>/` with a `package.json` (this directory has none). The
CI finds every one (`node tools.mjs packages`: `<name> <dir>` per package) and checks it with
`check.mjs` (`node check.mjs <default|ci> <lib-dir> [<out-dir>]`, which `js_check` of
`.zeughaus-ci/build.sh` and `js-windows-amd64.ps1` call); `publish-npm` publishes every one.
`package.mjs` and `check.mjs` run a smoke without an argument and with `full`. Nothing in
`.zeughaus-ci/` names a package, so a package that keeps this contract needs no job edit.

| File | Required | What the CI does with it |
| --- | --- | --- |
| `package.json` | yes | `name` is the npm name; `version` stays `0.0.0-dev` (packed at the workspace version); every `peerDependencies` entry is a package of this workspace, pinned to the packed version; `files` lists `lib` and `prebuilds` |
| `README.md` | yes | packed as the npm page |
| `build.sh`, `build.ps1` | yes | run with `WEIDA_LIB_DIR` (the directory holding all eight native libraries) and, on Windows, `NODE_API_DIR`; they call the shared build with the package's library, C crate and sources and fill `prebuilds/<platform>-<arch>/` |
| `src/` | with an addon | its C sources; a package with `src/` gets `lib/shared/` (and the CI checks it equals `lib/` here) |
| `smoke.mjs` | yes | imports the package by its name and runs under node, bun and `deno run --allow-read --allow-env --allow-ffi`, in the package directory and from the installed tarball, with `WEIDA_WORKSPACE_VERSION` set in both (in the package directory `package.json` still says `0.0.0-dev`). Without an argument: the in-process smoke, nothing else running, no socket beyond what the unit tier uses (every push). With the argument `full`: the part that needs sockets or a peer (the nightly and a release tag, after the first). A package with only one part ignores the argument |
| `test/unit/*.test.js` | if it has tests | `node --test`, every push; no I/O beyond the in-process transports |
| `test/integration/*.test.js` | if it has them | `node --test` with the unit tests, the nightly and a release tag |
| `combination.mjs` | for an addon over `libweida_full` | run by `combine.mjs` in the project holding every package's tarball, under all three runtimes: proves the package opens weida-native-full's library and shares it with `weida` |
| `package.sh`, `package.ps1` | convenience | one line each: `node ../shared/package.mjs <dir>`; the CI calls `package.mjs` itself |
| `.gitignore` | yes | `prebuilds/` and, with an addon, `lib/shared/` |

Order: weida-native-full, then the other packages by name, then weida (`tools.mjs packages`), the
order `publish-npm` publishes in. Each js job hands a package's prebuild on as
`prebuilds/<package name>/<platform>-<arch>/`; `publish-npm` takes the four of each package from
the four js jobs.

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
`LoadLibraryExW` count references by path), each with its own table: a protocol package's
`combination.mjs` proves it by what the process maps, exactly one weida library
(`crates/js/weida-mqtt/combination.mjs`).

## An addon's C side

A package's `src/addon.h` includes `shared.h` first, then its library's stub header
(`<stem>_dyn.h`, in place of `<stem>.h`), and defines `WAITER_POLL`, `WAITER_POLL_ITEM`,
`WAITER_POLLIN` and `WAITER_EINTR` to its library's poll and `LOADER_LOAD` and `LOADER_VERSION`
to its stub's `<stem>_dyn_load` and `<STEM>_DYN_EXPECTED_VERSION`, with a static assertion that
its library's own codes are the shared `ABI_E*`. Its `addon.c` defines `make_error` (its library's
thread-local record, read before any JS runs, handed to `error_new`), wraps each kind of handle
with a drop function of its own (which also names the kind), calls `addon_init` first in its
module init (the instance data, `AGAIN`, `error`, `setErrorClass`, `drop`, `watch`, `unwatch`,
`load` and `VERSION`), and calls nothing of its library at module load. Every name of
`shared.h` is hidden (`visibility("hidden")` on ELF and Mach-O), so two addons in one process
never bind to each other's or the runtime's symbols. Under the stub every function name is a
table entry, not a constant: a static table of functions holds the entries' addresses
(`&weida_connection_stats_age_us`) and calls through them. Each addon runs its own waiter thread;
the cost is in `docs/libraries/weida-js.md` section 4.

## Decisions

- Every peer dependency of a package is a package of this workspace; `package.mjs` pins each to the
  packed version, as npm has no extras (`weida` lists every `weida-<p>` and `weida-native-full`
  as optional peers).
- `CARGO_TARGET_DIR` relative: taken from the workspace root. Unset: `<root>/target`. The
  tarballs go to `$CARGO_TARGET_DIR/npm`.
- The handle wrapper, the instance data's ownership, the error object's construction and the value
  conversions are here (`src/shared.c`) since the first protocol addon (`weida-mqtt`) needed them;
  a package keeps only its library's drops, error record and functions.
