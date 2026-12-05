# WP-40: JavaScript

**Worker:** good for phase A and the first protocol, then one worker per protocol.
**Depends on:** the Python wave done, WP-02. **Wave gate:** every JS package green on four
platforms, then the owner decides the next language.

## What exists (survey, `crates/js/weida-js`)

- One npm package `weida` (`package.json`: `"files": ["lib", "prebuilds"]`, single
  `"exports": "./lib/index.js"`, `engines.node >= 20`), carrying every platform's prebuild in one
  tarball: `prebuilds/<platform>-<arch>/weida.node` beside `libweida.{so,dylib}` or `weida.dll`.
  Targets `linux-x64`, `linux-arm64`, `darwin-arm64`, `win32-x64`. No `optionalDependencies`.
- `src/addon.c` (5555 lines): a C Node-API addon, one function per `weida.h` function, linked
  `-lweida` with rpath `$ORIGIN`/`@loader_path`; on Windows delay-loaded with a hook that loads
  `weida.dll` by literal (`src/win32.c:34,52`). `src/waiter.c`: one readiness thread per
  `napi_env` running `weida_poll`, waking JS through a thread-safe function.
- `lib/index.js` (3399 lines, ESM): one class per handle over a private `Handle` base, `HANDLE`
  and `WAITS` symbols, `adopt`, `consume`; `lib/wait.js` (try at `timeout_ms = 0`, then await
  the descriptor), `lib/errors.js` (`WeidaError`), `lib/native.js` (the only load site,
  `lib/native.js:8-14`), `lib/index.d.ts`.
- Tests `test/unit` (12 files, inproc) and `test/integration` (8), run with `node --test`;
  `smoke.mjs` under Node 26, Bun 1.4 and Deno 2.9; `package.sh` installs the tarball offline and
  runs the smoke with a scrubbed `PATH`.
- CI: `js-linux-*` take libweida from c-abi; `js-darwin-arm64` and `js-windows-amd64` build their
  own; `publish-npm.sh` collects the four prebuilds and publishes `weida`.

## Target

| npm package | Carries per platform | Exports |
| --- | --- | --- |
| `weida` | `weida.node`, `libweida` | `.` (as today), `./mqtt`, `./nats`, ... (re-exports) |
| `weida-<p>` | `weida_<p>.node`, `libweida_<p>` | `.` |
| `weida-native-full` | `libweida_full` only | `.` (`libraryPath()`, `version`) and `./package.json` |

npm has no extras. The extras become **optional peer dependencies**: `weida` lists every
`weida-<p>` and `weida-native-full` in `peerDependencies` at the exact version with
`peerDependenciesMeta: { optional: true }`, and every `weida-<p>` lists `weida-native-full` the
same way, so strict layouts (pnpm, Yarn PnP) let each addon's loader resolve it (npm 7 and later
refuse a mismatched version with an ERESOLVE error, which is the intended guard); `weida/mqtt`
is `export * from "weida-mqtt"`, which fails at import with the package name when it is absent.
Installing `weida-native-full` beside them makes every addon use the one `libweida_full`.

## Phase A: infrastructure (one worker)

1. **Run-time loading.** The addon includes `weida_dyn.h` (WP-02) instead of linking `-lweida`;
   `native.js` resolves the library path (prefer `weida-native-full`: `createRequire(...)
   .resolve("weida-native-full/package.json")`, same version, its `libraryPath()`; else the
   bundled library beside the addon) and calls the addon's new `load(path)` before anything
   else. Only the `weida.dll` branch of `win32.c`'s delay-load hook goes away (the literal at
   `win32.c:34` and the comparison at `:52`); the `node.exe` redirection stays, because it points
   the addon's Node-API imports at whichever runtime loaded it, and Bun on Windows crashes without
   it (oven-sh/bun#13566; `build.ps1` keeps `/DELAYLOAD:node.exe`). The library name in
   `build.sh`/`build.ps1` becomes a parameter.
2. **Shared JS and C infrastructure** for the protocol packages, without making them depend on
   `weida` (which would pull `libweida`): `crates/js/shared/` holds the `Handle` base, `wait.js`,
   the error base, `waiter.c`, `win32.c` with its `node.exe` hook, the `build.sh`/`build.ps1`
   logic, and the loader; `package.sh` copies them into each package, and the CI verifies the
   copies are identical. Each addon runs its own waiter thread; record that cost (one thread per
   loaded package) in `docs/libraries/weida-js.md`.
3. **`weida-native-full`**: a package with `lib/index.js` (`libraryPath()`, `version`) and the
   four prebuilds of `libweida_full`, packed and smoke-tested like `weida`.
4. `weida`'s `exports` gains the protocol subpaths and the optional peer dependencies.
5. A combination test: `weida` + `weida-mqtt` + `weida-native-full` installed from tarballs into
   one project; both report the same library path (each addon exposes `libraryPath()`).

## Phase B: one package per protocol (mqtt first and alone, then the rest in parallel)

For each `p`: `crates/js/weida-<p>/` with `src/addon_<p>.c` (one function per `weida_<p>.h`
function, through `weida_<p>_dyn.h`), `lib/index.js`, `lib/index.d.ts`, `test/unit`,
`test/integration`, `smoke.mjs`, `package.json`, `README.md`, and
`docs/libraries/<p>-js.md` (parity document against the C ABI, as `weida-js.md` is for weida).

The API is the Python package's (WP-22..27) in JS idiom: classes, `async` methods, async
iterators for event and delivery streams, `AbortSignal` for cancellation, `Symbol.dispose`,
camelCase, errors as a `WeidaError` subclass per library with the code names of the library's
R9 table. The tests port the Python suites' cases (same peers: scripted servers, the library's
own server side; interop skips when the peer is absent).

## Phase C: CI and publishing

The js jobs build and test every package on the four platforms (linux from the c-abi hand-off,
darwin and Windows through WP-30's build function), run the Bun and Deno smokes, and
`publish-npm.sh` publishes every package (dry run on a manual run; one tarball per package with
four prebuilds).

## Acceptance

- Per package: unit and integration tiers pass on linux-amd64 locally, the other three platforms
  through `run_jobs`; the smoke passes under Node, Bun and Deno from the installed tarball.
- The combination test of phase A step 5 passes on all four platforms.
- `publish-npm` dry run lists every package with four prebuilds.
