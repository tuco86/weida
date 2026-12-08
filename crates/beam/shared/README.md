# crates/beam/shared

The sources and scripts every Erlang/OTP application of the workspace shares. Not an
application itself; the Erlang infrastructure the applications share is the application
`weida_core` (`crates/beam/weida_core`: `weida_core` waits and serves request queues,
`weida_core_tls` the client TLS terms, `weida_core_loader` the loader rule).

| File | What |
| --- | --- |
| `c_src/shared.h` | the headers every NIF includes first, the declarations of `c_src/*.c`, what a package's `glue.h` and glue provide, and the shapes of the C functions as macros (`OP_WAIT0`, `OP_WAIT_HANDLE`, `TEXT_GETTER`, `CTOR0`, `FROM1`, `CONSUME1`, `FROM_TEXT`, `FROM2`, `ACT1`, `ACT2`, `ACT_TEXT`, `ACT_BYTES`, `APPLY_OPTIONS`) |
| `c_src/shared.c` | the NIF's load callback (`shared_load`, `SHARED_INIT`), the functions every NIF module has (`version/0`, `strerror/1`, `library_path/0`, `load_error/0`), the error term (`error_tuple`, `fail`, `closed`, `code_term`) and the value conversions |
| `c_src/waiting.c` | the handle resource (`ok_handle`, `new_handle`, `handle_arg`, `lock_live`, `lock_all`, `take_ptr`), `drop/1`, a handle's attachment (`attach/2`, `attached/1`), and waiting: `select/3`, `select_cancel/2`, `keep/2`, `take_kept/1` |
| `c_src/tls.h`, `c_src/tls.c` | a library's client TLS terms built from the map `weida_core_tls:terms/1` returns (`tls_client_build`, the options kind `OPTION_TLS_CLIENT`), for a package whose `glue.h` includes `tls.h` (A NIF's C side, below) |
| `tools/kinds.escript` | the generator of a NIF's kind tables (below) |
| `tools/package_config.escript` | a package's `rebar.config`: the application's own, its weida dependencies pinned to the package's version, no test profile (`stage.sh`) |
| `tools.sh` | what the scripts share: the workspace version, the application list in check order, the platform, the NIF compile's host flags |
| `build.sh` | the native part of an application: `priv/<platform>/`, built from `$WEIDA_LIB_DIR`, or the prebuilt one without it |
| `prebuilt.sh` | the check an installed package runs instead of a build: `priv/<platform>/` is there; a package's `c_src/build.sh` |
| `stage.sh` | an application as its package holds it (Prebuilt NIFs, below) |
| `package.sh` | an application as its package, compiled without `WEIDA_LIB_DIR` in a fresh directory, with its smoke |
| `publish.sh` | the Hex packages of every application: built, checked, listed, installed with their smokes, and published for a release (Publishing, below; `publish.sh <dry-run\|publish> <out-dir> <input-dir>...`, called by `.zeughaus-ci/publish-hex.sh`) |
| `hex/` | `weida_hex`, `publish.sh`'s tool over hex_core (Hex's own library, pinned in `hex/rebar.lock`): builds and checks a package's tarball, unpacks it, asks hex.pm for a release, publishes; a rebar3 project of its own, never an application of the contract |
| `check.sh` | the CI's check of every application by the contract below (`check.sh <default\|ci> <lib-dir> [<out-dir>]`, called by `beam_check` of `.zeughaus-ci/build.sh`) |
| `combine.sh` | the combination: every application in one `lib/` directory, each application's `combination/<app>_combination.erl` |
| `combination/` | the combination's second consumer of a library (`weida_consumer`, a NIF that opens a library by path as a stub does and reads its records, lists what the node maps, runs a program); built by `combine.sh`, never packaged |
| `version.sh` | prints the workspace version: every application's `{vsn, {cmd, "sh ../shared/version.sh"}}` |
| `develop.sh` | what a developer runs for one application: its C library with cargo, its build, its tests and its smoke |
| `testing/` | test code compiled into each application's test profile (`extra_src_dirs`), never into a package: `weida_testing`, the waits that report instead of killing (`tests/1`, `within/2`, `await/2`, `until/2`, `until_waiting/1`, `until_dead/1`, `async/1`, `spawn_async/1`) and the TLS material made with the `openssl` command line (`tls_material/0`, `client_subject/0`) |

The scripts are POSIX `sh`; the applications build and run on Linux and macOS (README §5 answer 7
of the plans: no Windows BEAM job).

## The application contract

An application is a directory `crates/beam/<app>/` with `src/<app>.app.src` (this directory has
none). The CI finds every one (`tools.sh`, `apps`) and checks it with `check.sh`. Nothing in
`.zeughaus-ci/` names an application, so one that keeps this contract needs no job edit. Each is
a rebar3 project of its own, so its tests see only it and its dependencies (as the JVM packages'
tests see only their jar): weida's tests open weida's own `libweida`; the combination puts them
together.

| File | Required | What the CI does with it |
| --- | --- | --- |
| `src/<app>.app.src` | yes | `{vsn, {cmd, "sh ../shared/version.sh"}}` (Versions, below); `applications` names `weida_core`, and an application with a library also `weida_native_full`, which `optional_applications` lists too |
| `rebar.config` | yes | `{deps, [weida_core]}` (but `weida_core` itself), `{pre_hooks, [{"(linux\|darwin)", compile, "sh c_src/build.sh"}]}` with natives, and the test profile's `{extra_src_dirs, [{"../shared/testing", [{recursive, false}]}]}` |
| `_checkouts/weida_core` | with the dependency | a link to `../../weida_core`: rebar3 builds the dependency from there and fetches nothing |
| `c_src/build.sh` | with natives | one line: `exec sh "$(dirname "$0")/../../shared/build.sh" "$(dirname "$0")/.." <nif\|-> <library> <crate>` (`weida_nif weida crates/weida-c`; `- weida_full crates/weida-full-c` for no NIF) |
| `c_src/kinds.txt`, `c_src/glue.h`, `c_src/*.c` | with a NIF | the C handle types it maps (Kind tables), what the shared sources need of its library, and its glue (A NIF's C side) |
| `src/<nif>.erl` | with a NIF | the NIF module: `-nifs`, the shared functions first, and `-on_load` through `weida_core_loader` (The loader rule) |
| `test/*_tests.erl` | if it has tests | the unit tier, `rebar3 eunit --module=<those>` on every push: no I/O beyond the in-process transports, no real clock |
| `test/*_io_tests.erl` | if it has them | the integration tier (sockets, files, processes, a real clock), the nightly; the module name is the tier, as Rust's `mod io` |
| `smoke.exs` | with natives | run under Elixir with `ERL_LIBS` holding what rebar3 built and `WEIDA_WORKSPACE_VERSION` set: without an argument the in-process part (every push), with `full` the part that needs sockets (the nightly); a smoke with one part ignores the argument |
| `combination/<app>_combination.erl` | with a NIF over `libweida_full` | `main/0`, run by `combine.sh` (The combination) |
| `develop.sh` | convenience | one line: `exec sh "$(dirname "$0")/../shared/develop.sh" "$(dirname "$0")" "$@"` |
| `.gitignore`, `rebar.lock` | yes | `_build/` and, with natives, `priv/`; the lock is `[].` |

No test has a time limit of its own (`AGENTS.md`): tests are listed through
`weida_testing:tests/1`, which gives each the longest limit EUnit takes and prints "still waiting
for ..." at every multiple of the expected time; waits pass `infinity` or go through
`weida_testing`. The CI job's budget is the hang guard.

**Order.** `weida_core`, `weida_native_full`, the protocol applications by name, `weida` last.

**Handing on.** Each `beam-linux-*` job hands each application's natives on as
`$CI_OUTPUT/beam/<app>/priv/<platform>/` (`linux-amd64`, `linux-arm64`): the NIF `<nif>.so` and
its library `lib<library>.so`, stripped of their symbol tables (`beam_check` of
`.zeughaus-ci/build.sh`; the dynamic symbols stay). The `publish-hex` job reads both as
`$CI_INPUTS/beam-linux-<arch>/beam/<app>/priv/<platform>/`, puts them into one `priv/` per
application, and stages and publishes each (Publishing, below).

**Versions.** Every application's version is the workspace version, computed when rebar3
compiles it (`version.sh`), so no version is committed and a version commit touches only
`Cargo.toml` and the lockfiles. `stage.sh` writes the version itself into a package's
`.app.src`. Each NIF is compiled with `<LIBRARY>_DYN_EXPECTED_VERSION` the same version.

## The loader rule

A NIF module loads itself (`erlang:load_nif/2` loads the NIF of the module that calls it):

```erlang
-on_load(init/0).
init() ->
    {Nif, Library} = weida_core_loader:paths(weida, "weida_nif", "weida"),
    weida_core_loader:loaded(erlang:load_nif(Nif, Library), fun load_error/0).
```

`paths/3` names the NIF `priv/<platform>/<nif>.so` of the application and the C library: the
`weida_native_full:library_path()` when the module `weida_native_full` is in the code path and
its `version()` is exactly the application's own version, else the application's own
`priv/<platform>/lib<library>.<so|dylib>`. A `weida_native_full` of another version is ignored,
not an error; one that fails to name its library is not hidden. The path is the `load_info` of
`erlang:load_nif/2`. The NIF's load callback (`shared_load`) opens it through the loader stub
(`<library>_dyn.h`, `crates/weida-c-core/tools/dynload`), which refuses a library reporting
another version than the NIF was built for, naming both. The refusal does not fail the NIF's
own load (a load callback has no way to say why): the NIF keeps the stub's message for
`load_error/0`, and `loaded/2` returns it as `on_load`'s failure `{error, {weida_library,
Message}}` and logs it whole (the code server's own report prints only its start). The module is
then not loaded, and every call of it is `undef`.

Two NIFs that open the same path share one instance of the library (`dlopen` counts references
by path), each with its own stub table: `weida` and every protocol application with
`weida_native_full` present call into one `libweida_full`, with one thread-local error record.
`weida:library_path()` (each NIF's `library_path/0`) says what a NIF opened.

## Prebuilt NIFs

An application's natives live in `priv/<platform>/` (`weida_core_loader:platform/0`:
`linux-amd64`, `linux-arm64`, `darwin-arm64`), so one package carries every platform. `build.sh`
builds them when `WEIDA_LIB_DIR` is set (development, the CI) and otherwise takes the prebuilt
ones (`prebuilt.sh`), failing with the platforms the package carries when this one is missing.
`stage.sh` writes the package: `src/` with the version written in, `include/`, `rebar.config`
(`tools/package_config.escript`), `README.md`, `priv/` (links followed; or the `priv/` its third
argument names) and `prebuilt.sh` as `c_src/build.sh`, so an installed package needs no Rust and
no C compiler. `package.sh` proves it per application on the ci tier. That staged layout is what
the Hex packages carry.

## Publishing

Every application is one Hex package of its own name, published by the `publish-hex` job
(`.zeughaus-ci/publish-hex.sh`, channel `release`, after crates.io's `publish` and both
`beam-linux-*` jobs) through `publish.sh`; no script names an application.

- **Order** is the check order (`weida_core`, `weida_native_full`, the protocol applications by
  name, `weida`), so a release that stops halfway leaves what it published installable.
- **Natives.** A package with natives carries `priv/linux-amd64/` and `priv/linux-arm64/`, each
  from the job that built it: no job hands on darwin-arm64 (macOS runs by hand only), so the
  packages carry no macOS natives and an installed package on macOS fails `prebuilt.sh`, naming
  the platforms it carries. `weida_core` has no natives.
- **Metadata** comes from the staged `.app.src`: name, version (the workspace version),
  description, licenses (`["MIT", "Apache-2.0"]`, Hex's list of SPDX identifiers for the
  workspace's `MIT OR Apache-2.0`), links. The requirements are the applications of
  `applications` that are applications of this directory, each at exactly the package's version
  (the loader rule takes `weida_native_full` at exactly its own version only): `weida_core`
  everywhere but in `weida_core`; `weida_native_full`, which `optional_applications` names,
  optional. The package's `rebar.config` pins the same dependencies.
- **Checks before anything is published.** `weida_hex` builds each tarball over hex_core,
  refuses one without a description, without a license or with a license that is no SPDX
  identifier, or over hex.pm's 16 MiB, unpacks it again and compares its metadata and every file,
  and lists the metadata and every file with its size. The largest is `weida_native_full`'s, its
  two `libweida_full`: 14.13 MiB at `0.1.0-alpha.18-dev` (the dry runs of pipelines #792 and
  #794), so `libweida_full` has under 2 MiB left to grow before that package no longer fits.
  `publish.sh` then installs every tarball as Hex does: unpacked into a fresh directory, its weida
  dependencies those unpacked tarballs, compiled without `WEIDA_LIB_DIR`, and its `smoke.exs`
  run, both parts, with a reduced `PATH`.
- **Dry run.** A manual run of `publish-hex` (`run_jobs`) does all of that, publishes nothing,
  and lists in order what a release would publish, round by round as below with every release
  taken as staged: each package hex.pm does not have at that version yet, with its size, or what
  it waits for. The tarballs are its output (`hex/`). `publish.sh dry-run <out-dir>
  <input-dir>` runs it here from any `<input-dir>/beam/<app>/priv/<platform>/`.
- **Release.** For a `v*` tag matching the workspace version (never a `-dev` one) it publishes
  each tarball hex.pm does not have at that version yet, so a rerun is safe, with the API key
  `HEX_API_KEY`; without the secret the job fails, naming it. The key is `zeughaus-weida-publish`
  of the user tuco86, with the Publish permission only (`.zeughaus-ci/publish-hex.sh`); it lives
  in `secret/zeughaus/git.doodleshnookie.net/tuco86/weida/shell` and is granted to `tag v*` in
  the CI's `ci.toml`. The first publish of a name makes that user its owner. `weida_hex` talks
  to hex.pm over TLS verified against the system's CA certificates and the host name (hex_core's
  default verifies neither), and `publish.sh` fails when its `exists` answers anything but
  `yes` or `no`.
- **Staged releases.** hex.pm holds a release that a key publishes as a staged release when its
  package requires approval, which every new public package does by default (Settings > Staged
  publishing of the package, which an owner can turn off once the package exists). A staged
  release is not in the registry until an owner approves it with 2FA on hex.pm, and hex.pm
  refuses a package whose requirement is not there. So `publish.sh` publishes in rounds: each
  sends every package whose requirements hex.pm has (`weida_hex requires`) and holds back the
  others; after a round that staged releases it prints their approval pages and expiry in one
  block of `#` lines and asks hex.pm every 30 s until each is released, then the next round
  goes on. It fails when a staged release expires on hex.pm, or when `HEX_APPROVAL_MINUTES`
  (180, which `publish-hex`'s `timeout_minutes` covers) pass without every approval: approve
  them, then rerun `publish-hex`. A release of all nine packages under approval takes three
  rounds (`weida_core`; `weida_native_full`; `weida` and the protocol applications).

## Kind tables

A NIF switches on the kind of a handle to drop it and to find its readiness descriptor
(`kind_drop`, `kind_fd`). Both come from one list, `c_src/kinds.txt`, through
`tools/kinds.escript`, which the shared build runs into `_build/nif/` (never committed): `kinds.h`
(`enum kind`, `K_<type>` in the list's order) and `kinds.c`. It checks the library's header for
each type's `void <lib>_<type>_drop(<lib>_<type> *)` and gives a type its readiness entry where
`int <lib>_<type>_fd(const <lib>_<type> *, int64_t *)` exists, else `_recv_fd` (libweida_nng's
sockets and contexts), else `_events_fd` (libweida_amqp's links and sessions); a function of that
name whose first parameter is another type is that type's (`weida_identity_events_fd`). The rule
is crates/jvm/shared/tools/Kinds.java's; `weida_core`'s `weida_kinds_io_tests` runs it over every
handle type of all seven headers.

## A NIF's C side

A package's `c_src/glue.h` includes `shared.h` first, then its library's stub header
(`<library>_dyn.h`, in place of `<library>.h`), then the generated `kinds.h`, and defines
`LIB_PREFIX`, `LIBRARY_VERSION`, `LIBRARY_STRERROR`, `LIBRARY_LAST_ERROR_MESSAGE` and
`LOADER_LOAD` to its library's names, with a static assertion that its library's own codes are
the shared `ABI_E*`. Its glue defines `GLUE_CODES` (its R9 codes as snake_case atoms; the five ABI
codes are shared), `glue_record` (its thread-local record's fields beyond the message, read in
the same NIF call as the failure), `glue_load` (its atoms), one NIF per C function, its function
table starting with `SHARED_FUNCS`, and `SHARED_INIT(<module>, <table>)`. It calls nothing of its
library outside a NIF call: every function name is a call through the stub's table.

The survey of the six protocol headers (WP-60) found these shapes, each with its helper here:

| Shape | Helper |
| --- | --- |
| a handle in, locked for the call; several, in address order | `handle_arg`, `lock_live`/`unlock`; `lock_all`/`unlock_all`; `get_handles` for an array (mqtt's `subscribe`) |
| a handle out; a consuming function (R6) | `ok_handle` (`new_handle` inside a larger term); `take_ptr` |
| a string in, optional, an array | `get_text`, `get_optional_text` (`undefined` is NULL), `get_texts` |
| bytes in, several for one call (`set_identity_pem`, `message_from_parts`, `zap_reply_allowed`) | `get_bytes`, `get_optional_bytes`: each valid until the NIF returns, no copy |
| a string or bytes out (`const char *` with a length, `const uint8_t **` out-parameters) | `text_out`, `bytes_out` (`undefined` for NULL), `text0_out`, `binary_out` (empty for NULL) |
| an optional value (a getter returning 1 or 0) | `optional_out` |
| integers, booleans and doubles in | `get_bool`, `get_u8`, `get_u16`, `get_u32`, `get_u64`, `get_i64`, `get_size`, `get_number` |
| a map of options filled into a C value by its setters (connect options, socket options, message properties) | `APPLY_OPTIONS` over an X-macro list; unknown keys are `badarg` |
| a try or an op wait with timeout 0 | `fail` (`again` for -EAGAIN), the shape macros, and `weida_core:wait/4`, `take/4`, `op/4` |
| the error record | `error_tuple`, `glue_record` |
| a request queue a process answers (mqtt AUTH, nats nonce signing, nng pipe events) | `weida_core:serve/6`: a guard process takes each request (`deliver/5`), sends it to the answering process and, should that process exit, notes its exit reason on the queue (`weida_core:cause/2` reads it for the failure) before it refuses the request it held and every later one with the binding's refusal; `weida_core:deliver/5` alone for a queue nothing must answer |
| client TLS terms (`<lib>_tls_client_*`: mqtt, amqp, nats, http) | `weida_core_tls:terms/1` checks and normalizes the caller's map (and its pieces: `anchors/1`, `identity/1`, `cert_pem/1`, `key_pem/1`), `tls_client_build` builds the terms from it, `OPTION_TLS_CLIENT` sets them as an option (below) |
| a handle that lives and dies with another (mqtt's authentication queue with its connect op, then its client), and what the binding keeps with a handle | the NIF's `attach/2` and `attached/1` (Attachments, below) |

**Client TLS terms.** A package whose library has the core's client TLS builder includes `tls.h`
at the end of its `glue.h`, after `LIB_PREFIX`, with `TLS_VERIFY_PEER` and `TLS_VERIFY_NONE`
defined to its library's constants. The function names default to `LIB(_tls_client_*)` (`_new`,
`_add_anchors_pem`, `_add_anchors_path`, `_set_identity_pem`, `_set_server_name`, `_set_verify`,
`_drop`), each overridable by its macro (`TLS_CLIENT_NEW`, ...) for a library that names them
otherwise; `TLS_CLIENT_WITHOUT_SERVER_NAME` for one whose terms have no server-name setter
(libweida_http), where a `server_name` key is `badarg`. What else a library does with TLS
(amqp's mode, http's server terms) stays in its glue.

**Call the library in a statement of its own, check its status, then read what it wrote**: `int
rc = f(h->ptr, &out); if (rc < 0) return fail(env, rc); return ok_handle(env, K_x, out);`. In one
argument list (`g(f(&out), out)`) C leaves the order unspecified, and gcc on x86-64 reads `out`
before `f` wrote it (the JavaScript wave's mqtt and amqp addons failed so, only on
`js-linux-amd64`). Every name of `shared.h` is hidden, so two NIFs in one process never bind to
each other's symbols.

## Waiting

No NIF call blocks a scheduler: every C call passes timeout 0, a try or an op wait that would
block returns `again`, and the calling process waits in `weida_core`'s `receive`. `select/3`
queues it on the handle (a FIFO; its head is selected on the VM's duplicate of the descriptor
and gets `{select, H, Ref, ready_input}`); a dropped handle sends `{weida_closed, Ref}`; leaving
hands the selection to the next waiter, which is notified at once while the descriptor is still
readable (R11). Each waiter is monitored; an idle handle holds no select relation.

A wait that times out attempts once more before it returns `{error, timeout}`, so a result that
arrived in that instant is returned and nothing a library produced is dropped because a wait
ended; an op is dropped after its last attempt. A result a process took but cannot hand on goes
back to its handle (`weida_core:give_back/3`, the NIF's `keep/2`), and the next
`weida_core:take/4` returns it before asking the library. No descriptor turns readable for it,
so `keep/2` wakes every take waiting on the handle, and `select/3` of a take answers `ready`
instead of queueing while one is kept, both under the handle's mutex: a take that looked before
the result came back and watches after it was kept still sees it (the lost wakeup
`weida-jvm-core`'s `Wait` had). `weida_core:deliver/5` takes in a process of its own and sends
each result to a receiver as its attempt returned it, so a failure is the application's
classified one: a `select/3` that fails because the handle was dropped since the attempt asks the
attempt once more, which answers the handle's end. `stop/1` returns once it sends nothing more,
and a result it took in the instant of the stop goes back for the next take. `weida_core`'s
tests run these over a stand-in NIF, weida's `weida_waiting_tests` over its real one.

**Attachments.** `attach(H, Term)` makes `Term` the attachment of `H`, in place of an earlier
one (which is released as it is): it lives as long as `H`, and every handle it names at its top
level (`Term` itself, or an element of a tuple or a list) is dropped with `H`, by `drop/1`, a
consuming function or the collector, which ends that handle's waits with `closed` too.
`attached(H)` reads it back (`none` for none, and once `H` was dropped or consumed). A binding
ties a handle it made for the caller's sake to the handle the caller holds so: mqtt's
authentication queue belongs to the connect op while it runs and then to the client, so a
dropped or collected client ends the queue and the process serving it, and a connect that
failed or whose process died takes its queue along. An attachment naming its own handle's
owner is a cycle the collector never frees. weida's `weida_waiting_tests` runs them over its
NIF.

## Handles and the garbage collector

A handle is a NIF resource term. `drop/1` or a consuming function releases it at once; a handle
the caller never releases is released by the BEAM's garbage collector once no live code in any
process refers to it any more. The resource's destructor then drops the C handle: a socket
closes, a connection ends, what it has not sent yet is gone, and the handles attached to it go
with it (Attachments, above). The selection the VM keeps for a waiting process holds no
reference of its own, so an idle handle is collected. Erlang's liveness is exact: a variable the
code does not use again is no reference, also while the function that bound it still runs. So
a caller holds a handle as long as it needs what the handle does (uses it later, keeps it in a
process's state or a table, or sends it on), or ends it with `drop/1`. That is the contract of
the other languages' packages too: the JVM packages' phantom-reference reaper (`weida-cleaner`
of `weida-jvm-core`) and the finalizers of the npm packages' handle objects drop what was
never released. The applications' tests keep the handles they need until the test ends
(`weida_nng`'s `held/1`, `weida_zmq_helpers:socket/2`).

## The combination

`combine.sh` (the nightly, after every application's checks) copies every
application as rebar3 built it into one fresh `lib/` and runs each
`combination/<app>_combination.erl` in a node of its own with `ERL_LIBS` holding them all, one
scheduler (`+S 1:1`, so a thread-local record a NIF call leaves is the one the next call on that
node reads), and `PATH` reduced. weida's program checks weida opens `weida_native_full`'s
`library_path()`, makes an in-process round trip, has a second consumer of the file
(`weida_consumer`) open the same path and read the error record a failing call of weida left
there (a second instance would hold none), and that the node maps exactly one weida library
(`/proc/self/maps` on Linux, dyld's image list on macOS). Each protocol application's program
runs its NIF beside weida's over the one library: both report `weida_native_full`'s
`library_path()`, weida's round trip runs while a call of the protocol waits on its descriptor,
`weida_consumer` reads the record a failing call of the protocol left, and the node maps one
weida library. weida_native_full's checks its library reports the version for weida and every
protocol. **An application joins by adding its own `combination/<app>_combination.erl`.**

## Decisions

- One rebar3 project per application, with `_checkouts/` links for `weida_core`, not an
  umbrella: an umbrella puts every application into every test run, and weida's tests would then
  open `weida_native_full`'s library instead of their own.
- The version is computed at compile time (`version.sh`), not committed: a committed version
  would need every release commit to touch the BEAM applications.
- The kind tables are generated at build time, not committed, as the JVM's are.
- The test helpers live here, not in an application: they are never packaged.
