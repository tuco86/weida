# Protocol libraries in every language: plans

Working plans for bringing the foreign-protocol libraries (`weida-zmq`, `weida-nng`,
`weida-mqtt`, `weida-amqp`, `weida-nats`, `weida-http`) to every language weida binds, through
the C ABI, the way decision 0045 already did for weida itself. Not normative documentation:
`docs/` is imported by the website, these files are not. They are deleted when the work is done
and the decision note (WP-00) holds what stays true.

Each `WP-*.md` file is a brief a worker can execute without the conversation that produced it. A
worker reads this README first, then its own file, then the files its file names.

## 1. The target, as agreed

**Native libraries** (all built from this workspace, one set per platform):

| Library | Contents | Exports |
| --- | --- | --- |
| `libweida` | weida only (today's `crates/weida-c`) | `weida_*` |
| `libweida_<p>` for p in mqtt, amqp, nats, nng, zmq, http | one protocol library, standalone, no weida | `weida_<p>_*` |
| `libweida_full` | weida and every protocol | `weida_*` and every `weida_<p>_*` |

A protocol's symbols are the same functions in `libweida_<p>` and in `libweida_full`, so one glue
source per protocol and language works against either. File names use underscores because rustc
derives them from the Rust lib name (`libweida_mqtt.so`, `weida_mqtt.dll`); never a feature
combination beyond these three kinds.

**Packages per language**, Python spelled out (each language plan maps it to its registry):

| Package | Native library | Purpose |
| --- | --- | --- |
| `weida` | `libweida` | weida only, the lean default |
| `weida[mqtt]`, `weida[amqp]`, ..., `weida[full]` | adds `weida-native-full` and the protocol packages | weida plus the chosen protocols on one native library |
| `weida-mqtt`, `weida-amqp`, ... | `libweida_<p>` | one protocol, standalone, small |
| `weida-native-full` | `libweida_full` only, no Python code | the native library the extras share |

**The loader rule** (Python, JS, JVM, BEAM): a package's loader uses `libweida_full` when the
full native package is installed **at exactly the same version**, and its own bundled library
otherwise (a full package at another version is ignored, not an error). So `import weida` and
`import weida_mqtt` in a process with `weida[mqtt]` installed both use the one `libweida_full`;
`weida.mqtt` is the protocol module re-exported under weida's namespace. Go and Swift link
statically and have no loader (rule 4).

## 2. Rules every work package follows

These came out of the code survey and its review; a worker that finds one wrong stops and
reports instead of working around it.

1. **Every exported symbol of a protocol library carries its prefix**, the machinery included:
   `weida_mqtt_last_error_message`, `weida_mqtt_poll`, `weida_mqtt_strerror`,
   `weida_mqtt_version`, `WEIDA_MQTT_E*`. Reason: `libweida_full` exports weida's machinery and
   every protocol's in one library, where a name can exist once; and a C file of glue that
   includes two headers needs distinct names. `libweida`'s own names do not change.
2. **The C ABI rules R1-R13 (`docs/c/README.md`) apply to every library unchanged**, with the
   prefix in place of `weida_`. The deviations the survey found are resolved once in WP-01, not
   per protocol: synchronous callbacks become a request queue with a blocking bridge (WP-01 step
   5), `&mut self` takes become tries under the handle's lock (R3a, R5), per-socket timeouts stay
   options beside R4's per-call timeout.
3. **The shared machinery exists once**, in `crates/weida-c-core` (WP-01): handles, errors and
   the thread-local record, readiness, tries, ops, poll, panics, value helpers, TLS values,
   version. Each C crate exports it under its prefix through one file, `src/machinery.rs`, of
   explicit one-line exports delegating to the core (cbindgen does not see macro output on a
   stable compiler); `docs/c/implementing.md` (WP-01) has the template.
4. **Statically linked languages (Go, Swift) use `libweida_full.a` only.** Two Rust static
   archives in one binary collide on Rust's own symbols (`rust_eh_personality`, the allocator
   shims) and on the machinery. So Go and Swift have no standalone protocol archives: every
   package is glue over the one full archive, and the linker's dead-code removal keeps unused
   protocols out of the binary. WP-17, WP-70 and WP-80 measure what that costs and record it;
   the rule holds unless the owner changes it after seeing the numbers.
5. **No runtime sharing between weida and a protocol yet.** Each protocol library owns its
   reactor through its context, as the Rust crates do (`crates/mqtt/weida-mqtt/src/client.rs`,
   `Context { exec, reactor }`). Inside `libweida_full` that means one reactor per context; a
   shared reactor is a later, additive step (WP-01 keeps the door open).
6. **One version for everything**, the workspace version. A loader ignores a full package of
   another version (the loader rule) and refuses a native library whose `<prefix>_version()`
   differs from its own package's, with an error naming both.
7. **Existing behaviour is the acceptance floor.** A migrated Python package keeps every test
   case of its existing suite (moving a test between tiers is allowed; changing what it asserts
   only where the API changes on purpose, recorded in the parity document). Nothing a package
   exposes today disappears silently.
8. **Repository conventions hold.** Tests per `skill://testing` and `AGENTS.md`: the unit tier has
   no I/O (no sockets, no socket pairs, no real clock waits), round trips through the C exports
   are I/O tests (`mod io`, `tests/io/`, a Python `tests/integration/`), no hard time limit in a
   test on a real clock (waits through `weida-testkit` in Rust; no per-test timeout in new Python
   suites); `unsafe_op_in_unsafe_fn` as in `weida-c`; `publish = false` on every new C crate;
   docs in `docs/c/` and `docs/libraries/` as **flat files** (the website's import reads only
   the files directly in those directories); English, no emojis.

## 3. Work packages and order

```mermaid
flowchart TD
  WP00[WP-00 decision note] --> WP01[WP-01 C ABI core]
  WP01 --> WP11[WP-11 mqtt C, reference]
  WP11 --> C[WP-12..16 nats, amqp, nng, zmq, http C]
  WP11 --> WP17a[WP-17 first cut: weida + mqtt]
  C --> WP17[WP-17 complete]
  WP17a --> WP20[WP-20 Python loader + weida-native-full]
  WP11 --> WP22[WP-22 mqtt Python, reference]
  WP20 --> WP22
  WP22 --> PY[WP-23..27 nats, amqp, nng, zmq, http Python]
  C --> PY
  WP17 --> WP30[WP-30 CI native matrix]
  WP30 --> WP28[WP-28 retire PyO3]
  PY --> WP28
  PY --> WP31[WP-31 CI Python]
  WP30 --> WP31
  WP31 --> GATE1{{Python done: CI green on 4 platforms}}
  GATE1 --> WP32[WP-32 interop peers, deferred]
  GATE1 --> WP02[WP-02 dynamic loader stubs]
  WP02 --> WP40[WP-40 JavaScript]
  WP40 --> GATE2{{JS done}}
  GATE2 --> WP50[WP-50 JVM + Android]
  GATE2 --> WP60[WP-60 Erlang/Elixir]
  GATE1 --> WP70[WP-70 Go]
  GATE1 --> WP80[WP-80 Swift]
  WP00 --> WP90[WP-90 Rust features + crates.io]
```

| WP | File | Depends on | Parallel with |
| --- | --- | --- | --- |
| 00 | [WP-00-decision-note.md](WP-00-decision-note.md) | the owner's answers to §5 | nothing; first |
| 01 | [WP-01-c-abi-core.md](WP-01-c-abi-core.md) | 00 | 90 |
| 10 | [WP-10-protocol-c-common.md](WP-10-protocol-c-common.md) | shared brief of 11-16 | |
| 11 | [WP-11-mqtt-c.md](WP-11-mqtt-c.md) | 01 | 90; alone, it is the reference |
| 12-16 | [nats](WP-12-nats-c.md), [amqp](WP-13-amqp-c.md), [nng](WP-14-nng-c.md), [zmq](WP-15-zmq-c.md), [http](WP-16-http-c.md) | 11 reviewed | each other, 17, 20, 22 |
| 17 | [WP-17-libweida-full.md](WP-17-libweida-full.md) | first cut: 11; complete: 11-16 | 12-16, 20, 22-27 |
| 20 | [WP-20-python-loader.md](WP-20-python-loader.md) | 01, 17 first cut | 12-16 |
| 21 | [WP-21-python-protocol-common.md](WP-21-python-protocol-common.md) | shared brief of 22-27 | |
| 22 | [WP-22-mqtt-py.md](WP-22-mqtt-py.md) | 11, 20 | 12-16; alone, it is the reference |
| 23-27 | [nats](WP-23-nats-py.md), [amqp](WP-24-amqp-py.md), [nng](WP-25-nng-py.md), [zmq](WP-26-zmq-py.md), [http](WP-27-http-py.md) | 22 reviewed, its C library | each other |
| 30 | [WP-30-ci-native.md](WP-30-ci-native.md) | 17 complete | 23-27 |
| 28 | [WP-28-retire-pyo3.md](WP-28-retire-pyo3.md) | 22-26, 30 | 31 |
| 31 | [WP-31-ci-python.md](WP-31-ci-python.md) | 20-27, 30 | 28 |
| 32 | [WP-32-ci-interop-peers.md](WP-32-ci-interop-peers.md) | 28, 31 | languages |
| 02 | [WP-02-loader-stubs.md](WP-02-loader-stubs.md) | Python done | 70, 80 |
| 40 | [WP-40-javascript.md](WP-40-javascript.md) | 02 | 70, 80 |
| 50 | [WP-50-jvm-android.md](WP-50-jvm-android.md) | 02, JS done | 60 |
| 60 | [WP-60-beam.md](WP-60-beam.md) | 02, JS done | 50 |
| 70 | [WP-70-go.md](WP-70-go.md) | Python done | 40 |
| 80 | [WP-80-swift.md](WP-80-swift.md) | Python done | 40 |
| 90 | [WP-90-rust-features.md](WP-90-rust-features.md) | 00 | anything |

## 4. How to run it in vibe mode

**Waves.** One wave at a time, in this order (README §5, run policy): Python (00, 01, 11-17, 20,
22-28, 30, 31, and 90 alongside), then JavaScript (02, 40), JVM and Android (50), Erlang/Elixir
(60), Go (70), Swift (80). Inside a wave, packages run in parallel where the graph allows. A wave
ends with the workspace gate on `main`, a push, and the push pipeline green on every platform the
wave touches; then the next wave starts. After the last wave, the release (run policy 2).

**Workers.** One worker per work package: a `good` worker for 00, 01, 02, 17, 20 and phase A of
every language package (design judgement), `fast` or `good` workers for the per-protocol
packages once the first protocol of a kind (WP-11 for C, WP-22 for Python, the first protocol of
each language's phase B) has set the pattern: run the first protocol alone, review it, then fan
out the rest with the reviewed one as the reference.

**One git worktree per worker.** Parallel workers in one working tree break each other: every
cargo run rewrites `Cargo.lock`, a half-created crate breaks every other worker's cargo command,
and the Python packages share one virtualenv. So each worker works in its own worktree, a
sibling directory of the checkout on its own branch, created by the director before the spawn:
`git worktree add ../weida-wp<NN> -b wp/<NN> main` (after the packages it depends on are merged
into `main`). The worker addresses every file by absolute path in that worktree (`AGENTS.md`,
"Environment"), builds with that worktree's own `target/` (a separate workspace, so no target
directory is shared and no `CARGO_TARGET_DIR` is needed), and commits on its branch. The director
merges the branches into `main` in dependency order, resolves `Cargo.lock` with
`cargo update -w --offline`, and removes the worktree. Each worktree builds from scratch once
(minutes: aws-lc, quinn, tokio); that is the price of isolation.

**The brief to a worker** is: "Your worktree is `/abs/path/weida-wp<NN>` on branch `wp/<NN>`.
Read `plans/protocol-libraries/README.md`, then `plans/protocol-libraries/WP-<NN>-*.md` and the
files it names, there. Execute it, committing on your branch. Report what you changed, the
checks you ran with their output, every acceptance item met or missed, and the lines you need in
files you do not own."

**Ownership.** Each work package names the files it owns; in worktrees an overlap becomes a
merge conflict, so the owner lists still matter. Files no package owns belong to the director,
who applies the lines workers report: `.gitignore` (every package's build outputs), the root
`README.md` crates table and published-crates paragraph, `docs/ARCHITECTURE.md` (crate list),
`docs/IMPLEMENTATION.md`, `docs/STATUS.md` and `docs/status/architecture.svg`,
`docs/libraries/README.md` (index rows), and `docs/c/README.md` after WP-00. The director does
that docs pass at the end of each wave.

**Checks.** A worker runs only the checks its file names, scoped to its crates and packages:
`cargo clippy -p <crate> --all-targets -- -D warnings`, `cargo nextest run -p <crate>` (the unit
tier), `cargo doc -p <crate> --no-deps` for a new crate, its header verification, its C smoke,
its Python unit tier. The integration tier never runs locally (`AGENTS.md`): a worker that needs
it uses `run_jobs` of the platform's check job with its test command switched to the integration
tier and filtered to its crates (a temporary job edit on its branch, reverted before its last
commit; `skill://zeughaus-ci` §4). The director runs the workspace gate on `main` once per wave
(`AGENTS.md`, "Before a push"), then pushes; the push pipeline is the wave's last check. Never a
nightly.

**Commits.** Each worker commits on its branch; messages follow the repository's history (a
plain imperative subject, a body of `-` lines; no `type(scope):` prefix outside the release
commits).

## 5. The owner's answers (2026-12-05)

1. **Go and Swift use the full archive only** (rule 4); no standalone Go or Swift protocol
   packages.
2. **The full native package** is `weida-native-full` (PyPI, npm),
   `net.doodleshnookie:weida-native-full` (Maven), `weida_native_full` (Hex).
3. **Yes to `weida` crate features** `mqtt`, `amqp`, `nats`, `nng`, `zmq`, `http`, `full`
   re-exporting the protocol crates: decision 0013 §4.2 is amended for optional re-exports, and
   `weida-zmq`, `weida-nng`, `weida-mqtt`, `weida-amqp`, `weida-nats` and their codecs are
   published to crates.io (WP-90).
4. **Interop peers in the CI: later.** WP-32 is deferred; interop tests keep skipping in the CI
   when their peer is absent, and the packages that need a peer for their acceptance run it
   locally (WP-22, WP-24).
5. **HTTP is part of the Python wave** (WP-27).
6. **Publishing is part of "done" per language**: each language wave ends with its packages
   published to its registry (npm for JS, Maven Central and an Android AAR for the JVM, Hex for
   BEAM, module tags plus prebuilt archives for Go, a remote binary target for Swift). Each needs
   the owner's registry account and a token in the CI's secrets before the wave's publish job
   can run; the language worker names exactly what it needs at the start of its phase C.
7. **Platform gaps: later.** Windows for BEAM, Go and Swift and macOS/Windows for the JVM stay
   out of this effort; the language waves keep today's platforms.

### Run policy (the owner's answers of 2026-12-05, second round)

The director runs every wave to the end without the owner, under these rules:

1. **Waves one language at a time**, in the order of §4 "Waves"; never two language waves at once.
2. **One release at the very end**, after the Swift wave: the director cuts `0.1.0-alpha.N`
   exactly as `AGENTS.md` "Version cycle" describes (release commit, tag, push, `ci_wait` on the
   tag's pipeline, then the `-dev` bump), publishing to every registry whose secrets exist. No
   release before that.
3. **Registry accounts that do not exist yet** (Maven Central, Hex, a forge token for release
   assets): every publish job is built and tested as a dry run (`run_jobs` and the manual-run
   dry-run path). At the final release, a publish job whose secret is missing fails; the director
   reports exactly which secrets are missing, and the owner reruns those jobs with `ci_rerun`
   once the secrets exist (a rerun skips what a registry already has).
4. **Swift's `Package.swift` lives at the repository root.**
5. **A crate name already taken on crates.io** is renamed to a variant that keeps the `weida-`
   prefix (for example `weida-mqtt-client`), keeping the Rust lib name if possible, and the rename
   is recorded in decision 0049.
6. **Open design questions and blockers are decided by the director**, conservatively (the
   smaller change, the existing convention, the reversible option), recorded in the package's
   parity document or decision 0049, and the work continues. The director stops for the owner
   only for an irreversible or external action this policy does not already cover.
7. **Pushes at the end of each wave** after the workspace gate; inside a wave, workers check
   other platforms with `run_jobs`. A push that changes only plans or docs is not waited on.

## 6. Facts the plans rest on

From the survey of 2026-12-05 (paths at that commit):

- `crates/weida-c`: machinery in `src/{handle,error,ready,try_handle,op,poll}.rs`, op helpers in
  `src/runtime.rs:42-114`, value helpers in `src/config.rs:112-175`; coupled to weida only
  through `weida_core::Error` (re-exported as `weida_rs::Error`) and `weida_runtime::Exec`.
  `error.rs:118-142` maps the 24 `weida_core::Error` variants to codes 1-24; ABI codes 100-104.
  Its manifest sets `doc = false`, `doctest = false` and renames the `weida` dependency, because a
  lib named like the crate it wraps collides in `cargo doc` (`crates/weida-c/Cargo.toml:24-34`).
- Headers: cbindgen (`crates/weida-c/cbindgen.toml`, `cbindgen-cffi.toml`), `header.sh --verify`
  in the `c_abi` CI function; the cffi cdef is committed at
  `crates/py/weida-py/src/weida/_cdef.h`. No soname, no ABI version constant; macOS install name
  set in `build.rs`; `staticlib` built by `cargo rustc --crate-type staticlib`, not the manifest
  (Windows PDB clash).
- CI: `c-abi-linux-*` build `libweida` (dynamic, static, header, the weida wheel) and hand it to
  the linux language jobs; darwin and Windows language jobs build their own. The five PyO3
  packages are built, tested and published by no job. A push runs the unit tier and the doc step
  (`cargo doc --workspace`); the nightly both test tiers.
- Protocol libraries depend on `weida-core` and `weida-runtime`, never on `weida`; only
  `weida-http` is published. Four TLS shapes (rustls `Arc<ClientConfig>` for mqtt, amqp, nats,
  http; a PEM `TlsConfig` for nng; none for zmq). Three synchronous callbacks: mqtt
  `Authenticator` (`connection.rs:100-128`), nats `SignNonce` (`options.rs:321`), nng
  `PipeCallback` (`engine.rs:235`).
- Measured release sizes, stripped (linux-amd64), by building the crates in release, stripping
  copies (`strip --strip-all`) and summing `nm -C --size-sort -S --defined-only` per crate
  prefix: `libweida` 10.6 MiB (aws-lc 1.8, weida 1.7, tokio 0.9, rustls 0.55, quinn 0.4); the
  PyO3 wheels' libraries 2.0 (mqtt, no TLS) to 7.0 MiB (nng).
- Language packages: JS maps the whole ABI; JVM, BEAM, Go and Swift map the Req/Rep slice
  (`docs/libraries/weida-{jvm,beam,go,swift}.md`). Only `weida` on PyPI and npm and the Rust
  crates are published.

## 7. Run state and director notes

**State (2026-12-06, after the Swift wave).** Every language wave is complete: Python, JavaScript,
JVM, Erlang/Elixir, Go and Swift. Swift: WP-80 phases A (`Package.swift` at the repository root
with `path:` targets and one `protocols` line per protocol; `CWeida` from `libweida_full.a` with an
umbrella header; `WeidaCore` at `package` access with the target contract and the header survey;
Swift 6.2 tools; measured: a `Weida`-only app grows 0.21 MiB on iOS and 0.22 on macOS with the
full archive, so rule 4 stays; the c-abi jobs no longer build `libweida.a`), B (`WeidaMQTT`,
`WeidaNATS`, `WeidaAMQP`, `WeidaNNG`, `WeidaZMQ`, `WeidaHTTP`, and the shared test target
`WeidaTestSupport`) and C (`publish-swift`: a byte-reproducible `CWeida.xcframework.zip`, 97.3 MB,
as a release asset that `Package.swift`'s `release` line pins; `crates/swift/weida/release.sh
prepare|dev`, a step of `AGENTS.md` "Version cycle"; the forge client `crates/forge-release`, which
`publish-go` uses too; final dry runs #920 and #921 at the forced `ci` tier, `publish-go` #919) are
on `main`. Shared changes and fixes found mid-wave: `WeidaCore` tells empty bytes from none
(157f024) and hands the request queue to its requests (95146e9); `WeidaTestSupport` (9298b64) with
`TLSMaterial.issue(name:)` (7e2824f); the master plan file renamed to ASCII, because SwiftPM's git
tree reader failed on its em dash, with a check that keeps paths ASCII (67c6f3c); a zmq split race
in `WeidaCore` (`startOp`, `accessIdle`; B-409); the nng refused-dial test race in Go, the JVM and
Swift (B-408); a Foundation `Process.waitUntilExit()` hang after a suspension in the NATS and ZMQ
test helpers (250eed6). The wave gate passed on `28714f8` (clippy, nextest unit tier 2516 passed,
`cargo doc`, the header verifications, Go and Swift `develop.sh default`, BEAM `check.sh default`);
push pipeline #922 passed all 21 jobs. Kept from earlier waves: Go (gate `292bba1`, push #881)
links `libweida_full.a` through `crates/go/weida/internal/`, and `publish-go` uploads
`libweida_full-linux-{amd64,arm64}.a.gz` with `SHA256SUMS` and tags `crates/go/weida/v<version>`
on a pin commit (LLVM bitcode stripped, because Go 1.27 refuses it; a weida-only binary grows 0.19
to 0.28 MiB; dry runs #879, #880); the BEAM (gate `5a312e2`, push #800) loads its C NIFs over the
loader stubs at run time, and `publish-hex` is a dry run of nine packages (#797); the JVM wave
(gate `42ca487`, push #766) fixed a lost wakeup in `weida-jvm-core`'s `Wait` and made closing any
socket of a running zmq proxy end it with ENOTSOCK (`Device::closer()`, `Closer::closed()`). The
work is complete and released as `0.1.0-alpha.19` (**Release** below). The todo list a director
keeps: per wave, its WPs, then "docs pass, gate, push, green".

**Release (2026-12-06).** `v0.1.0-alpha.18` (release commit `0188f1f`, `-dev` bump `3ca06b8`)
stays partial. Its tag pipeline #926 passed every job `publish` waits on, and `publish` put 12
crates on crates.io (weida-core, weida-winpipe, weida-protocol, weida-runtime, weida-amqp-codec,
weida-http-codec, weida-mqtt-codec, weida-nats-codec, weida-sp, weida-zmtp, weida-amqp, weida-http)
before crates.io refused `weida-mqtt` with a 429 for too many new crates (5 at once, then 1 per 10
minutes). The reruns #928, #939 and #946 each lost one flaky test in a job `publish` waits on
(`weida-zmq-c`'s poll-set test on check-linux-arm64, its XPUB forwarding test on
check-darwin-arm64, the guide's width test of `weida` on check-linux-arm64), so `publish` and every
publish job after it were skipped and nothing else reached a registry; the Go integration tests and
B-404's crash in `python-darwin-arm64` failed in some of those runs too. The fixes since, on `main`
at `52e458e` (push pipeline #965 green on all 21 jobs): an AMQP link or session op and a ZeroMQ op
take their hold on the handle when started (da888b1, 516a308); a ZeroMQ subscription changed during
a handshake is counted once (8c0d9d7); test races in the zmq proxy tests of Go, the JVM, BEAM,
JavaScript and Python, the zmq C poll-set test, the JavaScript MQTT hardening test and the libweida
replier readiness test (50b67ca, cc8a9b5, d8aa06c, 276cb1f, 0e882dc); the guide's width test
asserts what the width costs a publish, with no wall-clock comparison (5701168); B-404 fixed in the
shared Python machinery, every C pointer taken through `held`, sync waits sliced at 100 ms on every
platform (844c546); the combination step installs its wheels without uv's cache, which served a
stale `-dev` wheel (43d4fc3). Decision (run policy 2 and 6): alpha.18 stays as it is, and
`0.1.0-alpha.19` is cut as the completion of the final release. `v0.1.0-alpha.19` (release commit
`169de59`, `-dev` bump `28c9885`; the `publish-swift` dry run #967 built the bytes `release.sh
prepare` pinned) completes it: tag pipeline #969 passed every job `publish` waits on; `publish` put
all 20 crates on crates.io at 0.1.0-alpha.19 (four of them new, within crates.io's burst of five);
`publish-npm` put all 8 packages on npm (`weida-native-full`, `weida-amqp`, `weida-http`,
`weida-mqtt`, `weida-nats`, `weida-nng`, `weida-zmq`, `weida`, `latest` on each; the existing token
created the seven new ones); `publish-pypi` put only `weida` 0.1.0a19 (its four wheels) on PyPI.
`go-linux-amd64` failed on a Go amqp test (B-413), which skipped `publish-go`. No rerun was needed.

**Where decisions are recorded.** Decision 0049 (§4.11 for the Go wave, §4.12 for the Swift wave);
`docs/c/implementing.md` (the core, the reference crate, "What the other libraries found",
"Candidates for the core": amqp and zmq `held.rs`, nng `gate.rs`); each `docs/c/<p>.md` "Decisions
this mapping took"; each `docs/libraries/<p>-{c,py}.md`; `crates/py/shared/README.md` ("Reference
package");
`crates/go/weida/internal/README.md` (Go's shared layer and its survey of the protocol headers);
`crates/swift/weida/Sources/WeidaCore/README.md` (the Swift target contract and its header survey);
`docs/libraries/weida-c.md` §11 (`libweida_full` sizes: the full `.so` is 19.73 MiB against
`libweida`'s 10.48; a static weida-only program grows 0.21 MiB with `libweida_full.a`). Deviations
worth knowing: `crates/weida-zz-full-link` exists only so its build script's macOS install name and
MSVC PDB link arguments win in `libweida_full` (it relies on cargo leaking a dependency's cdylib
link arguments, rust-lang/cargo#9562, which cargo warns may become an error); no crates.io renames
were needed (0049 §4.6 stays empty); the protocol crates publish from `0.1.0-alpha.18` on.

**Open findings** (`docs/BACKLOG.md`): B-394 `weida-http` concurrent cold HTTP/2 requests fail with
a Reset; B-395 `accept` on a never-bound, closed server times out (both reproduce from Go too);
B-396 nng `TlsConfig::key_pem` is not wiped; B-397 nats-c accessors read stale while a take is in
flight; B-398 weida-zmq `Context::shutdown` does not end waiting sends and receives with ETERM;
B-399 a zmq-py GIL test fails under load; B-400 the interop peers are absent in the CI (WP-32), the
beam and go images included; B-401 rumqttd 0.20.0 can drop a QoS 0 message when concurrent runs
share it (upstream). B-402 `weida-zmq-c` gives no release signal for a socket an op holds: the
Python and JavaScript packages retry a plain call after 1 to 10 ms, the JVM, BEAM, Go and Swift
packages wait for the end of their own op that holds it, plus the short retry. B-403 a wait on an
operation outlives its connection's drop in Python and BEAM but ends with `Closed` in JavaScript
and the JVM, with `ErrClosed` in Go and with `.closed` in Swift; the bindings should agree on one
behaviour. B-406 (a watch item) one TLS handshake through `WeidaTestSupport`'s relay stalled to the
library's 15 s timeout under the thread sanitizer and load. B-407 what a `WeidaCore` wait costs: a
121 µs `inproc://` round trip against 52.5 µs in Go. B-408 whether a nng socket's close promises
its listening socket closed on return; the Go, JVM and Swift refused-dial tests now shut the
context down first, as Python, JavaScript and BEAM did. B-410 `weida-zmq-c`'s XPUB forwarding test
waits on a hard 5 s limit. B-411 (read from the code only) a raw subscription sent through
`XSubSocket::send` before a handshake may be dropped by the handshake's replay. B-412 crates.io's
new-crate rate limit stops `publish` for a release with more than five new crates. B-413 the Go
amqp test `TestAReceiverWaitingForAMessageDoesNotLockItsGrantAway` lost its connection in #969; it
blocks `publish-go` on a rerun. Done: B-404 a Python `drop()` racing a call's way into C (release
fixes, 844c546); B-405
`weida_nats_headers_set_status` took 1000 to 65535 (Go wave, 4306800); B-409 a zmq split could
take a delivered send's result away (Swift wave, aae9c5d). Not filed: `weida-zmq`'s optional `zmq`
dependency is reported unused by cargo's `unused_dependencies` lint under `libzmq-interop`.

**What the remaining publish jobs need from the owner** (vault index in `skill://infra`). Each CI
secret goes into `secret/zeughaus/git.doodleshnookie.net/tuco86/weida/shell` and is granted
`["tag v*"]` in the CI's `ci.toml`.

- `publish-pypi` uploaded `weida` and was refused at the first new distribution: "403 Invalid API
  Token: project-scoped token is not valid for project: 'weida-amqp'". `PYPI_TOKEN` is scoped to
  the project `weida`; `weida-native-full`, `weida-mqtt`, `weida-nats`, `weida-amqp`, `weida-nng`,
  `weida-zmq` and `weida-http` need an account-wide token (a new project's first upload needs one;
  per-project tokens can replace it afterwards).
- `publish-maven`: "secret MAVEN_CENTRAL_USERNAME is not granted for tag v0.1.0-alpha.19". It
  needs a Sonatype Central Portal account; the namespace `net.doodleshnookie` verified by a DNS TXT
  record on `doodleshnookie.net`; an OpenPGP signing key whose public key is on keys.openpgp.org
  or keyserver.ubuntu.com; a Portal user token; the secrets `MAVEN_CENTRAL_USERNAME` and
  `MAVEN_CENTRAL_PASSWORD` (the token's two halves), `MAVEN_SIGNING_KEY` (the ASCII-armored secret
  key) and `MAVEN_SIGNING_PASSPHRASE`.
- `publish-hex`: "secret HEX_API_KEY is not granted for tag v0.1.0-alpha.19". It needs a hex.pm
  user account (the first publish of a name makes that user its owner) and an API key with
  `api:write` as `HEX_API_KEY`. Risk: `weida_native_full`'s tarball, both Linux `libweida_full`,
  is 14.13 MiB of hex.pm's 16 MiB per package (#792, #794; `crates/beam/shared/README.md`,
  "Publishing"), so `libweida_full` can grow by less than 2 MiB before it stops fitting (ways out:
  per-platform packages or a smaller release profile).
- `publish-swift`: "secret FORGEJO_RELEASE_TOKEN is not granted for tag v0.1.0-alpha.19";
  `publish-go` was skipped behind `go-linux-amd64` and needs the same token. Both run through
  `crates/forge-release` with a Forgejo token of the bot `zeughaus` with `write:repository` as
  `FORGEJO_RELEASE_TOKEN` (`FORGEJO_NPM_TOKEN` is `write:package` only). An owner decision for
  both: the forge repository `tuco86/weida` is private (an anonymous request gets a 404), and the
  Go module with its release assets, like the Swift package (SwiftPM clones the repository and
  fetches the asset URL), needs anonymous access; the routes are to make the forge repository
  public, or to publish from the GitHub copy (a module path and package URL change and a GitHub
  token; today the owner pushes the GitHub tags by hand). No darwin Go archives: no job builds
  them.
- npm needs nothing; its token expires 2027-02-02.

Then `ci_rerun` of #969 runs the tag's pipeline again, pinned to `169de59`, and each publish job
leaves out what its registry already has (all of crates.io and npm, PyPI's `weida`); `publish-go`
also needs `go-linux-amd64` to pass in that run (B-413). This directory stays until those publish
jobs have run, then goes, as the note at the top of this README says (decision 0049 keeps what
stays true).

**How the director ran the work** (keep doing this):

- Workers: a `good` worker per WP; one `fast` "ops" worker does merges (`--no-ff`, "Merge WP-NN:
  ..."), worktree housekeeping, the workspace gate, pushes and `ci_wait`; one `good` "docs"
  worker does the docs pass at each wave's end. `fast` workers are not used for protocol
  packages (in the Python wave they stalled or shipped a data-loss bug).
- Model setup from now on (owner, 2026-12-05): `good` workers and the director on Opus 5.5 at
  xhigh, `fast` on Sonnet 5.5 medium (`modelRoles.good_worker`/`fast_worker`,
  `task.agentModelOverrides.task`/`sonic`); no advisor, no Fable.
- Review every result by reading the touched files, not the report. What workers got wrong in
  the Python wave, each sent back: copying shared helpers into each crate instead of the core
  (rule 3); dropping a required behaviour (zmq per-socket timeouts, rule 2); declaring a bug a
  usage rule (zmq send starving behind a blocking receive); skipping a whole test tier on one
  platform instead of finding the cause (the Windows asyncio thread-pool deadlock in
  `crates/py/shared/_wait.py`); stopping before the `run_jobs` acceptance; "not rerun after the
  last change". Before merging a package that runs on Windows, run its platform job once with
  the tier forced to `ci` (temporary edit, reverted): the Windows-only defects surfaced only
  there.
- JavaScript wave lessons: a shared helper found mid fan-out goes into one standalone commit
  that touches only shared code and packages already on `main`, cherry-picked onto `main`, and
  every package worker merges `main` (the TLS material, `convert.js`, the C value helpers,
  `testing/waits.js`); a library bug a binding worker finds goes to a separate fix worker on a
  branch from `main` (the descriptor raise, the zmq close), never to a workaround in the binding.
  Unsequenced out-pointer reads in C glue (a call writing `&x` and a read of `x` in one argument
  list) passed on clang and failed only on gcc x86-64, in `js-linux-amd64` at the forced `ci`
  tier (mqtt and amqp); MSVC macro clashes with `windows.h` (`OPTIONAL`, `TEXT`) failed only on
  Windows. So the per-package acceptance is all js jobs at the default and the forced `ci` tier.
- JVM wave lessons: the protocol workers needed four shared changes mid fan-out (kind-table
  fallbacks for `_recv_fd` and `_events_fd`, the JNI `held` helpers, `Wait.Attempt.unclaimed`),
  each made by the worker who found it as a standalone commit and cherry-picked onto `main`; a
  wave's phase A should survey every protocol header for such shapes first. A hang in a local
  run that the CI does not show is investigated, not retried: it was a lost wakeup in the core
  that every receive shared. Concurrent local runs share one rumqttd and can disturb each other.
- BEAM wave lessons: three workers proposed the same TLS-terms helper within minutes. Phase A's
  survey of the protocol headers found the C shapes but not the language-side helpers the
  reference package wrote privately, so once the reference package is reviewed, lift its private
  helpers the other protocols will need (the TLS terms, the request-queue guard) into the shared
  library before the fan-out. Three of five protocol workers stopped at their request budget
  before the `run_jobs` acceptance and were sent back, so a brief puts the CI acceptance where a
  worker reaches it. The BEAM collects a handle no live code refers to (exact liveness), which
  made tests hang until they held their sockets (`crates/beam/shared/README.md`, "Handles and
  the garbage collector"). A cross-binding difference found by comparing all bindings is filed
  (B-403), not unified mid-wave.
- Go wave lessons: phase C started in parallel with the phase B fan-out and found the
  private-repository blocker and Go's refusal of LLVM bitcode early. Go's race detector and its
  exact liveness found races in test harnesses and a deadlock in shared code (a close under the
  write lock while a woken park held the descriptor), so a run with `-race` once per package
  belongs in the acceptance. Two workers started their services (rumqttd) from worktree paths, and
  those died with the worktree: shared services run from the main checkout's paths, under the ops
  session.
- Swift wave lessons: phase C in parallel again found a blocker no package test would: SwiftPM's
  git tree reader failed on the em dash in a plan file's name. The release design had to fit the
  version cycle: SwiftPM reads `Package.swift` at the release tag, so the checksum sits in the
  release commit and the zip is byte-reproducible, so that the CI's upload matches it. Flakes found
  by the final acceptance's repeated and concurrent runs (a `WeidaCore` race, two test-helper
  races) were fixed before the push, not retried. A shared test target (`WeidaTestSupport`) is the
  Swift form of the other languages' test helpers.
- Release lessons: a release's tag pipeline runs both test tiers on four platforms, and a flake in
  any job `publish` waits on (the four `check-*` jobs and `audit`; each language's publish job
  waits on that language's jobs too) blocks every registry, so known flakes are fixed before the
  tag, not retried at it. crates.io allows 5 new crates at once, then 1 per 10 minutes: a first
  publish of more needs time before the publish job's rerun (B-412).
- After every merge: `cargo fmt --all --check` (it failed twice after clean merges). Cargo
  conflicts: keep both sides, `cargo update -w --offline`.
- Owner preferences (latest, 2026-12-06): run every remaining wave and the release without pausing,
  with one report at the end that names the missing registry secrets; reports in English. The owner
  may push to `main` meanwhile (they did: a CURVE dependency move, and five commits before the Go
  wave's push), so fetch and merge `origin/main` before a push.
- Hosts: the director works on `atik` from now on (macOS arm64, Xcode 27.2; bun, deno, Temurin,
  Erlang/rebar3/Elixir, Go and the Android NDK installed for the language waves); the CI runners
  on tuco-pc may be used.
