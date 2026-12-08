# 0049 — Protocol libraries in every language

- **Status:** accepted; §4.11 items 1, 10, 11 and 12 and §4.12 items 4 and 5 amended by
  [0050](0050-the-public-identity-is-github.md) (the Go module path, the Swift package's URL and
  the release assets are on GitHub)
- **Date:** 2026-12-05
- **Amends:** [0013](0013-competitor-libraries.md) §4.2 (optional re-exports under `weida`);
  [0014](0014-parallel-libraries.md) §2 and [0030](0030-which-runtimes-and-in-which-order.md)
  §3.1 (the PyO3 foundation of the foreign-protocol bindings);
  [0045](0045-the-c-abi-is-the-boundary.md) §4 (the paragraph that keeps `weida-py-core` for
  them); [0046](0046-how-each-language-binds-libweida.md) (one `libweida`; Go and Swift link it
  statically)
- **Related:** [0044](0044-weida-http.md); [0048](0048-tls-crypto-on-aws-lc-rs.md);
  [c/README.md](../c/README.md); [libraries/weida-c.md](../libraries/weida-c.md)

## 1. The question

[0045](0045-the-c-abi-is-the-boundary.md) and [0046](0046-how-each-language-binds-libweida.md)
made `libweida` the one boundary every language crosses for **weida**. The six foreign-protocol
libraries of [0013](0013-competitor-libraries.md) (`weida-zmq`, `weida-nng`, `weida-mqtt`,
`weida-amqp`, `weida-nats`, `weida-http`) were left outside it: 0045 §4 let their Python bindings
stay on PyO3 and `weida-py-core`, and no other language reaches them at all. Of them only
`weida-http` is published, and the five PyO3 packages are built, tested and published by no CI
job.

So the question is: **how do the protocol libraries reach every language weida binds, through
the C ABI, and what native libraries and packages that makes.**

## 2. The evidence

**The libraries are independent of weida.** They depend on `weida-core` and `weida-runtime` and
never on `weida` ([0013](0013-competitor-libraries.md) §4.2); each owns its reactor through a
`Context` (`crates/mqtt/weida-mqtt/src/client.rs`). A C layer over one of them needs nothing of
weida's protocol.

**What `libweida` is made of.** Its machinery (handles, errors and the thread-local record,
readiness, tries, ops, poll, value helpers) lives in `crates/weida-c/src/{handle,error,ready,try_handle,op,poll}.rs`,
`runtime.rs:42-114` and `config.rs:112-175`, coupled to weida only through `weida_core::Error`
and `weida_runtime::Exec`. `error.rs:118-142` maps the 24 `weida_core::Error` variants to codes 1
to 24, and the ABI's own codes are 100 to 104. So the machinery can move into one crate that every
C library shares.

**What the C layer must normalise.** Four TLS shapes: a rustls `Arc<ClientConfig>` for mqtt,
amqp, nats and http; a PEM `TlsConfig` for nng; none for zmq. Three synchronous callbacks: the
mqtt `Authenticator` (`connection.rs:100-128`), the nats `SignNonce` (`options.rs:321`) and the
nng `PipeCallback` (`engine.rs:235`). R3 forbids callbacks across the ABI, and R11 gives a
readiness descriptor instead.

**Sizes** (release, stripped, linux-amd64; the crates built in release, copies stripped with
`strip --strip-all`, then `nm -C --size-sort -S --defined-only` summed per crate prefix):
`libweida` is 10.6 MiB (aws-lc 1.8, weida 1.7, tokio 0.9, rustls 0.55, quinn 0.4), and the PyO3
wheels' libraries run from 2.0 MiB (mqtt, no TLS) to 7.0 MiB (nng). So one protocol alone is
small, and most of what a TLS-using library weighs is the stack the protocols would share.

**Two Rust static archives in one binary collide.** Both carry Rust's own symbols
(`rust_eh_personality`, the allocator shims) and, once there is shared machinery, its exports
too. Go and Swift link statically ([0046](0046-how-each-language-binds-libweida.md)), so they
cannot take two archives; the dynamic languages load libraries and can.

**Names live once per library.** A library that exports weida's machinery and every protocol's
holds each name once, and a C file of glue that includes two headers needs distinct names.
`weida_last_error_message` cannot also be mqtt's.

**What exists to compare with.** `libweida` ships today in one wheel, one npm package and so on;
Python's extras (`pkg[extra]`) and the other registries' optional dependencies are the standard
way to say "this package plus these".

## 3. The options

1. **One fat library**, `libweida` grown to hold every protocol, one package per language. Loses
   the lean default: every consumer of weida alone pays for the five other protocols and their
   TLS, compression and codec dependencies, and a protocol-only user pays for weida.
2. **Per-protocol libraries only**, `libweida` and `libweida_<p>` with no combined build. Loses
   Go and Swift, which can link one archive only (§2), and costs every dynamic process that uses
   weida and two protocols three copies of the runtime, the TLS stack and the reactor threads.
3. **Per-protocol libraries plus one full build** (`libweida_full`). Loses one more artefact per
   platform, and the shared machinery has to be prefixed so that the full build exports every
   name once (§4.2). **Chosen.**
4. **Keep PyO3 for the Python protocol packages**, as 0045 §4 allowed. Loses one binding
   technology for every language: the five packages have no CI job, PyPy and 3.14t get no wheel
   (0045), and no other language would reach the protocols at all.

## 4. The decision

### 4.1 Native libraries

All built from this workspace, one set per platform:

| Library | Contents | Exports |
| --- | --- | --- |
| `libweida` | weida only (today's `crates/weida-c`) | `weida_*` |
| `libweida_<p>` for p in mqtt, amqp, nats, nng, zmq, http | one protocol library, standalone, no weida | `weida_<p>_*` |
| `libweida_full` | weida and every protocol | `weida_*` and every `weida_<p>_*` |

A protocol's symbols are the same functions in `libweida_<p>` and in `libweida_full`, so one glue
source per protocol and language works against either. File names use underscores because rustc
derives them from the Rust lib name (`libweida_mqtt.so`, `weida_mqtt.dll`). There is no feature
combination beyond these three kinds.

### 4.2 The rules of the C layer

1. **Every exported symbol of a protocol library carries its prefix**, the machinery included:
   `weida_mqtt_last_error_message`, `weida_mqtt_poll`, `weida_mqtt_strerror`,
   `weida_mqtt_version`, `WEIDA_MQTT_E*`. `libweida`'s own names do not change.
2. **R1 to R13 of [c/README.md](../c/README.md) apply to every library unchanged**, with the
   prefix in place of `weida_`. The three synchronous callbacks become a request queue with a
   blocking bridge; `&mut self` takes become tries under the handle's lock (R3a, R5); per-socket
   timeouts stay options beside R4's per-call timeout. These are resolved once, in the shared
   core, not per protocol.
3. **The shared machinery exists once**, in `crates/weida-c-core`, and each C crate exports it
   under its prefix through one file, `src/machinery.rs`, of explicit one-line exports
   delegating to the core (cbindgen does not see macro output on a stable compiler).
4. **Statically linked languages (Go, Swift) use `libweida_full.a` only**, so they have no
   standalone protocol archives: every package is glue over the one full archive, and the
   linker's dead-code removal keeps unused protocols out of the binary. The cost is measured and
   recorded in those languages' packages; the rule holds unless the owner changes it after
   seeing the numbers.
5. **No runtime sharing between weida and a protocol yet.** Each protocol library owns its
   reactor through its context, so `libweida_full` runs one reactor per context. A shared reactor
   is a later, additive step the core keeps open.
6. **One version for everything**, the workspace version. A loader refuses a native library
   whose `<prefix>_version()` differs from its own package's, with an error naming both.
7. **Existing behaviour is the acceptance floor.** A migrated package keeps every test case of
   its existing suite; a test changes what it asserts only where the API changes on purpose, and
   that is recorded in the package's parity document. Nothing a package exposes today
   disappears silently.

### 4.3 Packages per language

Python spelled out; each language maps it to its registry:

| Package | Native library | Purpose |
| --- | --- | --- |
| `weida` | `libweida` | weida only, the lean default |
| `weida[mqtt]`, `weida[amqp]`, ..., `weida[full]` | adds `weida-native-full` and the protocol packages | weida plus the chosen protocols on one native library |
| `weida-mqtt`, `weida-amqp`, ... | `libweida_<p>` | one protocol, standalone, small |
| `weida-native-full` | `libweida_full` only, no language code | the native library the extras share |

**The loader rule** (Python, JavaScript, JVM, BEAM): a package's loader uses `libweida_full`
when the full native package is installed **at exactly the same version**, and its own bundled
library otherwise; a full package of another version is ignored, not an error. So `import weida`
and `import weida_mqtt` in a process with `weida[mqtt]` installed both use the one
`libweida_full`, and `weida.mqtt` is the protocol module re-exported under weida's namespace. Go
and Swift link statically and have no loader (§4.2 rule 4).

### 4.4 The owner's answers (2026-12-05)

1. **Go and Swift use the full archive only**, with no standalone Go or Swift protocol
   packages. Reason: two Rust static archives in one binary collide on Rust's own symbols and on
   the machinery (§2).
2. **The full native package is `weida-native-full`** (PyPI, npm),
   `net.doodleshnookie:weida-native-full` (Maven), `weida_native_full` (Hex). Reason: one name
   per registry that says what it is and that no language code lives in it.
3. **Yes to `weida` crate features** `mqtt`, `amqp`, `nats`, `nng`, `zmq`, `http` and `full`,
   re-exporting the protocol crates. [0013](0013-competitor-libraries.md) §4.2 is amended for
   optional re-exports only: a foreign library still never depends on `weida` or
   `weida-protocol`, `weida` depends on a foreign library only behind its own feature, and
   nothing changes in the protocol or in what a default build contains. `weida-zmq`,
   `weida-nng`, `weida-mqtt`, `weida-amqp`, `weida-nats` and their codecs are published to
   crates.io, which a re-export requires, as `weida-http` already is. Reason: a Rust user wants
   one dependency and one version, as the other languages now get.
4. **Interop peers in the CI come later.** Interop tests keep skipping in the CI when their
   peer is absent, and the packages that need a peer for their acceptance run it locally.
   Reason: a peer in the CI is a platform of its own and blocks nothing in the architecture.
5. **HTTP is part of the Python wave.** Reason: `weida-http` is the one protocol library already
   published, and leaving it out would leave `weida[full]` incomplete.
6. **Publishing is part of "done" per language**: each language's packages are published to its
   registry (npm for JavaScript, Maven Central and an Android AAR for the JVM, Hex for BEAM,
   module tags plus prebuilt archives for Go, a remote binary target for Swift). Each needs the
   owner's registry account and a token in the CI's secrets before its publish job can run.
   Reason: a binding nobody can install is not delivered.
7. **Platform gaps come later.** Windows for BEAM, Go and Swift and macOS and Windows for the
   JVM stay out of this effort; the language waves keep today's platforms. Reason: they are
   platform work, separable from the architecture.

### 4.5 Run policy

The director runs every wave to the end without the owner, under these rules (the owner's
answers of 2026-12-05, second round):

1. **Waves one language at a time**, in the order Python, JavaScript, JVM and Android,
   Erlang/Elixir, Go, Swift; never two language waves at once. Each wave ends with the workspace
   gate on `main`, a push, and the push pipeline green on every platform the wave touched.
2. **One release at the very end**, after the Swift wave: `0.1.0-alpha.N` as `AGENTS.md`
   "Version cycle" describes (release commit, tag, push, the tag's pipeline, then the `-dev`
   bump), publishing to every registry whose secrets exist. No release before that.
3. **Registry accounts that do not exist yet** (Maven Central, Hex, a forge token for release
   assets): every publish job is built and tested as a dry run. At the final release, a publish
   job whose secret is missing fails; the missing secrets are reported, and the owner reruns
   those jobs once the secrets exist (a rerun skips what a registry already has).
4. **Swift's `Package.swift` lives at the repository root.**
5. **A crate name already taken on crates.io is renamed** to a variant that keeps the `weida-`
   prefix (for example `weida-mqtt-client`), keeping the Rust lib name if possible. **Such a
   rename is recorded in this note, in §4.6.**
6. **Open design questions and blockers are decided by the director**, conservatively (the
   smaller change, the existing convention, the reversible option), recorded in the package's
   parity document or in this note, and the work continues. The director stops for the owner
   only for an irreversible or external action this policy does not cover.
7. **Pushes at the end of each wave** after the workspace gate. A push that changes only plans
   or docs is not waited on.

### 4.6 Renames on crates.io

None so far. WP-90 checked all nine new names on crates.io (`cargo search`, 2026-12-05) and
found them free; `weida-zmtp` is this project's own (alpha.2). A crate published under another
name than its directory's, and the reason (the name was taken), is listed here when a later run
finds one:

| Crate in the workspace | Published as | Lib name | Reason |
| --- | --- | --- | --- |

### 4.7 What changes in the notes this amends

- [0013](0013-competitor-libraries.md) §4.2: `weida` may re-export a foreign-protocol library
  behind an optional feature (§4.4 answer 3); the dependency of a foreign library on `weida`
  stays forbidden.
- [0014](0014-parallel-libraries.md) §2 and [0030](0030-which-runtimes-and-in-which-order.md)
  §3.1: the foreign-protocol Python bindings leave PyO3 and `weida-py-core` for cffi over the
  protocol libraries' C ABI, as weida's did.
- [0045](0045-the-c-abi-is-the-boundary.md) §4: the sentence that keeps `weida-py-core` for the
  foreign-protocol bindings no longer holds.
- [0046](0046-how-each-language-binds-libweida.md): there is no longer one `libweida` but the
  three kinds of §4.1, and Go and Swift link `libweida_full.a` (§4.2 rule 4).

### 4.8 What the JavaScript wave decided

Taken under the run policy (§4.5 rule 6) while WP-02 and WP-40 were built:

1. **The loader stub's expected version is a definition of the glue's build**,
   `-D<LIB>_DYN_EXPECTED_VERSION`, derived from the workspace version as the package's own
   version is; the generator writes no version into the stub. Reason: a version commit then
   touches only `Cargo.toml` and the lockfiles (`AGENTS.md`, "Version cycle"), where seven
   generated stubs carrying the version would fail `header.sh --verify` on every release commit
   that did not regenerate them ([c/implementing.md](../c/implementing.md), "Loading a library
   at run time").
2. **npm's extras are optional peer dependencies at the exact version.** `weida` lists every
   `weida-<p>` and `weida-native-full` in `peerDependencies`, pinned to its own version and
   marked optional in `peerDependenciesMeta`, and re-exports each protocol package as
   `weida/<p>`; every `weida-<p>` lists `weida-native-full` the same way. Reason: npm has no
   extras; an optional peer lets strict layouts (pnpm, Yarn PnP) resolve the package from the
   one that names it, npm 7 and later refuse a mismatched version with ERESOLVE, which is the
   guard the loader rule wants, and `weida/<p>` without its package fails at import with the
   package's name.
3. **One `crates/js/shared/` with a package contract, and the CI discovers the packages.** The
   loader, the handle, wait and error bases, the waiter, the Windows `node.exe` hook and the
   build exist once there and are copied into each package by its build and its pack, the CI
   checking that the copies are identical; every directory of `crates/js/` with a
   `package.json` is a package, which the js jobs build, test, smoke and pack and `publish-npm`
   publishes, so no CI job names a package
   ([crates/js/shared/README.md](../../crates/js/shared/README.md)). Reason: §4.2 rule 3 for
   JavaScript, one source of each shared file and no protocol package depending on `weida`
   (which would pull `libweida`); and a package added under the contract needs no job edit.
4. **One error class per JavaScript package, with Python's class name as `kind`.** `MqttError`,
   `AmqpError`, `NatsError`, `NngError`, `ZmqError` and `HttpError` extend the shared base
   (`crates/js/shared/lib/errors.js`: `code`, the R9 name, and `errno`), as `weida`'s own
   `WeidaError` does, and carry in `kind` the name of the Python package's exception class for
   the failure (`"NoResponders"`, `"ESTATE"`, `"EFSM"`). Reason: a JavaScript caller branches on
   a field, as on Node's own `SystemError.code`, where Python branches on `except`; one name per
   failure in both languages keeps their parity documents one vocabulary.
5. **Each JavaScript addon runs its own waiter thread**, also when several addons open the one
   `libweida_full`: a process with `weida` and a protocol package runs one waiter per package
   and runtime environment. Reason: a waiter polls with its own library's `<prefix>_poll` and
   reports through its own package's thread-safe function, and the addons share no symbol
   (every name of the shared C sources is hidden), so one waiter for all would need a channel
   between addons. The cost is one OS thread, a pipe and a thread-safe function per package,
   started at its first wait, about 32 to 64 KiB resident on darwin-arm64
   ([libraries/weida-js.md](../libraries/weida-js.md) §4).

### 4.9 What the JVM wave decided

Taken under the run policy (§4.5 rule 6) while WP-50 was built:

1. **`weida-jvm-core` is a package of its own, the Java infrastructure every JVM package
   depends on.** `crates/jvm/weida-jvm-core` (Java package `net.doodleshnookie.weida.core`) holds
   the handle with its leases and its phantom-reference reaper, the waits and the waiter thread,
   the exception base `NativeException`, the loader with its native cache, PEM and the argument
   checks, and no natives; `weida-jvm` and every `weida-<p>-jvm` depend on it at their own
   version. Reason: a protocol package must not depend on `weida-jvm`, which would pull
   `libweida` (§4.2 rule 3); and the JavaScript wave's copies of the shared sources in every
   package (§4.8 item 3) do not carry over to Java, where a class path holds one class per name:
   copies of the same classes in several jars load from whichever jar comes first, and the one
   `NativeException` base that lets one `catch` handle weida and every protocol package needs one
   class. The name is [0019](0019-jvm-binding.md)'s; the package is not 0019's Rust crate and jar
   pair, which [0046](0046-how-each-language-binds-libweida.md) superseded.
2. **One `crates/jvm/shared/` with a package contract, the CI discovering the packages, and no
   build tool.** The JNI C helpers, the build, test, Android and Maven scripts and the test
   helpers exist once there and are never published: each package's build compiles the C helpers
   into its JNI library, and its tests compile the test helpers. Every directory of `crates/jvm/`
   with a `package.properties` is a package, which the jvm jobs build, test, smoke and hand on,
   `android-libweida` builds for Android and `publish-maven` publishes, so no CI job names a
   package ([crates/jvm/shared/README.md](../../crates/jvm/shared/README.md)). The CI builds with
   `javac`, `jar` and `cc` only and writes each POM from `package.properties`; there is no Gradle
   or Maven build ([0019](0019-jvm-binding.md) §4.5's Gradle build is not done). Reason: §4.8
   item 3 for the JVM; and the CI images have no build tool, where those three and a POM written
   by the publish job are all the packages need.
3. **The natives are inside the jars, extracted into a versioned, hash-checked cache.** A jar
   carries its natives as `native/<platform>/<file>`, each with its `.sha256`; the loader
   extracts one at first use into `<cache>/<version>/<platform>/<first 16 hex digits of its
   sha256>/<file>`, writing it under a temporary name in its directory, checking the hash and
   renaming it into place, and takes a file already there as it is. `<cache>` is the system
   property `weida.native.cache`, else the user's cache directory, else a fresh directory under
   `java.io.tmpdir` that only its process uses and that is removed at exit; on Android nothing is
   extracted, and the JNI library opens its C library by file name from the APK
   ([libraries/weida-jvm.md](../libraries/weida-jvm.md) §6). Reason: a jar is then a usable
   dependency on its own, as a wheel or an npm package with its prebuilds is; the version and the
   hash in the path keep two versions apart, and the rename lets two processes extract at once
   with neither reading a half-written file. **The permissions:** whatever the umask, the loader
   takes write permission from everyone but the owner on each directory it makes and from
   everyone on each file it writes, and leaves read and search as the umask made them. Reason: no
   other user may put a library where the loader looks, and the libraries are no secret. Taking
   read access from others too was the alternative, and the platforms forbid it: Android API 24
   has no `java.nio.file`, and `java.io.File` takes a permission from others only by taking it
   from the owner too for a moment, which a directory on the virtiofs share of the linux-arm64
   containers does not survive (without its read permission it cannot even be stat'ed, so no
   further permission can be set).
4. **The handle-kind tables are generated.** A JNI library's `drop` and `fd` natives switch on a
   kind number that its Java and its C side both take from one list, `src/main/kinds.txt`, through
   `crates/jvm/shared/tools/Kinds.java` at build time, never committed. The generator checks each
   type's `_drop` against the library's header and gives the type its readiness entry from its
   `_fd`, else its `_recv_fd` (libweida_nng's sockets and contexts), else its `_events_fd`
   (libweida_amqp's links and sessions), so a type the header lacks does not build. Reason: the
   kinds `weida-jvm` numbered by hand twice, in `Native.java` and in `weida_jni.c`, could drift
   apart with nothing to notice; a generated table cannot, and needs no `--verify` step to stay
   honest.
5. **Android gets AARs as components of their own, and `weida-native-full` is an optional
   dependency.** Per package Maven Central gets `net.doodleshnookie:<name>` (the jar: classes for
   Java 17, the natives of linux-amd64 and linux-arm64) and `net.doodleshnookie:<name>-android`
   (an AAR: classes compiled at language level 8 against API 24, `jni/<abi>/` for the four ABIs,
   consumer R8 rules), not one artifact with an Android classifier. Every package depends on
   `weida-jvm-core` (an AAR on `weida-jvm-core-android`) and names `weida-native-full` (an AAR
   `weida-native-full-android`) as an **optional** dependency at its own version, which Maven and
   Gradle do not pull in. Reason: a classifier shares its jar's POM, where a component of its own
   is resolved with its own POM and dependencies, and neither variant carries what the other's
   platform cannot use (the jar's Linux natives and Java 17 classes, the AAR's ABIs); and Maven
   has no extras, so an optional dependency is how a POM names the full native package without
   bringing it: a protocol-only application stays small, and one that wants the one
   `libweida_full` adds `weida-native-full` itself at the same version, which the loader rule
   needs (§4.3).
6. **`close()` never waits; a protocol's goodbye has its own method.** In every JVM package
   `close()`, the `AutoCloseable` method that try-with-resources calls, never waits on the
   network. It releases the handle at once; a ZeroMQ socket's `close()` is `zmq_close` itself,
   which ends a call waiting on the socket with `ENOTSOCK`, as libzmq does, and releases the
   handle once nothing waits on it any more, so one call returns the socket's slot with no
   second method ([libraries/zmq-jvm.md](../libraries/zmq-jvm.md) §8). The protocol's orderly
   end is a method of its own, with its future and blocking twin where it waits: MQTT's
   `disconnectAsync`, the HTTP server's and weida's runtime's `shutdownAsync`, NNG's
   `closeSocket()` (`nng_close`, which does not wait), and AMQP's and NATS's `closeAsync()` with
   `close(timeout, unit)`, which keep the name the protocol gives its goodbye. Reason:
   try-with-resources must not block on a peer; Python's `close()` is the goodbye and its
   `drop()` the release, and JavaScript's `drop()` is the same split as Java's `close()`.
7. **One exception class per JVM package, with Python's class name as `kind()`.**
   `MqttException`, `AmqpException`, `NatsException`, `NngException`, `ZmqException` and
   `HttpException` extend `weida-jvm-core`'s `NativeException` (a `RuntimeException` with
   `errno()`), as `weida-jvm`'s `WeidaException` does, and carry `code()`, an enum of the
   library's R9 codes and the ABI's, `kind()`, the name of the Python package's exception class
   for the failure (`"NotAuthorized"`, `"NoResponders"`, `"ESTATE"`, `"EFSM"`, `"LinkStolen"`),
   and the fields of the thread-local record. Reason: §4.8 item 4 for Java: a caller branches on
   a field, as on `WeidaException.code()`, where Python catches a class; one name per failure in
   Python, JavaScript and Java keeps the parity documents one vocabulary; and the shared base
   lets one `catch` handle weida and every protocol package.
8. **A receive that gives up loses nothing.** A wait's attempt runs on the waiter thread, so a
   cancel, a timeout, a close or an interrupt can end the wait in the instant the attempt took
   its result. That result goes to the attempt's `Wait.Attempt.unclaimed(result, error)`
   (`weida-jvm-core`), which closes a handle by default and which every receive overrides to keep
   what it took for the next receive: a delivery, a message, a chunk, an exchange, an event, an
   AMQP outcome for the next `settled`. No descriptor turns readable for an item kept so, so the
   core then runs every other wait of that handle again, and a receive already waiting gets it.
   Reason: a try that gives up leaves the library's take in flight (R3a), and an item the take
   produced in that instant would otherwise be dropped with nobody to read it. Python keeps such
   an item in a buffer; a JavaScript try returns its item to the same synchronous call, so there
   is no such instant ([libraries/mqtt-js.md](../libraries/mqtt-js.md)).
9. **Each JVM package runs its own waiter thread**, `<name>-waiter`, also when several open the
   one `libweida_full`. Reason: as §4.8 item 5, each waiter polls with its own library's
   `<prefix>_poll`, and every name of the shared C sources is hidden, so the JNI libraries share
   no symbol; the cost is one daemon thread and one pipe per package, started at its first wait
   ([libraries/weida-jvm.md](../libraries/weida-jvm.md) §4). `weida-zmq-jvm` adds one more daemon
   thread, `weida-zmq-retry`, started at its first use, for the retry of a plain call on a held
   socket (B-402 in [BACKLOG.md](../BACKLOG.md)).

### 4.10 What the BEAM wave decided

Taken under the run policy (§4.5 rule 6) while WP-60 was built:

1. **NIFs in C over the loader stubs, the library chosen by the loader rule in Erlang.** Every
   OTP application with natives is a NIF in C that links no weida library and includes its
   library's stub `<library>_dyn.h`. Its module's `on_load` asks `weida_core_loader:paths/3` for
   the NIF and the C library (`libweida_full` of `weida_native_full` when that application is in
   the code path at exactly the application's version, else the application's own
   `priv/<platform>/lib<library>`) and passes the library's path as the `load_info` of
   `erlang:load_nif/2`; the NIF's load callback opens it through the stub, and a refusal (a
   library of another version) is `on_load`'s failure `{error, {weida_library, Message}}`, logged
   whole ([crates/beam/shared/README.md](../../crates/beam/shared/README.md), "The loader rule").
   Each application is a rebar3 project of its own with a `_checkouts/` link to `weida_core`,
   not an umbrella, and its version is computed when it compiles, never committed. Reason: §4.3's
   loader rule for the BEAM, where a NIF can only be told where its library is through
   `load_info`; an umbrella would put every application into every test run, so weida's tests
   would open `weida_native_full`'s library instead of their own; and a committed version would
   make every release commit touch the BEAM applications (§4.8 item 1).
2. **`weida_core` is the one shared Erlang library, an application of its own.**
   `crates/beam/weida_core` (pure Erlang, no natives) holds the wait loop (`wait/4`, `take/4`,
   `op/4`), the give-back of a result a process took but cannot hand on (`give_back/3` over the
   NIF's `keep/2`), the delivery of a handle's results as messages (`deliver/5`, `stop/1`), the
   request queues a guard process serves to the answering process (`serve/6`, with `cause/2`
   reading the exit reason it noted), the client TLS terms (`weida_core_tls`) and the loader
   (`weida_core_loader`); every application requires it at its own version. Reason: as §4.9
   item 1, a protocol application must not depend on `weida`, which would pull `libweida`
   (§4.2 rule 3), and a node holds one module per name, so the JavaScript wave's copies in every
   package (§4.8 item 3) would collide as Java classes do.
3. **One C side every NIF compiles in, and an application contract the CI discovers.**
   `crates/beam/shared/c_src/` holds the NIF's load callback and error term (`shared.c`), the
   handle resource with waiting, results kept for the next take and attachments (`waiting.c`:
   `select/3`, `keep/2`, `attach/2`), and the client TLS builder over the core's
   `<lib>_tls_client_*` (`tls.c`); each NIF's build compiles them in, every name hidden, so two
   NIFs in one process never bind to each other's symbols. The kind tables are generated from
   each application's `c_src/kinds.txt` by `tools/kinds.escript` under the rule of
   `Kinds.java` (§4.9 item 4). Every directory of `crates/beam/` with a `src/<app>.app.src` is an
   application, which the beam jobs build, test, smoke, package and combine and `publish-hex`
   publishes, so no CI job names one. Reason: §4.2 rule 3 and §4.8 item 3 for the BEAM.
4. **Every waiting function takes a trailing timeout and waits in `receive`; no waiter thread.**
   A waiting function takes the timeout last, in milliseconds or `infinity`, and 0 tries once;
   every C call passes `timeout_ms = 0`, and on `again` the process waits in `receive` while
   `enif_select` watches a duplicate of the handle's descriptor in the VM's own poller, a FIFO
   of waiters per handle ([libraries/weida-beam.md](../libraries/weida-beam.md) §4). No NIF call
   blocks a scheduler; the one dirty call is `weida_zmq`'s `split/2`, whose C function blocks
   while an op holds the socket, made only when none of the package's own does. Where the
   library has a deadline of its own (a NATS request's window, libzmq's `ZMQ_RCVTIMEO`), it and
   the caller's timeout stay apart by code. Reason: a waiting process is the BEAM's future, so
   one surface serves what Python splits into asyncio and `sync`; and the VM's poller already
   watches descriptors, so the waiter thread each JavaScript and JVM package runs (§4.8 item 5,
   §4.9 item 9) has no counterpart.
5. **Streams by call and as messages, and a receive that gives up loses nothing.** A stream is
   read by a call that returns `eof` at its end (as `file:read/2`) and, as Python's `async for`,
   by a `*_deliver(Handle, Pid)` that sends each result to a process until its end or the
   matching stop. A receive that times out, or whose process is killed, leaves its take in the
   library for the next one, and a result taken in the instant a wait timed out or a delivery
   stopped goes back to its handle (`keep/2`), which the next take returns first: `keep/2` wakes
   every take waiting on the handle, and a take's `select/3` answers `ready` while a result is
   kept, both under the handle's mutex, so the lost wakeup `weida-jvm-core`'s `Wait` had cannot
   happen. Reason: as §4.9 item 8, a try that gives up leaves the library's take in flight
   (R3a); and a mailbox is the BEAM's stream.
6. **The library's callbacks are messages to a process.** MQTT's authenticator, NATS's signers
   and NNG's pipe events are processes given by pid or registered name: a guard process
   (`weida_core:serve/6`) takes each request from the library's queue and sends it as a message,
   the answer comes from any process, and an answering process that exits refuses what it held
   and every later request, its exit reason the failure's `cause` (Python's `__cause__`). The
   queue is an attachment of the handle it serves (MQTT's connect op and then its client, NATS's
   connect op, NNG's socket), so it ends with that handle. Reason: a callback inside the NIF's
   wait would run on a scheduler; a message lets the answer come from a process that blocks or
   delegates.
7. **One error map per failure, `kind` the Python class name.** A failure of a protocol
   application is `{error, #{kind, code, message, ...}}`: `kind` the name of the Python
   package's exception class as an atom, `code` the R9 code as a snake_case atom, `message` the
   library's text, and the thread-local record's fields where they apply, read in the NIF call
   that failed; a term of the wrong shape raises `badarg` before C is called. `weida` keeps the
   map of [0046](0046-how-each-language-binds-libweida.md)'s binding, with `code` and no `kind`,
   and `{error, timeout}`. Reason: §4.8 item 4 and §4.9 item 7 for Erlang, where a caller
   matches on `#{kind := 'NoResponders'}` as Python catches `NoResponders`.
8. **`drop/1` is the release, the collector the fallback, and a protocol's goodbye a function of
   its own.** `drop/1` releases a handle of any kind at once and ends its waits with `closed`; a
   handle no live code refers to is collected and dropped, a socket closed and what it has not
   sent gone, so a caller holds a handle while it needs it
   ([crates/beam/shared/README.md](../../crates/beam/shared/README.md), "Handles and the garbage
   collector"). The orderly end is a function of the protocol's name (`client_disconnect`,
   `connection_close`, `server_close`, NNG's `socket_close/1`), and ZeroMQ's `close/1` is
   `zmq_close`. A wait of an operation holds its connection until it ends (R3b), as Python's
   does; the JavaScript and JVM packages end it with the connection's drop (B-403 in
   [BACKLOG.md](../BACKLOG.md)). Reason: as §4.9 item 6, releasing must not wait on a peer; and
   Erlang's liveness is exact, so the collector's contract is said once, as the JVM's
   phantom-reference reaper and the npm packages' finalizers say theirs.
9. **Hex through `weida_hex`, a tool of the repository's own over hex_core.** `publish-hex`
   builds, checks and publishes every application as one Hex package of its name with
   `crates/beam/shared/hex/` (`weida_hex`, over hex_core, Hex's own library), in the check order
   (`weida_core`, `weida_native_full`, the protocol applications, `weida`); each requires its
   weida dependencies at exactly its own version, `weida_native_full` optional; licenses
   `["MIT", "Apache-2.0"]`, the SPDX identifiers of the workspace's `MIT OR Apache-2.0`; and a
   manual run is the dry run. Reason: rebar3_hex takes a package's dependencies from its lock,
   where a checkout dependency is refused and none can be optional, so it can express neither
   `weida_native_full` as optional, which the loader rule needs, nor a package whose
   dependencies are not on Hex yet, which every dry run before the first release is.
10. **The natives are prebuilt in `priv/<platform>/`, for linux-amd64 and linux-arm64 only.**
    A package carries each platform's NIF and C library as the beam jobs built them, and its
    `c_src/build.sh` is the check that `priv/<platform>/` is there, so an installed package needs
    no Rust and no C compiler. No job builds darwin-arm64 natives (macOS runs by hand), so no
    package carries them, and Windows has no BEAM job (§4.4 answer 7). Reason: Hex has no
    platform-specific packages, so one package carries every platform; and the platforms are the
    ones the wave's jobs cover. The cost is size against hex.pm's 16 MiB per package:
    `weida_native_full`, two `libweida_full`, is 14.13 MiB
    ([crates/beam/shared/README.md](../../crates/beam/shared/README.md), "Publishing").

### 4.11 What the Go wave decided

Taken under the run policy (§4.5 rule 6) while WP-70 was built:

1. **One module, one package per library, every package linking `libweida_full.a`.** The module
   `git.doodleshnookie.net/tuco86/weida/crates/go/weida` holds the root package `weida` and the
   packages `mqtt`, `amqp`, `nats`, `nng`, `zmq` and `http`; each package's cgo preamble names
   `-lweida_full` and the platform's system libraries, and the linker takes each member of the
   archive once however many of the packages a binary imports (`cmd/weida-combination` imports
   all seven, and the CI checks it defines `weida_version` once). §4.2 rule 4 was kept after
   measuring what it costs: a binary of weida alone (`cmd/weida-smoke`, stripped) grows by
   0.21 MiB with `libweida_full.a` in place of `libweida.a` on linux-amd64, 0.19 MiB on
   linux-arm64 and 0.28 MiB on darwin-arm64, 1.4 to 1.8 %
   ([libraries/weida-go.md](../libraries/weida-go.md) §5). Reason: two Rust archives in one
   binary collide (§4.2 rule 4), and the owner's answer 1 (§4.4) leaves Go no standalone
   protocol package, so every package is glue over the one archive and they share one module,
   one module tag and one set of release archives; the alternative, weida on `libweida.a` and a
   build tag switching it to the full archive, which every protocol package would require,
   would save a program of weida alone about 0.2 MiB.
2. **The headers and their generated wrappers are inside the module.** `include/` holds a copy
   of `weida.h` and of every `weida_<p>.h`, the `go_<name>` wrappers generated from each
   (`weida_go.h`, `weida_<p>_go.h`: each calls its C function with `timeout_ms = 0`, then copies
   the thread-local record of a failure in the same cgo call, every out-value read in a
   statement after the call) and the hand-written `weida_go_core.h`. `go run ./internal/gen`
   writes them from the C crates' headers, and `go run ./internal/gen -verify`, which the CI
   runs, fails on a stale, missing or stray file. Reason: a fetched module sees only its own
   tree, so headers outside it, as `../../weida-c/include` was before the wave, would not
   build; a goroutine may move to another OS thread between two cgo calls, so the record is read
   in the call that failed; and gcc on x86-64 evaluates an argument list in an order of its own
   (the JavaScript wave's finding).
3. **`internal/` is the one shared layer.** `crates/go/weida/internal` holds what the root and
   every protocol package use, with its `README.md` as the package contract and the survey of
   every protocol header's shapes: the handle (a read lock for each C call, the write lock for
   `Close` and a consuming call, `runtime.AddCleanup` releasing a handle never closed, `Attach`,
   `GiveBack`); the waits (`Library.Wait`, `Try`, `Take`: on `EAGAIN` a park in Go's netpoller on
   a duplicate of the handle's descriptor, one per waiting goroutine, and after the context ends
   one last attempt, whose result is returned when it succeeded); the request queues
   (`Queue.Serve`, an `iter.Seq2` of requests the caller answers, `Fail` recording a refusal's
   cause and `Cause` reading it back); `Library.Access` for a plain call that answers `EAGAIN`
   while an op of the package holds the handle (`Handle.OpStarted`; zmq's sockets and amqp's
   links, B-402 in [BACKLOG.md](../BACKLOG.md)); the client TLS terms with the PEM helpers; the
   values crossing cgo; and `testkit` for the tests. Reason: §4.2 rule 3 for Go, one source of
   each shared piece, built before the fan-out so that no protocol package wrote its own; a Go
   `internal/` package is importable only inside its module, so none of it becomes public API,
   and no protocol package imports the root package for it.
4. **One surface: every waiting method takes a `context.Context` first and blocks its
   goroutine.** No C call blocks; a wait parks in the netpoller, and no package runs a waiter
   thread. When the context ends the method attempts once more and returns that attempt's result
   when it succeeded, the context's error otherwise, and drops its op, so a receive that gives up
   loses nothing: its take stays in flight in the library for the next one. Where the library
   has a deadline of its own (a NATS request's window, libzmq's `ZMQ_RCVTIMEO`), it stays an
   argument or an option beside the caller's context. Reason: a blocked goroutine is Go's
   future, so one surface serves what Python splits into asyncio and `sync`; the netpoller
   already watches descriptors, so the waiter thread of each JavaScript and JVM package (§4.8
   item 5, §4.9 item 9) has no counterpart; and the context is Go's one cancellation idiom.
5. **The library's callbacks are iterators of requests the caller answers.** MQTT's
   authenticator, NATS's signers and NNG's pipe-event gate are a queue the caller ranges over
   (`Requests(ctx)`, `Serve(ctx)`) in a goroutine of its own and passes to the connect or the
   socket, so the queue is served while the operation that needs it waits; a request is answered
   in the loop body or from another goroutine. A loop that breaks or returns holding an
   unanswered request, panics, or whose context ends closes the queue, which refuses that request
   and every later one, and the failure's `Cause` says why (`ErrAuthenticatorStopped`,
   `ErrSignerPanicked`, the context's cause). Reason: a callback inside a wait would run on the
   waiting goroutine; an iterator lets the answer come from a goroutine that blocks or
   delegates, as BEAM's process does (§4.10 item 6), and a queue whose answering side is gone
   must refuse rather than admit.
6. **One `*Error` per package, `Kind` the Python class name.** A protocol package's failure is
   an `*Error` with `Code` (the library's R9 code), `Kind` (the name of the Python package's
   exception class for the failure), the library's message and the thread-local record's fields;
   `errors.Is` matches it against one sentinel per code (`ErrClosed`, `ErrInval`, ...) and against
   its `Kind`, so `errors.Is(err, http.KindReset)` is Python's `except Reset`. The root package
   keeps [0046](0046-how-each-language-binds-libweida.md)'s `*Error` with its R9 code and the
   sentinels. A caller's own wait giving up is not an `*Error`: the method returns the context's
   error (`context.Canceled`, `context.DeadlineExceeded`) where Python raises `Timeout`. Reason:
   §4.8 item 4 and §4.9 item 7 for Go, where errors are values matched with `errors.Is`; and
   every Go API returns the context's own error when the context ends.
7. **Options are structs whose zero value is the default.** Python's keyword arguments are the
   fields of a struct (`ConnectOptions`, `SocketOptions`, `ClientOptions`, ...; ZeroMQ's socket
   options are a map keyed by libzmq's names, as its option table is) whose zero value is the
   library's default; a pointer or a negative value says what zero cannot where 0 is a value of
   its own (`KeepAlive`, `RecvMaxSize`, an idle timeout), and `Validate()` and every constructor
   build the options in the library and run its own validation before anything is dialled, so a
   refusal is the library's, naming the option. Reason: a struct literal is Go's form of keyword
   arguments, and it cannot run code at construction, where Python validates; the library's
   validation keeps one judge of what is valid.
8. **`Close` releases at once and ends the waits; a protocol's goodbye is a method of its own.**
   `Close() error` on every handle type releases the handle without waiting on a peer and ends
   every wait parked on it, in any goroutine, with `ErrClosed`, a wait on an operation started on
   it included (a NATS request or lame duck notice on a closed connection); the orderly end is
   `Shutdown(ctx)` for AMQP, NATS and the HTTP server, MQTT's `Disconnect` and NNG's
   `CloseSocket` (`nng_close`), and a ZeroMQ socket's `Close` is `zmq_close`, ending a parked call
   with `ErrNotSock`. Reason: as §4.9 item 6, a deferred `Close` must not block on a peer; on
   B-403 the Go packages take the side of JavaScript and the JVM, and the item stays open for
   Python and BEAM.
9. **The archive's LLVM bitcode is stripped before it is handed on.** `build.sh`'s `go_static`
   removes `.llvmbc`, `.llvmcmd`, the LTO sections and the embedded linker options from
   `libweida_full.a` with the platform's GNU objcopy before the c-abi jobs hand it on in
   `lib-static/`; the go jobs check the module against that archive, and a release ships it.
   Reason: Go 1.27 refuses a `#cgo -L` directory inside the build (the consumer's module, the
   module cache) that holds an archive with such sections (`checkLinkerFlags`), which is where
   `weida-fetch` puts the archive; the objects of Rust's standard library carry LLVM bitcode,
   which only LTO reads, and removing it takes 2.2 MiB from each Linux archive.
10. **The release: archives as forge release assets, their checksums pinned in the module.** For
    a `v<version>` tag, `publish-go` puts `libweida_full-linux-amd64.a.gz` and
    `libweida_full-linux-arm64.a.gz` (gzip with no name or time in its header, so one archive
    gives one asset) and `SHA256SUMS.txt` on the forge release of that tag and pushes the module
    tag last. The Go module pins its release archives by the checksums in
    `internal/archive/SHA256SUMS` on a commit the publish job makes on top of the release commit,
    named only by the module tag `crates/go/weida/v<version>`: the archives are built after the
    release commit, `main` carries only the release commit and the `-dev` bump, and Go's module
    checks then verify the pin. Before uploading anything the job builds and runs a consumer with
    no Rust against the pin commit served as a module proxy; a rerun never changes what a module
    tag on the forge pins, and a manual run is the dry run. Reason: checksums kept only as a
    release asset would come from the same server as the archives, where `go.sum` (and the
    checksum database for a public module) verify the module's own content; and the archives,
    105 and 107 MB, cannot be in the module: GitHub, where the repository's public copy lives,
    takes no file over 100 MB.
11. **`go generate` runs in the consumer's module.** A consumer puts
    `//go:generate go run git.doodleshnookie.net/tuco86/weida/crates/go/weida/cmd/weida-fetch` in a
    package of its own module; `go generate` then downloads the archive of the module version its
    `go.mod` requires, checks it against the checksum that version pins before decompressing it,
    and writes it beside that package with a cgo file whose `-L` makes every program importing
    the package link it, so `go build` needs no Rust. Reason: Go never runs a `go:generate`
    directive of a dependency and keeps its module cache read-only, so the archive cannot go
    beside the module's own packages.
12. **Archives for Linux only, and a private forge repository.** No job builds
    `libweida_full.a` for macOS or Windows (§4.4 answer 7), so a release carries the two Linux
    archives and `weida-fetch` says so on another platform; macOS builds from the workspace by
    hand (`develop.sh`), and a Mach-O archive would also need its `__LLVM,__bitcode` removed, which
    GNU objcopy cannot do and Xcode's `bitcode_strip` failed to do on the archive. The repository
    `tuco86/weida` on the forge is private, the owner's decision, so the module and its archives
    need credentials: `go get` git credentials for the forge and `GOPRIVATE`, `weida-fetch` a
    token in `WEIDA_FETCH_TOKEN`. A public Go release takes a further owner decision: make the
    forge repository public, or publish the module from GitHub, which changes its path
    ([libraries/weida-go.md](../libraries/weida-go.md) §5). *Amended by
    [0050](0050-the-public-identity-is-github.md):* the module is published from GitHub as
    `github.com/tuco86/weida/crates/go/weida`, its archives on the GitHub release, fetched with no
    credentials.

### 4.12 What the Swift wave decided

Taken under the run policy (§4.5 rule 6) while WP-80 was built:

1. **Every path of the repository is printable ASCII.** The master plan's file name had an em
   dash; it now has a hyphen, and `crates/swift/weida/check.sh` fails on a tracked path with a
   byte outside printable ASCII, a `"` or a `\`. Reason: SwiftPM reads a dependency's tree with
   `git ls-tree`, which quotes such a path (`core.quotePath`), and then stops with "unexpected
   tree entry", so no consumer could resolve the package at the root; the publish-swift
   consumer test found it.
2. **The release's XCFramework is byte-reproducible, and the release commit pins it.**
   `Package.swift` names the release asset `CWeida.xcframework.zip` with its URL and checksum in
   `let release`, `nil` on every other commit; `crates/swift/weida/release.sh prepare <version>`
   builds the zip and writes both into the release commit, `release.sh dev` sets it back in the
   `-dev` bump, and the `publish-swift` job rebuilds the zip at the tag, refuses it unless its
   checksum is the pinned one, and uploads it, refusing to replace an asset with other bytes.
   Before the tag, a dry run of `publish-swift` (`run_jobs`) on the prepared tree checks that the
   CI builds the same bytes. The build makes that hold: cargo's home and Rust's source are
   remapped (`--remap-path-prefix`), the XCFramework's `Info.plist` is written in a fixed order,
   and the zip has fixed dates, modes and entry order. Reason: SwiftPM reads the URL and the
   checksum from `Package.swift` at the tag, so they are in the release commit before any CI run
   of the tag; a reproducible build lets the tag's own job produce the published bytes, where
   the alternative (a zip built once before the tag and kept in a CI state store or a draft
   release until the tag job uploads it) would keep release state outside the repository and
   write to the forge before the tag.
3. **`WEIDA_SWIFT_LOCAL=1` makes `Package.swift` take the checkout's XCFramework** at a release
   commit too; `check.sh`, `develop.sh` and the CI set it, and a consumer at a release tag gets
   the remote binary target. Reason: SwiftPM caches an evaluated manifest by its text and the
   environment, so a switch on a file's presence gave stale results, and one on the environment
   does not.
4. **One forge client for the release assets**, `crates/forge-release` (a Go module of its own,
   no dependencies), shared by `publish-go` and `publish-swift`: the release of the tag created
   when missing, an asset with the same bytes left, one with other bytes replaced only while
   nothing pins it (`-pinned` refuses it). Reason: §4.2 rule 3 for the publish jobs.
5. **The private forge repository blocks a public Swift release as it blocks Go's** (§4.11 item
   12): SwiftPM clones `https://git.doodleshnookie.net/tuco86/weida.git` and downloads the asset
   from its release, both needing credentials (git credentials and a `.netrc` entry for the
   forge). The routes are the same: make the forge repository public, or publish from the
   GitHub copy (its URL in the consumers' `Package.swift`, the asset on a GitHub release and
   `release`'s URL there). *Amended by [0050](0050-the-public-identity-is-github.md):* the second
   route, with `crates/github-release` in place of item 4's `crates/forge-release`.
6. **One package, every target linking `libweida_full.a`.** The one binary target is `CWeida`,
   an XCFramework of the static `libweida_full.a` for macOS (arm64 and x86_64), iOS devices and
   the iOS simulator, whose module map is an umbrella header over `weida.h` and every
   `weida_<p>.h`; `Weida` and the six `Weida<P>` targets all import it, and the linker takes each
   member of the archive once however many of them a program imports (`WeidaCombination` imports
   all seven, and `check.sh` checks it defines `weida_version` once). §4.2 rule 4 was kept after
   measuring what it costs on iOS, where app size is a cost the user sees: an app of weida alone,
   a Release build with Xcode's dead stripping, grows by 0.21 MiB with `libweida_full.a` in place
   of `libweida.a` on iOS devices and by 0.22 MiB on macOS, 3.4 % on both
   ([libraries/weida-swift.md](../libraries/weida-swift.md) §5). Reason: as §4.11 item 1, two
   Rust archives in one binary collide; the alternative, `Weida` over a second XCFramework of
   `libweida.a` that no program may link beside the full one, would save an app of weida alone
   about 0.21 MiB.
7. **`Package.swift` is at the repository root, and a protocol is one line in it.** Its targets'
   sources stay under `crates/swift/weida/` by `path:`; each entry of its `protocols` list
   (`"MQTT"`, ...) makes the product `Weida<P>`, its target, its test target and the
   combination's dependency, so `check.sh`, `develop.sh` and the `swift-darwin-arm64` job name no
   target. Reason: SwiftPM resolves a package from the root of a repository only (SwiftPM clones
   the whole repository, accepted by the plans); `path:` keeps the sources beside every other
   language's, and a list keeps six targets of one shape from being written out six times.
8. **`WeidaCore` is the one shared layer, at `package` access.** It holds the handle (a lock for
   each C call, `close()` ending every wait suspended on it, release with the last reference,
   `attach`, `giveBack`, the op marks), the waits (`Library.wait`, `Handle.wait`, `Handle.take`,
   `Handle.access`), the request queues, the client TLS terms over Security's types with the PEM
   helpers, and the values crossing into C, with its `README.md` as the target contract and the
   survey of every protocol header. Its API is `package`-level except `TLSClient`, `TLSIdentity`
   and `ServingStopped`, the value types a target names in its own API, which each target exposes
   under its own name (`public typealias TLS = TLSClient`); two targets' aliases of one public
   type are not ambiguous in a program that imports both. Reason: §4.2 rule 3 for Swift;
   `package` access shares code between the targets of one package without making it public, and
   `WeidaCore` is no product, so a consumer never imports it.
9. **One surface: every method that waits is `async throws`, and the task's cancellation is the
   caller's timeout.** No C call blocks: every call passes `timeout_ms = 0` and reads the
   thread's record of a failure in the same synchronous function, before a suspension could move
   the task to another thread; a call that would block suspends its task on a one-shot
   `DispatchSource` read source over a duplicate of the descriptor of its own, so tasks waiting
   on one handle neither queue behind each other nor share a source. A cancelled wait tries once
   more and returns what it finds, and throws `CancellationError` only when that finds nothing;
   its op is dropped, so a receive that gives up loses nothing. A deadline of the library stays
   an argument or an option beside it (a NATS request's `window:`, libzmq's `ZMQ_RCVTIMEO`, NNG's
   `recvTimeout`). Reason: a blocking surface would block a thread of the cooperative pool, so
   one surface serves what Python splits into asyncio and `sync`; the task's cancellation is
   Swift's one cancellation idiom, as the context is Go's (§4.11 item 4). Its cost is measured:
   `WeidaZMQ`'s `inproc://` round trip is about twice Go's ([BACKLOG.md](../BACKLOG.md) B-407).
10. **The library's callbacks are `AsyncSequence`s of requests the caller answers.** MQTT's
    authenticator, NATS's signers and NNG's pipe-event gate are `WeidaCore`'s `RequestQueue`: the
    caller loops over `requests()` in a task of its own and hands the queue to the connect or the
    socket, so it is served while the operation that needs it waits, and answers each request in
    the loop body or from another task. A loop that breaks or returns holding an unanswered
    request, throws, or whose task is cancelled closes the queue, which refuses that request and
    every later one, and the failure's `cause` says why (`ServingStopped` under the target's
    name, or the `CancellationError`). Reason: as §4.11 item 5, a callback inside a wait would
    run on the waiting task, and a queue whose answering side is gone must refuse.
11. **One error type per target, its `Kind` the Python class name.** `MQTTError`, `NATSError`,
    `AMQPError`, `NNGError`, `ZMQError` and `HTTPError` carry `code`, a struct of static members
    as Foundation's `URLError.Code` is, so a code of a newer library is a value too; `kind`, whose
    `rawValue` is the name of the Python package's exception class (`catch let failure as
    MQTTError where failure.kind == .notAuthorized` is Python's `except NotAuthorized`); and the
    record's fields. Each target's table is written with the header's constants, so one the
    library removes fails the build, and a test reads the header and holds every constant to a
    kind, so one it adds fails the integration tier. A caller's own wait giving up is Swift's
    `CancellationError`, not the target's error. Reason: §4.8 item 4, §4.9 item 7 and §4.11
    item 6 for Swift, whose errors are values of one type per domain.
12. **Options are structs whose nil is the library's default, judged where they are built.**
    Python's keywords are properties with Python's defaults, optional where Python's keyword is
    `None`, so no default needs a pointer, a sign or an inversion (§4.11 item 7); `validate()` and
    every connect, socket or constructor build them in the library and run its validation before
    anything starts, so a refusal is the library's, naming the option. Reason: a struct runs no
    code where Python validates at construction, and an initializer that throws for a value a
    property can still be set to would check nothing.
13. **`close()` releases at once and ends the waits; a protocol's goodbye is a method of its
    own.** `close()` on every handle class releases the handle without waiting on a peer and ends
    every wait suspended on it, in any task, with `.closed` (`WeidaAMQP`'s kind `.handleClosed`),
    a wait on an operation started on it included; the orderly end is `shutdown()` for NATS, AMQP
    and the HTTP server, MQTT's `disconnect`, NNG's `closeSocket()` (`nng_close`), and a ZeroMQ
    socket's `close()` is `zmq_close`, ending a parked call with `ENOTSOCK`. Reason: as §4.11
    item 8, a `defer` that closes must not wait on the network; on B-403 Swift takes the side of
    JavaScript, the JVM and Go.
14. **The direction tables are the compiler's.** NNG's socket types are final subclasses of one
    `Socket`, which calls its type's C functions through a table of them (every C handle is an
    `OpaquePointer` in Swift, so the twelve types' functions share one Swift type each); ZeroMQ's
    shapes are protocols constrained to the base class `ZMQPort` (`Receiving`, `Transmitting`,
    `Publishing`, ...), to which a socket type or a half conforms as its pattern has them. A call
    a protocol lacks does not compile. Reason: the C ABI writes each shape once per type; Swift
    writes it once, as Go embeds families over one port.
15. **The names Foundation and Network take are not reused.** Python's `Method`, `Protocol` and
    `Url` are `HTTPMethod`, `HTTPProtocol` and `HTTPURL`, and NNG's protocol is `SPProtocol`,
    since the Objective-C runtime's `Method` and `Protocol` and Foundation's `URL` are in every
    file that imports Foundation; a NATS connect is `Connection.connect`, not a module function
    beside Darwin's `connect(2)`; and a file that imports Network writes `WeidaMQTT.TLS` (each
    target's `TLS` alike), since Network's recent SDKs have a `TLS` of their own. Reason: a type
    of the same name would be ambiguous in the files that use both.
16. **The archive needs only `-liconv -lSystem -lc -lm`.** `--print native-static-libs` of
    `weida-full-c` names that list for every Apple target; `Package.swift` links iconv
    (`WeidaCore`'s `linkerSettings`; libSystem, libc and libm are linked anyway),
    `build-xcframework.sh` fails when a slice names another list, and no framework is linked for
    the archive (Security, CryptoKit and Foundation come with the Swift code that imports them).
    The c-abi jobs no longer build `libweida.a`: nothing takes it once Go and Swift link the full
    archive. Reason: a list the build checks cannot drift from the manifest unnoticed.
17. **Swift 6.2 (Xcode 26) and up, in the Swift 6 language mode**, on macOS 13 and iOS 16:
    `swift-tools-version: 6.2`, the oldest compiler that knows `SendableMetatype`. Reason:
    `WeidaCore`'s generic waits and queues name a target's `Lib` type, whose metatype crosses
    tasks with them, so `Library` refines `SendableMetatype`, which Swift 6.2 introduced.
18. **One shared test target, `WeidaTestSupport`.** A target of the package that is no product,
    which every protocol test target depends on through its `protocols` line: the tier switch and
    `until` (a wait on a condition, never a time limit), `Peer` (a Network.framework listener on
    loopback: plain, TLS from the first octet, or TLS after a prelude in the clear, relayed to a
    TLS listener of its own) and `TLSMaterial` (authorities and certificates made with the
    openssl command line, identities imported from PKCS#12 into memory, so nothing reaches a
    keychain; macOS 15). The suites that start processes or need that material are compiled for
    macOS only. Reason: §4.2 rule 3 for the tests; the reference target's scripted peer and TLS
    material were what the other targets' tests needed, as `WeidaCore` is for their sources.
19. **An op is counted with its start, and a consuming call waits for the counted ops.**
    `WeidaCore` counts an op in the same hold of the handle's lock as the attempt that starts it
    (`Handle.startOp`), so no call finds the op started and not yet counted; a call that consumes
    the handle while ops may run on it waits for the counted ops to end before each attempt
    (`Handle.accessIdle`). `WeidaZMQ` starts its sends and binds with `startOp` and splits with
    `accessIdle`. Reason: the library lets go of a socket before the op's own wait has taken its
    result, and consuming the handle ends every wait suspended on it, so a split that landed in
    that gap ended the send's wait with `.closed`, and a send whose message was delivered threw
    `ENOTSOCK` (1 in 35 full integration runs; [BACKLOG.md](../BACKLOG.md) B-409). The library
    letting go is no signal that the op's result was taken; only the Swift side knows that.
20. **A test kills a peer process without `waitUntilExit()` after a suspension.** A Foundation
    `Process` killed by a task that suspended on the cooperative pool since `run()` can miss its
    exit in `waitUntilExit()`, which then spins its run loop for good: two concurrent runs of
    `WeidaNATSTests` hung so in 1 in 80, and 8 such tasks reproduced it in every one of 5 tries
    within 2,400 stops, where a wait with no suspension since `run()`, a wait on a thread of its
    own or the `terminationHandler` never did. So the test helpers kill a peer without waiting
    (nats-server; Foundation reaps it, and a test that needs it gone awaits its connection's end)
    or await the exit status the `terminationHandler` records (pyzmq's peer, fe2o3's), and keep
    `waitUntilExit()` only right after `run()` (`TLSMaterial`, the pynng and pyzmq probes).
    Reason: a hung test ends only at the CI job's budget, and the hang sits in Foundation's
    `-[NSConcreteTask waitUntilExit]`, which the package cannot change, so its tests avoid that
    wait after a suspension (250eed6).

## 5. Follow-ups

The work packages of `plans/protocol-libraries/` (deleted when the work is done):

- WP-01: `crates/weida-c-core`, the shared machinery, and `docs/c/implementing.md`.
- WP-11 to WP-16: the C libraries of mqtt (the reference), nats, amqp, nng, zmq and http.
- WP-17: `libweida_full`. WP-30: the native CI matrix.
- WP-20 to WP-27: the Python loader, `weida-native-full` and the six protocol packages.
  WP-28 retires the PyO3 crates; WP-31 is the Python CI. WP-32 (interop peers in the CI) is
  deferred (§4.4 answer 4).
- WP-02, WP-40, WP-50, WP-60, WP-70 and WP-80: the loader stubs and the JavaScript, JVM and
  Android, BEAM, Go and Swift waves.
- WP-90: the `weida` crate features and the crates.io publication (§4.4 answer 3); renames it
  finds go in §4.6.
