# crates/jvm/shared

The sources and scripts every JVM package of the workspace shares. Not a package itself; the
Java infrastructure the packages share is the package `weida-jvm-core`
(`crates/jvm/weida-jvm-core`, Java package `io.github.tuco86.weida.core`).

| File | What |
| --- | --- |
| `src/shared.h` | the headers every JNI library includes first, the declarations of `src/*.c`, and what a package's `glue.h` and glue provide |
| `src/shared.c` | `JNI_OnLoad`, the natives `drop` and `fd` over the generated kind tables, the error helpers (`check`, `settled`, `throw_code`, `throw_oom`, `throw_os`) over the package's `throw_error`, the value conversions (`string_of`, `cstring`, `utf8_of`, `utf8_array`, `free_strings`, `bytes_of`), and the byte arrays held for one call (`struct held`, `held_add`, `held_take`, `held_release`) |
| `src/waiter.c` | the natives of the core's waiter thread: a wake pipe (`wakeCreate`, `wake`, `drain`) and `poll` over the library's poll |
| `src/load.c` | the natives `load(path)` and `expectedVersion()`: the library opened through its loader stub |
| `tools/Kinds.java` | the generator of a JNI library's kind tables (below) |
| `tools.sh` | what the scripts share: the workspace version, the package list in build order, `package.properties`, the generated sources and the JNI library's compile |
| `build.sh` | the build of every package: `build/<name>.jar` with its natives inside |
| `test.sh` | a package's JUnit tests, against its jar, with `testing/` |
| `package.sh` | a package's jar alone in a fresh directory: the natives it carries and its smoke |
| `check.sh` | the CI's check of every package by the package contract below (`check.sh <default\|ci> <lib-dir> [<out-dir>]`, called by `jvm_check` of `.zeughaus-ci/build.sh`) |
| `combine.sh` | the combination: every package's jar on one class path, each package's `combination/Combination.java` |
| `android.sh` | every package for Android (`android.sh <out-dir>`, called by `.zeughaus-ci/android-libweida.sh`) |
| `maven.sh` | the Maven Central components of every package (`stage`, `sign`, `check`, `bundle`, `components`), called by `.zeughaus-ci/publish-maven.sh` (Publishing, below) |
| `consumer-rules.pro` | the R8/ProGuard rules every AAR carries |
| `develop.sh` | what a developer runs for one package: its C library with cargo, its build and its tests |
| `testing/` | test code for the packages' tests, compiled into each package's test classes by `test.sh` and never into a jar: `Waits` (the waits that report instead of killing: `within`, `join`, `until`, `EXPECTED_SECONDS`, and `WAIT`/`UNIT`, the timeout tests pass to an API's blocking forms), `StillWaiting` (the JUnit extension, registered through `META-INF/services` and JUnit's autodetection, that reports a test running past its expected time) and `TlsMaterial` (throwaway authorities and server, client and other-name certificates made with the `openssl` command line, and `CLIENT_SUBJECT`) |

The scripts are POSIX `sh`; the JVM packages build and run on Linux and macOS (README §5 answer
7 of the plans: no Windows JVM job).

## The package contract

A package is a directory `crates/jvm/<dir>/` with a `package.properties` (this directory has
none). The CI finds every one (`tools.sh`, `packages`), checks it with `check.sh` and builds it
for Android with `android.sh`. Nothing in `.zeughaus-ci/` names a package, so a package that keeps
this contract needs no job edit.

| File | Required | What the CI does with it |
| --- | --- | --- |
| `package.properties` | yes | `name`, the artifact name (Maven `artifactId`) and the jar's file name; `library`, cargo's lib name of the native library the jar carries (`weida`, `weida_<p>`, `weida_full`; none for `weida-jvm-core`); `crate`, the C crate that builds it, from the workspace root (`crates/mqtt/weida-mqtt-c`: its `include/<library>.h`, `src/<library>_dyn.c`, and its cargo name for the Android build); `java.package`, where the generated classes go and the package of the AAR's manifest; `description`, the POM's; `version.class`, optional, a class of `java.package` generated with the workspace version as `VERSION`. `maven.sh stage` refuses a package without `description` or `java.package` |
| `build.sh` | yes | run with `WEIDA_LIB_DIR` (the directory holding all eight native libraries); one line: `exec ../shared/build.sh <dir>`, which writes `build/<name>.jar` |
| `test.sh` | yes | `test.sh unit` on every push, `test.sh all` on the nightly; one line: `exec ../shared/test.sh <dir> "$@"` |
| `package.sh` | yes | the nightly; one line: `exec ../shared/package.sh <dir>` |
| `src/main/java/` | yes | the Java sources, compiled for Java 17 (`--release 17`) and, by `android.sh`, at language level 8 against Android API 24's `android.jar`: no lambdas or method references (API 24 has no `java.lang.invoke`), no `java.time`, `java.nio.file`, `java.util.Base64`, `java.lang.ref.Cleaner` or records |
| `src/main/c/` | with a JNI library | its C sources: `glue.h` (below) and the glue, one function per static native of its `Native` class |
| `src/main/kinds.txt` | with a JNI library | the C handle types the package maps, one per line without the prefix: the kind tables (below) |
| `src/main/consumer-rules.pro` | with classes its C side finds by name beyond its exception | appended to `consumer-rules.pro` in the AAR's `proguard.txt`: `-keep` of each such class's constructors |
| `src/test/java/` | if it has tests | JUnit 6 tests; those that need sockets, files or processes are `@Tag("io")` and run only in `test.sh all`. No test has a time limit (`AGENTS.md`): waits go through `testing/Waits`, a blocking API call takes `Waits.WAIT, Waits.UNIT` |
| `smoke/Smoke.java` | with a native library | run by `package.sh` in the fresh directory, with the package's jar and `weida-jvm-core`'s on the class path, `PATH` reduced to `$JAVA_HOME/bin:/usr/bin:/bin` and `WEIDA_WORKSPACE_VERSION` set: it uses the jar as a dependency would |
| `combination/Combination.java` | for a JNI library over `libweida_full` | run by `combine.sh` with every package's jar on the class path: proves the package opens weida-native-full's library and shares its one instance with weida |
| `develop.sh` | convenience | one line: `exec ../shared/develop.sh <dir> "$@"` |
| `.gitignore` | yes | `build/` |

Every package but `weida-jvm-core` compiles against `weida-jvm-core`'s jar; `build.sh` builds it
first when it is missing or older than one of its sources. The build order is `weida-jvm-core`,
`weida-native-full`, the protocol packages by name, then `weida-jvm`.

**Handing on.** Each `jvm-linux-*` job hands each package's jar on as
`$CI_OUTPUT/jars/<name>.jar`: its classes and its natives for that one platform, as
`native/<platform>/`. `publish-maven` reads them as `$CI_INPUTS/jvm-linux-<arch>/jars/<name>.jar`
and merges the `native/` trees of both into one jar per package (Publishing, below).
`android-libweida` hands on per package `$CI_OUTPUT/android/<name>/jni/<abi>/*.so` (its library
and its JNI library for arm64-v8a, armeabi-v7a, x86_64 and x86) and
`$CI_OUTPUT/android/<name>/classes.jar` (its classes at Java 8 bytecode, compiled against
`android.jar`): what its AAR is made of.

## The loader rule

A package's `Native` class extends `io.github.tuco86.weida.core.Library` and is created once,
in its static initializer, through `Library.open` (`Loader`):

1. The JNI library `lib<library>_jni`: the system property `<prefix>.jni.path` when set
   (`<prefix>` is the library with dots for underscores: `weida`, `weida.mqtt`); on Android
   `System.loadLibrary` from the APK; else the jar's own copy for this platform, extracted
   (below); else `System.loadLibrary` from `java.library.path`, failing with what to set. The
   package's `Native` makes the `System.load` call itself (`systemLoad`, `systemLoadLibrary`),
   because the caller's class loader is the one the JNI library binds to.
2. The C library the JNI library opens: `<prefix>.native.path` when set; else `libweida_full`
   when `io.github.tuco86.weida.nativefull.NativeFull` (weida-native-full) is on the
   package's class path and its `version()` is exactly the version the JNI library was built for
   (`expectedVersion()`, the compile-time `<LIBRARY>_DYN_EXPECTED_VERSION`), as its
   `libraryPath()` names it; else the package's own library: on Android its file name (the
   app's linker namespace finds it in the APK, where it stays unextracted), else the jar's copy,
   extracted, else its file name for the platform loader to find. A weida-native-full of another
   version is ignored, not an error; one that fails to name its library is not hidden.
3. `load(path)` opens it through the loader stub (`<library>_dyn.h`,
   `crates/weida-c-core/tools/dynload`), which refuses a library reporting another version than
   the JNI library's, naming both; the refusal is an `UnsatisfiedLinkError`.

Two JNI libraries that open the same path share one instance of the library (`dlopen` counts
references by path), each with its own stub table: `weida-jvm` and every protocol package with
weida-native-full on the class path call into one `libweida_full`, with one thread-local error
record. weida-native-full's `libraryPath()` extracts its library once per process and returns
the same path to every caller. `Library.libraryPath()` (weida's `Weida.libraryPath()`) says
what a package opened.

**Natives in the jar.** A jar carries its natives as `native/<platform>/<file>`
(`linux-amd64`, `linux-arm64`, `darwin-arm64`), each with `<file>.sha256`; `Natives.extract`
copies one into the cache directory on first use. The cache location rule and its permissions
are in [weida-jvm.md](../../../docs/libraries/weida-jvm.md) section 6; the tests set
`weida.native.cache` to the package's `build/cache`.

## Kind tables

A JNI library's `drop` and `fd` natives switch on a kind number the Java side passes
(`Library.drop(kind, handle)`, `Library.fd(kind, handle)`). Both sides come from one list,
`src/main/kinds.txt`, through `tools/Kinds.java`, which the build runs into
`build/generated/` (never committed): the n-th line is kind n. It writes `Kind.java` in
`java.package` (one `static final int` per type, its name the type in upper case:
`REQUESTER_CONNECT_OP`) and `kinds.c` (`kind_drop` and `kind_fd` of `shared.h`). It checks the
library's header for each type's `void <lib>_<type>_drop(<lib>_<type> *)` and gives a type its
`fd` entry where `int <lib>_<type>_fd(const <lib>_<type> *, int64_t *)` exists, else where
`int <lib>_<type>_recv_fd(...)` does (libweida_nng's sockets and contexts, whose one descriptor
is their receive's), else where `int <lib>_<type>_events_fd(...)` does (libweida_amqp's links
and sessions, whose one descriptor is their event take's; a function of that name whose first
parameter is another type, as `weida_identity_events_fd` of `weida_identity_events`, is that
type's), so a list naming a type the header lacks, or a mapping that drifts, does not build.

## A JNI library's C side

A package's `src/main/c/glue.h` includes `shared.h` first, then its library's stub header
(`<library>_dyn.h`, in place of `<library>.h`), and defines `NATIVE_PREFIX` (the JNI prefix of
its `Native` class, `Java_io_github_tuco86_weida_mqtt_Native_`), `WAITER_POLL`,
`WAITER_POLL_ITEM`, `WAITER_POLLIN`, `WAITER_EINTR` and `WAITER_EIO` to its library's poll and
codes, and `LOADER_LOAD` and `LOADER_VERSION` to its stub's `<library>_dyn_load` and
`<LIBRARY>_DYN_EXPECTED_VERSION`, with a static assertion that its library's own codes are the
shared `ABI_E*`. Its glue defines `glue_init` (caches its exception class and constructor, from
`JNI_OnLoad`) and `throw_error` (its exception of a code, with its library's thread-local record
read before any Java runs), and one function per static native, written
`NATIVE(jlong, clientConnect)(ENV, ...)`. Calls nothing of its library before `load`: every
function name is a call through the stub's table.

Handles cross as `jlong` (`PTR`, `HANDLE`). A try or op wait passes `timeout_ms = 0` and returns
its "again" value for `-EAGAIN` (`settled`). **Call the library in a statement of its own, check
its status, then read what it wrote**: `int rc = f(h, &out); return check(env, rc) ? HANDLE(out)
: 0;`. In one argument list (`g(env, f(&out), out)`) C leaves the order unspecified, and gcc on
x86-64 reads `out` before `f` wrote it (the JavaScript wave's mqtt and amqp addons failed so,
only on `js-linux-amd64`). **A `byte[]` goes into a call without a copy** through `struct held`:
`held_add` each array (null for none, at most `HELD_MAX`), `held_take` pins them all with
`GetPrimitiveArrayCritical`, the library call reads `h.data[i]` and `h.len[i]`, `held_release`
unpins them; between `held_take` and `held_release` the glue calls no JNI function at all, which
JNI forbids while a critical array is held, so it converts and throws only after the release.
Every name of `shared.h` is hidden (`visibility("hidden")`), so two JNI libraries in one process
never bind to each other's symbols.

The Java side: a handle class extends `core.Handle` (`super(Native.LIBRARY, Kind.X, ptr)`), takes
a lease with `acquire()`/`release()` (on another handle `acquire(other)`/`release(other)`), waits
through `core.Wait` (`onTry`, `onOp(Native.LIBRARY, owner, Kind.X_OP, ...)`,
`get(Native.LIBRARY, future, timeout, unit)`) and checks arguments with `core.Args`; TLS
material between Java's types and PEM is `core.Pem`. Its exception extends
`core.NativeException`. Each library runs its own waiter thread, `<name>-waiter`
(docs/libraries/weida-jvm.md section 4). An attempt reaches its result on the waiter thread, so
a cancel, a timeout or a close can end the wait in the instant the result arrived: the result then
goes to the attempt's `unclaimed(result, error)`, which closes a `Handle` by default; an attempt
that takes from a queue (a receive) overrides it to keep what it took for the next take, so a
receive that gives up loses nothing (weida-mqtt-jvm's `Events`). The core then runs the attempt
of every other wait of that handle again, on the waiter or before that wait watches its
descriptor: no descriptor turns readable for what was kept, so a take already waiting would
otherwise never see it.

## The combination

`combine.sh` (the nightly, after every package's tests) puts every package's
jar on one class path in a fresh directory and runs each package's
`combination/Combination.java` there. weida-jvm's checks weida opens weida-native-full's
`libraryPath()` and makes a round trip over an in-process bus; a protocol package's checks its
JNI library and weida's open the one `libweida_full` (both `libraryPath()`s equal
`NativeFull.libraryPath()`) and work over it at once (weida's round trip runs while the
package's own operation waits on its descriptor). Each proves the one instance the same way:
the JDK's foreign function API opens the same path and reads, on the same thread, the error
record a failing call of the package's library left there (a second instance would hold none),
and the process maps exactly one weida library besides the JNI libraries. **A new protocol
package joins by adding its own `combination/Combination.java`.**

## Publishing

`publish-maven` (`.zeughaus-ci/publish-maven.sh`, channel `release`, after `publish`) publishes
every package to Maven Central through `maven.sh` (`stage`, `sign`, `check`, `bundle`,
`components`) and `consumer-rules.pro`, both in this directory. Per package two components,
group `io.github.tuco86`, at the workspace version:

| Component | What |
| --- | --- |
| `<name>`, packaging `jar` | the jar of `jvm-linux-amd64`'s `jars/<name>.jar` with the `native/` tree of `jvm-linux-arm64`'s merged in (every other entry must be equal in both): classes for Java 17 and the natives of `linux-amd64` and `linux-arm64`. No job hands on a macOS or Windows jar (README §5 answer 7 of the plans), so on other platforms the loader takes `<prefix>.jni.path`, `<prefix>.native.path` or `java.library.path` |
| `<name>-android`, packaging `aar` | an AAR of `android-libweida`'s `android/<name>/`: `classes.jar` (Java 8 classes compiled against API 24's `android.jar`), `jni/<abi>/` (the library and the JNI library for arm64-v8a, armeabi-v7a, x86_64, x86), `AndroidManifest.xml` (package `java.package`, `minSdkVersion` 24), an empty `R.txt` and `proguard.txt`: `consumer-rules.pro`, then the package's own `src/main/consumer-rules.pro` |

The AAR is a component of its own (`-android`), not a classifier of the jar: an Android build
resolves it with its own POM and dependencies, and neither variant carries what the other's
platform cannot use (the jar's Linux natives and Java 17 classes; the AAR's ABIs).

Each component has its POM (`name`, `description` from `package.properties`, the `homepage` and
`repository` of the root `Cargo.toml` as `url` and `scm`, the licenses MIT and Apache-2.0, the
developer), a sources jar (`src/main/java` and the generated sources) and a javadoc jar, every
file with its `.asc` (gpg), `.md5` and `.sha1`. Dependencies, all at the same version: every
package but `weida-jvm-core` depends on `weida-jvm-core` (an AAR on `weida-jvm-core-android`,
type `aar`); every package with a library but `weida-native-full` has `weida-native-full`
(`weida-native-full-android`) as an **optional** dependency, which Maven and Gradle do not pull
in: an application that wants the one `libweida_full` adds weida-native-full itself, at the same
version, which the loader rule needs. The consumer rules keep what the native side and the loader
find by name: `NativeFull`'s public statics, every native method with its class's name, and the
constructors of every `NativeException` subclass.

A `v*` tag uploads one bundle of every component Central does not have yet
(`GET .../published`) to the Central Portal's publisher API as a `USER_MANAGED` deployment,
waits until Central has validated it, publishes it (`POST .../deployment/<id>`) and waits until
it is published, printing Central's warnings and errors at each state; a deployment that fails
validation is dropped (`DELETE .../deployment/<id>`) and the job fails. A rerun after a failure
skips what is there. The signing key is the secret `MAVEN_SIGNING_KEY` as `base64 -w0` of the
ASCII-armored key, since the CI hands on single-line secrets only. A manual run is the dry run:
everything but the upload, signed with a throwaway key when no signing key is given, which takes
the same base64 decoding and import as the release's key, checked (every file, the POM's fields,
signatures, checksums, natives and AAR entries), bundled and listed with what a release would
upload. The secrets and what the owner provides are in `.zeughaus-ci/publish-maven.sh`.

## Decisions

- `package.properties`, not a Maven or Gradle file: the CI builds with `javac`, `jar` and `cc`
  only (no build tool in the images), and the publish job writes each POM from it.
- The kind tables are generated at build time, not committed: a committed table would need a
  `--verify` step to stay honest, a generated one cannot drift.
- One waiter thread per library, as the JavaScript packages run one per addon: each package
  polls with its own library's poll, and its cost is one thread and one pipe, started at its
  first wait.
- The test helpers live here, not in a package: they are never packed, and a protocol package
  needs no copy of them.
