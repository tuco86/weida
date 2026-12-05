# WP-50: JVM and Android

**Worker:** good for phase A and the first protocol, then one worker per protocol.
**Depends on:** WP-02, the JS wave done (its package shapes are the reference).

## What exists (survey, `crates/jvm/weida-jvm`)

- No Maven, no Gradle, no AAR; nothing published. Output: `build/weida-jvm.jar` with the native
  libraries beside it in `build/native/` (`docs/libraries/weida-jvm.md` §6).
- `src/main/c/weida_jni.c` (978 lines, one JNI function per C function, the same source for the
  JVM and the NDK); `Native.java` (all `static native` methods; the only load site,
  `Native.java:14-22`: `System.load` of `-Dweida.jni.path`, else `System.loadLibrary("weida_jni")`);
  `Handle.java` (`AutoCloseable`, leases, a `PhantomReference` reaper), `Waiter.java` (one
  `weida-waiter` daemon thread on a POSIX wake pipe), `WeidaException` with a `Code` enum.
  Handle kinds are numbered by hand in both `Native.java:25-49` and `weida_jni.c:35-60`.
- Coverage: the Req/Rep slice only, 24 handle kinds (`weida-jvm.md` §7).
- Java 17 bytecode for the JVM; the same sources compile at `-source 8 -target 8` against
  Android API 24's `android.jar` (no lambdas, `java.time`, `Cleaner`, `java.nio.file`).
- Tests: JUnit Platform Console 6.1.3, `test.sh unit|all`; Temurin 25 on linux-amd64 and arm64.
  No macOS or Windows job (the waiter is POSIX only).
- `android-libweida` (tag and nightly only) builds `jniLibs/<abi>/{libweida,libweida_jni}.so`
  for arm64-v8a, armeabi-v7a, x86_64 and x86 at API 24, consumed by no later job.

## Target

| Artifact | Contents |
| --- | --- |
| `weida-jvm-core` | the Java infrastructure only (`Handle`, `Waiter`, `Wait`, the exception base, the loader), no natives |
| `weida-jvm` | weida's API, `libweida_jni`, `libweida` per platform |
| `weida-<p>-jvm` | the protocol's API, `libweida_<p>_jni`, `libweida_<p>` per platform; depends on `weida-jvm-core` |
| `weida-native-full` | `libweida_full` per platform only |

The split into `weida-jvm-core` is what lets a protocol package share the infrastructure without
pulling `libweida`.

## Phase A: infrastructure (one worker)

1. **Run-time loading**: each JNI library includes `<p>_dyn.h` (WP-02); the Java loader resolves
   the native library (`weida-native-full` on the class path at the same version, else the
   package's own; `-Dweida.native.path` overrides for tests) and calls `Native.load(path)`. On
   Android the loader passes a library **name** (`libweida_full.so` or `libweida_<p>.so`), not a
   path: APKs keep native libraries unextracted by default (`extractNativeLibs=false`), and the
   app's linker namespace resolves the name from the APK.
2. **Natives inside the jars**, so a jar is a usable dependency: `/native/<os>-<arch>/` resources
   extracted to a versioned cache directory on first load (the usual pattern; name the cache
   location rule and its permissions in `weida-jvm.md`). Android takes the `jniLibs` instead.
3. **Generated kind tables**: the hand-numbered handle kinds in Java and C come from one list per
   library (a small generator beside WP-02's), so a protocol's tables cannot drift.
4. **Split `weida-jvm-core`** out of `weida-jvm`; keep the Android source constraints (`-source
   8`) in the core and in every protocol package.
5. The `android-libweida` job builds every library's `jniLibs` (full and per protocol, with their
   JNI libraries) and compiles every package's Java against `android.jar`.

## Phase B: one package per protocol

For each `p`: `crates/jvm/weida-<p>-jvm/` with `src/main/c/weida_<p>_jni.c`, Java in package
`net.doodleshnookie.weida.<p>`, tests (unit and `@Tag("io")`), `build.sh`, `test.sh`,
`package.sh`, and `docs/libraries/<p>-jvm.md`. The API is the Python package's in Java idiom:
`xAsync(...)` returning `CompletableFuture` plus blocking `x(..., timeout, unit)`, builders for
options, `AutoCloseable` handles, an exception per library with its `Code` enum.

## Phase C: CI and publishing

The jvm jobs build and test every package on linux-amd64 and linux-arm64 (macOS and Windows stay
out, README §5 answer 7). Publishing is part of the wave (answer 6): a `publish-maven` job beside
`publish-npm` (channel `release`) publishes every jar to Maven Central under
`net.doodleshnookie:weida-*` (signed, through the Sonatype Central Portal), and the Android
packages as AARs carrying the `jniLibs`. Name the account, namespace verification, signing key
and token the owner must provide at the start of this phase; the job's dry run on a manual run
mirrors `publish-npm.sh`.

## Acceptance

- Per package: `test.sh all` passes on both linux architectures; the Android build compiles every
  package and checks every ELF machine as `android-libweida.sh` does today, and that no JNI
  library has a `NEEDED` entry for a weida library any more (run-time loading replaces it).
- A combination test with `weida-jvm`, `weida-<p>-jvm` and `weida-native-full` on one class path
  loads `libweida_full` once.
