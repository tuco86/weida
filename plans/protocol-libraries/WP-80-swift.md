# WP-80: Swift (macOS and iOS)

**Worker:** good for phase A and the first protocol, then one worker per protocol.
**Depends on:** the Python wave done (needs `weida-full-c`). Independent of WP-02: static linking.

## What exists (survey, `crates/swift/weida`)

- `Package.swift` (tools 6.0, macOS 13, iOS 16): `binaryTarget CWeida` at the local path
  `build/CWeida.xcframework`, target `Weida` (Swift) linking Security, CoreFoundation and iconv,
  test target `WeidaTests`; product `Weida`.
- `build-xcframework.sh`: `cargo rustc -p weida-c --crate-type staticlib` per target
  (`aarch64-apple-darwin`, `x86_64-apple-darwin`, `aarch64-apple-ios`, `aarch64-apple-ios-sim`,
  `x86_64-apple-ios`; `--macos-only` builds the first), `lipo` per platform, `xcodebuild
  -create-xcframework`, module map `module CWeida { header "weida.h"; link "weida"; export * }`.
- Swift: a final class per handle over `Handle` (NSLock, waiters), readiness through
  `DispatchSource` read sources on a duplicated descriptor, `WeidaError`; `KeyMaterial.swift`
  maps `SecKey`/`SecCertificate` through CryptoKit (decision 0047).
- Coverage: the Req/Rep slice. Tests in swift-testing; integration behind `WEIDA_INTEGRATION=1`.
- CI: `swift-darwin-arm64` on atik's host builds its own libweida; a push builds the macOS slice
  and runs the unit tier; the nightly and tags build all slices, run the integration tier and
  `xcodebuild build-for-testing` for iOS device and simulator (built, never run). Not published
  (local `binaryTarget` path; `Package.swift` not at the repository root).

## Target

One XCFramework `CWeida` built from **`libweida_full.a`** (README §2 rule 4), its module map
exposing every header; Swift targets `Weida`, `WeidaMQTT`, `WeidaNATS`, `WeidaAMQP`, `WeidaNNG`,
`WeidaZMQ`, `WeidaHTTP`, each a product, all over the one binary target. Shared Swift
infrastructure (`Handle`, the waiter, the error base) in a target `WeidaCore` whose API is
`package`-level (Swift 5.9 `package` access), so the protocol targets share it without making it
public.

## Phase A: infrastructure (one worker)

1. **Measure first, for iOS**: an app-sized test (a minimal iOS app target or a linked test
   bundle) linking `Weida` only, built against `libweida.a` and against `libweida_full.a`, with
   dead stripping as Xcode does it for release; record both sizes in
   `docs/libraries/weida-swift.md`. The default is README §2 rule 4 (the full archive only);
   report the numbers before phase B, and continue with the default unless the owner decides
   otherwise (app size is a user-visible cost on iOS).
2. `build-xcframework.sh` builds `weida-full-c` and writes the module map with every header
   (`umbrella` header including `weida.h` and each `weida_<p>.h`).
3. Split `WeidaCore` out of `Weida`; `Weida` keeps its API unchanged.
4. The linker settings (`--print native-static-libs` of `weida-full-c`) in `Package.swift`.

## Phase B: one target per protocol

For each `p`: `Sources/Weida<P>/` and `Tests/Weida<P>Tests/`, `docs/libraries/<p>-swift.md`. The
API is the Python package's in Swift idiom: `async throws` methods, `AsyncSequence` for event and
delivery streams, final classes with `close()` and `deinit`, TLS values from `SecCertificate`
and `SecKey` as `KeyMaterial.swift` already maps them for weida.

## Phase C: CI and publishing

`swift-darwin-arm64` builds the full XCFramework (macOS slice on a push, all slices on the
nightly) and tests every target; the iOS `build-for-testing` covers every scheme. Publishing is
part of the wave (README §5 answer 6): a zipped XCFramework as a release asset per tag, a remote
`binaryTarget` with its URL and `swift package compute-checksum` checksum, and a `Package.swift`
SwiftPM can resolve (at the repository root, or in a small separate repository the release job
updates; decide and record which, with the reason). Name what the owner must provide at the
start of this phase.

## Acceptance

- The measurement of step 1 is in the report and in `docs/libraries/weida-swift.md`.
- `swift test` passes for every target on macOS (unit tier on a push, integration with
  `WEIDA_INTEGRATION=1`); the iOS `build-for-testing` succeeds for device and simulator.
