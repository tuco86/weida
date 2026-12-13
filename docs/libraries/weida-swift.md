# weida for Swift (`Package.swift`, `crates/swift/weida`, against the C ABI `libweida`) — feature parity

## 1. What a row means

The package is one Swift package, `Package.swift` at the repository root, with the module `Weida`
over the C module `CWeida`, an XCFramework of the static `libweida_full.a` that
`build-xcframework.sh` builds ([decisions/0046](../decisions/0046-how-each-language-binds-libweida.md)).
Its API mirrors the C ABI: one class per handle, one method per function with the `weida_<type>_`
prefix dropped and the rest in Swift's spelling, and `async throws` on every method that waits.
Its reference is therefore [weida-c.md](weida-c.md): every row present there is present here
unless a row below says otherwise, and every row absent there is absent here for the same
reason. This document lists what the Swift surface adds or changes. Verdicts are **present**
(with the test), **refused** (with the reason) or **absent** (with the reason); there is no
"partial".

The package's targets, as `Package.swift` declares them:

| Target | What it is | Its document |
| --- | --- | --- |
| `CWeida` | the binary target: the XCFramework of the static `libweida_full.a` (§5) | this one, §5 |
| `WeidaCore` | the infrastructure every target shares, at `package` access: handles, waiting, errors, request queues, TLS terms, values; its `README.md` is the contract a target follows, with the survey of the protocol headers | this one, §2 to §4 |
| `Weida` (product) | weida's own C ABI, `weida.h` | this one |
| `WeidaMQTT` (product) | MQTT 5, `weida_mqtt.h`; the reference target the other five copy | [mqtt-swift.md](mqtt-swift.md) |
| `WeidaNATS` (product) | Core NATS, `weida_nats.h` | [nats-swift.md](nats-swift.md) |
| `WeidaAMQP` (product) | AMQP 1.0, `weida_amqp.h` | [amqp-swift.md](amqp-swift.md) |
| `WeidaNNG` (product) | nanomsg/NNG's Scalability Protocols, `weida_nng.h` | [nng-swift.md](nng-swift.md) |
| `WeidaZMQ` (product) | ZeroMQ, `weida_zmq.h` | [zmq-swift.md](zmq-swift.md) |
| `WeidaHTTP` (product) | HTTP/1.1, HTTP/2 and HTTP/3, client and server, `weida_http.h` | [http-swift.md](http-swift.md) |
| `WeidaCombination` | the executable that imports every target and runs each one's part in-process (§5) | this one, §5 |
| `WeidaTestSupport` | no product: the test helpers every protocol test target depends on, the tier switch and `until` (a wait on a condition, never a time limit), `Peer` (a Network.framework listener on a free loopback port: plain, TLS from the first octet, or TLS after a prelude in the clear, relayed to a TLS listener of its own) and `TLSMaterial` (authorities and certificates made with the openssl command line, identities imported from PKCS#12 into memory, so nothing reaches a keychain; macOS 15 and openssl, else the suites that need it skip) | the protocol documents' test evidence |

Each protocol target is one line in `Package.swift`'s `protocols` list (`"MQTT"`), which makes
its product, its target, its test target `Weida<P>Tests` over `WeidaTestSupport` and the
combination's dependency. The sources are under `crates/swift/weida/` (`Sources/<target>/`,
`Tests/<target>Tests/`) with `build-xcframework.sh`, `check.sh` (the CI's check) and
`develop.sh` (the same on a workstation). SwiftPM at the root reads only the target directories
`Package.swift` names; a plain `swift build` there writes `.build/` at the root, and `check.sh`
builds into the cargo target directory's `swift/` instead.

The tests are swift-testing suites, one test target per target. The unit tier needs no
environment; the integration tier's suites run with `WEIDA_INTEGRATION=1`, and a suite whose
peer is absent skips, naming the command that provides it:

| Test target | Unit tier | Integration tier |
| --- | --- | --- |
| `WeidaTests` | `UnitTests.swift` (in-process transport only), `IdentityTests.swift` (key material in and out of an identity, no file or socket) | `IntegrationTests.swift` (QUIC on localhost, and identity and anchor files) |
| `WeidaCoreTests` | `CoreTests.swift` (values, handles that never reach C, TLS terms built with libweida_mqtt's and libweida_http's builders in memory) | `WaitTests.swift` (waits, takes, results given back, cancellation, accesses and request queues over a pipe) |
| `WeidaMQTTTests` | 62 (`UnitTests.swift`) | 50: `InteropTests.swift` (19, against rumqttd 0.20.0); `HardeningTests.swift` (8), `AuthTests.swift` (12) and `TLSTests.swift` (10) against scripted peers; `HeaderTests.swift` ([mqtt-swift.md](mqtt-swift.md) §8) |
| `WeidaNATSTests` | 44 (`UnitTests.swift`) | 82: `ConnectionTests.swift` (33), `CredentialsTests.swift` (15), `RefusalsTests.swift` (8) and `TLSTests.swift` (14) against a scripted server; `InteropTests.swift` (8, against nats-server); `HeaderTests.swift` (4) ([nats-swift.md](nats-swift.md) §8) |
| `WeidaAMQPTests` | 78 (`UnitTests.swift`, `ValueTests.swift`) | 71: `LinkTests.swift` (20), `WireTests.swift` (15), `WaitTests.swift` (8), `TerminiTests.swift` (4), `SASLTests.swift` (4) and `TLSTests.swift` (15) against a scripted peer; `InteropTests.swift` (3, against fe2o3-amqp); `HeaderTests.swift` ([amqp-swift.md](amqp-swift.md) §8) |
| `WeidaNNGTests` | 51 (`UnitTests.swift`) | 94: `SocketTests.swift` (20), `ContextTests.swift` (6), `LifecycleTests.swift` (12), `PipeTests.swift` (16), `RawTests.swift` (8), `RefusalTests.swift` (13) and `TLSTests.swift` (9) between sockets of the target; `InteropTests.swift` (6, against pynng); `HeaderTests.swift` (4) ([nng-swift.md](nng-swift.md) §9) |
| `WeidaZMQTests` | 36 in 60 runs (`UnitTests.swift`) | 69 in 116 runs: `MessageTests.swift` (14), `SocketTests.swift` (11), `WaitTests.swift` (11), `SplitTests.swift` (10), `MonitorTests.swift` (9) and `SecurityTests.swift` (6) between sockets of the target; `InteropTests.swift` (6 in 37 runs, against pyzmq); `HeaderTests.swift` (2); and `RoundTripCost.swift`, a measurement that runs only when asked for, the target's 106th test ([zmq-swift.md](zmq-swift.md) §8) |
| `WeidaHTTPTests` | 69 (`UnitTests.swift`) | 62: `ExchangeTests.swift` (22) and `CancelTests.swift` (11), the target's client against its own server; `TLSTests.swift` (10); `PeerTests.swift` (18) against scripted peers; `HeaderTests.swift` ([http-swift.md](http-swift.md) §9) |

Measured with Swift 6.4.2 and Xcode 27.2 on macOS 27.2 on darwin-arm64 (`develop.sh` on atik,
and the `swift-darwin-arm64` job).

## 2. Types

| C ABI | Swift (`Weida`) | Verdict |
| --- | --- | --- |
| `weida_runtime_config` | `RuntimeConfig(workerThreads: UInt32, shutdownTimeout: Duration)`, turned into a handle by `Runtime.owned`; `Runtime.owned()` takes weida's defaults, a config sets both fields | present; `aRuntimeWithNoWorkerThreadsIsARuntimeFailure` |
| `weida_runtime` | `Runtime.owned(_:)`, `.listener()`, `.requester(_: ClientTLS)`, `.shutdown() async throws` (consumes), `.close()` | present; every round-trip test |
| `weida_trust` | `Trust()`, `.addPin(_:)`, `.addAnchor(_: Data)` (PEM), `.addAnchor(_: [SecCertificate])` (their PEM goes to `addAnchor(_: Data)`; none is `.inval`), `.addAnchor(file: URL)`, each returning the trust | present; `aMalformedPinIsAnInvalidFingerprint`, `aWrongPinIsUntrustedAndCarriesTheFingerprint`, `anAnchorAcceptsTheDialledNameAndRefusesAnother`, `identityAndAnchorFilesReadBack`, `argumentErrors` |
| `weida_identity` | `Identity.generate()`, `.generate(for: [String])`, `Identity(pemCertificate:pemKey:)` (`Data`), `Identity(pemFile:)`, `Identity(pemCertificateFile:keyFile:)` (file `URL`s; nothing is read until first use: a missing file is `.tls` there), `Identity(certificates: [SecCertificate], privateKey: SecKey)`, `.fingerprint` (a throwing property), `.certificatePEM()` and `.toPEM()` (`Data`; `toPEM` holds the key and the caller wipes it with `resetBytes(in:)`), `.certificates() -> [SecCertificate]` | present; `toPEMReadsBackWithTheSameFingerprint`, `certificatesAreTheIdentitysKey`, `aSecKeyAndSecCertificatesMakeTheSameIdentity`, `anRSAKeyGoesToLibweidaAsPKCS8`, `identityAndAnchorFilesReadBack` |
| `weida_client_tls`, `weida_server_tls` | `ClientTLS(trust:)`, `.setIdentity(_:)`, `ServerTLS(identity:)`, `.requireClient(_: Trust)`, `.requireAnyKey()`; the argument is copied, the last call wins, an empty trust fails the bind with `.tls` | present; `aPinnedClientKeyIsAcceptedAndTheServerSeesItsKeyAndChain`, `anAnonymousOrUnknownClientIsRefusedWithTLSAndNothingReachesTheServer`, `aBindingThatRequiresClientsFromAnEmptyTrustDoesNotBind`, `anyKeyExposesTheFingerprintAndTheChain` |
| `weida_pem` | not exposed: `certificatePEM` and `toPEM` copy it into a `Data` and drop it, which wipes it | refused: a Swift caller needs the bytes, not a handle |
| `weida_transfer_meta` | `TransferMeta(contentType: String? = nil)`, a value turned into a handle per call | present; `aStreamedRoundTripCarriesTheBodyAndTheContentType` |
| `weida_listener` | `Listener.bindQUIC(_:tls:) async throws -> Binding`, `.bindInproc(_:)`, `.replier(_:)` | present |
| `weida_binding`, `weida_local_binding` | `Binding.localAddr`, `LocalBinding.bus`, each a `String`, `""` once closed | present |
| `weida_requester` | `Requester.connect(_:) async throws`, `.request(_: Data) async throws -> IncomingTransfer` | present; `aStreamedRoundTripCarriesTheBodyAndTheContentType` |
| `weida_replier` | `Replier.path`, `.accept() async throws -> IncomingRequest` | present; `twoTasksAcceptingOnOneReplierBothGetARequest` |
| `weida_incoming_request` | `IncomingRequest.meta()`, `.takeBody()`, `.reply(_: TransferMeta) async throws -> OutgoingTransfer` (consumes) | present; `aSecondReplyIsClosed` |
| `weida_incoming_transfer` | `IncomingTransfer.meta()`, `.read(upTo:) async throws -> Data` (empty at the end; a count of 0 is `.inval`), `.collect(maxBytes:) async throws -> Message` (consumes) | present; `readsOf3BytesReassembleTheBody`, `aCollectOverItsCeilingIsLimitExceeded`, `aReplyDroppedUnfinishedReadsAsCanceled` |
| `weida_outgoing_transfer` | `OutgoingTransfer.write(_:) async throws -> Int` (one try's worth), `.writeAll(_:) async throws` (the Swift loop R3c leaves to the caller), `.finish() throws -> Delivery` (consumes) | present |
| `weida_delivery` | `Delivery.delivered() async throws` (consumes) | present |
| `weida_incoming_meta` | `IncomingMeta`, a struct copied out at once: `endpoint`, `contentType`, `topic`, `peerFingerprint` as `String?`, `contentLen`, `sequence` as `UInt64?`, nil when absent; `peerChainDER: [Data]?`, the certificates the peer presented, leaf first, and `peerChain() throws -> [SecCertificate]?`, which parses them on each call (`.tls` when one does not parse, so copying the metadata never fails over a certificate) | present; `aPinnedClientKeyIsAcceptedAndTheServerSeesItsKeyAndChain`, `anyKeyExposesTheFingerprintAndTheChain`, `anAnchorAcceptsTheDialledNameAndRefusesAnother` |
| `weida_msg` | `Message(payload: Data, meta: IncomingMeta)`, copied out at once and the C message dropped in the same call | present |
| the ops (`*_op`) | not exposed: a waiting method starts its op, waits, and drops it with `defer`, which cancels it only when it did not finish | refused: an op is the C caller's way to wait, not a value a Swift caller needs |
| the `_fd` functions, `weida_poll` | not exposed: the package hands the descriptor to a `DispatchSource` (§4) | refused: a task waits by suspending, not on a descriptor |
| `weida_version`, `weida_strerror` | `Weida.version`, `WeidaError.Code.description` | present; `everyCodeIsTheHeadersCode` |

The conversions to Security's types follow
[0047](../decisions/0047-key-material-in-the-language-packages.md). A certificate is a
`SecCertificate`. A private key is a `SecKey` exported with `SecKeyCopyExternalRepresentation`:
an EC key on P-256, P-384 or P-521 becomes PKCS#8 through CryptoKit, an RSA key's PKCS#1 is
wrapped into PKCS#8 by the package. A key that cannot be exported, such as one in the Secure
Enclave, is case 2 of the decision: it needs a signer handle, which weida does not have yet, so
the initializer throws `.inval` naming it.

Every handle class has `close()`, which releases its handle at once; one never closed is released
when its last reference goes. A call holds the handle's lock for its C call only; `close()` and
the consuming methods take the lock too, so no call starts after the C drop returned (R5), and a
closed or consumed object answers every call with `.closed` without calling C. Closing a handle
ends the waits suspended on it, in any task, with `.closed`. The handle is WeidaCore's `Handle`,
shared by every target of the package. Present;
`closingAReplierEndsAPendingAcceptWithClosed`, `aCallOnAClosedHandleIsClosed`.

## 3. Errors

`WeidaError` with `code` (a `WeidaError.Code`, one case per positive R9 code: the 24 variants
`runtime` .. `transport`, then `again`, `intr`, `inval`, `closed` and `panic`), `message` (the
`Display` text, or the code's description), and the thread-local record as `lossCause`
(`WeidaError.LossCause?`), `fingerprint` (`String?`), `max` (`Int64?`) and `osCode` (`Int32?`),
nil when absent. The record is read right after the failing call, in the same synchronous Swift
function, so no suspension point lets the task move to another thread in between. A string
argument with a NUL in it is `.inval`, where C would see it cut short. Present;
`everyCodeIsTheHeadersCode`, `aStringWithANulIsInval`, `aWrongPinIsUntrustedAndCarriesTheFingerprint`.

## 4. Waiting

| Behaviour | Verdict |
| --- | --- |
| No call blocks in C: every C call passes `timeout_ms = 0`, and a try or op wait that would block returns `EAGAIN` to the Swift side | present by construction (WeidaCore's `Wait.swift`, shared by every target) |
| The waiting task suspends in a `CheckedContinuation` on a one-shot `DispatchSource` read source over a duplicate of the handle's readiness descriptor (`F_DUPFD_CLOEXEC`), whose event handler cancels the source and resumes the task, which retries the call; the source's cancel handler closes the duplicate, so no source ever watches a descriptor libweida closed | present; `twoTasksAcceptingOnOneReplierBothGetARequest` and `closingAReplierEndsAPendingAcceptWithClosed` wait until their tasks are suspended on the handle |
| Every suspension watches a duplicate of its own, so two tasks waiting on one handle both wake on news, and the one that finds nothing suspends again | present; `twoTasksAcceptingOnOneReplierBothGetARequest` |
| Cancelling the task ends a wait after one last attempt: what that attempt yields is returned, so a reply or a request that arrived in that instant is not lost, and otherwise the wait throws `CancellationError`; an op is then dropped, which cancels it, and the runtime stays usable. A timeout is the caller's (a task group or a `Task` it cancels) | present; `aCancelledRequestEndsAndTheRuntimeStillShutsDown`, and WeidaCore's `aCancelledWaitReturnsWhatItsLastAttemptFinds`, `aCancelledWaitThatFindsNothingThrowsCancellation` |
| Closing a handle cancels the sources of every wait suspended on it and resumes them with `.closed`, before the C drop | present; `closingAReplierEndsAPendingAcceptWithClosed` |
| Signals and `EINTR`: no thread waits in C, so `.intr` never reaches a caller | present by construction |

## 5. Packaging

| Row | Verdict |
| --- | --- |
| `CWeida.xcframework`: the static `libweida_full.a`, weida and every protocol library in one archive, for macOS (arm64 and x86_64, joined with `lipo`), iOS devices (arm64) and the iOS simulator (arm64 and x86_64); `build-xcframework.sh` builds each slice with `cargo rustc -p weida-full-c --lib --crate-type staticlib --target <t>` (not one of the manifest's crate types: a third one failed the Windows debug links on the PDB) | present; the `swift-darwin-arm64` job builds every slice on the nightly, the macOS arm64 slice alone on a push |
| Every target links that one archive (README §2 rule 4 of the plans: two Rust archives in one binary collide on Rust's own symbols and on the machinery), and the linker leaves out the protocols a program does not use; what it costs is below | present; measured on iOS and macOS, 2026-12-06 |
| The module map, `module CWeida { umbrella header "CWeida.h"; link "weida_full"; export * }`: the umbrella header includes `weida.h` and every `weida_<p>.h`, one copy of each in every slice, copied from `crates/weida-full-c/include/` once its `header.sh --verify` found every copy identical to its C crate's header (`weida_easy.h`, a C convenience layer, stays out) | present; `build-xcframework.sh`, every job run |
| The system libraries the archive needs: `--print native-static-libs` names `-liconv -lSystem -lc -lm` for every Apple target, and `Package.swift` links iconv (WeidaCore's `linkerSettings`; libSystem, libc and libm are linked anyway); `build-xcframework.sh` fails when a slice names another list. The archive needs no framework: Security, CryptoKit and Foundation come with the Swift code that imports them | present; macOS links and runs, iOS links |
| `Package.swift` at the repository root: one package for every product, its sources under `crates/swift/weida/` by `path:`; SwiftPM reads the target directories it names and nothing else of the repository (`swift build` and `swift test` of the unit tier take seconds once built) | present |
| The combination: `WeidaCombination` imports every target, runs each one's part in-process and requires every library to report weida's version; `check.sh` checks that it defines `weida_version` and links no weida dynamic library, and runs it on every tier | present; `check.sh` |
| Swift 6.2 (Xcode 26) and up, the Swift 6 language mode: `Package.swift` says `swift-tools-version: 6.2`, the oldest compiler that knows `SendableMetatype`, which WeidaCore's `Library` refines so that a library's type crosses tasks with the waits that name it | present; Swift 6.4.2 builds it |
| macOS 13 and up | present; the tests run on darwin-arm64 |
| iOS 16 and up, devices and the simulator | present for building and linking: the nightly builds the scheme `Weida-Package` (every target, test target and the combination) with `xcodebuild build-for-testing` for `generic/platform=iOS` and `generic/platform=iOS Simulator`, which links `libweida_full.a` into each test bundle; absent for running: no test runs on a device or a simulator |
| The iOS slices build with nix 0.32 or later: libc 0.2.190 put `SYSPROTO_CONTROL` behind `target_os = "macos"`, and nix 0.30 and 0.31 name it in their `socket` feature for every Apple target (nix-rust/nix#2830) | present; the comment on `nix` in the workspace `Cargo.toml` says so |
| The XCFramework is published (a release asset, a remote `binaryTarget`) | present as a dry run: `publish-swift` builds, checks and tests it; the first release needs the owner's token and a reachable repository (below) |
| A release tag resolves without Rust: `Package.swift` at the tag names the asset's URL and checksum, and SwiftPM downloads the XCFramework | present; the consumer test of `publish-swift` |
| Linux, Windows | absent: the package waits on `DispatchSource` read sources over POSIX descriptors and imports Security; no job builds it there |

**The measurement** (WP-80 step 1): an app of weida alone (an executable importing `Weida`: an
in-process request and its reply, an identity generated and its certificates read), built by
Xcode 27.2 as a Release build (`xcodebuild build -configuration Release`, with
`DEAD_CODE_STRIPPING=YES`, Xcode's default) over the package's `WeidaCore` and `Weida`, once
against an XCFramework of `libweida.a` and once against one of `libweida_full.a`, the program
unchanged:

| Platform | with `libweida.a` | with `libweida_full.a` | difference |
| --- | --- | --- | --- |
| iOS devices, arm64 (`generic/platform=iOS`) | 6,664,320 B (6.36 MiB) | 6,888,896 B (6.57 MiB) | +224,576 B (0.21 MiB, 3.4 %) |
| macOS, arm64 | 6,749,952 B (6.44 MiB) | 6,976,128 B (6.65 MiB) | +226,176 B (0.22 MiB, 3.4 %) |

The Release executables carry no symbol table left to strip: `strip` leaves the iOS ones as they
are and the macOS ones within 24 B. The archives themselves: `libweida.a` 47,963,128 B and
`libweida_full.a` 75,296,448 B for aarch64-apple-ios, 48,175,160 B and 75,320,392 B for
aarch64-apple-darwin. The default of the plans stands: every target links the one archive. The
alternative (`Weida` over an XCFramework of `libweida.a`, the protocol targets over another of
`libweida_full.a`, two binary targets that no program may link together) would save an app of
weida alone about 0.21 MiB.

**Publishing** (`.zeughaus-ci/publish-swift.sh`, channel `release`, on darwin-arm64 after
`publish` (crates.io) and `swift-darwin-arm64`; `crates/swift/weida/release.sh`):

1. **The asset** `CWeida.xcframework.zip` on the GitHub release of `v<version>`
   (`https://github.com/tuco86/weida/releases/download/v<version>/CWeida.xcframework.zip`):
   `build-xcframework.sh --zip` builds every slice (macOS arm64 and x86_64, iOS devices, the iOS
   simulator) and zips the XCFramework.
2. **The release commit pins it.** SwiftPM reads a remote binary target's URL and checksum from
   `Package.swift` at the tag, so `Package.swift` has `let release: (url: String, checksum:
   String)?`, `nil` on every branch commit, where `CWeida` is the checkout's
   `build/CWeida.xcframework`; with a value, `CWeida` is `.binaryTarget(url:checksum:)`.
   `release.sh prepare <version>` (after the version bump) builds the zip, computes its checksum
   (`swift package compute-checksum`) and writes both into `release`; `release.sh dev` sets it
   back to `nil` in the `-dev` bump (`AGENTS.md`, "Version cycle"). `WEIDA_SWIFT_LOCAL=1`, which
   `check.sh`, `develop.sh` and the CI set, takes the checkout's XCFramework at a release commit
   too. SwiftPM caches an evaluated manifest by its text and its environment, which is why the
   switch is a variable: one on whether `build/` exists gave stale results.
3. **The zip is byte-reproducible**, so the tag's own job can build the bytes the release commit
   pins. `build-xcframework.sh` remaps cargo's home to `/cargo` and Rust's source to
   `/rustc/<commit>` (`--remap-path-prefix`; the archives held 966 paths under the registry and
   381 under the toolchain's source before, and no path of the workspace), writes the
   XCFramework's `Info.plist` with its libraries and keys sorted (`xcodebuild
   -create-xcframework` lists the slices in an order of its own), and `xcframework.py zip` writes
   the entries in path order with a fixed date and fixed modes. Measured (2026-12-06, rustc
   1.100.1, Xcode 27.2, `0.1.0-alpha.18-dev`): two builds from scratch, one in a worktree and one
   in a fresh clone at another path, and the CI's build in its own workspace, cargo home and
   target directory (dry run #890), all gave 97,316,495 B with the checksum
   `4bfcbfb72b4c9c42c71696e8dac0bd7cbf37969989e8a1782198b33b3d227365`. A rehearsal of a release
   commit (a scratch clone bumped to `0.1.0-alpha.18`, `release.sh prepare`, never committed)
   pinned 97,318,869 B, `05a326339d19b3c4cb2d85a4cca2721a966113e8cd83bd27a8d12d11f62209e1`, and
   the CI's dry run of that tree (#894) built the same bytes; with one digit of the pin changed,
   the dry run fails before the consumer test. The bytes depend on the toolchain
   (`rust-toolchain.toml`) and Xcode: `prepare` runs on the machine the CI's darwin-arm64 jobs
   run on, and before the tag, a dry run of `publish-swift` (`run_jobs`) on the prepared tree
   must find the pinned checksum in its own build.
4. **At the tag** the job checks the tag against the workspace version, refuses a `-dev` version,
   builds the zip and fails unless its checksum is the one `Package.swift` names; runs the
   consumer test; pushes the tag `v<version>` from the forge to `github.com/tuco86/weida`, where
   SwiftPM reads `Package.swift` at it, unless GitHub has it already (a tag of that name on
   another object fails the job: `push_tag` of `crates/github-release/remotes.sh`, which
   publish-go runs too); and then makes the GitHub release of the tag hold the asset
   (`crates/github-release`, shared with publish-go, with `-pinned`: created when missing, or
   taken as it is when publish-go created it at the same moment, an asset with the same bytes
   left, one with other bytes refused, since the tag pins them).
5. **The consumer test**, before anything is uploaded: a git repository of the tree with the pin
   applied, tagged `v<version>`; the zip on a local HTTP server; a consumer package in a fresh
   directory, with a fresh `HOME` and `PATH=/usr/bin:/bin` (no cargo, no rustc), depending on
   `https://github.com/tuco86/weida.git` at exactly `<version>` with SwiftPM mirrors from that URL
   to the repository and from the asset's URL to the server (SwiftPM takes only `https` for a
   binary target's URL, and an HTTP mirror for it, not a `file://` one), importing every library
   product; `swift build -c release` resolves the binary target from the server and checks its
   checksum, and the program sends a request and its reply through `Weida` and checks every
   product's version.
6. **A manual run** (`run_jobs`) is the dry run: all of it but contacting GitHub or the forge, with
   no secret. On a branch commit it pins its own build for the consumer test; on a prepared tree
   it checks the pin.
7. **The secrets** are publish-go's ([weida-go.md](weida-go.md) §5): `GITHUB_RELEASE_TOKEN` (the
   tag, the release, the asset) and `FORGEJO_RELEASE_TOKEN` (the tag read from the forge), in
   `secret/zeughaus/git.doodleshnookie.net/tuco86/weida/shell`, granted to `tag v*` in `ci.toml`.
   Without one the job fails, naming it.

**Where it is published**, as [weida-go.md](weida-go.md) §5 describes
([decisions/0050](../decisions/0050-the-public-identity-is-github.md)): a consumer's package
depends on `.package(url: "https://github.com/tuco86/weida.git", exact: "<version>")`; SwiftPM
clones the public repository, reads `Package.swift` at the tag `v<version>` and downloads the
asset from the GitHub release, with no credentials.

## 6. What is not mapped

Every pattern, stream, cursor and statistic the C ABI does not map yet is absent here exactly as
it is absent from the C ABI ([weida-c.md](weida-c.md) §5 to §7), and arrives when the ABI maps it.

The C ABI's *config* area is absent here: every row of [weida-c.md](weida-c.md) marked
(*config*), that is the rest of `RuntimeConfig`, `Limits`, `GuaranteeSet`, `ReconnectPolicy`,
the `TransferMeta` setters beyond the content type, `Requester::request_with`, the trace and
achieved getters and `OutgoingTransfer::trace`, `set_priority` and `expire_at`. This package
keeps its two configuration fields and the content type.

The C ABI's *refusals* area is absent here: the rows of [weida-c.md](weida-c.md) marked
(*refusals*), `IncomingRequest::refuse` with the `WEIDA_ERROR_CODE_*` constants and
`IncomingRequest::canceled`. A request is still declined only by dropping it, which answers
`NO_REPLY`.

The C ABI's *streams* area is absent here: the rows of [weida-c.md](weida-c.md) marked
(*streams*), `Requester::open` with `weida_reply_stream` and its `recv`. A request body is still
sent whole, as one buffer.

The C ABI's *stats* area is absent here: the rows of [weida-c.md](weida-c.md) marked
(*stats*), the connection statistics snapshot, the runtime's two counters, connection numbers
and the peer event queue.

The C ABI's *drain* area is absent here: the rows of [weida-c.md](weida-c.md) marked (*drain*),
`weida_runtime_drain` and its `weida_drained` report. A runtime still ends only by shutdown, which
is abortive.

The C ABI's *binding lifecycle* area is absent here: the rows of [weida-c.md](weida-c.md)
marked (*binding lifecycle*), a binding's close, hand-over and take-over with `weida_handoff`,
`weida_listener_bind_quic_socket`, `weida_binding_disconnect`, and relay serving
(`weida_listener_bind_relay`, `weida_listener_relay`, `weida_relay_request`,
`weida_binding_relay_events`). A QUIC binding still ends with its runtime's shutdown.

The C ABI's *local transports* area is absent here: the rows of [weida-c.md](weida-c.md)
marked (*local transports*), `weida_listener_bind_unix`, `weida_listener_bind_unix_with`,
`weida_listener_bind_pipe`, `weida_listener_bind_pipe_with` with
`weida_unix_binding` and `weida_pipe_binding`, and the local peer principal
(`weida_incoming_meta_peer_uid`, `_peer_gid`, `_peer_pid`, `_peer_sid`). A listener still
serves QUIC and in-process bindings only.

The sources and ALPN of the C ABI's *identity* area are absent here: `weida_trust_is_empty`,
the ALPN setters (`weida_client_tls_set_alpn`, `weida_server_tls_set_alpn`), the `_source` forms
of the TLS terms, `weida_identity_source`, `weida_trust_source`, their weak forms,
`weida_files_options`, and the event queue `weida_identity_events` with `weida_identity_event`.
TLS terms still take an identity and a trust as values, under `weida/0`.

Push/Pull, Pub/Sub, PAIR, SURVEY, BUS and RADIO/DISH of the C ABI's *patterns* area are absent
here: `weida_pusher`, `weida_puller`, `weida_publisher`, `weida_subscriber`, `weida_fan_out`,
`weida_topic_drops`, `weida_incoming_meta_gap`, `weida_paired`, `weida_surveyor`,
`weida_survey_run`, `weida_survey_answer`, `weida_respondent`, `weida_bus_member`, `weida_radio`,
`weida_segment`, `weida_segment_terms`, `weida_dish`, `weida_join_terms`, `weida_received`,
`weida_dish_drops`, `weida_incoming_meta_segment` and `weida_incoming_meta_layer`.

The C ABI's *cursors* area is absent here: `weida_transfer_meta_set_report`,
`weida_transfer_meta_set_report_mode`, `weida_incoming_meta_report`,
`weida_incoming_meta_report_mode`, `weida_incoming_meta_report_id`,
`weida_outgoing_transfer_cursors`, `weida_cursors`, `weida_cursor_set`,
`weida_incoming_transfer_reporter` and `weida_reporter`.

The C ABI's *flows* and *raw peers* areas are absent here: `weida_runtime_peer`, `weida_peer`,
`weida_listener_acceptor`, `weida_acceptor`, `weida_incoming`, `weida_consumer`,
`weida_credit_grant`, `weida_flow_meta`, `weida_flow`, `weida_incoming_flow`, `weida_datagram`
and `weida_path_stats`.

The C ABI's *swarm* area is absent here: `weida_runtime_swarm`, `weida_swarm`,
`weida_fetch_options`, `weida_fetch`, `weida_piece`, `weida_listener_seeder`, `weida_seeder`,
`weida_seed_session`, `weida_blob`, `weida_piece_list`, `weida_tree_hasher`, `weida_bits` and
`weida_blob_id_of`.

## 7. Sources

`Package.swift` at the repository root; `crates/swift/weida/` (`build-xcframework.sh`,
`xcframework.py`, `check.sh`, `develop.sh`, `release.sh`, `Sources/WeidaCore/` with its
`README.md`, `Sources/Weida/` with `Library.swift`, `Errors.swift`, `Runtime.swift`,
`ReqRep.swift`, `Sources/WeidaCombination/`, `Tests/WeidaCoreTests/`, `Tests/WeidaTests/`);
`crates/weida-full-c/` (`Cargo.toml`, `include/`, `header.sh`); `crates/github-release/`;
`.zeughaus-ci/swift-darwin-arm64.sh`, `.zeughaus-ci/publish-swift.sh`; [weida-c.md](weida-c.md);
[docs/c/](../c/README.md); [decisions/0046](../decisions/0046-how-each-language-binds-libweida.md),
[decisions/0047](../decisions/0047-key-material-in-the-language-packages.md),
[decisions/0049](../decisions/0049-protocol-libraries-in-every-language.md).
