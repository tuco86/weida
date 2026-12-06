# Core NATS for Swift (`WeidaNATS`, against the C ABI `libweida_nats` and the Python package `weida_nats`) — feature parity

## 1. What a row means

The product and module `WeidaNATS` of the Swift package at the repository root (`Package.swift`,
its sources in `crates/swift/weida/Sources/WeidaNATS/`) is Swift over `weida_nats.h`, calling the
functions of `libweida_nats` in `libweida_full.a` through the C module `CWeida`, the XCFramework
every target of the package links ([weida-swift.md](weida-swift.md) §5): the Core NATS client of
`crates/nats/weida-nats` for Swift, over its C ABI ([nats-c.md](nats-c.md), [../c/nats.md](../c/nats.md)).
It has two references, and every row is read against both:

- the **C ABI**: every function of `weida_nats.h` is mapped here or has a row in §10 saying why
  not;
- the **Python package** `weida_nats` ([nats-py.md](nats-py.md)), which is the API reference: its
  functions, classes and options are here in Swift's idiom (`async throws` on every method that
  waits, cancellation of the waiting task as its timeout, final classes with `close()` and release
  with the last reference, one `NATSError` with a `Kind` per Python exception class, a struct of
  options with Python's keywords, an `AsyncSequence` of messages, of refusals and of nonce
  requests), and every deliberate difference is a row of §7.

The protocol-level parity against the NATS client protocol is [nats.md](nats.md) and the
comparison with nats-py is [nats-py.md](nats-py.md)'s; neither is repeated. The JavaScript, JVM,
BEAM and Go packages ([nats-js.md](nats-js.md), [nats-jvm.md](nats-jvm.md),
[nats-beam.md](nats-beam.md), [nats-go.md](nats-go.md)) took the same decisions where Swift has the
same reasons, and this document says where; Go's is the closest in shape. The reference target of
the Swift wave is `WeidaMQTT` ([mqtt-swift.md](mqtt-swift.md)), whose structure, conventions and
test style this target copies. Verdicts are **present** (with the test), **refused** (with the
reason) or **absent** (with the reason); there is no "partial".

The infrastructure the target shares with `Weida` and the other protocol targets (handles, waits
on `DispatchSource` read sources, the record of a failure, request queues, the client TLS terms,
values crossing into C) is the target `WeidaCore`; its `README.md` is the target contract and
[weida-swift.md](weida-swift.md) §2 to §4 describe it. It holds here unless a row below says
otherwise.

The tests are the test target `WeidaNATSTests` (`crates/swift/weida/Tests/WeidaNATSTests/`), in
swift-testing: 44 in the unit tier (`UnitTests.swift`: kinds and the mapping, options, credential
forms, TLS terms, values, subjects, durations, the signer's bound, reactors, connects refused
before they start; no socket, no file) and 82 in the integration tier, the suites enabled by
`WEIDA_INTEGRATION=1`: `ConnectionTests.swift` (33), `CredentialsTests.swift` (15) and
`RefusalsTests.swift` (8) against the scripted routing server of `Server.swift`;
`TLSTests.swift` (14) against the same server speaking TLS after its INFO, with WeidaTestSupport's
throwaway certificates; `InteropTests.swift` (8) against a real `nats-server`; and
`HeaderTests.swift` (4), which reads the header. No test has a time limit and none asserts a
wall-clock bound (`AGENTS.md`); the CI job's budget is the hang guard. A request a test expects
answered has a window of an hour (`patient`): the window is the library's argument, not the
test's limit. Measured with Swift 6.4.2 and Xcode 27.2 on macOS 27.2, darwin-arm64:
`develop.sh default` and `develop.sh ci` (nats-server 2.15.3 on `PATH`: 126 passed, none
skipped), the integration tier under the thread sanitizer (§8), `develop.sh ios`, and the
`swift-darwin-arm64` job at the default tier (manual run #912) and with the tier forced to `ci`
(#913, where the 8 nats-server tests ran too, §8).

**Which server.** The interop tests start their own **nats-server** (2.15.3 when measured) per
test on `127.0.0.1` at a port it chooses (`-a 127.0.0.1 -p -1`, read back from its log, readiness
observed in the log rather than slept on), as the Python, JavaScript, JVM and Go packages' do;
where `nats-server` is not on `PATH` the suite is skipped, naming the five ways to install it. No
CI image has one ([../BACKLOG.md](../BACKLOG.md) B-400); the `swift-darwin-arm64` job runs on
atik's host, whose `PATH` has Homebrew's, so there the suite runs.

### 1.1 How the target is built

| File | What it holds |
| --- | --- |
| `Library.swift` | the module documentation, `Lib` (the library as WeidaCore sees it), `Handle`, `check`, `pending`, `version` |
| `Errors.swift` | `NATSError` with its `Code` (30 codes) and `Kind` (30 kinds), the table of kinds, `SignerStopped` |
| `Values.swift` | the constants, `Header`, `Message`, `RemoteInfo`, `State`, `RefusalKind`, `Refusal`, the subject functions, the header block a publish builds, the durations |
| `Options.swift` | `TLS` and `TLSIdentity` (WeidaCore's terms under the target's names), `ConnectOptions` |
| `Connection.swift`, `Subscription.swift`, `Signer.swift` | the handle classes: `Connection` (with its reactor), `Subscription`, `Refusals`, `Signer` and `NonceRequest` |

Every fallible C function is called with `timeout_ms = 0` in a synchronous Swift function that
reads the thread's record of a failure right after the call (`NATSError(status:)`), before
anything can suspend and move the task to another thread. What a call hands out and the target
only reads (a message, the replies of a scatter-gather, the server's INFO, a state, a refusal, a
nonce) is copied into Swift values in the call that made it and dropped. A value the target
builds (the connection options, a header block, the TLS terms) is built from all of its fields
for the call that needs it and dropped after it. Each value read through an out-pointer is read
in a statement after the call that wrote it (gcc on x86-64 reads an argument list in an order of
its own, [mqtt-js.md](mqtt-js.md) §8; Swift evaluates left to right, and the target keeps the
rule all the same).

## 2. Functions

| C ABI | Swift (`WeidaNATS`) | Python | Verdict |
| --- | --- | --- | --- |
| `weida_nats_context_owned`, `_drop`, `weida_nats_connection_connect`, `_connect_tls` and the connect op (`_op_fd`, `_op_wait`, `_op_drop`) | `Connection.connect(_ host:, port:, options:, workerThreads: = 1) async throws -> Connection`: a connection that owns a reactor of `workerThreads` threads (0 is the library's `.runtime`, a negative count `.configuration`, as Python); `_connect_tls` when `options.tls` is given. The options, the host and the TLS terms are built and validated before anything starts; the reactor and the signer's queue are handed to C under their locks in one global order (`Handle.callAll`); the op is awaited and dropped on every path, which aborts an unfinished connect | `await weida_nats.connect(host, port, worker_threads=1, tls=None, **options)`, `sync.connect` | present; every integration test, `aConnectRefusesWhatItCannotSendBeforeItStarts`, `aReactorNeedsAWorkerThreadAndCloseWithItsLastUser`, `aCancelledConnectIsTriedOnceAndAborted` |
| the context shared | `Connection.connectSharing(_ other:, _ host:, port:, options:)`: a second connection on `other`'s reactor, which takes no worker count; a closed `other` is `.closed`. The reactor counts the connections on it and is released with the last one closed (one never closed with its last reference) | `Connection.connect_sharing`, `sync.connect_sharing` | present; `theAmbientReactorIsAbsentAndASecondConnectionCanShareTheFirstOnes`, `aCancelledConnectIsTriedOnceAndAborted` |
| — | `Connection.connectCurrent()`: always `.runtime`, naming the absent ambient reactor | `Connection.connect_current` | present as Python's refusal; `theAmbientReactorIsAbsent` |
| `weida_nats_connection` getters: `_info`, `_max_payload`, `_headers_supported`, `_is_lame_duck`, `_state`, `_refusals` | `info: RemoteInfo`, `maxPayload: UInt64`, `headersSupported: Bool`, `isLameDuck: Bool`, `state: State` (throwing properties) and `refusals() throws -> Refusals`; each reads the library now, `.closed` once the handle is closed | the same methods | present; `aPublishReachesASubscription`, `infoIsASnapshotOfEveryFieldTheServerSent`, `aLaterInfoCarriesTheLameDuckNotice`; §7 for the properties |
| `weida_nats_connection_publish`, `_publish_with` and their op, `weida_nats_headers` (`_new`, `_push`, `_set_status`, `_set_description`, `_drop`) | `publish(_ subject:, _ payload: Data) async throws`, `publishWith(_ subject:, replyTo:, headers: [Header]?, status: Int?, statusDescription: String?, payload: Data = Data()) async throws`: `headers` nil sends no block, an empty array an empty one; a status or a description sends one; a status above 999 is `.invalidArgument`, the library's refusal | `publish`, `publish_with(subject, *, reply_to=, headers=, payload=)` | present; `headersCrossInBothDirections`, `aPublishWithAReplySubjectCarriesIt`, `aPayloadAboveMaxPayloadIsRefusedBeforeTheWire`, `emptyBytesArriveAsEmptyBytes`, `headersAndAReplySubjectCrossNatsServer`, `aHeaderBlockIsBuiltFromTheEntriesAndANulIsRefused` (1000 and 70000 refused, 999 taken) |
| `weida_nats_connection_subscribe`, `_subscribe_with_queue_group` and their op | `subscribe(_ subject:) async throws -> Subscription`, `subscribeWithQueueGroup(_ subject:, _ queueGroup:)` | the same | present; `theTwoWildcardsReachTheRightSubscription`, `aQueueGroupTravelsInTheSubLine`, `aQueueGroupGetsOneCopyPerPublicationFromNatsServer` |
| `weida_nats_connection_request` and its op | `request(_ subject:, _ payload:, window: Duration) async throws -> Message`: the window mandatory and distinct from the task's cancellation; a `Message`, `.noResponders` or `.requestTimeout` | `request(subject, payload, timeout)` | present; `aRequestIsAnswered`, `aRequestAnsweredByAResponderElsewhere`, `aRequestWithoutAResponderTimesOut`, `a503IsNoRespondersAndNotTheTimeoutKind`, `aCancelledRequestLeavesTheConnectionUsable`, `theRoundTripAgainstNatsServer`, `aResponderOnAnotherConnectionAnswersARequester` |
| `weida_nats_connection_request_many`, its op, `weida_nats_replies` (`_len`, `_at`, `_drop`) | `requestMany(_ subject:, _ payload:, window:, maxReplies: UInt64) async throws -> [Message]`, in arrival order, which may be empty | `request_many(subject, payload, timeout, max_replies)` | present; `requestManyCollectsWhatArrivedInTheWindow`, `requestManyCollectsEveryResponderOfNatsServer`, `aBadWindowOrCountIsAConfigurationError` |
| `weida_nats_connection_flush`, `_close`, `_lame_duck_notice`, `_closed` and their ops | `flush()`, `shutdown()` (the C close: idempotent), `lameDuckNotice() -> Bool`, `closed() -> State` (the state it left to), each `async throws` | `flush`, `close`, `lame_duck_notice`, `closed` | present; `shuttingDownTwiceIsNotAFailure`, `aLaterInfoCarriesTheLameDuckNotice`, `theConnectionEndsWhenTheServerGoesAway`, `aFailedConnectionKeepsTheReasonInItsState`, `theConnectionEndsWhenNatsServerGoesAway`; §7 for the name |
| `weida_nats_connection_drop` | `Connection.close()`: releases this handle and the connection's share of the reactor; the connection ends with its last handle; the last reference going does the same | garbage collection, `drop()` | present; `aSubscriptionOutlivesTheConnectionObject`, `closingAConnectionEndsItsPendingWaitsWithClosed` |
| `weida_nats_subscription` | `Subscription`, an `AsyncSequence` of `Message` (`for try await message in subscription`, ending with the subscription); `next() async throws -> Message?` (nil once ended), `tryNext() throws -> Message?` (nil for nothing queued and for the end), `unsubscribe()`, `unsubscribeAfter(_ maxMsgs:)` (`async throws`), `sid`, `subject`, `queueGroup: String?`, `dropped`, `refusal: Refusal?` (throwing properties), `close()` (unsubscribes) | `Subscription` with `next`, `try_next`, `async for`, `next_msg(timeout)` | present; `aSubscriptionIsAnAsyncSequenceThatEndsWithIt`, `leavingTheLoopLosesNothing`, `unsubscribeAfterOneEndsTheSubscription`, `anUnsubscribeDoesNotWaitBehindAPendingReceive`, `aCancelledNextLeavesTheSubscriptionUsable`, `aMessageTakenByACancelledNextIsNotLost`, `aReceiveWhoseTaskIsCancelledLosesNothing`, `aFullQueueDropsACopyAndCountsIt`, `aRefusalThatEndsASubscriptionIsOnTheSubscription` |
| `weida_nats_refusals`, `weida_nats_refusal` | `Refusals`, an `AsyncSequence` of `Refusal` ending with the connection; `next() async throws -> Refusal?`, `tryNext()`, `lost` (throwing property), `close()`; `Refusal` (`kind`, `subject: String?`, `reason`); `RefusalKind` (`.permissionViolation`, `.invalidSubject`, `.subscriptionLimit`, `.unknown`, whose `description` is Python's member name) | `Refusals`, `Refusal`, `RefusalKind` | present; `RefusalsTests` (all eight), `aRefusalKindThePackageDoesNotKnowIsUnknown`, `everyRefusalKindOfTheHeaderHasAMember` |
| `weida_nats_message`, `weida_nats_header_block` (`_description`, `_len`, `_name_at`, `_value_at`, `_drop`) | `Message`: `subject: Data` (the octets) and `subjectString: String?`, `sid`, `replyTo: Data?` and `replyToString: String?`, `payload: Data`, `headers: [Header]?` (nil for a MSG, an array for an HMSG), `status: Int?`, `statusDescription: String?`, `isNoResponders`; `header(_ name:, ignoringCase:) -> String?`, the first entry a name selects, a search of `headers` | `Message` (`subject`, `subject_str`, `sid`, `reply_to`, `payload`, `headers`, `status`, `is_no_responders`) | present; `aPublishReachesASubscription`, `headersCrossInBothDirections`, `aSubjectThatIsNotUTF8ReadsBackUnchanged` |
| `weida_nats_info` | `RemoteInfo`: the fifteen INFO fields, the strings and `port` optional (nil where the server sent none), `connectURLs` | `RemoteInfo` | present; `infoIsASnapshotOfEveryFieldTheServerSent` |
| `weida_nats_state` | `State` (`kind`: `.connected`, `.closed`, `.failed`, whose `description` is Python's `name`; `name`; `why: String?`; `isUsable`; `description` keeps Python's `"failed: why"`) | `State` (`name`, `why`, `is_usable`) | present; `aStateIsOneOfThree`, `everyStateOfTheHeaderIsAKind`, `aFailedConnectionKeepsTheReasonInItsState` |
| `weida_nats_connection_options` and `_validate` | `ConnectOptions` (§6), `validate() throws`, which builds them as a connect does, runs the library's validation and builds the TLS terms | `**options` | present; `OptionTests`, `aConnectionOptionReachesTheConnectLine` |
| `weida_nats_tls_client` | `TLS`, WeidaCore's `TLSClient`: `anchors: [SecCertificate]`, `anchorsPEM: [Data]`, `anchorFiles: [URL]`, `identity: TLSIdentity?` (`.certificates([SecCertificate], privateKey: SecKey)`, `.identity(SecIdentity, chain:)`, `.pem(certificates:privateKey:)`), `serverName`, `verify`, built with `Lib.withTLSClient` | `TlsConfig(ca, identity=(chain, key), server_name=, verify=)` | present; `TLSTests` (all fourteen), `TLSTermsTests` (all seven) |
| `weida_nats_nonce_queue`, `weida_nats_nonce_request` | `Signer` (§5): `Signer(bound:)` (30 s, Python's `BOUND_MS`), `setBound(_:)`, `requests() -> AsyncThrowingStream<NonceRequest, any Error>`, `close()`; `NonceRequest`: `nonce: Data`, `answer(signature:publicKey:)`, `refuse(cause:)`, `close()`; given as `ConnectOptions.signer` (with `jwt`) or `nkeySigner` | `signer=`, `nkey_signer=` | present; `CredentialsTests` (all fifteen), `aSignerHasABoundAndAClosedOneIsRefused`, `aRefusedConnectLeavesItsSignerUnclaimed` |
| `weida_nats_subject_matches`, `_check_publish_subject`, `_check_subscribe_subject`, `_check_queue_group` | `matches(_:_:) throws -> Bool`, `checkPublishSubject(_:) throws`, `checkSubscribeSubject(_:)`, `checkQueueGroup(_:)`: `.invalidSubject` with the rule as `condition` | `matches`, `check_publish_subject`, `check_subscribe_subject`, `check_queue_group` | present; `matchesFollowsTheServersRule`, `aPublishSubjectHasNoWildcardAndNoEmptyToken`, `aSubscribeSubjectMayHaveWildcardsInTheirPlace`, `aQueueGroupIsAName`, `aRefusedSubjectCarriesTheRuleItBroke` |
| `weida_nats_version`, `weida_nats_strerror` | `WeidaNATS.version`, `NATSError.Code.description` | `version()` | present; `theLibraryIsTheVersionWeidaReports`, `everyCodeIsTheHeadersCodeWithItsDescription`, the combination |
| `weida_nats_last_error_message`, `_condition`, `_max`, `_os_code` | not called by a caller: `NATSError(status:)` reads them right after the failing call, into `message`, `condition`, `max` and `osCode` | read by `_errors.error` | present by construction; `aRefusedSubjectCarriesTheRuleItBroke`, `theABICodesAreNotConfusedWithAnEarlierFailure`, `aPayloadAboveMaxPayloadIsRefusedBeforeTheWire` (`max`) |
| the constants (R7) | Python's three: `noResponders` (503), `defaultPort` (4222), `inboxPrefix` (`"_INBOX."`, which the library exports no constant for); the defaults and bounds `defaultPingInterval`, `defaultHandshakeTimeout`, `defaultWriteTimeout` (durations), `defaultMaxPingsOut` .. `defaultMaxControlLine`, `maxRefusalQueue`; `subjectSeparator`, `subjectMatchOne`, `subjectMatchMany` (`Character`s); the enumerations as Swift enums (`State.Kind`, `RefusalKind`) and `NATSError.Code` | the three | present; `theModuleConstantsAreTheLibrarys` |
| the `_fd` functions, `weida_nats_poll` | not exposed: a waiting task suspends on a `DispatchSource` read source over a duplicate of the descriptor (§4) | `fileno()` on each handle | refused: a task waits by suspending, not on a descriptor |
| the ops (`*_op`) | not exposed: a method starts its op, waits, and drops it with `defer` | `Op`, internal | refused: an op is the C caller's way to wait |

Every handle class (`Connection`, `Subscription`, `Refusals`, `Signer`, `NonceRequest`) has
`close()`, which releases its handle at once; a second `close()` does nothing, and one never
closed is released when its last reference goes (WeidaCore's `Handle`). A call holds the handle's
lock for its C call only, and a closed handle answers `.closed` without calling C; closing a
handle ends the waits suspended on it, in any task, with `.closed`. A subscription and a refusals
reader keep their connection alive in the library, so a program that keeps a subscription and
closes the `Connection` still has its messages (Python's parent link). A test keeps what it uses
referenced until it is done with it (a `defer` that closes it): Swift releases an object after its
last use, not at the end of its scope. Present; `aSubscriptionOutlivesTheConnectionObject`,
`closingAConnectionEndsItsPendingWaitsWithClosed`.

## 3. Errors

A failure is a `NATSError`, one `Error` type:

- `code`: the library's positive code as a `NATSError.Code` (`.io` .. `.configuration` in the
  library's declaration order, then the ABI's `.again`, `.intr`, `.inval`, `.closed`, `.panic`),
  a struct of static members as Foundation's `URLError.Code` is, so a code of a newer library is
  a value too; its `description` is `weida_nats_strerror`;
- `kind`: what failed, **the name of the Python package's exception class for it** as a
  `NATSError.Kind` (`.noResponders`, `.requestTimeout`, `.invalidSubject`, `.tlsRequired`, ...;
  `.natsError` for a code this target does not know), whose `rawValue` is the class name;
- `message`: the library's text (Python's `cause`), the code's description when it has none;
- `condition: String?`: the rule or step that failed (a subject's broken rule, the server's `-ERR`
  sentence, the handshake step that was waiting); `max: Int64?`: the bound that was exceeded
  (Python's `max`); `osCode: Int32?`: the raw OS error of an `.io` failure (Python's `os_errno`);
- `cause: (any Error)?`: for a failed connect, why its signer refused (Python's `__cause__`, §5).

Python's `except weida_nats.NoResponders` is `catch let failure as NATSError where failure.kind ==
.noResponders`, its `except weida_nats.NatsError` is `catch let failure as NATSError`. Two errors
are equal in everything but `cause`. The classification is Python's `_errors.class_of`: each of
the library's 25 codes is the CamelCase of its constant's name, and the ABI's are `EAGAIN`
`.requestTimeout` (the caller's own wait giving up, what Python's blocking `next_msg` raises),
`EINTR` `.interrupted`, `EINVAL` `.invalidArgument`, `ECLOSED` `.closed`, `EPANIC` `.panic`:
Python's 29 classes and the base, every name. The table is written with the header's
`WEIDA_NATS_E*` constants, so a constant the library removes fails the build, and
`everyLibraryCodeIsTheKindOfItsName` reads the header and holds every constant below the ABI's to
the kind of its CamelCase name, so one it adds fails the integration tier: Python's check at
import. Present; `ErrorTests` (all eleven), `HeaderTests`.

The record is read for every negative status, the ABI's codes included, as in `WeidaMQTT`: the
core records the ABI's own failures too, so a library `EINVAL` reads its own text and never an
earlier failure's (Python reads no record for the ABI's codes and gives their description
instead). A caller's own wait giving up is not a `NATSError`: the wait throws
`CancellationError`, Swift's convention; `.requestTimeout` for `EAGAIN` exists for the
classification's completeness, and no method throws it for that. A request's window closing is
the library's `.requestTimeout`, a different fact from the caller's task being cancelled. A value
the target refuses itself is the class Python raises for it: a string with a NUL in it is
`.invalidArgument` naming the argument (Python's `ValueError`; a C string cannot carry a NUL); a
negative duration (an option, a window, a signer's bound), two credential forms, a user without a
password, a signer without a JWT and a negative worker count are `.configuration` naming it
(Python's `Configuration`). A refusal of the library (a subject the grammar forbids, options it
cannot use, a queue above 2^61 - 1) is its own code and text. Present;
`aStringWithANulIsRefusedNotTruncated`, `aNegativeDurationIsAConfigurationErrorNamingIt`,
`aDurationIsWholeMillisecondsRoundedAndANegativeOneIsRefused`,
`twoFormsAreAContradictionNotAnOrderOfFields`, `aUserWithoutAPasswordIsRefused`,
`aSignerWithoutAJWTIsRefused`, `theLibrarysValidationHasTheLastWord`,
`aSubjectThisClientWillNotSendIsRefused`.

## 4. Waiting

| Behaviour | Verdict |
| --- | --- |
| No task blocks in C: every C call passes `timeout_ms = 0`, and a call that would block suspends its task on a one-shot `DispatchSource` read source over a duplicate of the handle's or op's descriptor (WeidaCore's `Library.wait`, `Handle.wait`, `Handle.take`; [weida-swift.md](weida-swift.md) §4) | present by construction; every integration test past its first `EAGAIN` |
| Every method that waits is `async throws`; cancelling its task ends it after one last attempt, which returns what it yields and throws `CancellationError` otherwise, and the op is dropped: a request is withdrawn, the connection stays usable. A request's window is an argument of its own | present; `aCancelledRequestLeavesTheConnectionUsable`, `aReceiveWhoseTaskIsCancelledLosesNothing`, `aCancelledConnectIsTriedOnceAndAborted` |
| A task that is cancelled already tries once and does not wait (Python's `try_next`); `tryNext()` is the same as a plain call, nil for nothing queued | present; `aReceiveWhoseTaskIsCancelledLosesNothing`, `aCancelledConnectIsTriedOnceAndAborted`, `theTwoWildcardsReachTheRightSubscription` |
| A receive whose task is cancelled loses nothing: the take stays in flight in the library, and a message taken in the last attempt is the receive's result. No result is ever taken without being returned, so there is nothing to give back (Python's kept-message buffer is the library's in-flight take here) | present; `aMessageTakenByACancelledNextIsNotLost`, `aCancelledNextLeavesTheSubscriptionUsable` |
| The streams as `AsyncSequence`s (`Subscription`, `Refusals`, Python's `async for`): each `next()` takes on the consuming task, so leaving the loop loses nothing and leaves the stream usable, and the stream's end ends it | present; `aSubscriptionIsAnAsyncSequenceThatEndsWithIt`, `leavingTheLoopLosesNothing`, `theReaderIsAnAsyncSequenceThatEndsWithTheConnection`, `unsubscribeAfterACountIsHonouredByNatsServerAndTheClient` |
| `unsubscribe()` does not wait behind a pending `next()` in another task, which returns nil; messages the server had already written stay readable | present; `anUnsubscribeDoesNotWaitBehindAPendingReceive`, `aSubscriptionIsAnAsyncSequenceThatEndsWithIt` |
| Several tasks may take from one subscription; each message goes to one of them. A `tryNext()` beside a suspended `next()` may find nothing, since that take holds what arrives next (Python's blocking surface; its asyncio surface raises `BlockingIOError` there, §7) | present; `aCancelledNextLeavesTheSubscriptionUsable` |
| **B-403.** Closing a `Connection` ends every wait on it, a wait on an operation started on it included (a request, a lame duck notice, `closed()`), with `.closed`, as the JavaScript, JVM and Go packages and `WeidaMQTT` do; Python and BEAM let such a wait run to its own end. A closed `Subscription` or `Refusals` ends its take the same way | present; `closingAConnectionEndsItsPendingWaitsWithClosed` |

## 5. Signers

| Behaviour | Verdict |
| --- | --- |
| The signer is the nonce queue as a sequence of requests the caller answers: `Signer()` makes the queue (bound 30 s, Python's `BOUND_MS`; `setBound` changes it), the caller loops over `requests()` in a task of its own and passes the signer in the options (`jwt` with `signer`, or `nkeySigner`), so the queue is served while the connect waits (`docs/c/nats.md`, "The nonce queue"); the loop body answers each request with `answer` or `refuse`, there or from another task (WeidaCore's `RequestQueue`) | present; `anNKeySignerGetsTheNonceUnchangedAndAnswersAPair`, `aJWTSignerAnswersABareSignature`, `aSignerMayAnswerFromAnotherTask` |
| The nonce arrives as the octets INFO carried, unchanged (`Data`); the answer is the base64url signature and, for an NKey, the public key (nil where the identity travels in a JWT) | present; the same tests (the CONNECT line's `sig`, `nkey` and `jwt` asserted on the scripted server) |
| Python's signer that raised: `refuse(cause:)` records the cause on the queue (`RequestQueue.fail`) before it refuses, and the connect's `NATSError` (`.signature`) carries it as `cause`; an answer that cannot cross (a NUL in it, Python's answer of another shape) refuses the request with that `.invalidArgument` as the cause, and throws it; a refusal without a cause, an NKey answer without a public key and a request no loop answers within its bound fail the connect with `.signature` | present; `aRefusalForACauseFailsTheConnectWithThatCause`, `anAnswerThatCannotBeGivenFailsTheConnect`, `aRefusalWithoutACauseFailsTheConnect`, `anNKeyAnswerWithoutAPublicKeyFailsTheConnect`, `aRequestNoLoopAnswersIsRefusedAtItsBound` |
| The loop going away refuses: a loop that breaks or returns holding an unanswered request (Python's signer that returns nothing), whose body throws, or whose task is cancelled closes the queue, refuses the request it held and every later one, and the failure's `cause` says why: `SignerStopped` (WeidaCore's `ServingStopped`) or `CancellationError` | present; `aLoopThatStopsUnansweredIsARefusal`, `aLoopThatThrowsIsARefusal`, `aLoopWhoseTaskIsCancelledIsTheCause` |
| A signer serves one connect, which closes it when it finished, successful or not, and that ends the loop (as Python, the JVM, BEAM and Go close the queue with the connect); a second connect with it is `.invalidArgument`. A connect refused before it starts (its options, its TLS terms) leaves the signer unclaimed | present; `anNKeySignerGetsTheNonceUnchangedAndAnswersAPair`, `aSignerServesOneConnect`, `aRefusedConnectLeavesItsSignerUnclaimed` |

## 6. Options

`ConnectOptions` is a struct of Python's 32 keywords as properties, and its `tls`, with an
initializer whose arguments are those keywords in Python's order. Every property is optional, and
nil is the library's default (`ConnectionOptions::new`, the `default...` constants), which the
target does not restate: a property left nil is not handed to the library, exactly as a keyword
Python's caller left out, so no default needs a sign or an inversion and 0 is a value the library
judges (it refuses it for every bound but `maxConnectURLs` and `maxHeaderEntries`). Durations are
`Duration`, rounded to whole milliseconds. The options are judged where they are built:
`validate()` builds them with every setter and the credential form, runs
`weida_nats_connection_options_validate` and builds the TLS terms, and every connect does the
same before it starts, so a refusal is a `NATSError` naming the option before anything is
dialled.

| Python keyword | Swift property | Verdict |
| --- | --- | --- |
| `name`, `tls_server_name`, `inbox_prefix` | `name`, `tlsServerName`, `inboxPrefix` (`String?`) | present; `aConnectionOptionReachesTheConnectLine`, `theOptionsServerNameIsTheNameWhenTheTermsHaveNone`, `theLibrarysValidationHasTheLastWord` |
| `verbose`, `pedantic`, `require_tls`, `headers`, `no_responders` | `verbose`, `pedantic`, `requireTLS`, `headers`, `noResponders` (`Bool?`) | present; `everyOptionWithAValidValueBuilds`, `noRespondersNeedsHeaders`, `aConnectionOptionReachesTheConnectLine` |
| `echo` (default `None`: sends nothing) | `echo: Bool?` (nil sends nothing) | present; `aConnectionOptionReachesTheConnectLine` (false on the line, nil absent from it) |
| `ping_interval`, `handshake_timeout`, `write_timeout` (seconds) | `pingInterval`, `handshakeTimeout`, `writeTimeout` (`Duration?`; a negative one `.configuration`) | present; `aNegativeDurationIsAConfigurationErrorNamingIt`, `theLibrarysValidationHasTheLastWord` |
| `max_pings_out`, `max_connect_urls`, `max_header_entries` (u32); `max_subscriptions`, `max_pending_requests`, `subscription_queue`, `max_queued_bytes`, `outgoing_queue`, `refusal_queue`, `max_control_line`, `max_inbound_control_line`, `max_info_line`, `max_inbound_payload`, `max_resolved_addresses` (u64) | `maxPingsOut`, `maxConnectURLs`, `maxHeaderEntries` (`UInt32?`), and the others `UInt64?`; the C type is the Swift type, the queues' 2^61 - 1 and `refusalQueue`'s `maxRefusalQueue` are the library's refusal | present; `theLibrarysValidationHasTheLastWord`, `everyOptionWithAValidValueBuilds`, `aReaderThatFallsBehindCountsWhatItLost`, `aFullQueueDropsACopyAndCountsIt` |
| `token`, `user` and `password`, `jwt` with `signer`, `nkey_signer` | `token`, `user`, `password`, `jwt` (`String?`; an empty string is a value, as Python's), `signer`, `nkeySigner` (`Signer?`); at most one form, a user with its password, a signer with a JWT, each else `.configuration` | present; `theCredentialFormIsTheOneGiven` (the form the library holds, `weida_nats_connection_options_credentials_kind`), `twoFormsAreAContradictionNotAnOrderOfFields`, `aUserWithoutAPasswordIsRefused`, `aSignerWithoutAJWTIsRefused`, `aToken`, `aUserAndAPassword`, `aJWTWithoutASignerSignsNothing` |
| `tls` (a keyword of `connect`), `worker_threads` | `tls: TLS?` among the options; `workerThreads` an argument of `Connection.connect` | present; `TLSTests`, `aConnectRefusesWhatItCannotSendBeforeItStarts`; §7 |

`thereAre32OptionsAndTLS` holds the struct's properties (read with `Mirror`) to Python's 32
keywords and `tls`, and `everyCSetterHasAnOptionOrIsACredential` holds the header's setters to
them, so the setters and the properties cannot drift apart unnoticed (Python's
`test_every_c_setter_has_a_keyword_or_is_a_credential`).

## 7. Deliberate differences from the Python package

| Python | Swift | Why |
| --- | --- | --- |
| two surfaces: `weida_nats` (asyncio) and `weida_nats.sync` (blocking: `next_msg(timeout)`, `Refusals.next(timeout)`, `sync.connect_sharing`) | one: every method that waits is `async throws`, and concurrency is tasks | Swift's concurrency is `async`; a blocking surface would block a thread of the cooperative pool, as in `WeidaMQTT`. `test_sync.py`'s cases are the tests whose requester or responder is a task of its own (`aRequestAnsweredByAResponderElsewhere`, `aResponderOnAnotherConnectionAnswersARequester`). `test_the_two_surfaces_agree`, the surface tests (`test_surfaces.py`) and `test_a_coroutine_function_needs_the_asyncio_surface` have no counterpart |
| a blocking receive's `timeout` raises `RequestTimeout`, the class of a request's window; a request's window is its `timeout` | no timeout argument on a receive: the caller cancels the waiting task, which throws `CancellationError`; a request's window is `window:` | Swift has one cancellation idiom, the task's; two facts kept apart, the library's window and the caller's patience (as Go's `window` beside its context) |
| `connect(host, port, worker_threads=, tls=, **options)`, a module function; an unknown keyword is `Configuration` naming every real one | `Connection.connect(_ host:, port: UInt16, options:, workerThreads:)`, a static method, with `tls` among the options; an unknown option does not compile, nor does a port above 65535 | a module-level `connect` would sit beside Darwin's `connect(2)` in every file that imports Foundation; the struct of options is Swift's form of keywords, as `WeidaMQTT`'s; `connectSharing` takes no worker count at all (Python's `Configuration` for one, at compile time) |
| keyword arguments with `None` defaults | optional properties, nil not handed to the library | the same rule (Python's `_options.native` sets only the keywords given); unlike Go's zero values, no pointer is needed for a flag whose default is true |
| `Connection.close()` ends the connection | `shutdown()` ends it; `close()` releases the handle, and the connection ends with its last handle after writing what was queued | `close()` releases a handle on every handle class of the package, and a `defer` that closes must not wait on the network; JavaScript's `close()` and `drop()`, the JVM's `closeAsync()` and `close()`, Go's `Shutdown` and `Close` are the same split, and `shutdown` is Go's name |
| `info()`, `max_payload()`, `headers_supported()`, `is_lame_duck()`, `state()` | the throwing properties `info`, `maxPayload`, `headersSupported`, `isLameDuck`, `state`; `refusals()` stays a method | Swift's form of a read that can fail, as `WeidaMQTT`'s `Session.inFlight`; `refusals()` makes a new reader on each call |
| a subject, reply subject or queue group is a `str` or bytes-like, and bytes that are not UTF-8 are `InvalidArgument` | a `String`, which is always valid UTF-8, so that refusal of the ABI cannot arise; a NUL in it is `.invalidArgument` | the C ABI takes UTF-8 only; the octets a `Data` could add beyond a `String`'s are refused anyway (as the JVM's `String`) |
| `Message.subject` and `reply_to` are `bytes`, with `subject_str` | `subject: Data` and `replyTo: Data?`, the octets, with `subjectString` and `replyToString` (`String?`, nil where not UTF-8) | the same: a subject received is remote input in any encoding (`aSubjectThatIsNotUTF8ReadsBackUnchanged`); `replyToString` (the JVM's addition) is the text a responder publishes to |
| `subject()` and `queue_group()` of a subscription are `bytes` | `subject: String`, `queueGroup: String?`, copied out when it was made, as Python's | they are what the caller gave, which is UTF-8 |
| `Message.headers` is a fresh list of pairs, `None` for a MSG; a header argument is a mapping or a list of pairs | `[Header]?`, nil for a MSG; the argument a `[Header]?`, nil for no block, an empty array an empty one | a Swift dictionary has no order, so an array covers both of Python's spellings; nil and empty differ as R7's do |
| `Message.status` is `None` for none | `status: Int?` | a Swift optional is Python's `None` (Go's -1 is not needed) |
| `State.name` is `"connected"`, `"closed"` or `"failed"` | `State.kind`, a `State.Kind` whose `description` is that name; `name` and Python's `"failed: why"` description kept | the Swift idiom for a closed set |
| `RefusalKind` is an `IntEnum`, `RefusalKind(99)` is `UNKNOWN` | a `RefusalKind` enum whose `description` is the member's name; a value this target does not know is `.unknown` | the same, typed |
| `try_next` answers `None` for nothing queued and for the end; the asyncio surface raises `BlockingIOError` while another coroutine reads | `tryNext()` answers nil for nothing queued and for the end; beside a suspended `next()` it may find nothing | several tasks may take from one stream (each item goes to one of them), as Python's blocking surface and Go |
| the end of a subscription is `None` from `next()`, `StopAsyncIteration` from `async for` | nil from `next()`; the sequence ends | an `AsyncSequence`'s end is nil |
| 29 exception classes; `errno` is the class name | one `NATSError` with `code` and `kind` (§3) | Swift's errors are values of one type per domain; the class name is the `Kind`'s `rawValue` |
| a refusal of the subject helpers is `ValueError(cause)` | the `NATSError` itself (`.invalidSubject`, `condition` the rule) | it keeps the code and the rule, as JavaScript, the JVM, BEAM and Go do |
| a signer is a callable returning `str` or `(signature, public_key)`; a coroutine function on the asyncio surface; it may raise | a sequence of `NonceRequest`s the caller loops over in a task of its own and answers with `answer(signature:publicKey:)` or `refuse(cause:)` (§5) | a callback inside a wait would run on the waiting task; a sequence lets the caller answer from any task, suspend or delegate, as `WeidaMQTT`'s authenticator, Go's iterator, BEAM's signer process and the JVM's pool thread |
| `TlsConfig(ca, identity=(chain, key))`, a missing anchor file refused by the connect | `TLS`, WeidaCore's terms, which also take `SecCertificate`s, a `SecKey` and a `SecIdentity`; a missing anchor file or PEM that holds no certificate is refused where the terms are built (`validate()` or the connect) | decision 0047: Security's types, and PEM for what a caller holds as text; verifying with no anchor and a key that is not a key stay the connect's refusal, where the library builds the terms into a configuration |
| the queue bound 2^61 - 1 checked where the value is given (`_convert.MAX_QUEUE`) | the library's own refusal, `.configuration`, from `validate()` or a connect before it dials, and from `requestMany` | Python's earlier check is redundant with the library's ([nats-py.md](nats-py.md) §9.1), as Go found |
| `Connection.connect_current(host, port, **options)` | `Connection.connectCurrent()`, no arguments, `.runtime` | it can only refuse, as `WeidaMQTT`'s `Context.current()` |
| `__repr__`; an exception survives `pickle` | `description` on the values and handles; — | Swift's string conversion; a Swift error is a value a program sends where it likes |
| durations in seconds (floats) | `Duration`; a negative one is `.configuration`, Python's class | Swift's durations; a non-finite one does not exist. `WeidaMQTT` answers `.invalidArgument` for a negative duration, which is the MQTT package's `ValueError`; here it is NATS's `Configuration` |
| the GIL released while a sync call blocks; the Proactor fallback; `library_path()`, the loader rule | — | no counterpart: no task waits in C, Dispatch watches every descriptor, and the archive is linked statically (README §2 rule 4 of the plans: Swift has no loader) |

What the target adds over Python, each from the C ABI (the JavaScript, JVM, BEAM and Go packages'
additions where they made them): `publishWith`'s `status` and `statusDescription` (the status line
of an outgoing block), `Message.statusDescription`, `Message.header(_:ignoringCase:)` and
`Message.replyToString`, the defaults and bounds as constants, the subject grammar's characters,
`Signer(bound:)` and `Signer.setBound`, `NATSError.Code` and its `description`, and the `code` of
a failure.

A file that imports Network as well as `WeidaNATS` writes `WeidaNATS.TLS`: Network's recent SDKs
have a `TLS` of their own (`TLSTests.swift` does so).

## 8. Test evidence

Every case of the Python suite has a Swift test, in the tier Python has it in (Python's unit cases
of a connect refused before it dials stay in the unit tier: nothing is dialled), except the rows of
§7 that have no counterpart; the JavaScript, JVM and Go suites' additions are here too. 126 tests:
44 unit, 82 integration.

**Against nats-server 2.15.3** (`InteropTests.swift`, 8 tests, each starting its own server; all
run on darwin-arm64 with the binary on `PATH`, Homebrew's): `theRoundTripAgainstNatsServer` (INFO,
a wildcard subscription, a request answered by a task's responder through the server, the 503 of
a request nobody subscribed to: Python's asyncio interop test),
`aResponderOnAnotherConnectionAnswersARequester` (Python's synchronous one),
`headersAndAReplySubjectCrossNatsServer`, `aQueueGroupGetsOneCopyPerPublicationFromNatsServer`,
`unsubscribeAfterACountIsHonouredByNatsServerAndTheClient`,
`requestManyCollectsEveryResponderOfNatsServer`,
`aPayloadAboveNatsServersMaxPayloadIsRefusedBeforeTheWire`,
`theConnectionEndsWhenNatsServerGoesAway`. The suite is compiled for macOS only (a server is a
process). It ran in the `swift-darwin-arm64` job with the tier forced to `ci` too (manual run
#913), whose host has Homebrew's nats-server on `PATH`; where a host has none it skips, naming the
ways to install one.

**Against the scripted server** (`Server.swift`, over WeidaTestSupport's `Peer`, a
Network.framework listener on a free loopback port: it routes, recording SUB, delivering a
publication to every matching subscription by its own sid, one copy per queue group, answering a
request nobody subscribed to with the 503 where the client negotiated it, honouring `UNSUB <sid>
<max>`, and recording every operation for the wire assertions): `ConnectionTests.swift` (33:
Python's `test_asyncio.py` and `test_sync.py` on one surface, and the JavaScript, JVM and Go
additions: closing a connection ends its pending waits, empty bytes arrive as empty bytes, an
unsubscribe does not wait behind a pending receive, a subject that is not UTF-8 reads back
unchanged, a cancelled request leaves the connection usable, a cancelled connect is tried once
and aborted), `CredentialsTests.swift` (15: a token, a user and password, a JWT on the CONNECT
line; signers that answer, answer from another task, refuse with and without a cause, answer what
cannot cross, answer an NKey without its key, stop, throw, are cancelled or never answer; a
signer serving one connect), `RefusalsTests.swift` (8). Those values are read through
out-pointers, in a statement after the call that wrote them.

**Against the scripted server speaking TLS** (it upgrades the connection in place after its INFO,
`Peer.start(tls:after:_:)`, which relays the connection to a TLS listener of its own; WeidaTestSupport's
`TLSMaterial`, certificates made with the openssl command line and identities imported into
memory): `TLSTests.swift` (14): trusted and untrusted authorities, an authority as a file, a
`SecCertificate`, a list and PEM with a file, the host and the options' server name, a certificate
for another name, no verification, a client identity the server asks for in all three forms
(`TLSIdentity.pem`, `.certificates` with a `SecKey`, `.identity` with a `SecIdentity`), its
absence, a key that is not a key, a missing authority file, verifying with no authority, and the
`.tlsRequired` of a client that gave none. The suite needs macOS 15 and openssl, skips without
them, and is compiled for macOS only.

**Under the thread sanitizer** (`swift test --sanitize=thread`, both tiers, nats-server on
`PATH`): 126 passed with no report in 11 of 12 runs of the whole suite, three of them with the
host's CPUs oversubscribed twice over by busy loops. The first run, made while the
`swift-darwin-arm64` job built on the same host, saw `aClientIdentityIsPresentedWhenTheServerAsksForOne`
fail with the library's `.handshakeTimeout` (its 15 s default, the step "the TLS handshake"): the
target reported the library's refusal as it should, and the exchange that did not finish within
15 s is the one between the library and the scripted TLS peer (Network.framework behind
WeidaTestSupport's relay, its verify block asking `SecTrustEvaluateWithError` about the client's
chain). It did not come back in the eleven runs after it, nor in three runs of the TLS suite
alone.

Not ported: the Python suite's wall-clock bound (`test_next_msg_times_out_rather_than_blocking_forever`
asserts the receive waited more than 0.2 s; `AGENTS.md` forbids it, and
`aReceiveWhoseTaskIsCancelledLosesNothing` keeps what it is about);
`test_the_gil_is_released_while_a_call_blocks`, `test_proactor.py`, `test_load.py`, the pickle
test, the surface tests, `test_the_same_connect_on_the_asyncio_surface` and the coroutine signer's
surface test (§7: no counterpart); the tests of a `TypeError` for an argument of the wrong type, a
port above 65535 and an unknown keyword, which do not compile; `test_a_payload_is_the_bytes_object_given`,
`test_message_bytes_are_one_object_per_message` and the `TlsConfig` value tests of anchors as a
path, a list or bytes and of its immutability, which a `Data` and a struct make a tautology (the
terms are built in `TLSTermsTests` and used in `TLSTests`); `test_a_subject_is_a_str_or_octets` and
`test_integers_are_held_to_their_c_type`, which the types refuse; and `test_empty_bytes_are_not_none`
and `test_milliseconds_round_not_truncate`, whose helpers WeidaCore's own tests hold
(`emptyBytesAreNotNone`, `millisRoundToTheNearestAndRefuseANegativeDuration`;
`aDurationIsWholeMillisecondsRoundedAndANegativeOneIsRefused` holds this target's `.configuration`
on top). Python's `test_an_nkey_signer_is_served_while_the_connect_is_awaited` is every signer
test here: a connect that returns is the proof.

## 9. Packaging

| Row | Verdict |
| --- | --- |
| The target links `libweida_full.a` through `CWeida`, as every target does; a program that imports `Weida`, `WeidaMQTT` and `WeidaNATS` links the archive once | present; `WeidaCombination` imports them all: `check.sh` checks it defines `weida_version` once and links no weida dynamic library, and runs it, printing `nats <version>` beside `weida <version>` |
| One archive serves weida and nats: `WeidaNATS.version` is `Weida.version` | present; `theLibraryIsTheVersionWeidaReports`, the combination |
| The combination's nats part needs no server: options validated by the library, the matcher, a refusal's record read through the same archive, a signer's queue, and connects refused before they start | present; `Sources/WeidaCombination/NATSPart.swift` |
| One line in `Package.swift`'s `protocols` makes the product, the target, the test target and the combination's dependency; the CI job finds all of it with no edit | present; `.zeughaus-ci/swift-darwin-arm64.sh` unchanged |
| macOS 13 and up | present; the tests run on darwin-arm64 (the TLS suite from macOS 15, which imports PKCS#12 into memory) |
| iOS 16 and up, devices and the simulator | present for building and linking: `check.sh ios` builds the scheme `Weida-Package` with the target and its tests for both; absent for running, as for every target |
| A published release | the package's, as for every target ([weida-swift.md](weida-swift.md) §5); no target has a release of its own |

## 10. What is not mapped

| C ABI | Verdict |
| --- | --- |
| `weida_nats_connection_connect` and `_connect_tls` | both mapped, by `ConnectOptions.tls`: nil is the plain connect, terms the TLS one (the library's "handing over terms is asking for TLS") |
| `weida_nats_connection_options_set_credentials_none` | absent: options are built fresh for every call, and a fresh handle's form is none |
| `weida_nats_connection_options_credentials_kind` | absent from the API: the form a C caller reads back from options it built; the target's tests read it (`theCredentialFormIsTheOneGiven`), and a struct is read back by reading it |
| `weida_nats_headers_len` | absent: a block the target builds from a `[Header]`, whose length is the array's (`aHeaderBlockIsBuiltFromTheEntriesAndANulIsRefused` reads it) |
| `weida_nats_header_block_status` | present as `Message.status`, which `weida_nats_message_status` reads for the same block |
| `weida_nats_header_block_find` | present as `Message.header(_:ignoringCase:)`, a search of the copied-out `headers` (`WeidaMQTT`'s `subscriptions_find` likewise) |
| `weida_nats_last_error_*` | present inside `NATSError(status:)` (§2) |
| `weida_nats_poll` | refused (§2): Dispatch waits |

## 11. Sources

`Package.swift`; `crates/swift/weida/Sources/WeidaNATS/` (`Library.swift`, `Errors.swift`,
`Values.swift`, `Options.swift`, `Connection.swift`, `Subscription.swift`, `Signer.swift`);
`crates/swift/weida/Tests/WeidaNATSTests/`; `crates/swift/weida/Tests/WeidaTestSupport/`;
`crates/swift/weida/Sources/WeidaCore/` (its `README.md`: the target contract; `Queue.swift`,
`Wait.swift`, `Handle.swift`, `TLS.swift`, `Values.swift`);
`crates/swift/weida/Sources/WeidaCombination/NATSPart.swift`;
`crates/weida-full-c/include/weida_nats.h`; `crates/swift/weida/check.sh`, `develop.sh`;
[nats-c.md](nats-c.md), [../c/nats.md](../c/nats.md), [nats-py.md](nats-py.md),
[nats-js.md](nats-js.md), [nats-jvm.md](nats-jvm.md), [nats-beam.md](nats-beam.md),
[nats-go.md](nats-go.md), [mqtt-swift.md](mqtt-swift.md), [weida-swift.md](weida-swift.md),
[nats.md](nats.md).
