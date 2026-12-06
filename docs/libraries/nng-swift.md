# NNG for Swift (`WeidaNNG`, against the C ABI `libweida_nng` and the Python package `weida_nng`) — feature parity

## 1. What a row means

The product and module `WeidaNNG` of the Swift package at the repository root (`Package.swift`,
its sources in `crates/swift/weida/Sources/WeidaNNG/`) is Swift over `weida_nng.h`, calling the
functions of `libweida_nng` in `libweida_full.a` through the C module `CWeida`, the XCFramework
every target of the package links ([weida-swift.md](weida-swift.md) §5): the Scalability
Protocols of `crates/nng/weida-nng` for Swift, over its C ABI ([nng-c.md](nng-c.md),
[../c/nng.md](../c/nng.md)). It has two references, and every row is read against both:

- the **C ABI**: every function of `weida_nng.h` is mapped here or has a row in §11 saying why
  not;
- the **Python package** `weida_nng` ([nng-py.md](nng-py.md)), which is the API reference: its
  classes, methods and options are here in Swift's idiom (`async throws` on every method that
  waits, cancellation of the waiting task as the caller's own timeout, final classes with
  `close()` and release with the last reference, one `NNGError` with a `Kind` per Python
  exception class, a struct of options with Python's keywords, an `AsyncSequence` of pipe events
  the caller answers), and every deliberate difference is a row of §8.

The protocol-level parity against NNG itself is [nng.md](nng.md) and is not repeated. The
JavaScript, JVM, BEAM and Go packages ([nng-js.md](nng-js.md), [nng-jvm.md](nng-jvm.md),
[nng-beam.md](nng-beam.md), [nng-go.md](nng-go.md)) took the same decisions where Swift has the
same reasons, and this document says where; Go's is the closest in shape. Verdicts are
**present** (with the test), **refused** (with the reason) or **absent** (with the reason); there
is no "partial".

The infrastructure the target shares with `Weida` and the other protocol targets (handles, waits
on `DispatchSource` read sources, the record of a failure, request queues, the PEM TLS helpers,
values crossing into C) is the target `WeidaCore`; its `README.md` is the target contract. It
holds here unless a row below says otherwise. The target's layout, conventions, test style and
this document's shape are the reference target `WeidaMQTT`'s ([mqtt-swift.md](mqtt-swift.md)).

The tests are the test target `WeidaNNGTests` (`crates/swift/weida/Tests/WeidaNNGTests/`), in
swift-testing over `WeidaTestSupport`: 51 in the unit tier (`UnitTests.swift`: the error
vocabulary, the options and the option table, values, TLS terms without certificates, the
surface and the context; no OS socket, no file, no process) and 94 in the integration tier, the
suites enabled by `WEIDA_INTEGRATION=1` (`SocketTests.swift`, `ContextTests.swift`,
`LifecycleTests.swift`, `PipeTests.swift`, `RawTests.swift`, `RefusalTests.swift`,
`TLSTests.swift` between two sockets of this target over `tcp://`, `tls+tcp://`, `ipc://` and
`inproc://`; `InteropTests.swift`, six against the NNG C library; `HeaderTests.swift`, which
reads the header). No test has a time limit and none asserts a wall-clock bound (`AGENTS.md`);
the CI job's budget is the hang guard. Swift releases an object after its last use, not at the
end of its scope, and a released socket closes, so every test holds what it uses with a `defer`
that closes it (the lesson of the BEAM and Go packages' tests, [nng-beam.md](nng-beam.md) §5).

**Which peer for the interop.** The NNG C library through **pynng 0.9.0 over NNG 1.11.0**, the
peer of the Python, JavaScript, JVM, BEAM and Go suites, run as a subprocess:
`InteropTests.swift` writes the JavaScript package's `test/integration/pynng-peer.py` (one
scenario per run) to a temporary file, as the JVM package does, and runs it under `uv run
--offline --no-project --with pynng python`. `--offline` keeps the suite off the network: pynng
comes from uv's cache, which `uv run --no-project --with pynng python -c "import pynng"` fills.
Where uv or a cached pynng is absent (the CI, plan README §5 answer 4), every interop test skips
naming that command. A peer that exits with a failure ends the wait of this side with its
standard error rather than leaving it hanging. The versions are asserted, not assumed
(`theCLibraryIsTheOneThisTestClaims`).

### 1.1 How the target is built

| File | What it holds |
| --- | --- |
| `Library.swift` | the module documentation, `Lib` (the library as WeidaCore sees it), `Handle`, `check`, `pending`, `version` |
| `Errors.swift` | `NNGError` with its `Code` (28 codes) and `Kind` (27 kinds), the table of the kinds, `PipeEventsStopped` |
| `Values.swift` | the constants, `SPProtocol`, `Role`, `Broadcast`, `Message`, `PipeInfo`, `Scope`, `NNGOption` |
| `Options.swift` | `SocketOptions`, `EndpointOptions`, `AuthMode`, `TLS` and `TLSIdentity` (WeidaCore's under the target's name) |
| `Context.swift` | `Context` |
| `Socket.swift` | `SocketKind` (the table of a socket type's C functions), `Socket` (the surface every socket type has), `SocketContext` |
| `Sockets.swift`, `Raw.swift` | the eleven socket types, the three context types and the twelve tables; `RawSocket`, `device` |
| `Pipes.swift` | `PipeEvents`, `PipeEventKind`, `PipeEvent` |

The C ABI writes the surface of every socket type once per type (`weida_nng_<t>_socket_dial`,
`..._listen`, `..._pipe_infos`, ...: docs/c/nng.md, "Decisions this mapping took"). The target
writes it once: `Socket`, the class every socket type is a final subclass of, calls the type's
functions through a `SocketKind`, whose entries are the type's C functions themselves (every
handle of the header is an `OpaquePointer` in Swift, so the twelve types' functions have one
Swift type each). A subclass adds the methods of what its protocol does, each one line over its
type's C functions and the base class's `receive`, `send`, `trySend` and `broadcast`; NNG's
direction table is the subclasses' methods, so a call a protocol lacks does not compile.

Every fallible C function is called with `timeout_ms = 0` in a synchronous Swift function that
reads the thread's record of a failure right after the call (`NNGError(status:)`), before
anything can suspend and move the task to another thread. What a call hands out and the target
only reads (a message's bytes, a pipe's facts, a dialler's URL, a subscriptions snapshot, a
broadcast's counts, the options read back, the option table) is copied into Swift values in the
call that made it and dropped. A value the target builds (socket options with their TLS terms,
endpoint options, a context configuration, a raw message) is built from all of its fields for the
call that needs it and dropped after it. Each value read through an out-pointer is read in a
statement after the call that wrote it.

## 2. Functions

| C ABI | Swift (`WeidaNNG`) | Python | Verdict |
| --- | --- | --- | --- |
| `weida_nng_context_config_*`, `_owned_with`, `_drop` | `Context(maxSockets:workerThreads:closeBudget:)` (nil the library's default; a negative count or duration `.invalidArgument`), `close()` | `Context(max_sockets=, worker_threads=, close_budget=)` | present; `aContextReadsItsConfigurationBack`, `theDefaultsAreTheLibrarys`, `theCountsAreNotNegative`, `aNegativeCloseBudgetIsRefusedNotAPanic` |
| `weida_nng_context_owned` | `Context.owned(workerThreads:)`: 0 is the library's refusal, `.invalidValue` | `Context.owned(**kw)` | present; `ownedIsTheConstructorWithItsWorkerThreads`, `aContextOfNoWorkerThreadsIsRefusedByTheLibrary` |
| — | `Context.current()` (`.state`), `Context.sharing(_:)` (`.notSup`) | `Context.current()`, `Context.sharing(other)` | present, refused as in Python; `theAmbientReactorIsAbsent`, `sharingAReactorIsRefusedWithAReason` |
| `weida_nng_context_socket_count`, `_is_closed`, `_max_sockets`, `_worker_threads`, `_close_budget_us`, `_max_inproc_name_bytes` | `socketCount` (throwing), `isClosed`, `maxSockets`, `workerThreads`, `closeBudget`, `maxInprocNameBytes`; the configuration copied out when the context is made | `Context` properties | present; `aContextReadsItsConfigurationBack`, `aShutdownReportsTheSocketsStillOpenAndRefusesNewOnes` |
| `weida_nng_context_shutdown` and its op | `shutdown() async throws -> Int`: the sockets still open when the budget ran out; consumes the handle (R6); a second call answers the first's number (`.closed` while the first still waits, or after a cancelled one); a socket made afterwards is `.objectClosed` | `await ctx.shutdown()`, `sync.Context.shutdown()` | present; `aShutdownReportsTheSocketsStillOpenAndRefusesNewOnes`, `aShutdownWithEverySocketClosedReportsNone`, `aClosedContextHasNoShutdownLeft`, `aCancelledShutdownIsTriedOnceAndAbandoned`, the combination |
| the eleven `weida_nng_<t>_socket_new` | `ReqSocket(_:options:)`, `RepSocket`, `PushSocket`, `PullSocket`, `PubSocket`, `SubSocket`, `Pair0Socket`, `Pair1Socket`, `SurveyorSocket`, `RespondentSocket`, `BusSocket` (nil options are NULL, the defaults) | the eleven classes | present; `aSocketReportsItsProtocolAndName`, every test of `SocketTests.swift` |
| `_dial`, `_dial_with` and the dial op | `dial(_:options:) async throws -> String`: returns once the peer's protocol header arrived, with the URL; the dialler handle is dropped (it keeps redialling) | `dial(url, options)` | present; every exchange, `aDiallerTakesEndpointOptionsToo`, `aWrongProtocolPairingIsRefusedByTheDial`, `nothingListeningIsARefusedConnection` |
| `_listen`, `_listen_with` and the listen op | `listen(_:options:) async throws -> String`: the endpoint actually bound | `listen(url, options)` | present; `aWildcardListenReportsThePortItGot`, `aListenerWithAReceiveLimitOfItsOwnEndsAConnectionThatExceedsIt`, `aSecondListenerOnOneAddressIsInUse` |
| `_dial_nonblocking` | `dialNowait(_:) throws -> String` | `dial_nowait` | present; `aDialThatDoesNotWaitFindsItsPeerLater`, `aRefusedTransportCarriesTheReasonAndItsNNGName` |
| `_pipe_count`, `_pipe_infos`, `weida_nng_pipe_infos`, `weida_nng_pipe_info` | `pipeCount` (throwing), `pipes() throws -> [PipeInfo]`, a snapshot in id order: `id`, `role` (`.dial`, `.listen`), `peer: SPProtocol?`, `url`, `localAddr`, `remoteAddr` (`String?`), `uid`, `gid`, `pid` (`UInt32?`, nil off `ipc://`), `tlsVerified: Bool?` (nil off `tls+tcp://`), `tlsCommonName`, `tlsAltNames` | `pipe_count`, `pipes()`, `PipeInfo` | present; `aPipeSaysWhoItIsAndWhereItGoes`, `anIPCPipeCarriesThePeerCredentialsTheKernelReported`, `thePipesOfASocketAreASnapshotInIDOrder`, `aListenerThatAsksForAClientCertificateSeesIt` |
| `_protocol` | `protocol: SPProtocol` (throwing; `name` is `"req"`, `"pair0"`, ...) | `protocol` | present; `aSocketReportsItsProtocolAndName` |
| `_close`, `_drop` | `closeSocket()` (`nng_close`: every wait ends `.objectClosed`), `close()` (releases the handle, its gate first), `isClosed` | `close()`, `drop()` | present; `aClosedSocketSaysSoRatherThanHanging`, `aClosedSocketSaysSoOnEveryCallThatWaits`, `aCloseEndsTheWaitOfASuspendedTaskWithClosed`, `aClosedHandleRefusesUseWithClosed`; a deliberate difference, §8 |
| `_send` and the send op (REQ, REP, PUSH, PAIR v0/v1, SURVEYOR, RESPONDENT) | `send(_ body: Data) async throws` | `send(body)` | present; every exchange |
| `_try_send` (PUSH, PAIR v0/v1) | `sendNowait(_:) throws`, `.timedOut` when no peer can take it now | `send_nowait` | present; `workReachesAPullerAndAPushWithoutOneTimesOut`, `aPairTalksBothWays`, `aMessageTakenByACancelledReceiveIsReadByTheNextOne` |
| `_send` of PUB and BUS (two out-parameters) | `send(_:) throws -> Broadcast`, never waiting, so not `async` | `send`, `send_nowait` → `Broadcast` | present; `aSubscriberIsSentOnlyWhatItAskedFor`, `aPublicationWithNoSubscriberReachesNobodyAndSucceeds`, `aBusMessageReachesEveryDirectlyConnectedPeer` |
| `_recv`, `_recv_fd` | `recv() async throws -> Data` | `recv()` | present; every exchange, `aCancelledReceiveLeavesTheSocketUsable`, `twoTasksMayUseOneSocketAtOnce` |
| `_recv` at timeout 0 (PULL, SUB, PAIR v0, BUS) | `recvNowait() throws -> Data`, `.wouldBlock` (kind `EAGAIN`) when nothing is queued | `recv_nowait` | present; `aReceiveThatWouldBlockIsNNGsEAGAIN`, `twoTasksMayUseOneSocketAtOnce`, `aRawPubSendsToEveryPipeOrAllButOne` |
| `weida_nng_sub_socket_subscribe`, `_unsubscribe`, `_subscriptions`, `weida_nng_subscriptions`, `_discarded` | `subscribe(_:)`, `unsubscribe(_:)` (`.noEnt` for a prefix not held), `subscriptions: [Data]`, `discarded` (throwing); and `SocketOptions.subscribe` | the same | present; `aSubscriberIsSentOnlyWhatItAskedFor`, `subscriptionsAreHeldUntilCancelled`, `aPublicationFromTheCLibraryIsFilteredByThisSubscriber` |
| `_dropped` (REP, RESPONDENT), `_discarded_late` (SURVEYOR), `_dropped_over_ttl` (PAIR v1) | `dropped`, `discardedLate`, `droppedOverTTL` (throwing) | the same | present; `theCountersTheLibraryKeepsStartAtZero` |
| `_resend_time_us` (REQ), `_survey_time_us` (SURVEYOR), `_max_ttl` (PAIR v1) | `resendTime`, `surveyTime` (`Duration`), `maxTTL` (throwing) | — | present, an addition (as JavaScript's, the JVM's and Go's; Python's §6 lists them absent); `theReadingsOfTheProtocolsAreTheOptionsInForce` |
| `weida_nng_<c>_ctx` (REQ, REP, SURVEYOR, RESPONDENT), `_context` | `context()` → `ReqContext`, `ReplyContext` (REP and RESPONDENT), `SurveyContext`: `id` (throwing), `send(_:) async throws`, `recv() async throws -> Data`, `close()` (`nng_ctx_close`); a context keeps the socket it was opened on | `context()`, the same three classes | present; `ContextTests.swift` (all), `aContextObjectIsNamedAndCounted`, `aCancelledReceiveOnAContextLeavesItUsable`, `closingAContextEndsItsWaitWithClosed` |
| `_implicit_context` | `implicitContext()` | — | present, an addition (as JavaScript's, the JVM's and Go's); `theImplicitContextIsTheOneTheSocketsOwnSendAndRecvUse` |
| `weida_nng_raw_socket` (`_open`, the endpoint surface, `_recv`, `_send`, `_send_to`, `_send_to_all`, `_send_to_all_excluding`) | `RawSocket(_:protocol:options:)`: `send(_ message:) async throws -> UInt32` (the pipe the protocol chose), `send(_:to:) async throws`, `sendToAll(_:) throws -> Broadcast`, `sendToAll(_:excluding:)`, `recv() async throws -> (pipe: UInt32, message: Message)` | `RawSocket`, `recv()` → `(pipe, Message)` | present; `RawTests.swift` (all eight) |
| `weida_nng_device` and its op | `device(_:_:) async throws -> (forwarded: UInt64, dropped: UInt64)`; cancelling the task stops the forwarding | `device(first, second)` → `(forwarded, dropped)` | present; `aDeviceForwardsARequestAndItsAnswerBetweenTwoRawSockets`, `aDeviceRefusesProtocolsThatDoNotPair`, `aDeviceStopsWhenItsTaskIsCancelled` |
| `weida_nng_pipe_queue`, `weida_nng_pipe_event`, `_notify`, `_set_bound_ms`, `_dropped` | `pipeEvents(bound:) throws -> PipeEvents`: an `AsyncSequence` of `PipeEvent`, `setBound(_:)`, `dropped`, `close()`; `PipeEvent`: `kind` (`.addPre`, `.addPost`, `.remPost`), `pipe`, `isAnswered`, `accept()`, `reject(_:)`, `close()` (§5) | `pipe_events(bound=)`, `PipeEvents`, `PipeEvent` | present; `PipeTests.swift` (the thirteen tests of the gate), the combination |
| `weida_nng_socket_options` (19 setters, `_set_tls`, `_validate`, the getters) | `SocketOptions` (§6), `validate()`, `resolved()` (validated and read back from the library) | `SocketOptions(**kw)` | present; `OptionTests` |
| `weida_nng_socket_options_validate_for` | every socket validates its options for its protocol when it opens | — | present by construction (the library runs it in `_new`); `aBufferAProtocolDoesNotHaveIsRefusedWhenTheSocketOpens` |
| `weida_nng_endpoint_options_new`, `_with_recv_max_size`, `_drop` | `EndpointOptions(recvMaxSize:)` (nil the socket's, 0 unlimited) | `EndpointOptions(recv_max_size=)` | present; `endpointOptionsAreAReceiveLimitOrTheSockets` (it reads the limit back with `_recv_max_size`), `aListenerWithAReceiveLimitOfItsOwnEndsAConnectionThatExceedsIt`, `anUnlimitedEndpointIsZero`, `aDiallerTakesEndpointOptionsToo` |
| `weida_nng_tls_config` (`_new`, `_set_auth_mode`, `_set_ca_pem`, `_set_cert_pem`, `_set_key_pem`, `_set_server_name`, `_validate`, `_drop`) | `TLS(ca:caPEM:caFiles:identity:serverName:authMode:)`, `validate(listening:)`; `AuthMode` `.none`, `.optional`, `.required` (the default); the certificates and key turned into PEM by WeidaCore's `anchorsPEM` and `identityPEM` (§7) | `Tls(ca, cert=, key=, server_name=, auth_mode=)`, `AuthMode` | present; `TLSTests.swift` (all nine), `ValueTests`' TLS tests |
| `weida_nng_message_from_parts`, `_header`, `_body`, `_drop` | `Message(_ body:header:)`, `Equatable`; built from parts for each raw send and copied out of each raw receive | `Message(body, header=)` | present; `aMessageIsAHeaderAndABody`, `aMessageRoundTripsThroughTheLibrary`, `aMessageGoesOutHeaderFirst` |
| `weida_nng_option_count`, `_name`, `_scope`, `_is_honoured`, `_honoured_by`, `_note`, `_check`, `_lookup`, `_require_honoured` | `NNGOption.all` (the 50 rows: `name`, `scope`, `honoured`, `note`, `refusal`, `honouredBy`), `NNGOption.named(_:)`, `NNGOption.requireHonoured(_:)` | `OPTIONS`, `option()` | present; `theOptionTableAnswersForEveryNameItCarries`, `theTableIsTheLibrarysFiftyRowsHonouredAndRefused`, `aNameNNGDoesNotHaveIsNotInTheTable`, `aRefusedOptionSaysWhy`; `requireHonoured` an addition |
| `weida_nng_protocol_count`, `_at` | `SPProtocol.allCases`, `SPProtocol(name:)`, held to the library's protocols by the tests | `PROTOCOLS` | present; `theProtocolNamesAreTheElevenTheLibraryHas`, `theProtocolConstantsAreTheWireValues`, `everyProtocolOfTheHeaderHasAName` |
| `weida_nng_version`, `weida_nng_strerror` | `WeidaNNG.version`, `NNGError.Code.description` | `version()` | present; `everyCodeIsTheHeadersCodeWithItsDescription`, `anUnknownCodeIsAnUnknownError`, the combination |
| `weida_nng_last_error_message`, `_condition` | not called by a caller: `NNGError(status:)` reads them right after the failing call, into `message` and `condition` | read by `_errors.error` | present by construction; `aRefusedTransportCarriesTheReasonAndItsNNGName`, `theABICodesAreNotConfusedWithAnEarlierFailure` |
| the constants (R7) | Python's ten: `defaultMaxSockets`, `defaultMaxPipes`, `defaultRecvMaxSize`, `maxQueueDepth`, `nngMaxTTL`, `specMaxTTL`, `maxAddrLen`, `defaultCloseBudget`, `defaultSurveyTime`, `defaultResendTime` (durations as `Duration`); and `defaultHandshakeTimeout`, `pipeQueueCapacity`; the enumerations as Swift enums (`SPProtocol`, `Role`, `Scope`, `AuthMode`, `PipeEventKind`) and `NNGError.Code` | the ten | present; `theDefaultsAreTheLibrarysOwnNumbers`, `theRolesScopesAndEventKindsAreTheLibrarysConstants`, `theAuthModesAreTheLibrarysNumbers`, `everyStatusCodeOfTheHeaderHasAKind` |
| the `_fd` functions, `weida_nng_poll` | not exposed: a waiting task suspends on a `DispatchSource` read source over a duplicate of the descriptor (§4) | `fileno()` on each handle | refused: a task waits by suspending, not on a descriptor |
| the ops (`*_op`) | not exposed: a method starts its op, waits, and drops it with `defer` | `Op`, internal | refused: an op is the C caller's way to wait |

Every handle class (`Context`, the twelve socket types, the three context types, `PipeEvents`,
`PipeEvent`) has `close()`, which releases its handle at once; a second `close()` does nothing,
and one never closed is released when its last reference goes (WeidaCore's `Handle`; a socket's
`deinit` closes its gate first). A call holds the handle's lock for its C call only, and a closed
handle answers `.closed` without calling C; closing a handle ends the waits suspended on it, in
any task, with `.closed`. A context keeps the socket it was opened on. Present;
`everyHandleTypeHasClose`, `aClosedHandleRefusesUseWithClosed`,
`aClosedContextRefusesASocketWithClosed`, `aCloseEndsTheWaitOfASuspendedTaskWithClosed`,
`closingAContextEndsItsWaitWithClosed`, `aClosedSocketClosesItsGateFirst`,
`aReleasedSocketClosesItsGateToo`.

## 3. Errors

A failure is an `NNGError`, one `Error` type:

- `code`: the library's positive code as an `NNGError.Code`, the 23 variants named for the C
  constants (`.state`, `.timedOut`, `.objectClosed`, ..., `.sysErr`), then the ABI's `.again`,
  `.intr`, `.inval`, `.closed`, `.panic`; a struct of static members as Foundation's
  `URLError.Code` is, so a code of a newer library is a value too; its `description` is
  `weida_nng_strerror`, its `kind` the kind of a failure of it;
- `kind`: what failed, **the name of the Python package's exception class for it** as an
  `NNGError.Kind`, whose `rawValue` is the class name, which is NNG's errno: `.state`
  (`"ESTATE"`), `.timedOut` (`"ETIMEDOUT"`), `.peerAuth` (`"EPEERAUTH"`), ... (23),
  `.invalidArgument`, `.closed`, `.panic` for the ABI's own codes, and `.nngError` for a code this
  target does not know;
- `message`: the library's text without its `NNG_E...: ` prefix (Python's `cause`), the code's
  description when it has none;
- `condition: String?`: NNG's name for the failure (`"NNG_ESTATE"`), nil for the ABI's own codes
  and a failure the target found itself (Python's `condition`);
- `cause: (any Error)?`: for a dial or listen whose pipe the gate refused because its loop went
  away, why (§5, Python's `__cause__`).

`description` is the library's text again, `weida_nng: NNG_ESTATE: no request is outstanding`.
Python's `except weida_nng.ESTATE` is `catch let failure as NNGError where failure.kind ==
.state`. Two errors are equal in everything but `cause`. The mapping is Python's `_errors`: the
19 variants NNG names as NNG names them, the four named like ABI codes as NNG's names
(`WEIDA_NNG_EOBJECT_CLOSED` `ECLOSED`, `_EINVALID_VALUE` `EINVAL`, `_EWOULD_BLOCK` `EAGAIN`,
`_EINTERRUPTED` `EINTR`), and the ABI's `EAGAIN` `ETIMEDOUT`, `EINTR` `EINTR`, `EINVAL`
`InvalidArgument`, `ECLOSED` `Closed`, `EPANIC` `Panic`. The case names are Swift's spelling of
the codes' (`.objectClosed`, `.invalidValue`, `.wouldBlock`, `.interrupted` for the four), the
class names their raw values. Python fails its import on a `WEIDA_NNG_E*` constant with no
class; here every constant is named in `Errors.swift`, so one the library removes fails the
build, and `everyStatusCodeOfTheHeaderHasAKind` reads the header and holds every one to a kind,
so one it adds fails the integration tier. Present; `ErrorTests` (all thirteen), `HeaderTests`,
every refusal of `RefusalTests.swift`.

A `recvNowait` with nothing queued is NNG's `EAGAIN` (`.wouldBlock`, condition `NNG_EAGAIN`),
and a socket's `recvTimeout` or `sendTimeout` running out is the library's `ETIMEDOUT`
(`.timedOut`); the caller's own wait giving up is not an `NNGError` but `CancellationError`,
Swift's convention (`aStalledReceiveBecomesAnErrorRatherThanAHang`,
`aCancelledReceiveLeavesTheSocketUsable`). The record is read for every negative status, the
ABI's codes included (the core records them too), so a library `EINVAL` reads its own text and
never an earlier failure's. A value the target refuses itself (a string with a NUL in it, a
negative duration or count, subscriptions on a socket that is no SUB, a second gate, a second
loop over a gate) is `.invalidArgument`, `.notSup` or `.state` with a message naming what, before
anything reaches C (`aNegativeValueIsRefusedNamingIt`,
`theABICodesAreNotConfusedWithAnEarlierFailure`,
`aSubscriptionOnASocketWithoutSubscriptionsIsRefusedByName`). A refusal of the library is its
own code and text: `.invalidValue` for a value no configuration can hold, `.notSup` naming the
NNG option a protocol does not have.

## 4. Waiting

| Behaviour | Verdict |
| --- | --- |
| No task blocks in C: every C call passes `timeout_ms = 0`, and a call that would block suspends its task on a one-shot `DispatchSource` read source over a duplicate of the descriptor: the op's for a send, a dial, a listen, a raw send, a device and a shutdown (WeidaCore's `Library.wait`), a socket's or a context's `_recv_fd` for a receive (`Handle.wait`), the queue's for the gate (`RequestQueue`) | present by construction; every integration test past its first `EAGAIN` |
| Every method that waits is `async throws`: `dial`, `listen`, `send` and `recv` of the sockets and contexts, `RawSocket.send`, `send(_:to:)` and `recv`, `Context.shutdown`, `device`, the pipe events' iteration; what never waits is not (`dialNowait`, `sendNowait`, `recvNowait`, PUB's and BUS's `send`, `sendToAll`, `pipes()`, `pipeEvents`, `closeSocket`) | present; `everySocketTypeHasTheMethodsOfWhatItsProtocolDoes` (the shapes as types, held by the compiler) |
| Cancelling the waiting task ends the wait after one last attempt, which returns what it yields and throws `CancellationError` otherwise, and the op is dropped: a send not yet queued is withdrawn, a dial or listen stops, a device stops, a shutdown is abandoned | present; `aCancelledReceiveLeavesTheSocketUsable`, `aDeviceStopsWhenItsTaskIsCancelled`, `aCancelledShutdownIsTriedOnceAndAbandoned` |
| A receive whose task is cancelled loses nothing, on every protocol: the take stays in flight in the library's handle and the next receive continues it, and a message taken in the last attempt is the receive's result (Python's kept-message buffer, [nng-py.md](nng-py.md) §9.3, is not needed: no message is ever taken without being returned, so nothing is given back) | present; `aMessageTakenByACancelledReceiveIsReadByTheNextOne`, `aCancelledReceiveLeavesTheSocketUsable`, `aCancelledReceiveOnAContextLeavesItUsable` |
| A task that is cancelled already tries once and does not wait | present; `aCancelledTaskTriesOnceAndDoesNotWait` |
| Two tasks may use one socket at once: a receive suspended on a socket does not hold it against a send; a task suspended in a receive does not stop another | present; `twoTasksMayUseOneSocketAtOnce`, `aTaskSuspendedInAReceiveDoesNotStopAnother`, `twoTasksRunTwoTransactionsOnOneSocketAContextEach` |
| Closing a handle ends the waits on it with `.closed` (B-403: as in JavaScript, the JVM, Go and the mqtt target, where Python and BEAM let such a wait outlive the drop); `closeSocket()` ends them with the library's `.objectClosed` | present; `aCloseEndsTheWaitOfASuspendedTaskWithClosed`, `closingAContextEndsItsWaitWithClosed`, `aClosedSocketSaysSoOnEveryCallThatWaits` |
| A `close()` that comes while a wait on the handle is waking does not deadlock (the Go wave's finding): WeidaCore's `Handle.close` drops the C handle under the lock, ends each waiter by cancelling its read source, whose own duplicate of the descriptor its cancel handler closes outside the handle's lock, and an attempt that runs under the lock either finishes before the drop or finds the handle closed | present by construction; `aClosedSocketClosesItsGateFirst`, `aCloseEndsTheWaitOfASuspendedTaskWithClosed`, the integration tier under the thread sanitizer (§9) |

## 5. Pipe events: the gate

| Behaviour | Verdict |
| --- | --- |
| The library's `PipeCallback` is the pipe-event queue (docs/c/nng.md, "The pipe-event queue"), here WeidaCore's `RequestQueue` as the package's request queues are (the mqtt target's authenticator): `socket.pipeEvents(bound:)` installs it on the socket (`_notify`) and returns the gate, an `AsyncSequence` of `PipeEvent`; the caller loops over it in a task of its own, so the queue is served while dials and listens wait, and answers each `addPre` question with `accept()` or `reject(_:)`, in the loop body or from another task; `addPost` and `remPost` are told (their events are answered already) | present; `anAddPreQuestionIsAnsweredAndThePipeIsToldOfAfterwards`, `anAnswerMayComeFromAnotherTask`, the combination |
| A rejected pipe never becomes one: the dial fails with `.peerAuth` whose text is the cause given to `reject` | present; `aRejectedPipeNeverBecomesOneAndTheDialSaysWhy` |
| A question nobody answers is rejected by the library when its bound runs out (`bound` is `defaultHandshakeTimeout` by default, Python's default; `setBound` changes it for later questions); an unanswered question never hangs | present; `aQuestionNobodyAnswersRejectsThePipeWhenItsBoundRunsOut` |
| An `addPre` event is answered once: a second answer, or an answer to a told event, is `.closed`; `isAnswered` says which | present; `anEventAnswersOnce` |
| The loop going away fails the gate closed: a loop that breaks or returns holding an unanswered question, whose body throws, or whose task is cancelled closes the queue, so the question it held is rejected (with a text naming why) and every later pipe too, and the dial's `.peerAuth` carries `cause`: `PipeEventsStopped` (WeidaCore's `ServingStopped`) or `CancellationError` | present; `aLoopThatStopsUnansweredRejectsWithItsCause`, `aLoopThatThrowsIsTheCause`, `aLoopWhoseTaskIsCancelledIsTheCause` |
| A socket has one gate until it is closed (another is `.state`); a gate is served by one loop (another iteration throws `.invalidArgument`); `close()` removes the gate from its socket, then drops the queue, which ends the loop without an error, and later pipes enter unasked; a second `close()` does nothing (and does not remove a later gate); the socket's `close()` and its release close its gate first | present; `aSocketHasOneGateUntilItIsClosed`, `aGateIsServedByOneLoop`, `closingTheGateEndsAWaitingLoopAndAdmitsLaterPipes`, `aClosedSocketClosesItsGateFirst`, `aReleasedSocketClosesItsGateToo` |

## 6. Options

`SocketOptions` is a struct of Python's nineteen keywords and `tls` as properties, in Python's
order, with an initializer whose arguments are those keywords. Every property is an optional
where Python's keyword is `None`, and nil is the library's default for every one of them, as
Python's `None` is: no zero value stands for a default, so no field is inverted and every value
Python can write, the impossible ones included, can be written here (Go's pointers and inverted
`NoSubPreferNew` have no counterpart). Durations are `Duration`, rounded to whole milliseconds;
a negative one, or a negative count, is `.invalidArgument` naming the property. The options are
judged where they are built: `validate()` builds them with every setter and the TLS terms and
runs `weida_nng_socket_options_validate`, every socket does the same when it opens (and the
library validates them for its protocol), and `resolved()` returns them as the library holds
them, every default filled in and nil where the library holds none, so no default is typed twice
(Python reads its attributes back the same way).

| Python keyword | Swift property | Verdict |
| --- | --- | --- |
| `recv_max_size`, `send_depth`, `recv_depth` | `recvMaxSize: UInt64?`, `sendDepth`, `recvDepth: Int?` (0 a value: unlimited, a rendezvous) | present; `everyOptionIsReadBackAsWritten`, `zeroIsAValueWhereNoneAndZeroDiffer`, `recvMaxSizeIsSettablePerSocketAndBoundsAPeersDeclaration` |
| `send_timeout`, `recv_timeout`, `reconnect_min`, `reconnect_max`, `handshake_timeout`, `message_timeout`, `idle_timeout`, `resend_time`, `survey_time` (seconds) | `Duration?` | present; `aStalledReceiveBecomesAnErrorRatherThanAHang`, `aStalledSendBecomesAnErrorRatherThanAHang`, `millisecondsRoundNotTruncate`, `theConnectionBoundsDefaultToTheLibrarysOwnAndAreSettable`, `theReadingsOfTheProtocolsAreTheOptionsInForce` |
| `max_pipes`, `max_addresses`, `max_pipes_per_peer`, `max_tls_handshakes`, `max_ttl` | `Int?` | present; `everyOptionIsReadBackAsWritten`, `anImpossibleConfigurationIsRefusedAtConfigurationTime` |
| `sub_prefer_new=None` (true) | `subPreferNew: Bool?` | present; `theDefaultsAreTheLibrarysOwnNumbers`, `everyOptionIsReadBackAsWritten` |
| `subscribe` (a prefix or a list) | `subscribe: [Data]`, subscribed in order when a SUB opens; any other socket refuses them by name (`NNG_OPT_SUB_SUBSCRIBE`) before it opens, so it holds no place in the context | present; `aSubscriptionOnASocketWithoutSubscriptionsIsRefusedByName`, `aRefusedSocketDoesNotHoldAPlaceInTheContext` |
| `tls` | `tls: TLS?` | present; `everyOptionIsReadBackAsWritten`, `TLSTests.swift` |
| an option a protocol does not have (`send_depth` on REQ) | refused when the socket opens, `.notSup` naming `NNG_OPT_SENDBUF` | present; `aBufferAProtocolDoesNotHaveIsRefusedWhenTheSocketOpens` |
| an impossible value (a bound of 0 the library refuses, a depth past `MAX_QUEUE_DEPTH`, `max_ttl` 256, a reconnect ceiling under its floor) | `.invalidValue` (kind `EINVAL`) from `validate()`, `resolved()` or the socket | present; `anImpossibleConfigurationIsRefusedAtConfigurationTime` (all thirteen of Python's and Go's cases) |
| `EndpointOptions(recv_max_size=)` | `EndpointOptions(recvMaxSize:)` | present; §2 |
| `Context(max_sockets=, worker_threads=, close_budget=)` | `Context(maxSockets:workerThreads:closeBudget:)` | present; §2 |

## 7. TLS

`TLS` is the library's one `TlsConfig` for both roles, built for the call that needs it:
`weida_nng_tls_config_new`, the mode, the authorities joined into one PEM (`ca` through
WeidaCore's `anchorsPEM`, then each of `caPEM`, then each file of `caFiles`, read when the terms
are built), the identity (WeidaCore's `TLSIdentity`, as the target's `TLSIdentity`: `.certificates`
of `SecCertificate`s with an exportable `SecKey`, `.identity` of a `SecIdentity` and its chain, or
`.pem`; turned into PEM by `identityPEM`, decision 0047; the key's PEM wiped once the library
copied it), the server name; then `weida_nng_socket_options_set_tls` copies it and it is dropped,
which wipes the library's copy of the key. There is no default trust store. `AuthMode`'s raw
values are the library's constants, which are Python's numbers too, and its default is
`.required`, the library's, which needs a CA even on a listener, so a listener that asks no
client for a certificate says `.none` (the library's refusal reads "NNG_OPT_TLS_AUTH_MODE is
Required and no CA is configured"). PEM that holds no certificate is refused where the terms are
built (`.invalidValue`); a missing file is the read's own `CocoaError`. What the library cannot
change is that `TlsConfig::key_pem` is not wiped in the Rust crate (B-396). A server the dialler
does not trust, or one certified for another name, fails the dial with `.peerAuth`; a dialler
without the certificate a listener requires fails with the peer's alert (`CertificateRequired`)
in its message. Present; `TLSTests.swift` (all nine, with WeidaTestSupport's `TLSMaterial`, the
openssl command line's certificates imported into memory; macOS 15 and openssl, else they skip),
`ValueTests`' five TLS tests without certificates. A file that imports Network as well as
`WeidaNNG` writes `WeidaNNG.TLS`: Network's recent SDKs have a `TLS` of their own.

## 8. Deliberate differences from the Python package

| Python | Swift | Why |
| --- | --- | --- |
| two surfaces: `weida_nng` (asyncio) and `weida_nng.sync` (blocking, `PipeEvents.recv(timeout=)`, a blocking `device`), the sockets, contexts and stream twice | one: every method that waits is `async throws`, and concurrency is tasks | Swift's concurrency is `async`; a blocking surface would block a thread of the cooperative pool (as in the mqtt target, [mqtt-swift.md](mqtt-swift.md) §7). `test_sync.py`'s cases are the integration tests run from tasks of their own; `test_the_two_surfaces_talk_to_each_other`, `test_sync_is_a_submodule_under_both_spellings`, `test_the_top_level_classes_are_the_asyncio_surface`, `test_the_context_the_sockets_and_the_pipe_stream_differ_and_nothing_else`, `test_the_asyncio_methods_are_coroutines_and_the_sync_ones_are_not` (here `everySocketTypeHasTheMethodsOfWhatItsProtocolDoes`) have no counterpart |
| the sync surface's calls take no timeout; the socket's `recv_timeout` and `send_timeout` bound them | the caller cancels the waiting task (`CancellationError`), beside the socket's options (`.timedOut`) | Swift's one cancellation idiom; the library's bounds stay options (R4) |
| `socket.close()` is `nng_close`, `socket.drop()` releases | `closeSocket()` is `nng_close`, `close()` releases | `close()` releases the handle on every class of the package (as the JVM's `closeSocket()` and `close()`, Go's `CloseSocket()` and `Close()`) |
| `pipe_events()` as an async iterator and a blocking one, `next_event()`, `recv(timeout=)`; a cancelled `next_event` loses nothing | `PipeEvents`, an `AsyncSequence` over the package's request queue (WeidaCore's `RequestQueue`), served by one loop; the loop going away (its task cancelled included) fails the gate closed and is the dial's `cause` | the convention of the package's request queues (the mqtt authenticator, Go's `Serve`, BEAM's `weida_core:serve/6`): whoever serves the gate is the answering side, and a gate whose answerer is gone must not admit pipes. `test_a_cancelled_wait_for_an_event_loses_nothing` and `test_a_blocking_receive_with_a_deadline_times_out_and_keeps_the_queue` are replaced by `aLoopWhoseTaskIsCancelledIsTheCause`; `test_the_blocking_stream_is_an_iterator_on_a_thread_of_its_own` is every gate test, which serve from a task of their own |
| `PipeEvent.kind` `"add_pre"`, `"add_post"`, `"rem_post"`; `pipe` | `kind` → `.addPre`, `.addPost`, `.remPost` (`description` Python's spelling); `pipe` | an enum |
| `bound=None` (seconds) | `pipeEvents(bound: Duration = defaultHandshakeTimeout)`; `.zero` is the library's "reject every pipe at once" | a defaulted argument; unlike Go's zero value, no value is taken from the caller |
| 26 exception classes with `errno`, `cause`, `condition` | one `NNGError` with `code`, `kind`, `message`, `condition`, `cause` (§3) | Swift's errors are values of one type per domain; the class name is the `Kind`'s `rawValue`, the case name Swift's spelling of it |
| `InvalidArgument` is also a `ValueError`; a value of the wrong type a `TypeError` | `.invalidArgument`; a value of the wrong type does not compile | `test_the_abi_code_that_is_a_caller_s_mistake_is_a_value_error`, `test_a_str_is_not_a_payload`, `test_seconds_that_are_not_numbers_are_type_errors`, `test_tls_must_be_a_tls`, `test_a_message_takes_bytes_and_not_text`, `test_a_raw_socket_takes_messages_and_not_bodies` and the type checks of `test_options.py` and `test_surfaces.py` are the compiler's |
| a duration no clock can hold (negative, NaN, infinite, past the C type) is `EINVAL`, the library's class | a negative `Duration` or count is `.invalidArgument` naming the property; NaN and infinity do not exist, and the longest `Duration` is the longest milliseconds | the package's convention (WeidaCore's `millis`, as in the mqtt target and Go); the library's own refusals stay `.invalidValue` |
| `SocketOptions(**kw)` validated at construction and read back on every attribute | a struct, validated by `validate()` and by every socket before it opens, read back by `resolved()` | an initializer that throws for a value a property can still be set to would check nothing; the refusal still precedes the socket |
| `Tls.ca`, `.cert`, `.server_name`, `.auth_mode`, `.has_key` read back; PEM bytes or paths read at construction | the `TLS` value is the caller's struct; `caFiles` read when the terms are built; `SecCertificate`s and an identity as Security's types beside PEM | the package's TLS types (decision 0047); the line that builds the terms is the one that fails for a missing file |
| `PipeInfo.peer` a name or `None`; `uid`, `gid`, `pid`, `tls_verified` `None` off their transport | `peer: SPProtocol?`; `UInt32?`, `Bool?` | Swift's optionals |
| `socket.protocol` a string; `PROTOCOLS` a dict | `protocol: SPProtocol`, whose `name` is Python's string; `SPProtocol.allCases`, `SPProtocol(name:)` | an enum with its name; named `SPProtocol` because the Objective-C runtime Foundation re-exports has a class `Protocol` |
| `OPTIONS`, `option(name)` | `NNGOption.all`, `NNGOption.named(_:)` | static members rather than module-level names, which a parameter named `options` would shadow |
| a raw receive answers `(pipe, Message)`, a device `(forwarded, dropped)` | named tuples | Swift's tuples |
| `Message` and `Broadcast` compare with `==` | `Equatable` and `Hashable` | the same |
| PUB's and BUS's `send` and `send_nowait`, the same call | `send(_:) throws -> Broadcast`, not `async` | a broadcast never waits; a second name for it would be a second spelling |
| `__repr__` | `description` (`CustomStringConvertible`) on every value and handle; a closed handle says `(closed)` | Swift's string conversion |
| the counters and `pipe_count` raise `Closed` once dropped | throwing properties (`try socket.pipeCount`), `.closed` once released | the same, in Swift's form |
| an exception survives `pickle`; the GIL released while a sync call blocks; the Proactor fallback; no event loop in the process; Ctrl-C ends a blocked receive; `library_path()`, the loader rule | — | no counterpart: a Swift error is a value; no task waits in C (`aTaskSuspendedInAReceiveDoesNotStopAnother` keeps what the GIL test is about); Dispatch watches every descriptor; Swift has no ambient loop; a task is stopped by its cancellation, not a signal; the archive is linked statically (README §2 rule 4 of the plans). `test_proactor.py`, `test_load.py`, `test_an_exception_survives_pickling`, `test_a_blocked_thread_does_not_hold_the_gil`, `test_no_event_loop_*` and `test_ctrl_c_*` have no counterpart |
| `PAIR v1` has `send_nowait` and no `recv_nowait`; the raw socket has no `recv_nowait` | the same | kept as Python has it, as JavaScript, the JVM and Go do |
| `BusSocket.send_excluding`, `rebroadcast`; `implicit_context` | `implicitContext()` present; the BUS extras absent | as JavaScript, the JVM and Go: the BUS extras need a cooked BUS receive that names its pipe, which none of them has (§11) |

What the target adds over Python, each from the C ABI (the JavaScript, JVM and Go packages'
additions): `implicitContext()`, `resendTime`, `surveyTime`, `maxTTL`,
`Context.maxInprocNameBytes`, `Context.owned(workerThreads:)` as the C function it is,
`PipeEvents.setBound`, `NNGOption.requireHonoured`, `TLS.validate(listening:)`,
`SocketOptions.resolved()`, `NNGError.Code` and its `description`, `defaultHandshakeTimeout`,
`pipeQueueCapacity`, `Socket.isClosed`, and the `code` of a failure.

## 9. Test evidence

Every case of the Python suite has a Swift test, in the tier Python has it in, except the rows
of §8 that have no counterpart and the TLS values that need certificates, which moved to the
integration tier (the certificates are made by a process); the JavaScript, JVM and Go suites'
additions are here too. 145 tests (161 runs with the arguments): 51 unit, 94 integration.
Measured with Swift 6.4.2 and Xcode 27.2 on macOS 27.2, darwin-arm64: `develop.sh default` (51
passed, the integration suites skipped), `develop.sh ci` (uv's cache holding pynng 0.9.0: 145
passed, none skipped), the target's tests under the thread sanitizer (`swift test
--sanitize=thread`, both tiers), `develop.sh ios`, and the `swift-darwin-arm64` job at the
default tier and with the tier forced to `ci` (manual runs #901 and #902; the interop tests skip
there, B-400).

| Python | Swift |
| --- | --- |
| `tests/unit/test_errors.py` (16) | `ErrorTests` (13: the family and the variants for the parametrised `test_a_class_is_named_for_its_errno_and_exported`, the four names, the ABI's codes, the caller's timeout, the unknown code, the prefix, the record and its condition, the would-block, a refused transport, the earlier failure; `test_an_exception_survives_pickling` and `test_the_abi_code_that_is_a_caller_s_mistake_is_a_value_error` have no counterpart (§8), `test_a_success_is_returned` tests Python's internal `check`; and `anUnknownCodeIsAnUnknownError`) |
| `tests/unit/test_options.py` (17) | `OptionTests` (15: the table's four, the thirteen impossible configurations, the negative values, the connection bounds, the defaults, the read-back, zero as a value, the close budget, the worker threads, the counts, the endpoint options; `test_options_are_immutable_values` is a struct's, `test_tls_must_be_a_tls` and `test_a_duration_that_is_not_a_number_is_a_type_error` the compiler's, `test_one_prefix_or_a_list_of_them_is_a_subscription` is `subscribe: [Data]`) |
| `tests/unit/test_convert.py` (9) | `millisecondsRoundNotTruncate`, `theABICodesAreNotConfusedWithAnEarlierFailure` (a NUL in a URL), `aNegativeValueIsRefusedNamingIt`, `theServerNameIsAStringWithoutANUL`; the type checks are the compiler's (§8); empty bytes against none are WeidaCore's (`emptyBytesAreNotNone`) |
| `tests/unit/test_values.py` (16) | `ValueTests` (13), and in the integration tier `aCAAsPEMACertificateOrSeveralIsAccepted`, `everyFormOfAnIdentityServesAListener` and `theAuthoritiesAreReadFromFilesWhenTheTermsAreBuilt` (`test_a_path_is_read_when_the_object_is_built`), which need certificates; the immutability tests are a struct's |
| `tests/unit/test_surfaces.py` (16) | `SurfaceTests` (10: the direction table as the methods' types, contexts, the context's seven, every handle's `close()`, a closed handle, a closed context; the four about an event loop or a second surface have no counterpart (§8)) |
| `tests/unit/test_load.py` (3) | no counterpart: no loader (§8); the combination checks the version |
| `tests/integration/test_sockets.py` (13, the first over three transports) | `SocketTests` (20, the first over the same three transports: the thirteen; `test_sync.py`'s stalled receive and send, GIL case and subscription filter; a task cancelled before it waits, subscriptions held until cancelled, a dial that does not wait) |
| `tests/integration/test_contexts.py` (4) | `ContextTests` (6: the four, `test_sync.py`'s two transactions on one socket, the implicit context) |
| `tests/integration/test_lifecycle.py` (11) | `LifecycleTests` (12: nine of the eleven, `test_the_blocking_shutdown_is_the_same_answer` inside the first; `test_a_dropped_handle_is_closed_and_not_undefined` and `test_the_protocol_names_and_reprs` are the unit tier's `aClosedHandleRefusesUseWithClosed` and `aSocketReportsItsProtocolAndName`; and a closed context's shutdown, the protocols' readings, a closed context's wait, a cancelled shutdown) |
| `tests/integration/test_pipes.py` (11) | `PipeTests` (16: eight of the eleven, three replaced (§8: the cancelled wait and the blocking receive with a deadline by `aLoopWhoseTaskIsCancelledIsTheCause`, the blocking stream by every gate test, which serve from a task of their own); and the JavaScript and JVM packages' "closing the stream ends a waiting iteration" and "a dropped socket closes its stream first" (here both its `close()` and its release), an answer from another task, one loop per gate, a loop that stops, throws or is cancelled) |
| `tests/integration/test_raw.py` (9) | `RawTests` (8: seven of the nine, `test_the_blocking_device_and_raw_sockets_do_the_same_job` being every test of the file, `test_a_raw_socket_takes_messages_and_not_bodies` the compiler's; and `aMessageGoesOutHeaderFirst`) |
| `tests/integration/test_refusals.py` (10), `test_endpoints.py` (3) | `RefusalTests` (13: the ten and the three; "options are checked by type" is the compiler's) |
| `tests/integration/test_tls.py` (7) | `TLSTests` (9: the six; `test_the_same_exchange_on_the_blocking_surface` is every one of them; and the authorities read from a file, the CA forms, the identity forms) |
| `tests/integration/test_sync.py` (10) | seven: `aStalledReceiveBecomesAnErrorRatherThanAHang`, `aStalledSendBecomesAnErrorRatherThanAHang`, `aTaskSuspendedInAReceiveDoesNotStopAnother`, `twoTasksRunTwoTransactionsOnOneSocketAContextEach`, `aReceiveFilterOnTheSubscriberWorksFromTasksOfTheirOwn`, the round trip (every integration test runs on tasks), `aBufferAProtocolDoesNotHaveIsRefusedWhenTheSocketOpens`; `test_no_event_loop_is_running_while_this_suite_runs`, `test_the_two_surfaces_talk_to_each_other` and `test_ctrl_c_ends_a_receive_with_no_peer_and_no_deadline` have no counterpart (§8) |
| `tests/integration/test_proactor.py` (4) | no counterpart (§8) |
| `tests/integration/test_interop.py` (6) | `InteropTests` (6, all run in the acceptance) |
| Python's import check of the header | `HeaderTests` (4) |

**Against the NNG C library** (pynng 0.9.0 over NNG 1.11.0, `InteropTests.swift`, all six run
on darwin-arm64): `theCLibraryIsTheOneThisTestClaims`,
`aRequestFromTheCLibraryIsAnsweredByThisPackage` (REP bound, the C library dialling),
`aRequestFromThisPackageIsAnsweredByTheCLibrary` (REQ dialling),
`aPublicationFromTheCLibraryIsFilteredByThisSubscriber` (the prefix filter and the `discarded`
count asserted), `workPushedByThisPackageIsPulledByTheCLibrary`,
`aSurveyFromTheCLibraryIsAnsweredByThisRespondent`. REQ/REP in both roles and on both sides of
the bind; the rest in one role each, over loopback TCP. Not covered, as in Python, JavaScript,
the JVM and Go: PAIR v0, PAIR v1 and BUS against the C library, `ipc://` against it, and TLS
against it (every TLS test is this target on both sides).

Out-pointer reads (a broadcast's counts, a raw send's pipe, a raw receive's pipe, a device's
counts, a shutdown's number, a pipe's credentials, the options read back) are each a statement
after the call that writes them.

## 10. Packaging

| Row | Verdict |
| --- | --- |
| The target is one line of `Package.swift`'s `protocols` (`"NNG"`), which makes the product `WeidaNNG`, the target, the test target over `WeidaTestSupport` and the combination's dependency; it links `libweida_full.a` through `CWeida` with WeidaCore's system libraries | present; `Package.swift` |
| One archive serves weida, mqtt and nng: `WeidaNNG.version` is `Weida.version` | present; the combination |
| The combination's nng part needs no peer and no OS socket: a context on its own reactor, validated options, the option table, a REQ/REP round trip over `inproc://` whose pipe the replier's gate admits while the dial waits, a refused `ws://` dial's record read through the same archive, and the shutdown | present; `Sources/WeidaCombination/NNGPart.swift` |
| The CI: `swift-darwin-arm64` finds the target with no edit (`swift test` runs every test target), runs its unit tier on a push and both tiers on the nightly and a release tag, and builds it for iOS devices and the simulator (`check.sh ios`, every scheme) | present; manual runs #901 (default tier) and #902 (forced `ci` tier) |
| iOS | built for testing, never run (as every target); the interop and TLS suites are compiled for macOS only, since they start processes |
| A remote binary target | as the package's ([weida-swift.md](weida-swift.md), phase C of WP-80) |

## 11. What is not mapped

| C ABI | Verdict |
| --- | --- |
| `weida_nng_<t>_socket_dial`, `_listen` | present through `_dial_with` and `_listen_with`, which take NULL endpoint options as these do |
| `weida_nng_<t>_socket_options` (a socket's options read back) | absent, as in Python and Go: `SocketOptions.resolved()` reads back what the library makes of a value, and the socket's own readings (`resendTime`, `surveyTime`, `maxTTL`) are its getters |
| `weida_nng_endpoint` and its accessors (`_parse`, `_url`, `_transport`, `_transport_name`, `_host_kind`, `_host`, `_port`, `_ipc_path`, `_inproc_name`, `_tls_server_name`, `_has_wildcard_port`, `_enforces_recv_max_size`, `_drop`) | absent, as in Python, JavaScript, the JVM and Go: a URL is a string, `dial` and `listen` parse and refuse it, and a pipe's `url` is `_endpoint_url` of its endpoint |
| `weida_nng_dialer_id`, `_endpoint`, `_close`; `weida_nng_listener_id`, `_endpoint`, `_close` | absent, as in Python ([nng-py.md](nng-py.md) §6): `dial` and `listen` answer the URL and drop the handle; closing one endpoint without the socket is not offered |
| `weida_nng_message_new`, `_from_body`, `_clone`, `_len`, `_is_empty`, `_wire_len`, the four `_header_u32` functions, `_split_header_off_body`, `_encoded_len`, `_encode`, `_equals`, `weida_nng_declared_len` | absent, as in Python and the other packages: a `Message` is a header and a body, built from parts for each raw send; the header words are bytes the application reads and writes itself |
| `weida_nng_socket_options_clone`, `_reconnect_delay_us`, `_tls`, `_pipe_config` | absent: the `SocketOptions` value is the caller's copy, `resolved()` reads back what the library makes of it, and the library validates it for the protocol where the socket opens |
| `weida_nng_pipe_config` and its functions | absent, as in Python: the queue sizes a protocol derives from the options |
| `weida_nng_endpoint_options_set_recv_max_size`, `_recv_max_size` | `EndpointOptions` holds the limit and is built with `_with_recv_max_size` or `_new`; `_recv_max_size` is read by the unit test only |
| `weida_nng_tls_config_auth_mode`, `_has_ca`, `_has_cert`, `_has_key`, `_has_server_name` | absent: the `TLS` value holds them; `validate(listening:)` judges them for a role |
| `weida_nng_protocol_name`, `_wire_id`, `_peer`, `_can_send`, `_can_recv`, `_has_contexts`, `_has_buffers`, `_full_when_sending`, `_full_when_receiving`, `_require_contexts`, `_require_buffers`, `_require_direction` | absent, as in Python: the Swift classes are the direction table (a PUB has no `recv`), and an option a protocol lacks is refused where the socket opens |
| `weida_nng_option_refusal`, `weida_nng_refusal_reason` | present as each row's `refusal` (the text of `_check`, which names the reason) |
| `weida_nng_polyamorous_absent` | refused, as in Python: no option asks for polyamorous PAIR v1 |
| `weida_nng_bus_socket_send_excluding`, `_rebroadcast`, `weida_nng_bus_ingress_of` | absent, as in Python: a cooked BUS receive does not name its pipe; `RawSocket(context, protocol: .bus)` with `sendToAll(_:excluding:)` is a forwarder's shape |

## 12. Sources

`crates/swift/weida/Sources/WeidaNNG/` (§1.1), `crates/swift/weida/Sources/WeidaCore/` (its
`README.md`), `crates/swift/weida/Sources/WeidaCombination/NNGPart.swift`,
`crates/swift/weida/Tests/WeidaNNGTests/`, `crates/weida-full-c/include/weida_nng.h`;
[nng-c.md](nng-c.md), [../c/nng.md](../c/nng.md), [nng-py.md](nng-py.md), [nng-go.md](nng-go.md),
[nng-js.md](nng-js.md), [nng-jvm.md](nng-jvm.md), [nng-beam.md](nng-beam.md),
[mqtt-swift.md](mqtt-swift.md), [weida-swift.md](weida-swift.md), [nng.md](nng.md).

| Claim | Command | Result |
| --- | --- | --- |
| The tests and their tiers (§1, §9) | `swift test list --filter WeidaNNGTests`, the suites with `.enabled(if: integration)` apart | 51 unit, 94 integration |
| The recorded run (§9) | `crates/swift/weida/develop.sh ci` | 145 passed, 0 skipped (with uv's pynng) |
| The peer's versions (§1) | `uv run --offline --no-project --with pynng python -c "import pynng; print(pynng.__version__, pynng.ffi.string(pynng.lib.nng_version()).decode())"` | `0.9.0 1.11.0` |
