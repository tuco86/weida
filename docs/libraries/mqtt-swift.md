# MQTT 5 for Swift (`WeidaMQTT`, against the C ABI `libweida_mqtt` and the Python package `weida_mqtt`) — feature parity

## 1. What a row means

The product and module `WeidaMQTT` of the Swift package at the repository root (`Package.swift`,
its sources in `crates/swift/weida/Sources/WeidaMQTT/`) is Swift over `weida_mqtt.h`, calling the
functions of `libweida_mqtt` in `libweida_full.a` through the C module `CWeida`, the XCFramework
every target of the package links ([weida-swift.md](weida-swift.md) §5): the MQTT 5.0 client of
`crates/mqtt/weida-mqtt` for Swift, over its C ABI ([mqtt-c.md](mqtt-c.md), [../c/mqtt.md](../c/mqtt.md)).
It has two references, and every row is read against both:

- the **C ABI**: every function of `weida_mqtt.h` is mapped here or has a row in §10 saying why
  not;
- the **Python package** `weida_mqtt` ([mqtt-py.md](mqtt-py.md)), which is the API reference: its
  classes, methods and options are here in Swift's idiom (`async throws` on every method that
  waits, cancellation of the waiting task as its timeout, final classes with `close()` and release
  with the last reference, one `MQTTError` with a `Kind` per Python exception class, a struct of
  options with Python's keywords and defaults, an `AsyncSequence` of deliveries and of requests),
  and every deliberate difference is a row of §7.

The protocol-level parity against MQTT 5.0 itself is [mqtt.md](mqtt.md) and is not repeated. The
JavaScript, JVM, BEAM and Go packages ([mqtt-js.md](mqtt-js.md), [mqtt-jvm.md](mqtt-jvm.md),
[mqtt-beam.md](mqtt-beam.md), [mqtt-go.md](mqtt-go.md)) took the same decisions where Swift has
the same reasons, and this document says where; Go's is the closest in shape. Verdicts are
**present** (with the test), **refused** (with the reason) or **absent** (with the reason); there
is no "partial".

The infrastructure the target shares with `Weida` and the other protocol targets (handles, waits
on `DispatchSource` read sources, the record of a failure, request queues, the client TLS terms,
values crossing into C) is the target `WeidaCore`; its `README.md` is the target contract and
[weida-swift.md](weida-swift.md) §2 to §4 describe it. It holds here unless a row below says
otherwise. This target is the reference the other five Swift protocol targets copy.

The tests are the test target `WeidaMQTTTests` (`crates/swift/weida/Tests/WeidaMQTTTests/`), in
swift-testing: 62 in the unit tier (`UnitTests.swift`: kinds and the mapping, values, topics,
options, TLS terms, sessions, contexts, a connect refused before it starts; no socket, no file)
and 50 in the integration tier, the suites enabled by `WEIDA_INTEGRATION=1` (`InteropTests.swift`,
19 against rumqttd 0.20.0; `HardeningTests.swift`, `AuthTests.swift`, `TLSTests.swift` against
scripted peers on loopback, `Peer.swift`, with certificates made by the openssl command line in
the test; and `HeaderTests.swift`, which reads the header). No test has a time limit and none
asserts a wall-clock bound (`AGENTS.md`); the CI job's budget is the hang guard. Measured with
Swift 6.4.2 and Xcode 27.2 on macOS 27.2, darwin-arm64: `develop.sh default` and `develop.sh ci`
(rumqttd running: 112 passed, none skipped), the integration tier under the thread sanitizer
(`swift test --sanitize=thread`, 112 passed, no report), `develop.sh ios`, and the
`swift-darwin-arm64` job at the default tier and with the tier forced to `ci`.

**Which broker.** One: **rumqttd 0.20.0** on `127.0.0.1:21884`, the listener of
`crates/mqtt/weida-mqtt/tests/interop/rumqttd.toml`, as for the other packages. `Broker.up` probes
the port once, and the suite `InteropTests` is skipped with the command that starts one where
nothing answers. Every publish a test must receive is at QoS 1 (rumqttd 0.20.0 can drop a QoS 0
one when concurrent runs share it, B-401).

### 1.1 How the target is built

| File | What it holds |
| --- | --- |
| `Library.swift` | the module documentation, `Lib` (the library as WeidaCore sees it), `Handle`, `check`, `pending`, `version` |
| `Errors.swift` | `MQTTError` with its `Code` (24 codes) and `Kind` (55 kinds), the CONNECT, DISCONNECT, refused-feature and plain tables, `AuthenticatorStopped` |
| `Values.swift` | the constants, `QoS`, `RetainHandling`, `UserProperty`, `Message`, `Will`, `Subscription`, `Completion`, `Origin`, `Delivery`, `ServerLimits`, `SubscriptionRecord`, `Shared`, the topic functions |
| `Options.swift` | `TLS` and `TLSIdentity` (WeidaCore's terms under the target's names), `ConnectOptions` |
| `Context.swift`, `Client.swift`, `Events.swift`, `Session.swift`, `Auth.swift` | the handle classes: `Context`, `Client` (with `Resumption`), `Events` (with `Event`), `Session`, `Authenticator` and `AuthRequest` (with `AuthKind`) |

Every fallible C function is called with `timeout_ms = 0` in a synchronous Swift function that
reads the thread's record of a failure right after the call (`MQTTError(status:)`), before
anything can suspend and move the task to another thread. What a call hands out and the target
only reads (an event, a delivery, the server's limits, reason codes, a subscriptions snapshot, a
text, the CONNACK's declarations) is copied into Swift values in the call that made it and
dropped. A value the target builds (a message, a Will, a subscription, the TLS terms, the limits,
the connect options) is built from all of its fields for the call that needs it and dropped after
it. Each value read through an out-pointer is read in a statement after the call that wrote it
(gcc on x86-64 reads an argument list in an order of its own, [mqtt-js.md](mqtt-js.md) §8; Swift
evaluates left to right, and the target keeps the rule all the same).

## 2. Functions

| C ABI | Swift (`WeidaMQTT`) | Python | Verdict |
| --- | --- | --- | --- |
| `weida_mqtt_context_owned`, `_drop` | `Context(workerThreads:)` (nil is one per active processor, fewer than one `.invalidArgument`), `Context.current()` (always `.runtime`), `close()` | `Context(worker_threads=)`, `Context.current()` | present; `aContextOwnsAReactor`, `theWorkerThreadsAreAtLeastOne`, `theAmbientReactorIsAbsent` |
| `weida_mqtt_client_connect_full` and the connect op (`_op_fd`, `_op_wait`, `_op_drop`) | `connect(_ address:, session:, options:, authenticator:) async throws -> (Client, Events)`; the options built and validated and the address checked before anything starts; the context, session and queue handed to C under their locks in one global order (`Handle.callAll`); the op awaited and dropped on every path, which aborts an unfinished connect | `Context.connect(...)`, `connect_session(...)` | present; every round trip, `aConnectRefusesWhatItCannotSendBeforeItStarts`, `aClosedContextRefusesAConnectWithClosed`, `aCancelledConnectIsTriedOnceAndAborted` |
| `weida_mqtt_client` getters: `_client_id`, `_session_present`, `_is_encrypted`, `_keep_alive_us`, `_resumption`, `_response_information`, `_server_limits` | `clientID`, `sessionPresent`, `isEncrypted`, `keepAlive: Duration?` (nil off), `resumption` (`.resumed`, `.fresh`, `.discarded`), `responseInformation: String?`, `server: ServerLimits`: copied out once, when the connection is made, so they never wait and never throw | `Client` properties | present; `theConnackReachesSwift`, `aSessionSurvivesAReconnect`, `gettersAndDisconnectDoNotWaitForAStalledPublish`; a deliberate difference, §7 |
| `weida_mqtt_client_response_topic`, `weida_mqtt_text` | `responseTopic(_ suffix:) throws -> String?`: the text copied out and dropped, nil without Response Information | `Client.response_topic(suffix)` | present; `theConnackReachesSwift` |
| `weida_mqtt_client_session` | `session: Session { get throws }`: the session given to `connect`, or the connection's own (a handle sharing its state), the same object on every call | `Client.session`, `None` without one | present; `theSessionOfAPlainConnectResumes`, `aSessionSurvivesAReconnect`; §7 |
| `weida_mqtt_client_subscriptions`, `weida_mqtt_subscriptions` | `Client.subscriptions`, `Session.subscriptions`: `[SubscriptionRecord]` (`filter`, `maximumQoS`, `noLocal`, `retainAsPublished`, `retainHandling`, `subscriptionID: UInt32?`, `granted`) | Python reads the session's triples | present; `aSubscriptionIdentifierNamesTheFilterThatMatched` |
| `weida_mqtt_client_publish` and its op | `publish(_ message:) async throws -> Completion` | `Client.publish` | present; `aQoS2PublishIsAwaitedToItsPubcomp`, `aCancelledPublishLeavesTheClientUsable` |
| `weida_mqtt_client_subscribe`, `_subscribe_with` and their op, `weida_mqtt_reason_codes` | `subscribe(_ subscriptions:, subscriptionID: UInt32? = nil) async throws -> [UInt8]`: one code per filter in order, copied out and dropped | `Client.subscribe(..., subscription_id=)` | present; `theWholeRoundTripFromSwift`, `aSubscriptionIdentifierNamesTheFilterThatMatched`, `aRefusalCarriesTheCodeTheServerWouldHaveSent`, `theCodesOfAnAcknowledgementAndTheIdentifiersOfADeliveryReachSwift` |
| `weida_mqtt_client_unsubscribe` and its op | `unsubscribe(_ filters:) async throws -> [UInt8]` | `Client.unsubscribe` | present; `anUnsubscribeLengthMismatchIsReportedAndNotGuessed`, `theCodesOfAnAcknowledgementAndTheIdentifiersOfADeliveryReachSwift` |
| `weida_mqtt_client_disconnect`, `_disconnect_with` and their op | `disconnect(_ reasonCode: UInt8 = normalDisconnection, sessionExpiry: Duration? = nil) async throws` (`_disconnect` without an expiry, `_disconnect_with` with one); a byte that is no DISCONNECT code is `.invalidArgument` before anything starts | `Client.disconnect(reason_code, session_expiry=)` | present; `aSessionSurvivesAReconnect`, `badArgumentsAreRefusedBeforeAnythingStarts` |
| `weida_mqtt_client_ping`, `_reauthenticate` and their ops | `ping() async throws`, `reauthenticate() async throws` (answered by the connection's authenticator, §5) | the same | present; `theConnackReachesSwift`, `aReauthenticationAsksTheSameAuthenticatorAgain`, `reauthenticatingWithoutAMethodIsAConfigurationError` |
| `weida_mqtt_client_drop` | `Client.close()`, which closes the client's authenticator too; the last reference going does the same | garbage collection, `drop()` | present; `closingAHandleEndsTheWaitsOnItWithClosed` |
| `weida_mqtt_server_limits` | `ServerLimits`: Python's 14 keys as fields (`maximumQoS`, `retainAvailable`, `receiveMaximum`, `maximumPacketSize: UInt32?`, `topicAliasMaximum`, `wildcardSubscriptionAvailable`, `subscriptionIdentifiersAvailable`, `sharedSubscriptionAvailable`, `serverKeepAlive` and `sessionExpiryInterval` (`Duration?`), `assignedClientIdentifier`, `responseInformation`, `serverReference`, `reasonString` (`String?`)) and `sendPacketCeiling` | `Client.server`, a dict of 14 keys | present; `theConnackReachesSwift`, `theCodesOfAnAcknowledgementAndTheIdentifiersOfADeliveryReachSwift` (Maximum Packet Size) |
| `weida_mqtt_events`, `weida_mqtt_event` | `Events`, an `AsyncSequence` of `Delivery` (`for try await delivery in events`: deliveries only, the orderly end ends it, a server DISCONNECT throws its `MQTTError`); `next() async throws -> Delivery?`, its call form; `nextEvent() async throws -> Event?` (`.delivered(Delivery)`, `.completed(packetID:, Completion)`, `.abandoned(packetID:, cause: MQTTError)`; the end thrown, an orderly one `.notConnected`, then nil); `all`, the same as an `AsyncThrowingStream`; `close()` | `async for`, `next_event()`, `sync.Deliveries.recv(timeout=)` | present; `theAsyncSequenceYieldsDeliveries`, `nextEventReportsTheEndAsAnError`, `aUseAfterDisconnectIsNotConnected`, `aCancelledReceiveGivesTheDeliveryBack`, `aReceiveThatTimesOutLosesNothing` |
| `weida_mqtt_delivery` | `Delivery`: `topic`, `payload`, `qos`, `retain`, `dup`, `packetID: UInt16?` (nil at QoS 0), `subscriptionIDs`, `payloadFormatUTF8`, `messageExpiry: Duration?`, `contentType`, `responseTopic` (`String?`), `correlationData: Data?` (nil when absent, empty when empty), `userProperties`, `truncated`, `origin(retainAsPublished:)` (`.retained`, `.live`, `.unknowable`) | `Delivery` | present; `theWholeRoundTripFromSwift`, `aRetainedValueIsStoredAndThenDeleted`, `emptyBytesArriveAsEmptyBytesAndNotAsNone` |
| `weida_mqtt_message` | `Message(_ topic:, _ payload:, qos:, retain:, contentType:, responseTopic:, correlationData:, messageExpiry:, payloadFormatUTF8:, userProperties:)`, `Message.deleteRetained(_:qos:)` | `Message(topic, payload, **kw)`, `Message.delete_retained` | present; `aMessageCarriesWhatAPublisherSets`, `theDeleteIsRetainOneAndAnEmptyPayload`, `aQoSOutsideZeroOneAndTwoIsNoValueAndTheLibraryRefusesIt` |
| `weida_mqtt_subscription`, `_is_shared` | `Subscription(_ filter:, qos:, noLocal:, retainAsPublished:, retainHandling:)`, `isShared: Bool { get throws }` (asks the library); `RetainHandling` has no case 3 | `Subscription(filter, qos, **kw)`, `.shared` | present; `aSubscriptionCarriesTheFourOptionsOf3831`, `retainHandlingThreeIsAProtocolErrorAndNotAValue`, `aSharePrefixMakesASubscriptionShared` |
| `weida_mqtt_will` | `Will(_ topic:, _ payload:, qos:, retain:, delay:, messageExpiry:, contentType:, responseTopic:, correlationData:)` | `Will` | present; `aWillTopicIsATopicName`, `everyOptionIsOneTheLibraryTakes`, `everyOptionReachesTheConnect` |
| `weida_mqtt_tls_client` | `TLS`, WeidaCore's `TLSClient`: `anchors: [SecCertificate]`, `anchorsPEM: [Data]`, `anchorFiles: [URL]`, `identity: TLSIdentity?` (`.certificates([SecCertificate], privateKey: SecKey)`, `.identity(SecIdentity, chain:)`, `.pem(certificates:privateKey:)`), `serverName`, `verify`, built with `Lib.withTLSClient` | `Tls(ca, identity=, server_name=, verify=)` | present; `TLSTests.swift` (all ten), `aTrustAnchorIsEnoughToBuildTheOptions`, `anchorsArePEMCertificatesOrBoth`, `verifyingWithNoAnchorIsRefusedWhereTheOptionsAreBuilt`, `notVerifyingNeedsNoAnchor`, `textThatIsNotPEMIsRefused`, `aServerNameThatIsNeitherADNSNameNorAnAddressIsRefused`, `theShapeOfAnIdentityIsChecked` |
| `weida_mqtt_connect_options`, `weida_mqtt_limits`, `_connect_options_validate` | `ConnectOptions` (§6), `validate() throws`, which builds and validates them as a connect does | `ConnectOptions(client_id, **kw)` | present; `OptionTests`, `everyOptionReachesTheConnect`, `theDefaultsAreTheProtocols` |
| `weida_mqtt_limits_validate` | `Session(_:options:)` validates the limits it is given | — | present; `unusableLimitsAreRefusedBySessionToo` |
| `weida_mqtt_session` | `Session(_ clientID:, options:)`, `clientID`, `inFlight`, `awaitingPubrel`, `isEmpty`, `receiveMaximum`, `sendQuota`, `subscriptions` (throwing properties), `matching(_:)`, `clear()`, `close()` | `Session` | present; `SessionTests`, `aSessionSurvivesAReconnect`, `theSendQuotaIsTheServersReceiveMaximum` |
| `weida_mqtt_auth_queue`, `weida_mqtt_auth_request`, `_auth_queue_set_bound_ms` | `Authenticator(bound:)` (30 s, Python's `BOUND_MS`), `setBound(_:)`, `requests() -> AsyncThrowingStream<AuthRequest, any Error>`, `close()`; `AuthRequest`: `kind` (`.challenge`, `.finish`), `data: Data?`, `respond(_:)`, `refuse(cause:)`, `close()` (§5) | `authenticator=`, `AuthRequest` | present; `AuthTests.swift` (all twelve), `anAuthenticatorServesOneConnectAndAFailedOneClosesIt` |
| `weida_mqtt_matches`, `_check_topic_filter`, `_check_topic_name`, `_split_shared`, `weida_mqtt_shared` | `matches(_:_:) throws -> Bool`, `checkTopicFilter(_:) throws`, `checkTopicName(_:allowEmpty:) throws`, `splitShared(_:) throws -> Shared?` | `matches`, `check_topic_filter`, `check_topic_name` | present; `theSpecificationsOwnWorkedExamplesMatch`, `aLeadingWildcardNeverMatchesADollarTopic`, `aSharedFilterMatchesOnItsFilterAlone`, `theGrammarOf471`, `aTopicNameIsNotAPattern`, `aSharePrefixMakesASubscriptionShared` |
| `weida_mqtt_completion_is_error`, the publish op's kind and reason | `Completion` (`kind`: `.sent`, `.acknowledged`, `.complete`, `.refused`; `reasonCode: UInt8?`, nil at QoS 0), `accepted`, `isError` | `Completion` (no `is_error`) | present; `aCompletionIsOneOfFourKindsAndSaysWhetherItWasAccepted`, `aQoS2PublishIsAwaitedToItsPubcomp` |
| `weida_mqtt_version`, `weida_mqtt_strerror` | `WeidaMQTT.version`, `MQTTError.Code.description` | `version()` | present; `theLibraryIsTheVersionWeidaReports`, `everyCodeIsTheHeadersCodeWithItsDescription`, the combination |
| `weida_mqtt_last_error_message`, `_reason`, `_condition`, `_os_code` | not called by a caller: `MQTTError(status:)` reads them right after the failing call, into `message`, `reasonCode` (through its `kind`), `condition` and `osCode` | read by `_errors.error` | present by construction; `aRefusedTopicFilterCarriesTheRuleItBroke`, `theABICodesAreNotConfusedWithAnEarlierFailure` |
| the constants (R7) | Python's six: `normalDisconnection`, `disconnectWithWillMessage`, `defaultReceiveMaximum`, `defaultTopicAliasMaximum`, `maxTopicBytes`, `sharePrefix`; the maxima `maxPacketSize`, `maxKeepAlive`, `maxInterval`, `maxTimeout` (durations); the enumerations as Swift enums (`QoS`, `RetainHandling`, `Completion.Kind`, `Origin`, `Resumption`, `AuthKind`, `Event`); the reason codes as the `Kind`s named for them (§3) | the six | present; `theConstantsAreTheHeaders`, `everyConnectAndDisconnectConstantIsTheKindOfItsNameAndByte` |
| the `_fd` functions, `weida_mqtt_poll` | not exposed: a waiting task suspends on a `DispatchSource` read source over a duplicate of the descriptor (§4) | `fileno()` on each handle | refused: a task waits by suspending, not on a descriptor |
| the ops (`*_op`) | not exposed: a method starts its op, waits, and drops it with `defer` | `Op`, internal | refused: an op is the C caller's way to wait |

Every handle class (`Context`, `Client`, `Events`, `Session`, `Authenticator`, `AuthRequest`) has
`close()`, which releases its handle at once; a second `close()` does nothing, and one never
closed is released when its last reference goes (WeidaCore's `Handle`). A call holds the
handle's lock for its C call only, and a closed handle answers `.closed` without calling C;
closing a handle ends the waits suspended on it, in any task, with `.closed`. A test keeps what
it uses referenced until it is done with it (a `defer` that closes it): Swift releases an object
after its last use, not at the end of its scope. Present; `aClosedSessionIsRefusedWithClosed`,
`aClosedContextRefusesAConnectWithClosed`, `closingAHandleEndsTheWaitsOnItWithClosed`.

## 3. Errors

A failure is an `MQTTError`, one `Error` type:

- `code`: the library's positive code as an `MQTTError.Code` (`.connectionRefused` ..
  `.runtime`, then the ABI's `.again`, `.intr`, `.inval`, `.closed`, `.panic`), a struct of static
  members as Foundation's `URLError.Code` is, so a code of a newer library is a value too; its
  `description` is `weida_mqtt_strerror`;
- `kind`: what failed, **the name of the Python package's exception class for it** as an
  `MQTTError.Kind` (`.notAuthorized`, `.retainNotSupported`, `.timeout`, `.invalidTopic`, ...;
  `.mqttError` for a code this target does not know), whose `rawValue` is the class name and
  whose `reasonCode` is its byte;
- `message`: the library's text (Python's `cause`), the code's description when it has none;
- `reasonCode: UInt8?`: the MQTT reason code byte of `kind`, nil for a kind MQTT gives no byte
  (Python's `reason_code`);
- `condition: String?`: the rule or wait that failed, when the library names one; `osCode:
  Int32?`: the raw OS error of an `.io` failure (Python's `os_errno`);
- `cause: (any Error)?`: for a failed connect or re-authentication, why the authenticator refused
  (Python's `__cause__`, §5).

Python's `except weida_mqtt.NotAuthorized` is `catch let failure as MQTTError where failure.kind
== .notAuthorized`, its `except weida_mqtt.MqttError` is `catch let failure as MQTTError`. Two
errors are equal in everything but `cause`. The classification is Python's `_errors.class_of`,
implemented once in `Errors.swift` (`MQTTError.kind(of:reason:)`), exactly as
[mqtt-jvm.md](mqtt-jvm.md) §3 and [mqtt-go.md](mqtt-go.md) §3 tabulate it: a refused connect is the
kind of its CONNACK code, a server DISCONNECT the kind of its DISCONNECT code (each
`.unspecifiedError` for a byte no name has), a refused feature the kind of the code the server
would have sent, a protocol failure the code this client would send, the 14 codes without a byte
one to one, and the ABI's `EAGAIN` `.timeout`, `EINTR` `.interrupted`, `EINVAL`
`.invalidArgument`, `ECLOSED` `.closed`, `EPANIC` `.panic`. So the 36 reason-code kinds, the 14
without a byte, the four of the ABI and the base: Python's family, every name. The CONNECT and
DISCONNECT tables are written with the header's `WEIDA_MQTT_CONNECT_*` and
`WEIDA_MQTT_DISCONNECT_*` constants, so a constant the library removes fails the build, and
`everyConnectAndDisconnectConstantIsTheKindOfItsNameAndByte` reads the header and holds every
constant to the kind of its CamelCase name and byte, so one it adds fails the integration tier:
Python's check at import. Present; `ErrorTests` (all seventeen), `HeaderTests`,
`aRefusalCarriesTheCodeTheServerWouldHaveSent`.

The record is read for every negative status, the ABI's codes included: the core records the
ABI's own failures too (`fail_abi`), so a library `EINVAL` reads its own text and never an earlier
failure's (Python reads no record for the ABI's codes and gives their description instead). A
caller's own wait giving up is not an `MQTTError`: the wait throws `CancellationError`, Swift's
convention; `.timeout` for `EAGAIN` exists for the classification's completeness, and no method
throws it. A value the target refuses itself (a string with a NUL in it, a negative duration, a
byte that is no DISCONNECT code, an authenticator a second time, fewer than one worker thread) is
`.invalidArgument` with a message naming the argument, before anything reaches C. A refusal of
the library (a filter the grammar forbids, options it cannot use) is its own code and text.
Present; `aNulByteIsRefusedNotTruncated`, `aStringWithANulIsRefusedNotTruncated`,
`aNegativeDurationIsRefusedNamingIt`, `aNegativeIntervalIsRefusedNamingIt`,
`badArgumentsAreRefusedBeforeAnythingStarts`, `theABICodesAreNotConfusedWithAnEarlierFailure`.

## 4. Waiting

| Behaviour | Verdict |
| --- | --- |
| No task blocks in C: every C call passes `timeout_ms = 0`, and a call that would block suspends its task on a one-shot `DispatchSource` read source over a duplicate of the handle's or op's descriptor (WeidaCore's `Library.wait`, `Handle.take`; [weida-swift.md](weida-swift.md) §4) | present by construction; every integration test past its first `EAGAIN` |
| Every method that waits is `async throws`; cancelling its task ends it after one last attempt, which returns what it yields and throws `CancellationError` otherwise, and the op is dropped: a publish not yet on the wire is withdrawn, one on the wire is session state and runs to its end (the caller only stops waiting). A timeout is the caller's (a task it cancels) | present; `aCancelledPublishLeavesTheClientUsable`, `aReceiveThatTimesOutLosesNothing`, `aCancelledConnectIsTriedOnceAndAborted` |
| A task that is cancelled already tries once and does not wait | present; `aCancelledTaskTriesOnceAndDoesNotWait`, `aCancelledConnectIsTriedOnceAndAborted` |
| A receive whose task is cancelled loses nothing: the take stays in flight in the library, and an event taken in the last attempt is the receive's result. No result is ever taken without being returned, so there is nothing to give back (`Handle.giveBack` is for a pump, which this target has none of) | present; `aCancelledReceiveGivesTheDeliveryBack`, `aReceiveThatTimesOutLosesNothing` |
| The deliveries as an `AsyncSequence` and every event as `all` (Python's `async for`): each `next()` takes on the consuming task, so leaving the loop loses nothing and leaves the events usable, and the orderly end ends it | present; `theAsyncSequenceYieldsDeliveries` |
| One task publishes while another consumes on the same connection; every method from any task | present; `oneTaskPublishesWhileAnotherConsumes`, `aRefusalCarriesTheCodeTheServerWouldHaveSent` (the same refusal from a task of its own) |
| The getters and `disconnect` never wait for an operation in progress | present; `gettersAndDisconnectDoNotWaitForAStalledPublish` |
| Closing a handle ends the waits on it with `.closed`: the receives of a closed `Events`, the operations of a closed `Client`, a connect of a closed `Context` (B-403: as in JavaScript, the JVM and Go, where Python and BEAM let such a wait outlive the drop) | present; `closingAHandleEndsTheWaitsOnItWithClosed` |

## 5. Enhanced authentication

| Behaviour | Verdict |
| --- | --- |
| The authenticator is the authentication queue as a sequence of requests the caller answers: `Authenticator()` makes the queue (bound 30 s, Python's `BOUND_MS`; `setBound` changes it), the caller loops over `requests()` in a task of its own and passes the authenticator to `connect`, so the queue is served while the connect waits (`docs/c/mqtt.md`); the loop body answers each request with `respond` or `refuse`, there or from another task (WeidaCore's `RequestQueue`) | present; `theRoundsAreAnsweredByTheAuthenticator`, `anAuthenticatorMayAnswerFromAnotherTask` |
| A refused round, a server that does not prove itself, a request no loop answers within its bound, and a challenge without an authenticator fail the connect with `.authenticationFailed` (or the library's failure of the exchange) | present; `aRefusedChallengeFailsTheConnect`, `aServerThatDoesNotProveItselfIsRefused`, `aRequestNoLoopAnswersIsRefusedAtItsBound`, `withoutAnAuthenticatorTheServersChallengeFailsTheConnect` |
| Python's handler that raised: `refuse(cause:)` records the cause on the queue (`RequestQueue.fail`) before it refuses, and the connect's or re-authentication's `MQTTError` carries it as `cause` | present; `aRefusalForACauseFailsTheConnectWithThatCause` |
| The loop going away refuses: a loop that breaks or returns holding an unanswered request (Python's handler that returns nothing), whose body throws, or whose task is cancelled closes the queue, refuses the request it held and every later one, and the failure's `cause` says why: `AuthenticatorStopped` (WeidaCore's `ServingStopped`) or `CancellationError` | present; `aLoopThatStopsUnansweredIsARefusal`, `aLoopThatThrowsIsARefusal`, `aLoopWhoseTaskIsCancelledIsTheCause` |
| The authenticator lives with the client: re-authentication asks it again, and closing the client closes it, which ends the loop; a connect that fails closes it too; an authenticator serves one connect, a second is `.invalidArgument` | present; `aReauthenticationAsksTheSameAuthenticatorAgain`, `theRoundsAreAnsweredByTheAuthenticator`, `anAuthenticatorServesOneConnectAndAFailedOneClosesIt` |

## 6. Options

`ConnectOptions` is a struct of Python's keywords as properties, each with Python's default, and
an initializer whose arguments are those keywords in Python's order, then the additions. Optional
values are Swift optionals where Python's are `None`, so a default needs no inversion and no sign
(as Go's `NoCleanStart` and negative `KeepAlive` do). Durations are `Duration`, rounded to whole
milliseconds; a negative one is `.invalidArgument` naming it. The options are judged where they
are built: `validate()` builds them with every setter, the Will and the TLS terms, and runs
`weida_mqtt_connect_options_validate`, and every connect does the same before it starts, so a
refusal is an `MQTTError` naming the option rather than a Protocol Error from the broker.

| Python keyword | Swift property | Verdict |
| --- | --- | --- |
| `client_id=""` (positional) | `clientID` (the initializer's first, unnamed argument; empty asks the server to assign one) | present |
| `clean_start=True` | `cleanStart = true` | present; `everyOptionReachesTheConnect`, `theDefaultsAreTheProtocols` |
| `keep_alive=60.0` | `keepAlive: Duration = .seconds(60)`; `.zero` turns the mechanism off | present; `keepAliveZeroIsLegalAndMeansOff`, `aKeepAliveOfZeroTurnsItOff`, `aValueTheLibraryCannotUseIsRefused` |
| `session_expiry`, `connect_timeout`, `ping_timeout` (seconds or `None`) | `sessionExpiry`, `connectTimeout`, `pingTimeout` (`Duration?`, nil none or the library's default) | present; `aNegativeIntervalIsRefusedNamingIt`, `everyOptionReachesTheConnect` |
| — | `writeTimeout: Duration?` (`weida_mqtt_connect_options_set_write_timeout_ms`) | present, an addition (as JavaScript's, the JVM's, BEAM's and Go's) |
| `user_name`, `password`, `authentication_method`, `authentication_data` | `userName`, `authenticationMethod` (`String?`), `password`, `authenticationData` (`Data?`; nil none, an empty `Data` an empty value, R7) | present; `anUnusableOptionIsRefusedWhereItIsChecked`, `everyOptionReachesTheConnect` |
| `request_response_information=False`, `request_problem_information=True` | `requestResponseInformation = false`, `requestProblemInformation = true` | present; `everyOptionReachesTheConnect`, `theDefaultsAreTheProtocols` |
| `will`, `tls`, `user_properties` | `will: Will?`, `tls: TLS?`, `userProperties: [UserProperty]` (in order, repeatable names) | present; `aWillTopicIsATopicName`, `everyOptionReachesTheConnect` |
| `receive_maximum`, `maximum_packet_size`, `topic_alias_maximum`, `max_subscription_ids`, `incoming_queue` | `receiveMaximum: UInt16?`, `maximumPacketSize: UInt32?`, `topicAliasMaximum: UInt16?`, `maxSubscriptionIDs`, `incomingQueue` (`UInt64?`); nil is the library's default, and the library refuses 0 where it is no value (`receiveMaximum: 0` is `.configuration`) | present; `theLimitsComeFromTheOptions`, `theDefaultsAreTheLibrarysLimits`, `aValueTheLibraryCannotUseIsRefused`, `everyOptionReachesTheConnect` |
| — (the six `Limits` fields with no keyword) | `maxUserProperties`, `incomingQueueBytes`, `maxInflight`, `maxInflightBytes`, `maxAliasBytes`, `maxAddresses` (`UInt64?`) | present, an addition (as JavaScript's, the JVM's, BEAM's and Go's); `everyOptionIsOneTheLibraryTakes` |

## 7. Deliberate differences from the Python package

| Python | Swift | Why |
| --- | --- | --- |
| two surfaces: `weida_mqtt` (asyncio) and `weida_mqtt.sync` (blocking) | one: every method that waits is `async throws`, and concurrency is tasks | Swift's concurrency is `async`; a blocking surface would block a thread of the cooperative pool. Python's sync suite (`test_sync.py`) is the interop tests run from tasks of their own; `test_the_gil_is_released_while_blocked`, `test_the_session_is_the_same_object_in_both_surfaces`, `test_only_the_three_handles_differ` and the other surface tests have no counterpart |
| `sync.Deliveries.recv(timeout=)`; `sync.Client.publish` without a timeout | no timeout argument anywhere: the caller cancels the waiting task, the asyncio surface's semantics (a publish on the wire runs to its end) | Swift has one cancellation idiom, the task's; `test_a_negative_timeout_is_refused` and the signature test of `publish` have no counterpart |
| the caller's own wait giving up is `Timeout` | `CancellationError` | Swift's convention, what every `async` API throws |
| 51 exception classes | one `MQTTError` with `code` and `kind` (§3) | Swift's errors are values of one type per domain; the class name is the `Kind`'s `rawValue`. `test_the_abi_codes_that_are_a_caller_s_mistake_are_a_value_error` maps to `.invalidArgument`; there is no `ValueError` to subclass |
| a refusal of the library at construction (`ConnectOptions`, `check_topic_filter`) raised as `ValueError(cause)` | the `MQTTError` itself, with the library's code, text and condition, from `validate()`, the topic functions or the connect | it keeps the code and the rule, as JavaScript, the JVM, BEAM and Go do; Swift-side refusals are `.invalidArgument` (Python's `TypeError` and `ValueError`; a value of the wrong type does not compile) |
| `ConnectOptions(...)` and `Message(...)` validated at construction | structs, validated by `validate()` and by every connect or publish before it starts | an initializer that throws for a value a property can still be set to would check nothing; the refusal still precedes the wire (`aConnectRefusesWhatItCannotSendBeforeItStarts`) |
| a QoS, Retain Handling or integer outside its range refused at construction (`ValueError`, `TypeError`) | `QoS` and `RetainHandling` enums without the values; `UInt16`, `UInt32`, `UInt64` for the limits | the type refuses them; the library's own refusal is still asserted through C (`aQoSOutsideZeroOneAndTwoIsNoValueAndTheLibraryRefusesIt`, `retainHandlingThreeIsAProtocolErrorAndNotAValue`) |
| `connect` and `connect_session` | one `connect(_:session:options:authenticator:)`, `session` nil for the connection's own | a defaulted argument is Swift's form of two methods that differ by one |
| `Context.connect` returns a tuple `(client, events)` | `(Client, Events)` | the same |
| `Context.sharing(other)` | — | a `Context` is shared by passing the reference |
| the `Client` properties read the library on each access and raise `Closed` once dropped | the CONNACK's declarations copied out when the connection is made: never a C call, never an error, the closed connection's still after `close()` (as Go) | they do not change while a connection lives; `closingAHandleEndsTheWaitsOnItWithClosed` |
| `Client.session` is `None` without a session | the connection's own session | the C ABI hands it out for exactly that, as in JavaScript, the JVM, BEAM and Go; `theSessionOfAPlainConnectResumes` |
| `Session.subscriptions` are `(filter, granted_qos, subscription_id)` triples | `SubscriptionRecord`s with every field of the snapshot | the snapshot has seven fields |
| `Session` is a context manager | `close()`, and release with its last reference | Swift has no `with`; a `defer` closes it |
| `Delivery.properties`, a dict of eight keys; `Client.server`, a dict of 14 | the keys are properties of `Delivery` and `ServerLimits` | a struct names its fields |
| the iterator ends at the orderly end; `recv` raises `NotConnected` there | `next()` and the sequence end (nil); `nextEvent()` throws `.notConnected`, then answers nil | an `AsyncSequence`'s end is nil; `nextEvent` keeps Python's `next_event`, which reports the end as an error |
| `("completed", (packet_id, completion))`, `("abandoned", (packet_id, cause))` with the cause as text | `Event`, an enum with associated values; `.abandoned`'s cause an `MQTTError` | Swift's tagged union; the event carries the library's code, reason and OS error |
| the authenticator a callable that returns the answer, raises, or is a coroutine | a sequence of requests the caller loops over in a task of its own and answers with `respond` or `refuse(cause:)` (§5) | a callback inside a wait would run on the waiting task; a sequence lets the caller answer from any task, suspend or delegate, as Go's iterator, BEAM's process and the JVM's thread do. `test_a_coroutine_handler_needs_the_asyncio_surface` and `test_the_asyncio_connect_is_chained_the_same_way` have no counterpart |
| `Tls(ca, identity=(chain_pem, key_pem))` | `TLS` with anchors as `SecCertificate`s, PEM or files, and an identity as `SecCertificate`s and a `SecKey`, a `SecIdentity` or PEM | decision 0047: Security's types, and PEM for what a caller holds as text |
| `__repr__` | `description` (`CustomStringConvertible`) on the values and handles | Swift's string conversion |
| an exception survives `pickle`; `Message` keeps the `bytes` object given | — | no counterpart: a Swift error is a value a program sends where it likes; a `Data` is a value |
| durations in seconds (floats) | `Duration` | Swift's durations; a non-finite one does not exist |
| the GIL released while a sync call blocks; the Proactor fallback; `library_path()`, the loader rule | — | no counterpart: no task waits in C, Dispatch watches every descriptor, and the archive is linked statically (README §2 rule 4 of the plans: Swift has no loader) |

What the target adds over Python, each from the C ABI (the JavaScript, JVM, BEAM and Go packages'
additions): `Client.resumption`, `Client.subscriptions`, `ServerLimits.sendPacketCeiling`,
`splitShared`, `checkTopicName`'s `allowEmpty`, `writeTimeout` and the six further limits,
`Completion.isError`, `MQTTError.Code` and its `description`, the maxima,
`Authenticator.setBound`, `Events.all`, and the `code` of a failure.

A file that imports Network as well as `WeidaMQTT` writes `WeidaMQTT.TLS`: Network's recent SDKs
have a `TLS` of their own (`TLSTests.swift` does so).

## 8. Test evidence

Every case of the Python suite has a Swift test, in the tier Python has it in, except the rows of
§7 that have no counterpart; the JVM and Go suites' additions (the acknowledgement codes, the
hardening and interop cases they added) are here too. 112 tests: 62 unit, 50 integration.

**Against rumqttd 0.20.0**, this client on both sides of the broker (`InteropTests.swift`, 19
tests, all run on darwin-arm64 with the broker started): `aQoS2PublishIsAwaitedToItsPubcomp`,
`theWholeRoundTripFromSwift`, `emptyBytesArriveAsEmptyBytesAndNotAsNone`,
`theAsyncSequenceYieldsDeliveries`, `aSubscriptionIdentifierNamesTheFilterThatMatched`,
`aRetainedValueIsStoredAndThenDeleted`, `theSessionOfAPlainConnectResumes`,
`aSessionSurvivesAReconnect`, `theSendQuotaIsTheServersReceiveMaximum`, `theConnackReachesSwift`,
`aRefusalCarriesTheCodeTheServerWouldHaveSent`, `anUnsubscribeLengthMismatchIsReportedAndNotGuessed`
(rumqttd 0.20.0's measured disagreement, [mqtt-py.md](mqtt-py.md) §8), `aUseAfterDisconnectIsNotConnected`,
`nextEventReportsTheEndAsAnError`, `aCancelledPublishLeavesTheClientUsable`,
`aCancelledReceiveGivesTheDeliveryBack`, `aReceiveThatTimesOutLosesNothing`,
`aCancelledTaskTriesOnceAndDoesNotWait`, `oneTaskPublishesWhileAnotherConsumes`. Where nothing
answers on the port the suite skips, naming the command that starts one.

**Against scripted peers** (`Peer.swift`, a Network.framework listener on a free loopback port
answering packet by packet, which parses what the client sent): TLS with trusted and untrusted
authorities, anchors as PEM, as `SecCertificate`, as a file and as a list, a certificate for
another name, no verification, a client identity the server asks for in all three forms
(`TLSIdentity.pem`, `.certificates` with a `SecKey`, `.identity` with a `SecIdentity`), its
absence, a key that is no key, and a missing anchor file (`TLSTests.swift`, 10; the certificates
are made with the openssl command line and the server's and client's identities imported from
PKCS#12 into memory, `kSecImportToMemoryOnly`, so nothing reaches a keychain; the suite needs
macOS 15 and openssl and skips without them, and is compiled for macOS only); the AUTH rounds, an
answer from another task, a refusal, a loop that stops, throws or is cancelled, a server that
does not prove itself, a refusal for a cause, a request at its bound, the challenge without an
authenticator, a re-authentication and one without a method (`AuthTests.swift`, 12); a publish
never acknowledged, arguments refused before anything starts, the codes of a SUBACK (one a
refusal) and an UNSUBACK, a QoS 1 delivery's packet identifier and its PUBACK, the CONNACK's
Maximum Packet Size, every option and the defaults on the wire of the CONNECT, a keep alive of
zero, a connect whose task is cancelled, and closing each handle under a wait (`HardeningTests.swift`,
8). Those values are read through out-pointers, in a statement after the call that wrote them.

Not ported: the Python suite's wall-clock bound (`test_the_deadline_is_where_cancellation_goes`
asserts the receive waited more than 0.2 s; `AGENTS.md` forbids it, and
`aReceiveThatTimesOutLosesNothing` keeps what it is about); `test_the_gil_is_released_while_blocked`,
`test_proactor.py`, `test_load.py`, the surface tests and the pickle test (§7: no counterpart);
`test_payload_is_the_bytes_object_given`, `test_options_are_immutable` and the read-back of every
option and Will, which a Swift struct makes a tautology (the options' read-back is replaced by
their bytes on the wire, `everyOptionReachesTheConnect`); the tests of a `TypeError` for an
argument of the wrong type, which does not compile; and `test_milliseconds_round_not_truncate`,
`test_none_is_the_abis_none` and `test_empty_bytes_are_not_none`, which test helpers this target
shares with the others and which WeidaCore's own tests hold
(`millisRoundToTheNearestAndRefuseANegativeDuration`, `emptyBytesAreNotNone`).

## 9. Packaging

| Row | Verdict |
| --- | --- |
| The target links `libweida_full.a` through `CWeida`, as every target does; a program that imports `Weida` and `WeidaMQTT` links the archive once | present; `WeidaCombination` imports both: `check.sh` checks it defines `weida_version` once and links no weida dynamic library, and runs it, printing `mqtt <version>` beside `weida <version>` |
| One archive serves weida and mqtt: `WeidaMQTT.version` is `Weida.version` | present; `theLibraryIsTheVersionWeidaReports`, the combination |
| The combination's mqtt part needs no peer: a context, a session from validated options, the matcher, a refusal's record read through the same archive, and a connect refused before it starts | present; `Sources/WeidaCombination/MQTTPart.swift` |
| One line in `Package.swift`'s `protocols` makes the product, the target, the test target and the combination's dependency; the CI job finds all of it with no edit | present; `.zeughaus-ci/swift-darwin-arm64.sh` unchanged |
| macOS 13 and up | present; the tests run on darwin-arm64 (the TLS suite from macOS 15, which imports PKCS#12 into memory) |
| iOS 16 and up, devices and the simulator | present for building and linking: `check.sh ios` builds the scheme `Weida-Package` with the target and its tests for both; absent for running, as for every target |
| A published release | the package's, as for every target ([weida-swift.md](weida-swift.md) §5: the XCFramework is built, not yet published); no target has a release of its own |

## 10. What is not mapped

| C ABI | Verdict |
| --- | --- |
| `weida_mqtt_client_connect`, `_connect_session`, `_connect_with` | present through `weida_mqtt_client_connect_full`, which takes the session and the queue as NULL where these leave them out |
| `weida_mqtt_message_delete_retained` | present as `Message.deleteRetained`, a `Message` with RETAIN 1 and an empty payload, built like any other |
| `weida_mqtt_message_check`, `weida_mqtt_subscription_check`, `weida_mqtt_server_limits_require`, `_check_topic_alias` | absent: the publish and subscribe ops run the same checks against the same limits before the wire and fail with the same kinds (`aRefusalCarriesTheCodeTheServerWouldHaveSent`); a separate pre-check is the C caller's way to ask before building an op, and Python has none (as in JavaScript, the JVM, BEAM and Go) |
| `weida_mqtt_connect_options_keep_alive_seconds`, `_effective_ping_timeout_us`, `_effective_write_timeout_us` | absent: values derived from the options for a C caller's own timers; the library applies them, and `Client.keepAlive` reads the one in force |
| `weida_mqtt_subscriptions_find` and the per-index getters | present as the copied-out `SubscriptionRecord`s; `find` is a search of the array |
| `weida_mqtt_last_error_*` | present inside `MQTTError(status:)` (§2) |
| `weida_mqtt_poll` | refused (§2): Dispatch waits |

## 11. Sources

`Package.swift`; `crates/swift/weida/Sources/WeidaMQTT/` (`Library.swift`, `Errors.swift`,
`Values.swift`, `Options.swift`, `Context.swift`, `Client.swift`, `Events.swift`, `Session.swift`,
`Auth.swift`); `crates/swift/weida/Tests/WeidaMQTTTests/`; `crates/swift/weida/Sources/WeidaCore/`
(its `README.md`: the target contract; `Queue.swift`, `Wait.swift`, `Handle.swift`, `TLS.swift`,
`Values.swift`); `crates/swift/weida/Sources/WeidaCombination/MQTTPart.swift`;
`crates/weida-full-c/include/weida_mqtt.h`; `crates/swift/weida/check.sh`, `develop.sh`;
[mqtt-c.md](mqtt-c.md), [../c/mqtt.md](../c/mqtt.md), [mqtt-py.md](mqtt-py.md),
[mqtt-js.md](mqtt-js.md), [mqtt-jvm.md](mqtt-jvm.md), [mqtt-beam.md](mqtt-beam.md),
[mqtt-go.md](mqtt-go.md), [weida-swift.md](weida-swift.md), [mqtt.md](mqtt.md).
