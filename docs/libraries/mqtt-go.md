# MQTT 5 for Go (`crates/go/weida/mqtt`, against the C ABI `libweida_mqtt` and the Python package `weida_mqtt`) — feature parity

## 1. What a row means

The package `mqtt` of the Go module `git.doodleshnookie.net/tuco86/weida/crates/go/weida`
(imported as `.../crates/go/weida/mqtt`) is cgo over `weida_mqtt.h`, linking the functions of
`libweida_mqtt` from `libweida_full.a`, the archive every package of the module links
([weida-go.md](weida-go.md) §5): the MQTT 5.0 client of `crates/mqtt/weida-mqtt` for Go, over
its C ABI ([mqtt-c.md](mqtt-c.md), [../c/mqtt.md](../c/mqtt.md)). It has two references, and
every row is read against both:

- the **C ABI**: every function of `weida_mqtt.h` is mapped here or has a row in §10 saying why
  not;
- the **Python package** `weida_mqtt` ([mqtt-py.md](mqtt-py.md)), which is the API reference: its
  classes, methods and options are here in Go's idiom (a `context.Context` first on every method
  that waits, `Close() error` on every handle type, `*Error` with sentinels and `errors.Is`, a
  struct for keyword arguments, `iter.Seq2` for streams), and every deliberate difference is a
  row of §7.

The protocol-level parity against MQTT 5.0 itself is [mqtt.md](mqtt.md) and is not repeated. The
JavaScript, JVM and BEAM packages ([mqtt-js.md](mqtt-js.md), [mqtt-jvm.md](mqtt-jvm.md),
[mqtt-beam.md](mqtt-beam.md)) took the same decisions where Go has the same reasons, and this
document says where. Verdicts are **present** (with the test), **refused** (with the reason) or
**absent** (with the reason); there is no "partial".

The infrastructure the package shares with the root package `weida` and the other protocol
packages (handles, waits in Go's netpoller, the record of a failure, request queues, the client
TLS terms, values crossing cgo) is `crates/go/weida/internal`; its `README.md` is the package
contract and [weida-go.md](weida-go.md) §2 to §5 describe it. It holds here unless a row below
says otherwise. This package is the reference the other five Go protocol packages copy.

The tests are in the package: 62 in the unit tier (`errors_test.go`, `values_test.go`,
`options_test.go`: kinds, values, topics, options, TLS terms, sessions, contexts; no socket, no
file) and 49 in the integration tier, build tag `integration` (`interop_test.go`, 20 against
rumqttd 0.20.0; `auth_test.go`, `tls_test.go`, `hardening_test.go` against scripted peers on
loopback, `peer_test.go`, TLS with certificates made by `testkit.NewAuthority` in the test; and
`header_test.go`, which reads the header). No test has a time limit and none asserts a wall-clock
bound (`AGENTS.md`); go test's `-timeout` is the hang guard. Measured on darwin-arm64
(`develop.sh`, both tiers, rumqttd running: 111 passed, none skipped; again under `-race`, and
five times under `GOEXPERIMENT=cgocheck2`) and in the `go-linux-amd64` and `go-linux-arm64` jobs
(the unit tier, and both tiers with the tier forced to `ci`; the 20 broker tests skip there, §8).

**Which broker.** One: **rumqttd 0.20.0** on `127.0.0.1:21884`, the listener of
`crates/mqtt/weida-mqtt/tests/interop/rumqttd.toml`, as for the other packages. `broker(t)` probes
the port once and skips the tests that need it, naming the command that starts one, where nothing
answers. Every publish a test must receive is at QoS 1 (rumqttd 0.20.0 can drop a QoS 0 one when
concurrent runs share it).

### 1.1 How the package is built

| File | What it holds |
| --- | --- |
| `cgo.go` | the package documentation, the cgo preamble (`-lweida_full` and the system libraries, `weida_mqtt_go.h`), `Version`, `lib`, `rec`, `check` |
| `errors.go` | `Code` and its 24 constants, `Kind` and its 55, the CONNECT, DISCONNECT and refused-feature tables, `Error`, one sentinel per code |
| `values.go` | `Message`, `Will`, `Subscription`, `Completion`, `Delivery`, `ServerLimits`, `SubscriptionRecord`, `Shared`, the topic functions, the constants |
| `options.go` | `ConnectOptions`, `TLS` |
| `context.go`, `client.go`, `events.go`, `session.go`, `auth.go` | the handle types: `Context`, `Client`, `Events`, `Session`, `Authenticator` and `AuthRequest` |

Every fallible C function is called through its `go_mqtt_<name>` wrapper of
`include/weida_mqtt_go.h`, which passes `timeout_ms = 0` and copies the thread-local record of a
failure into Go's memory in the same cgo call. What a call hands out and the package only reads
(an event, a delivery, the server's limits, reason codes, a subscriptions snapshot, a text, the
CONNACK's declarations) is copied into Go values in the call that made it and dropped. A value the
package builds (a message, a Will, a subscription, the TLS terms, the limits, the connect options)
is built from all of its fields for the call that needs it and dropped after it. Each value read
through an out-pointer is read in a statement after the call that wrote it (gcc on x86-64 reads an
argument list in an order of its own, [mqtt-js.md](mqtt-js.md) §8).

## 2. Functions

| C ABI | Go (`mqtt`) | Python | Verdict |
| --- | --- | --- | --- |
| `weida_mqtt_context_owned`, `_drop` | `NewContext(workerThreads int)` (0 is one thread per logical CPU, a negative number `ErrInval`), `CurrentContext()` (always `ErrRuntime`), `(*Context).Close()` | `Context(worker_threads=)`, `Context.current()` | present; `TestAContextOwnsAReactor`, `TestTheWorkerThreadsAreAtLeastOne`, `TestTheAmbientReactorIsAbsent` |
| `weida_mqtt_client_connect_full` and the connect op (`_op_fd`, `_op_wait`, `_op_drop`) | `(*Context).Connect(ctx, address, *ConnectOptions, *Authenticator) (*Client, *Events, error)`, `.ConnectSession(ctx, address, *Session, *ConnectOptions, *Authenticator)`; the options built and validated before anything starts, the op started, awaited and dropped on every path, which aborts an unfinished connect | `Context.connect(...) -> (client, events)`, `connect_session` | present; every round trip, `TestAConnectRefusesWhatItCannotSendBeforeItStarts`, `TestAClosedContextRefusesAConnectWithClosed`, `TestAnEndedContextEndsAConnectWithoutWaiting` |
| `weida_mqtt_client` getters: `_client_id`, `_session_present`, `_is_encrypted`, `_keep_alive_us`, `_resumption`, `_response_information`, `_server_limits` | `ClientID()`, `SessionPresent()`, `IsEncrypted()`, `KeepAlive() time.Duration` (0 off), `Resumption()` (`Resumed`, `Fresh`, `Discarded`), `ResponseInformation() (string, bool)`, `Server() ServerLimits`: copied out once, when the connection is made, so they never wait and never fail | `Client` properties | present; `TestTheConnackReachesGo`, `TestASessionSurvivesAReconnect`, `TestGettersAndDisconnectDoNotWaitForAStalledPublish`; a deliberate difference, §7 |
| `weida_mqtt_client_response_topic`, `weida_mqtt_text` | `ResponseTopic(suffix) (string, bool, error)`: the text copied out and dropped, false without Response Information | `Client.response_topic(suffix)` | present; `TestTheConnackReachesGo` |
| `weida_mqtt_client_session` | `Session() (*Session, error)`: the session given to `ConnectSession`, or the connection's own (a handle sharing its state), the same `*Session` on every call | `Client.session`, `None` without one | present; `TestTheSessionOfAPlainConnectResumes`, `TestASessionSurvivesAReconnect`; §7 |
| `weida_mqtt_client_subscriptions`, `weida_mqtt_subscriptions` | `(*Client).Subscriptions()`, `(*Session).Subscriptions()`: `[]SubscriptionRecord` (`Filter`, `MaximumQoS`, `NoLocal`, `RetainAsPublished`, `RetainHandling`, `SubscriptionID`, 0 for none, `Granted`) | Python reads the session's triples | present; `TestASubscriptionIdentifierNamesTheFilterThatMatched` |
| `weida_mqtt_client_publish` and its op | `Publish(ctx, *Message) (Completion, error)` | `Client.publish` | present; `TestAQoS2PublishIsAwaitedToItsPubcomp`, `TestACanceledPublishLeavesTheClientUsable` |
| `weida_mqtt_client_subscribe`, `_subscribe_with` and their op, `weida_mqtt_reason_codes` | `Subscribe(ctx, ...Subscription) ([]byte, error)`, `SubscribeWith(ctx, id uint32, ...Subscription)`: one code per filter in order, copied out and dropped | `Client.subscribe(..., subscription_id=)` | present; `TestTheWholeRoundTripFromGo`, `TestASubscriptionIdentifierNamesTheFilterThatMatched`, `TestARefusalCarriesTheCodeTheServerWouldHaveSent`, `TestTheCodesOfAnAcknowledgementAndTheIdentifiersOfADeliveryReachGo` |
| `weida_mqtt_client_unsubscribe` and its op | `Unsubscribe(ctx, ...string) ([]byte, error)` | `Client.unsubscribe` | present; `TestAnUnsubscribeLengthMismatchIsReportedAndNotGuessed`, `TestTheCodesOfAnAcknowledgementAndTheIdentifiersOfADeliveryReachGo` |
| `weida_mqtt_client_disconnect`, `_disconnect_with` and their op | `Disconnect(ctx)` (`NormalDisconnection`), `DisconnectWith(ctx, DisconnectOptions{ReasonCode, SessionExpiry *time.Duration})`; a byte that is no DISCONNECT code is `ErrInval` before anything starts | `Client.disconnect(reason_code, session_expiry=)` | present; `TestASessionSurvivesAReconnect`, `TestBadArgumentsAreRefusedBeforeAnythingStarts` |
| `weida_mqtt_client_ping`, `_reauthenticate` and their ops | `Ping(ctx)`, `Reauthenticate(ctx)` (answered by the connection's authenticator, §5) | the same | present; `TestTheConnackReachesGo`, `TestAReauthenticationAsksTheSameAuthenticatorAgain`, `TestReauthenticatingWithoutAMethodIsAConfigurationError` |
| `weida_mqtt_client_drop` | `(*Client).Close()`, which closes the client's authenticator too | garbage collection, `drop()` | present; `TestClosingAClientEndsItsPendingWaitsWithClosed` |
| `weida_mqtt_server_limits` | `ServerLimits`: Python's 14 fields (`MaximumQoS`, `RetainAvailable`, `ReceiveMaximum`, `MaximumPacketSize` (0 when none), `TopicAliasMaximum`, `WildcardSubscriptionAvailable`, `SubscriptionIdentifiersAvailable`, `SharedSubscriptionAvailable`, `ServerKeepAlive` and `SessionExpiryInterval` (`*time.Duration`, nil when none), `AssignedClientIdentifier`, `ResponseInformation`, `ServerReference`, `ReasonString` (`*string`)) and `SendPacketCeiling` | `Client.server`, a dict of 14 keys | present; `TestTheConnackReachesGo`, `TestTheCodesOfAnAcknowledgementAndTheIdentifiersOfADeliveryReachGo` (Maximum Packet Size) |
| `weida_mqtt_events`, `weida_mqtt_event` | `Events`: `Recv(ctx) (*Delivery, error)` (deliveries only; `io.EOF` at the orderly end; a server DISCONNECT is its `*Error`), `NextEvent(ctx) (*Event, error)` (`Delivered` with its `Delivery`, `Completed` with `PacketID` and `Completion`, `Abandoned` with `PacketID` and `Cause`; the end an error, an orderly one `ErrNotConnected`, then `io.EOF`), `Deliveries(ctx)` and `All(ctx)`, the same as `iter.Seq2` over `internal.Seq`, `Close()` | `async for`, `next_event()`, `sync.Deliveries.recv(timeout=)` | present; `TestTheIteratorYieldsDeliveries`, `TestNextEventReportsTheEndAsAnError`, `TestAUseAfterDisconnectIsNotConnected`, `TestACanceledReceiveGivesTheDeliveryBack`, `TestAReceiveThatTimesOutLosesNothing` |
| `weida_mqtt_delivery` | `Delivery`: `Topic`, `Payload`, `QoS`, `Retain`, `Dup`, `PacketID` (0 at QoS 0), `SubscriptionIDs`, `PayloadFormatUTF8`, `MessageExpiry` (`*time.Duration`), `ContentType`, `ResponseTopic` (`*string`), `CorrelationData` (nil when absent, empty when empty), `UserProperties`, `Truncated`, `Origin(retainAsPublished)` (`Retained`, `Live`, `Unknowable`) | `Delivery` | present; `TestTheWholeRoundTripFromGo`, `TestARetainedValueIsStoredAndThenDeleted`, `TestEmptyBytesArriveAsEmptyBytesAndNotAsNone` |
| `weida_mqtt_message` | `Message{Topic, Payload, QoS, Retain, ContentType, ResponseTopic, CorrelationData, MessageExpiry *time.Duration, PayloadFormatUTF8, UserProperties}`, `DeleteRetained(topic, qos)` | `Message(topic, payload, **kw)`, `Message.delete_retained` | present; `TestAMessageCarriesWhatAPublisherSets`, `TestTheDeleteIsRetainOneAndAnEmptyPayload`, `TestAQoSOutsideZeroOneAndTwoIsRefused` |
| `weida_mqtt_subscription`, `_is_shared` | `Subscription{Filter, QoS, NoLocal, RetainAsPublished, RetainHandling}`, `Shared() (bool, error)` (asks the library); Retain Handling 3 is `ErrInval` naming the rule | `Subscription(filter, qos, **kw)`, `.shared` | present; `TestASubscriptionCarriesTheFourOptionsOf3831`, `TestRetainHandlingThreeIsAProtocolErrorAndNotAValue`, `TestASharePrefixMakesASubscriptionShared` |
| `weida_mqtt_will` | `Will{Topic, Payload, QoS, Retain, Delay, MessageExpiry *time.Duration, ContentType, ResponseTopic, CorrelationData}` | `Will` | present; `TestAWillTopicIsATopicName`, `TestEveryOptionIsOneTheLibraryTakes`, `TestEveryOptionReachesTheConnect` |
| `weida_mqtt_tls_client` | `TLS`, the module's `internal.TLSClient`: `RootCAs []*x509.Certificate`, `RootCAsPEM`, `RootCAFiles`, `Certificate *tls.Certificate` or `CertificatePEM` and `KeyPEM`, `ServerName`, `InsecureSkipVerify`, built with `internal.BuildTLSClient` | `Tls(ca, identity=, server_name=, verify=)` | present; `tls_test.go` (all ten), `TestATrustAnchorIsEnoughToBuildTheOptions`, `TestAnchorsArePEMCertificatesOrBoth`, `TestVerifyingWithNoAnchorIsRefusedWhereTheOptionsAreBuilt`, `TestNotVerifyingNeedsNoAnchor`, `TestTextThatIsNotPEMIsRefused`, `TestAServerNameThatIsNeitherADNSNameNorAnAddressIsRefused`, `TestTheShapeOfAnIdentityIsChecked` |
| `weida_mqtt_connect_options`, `weida_mqtt_limits`, `_connect_options_validate` | `ConnectOptions` (§6), `(*ConnectOptions).Validate()`, which builds and validates them as a connect does | `ConnectOptions(client_id, **kw)` | present; `options_test.go`, `TestEveryOptionReachesTheConnect`, `TestTheDefaultsAreTheProtocols` |
| `weida_mqtt_limits_validate` | `NewSession` validates the limits it is given | — | present; `TestUnusableLimitsAreRefusedBySessionToo` |
| `weida_mqtt_session` | `NewSession(clientID, *ConnectOptions)`, `ClientID()`, `InFlight()`, `AwaitingPubrel()`, `IsEmpty()`, `ReceiveMaximum()`, `SendQuota()`, `Subscriptions()`, `Matching(topic)`, `Clear()`, `Close()` | `Session` | present; `TestAFreshSessionIsEmpty`, `TestTheLimitsComeFromTheOptions`, `TestTheDefaultsAreTheLibrarysLimits`, `TestASessionCanBeCleared`, `TestAClosedSessionIsRefusedWithClosed`, `TestASessionSurvivesAReconnect`, `TestTheSendQuotaIsTheServersReceiveMaximum` |
| `weida_mqtt_auth_queue`, `weida_mqtt_auth_request`, `_auth_queue_set_bound_ms` | `NewAuthenticator()` (bound 30 s, Python's `BOUND_MS`), `SetBound(d)`, `Requests(ctx) iter.Seq2[*AuthRequest, error]`, `Close()`; `AuthRequest`: `Kind()` (`Challenge`, `Finish`), `Data()`, `Respond(data)`, `Refuse(cause)`, `Close()` (§5) | `authenticator=`, `AuthRequest` | present; `auth_test.go` (all eleven), `TestAnAuthenticatorServesOneConnectAndAFailedOneClosesIt` |
| `weida_mqtt_matches`, `_check_topic_filter`, `_check_topic_name`, `_split_shared`, `weida_mqtt_shared` | `Matches(filter, topic) (bool, error)`, `CheckTopicFilter(filter) error`, `CheckTopicName(topic, allowEmpty) error`, `SplitShared(filter) (Shared, bool, error)` | `matches`, `check_topic_filter`, `check_topic_name` | present; `TestTheSpecificationsOwnWorkedExamplesMatch`, `TestALeadingWildcardNeverMatchesADollarTopic`, `TestASharedFilterMatchesOnItsFilterAlone`, `TestTheGrammarOf471`, `TestATopicNameIsNotAPattern`, `TestASharePrefixMakesASubscriptionShared` |
| `weida_mqtt_completion_is_error`, the publish op's kind and reason | `Completion{Kind, ReasonCode}` (`Sent`, `Acknowledged`, `Complete`, `Refused`; -1 at QoS 0), `Accepted()`, `IsError()` | `Completion` (no `is_error`) | present; `TestACompletionIsOneOfFourKindsAndSaysWhetherItWasAccepted`, `TestAQoS2PublishIsAwaitedToItsPubcomp` |
| `weida_mqtt_version`, `weida_mqtt_strerror` | `Version()`, `Code.String()` | `version()` | present; `TestTheLibraryIsTheVersionWeidaReports`, `TestEveryCodeMatchesItsSentinel`, `TestAnUnknownCodeIsAnUnknownError`, the combination |
| `weida_mqtt_last_error_message`, `_reason`, `_condition`, `_os_code` | not called by the package: the generated `go_mqtt_<name>` wrapper reads them in the cgo call that failed, into the `*Error`'s `Message`, `ReasonCode` (through its `Kind`), `Condition` and `OSCode` | read by `_errors.error` | present by construction; `TestARefusedTopicFilterCarriesTheRuleItBroke`, `TestTheABICodesAreNotConfusedWithAnEarlierFailure` |
| the constants (R7) | Python's six: `NormalDisconnection`, `DisconnectWithWillMessage`, `DefaultReceiveMaximum`, `DefaultTopicAliasMaximum`, `MaxTopicBytes`, `SharePrefix`; the maxima `MaxPacketSize`, `MaxKeepAlive`, `MaxInterval`, `MaxTimeout` (durations); the enumerations as typed constants (`QoS`, `RetainHandling`, `CompletionKind`, `Origin`, `Resumption`, `EventKind`, `AuthKind`, `Code`); the reason codes as the `Kind`s named for them (§3) | the six | present; `TestASharePrefixMakesASubscriptionShared`, `TestEveryConnectAndDisconnectConstantIsTheKindOfItsNameAndByte` |
| the `_fd` functions, `weida_mqtt_poll` | not exposed: a waiting goroutine parks in Go's netpoller on a duplicate of the handle's descriptor (§4) | `fileno()` on each handle | refused: a goroutine waits by blocking, not on a descriptor |
| the ops (`*_op`) | not exposed: a method starts its op, waits, and drops it with `defer` | `Op`, internal | refused: an op is the C caller's way to wait |

Every handle type (`Context`, `Client`, `Events`, `Session`, `Authenticator`, `AuthRequest`) has
`Close() error`, which releases its handle at once; a second `Close` does nothing, and one never
closed is released by `runtime.AddCleanup` once it is unreachable. A call holds the handle's read
lock for its C call only and a closed handle answers `ErrClosed` without calling C; closing a
handle ends the waits parked on it, in any goroutine, with `ErrClosed`. A test keeps what it uses
referenced until it is done with it (Go's liveness is exact). Present;
`TestAClosedSessionIsRefusedWithClosed`, `TestAClosedContextRefusesAConnectWithClosed`,
`TestClosingAClientEndsItsPendingWaitsWithClosed`.

## 3. Errors

A failure is an `*Error`:

- `Code`: the library's positive code as a `Code` (`CodeConnectionRefused` .. `CodeRuntime`, then
  the ABI's `CodeAgain`, `CodeIntr`, `CodeInval`, `CodeClosed`, `CodePanic`), whose `String()` is
  `weida_mqtt_strerror`;
- `Kind`: what failed, **the name of the Python package's exception class for it** as a `Kind`
  constant (`KindNotAuthorized`, `KindRetainNotSupported`, `KindTimeout`, `KindInvalidTopic`, ...;
  `KindMqttError` for a code this package does not know); `Kind.ReasonCode()` is its byte;
- `Message`: the library's text (Python's `cause`), the code's description when it has none;
- `ReasonCode`: the MQTT reason code byte of `Kind`, -1 for a kind MQTT gives no byte (Python's
  `reason_code`);
- `Condition`: the rule or wait that failed, when the library names one; `OSCode`: the raw OS
  error of a `KindIo` failure (Python's `os_errno`);
- `Cause`, which `Unwrap` returns: for a failed connect or re-authentication, why the
  authenticator refused (Python's `__cause__`, §5).

`errors.Is` matches an `*Error` against the sentinel of its code (`ErrConnectionRefused` ..
`ErrRuntime`, `ErrAgain`, `ErrIntr`, `ErrInval`, `ErrClosed`, `ErrPanic`: one per code, the
module's convention) and against its `Kind`, which is an `error` for that purpose: Python's
`except weida_mqtt.NotAuthorized` is `errors.Is(err, mqtt.KindNotAuthorized)`, its `except
weida_mqtt.MqttError` is `errors.As(err, &failure)`. The classification is Python's
`_errors.class_of`, implemented once in `errors.go` (`kindOf`), exactly as
[mqtt-jvm.md](mqtt-jvm.md) §3 tabulates it: a refused connect is the kind of its CONNACK code, a
server DISCONNECT the kind of its DISCONNECT code (each `UnspecifiedError` for a byte no name has),
a refused feature the kind of the code the server would have sent, a protocol failure the code
this client would send, the 14 codes without a byte one to one, and the ABI's `EAGAIN` `Timeout`,
`EINTR` `Interrupted`, `EINVAL` `InvalidArgument`, `ECLOSED` `Closed`, `EPANIC` `Panic`. So the 36
reason-code kinds, the 14 without a byte, the four of the ABI and the base: Python's family, every
name. The CONNECT and DISCONNECT tables are written with the header's `WEIDA_MQTT_CONNECT_*` and
`WEIDA_MQTT_DISCONNECT_*` constants, so a constant the library removes fails the build, and
`TestEveryConnectAndDisconnectConstantIsTheKindOfItsNameAndByte` reads the header and holds every
constant to the kind of its CamelCase name and byte, so one it adds fails the integration tier:
Python's check at import. Present; `errors_test.go` (all eighteen), `header_test.go`,
`TestARefusalCarriesTheCodeTheServerWouldHaveSent`.

A caller's own wait giving up is not an `*Error`: the wait returns its context's error
(`context.Canceled`, `context.DeadlineExceeded`), the module's convention; `KindTimeout` for
`EAGAIN` exists for the classification's completeness, and no method returns it. A value the
package refuses itself (a string with a NUL in it, a negative duration, a nil message or session,
Retain Handling 3, a byte that is no DISCONNECT code, an authenticator a second time) is `ErrInval`
with a message naming the argument, before anything reaches C. A refusal of the library (a filter
the grammar forbids, options it cannot use) is its own code and text. Present;
`TestAStringWithANulIsRefusedNotTruncated`, `TestANulByteIsRefusedNotTruncated`,
`TestANegativeDurationIsRefusedNamingIt`, `TestANegativeIntervalIsRefused`,
`TestBadArgumentsAreRefusedBeforeAnythingStarts`, `TestTheABICodesAreNotConfusedWithAnEarlierFailure`.

## 4. Waiting

| Behaviour | Verdict |
| --- | --- |
| No goroutine blocks in C: every C call passes `timeout_ms = 0`, and a call that would block parks in Go's netpoller on a duplicate of the handle's descriptor (`internal.Library.Wait`, `Library.Try`, `Take`; [weida-go.md](weida-go.md) §4) | present by construction; every integration test past its first `EAGAIN` |
| Every method that waits takes a `context.Context` first; when it ends the method attempts once more and returns that attempt's result when it succeeded, `ctx`'s error otherwise, and drops the op: a publish not yet on the wire is withdrawn, one on the wire is session state and runs to its end (the caller only stops waiting). A deadline is the timeout | present; `TestACanceledPublishLeavesTheClientUsable`, `TestAReceiveThatTimesOutLosesNothing`, `TestAnEndedContextEndsAConnectWithoutWaiting` |
| A context that already ended tries once and does not wait | present; `TestAnEndedContextTriesOnceAndDoesNotWait` |
| A receive whose context ends loses nothing: the take stays in flight in the library, and an event taken in the last attempt is the receive's result. No result is ever taken without being returned, so there is nothing to give back (`Handle.GiveBack` is for a pump into a channel, which this package has none of) | present; `TestACanceledReceiveGivesTheDeliveryBack`, `TestAReceiveThatTimesOutLosesNothing` |
| The streams as iterators (`Deliveries`, `All`, Python's `async for`): breaking out of the loop loses nothing and leaves `Events` usable, and the orderly end ends it | present; `TestTheIteratorYieldsDeliveries` |
| One goroutine publishes while another consumes on the same connection; every method from any goroutine | present; `TestOneGoroutinePublishesWhileAnotherConsumes`, `TestARefusalCarriesTheCodeTheServerWouldHaveSent` (the same refusal from a goroutine of its own) |
| The getters and `Disconnect` never wait for an operation in progress | present; `TestGettersAndDisconnectDoNotWaitForAStalledPublish` |
| Closing a handle ends the waits on it with `ErrClosed`: the receives of a closed `Events`, the operations of a closed `Client`, a connect of a closed `Context` (B-403: as in JavaScript and the JVM, where Python and BEAM let such a wait outlive the drop) | present; `TestClosingAClientEndsItsPendingWaitsWithClosed` |

## 5. Enhanced authentication

| Behaviour | Verdict |
| --- | --- |
| The authenticator is the authentication queue as an iterator of requests the caller answers: `NewAuthenticator()` makes the queue (bound 30 s, Python's `BOUND_MS`, `SetBound` to change it), the caller ranges over `Requests(ctx)` in a goroutine of its own and passes the authenticator to `Connect`, so the queue is served while the connect waits (`docs/c/mqtt.md`); the loop body answers each request with `Respond` or `Refuse`, there or from another goroutine (`internal.Queue.Serve`) | present; `TestTheRoundsAreAnsweredByTheAuthenticator`, `TestAnAuthenticatorMayAnswerFromAnotherGoroutine` |
| A refused round, a server that does not prove itself, a request no loop answers within its bound, and a challenge without an authenticator fail the connect with `ErrAuthenticationFailed` (or the library's failure of the exchange) | present; `TestARefusedChallengeFailsTheConnect`, `TestAServerThatDoesNotProveItselfIsRefused`, `TestARequestNoLoopAnswersIsRefusedAtItsBound`, `TestWithoutAnAuthenticatorTheServersChallengeFailsTheConnect` |
| Python's handler that raised: `Refuse(cause)` records `cause` (`internal.Queue.Fail`) before it refuses, and the connect's or re-authentication's `*Error` carries it as `Cause` | present; `TestARefusalForACauseFailsTheConnectWithThatCause` |
| The loop going away refuses: a loop that breaks or returns holding an unanswered request (Python's handler that returns nothing), panics, or whose context ends closes the queue, refuses the request it held and every later one, and the failure's `Cause` says why: `ErrAuthenticatorStopped`, `ErrAuthenticatorPanicked`, or the context's cause (`context.Cause`, so a context canceled with a cause names it) | present; `TestALoopThatStopsUnansweredIsARefusal`, `TestALoopWhoseContextEndsIsTheCause` |
| The authenticator lives with the client: re-authentication asks it again, and closing the client closes it, which ends the loop; a connect that fails closes it too; an authenticator serves one connect, a second is `ErrInval` | present; `TestAReauthenticationAsksTheSameAuthenticatorAgain`, `TestTheRoundsAreAnsweredByTheAuthenticator`, `TestAnAuthenticatorServesOneConnectAndAFailedOneClosesIt` |

## 6. Options

`ConnectOptions` is a struct of Python's keywords as fields; the zero value of every field is the
protocol's and Python's default. Where Go's zero value cannot say that default, the field is named
for the other case or a negative value says it. Durations are `time.Duration`, rounded to whole
milliseconds. The options are judged where they are built: `Validate()` builds them with every
setter, the Will and the TLS terms, and runs `weida_mqtt_connect_options_validate`, and every
connect does the same before it starts, so a refusal is an `*Error` naming the option rather than a
Protocol Error from the broker.

| Python keyword | Go field | Verdict |
| --- | --- | --- |
| `client_id` (positional) | `ClientID` (empty asks the server to assign one) | present |
| `clean_start=True` | `NoCleanStart bool`: Clean Start 1 by default, `true` sends 0 | present, inverted so that the zero value is Python's default; `TestEveryOptionReachesTheConnect`, `TestTheDefaultsAreTheProtocols` |
| `keep_alive=60.0` | `KeepAlive time.Duration`: 0 is 60 s, a negative value turns the mechanism off (Keep Alive 0), as `net.Dialer.KeepAlive` | present; `TestTheDefaultsAreTheProtocols`, `TestANegativeKeepAliveTurnsItOff`, `TestAValueTheLibraryCannotUseIsRefused` |
| `session_expiry`, `connect_timeout`, `ping_timeout` (seconds) | `SessionExpiry`, `ConnectTimeout`, `PingTimeout` (`time.Duration`; 0 none or the library's default, a negative one `ErrInval`) | present; `TestANegativeIntervalIsRefused`, `TestEveryOptionReachesTheConnect` |
| — | `WriteTimeout` (`weida_mqtt_connect_options_set_write_timeout_ms`) | present, an addition (as JavaScript's, the JVM's and BEAM's) |
| `user_name`, `password`, `authentication_method`, `authentication_data` | `UserName`, `AuthenticationMethod` (`""` none), `Password`, `AuthenticationData` (`[]byte`, nil none) | present; `TestAnUnusableOptionIsRefusedWhereItIsChecked`, `TestEveryOptionReachesTheConnect` |
| `request_response_information=False`, `request_problem_information=True` | `RequestResponseInformation`, `NoProblemInformation` (inverted, as `NoCleanStart`) | present; `TestEveryOptionReachesTheConnect` |
| `will`, `tls`, `user_properties` | `Will *Will`, `TLS *TLS`, `UserProperties []UserProperty` (in order, repeatable names) | present; `TestAWillTopicIsATopicName`, `TestEveryOptionReachesTheConnect` |
| `receive_maximum`, `maximum_packet_size`, `topic_alias_maximum`, `max_subscription_ids`, `incoming_queue` | `ReceiveMaximum uint16`, `MaximumPacketSize uint32`, `TopicAliasMaximum uint16`, `MaxSubscriptionIDs`, `IncomingQueue uint64`; 0 is the library's default. Every limit but the Topic Alias Maximum refuses 0 (`Limits::validate`), and the Topic Alias Maximum's default is 0, so 0 loses no value a caller could set | present; `TestTheLimitsComeFromTheOptions`, `TestTheDefaultsAreTheLibrarysLimits`, `TestAValueTheLibraryCannotUseIsRefused`, `TestEveryOptionReachesTheConnect` |
| — (the six `Limits` fields with no keyword) | `MaxUserProperties`, `IncomingQueueBytes`, `MaxInflight`, `MaxInflightBytes`, `MaxAliasBytes`, `MaxAddresses` | present, an addition (as JavaScript's, the JVM's and BEAM's); `TestEveryOptionIsOneTheLibraryTakes` |

## 7. Deliberate differences from the Python package

| Python | Go | Why |
| --- | --- | --- |
| two surfaces: `weida_mqtt` (asyncio) and `weida_mqtt.sync` (blocking) | one: every method that waits blocks its goroutine and takes a `context.Context` first, and concurrency is goroutines | a blocked goroutine is Go's future, as a blocked process is BEAM's; Python's sync suite (`test_sync.py`) is the interop tests run from goroutines of their own. `test_the_qos_2_round_trip_runs_unchanged_in_synchronous_form`, `test_the_session_is_the_same_object_in_both_surfaces`, `test_only_the_three_handles_differ` and the other surface tests have no counterpart |
| `sync.Deliveries.recv(timeout=)`; `sync.Client.publish` without a timeout | every waiting method takes a context, `Publish` too: its end drops the operation as a cancel does (a publish on the wire runs to its end) | Go has one cancellation idiom, the context; a method without one would be the odd one out (as the JVM's blocking `publish` takes a timeout) |
| the caller's own wait giving up is `Timeout` | the context's error | the module's convention, and what every Go API returns |
| 51 exception classes | one `*Error` with `Code` and `Kind`, `errors.Is` on both (§3) | Go's errors are values; the class name is the `Kind` |
| a refusal of the library at construction (`ConnectOptions`, `check_topic_filter`) raised as `ValueError(cause)` | the `*Error` itself, with the library's code, text and condition, from `Validate` or the connect | it keeps the code and the rule, as JavaScript, the JVM and BEAM do; Go-side refusals are `ErrInval` (Python's `TypeError` and `ValueError`; a value of the wrong type does not compile) |
| `ConnectOptions(...)` validated at construction | a struct literal, validated by `Validate()` and by every connect before it starts | a struct literal cannot run code; the refusal still precedes the wire (`TestAConnectRefusesWhatItCannotSendBeforeItStarts`) |
| keyword arguments with `None` defaults | struct fields whose zero value is the default, `NoCleanStart` and `NoProblemInformation` inverted, a negative `KeepAlive` off, pointers (`*time.Duration`) only where none and zero differ (`MessageExpiry`, `DisconnectOptions.SessionExpiry`), `""` for none of an optional string written, `*string` for one read | Go's idiom for options; `TestTheDefaultsAreTheProtocols` checks the wire |
| `Context.connect` returns a tuple `(client, events)` | `(*Client, *Events, error)` | Go's multiple results |
| `Context.sharing(other)` | — | a `*Context` is shared by passing the pointer |
| the `Client` properties read the library on each access and raise `Closed` once dropped | the CONNACK's declarations copied out when the connection is made: never a C call, never an error, the closed connection's still after `Close` | they do not change while a connection lives; `TestClosingAClientEndsItsPendingWaitsWithClosed` |
| `Session` properties raise `Closed` once dropped | the getters answer the zero value once closed (the C getters' answer for no handle), `Subscriptions`, `Matching` and `Clear` `ErrClosed` | the root package's convention (`Replier.Path`); `TestAClosedSessionIsRefusedWithClosed` |
| `Client.session` is `None` without a session | the connection's own session | the C ABI hands it out for exactly that, as in JavaScript, the JVM and BEAM; `TestTheSessionOfAPlainConnectResumes` |
| `Session.subscriptions` are `(filter, granted_qos, subscription_id)` triples | `SubscriptionRecord`s with every field of the snapshot | the snapshot has seven fields |
| `Delivery.properties`, a dict of eight keys | the eight are fields of `Delivery` | a struct names its fields |
| the iterator ends at the orderly end; `recv` raises `NotConnected` there | `Recv` returns `io.EOF`, the iterators end; `NextEvent` returns `ErrNotConnected`, then `io.EOF` | `io.EOF` is Go's end of a stream; `NextEvent` keeps Python's `next_event`, which reports the end as an error |
| `("abandoned", (packet_id, cause))` with the cause as text | `Event.Cause`, an `*Error` | the event carries the library's code, reason and OS error |
| the authenticator a callable that returns the answer, raises, or is a coroutine | an iterator of requests the caller ranges over in a goroutine of its own and answers with `Respond` or `Refuse(cause)` (§5) | a callback inside a wait would run on the waiting goroutine; an iterator lets the caller answer from any goroutine, block or delegate, as BEAM's process and the JVM's thread do. `test_a_coroutine_handler_needs_the_asyncio_surface` and `test_the_asyncio_connect_is_chained_the_same_way` have no counterpart |
| `__repr__` | `String()` on the values and handles | Go's `fmt.Stringer` |
| an exception survives `pickle`; `Message` keeps the `bytes` object given | — | no counterpart: a Go error is a value a program sends where it likes; a `[]byte` is the caller's slice, read when the message is published |
| durations in seconds (floats) | `time.Duration` | Go's durations |
| the GIL released while a sync call blocks; the Proactor fallback; `library_path()`, the loader rule | — | no counterpart: no goroutine waits in C, Go's netpoller watches every descriptor, and the archive is linked statically (the loader rule is README §2 rule 4's: Go has no loader) |

What the package adds over Python, each from the C ABI (the JavaScript, JVM and BEAM packages'
additions): `Client.Resumption`, `Client.Subscriptions`, `ServerLimits.SendPacketCeiling`,
`SplitShared`, `CheckTopicName`'s `allowEmpty`, `WriteTimeout` and the six further limits,
`Completion.IsError`, `Code.String`, the maxima, `Authenticator.SetBound`, `Events.All`, and the
`Code` of a failure.

## 8. Test evidence

Every case of the Python suite has a Go test, in the tier Python has it in, except the rows of §7
that have no counterpart; the JVM suite's additions (`AcksTest`, the hardening and interop cases
it added) are here too. 111 tests: 62 unit, 49 integration.

**Against rumqttd 0.20.0**, this client on both sides of the broker (`interop_test.go`, 20 tests,
all run on darwin-arm64 with the broker started): `TestAQoS2PublishIsAwaitedToItsPubcomp`,
`TestTheWholeRoundTripFromGo`, `TestEmptyBytesArriveAsEmptyBytesAndNotAsNone`,
`TestTheIteratorYieldsDeliveries`, `TestASubscriptionIdentifierNamesTheFilterThatMatched`,
`TestARetainedValueIsStoredAndThenDeleted`, `TestTheSessionOfAPlainConnectResumes`,
`TestASessionSurvivesAReconnect`, `TestTheSendQuotaIsTheServersReceiveMaximum`,
`TestTheConnackReachesGo`, `TestARefusalCarriesTheCodeTheServerWouldHaveSent`,
`TestAnUnsubscribeLengthMismatchIsReportedAndNotGuessed` (rumqttd 0.20.0's measured disagreement,
[mqtt-py.md](mqtt-py.md) §8), `TestAUseAfterDisconnectIsNotConnected`,
`TestNextEventReportsTheEndAsAnError`, `TestACanceledPublishLeavesTheClientUsable`,
`TestACanceledReceiveGivesTheDeliveryBack`, `TestAReceiveThatTimesOutLosesNothing`,
`TestAnEndedContextTriesOnceAndDoesNotWait`, `TestOneGoroutinePublishesWhileAnotherConsumes`,
`TestClosingAClientEndsItsPendingWaitsWithClosed`. The CI images have no rumqttd (B-400), so there
these tests skip, naming the command that starts one.

**Against scripted peers** (`peer_test.go`, a `net` or `crypto/tls` listener answering packet by
packet, which parses what the client sent): TLS with trusted and untrusted authorities, anchors as
PEM, as `*x509.Certificate`, as a file and as a list, a certificate for another name, no
verification, and a client identity in both forms the server asks for (`tls_test.go`, 10); the
AUTH rounds, an answer from another goroutine, a refusal, a loop that stops, a server that does not
prove itself, a refusal for a cause, a loop whose context ends, a request at its bound, the
challenge without an authenticator, a re-authentication and one without a method (`auth_test.go`,
11); a publish never acknowledged, arguments refused before anything starts, the codes of a
SUBACK (one a refusal) and an UNSUBACK, a QoS 1 delivery's packet identifier and its PUBACK, the
CONNACK's Maximum Packet Size, every option and the defaults on the wire of the CONNECT, and a
connect whose context ends (`hardening_test.go`, 7). Those values are read through out-pointers,
which gcc on x86-64 read before the call when an addon of the JavaScript package read them in the
same argument list ([mqtt-js.md](mqtt-js.md) §8); the package calls, checks, then reads, and
these tests run in the `ci` tier of both Linux jobs.

Not ported: the Python suite's wall-clock bound (`test_the_deadline_is_where_cancellation_goes`
asserts the receive waited more than 0.2 s; `AGENTS.md` forbids it, and
`TestAReceiveThatTimesOutLosesNothing` keeps what it is about); `test_the_gil_is_released_while_blocked`,
`test_proactor.py`, `test_load.py` and the pickle test (§7: no counterpart);
`test_payload_is_the_bytes_object_given` and the read-back of every option, which a Go struct makes
a tautology (the options' read-back is replaced by their bytes on the wire,
`TestEveryOptionReachesTheConnect`); the tests of a `TypeError` for an argument of the wrong type,
which does not compile.

## 9. Packaging

| Row | Verdict |
| --- | --- |
| The package links `libweida_full.a` with the module's system libraries ([weida-go.md](weida-go.md) §5); a binary that imports `weida` and `mqtt` links the archive once (on darwin the linker warns that `-lweida_full` and the system libraries are named twice, once per package, and takes each member once) | present; `cmd/weida-combination` imports both: `check.sh` checks it needs no weida shared library and defines `weida_version` once, and runs it, `go combination: ok libweida_full <version> (mqtt, weida)` |
| One archive serves weida and mqtt: `mqtt.Version()` is `weida.Version()` | present; `TestTheLibraryIsTheVersionWeidaReports`, the combination |
| The combination's mqtt part needs no peer: a context, a session from validated options, the matcher, a refusal's record read through the same archive, and a connect refused before it starts | present; `cmd/weida-combination/mqtt.go` |
| The CI: `go-linux-amd64` and `go-linux-arm64` find the package by `./...` (no job names it), vet it with and without the `integration` tag, run its unit tier on a push and both tiers on the nightly and a release tag | present; `crates/go/weida/check.sh` |
| macOS | present on arm64 by hand: `develop.sh`, both tiers; no job runs it there (README §5 answer 7 of the plans) |
| Windows | absent: no Windows Go job, and the waits are on POSIX descriptors |
| A tagged module release | the module's: `publish-go` releases the module with every package in it ([weida-go.md](weida-go.md), "Publishing"), present there as a dry run; no package has a release of its own |

## 10. What is not mapped

| C ABI | Verdict |
| --- | --- |
| `weida_mqtt_client_connect`, `_connect_session`, `_connect_with` | present through `weida_mqtt_client_connect_full`, which takes the session and the queue as NULL where these leave them out |
| `weida_mqtt_message_delete_retained` | present as `DeleteRetained`, a `Message` with RETAIN 1 and an empty payload, built like any other |
| `weida_mqtt_message_check`, `weida_mqtt_subscription_check`, `weida_mqtt_server_limits_require`, `_check_topic_alias` | absent: the publish and subscribe ops run the same checks against the same limits before the wire and fail with the same kinds (`TestARefusalCarriesTheCodeTheServerWouldHaveSent`); a separate pre-check is the C caller's way to ask before building an op, and Python has none (as in JavaScript, the JVM and BEAM) |
| `weida_mqtt_connect_options_keep_alive_seconds`, `_effective_ping_timeout_us`, `_effective_write_timeout_us` | absent: values derived from the options for a C caller's own timers; the library applies them, and `Client.KeepAlive` reads the one in force |
| `weida_mqtt_subscriptions_find` and the per-index getters | present as the copied-out `SubscriptionRecord`s; `find` is a search of the slice |
| `weida_mqtt_last_error_*` | present inside the `go_mqtt_` wrappers (§2) |
| `weida_mqtt_poll` | refused (§2): the netpoller waits |

## 11. Sources

`crates/go/weida/mqtt/` (`cgo.go`, `errors.go`, `values.go`, `options.go`, `context.go`,
`client.go`, `events.go`, `session.go`, `auth.go`, the tests); `crates/go/weida/internal/` (its
`README.md`: the package contract; `queue.go`, `wait.go`, `handle.go`, `tls.go`, `values.go`);
`crates/go/weida/include/weida_mqtt.h` and `weida_mqtt_go.h`; `crates/go/weida/cmd/weida-combination/`;
`crates/go/weida/check.sh`, `develop.sh`; [mqtt-c.md](mqtt-c.md), [../c/mqtt.md](../c/mqtt.md),
[mqtt-py.md](mqtt-py.md), [mqtt-js.md](mqtt-js.md), [mqtt-jvm.md](mqtt-jvm.md),
[mqtt-beam.md](mqtt-beam.md), [weida-go.md](weida-go.md), [mqtt.md](mqtt.md).
