# Core NATS for Go (`crates/go/weida/nats`, against the C ABI `libweida_nats` and the Python package `weida_nats`) — feature parity

## 1. What a row means

The package `nats` of the Go module `git.doodleshnookie.net/tuco86/weida/crates/go/weida`
(imported as `.../crates/go/weida/nats`) is cgo over `weida_nats.h`, linking the functions of
`libweida_nats` from `libweida_full.a`, the archive every package of the module links
([weida-go.md](weida-go.md) §5): the Core NATS client of `crates/nats/weida-nats` for Go, over its
C ABI ([nats-c.md](nats-c.md), [../c/nats.md](../c/nats.md)). It has two references, and every
row is read against both:

- the **C ABI**: every function of `weida_nats.h` is mapped here or has a row in §10 saying why
  not;
- the **Python package** `weida_nats` ([nats-py.md](nats-py.md)), which is the API reference: its
  functions, classes and options are here in Go's idiom (a `context.Context` first on every method
  that waits, `Close() error` on every handle type, `*Error` with sentinels and `errors.Is`, a
  struct for keyword arguments, `iter.Seq2` for streams, the request queue as an iterator of
  requests the caller answers), and every deliberate difference is a row of §7.

The protocol-level parity against the NATS client protocol is [nats.md](nats.md) and the
comparison with nats-py is [nats-py.md](nats-py.md)'s; neither is repeated. The JavaScript, JVM
and BEAM packages ([nats-js.md](nats-js.md), [nats-jvm.md](nats-jvm.md),
[nats-beam.md](nats-beam.md)) took the same decisions where Go has the same reasons, and this
document says where. The reference package of the Go wave is `mqtt` ([mqtt-go.md](mqtt-go.md)),
whose structure, conventions and test style this package copies. Verdicts are **present** (with
the test), **refused** (with the reason) or **absent** (with the reason); there is no "partial".

The infrastructure the package shares with the root package `weida` and the other protocol
packages (handles, waits in Go's netpoller, the record of a failure, request queues, the client
TLS terms, values crossing cgo) is `crates/go/weida/internal`; its `README.md` is the package
contract and [weida-go.md](weida-go.md) §2 to §5 describe it. It holds here unless a row below
says otherwise.

The tests are in the package: 48 in the unit tier (`errors_test.go`, `options_test.go`,
`values_test.go`: kinds, options, credential forms, TLS terms, subjects, values, durations, the
signer's queue, connects refused before they start; no socket, no file) and 81 in the integration
tier, build tag `integration` (`connection_test.go`, `refusals_test.go`, `credentials_test.go`
against the scripted routing server of `scripted_test.go`; `tls_test.go` against the same server
speaking TLS with certificates made by `testkit.NewAuthority` in the test; `interop_test.go`, 8
against a real `nats-server`; and `header_test.go`, which reads the header). No test has a time
limit and none asserts a wall-clock bound (`AGENTS.md`); go test's `-timeout` is the hang guard.
A request a test expects answered has a window of an hour (`patient`): the window is the
library's argument, not the test's limit. Measured on darwin-arm64 (`develop.sh`, both tiers,
nats-server 2.15.3 on `PATH`: 129 passed, none skipped; again under `-race`) and in the
`go-linux-amd64` and `go-linux-arm64` jobs (the unit tier, and both tiers with the tier forced to
`ci`; the 8 nats-server tests skip there, §8).

**Which server.** The interop tests start their own **nats-server** (2.15.3 when measured) per
test on `127.0.0.1` at a port it chooses (`-a 127.0.0.1 -p -1`, read back from its log, readiness
observed in the log rather than slept on), as the Python, JavaScript and JVM packages' do; where
`nats-server` is not on `PATH` they skip, naming the five ways to install it. No CI image has one
([../BACKLOG.md](../BACKLOG.md) B-400), so in the CI they skip.

### 1.1 How the package is built

| File | What it holds |
| --- | --- |
| `cgo.go` | the package documentation, the cgo preamble (`-lweida_full` and the system libraries, `weida_nats_go.h`), `Version`, `lib`, `rec`, `check` |
| `errors.go` | `Code` and its 30 constants, `Kind` and its 30, `Error`, one sentinel per code |
| `values.go` | `Message`, `Header`, `RemoteInfo`, `State` and `StateKind`, `Refusal` and `RefusalKind`, the subject functions, the constants, the header block a publish builds |
| `options.go` | `ConnectOptions`, `TLS` |
| `connection.go`, `subscription.go`, `signer.go` | `Connect`, `ConnectSharing`, `ConnectCurrent` and the handle types: `Connection`, `Subscription`, `Refusals`, `Signer` and `NonceRequest`; the reactor, counted |

Every fallible C function is called through its `go_nats_<name>` wrapper of
`include/weida_nats_go.h`, which passes `timeout_ms = 0` and copies the thread-local record of a
failure into Go's memory in the same cgo call. What a call hands out and the package only reads
(a message, the replies of a scatter-gather, the server's INFO, a state, a refusal, a nonce) is
copied into Go values in the call that made it and dropped. A value the package builds (the
connection options, a header block, the TLS terms) is built from all of its fields for the call
that needs it and dropped after it. Each value read through an out-pointer is read in a statement
after the call that wrote it (gcc on x86-64 reads an argument list in an order of its own,
[mqtt-js.md](mqtt-js.md) §8).

## 2. Functions

| C ABI | Go (`nats`) | Python | Verdict |
| --- | --- | --- | --- |
| `weida_nats_context_owned`, `_drop`, `weida_nats_connection_connect`, `_connect_tls` and the connect op (`_op_fd`, `_op_wait`, `_op_drop`) | `Connect(ctx, host, port uint16, *ConnectOptions) (*Connection, error)`: a connection that owns a reactor of `WorkerThreads` threads (one by default, as Python's); `_connect_tls` when `ConnectOptions.TLS` is given. The options, the TLS terms and the host are built and validated before anything starts, the op is started, awaited and dropped on every path, which aborts an unfinished connect | `await weida_nats.connect(host, port, worker_threads=1, tls=None, **options)`, `sync.connect` | present; every integration test, `TestAConnectRefusesWhatItCannotSendBeforeItStarts`, `TestAReactorNeedsAWorkerThread`, `TestAnEndedContextEndsAConnectWithoutWaiting` |
| the context shared | `ConnectSharing(ctx, other, host, port, *ConnectOptions)`: a second connection on `other`'s reactor; `WorkerThreads` in its options is `ErrConfiguration`, a closed `other` `ErrClosed`. The reactor counts the connections on it and is released with the last one closed (one never closed by the garbage collector) | `Connection.connect_sharing`, `sync.connect_sharing` | present; `TestTheAmbientReactorIsAbsentAndASecondConnectionCanShareTheFirstOnes`, `TestASharedConnectTakesNoWorkerThreads` |
| — | `ConnectCurrent()`: always `ErrRuntime`, naming the absent ambient reactor | `Connection.connect_current` | present as Python's refusal; `TestTheAmbientReactorIsAbsent` |
| `weida_nats_connection` getters: `_info`, `_max_payload`, `_headers_supported`, `_is_lame_duck`, `_state`, `_refusals` | `Info() (*RemoteInfo, error)`, `MaxPayload() (uint64, error)`, `HeadersSupported() (bool, error)`, `IsLameDuck() (bool, error)`, `State() (State, error)`, `Refusals() (*Refusals, error)`; each reads the library now, `ErrClosed` once the handle is closed | the same methods | present; `TestAPublishReachesASubscription`, `TestInfoIsASnapshotOfEveryFieldTheServerSent`, `TestALaterInfoCarriesTheLameDuckNotice` |
| `weida_nats_connection_publish`, `_publish_with` and their op, `weida_nats_headers` (`_new`, `_push`, `_set_status`, `_set_description`, `_drop`) | `Publish(ctx, subject, payload)`, `PublishWith(ctx, subject, PublishOptions{ReplyTo, Headers []Header, Status, Description, Payload})`: `Headers` nil sends no block, an empty slice an empty one; a status or a description sends one | `publish`, `publish_with(subject, *, reply_to=, headers=, payload=)` | present; `TestHeadersCrossInBothDirections`, `TestAPublishWithAReplySubjectCarriesIt`, `TestAPayloadAboveMaxPayloadIsRefusedBeforeTheWire`, `TestEmptyBytesArriveAsEmptyBytes`, `TestHeadersAndAReplySubjectCrossNatsServer` |
| `weida_nats_connection_subscribe`, `_subscribe_with_queue_group` and their op | `Subscribe(ctx, subject)`, `SubscribeWithQueueGroup(ctx, subject, queueGroup)` | the same | present; `TestTheTwoWildcardsReachTheRightSubscription`, `TestAQueueGroupTravelsInTheSubLine`, `TestAQueueGroupGetsOneCopyPerPublicationFromNatsServer` |
| `weida_nats_connection_request` and its op | `Request(ctx, subject, payload, window time.Duration) (*Message, error)`: the window mandatory and distinct from `ctx`; a `Message`, `ErrNoResponders` or `ErrRequestTimeout` | `request(subject, payload, timeout)` | present; `TestARequestIsAnswered`, `TestARequestAnsweredByAResponderElsewhere`, `TestARequestWithoutAResponderTimesOut`, `TestA503IsNoRespondersAndNotTheTimeoutKind`, `TestACanceledRequestLeavesTheConnectionUsable`, `TestTheRoundTripAgainstNatsServer`, `TestAResponderOnAnotherConnectionAnswersARequester` |
| `weida_nats_connection_request_many`, its op, `weida_nats_replies` (`_len`, `_at`, `_drop`) | `RequestMany(ctx, subject, payload, window, maxReplies uint64) ([]*Message, error)`, in arrival order, which may be empty | `request_many(subject, payload, timeout, max_replies)` | present; `TestRequestManyCollectsWhatArrivedInTheWindow`, `TestRequestManyCollectsEveryResponderOfNatsServer`, `TestABadWindowOrCountIsAConfigurationError` |
| `weida_nats_connection_flush`, `_close`, `_lame_duck_notice`, `_closed` and their ops | `Flush(ctx)`, `Shutdown(ctx)` (the C close: idempotent), `LameDuckNotice(ctx) (bool, error)`, `Closed(ctx) (State, error)` (the state it left to) | `flush`, `close`, `lame_duck_notice`, `closed` | present; `TestShuttingDownTwiceIsNotAFailure`, `TestALaterInfoCarriesTheLameDuckNotice`, `TestTheConnectionEndsWhenTheServerGoesAway`, `TestAFailedConnectionKeepsTheReasonInItsState`, `TestTheConnectionEndsWhenNatsServerGoesAway`; §7 for the name |
| `weida_nats_connection_drop` | `(*Connection).Close()`: releases this handle; the connection ends with its last handle | garbage collection, `drop()` | present; `TestASubscriptionOutlivesTheConnectionObject`, `TestClosingAConnectionEndsItsPendingWaitsWithClosed` |
| `weida_nats_subscription` | `Subscription`: `Next(ctx) (*Message, error)` (`io.EOF` once ended), `TryNext()` (nil and no error for nothing queued), `Messages(ctx) iter.Seq2[*Message, error]`, `Unsubscribe(ctx)`, `UnsubscribeAfter(ctx, maxMsgs)`, `SID()`, `Subject()`, `QueueGroup() (string, bool)`, `Dropped()`, `Refusal()`, `Close()` (unsubscribes) | `Subscription` with `next`, `try_next`, `async for`, `next_msg(timeout)` | present; `TestASubscriptionIsAnIteratorThatEndsWithIt`, `TestBreakingOutOfTheIteratorLosesNothing`, `TestUnsubscribeAfterOneEndsTheSubscription`, `TestAnUnsubscribeDoesNotWaitBehindAPendingReceive`, `TestACanceledNextLeavesTheSubscriptionUsable`, `TestAMessageTakenByACanceledNextIsNotLost`, `TestAReceiveWhoseContextEndsLosesNothing`, `TestAFullQueueDropsACopyAndCountsIt`, `TestARefusalThatEndsASubscriptionIsOnTheSubscription` |
| `weida_nats_refusals`, `weida_nats_refusal` | `Refusals`: `Next(ctx) (*Refusal, error)` (`io.EOF` once the connection ended), `TryNext()`, `All(ctx) iter.Seq2[*Refusal, error]`, `Lost()`, `Close()`; `Refusal{Kind, Subject *string, Reason}`; `RefusalKind` (`RefusalPermissionViolation`, `RefusalInvalidSubject`, `RefusalSubscriptionLimit`, `RefusalUnknown`, whose `String` is Python's member name) | `Refusals`, `Refusal`, `RefusalKind` | present; `refusals_test.go` (all eight), `TestARefusalKindThePackageDoesNotKnowIsUnknown`, `TestEveryRefusalKindOfTheHeaderHasAMember` |
| `weida_nats_message`, `weida_nats_header_block` (`_status`, `_description`, `_len`, `_name_at`, `_value_at`, `_find`) | `Message{Subject, SID, ReplyTo *string, Payload, Headers []Header, Status, Description *string, IsNoResponders}` (`Headers` nil for a MSG, non-nil for an HMSG; `Status` -1 for none); `(*Message).Header(name, ignoreCase)`, the first entry a name selects, a search of `Headers` | `Message` (`subject`, `subject_str`, `sid`, `reply_to`, `payload`, `headers`, `status`, `is_no_responders`) | present; `TestAPublishReachesASubscription`, `TestHeadersCrossInBothDirections`, `TestASubjectThatIsNotUTF8ReadsBackUnchanged`, `TestAHeaderIsFoundByItsNameTheFirstOfARepeatedOneWinning` |
| `weida_nats_info` | `RemoteInfo`: the fifteen INFO fields, the strings and `Port` pointers (nil where the server sent none), `ConnectURLs` | `RemoteInfo` | present; `TestInfoIsASnapshotOfEveryFieldTheServerSent` |
| `weida_nats_state` | `State{Kind StateKind, Why}`, `IsUsable()`; `StateConnected`, `StateClosed`, `StateFailed`, whose `String` is Python's `name` | `State` (`name`, `why`, `is_usable`) | present; `TestAStateIsOneOfThree`, `TestEveryStateOfTheHeaderIsAKind`, `TestAFailedConnectionKeepsTheReasonInItsState` |
| `weida_nats_connection_options` and `_validate` | `ConnectOptions` (§6), `(*ConnectOptions).Validate()`, which builds them as a connect does, runs the library's validation and builds the TLS terms | `**options` | present; `options_test.go`, `TestAConnectionOptionReachesTheConnectLine` |
| `weida_nats_tls_client` | `TLS`, the module's `internal.TLSClient`: `RootCAs []*x509.Certificate`, `RootCAsPEM`, `RootCAFiles`, `Certificate *tls.Certificate` or `CertificatePEM` and `KeyPEM`, `ServerName`, `InsecureSkipVerify`, built with `internal.BuildTLSClient` | `TlsConfig(ca, identity=(chain, key), server_name=, verify=)` | present; `tls_test.go` (all fourteen), `TestATrustAnchorIsEnoughToBuildTheTerms`, `TestAnchorsArePEMCertificatesOrBoth`, `TestVerifyingWithNoAnchorIsTheConnectsRefusal`, `TestNotVerifyingNeedsNoAnchor`, `TestTextThatIsNotPEMIsRefused`, `TestAServerNameThatIsNeitherADNSNameNorAnAddressIsRefused`, `TestTheShapeOfAnIdentityIsChecked` |
| `weida_nats_nonce_queue`, `weida_nats_nonce_request` | `Signer` (§5): `NewSigner()` (bound 30 s, Python's `BOUND_MS`), `SetBound(d)`, `Requests(ctx) iter.Seq2[*NonceRequest, error]`, `Close()`; `NonceRequest`: `Nonce()`, `Answer(signature, publicKey)`, `Refuse(cause)`, `Close()`; given as `ConnectOptions.Signer` (with `JWT`) or `NKeySigner` | `signer=`, `nkey_signer=` | present; `credentials_test.go` (all fourteen), `TestASignerHasNothingWaitingAndABound`, `TestARefusedConnectLeavesItsSignerUnclaimed` |
| `weida_nats_subject_matches`, `_check_publish_subject`, `_check_subscribe_subject`, `_check_queue_group` | `Matches(pattern, subject) (bool, error)`, `CheckPublishSubject`, `CheckSubscribeSubject`, `CheckQueueGroup`: nil, or `ErrInvalidSubject` with the rule as `Condition` | `matches`, `check_publish_subject`, `check_subscribe_subject`, `check_queue_group` | present; `TestMatchesFollowsTheServersRule`, `TestAPublishSubjectHasNoWildcardAndNoEmptyToken`, `TestASubscribeSubjectMayHaveWildcardsInTheirPlace`, `TestAQueueGroupIsAName`, `TestARefusedSubjectCarriesTheRuleItBroke` |
| `weida_nats_version`, `weida_nats_strerror` | `Version()`, `Code.String()` | `version()` | present; `TestEveryCodeMatchesItsSentinel`, `TestAnUnknownCodeIsAnUnknownError`, the combination |
| `weida_nats_last_error_message`, `_condition`, `_max`, `_os_code` | not called by the package: the generated `go_nats_<name>` wrapper reads them in the cgo call that failed, into the `*Error`'s `Message`, `Condition`, `Max` and `OSCode` | read by `_errors.error` | present by construction; `TestARefusedSubjectCarriesTheRuleItBroke`, `TestTheABICodesAreNotConfusedWithAnEarlierFailure`, `TestAPayloadAboveMaxPayloadIsRefusedBeforeTheWire` (`Max`) |
| the constants (R7) | Python's three: `NoResponders` (503), `DefaultPort` (4222), `InboxPrefix` (`"_INBOX."`, which the library exports no constant for); the defaults and bounds `DefaultPingInterval`, `DefaultHandshakeTimeout`, `DefaultWriteTimeout` (durations), `DefaultMaxPingsOut` .. `DefaultMaxControlLine`, `MaxRefusalQueue`; `SubjectSeparator`, `SubjectMatchOne`, `SubjectMatchMany`; the enumerations as typed constants (`StateKind`, `RefusalKind`, `Code`) | the three | present; `TestTheModuleConstantsAreTheLibrarys` |
| the `_fd` functions, `weida_nats_poll` | not exposed: a waiting goroutine parks in Go's netpoller on a duplicate of the handle's descriptor (§4) | `fileno()` on each handle | refused: a goroutine waits by blocking, not on a descriptor |
| the ops (`*_op`) | not exposed: a method starts its op, waits, and drops it with `defer` | `Op`, internal | refused: an op is the C caller's way to wait |

Every handle type (`Connection`, `Subscription`, `Refusals`, `Signer`, `NonceRequest`) has
`Close() error`, which releases its handle at once; a second `Close` does nothing, and one never
closed is released by `runtime.AddCleanup` once it is unreachable. A call holds the handle's read
lock for its C call only and a closed handle answers `ErrClosed` without calling C; closing a
handle ends the waits parked on it, in any goroutine, with `ErrClosed`. A subscription and a
refusals reader keep their connection alive in the library, so a program that keeps a
subscription and closes the `Connection` still has its messages (Python's parent link). A test
keeps what it uses referenced until it is done with it (Go's liveness is exact). Present;
`TestASubscriptionOutlivesTheConnectionObject`, `TestClosingAConnectionEndsItsPendingWaitsWithClosed`.

## 3. Errors

A failure is an `*Error`:

- `Code`: the library's positive code as a `Code` (`CodeIO` .. `CodeConfiguration` in the
  library's declaration order, then the ABI's `CodeAgain`, `CodeIntr`, `CodeInval`, `CodeClosed`,
  `CodePanic`), whose `String()` is `weida_nats_strerror`;
- `Kind`: what failed, **the name of the Python package's exception class for it** as a `Kind`
  constant (`KindNoResponders`, `KindRequestTimeout`, `KindInvalidSubject`, `KindTlsRequired`, ...;
  `KindNatsError` for a code this package does not know);
- `Message`: the library's text (Python's `cause`), the code's description when it has none;
- `Condition`: the rule or step that failed (a subject's broken rule, the server's `-ERR`
  sentence, the handshake step that was waiting), `""` otherwise; `Max`: the bound that was
  exceeded, -1 for none (Python's `max`); `OSCode`: the raw OS error of a `KindIo` failure
  (Python's `os_errno`);
- `Cause`, which `Unwrap` returns: for a failed connect, why its signer refused (Python's
  `__cause__`, §5).

`errors.Is` matches an `*Error` against the sentinel of its code (`ErrIO` .. `ErrConfiguration`,
`ErrAgain`, `ErrIntr`, `ErrInval`, `ErrClosed`, `ErrPanic`: one per code, the module's convention)
and against its `Kind`, which is an `error` for that purpose: Python's `except
weida_nats.NoResponders` is `errors.Is(err, nats.KindNoResponders)`, its `except
weida_nats.NatsError` is `errors.As(err, &failure)`. The classification is Python's
`_errors.class_of`: each of the library's 25 codes is the CamelCase of its constant's name, and
the ABI's are `EAGAIN` `RequestTimeout` (the caller's own wait giving up, what Python's blocking
`next_msg` raises), `EINTR` `Interrupted`, `EINVAL` `InvalidArgument`, `ECLOSED` `Closed`,
`EPANIC` `Panic`: Python's 29 classes and the base, every name. The table is written with the
header's `WEIDA_NATS_E*` constants, so a constant the library removes fails the build, and
`TestEveryLibraryCodeIsTheKindOfItsName` reads the header and holds every constant below the
ABI's to the kind of its CamelCase name, so one it adds fails the integration tier: Python's check
at import. Present; `errors_test.go` (all thirteen), `header_test.go`.

A caller's own wait giving up is not an `*Error`: the wait returns its context's error
(`context.Canceled`, `context.DeadlineExceeded`), the module's convention; `KindRequestTimeout`
for `EAGAIN` exists for the classification's completeness, and no method returns it. A request's
window closing is the library's `ErrRequestTimeout`, a different fact from the caller's `ctx`
ending. A value the package refuses itself is the class Python raises for it: a string with a NUL
in it is `ErrInval` naming the argument (Python's `ValueError`; a C string cannot carry a NUL); a
negative duration (an option, a window, a signer's bound), a contradiction of credential forms, a
user without a password, a signer without a JWT and a negative `WorkerThreads` are
`ErrConfiguration` naming it (Python's `Configuration`). A refusal of the library (a subject the
grammar forbids, options it cannot use, a queue above 2^61 - 1) is its own code and text. Present;
`TestAStringWithANulIsRefusedNotTruncated`, `TestANegativeDurationIsAConfigurationErrorNamingIt`,
`TestADurationIsWholeMillisecondsRoundedAndANegativeOneIsRefused`,
`TestTwoFormsAreAContradictionNotAnOrderOfFields`, `TestAUserWithoutAPasswordIsRefused`,
`TestASignerWithoutAJWTIsRefused`, `TestTheLibrarysValidationHasTheLastWord`,
`TestASubjectThisClientWillNotSendIsRefused`.

## 4. Waiting

| Behaviour | Verdict |
| --- | --- |
| No goroutine blocks in C: every C call passes `timeout_ms = 0`, and a call that would block parks in Go's netpoller on a duplicate of the handle's descriptor (`internal.Library.Wait`, `Library.Try`, `Take`; [weida-go.md](weida-go.md) §4) | present by construction; every integration test past its first `EAGAIN` |
| Every method that waits takes a `context.Context` first; when it ends the method attempts once more and returns that attempt's result when it succeeded, `ctx`'s error otherwise, and drops the op: a request is withdrawn, the connection stays usable. A request's window is an argument of its own | present; `TestACanceledRequestLeavesTheConnectionUsable`, `TestAReceiveWhoseContextEndsLosesNothing`, `TestAnEndedContextEndsAConnectWithoutWaiting` |
| A context that already ended tries once and does not wait (Python's `try_next`); `TryNext` is the same without a context, nil for nothing queued | present; `TestAReceiveWhoseContextEndsLosesNothing`, `TestTheTwoWildcardsReachTheRightSubscription` |
| A receive whose context ends loses nothing: the take stays in flight in the library, and a message taken in the last attempt is the receive's result. No result is ever taken without being returned, so there is nothing to give back (Python's kept-message buffer is the library's in-flight take here) | present; `TestAMessageTakenByACanceledNextIsNotLost`, `TestACanceledNextLeavesTheSubscriptionUsable` |
| The streams as iterators (`Subscription.Messages`, `Refusals.All`, Python's `async for`): breaking out of the loop loses nothing and leaves the stream usable, and the stream's end ends it | present; `TestASubscriptionIsAnIteratorThatEndsWithIt`, `TestBreakingOutOfTheIteratorLosesNothing`, `TestTheReaderIsAnIteratorThatEndsWithTheConnection`, `TestUnsubscribeAfterACountIsHonouredByNatsServerAndTheClient` |
| `Unsubscribe` does not wait behind a pending `Next` in another goroutine, which returns `io.EOF`; messages the server had already written stay readable | present; `TestAnUnsubscribeDoesNotWaitBehindAPendingReceive`, `TestASubscriptionIsAnIteratorThatEndsWithIt` |
| Several goroutines may take from one subscription; each message goes to one of them. A `TryNext` beside a waiting `Next` may find nothing, since that take holds what arrives next (Python's blocking surface; its asyncio surface raises `BlockingIOError` there, §7) | present; `TestACanceledNextLeavesTheSubscriptionUsable` |
| **B-403.** Closing a `Connection` ends every wait on it, a wait on an operation started on it included (a request, a lame duck notice, `Closed`), with `ErrClosed`, as the JavaScript and JVM packages and this module's `mqtt` do; Python and BEAM let such a wait run to its own end. A closed `Subscription` or `Refusals` ends its take the same way | present; `TestClosingAConnectionEndsItsPendingWaitsWithClosed` |

## 5. Signers

| Behaviour | Verdict |
| --- | --- |
| The signer is the nonce queue as an iterator of requests the caller answers: `NewSigner()` makes the queue (bound 30 s, Python's `BOUND_MS`, `SetBound` to change it), the caller ranges over `Requests(ctx)` in a goroutine of its own and passes the signer in the options (`JWT` with `Signer`, or `NKeySigner`), so the queue is served while the connect waits (`docs/c/nats.md`, "The nonce queue"); the loop body answers each request with `Answer` or `Refuse`, there or from another goroutine (`internal.Queue.Serve`) | present; `TestAnNKeySignerGetsTheNonceUnchangedAndAnswersAPair`, `TestAJWTSignerAnswersABareSignature`, `TestASignerMayAnswerFromAnotherGoroutine` |
| The nonce arrives as the octets INFO carried, unchanged; the answer is the base64url signature and, for an NKey, the public key (`""` for none, where the identity travels in a JWT) | present; the same tests (the CONNECT line's `sig`, `nkey` and `jwt` asserted on the scripted server) |
| Python's signer that raised: `Refuse(cause)` records `cause` (`internal.Queue.Fail`) before it refuses, and the connect's `*Error` (`ErrSignature`) carries it as `Cause`; an answer that cannot cross (a NUL in it, Python's answer of another shape) refuses the request with that `ErrInval` as the cause; a refusal without a cause, an NKey answer without a public key and a request no loop answers within its bound fail the connect with `ErrSignature` | present; `TestARefusalForACauseFailsTheConnectWithThatCause`, `TestAnAnswerThatCannotBeGivenFailsTheConnect`, `TestARefusalWithoutACauseFailsTheConnect`, `TestAnNKeyAnswerWithoutAPublicKeyFailsTheConnect`, `TestARequestNoLoopAnswersIsRefusedAtItsBound` |
| The loop going away refuses: a loop that breaks or returns holding an unanswered request (Python's signer that returns nothing), panics, or whose context ends closes the queue, refuses the request it held and every later one, and the failure's `Cause` says why: `ErrSignerStopped`, `ErrSignerPanicked`, or the context's cause | present; `TestALoopThatStopsUnansweredIsARefusal`, `TestALoopWhoseContextEndsIsTheCause` |
| A signer serves one connect, which closes it when it finished, successful or not, and that ends the loop (as Python, the JVM and BEAM close the queue with the connect); a second connect with it is `ErrInval`. A connect refused before it starts (its options) leaves the signer unclaimed | present; `TestAnNKeySignerGetsTheNonceUnchangedAndAnswersAPair`, `TestASignerServesOneConnect`, `TestARefusedConnectLeavesItsSignerUnclaimed` |

## 6. Options

`ConnectOptions` is a struct of Python's 32 keywords as fields, and its `tls` and
`worker_threads`. The zero value of every field is the library's default (`ConnectionOptions::new`,
the `Default*` constants), which the package does not restate: a field left at zero is not handed
to the library. Every bound but two refuses 0 (`ConnectionOptions::validate`), so 0 loses no value
a caller could set; the two that take 0 (`MaxConnectURLs`, `MaxHeaderEntries`) and the flags whose
default is true or absent (`Headers`, `NoResponders`, `Echo`) are pointers, nil for the default.
Durations are `time.Duration`, rounded to whole milliseconds. The options are judged where they
are built: `Validate()` builds them with every setter and the credential form, runs
`weida_nats_connection_options_validate` and builds the TLS terms, and every connect does the same
before it starts, so a refusal is an `*Error` naming the option before anything is dialled.

| Python keyword | Go field | Verdict |
| --- | --- | --- |
| `name`, `tls_server_name`, `inbox_prefix` | `Name`, `TLSServerName`, `InboxPrefix` (`""` none) | present; `TestAConnectionOptionReachesTheConnectLine`, `TestTheOptionsServerNameIsTheNameWhenTheTermsHaveNone`, `TestTheLibrarysValidationHasTheLastWord` |
| `verbose`, `pedantic`, `require_tls` (default false) | `Verbose`, `Pedantic`, `RequireTLS` | present; `TestEveryOptionWithAValidValueBuilds`, `TestAConnectionOptionReachesTheConnectLine` |
| `headers`, `no_responders` (default true), `echo` (default `None`: sends nothing) | `Headers`, `NoResponders`, `Echo` (`*bool`, nil the default) | present; `TestNoRespondersNeedsHeaders`, `TestAConnectionOptionReachesTheConnectLine` (echo false on the line, nil absent from it) |
| `ping_interval`, `handshake_timeout`, `write_timeout` (seconds) | `PingInterval`, `HandshakeTimeout`, `WriteTimeout` (`time.Duration`; 0 the default, a negative one `ErrConfiguration`) | present; `TestANegativeDurationIsAConfigurationErrorNamingIt`, `TestTheLibrarysValidationHasTheLastWord` |
| `max_pings_out`, `max_connect_urls`, `max_header_entries` (u32); `max_subscriptions`, `max_pending_requests`, `subscription_queue`, `max_queued_bytes`, `outgoing_queue`, `refusal_queue`, `max_control_line`, `max_inbound_control_line`, `max_info_line`, `max_inbound_payload`, `max_resolved_addresses` (u64) | `MaxPingsOut uint32`, `MaxConnectURLs`, `MaxHeaderEntries` (`*uint32`), and the others `uint64`; the C type is the Go type, the queues' 2^61 - 1 and `refusal_queue`'s `MaxRefusalQueue` are the library's refusal | present; `TestTheLibrarysValidationHasTheLastWord`, `TestEveryOptionWithAValidValueBuilds`, `TestAReaderThatFallsBehindCountsWhatItLost`, `TestAFullQueueDropsACopyAndCountsIt` |
| `token`, `user` and `password`, `jwt` with `signer`, `nkey_signer` | `Token`, `User` and `Password`, `JWT` with `Signer`, `NKeySigner` (`""` and nil none); at most one form, a user with its password, a signer with a JWT, each else `ErrConfiguration` | present; `TestTheCredentialFormIsTheOneGiven` (the form the library holds, `weida_nats_connection_options_credentials_kind`), `TestTwoFormsAreAContradictionNotAnOrderOfFields`, `TestAUserWithoutAPasswordIsRefused`, `TestASignerWithoutAJWTIsRefused`, `TestAToken`, `TestAUserAndAPassword`, `TestAJWTWithoutASignerSignsNothing` |
| `tls`, `worker_threads` | `TLS *TLS`, `WorkerThreads int` (0 is one thread; refused by `ConnectSharing`) | present; `tls_test.go`, `TestAReactorNeedsAWorkerThread`, `TestASharedConnectTakesNoWorkerThreads` |

`TestThereAre32OptionsAndTLSAndTheReactorsThreads` holds the struct's fields to Python's 32
keywords, and `TestEveryCSetterHasAnOptionOrIsACredential` holds the header's setters to them, so
the setters and the fields cannot drift apart unnoticed (Python's
`test_every_c_setter_has_a_keyword_or_is_a_credential`).

## 7. Deliberate differences from the Python package

| Python | Go | Why |
| --- | --- | --- |
| two surfaces: `weida_nats` (asyncio) and `weida_nats.sync` (blocking: `next_msg(timeout)`, `Refusals.next(timeout)`, `sync.connect_sharing`) | one: every method that waits blocks its goroutine and takes a `context.Context` first, and concurrency is goroutines | a blocked goroutine is Go's future, as in `mqtt`; `test_sync.py`'s cases are the tests whose requester or responder is a goroutine of its own (`TestARequestAnsweredByAResponderElsewhere`, `TestAResponderOnAnotherConnectionAnswersARequester`). `test_the_two_surfaces_agree`, the surface tests (`test_surfaces.py`) and `test_a_coroutine_function_needs_the_asyncio_surface` have no counterpart |
| a blocking receive's `timeout` raises `RequestTimeout`, the class of a request's window | the caller's wait ends with its context's error; the request's window is `ErrRequestTimeout` | the module's convention, and two facts kept apart: the library's window and the caller's patience |
| `connect(host, port, worker_threads=, tls=, **options)`; an unknown keyword is `Configuration` naming every real one | `Connect(ctx, host, port uint16, *ConnectOptions)` with `TLS` and `WorkerThreads` among the fields; an unknown field does not compile, nor does a port above 65535 | Go's idiom for many optional fields is a struct; `WorkerThreads` given to `ConnectSharing` is still `ErrConfiguration`, as in Python, JavaScript, the JVM and BEAM |
| keyword arguments with `None` defaults | struct fields whose zero value is the library's default; pointers only where none and zero differ (`Headers`, `NoResponders`, `Echo`, `MaxConnectURLs`, `MaxHeaderEntries`); `""` for none of a string written, `*string` for one read | Go's idiom for options, as `mqtt`; `TestAConnectionOptionReachesTheConnectLine` checks the wire. An empty `user`, `password`, `token` or `jwt` cannot be given (`""` is none) |
| `Connection.close()` ends the connection | `Shutdown(ctx)` ends it; `Close()` releases the handle, and the connection ends with its last handle after writing what was queued | `Close() error` releases a handle on every handle type of the module, and a deferred `Close` must not wait on the network; JavaScript's `close()` and `drop()`, the JVM's `closeAsync()` and `close()` are the same split. `Shutdown(ctx)` is `http.Server.Shutdown`'s name for an orderly end with a context |
| a subject is a `str` or bytes-like, and bytes that are not UTF-8 are `InvalidArgument`; `Message.subject` is `bytes` with `subject_str` | a `string` in and out: the octets, which a Go string holds unchanged (`utf8.ValidString` tells), and a subject that is not UTF-8 is `ErrInval` | the C ABI takes UTF-8 only; a Go string is a byte sequence, so no decode is made or needed (`TestASubjectThatIsNotUTF8ReadsBackUnchanged`) |
| `subject()` and `queue_group()` of a subscription are `bytes` | `Subject() string`, `QueueGroup() (string, bool)`, copied out when it was made, as Python's | they never change |
| `Message.headers` is a fresh list of pairs, `None` for a MSG; a header argument is a mapping or a list of pairs | `[]Header`, nil for a MSG and non-nil for an HMSG; the argument a `[]Header`, nil for no block | a Go map has no order, so a slice covers both of Python's spellings; nil and empty differ as `mqtt`'s `CorrelationData` |
| `Message.status` is `None` for none | `Status int`, -1 for none (the C ABI's) | a status is three digits, so -1 cannot be one; as `mqtt`'s `Completion.ReasonCode` |
| `State.name` is `"connected"`, `"closed"` or `"failed"` | `State.Kind`, a `StateKind` whose `String` is that name; `State.String()` keeps Python's `"failed: why"` | the Go idiom for a closed set |
| `RefusalKind` is an `IntEnum`, `RefusalKind(99)` is `UNKNOWN` | a `RefusalKind` whose `String` is the member's name; a value this package does not know is `RefusalUnknown` | the same, typed |
| `try_next` answers `None` for nothing queued and for the end; the asyncio surface raises `BlockingIOError` while another coroutine reads | `TryNext` answers nil and no error for nothing queued, `io.EOF` for the end; beside a waiting `Next` it may find nothing | several goroutines may take from one stream (each item goes to one of them), as Python's blocking surface; the end and nothing queued are kept apart, as `Next` keeps them |
| the end of a subscription is `None` from `next()`, `StopAsyncIteration` from `async for` | `io.EOF` from `Next`; the iterator ends | Go's end of a stream, as `mqtt`'s `Recv` |
| 29 exception classes; `errno` is the class name | one `*Error` with `Code` and `Kind`, `errors.Is` on both (§3) | Go's errors are values; the class name is the `Kind` |
| a refusal of the subject helpers is `ValueError(cause)` | the `*Error` itself (`ErrInvalidSubject`, `Condition` the rule) | it keeps the code and the rule, as JavaScript, the JVM and BEAM do |
| a signer is a callable returning `str` or `(signature, public_key)`; a coroutine function on the asyncio surface; it may raise | an iterator of `NonceRequest`s the caller ranges over in a goroutine of its own and answers with `Answer(signature, publicKey)` or `Refuse(cause)` (§5) | a callback inside a wait would run on the waiting goroutine; an iterator lets the caller answer from any goroutine, block or delegate, as `mqtt`'s authenticator, BEAM's signer process and the JVM's pool thread. A signer serves one connect: the queue ends with it |
| `TlsConfig(ca, identity=(chain, key))`, a missing anchor file refused by the connect | `TLS`, the module's terms, which also take `*x509.Certificate`s and a `tls.Certificate`; a missing anchor file or PEM that holds no certificate is refused where the terms are built (`Validate` or the connect) | the module's TLS terms, as `mqtt`; verifying with no anchor and a key that is not a key stay the connect's refusal, where the library builds the terms into a configuration |
| `Connection.connect_current(host, port, **options)` | `ConnectCurrent()`, no arguments, `ErrRuntime` | it can only refuse, as `mqtt`'s `CurrentContext` |
| `__repr__`; an exception survives `pickle` | `String()` on the values and handles; — | Go's `fmt.Stringer`; a Go error is a value a program sends where it likes |
| durations in seconds (floats) | `time.Duration` | Go's durations |
| the GIL released while a sync call blocks; the Proactor fallback; `library_path()`, the loader rule | — | no counterpart: no goroutine waits in C, Go's netpoller watches every descriptor, and the archive is linked statically (README §2 rule 4 of the plans: Go has no loader) |

What the package adds over Python, each from the C ABI (the JavaScript, JVM and BEAM packages'
additions where they made them): `PublishOptions.Status` and `Description` (the status line of an
outgoing block), `Message.Description` and `Message.Header`, the defaults and bounds as constants,
`Signer.SetBound`, `Code.String`, and the `Code` of a failure.

## 8. Test evidence

Every case of the Python suite has a Go test, in the tier Python has it in (Python's unit cases
of a connect refused before it dials stay in the unit tier: nothing is dialled), except the rows of
§7 that have no counterpart; the JavaScript and JVM suites' additions are here too. 129 tests: 48
unit, 81 integration.

**Against nats-server 2.15.3** (`interop_test.go`, 8 tests, each starting its own server; all run
on darwin-arm64 with the binary on `PATH`, Homebrew's): `TestTheRoundTripAgainstNatsServer` (INFO,
a wildcard subscription, a request answered by a goroutine's responder through the server, the 503
of a request nobody subscribed to: Python's asyncio interop test),
`TestAResponderOnAnotherConnectionAnswersARequester` (Python's synchronous one),
`TestHeadersAndAReplySubjectCrossNatsServer`, `TestAQueueGroupGetsOneCopyPerPublicationFromNatsServer`,
`TestUnsubscribeAfterACountIsHonouredByNatsServerAndTheClient`,
`TestRequestManyCollectsEveryResponderOfNatsServer`,
`TestAPayloadAboveNatsServersMaxPayloadIsRefusedBeforeTheWire`,
`TestTheConnectionEndsWhenNatsServerGoesAway`. The CI images have no nats-server (B-400), so there
these tests skip, naming the ways to install one.

**Against the scripted server** (`scripted_test.go`, a `net` listener that routes: it records SUB,
delivers a publication to every matching subscription by its own sid, one copy per queue group,
answers a request nobody subscribed to with the 503 where the client negotiated it, honours
`UNSUB <sid> <max>`, and records every operation for the wire assertions): `connection_test.go`
(33: Python's `test_asyncio.py` and `test_sync.py` on one surface, and the JavaScript and JVM
additions: closing a connection ends its pending waits, empty bytes arrive as empty bytes, an
unsubscribe does not wait behind a pending receive, a subject that is not UTF-8 reads back
unchanged, a canceled request leaves the connection usable), `credentials_test.go` (14: a token, a
user and password, a JWT on the CONNECT line; signers that answer, answer from another goroutine,
refuse with and without a cause, answer what cannot cross, answer an NKey without its key, stop,
lose their context or never answer; a signer serving one connect), `refusals_test.go` (8).
Those values are read through out-pointers, which gcc on x86-64 read before the call when an addon
of the JavaScript package read them in the same argument list ([mqtt-js.md](mqtt-js.md) §8); the
package calls, checks, then reads, and these tests run in the `ci` tier of both Linux jobs.

**Against the scripted server speaking TLS** (it upgrades the connection in place after its INFO
with `crypto/tls`, certificates from `testkit.NewAuthority`): `tls_test.go` (14): trusted and
untrusted authorities, an authority as a file, an `*x509.Certificate`, a list and PEM with a file,
the host and the options' server name, a certificate for another name, no verification, a client
identity as PEM and as a `tls.Certificate`, a key that is not a key, a missing authority file,
verifying with no authority, and the `TlsRequired` of a client that gave none.

Not ported: the Python suite's wall-clock bound (`test_next_msg_times_out_rather_than_blocking_forever`
asserts the receive waited more than 0.2 s; `AGENTS.md` forbids it, and
`TestAReceiveWhoseContextEndsLosesNothing` keeps what it is about);
`test_the_gil_is_released_while_a_call_blocks`, `test_proactor.py`, `test_load.py`, the pickle
test, the surface tests and the coroutine signer's surface test (§7: no counterpart); the tests of
a `TypeError` for an argument of the wrong type, a port above 65535 and an unknown keyword, which
do not compile; `test_a_payload_is_the_bytes_object_given` and `test_message_bytes_are_one_object_per_message`,
which a Go slice makes a tautology; the `TlsConfig` value tests of anchors as a path, a list or
bytes and of its immutability, which a struct literal makes a tautology (the terms are built in
`options_test.go` and used in `tls_test.go`).

## 9. Packaging

| Row | Verdict |
| --- | --- |
| The package links `libweida_full.a` with the module's system libraries ([weida-go.md](weida-go.md) §5); a binary that imports `weida` and protocol packages links the archive once (on darwin the linker warns that `-lweida_full` and the system libraries are named more than once, once per package, and takes each member once) | present; `cmd/weida-combination` imports every package: `check.sh` checks it needs no weida shared library and defines `weida_version` once, and runs it, `go combination: ok libweida_full <version> (http, mqtt, nats, weida)` at this branch's merge of `main` |
| One archive serves weida and every protocol: `nats.Version()` is `weida.Version()` | present; the combination |
| The combination's nats part needs no peer: options validated by the library, the matcher, a refusal's record read through the same archive, a signer's queue, and connects refused before they start | present; `cmd/weida-combination/nats.go` |
| The CI: `go-linux-amd64` and `go-linux-arm64` find the package by `./...` (no job names it), vet it with and without the `integration` tag, run its unit tier on a push and both tiers on the nightly and a release tag | present; `crates/go/weida/check.sh` |
| macOS | present on arm64 by hand: `develop.sh`, both tiers; no job runs it there (README §5 answer 7 of the plans) |
| Windows | absent: no Windows Go job, and the waits are on POSIX descriptors |
| A tagged module release | absent: no tag of this repository names the Go module yet (WP-70 phase C) |

## 10. What is not mapped

| C ABI | Verdict |
| --- | --- |
| `weida_nats_connection_connect` and `_connect_tls` | both mapped, by `ConnectOptions.TLS`: nil is the plain connect, terms the TLS one (the library's "handing over terms is asking for TLS") |
| `weida_nats_connection_options_credentials_kind` | absent from the API: the form a C caller reads back from options it built; the package's tests read it (`TestTheCredentialFormIsTheOneGiven`), and a struct is read back by reading it |
| `weida_nats_headers_len` | absent: a block the package builds from a `[]Header`, whose length is the slice's |
| `weida_nats_header_block_find` | present as `Message.Header(name, ignoreCase)`, a search of the copied-out `Headers` (`mqtt`'s `subscriptions_find` likewise) |
| `weida_nats_last_error_*` | present inside the `go_nats_` wrappers (§2) |
| `weida_nats_poll` | refused (§2): the netpoller waits |

**A finding in the library, reported and not worked around.** `weida_nats_headers_set_status`
documents a value above 999 as `-WEIDA_NATS_EINVAL`, and returns 0 for 1000: it refuses only a
value no `u16` holds (`crates/nats/weida-nats-c/src/message.rs`, `u16::try_from`). Reproducer:
`weida_nats_headers_new(&h); weida_nats_headers_set_status(h, 1000)` returns 0; in Go
`buildHeaders(nil, 1000, "")` returns no error. `TestAHeaderBlockIsBuiltFromTheEntriesAndANulIsRefused`
asserts the refusal of 70000, which the library makes, and not the documented one, until the
library or its header is corrected.

## 11. Sources

`crates/go/weida/nats/` (`cgo.go`, `errors.go`, `values.go`, `options.go`, `connection.go`,
`subscription.go`, `signer.go`, the tests); `crates/go/weida/internal/` (its `README.md`: the
package contract; `queue.go`, `wait.go`, `handle.go`, `tls.go`, `values.go`);
`crates/go/weida/include/weida_nats.h` and `weida_nats_go.h`; `crates/go/weida/cmd/weida-combination/`;
`crates/go/weida/check.sh`, `develop.sh`; [nats-c.md](nats-c.md), [../c/nats.md](../c/nats.md),
[nats-py.md](nats-py.md), [nats-js.md](nats-js.md), [nats-jvm.md](nats-jvm.md),
[nats-beam.md](nats-beam.md), [mqtt-go.md](mqtt-go.md), [weida-go.md](weida-go.md), [nats.md](nats.md).
