# AMQP 1.0 for Go (`crates/go/weida/amqp`, against the C ABI `libweida_amqp` and the Python package `weida_amqp`) — feature parity

## 1. What a row means

The package `amqp` of the Go module `git.doodleshnookie.net/tuco86/weida/crates/go/weida`
(imported as `.../crates/go/weida/amqp`) is cgo over `weida_amqp.h`, linking the functions of
`libweida_amqp` from `libweida_full.a`, the archive every package of the module links
([weida-go.md](weida-go.md) §5): the AMQP 1.0 client of `crates/amqp/weida-amqp` for Go, over its C
ABI ([amqp-c.md](amqp-c.md), [../c/amqp.md](../c/amqp.md)). It has two references, and every row is
read against both:

- the **C ABI**: every function of `weida_amqp.h` is mapped here or has a row in §10 saying where
  its behaviour is reached instead;
- the **Python package** `weida_amqp` ([amqp-py.md](amqp-py.md)), which is the API reference: its
  classes, methods and options are here in Go's idiom (a `context.Context` first on every method
  that waits, `Close() error` on every handle type, `*Error` with sentinels and `errors.Is`, a
  struct for keyword arguments, `iter.Seq2` for streams), and every deliberate difference is a row
  of §7.

The protocol-level parity against AMQP 1.0 itself is [amqp.md](amqp.md) and is not repeated. The
JavaScript, JVM and BEAM packages ([amqp-js.md](amqp-js.md), [amqp-jvm.md](amqp-jvm.md),
[amqp-beam.md](amqp-beam.md)) took the same decisions where Go has the same reasons, and this
document says where. Verdicts are **present** (with the test), **refused** (with the reason) or
**absent** (with the reason); there is no "partial".

The infrastructure the package shares with the root package `weida` and the other protocol
packages (handles, waits in Go's netpoller, the record of a failure, `Access` for the reads an
operation holds, the client TLS terms, values crossing cgo) is `crates/go/weida/internal`; its
`README.md` is the package contract and [weida-go.md](weida-go.md) §2 to §5 describe it. It holds
here unless a row below says otherwise. The reference this package copies is
[mqtt-go.md](mqtt-go.md).

The tests are in the package: 81 in the unit tier (`errors_test.go`, `value_test.go`,
`values_test.go`, `options_test.go`: kinds, the codec, messages, termini and outcomes built and
read back through the library, options, contexts; no socket, no file) and 71 in the integration
tier, build tag `integration` (`interop_test.go`, 3 against fe2o3-amqp 0.18; `link_test.go`,
`messages_test.go`, `termini_test.go`, `waits_test.go`, `sasl_test.go`, `tls_test.go` against the
scripted peer of `peer_test.go` on loopback, plain, TLS direct and TLS layered, with certificates
made by `testkit.NewAuthority` in the test; and `header_test.go`, which reads the header). No test
has a time limit and none asserts a wall-clock bound (`AGENTS.md`); go test's `-timeout` is the
hang guard. Measured on darwin-arm64 (`develop.sh`, both tiers, fe2o3_peer built: 152 passed,
none skipped; again under `-race`) and in the `go-linux-amd64` and `go-linux-arm64` jobs (the
unit tier, and both tiers with the tier forced to `ci`; the three fe2o3 tests skip there, §8).

**Which peer.** The foreign one is **fe2o3-amqp 0.18**, the Rust example
`crates/amqp/weida-amqp/examples/fe2o3_peer.rs`, as for the other packages: one connection per run
as a child process (`receiver` or `sender`), which announces its port on its first line and exits
0 once its own assertions passed. `fe2o3Binary` finds it under `$CARGO_TARGET_DIR`, else the
workspace's `target/`, in the debug or the release profile; where it has not been built the three
tests skip with the command that builds it, `cargo build -p weida-amqp --example fe2o3_peer`.
Everything else runs against the scripted peer, which needs nothing.

### 1.1 How the package is built

| File | What it holds |
| --- | --- |
| `cgo.go` | the package documentation, the cgo preamble (`-lweida_full` and the system libraries, `weida_amqp_go.h`), `Version`, `UnmappedChannelCondition`, `lib`, `rec`, `check` and the argument helpers |
| `errors.go` | `Code` and its 22 constants, `Kind` and its 51, `Conditions`, `Error`, one sentinel per code, `OutcomeError` |
| `enums.go` | the enumerations (`Role`, `SenderSettleMode`, `ReceiverSettleMode`, `Durability`, `ExpiryPolicy`, `DistributionMode`, `TLSMode`, `OutcomeKind`, the state, event and body kinds) with their `Parse` functions, the bounds and the SASL codes |
| `value.go` | the AMQP value codec: `Encode`, `EncodeWithSymbolKeys`, `Decode`, `Symbol`, `Described`, `UUID`, `Char`, the decimals, `Map` and `Pair`, `MapOf` |
| `options.go` | `ConnectOptions` (with `TLS`, `SASLPlain`, `SASLExternal`) and `ConnectionSettings`, `SessionOptions` and `SessionSettings`, `AttachOptions` and `LinkSettings` |
| `terminus.go`, `message.go` | `Source`, `Target`; `Message`, `Body`, `Sections`, `Header`, `Properties`, `Delivery`, `Sent`, `Outcome`, `Disposition`, `Condition` |
| `connection.go`, `session.go`, `link.go` | the handle types `Context`, `Connection`, `Session`, `Link`, and what they read: `State`, `RemoteOpen`, `SessionState`, `SessionEvent`, `Windows`, `Credit`, `Negotiated`, `LinkState`, `Pending`, `LinkEvent` |

Every fallible C function is called through its `go_amqp_<name>` wrapper of
`include/weida_amqp_go.h`, which passes `timeout_ms = 0` and copies the thread-local record of a
failure into Go's memory in the same cgo call; a getter that returns a value (an enumeration, a
flag, a count, -1 for none) is called directly. AMQP's values are many and nested (a source inside
link options, an outcome inside a settle), so, as in the JVM and JavaScript packages, a value the
package builds (options, a terminus, a message, a disposition, the TLS terms) becomes a C builder
setter by setter for the call that needs it and is dropped after it, and a value the package reads
(a delivery, an outcome, a state, an event, credit, windows, what the peer's `open` and `attach`
said) is copied into Go values getter by getter in the call that made it and dropped. Each value
read through an out-pointer is read in a statement after the call that wrote it (gcc on x86-64
reads an argument list in an order of its own, [mqtt-js.md](mqtt-js.md) §8).

## 2. Functions

| C ABI | Go (`amqp`) | Python | Verdict |
| --- | --- | --- | --- |
| `weida_amqp_context_owned`, `_drop` | `NewContext(workerThreads int)` (0 is one thread per logical CPU, a negative number `ErrInval`), `(*Context).Close()` | the context `connect` makes | present; `TestAContextOwnsAReactorAndTheWorkerThreadsAreAtLeastOne`, `TestAClosedContextRefusesAConnectWithClosed` |
| `weida_amqp_connection_connect` and its op | `Connect(ctx, host, port, *ConnectOptions)` (a context of `WorkerThreads` threads, one by default, made and closed around the connect, as Python, JavaScript, the JVM and BEAM do), `(*Context).Connect(ctx, host, port, *ConnectOptions)` on the caller's context (BEAM's `connection_connect/5`); the options built and validated before anything starts, the op started, awaited and dropped on every path, which aborts an unfinished connect | `connect(host, port, **kw)` | present; every integration test, `TestAConnectThatIsGivenUpLeavesNothingBehind`, `TestAConnectRefusesWhatItCannotSendBeforeItStarts` |
| `weida_amqp_connection_options_*` (new, setters, the SASL choices, `_set_tls`, `_set_tls_mode`, `_validate`) | `ConnectOptions` (§6), `(*ConnectOptions).Validate()`, which builds and validates them as a connect does | the keywords of `connect` | present; `options_test.go`, `TestTheConnectionReadsBackTheOptionsItWasMadeWith` |
| the getters of `weida_amqp_connection_options` (`_container_id` .. `_max_resolved_addresses`, `_has_tls`, `_advertised_idle_time_out_ms`, `_max_sessions`, `_sasl_mechanism`, `_sasl_username`, `_sasl_authzid`), `weida_amqp_connection_get_options` | `ConnectionSettings`, read back by `(*ConnectOptions).Validate()` and `(*Connection).Options()`; the password never | — | present, an addition (as JavaScript's, the JVM's and BEAM's); `TestTheDefaultsAreTheLibrarys`, `TestTheOptionsReadBackThePasswordNever`, `TestTheConnectionReadsBackTheOptionsItWasMadeWith`, `TestPlainSendsTheUsernameAndThePassword` |
| `weida_amqp_tls_client_*` | `TLS`, the module's `internal.TLSClient` (`RootCAs`, `RootCAsPEM`, `RootCAFiles`, `Certificate` or `CertificatePEM` and `KeyPEM`, `ServerName`, `InsecureSkipVerify`), built with `internal.BuildTLSClient`; `TLSMode` `TLSModeDirect` (the default with terms) or `TLSModeLayered`; `TLSServerName` | `TlsClient(ca, identity=, server_name=, verify=)`, `tls_mode=`, `tls_server_name=` | present; `tls_test.go` (all fifteen, both modes), `TestTheTLSTermsAreTheLibrarys` |
| `weida_amqp_connection_begin` and its op, `weida_amqp_session_options_*` | `(*Connection).Begin(ctx, *SessionOptions)` (NULL options where every value is the library's); `(*SessionOptions).Settings()` builds them as a begin does and reads every value back | `Connection.begin(...)` | present; every integration test past the open, `TestTheOptionsOfABeginReachTheWire`, `TestTheSessionOptionsReadBackTheDefaultsTheLibrarys` |
| `weida_amqp_connection_close`, `_closed` and their ops | `(*Connection).Shutdown(ctx)`, `ShutdownWith(ctx, condition, description)` ("" for none), idempotent; `(*Connection).Closed(ctx)` waits for the state the connection left `open` to | `Connection.close(...)`, `Connection.closed()` | present; `TestDetachingEndingAndClosingSayWhy`, `TestTheConnectionReportsWhatThePeerOpenedWith`, `TestAPeersConditionIsItsOwnKind` |
| `weida_amqp_connection_state` and `weida_amqp_state_*` (`kind`, `is_usable`, `condition`, `failure`, `refusal`) | `(*Connection).State()`, `IsUsable()`, and `Closed`'s result: a `State` (`Kind`, `Usable`, `Condition`, `Failure`, `Refusal`, the `*Error` a call on the connection gets once it is not usable); `State.String()` is Python's `closed()` text | `Connection.state()`, `is_usable()` | present; `TestAConnectionThePeerClosedSaysWhyACallIsRefused`, `TestDetachingEndingAndClosingSayWhy` |
| `weida_amqp_connection_remote` and `weida_amqp_remote_open_*` | `(*Connection).Remote()`: a `RemoteOpen` (`ContainerID`, `Hostname`, `MaxFrameSize`, `ChannelMax`, `IdleTimeOut`, `OfferedCapabilities`, `DesiredCapabilities`, `OutgoingFrameSize`), `RemoteOpen.Offers(capability)` | `Connection.remote()`, a dict of the eight | present; `TestTheConnectionReportsWhatThePeerOpenedWith`, `TestTheCapabilitiesThePeerOfferedAreReadBack` |
| `weida_amqp_connection_drop` | `(*Connection).Close()` | garbage collection | present; `TestClosingAConnectionEndsItsPendingWaitsWithClosed` |
| `weida_amqp_session_attach` and its op, `weida_amqp_link_options_sender`, `_receiver`, the link options setters | `(*Session).Attach(ctx, name, role, address, *AttachOptions)`: a sender names a target and a receiver a source; a whole `Source` or `Target` of this end takes the address's place, and an address or `Dynamic` beside it is `ErrInval` | `Session.attach(name, role, address=None, **kw)` | present; every link test, `TestTheOptionsOfAnAttachReachTheWire`, `options_test.go` (the attach tests) |
| the link options getters, `weida_amqp_link_options_validate` | `(*AttachOptions).Validate(name, role, address)`: a `LinkSettings` with every value | — | present, an addition (BEAM's `link_options_validate/4`); `TestTheLinkDefaultsAreValidForBothRoles`, `TestTheFurtherOptionsOfAnAttachAreReadBackAsWritten` |
| `weida_amqp_source_*`, `weida_amqp_target_*` (new, setters, getters, `_encode`, `_decode`) | `Source`, `Target` (§6), built by the call that uses them; `EncodeSource`, `DecodeSource`, `EncodeTarget`, `DecodeTarget` | `Source`, `Target` | present; `TestASourceWithEverythingSet`, `TestADynamicTarget`, `TestWhatIsNotSetReadsAsTheLibrarysDefault`, `TestANameOutsideTheSetIsRefusedWithTheNames`, `TestATerminusTimeoutIsWholeSeconds` |
| `weida_amqp_session_flow`, `_end` and their ops | `(*Session).Flow(ctx, echo)`, `End(ctx)`, `EndWith(ctx, condition, description)` | `Session.flow`, `Session.end` | present; `TestReplenishingAndAFlowGoOutAsFlows`, `TestDetachingEndingAndClosingSayWhy` |
| `weida_amqp_session_outgoing_channel`, `_incoming_channel`, `_get_state`, `_windows`, `_may_send`, `weida_amqp_session_state_*`, `weida_amqp_windows_*` | `OutgoingChannel()` (copied out when the session is made), `IncomingChannel(ctx)` (false before the peer's begin), `State(ctx)` (`Kind`, `Usable`, `Discarding`, `Condition`), `Windows(ctx)` (the six variables, `SeenRemoteBegin`, `MaySend`, `WireNextIncomingID`), `MaySend(ctx)` | `Session` methods | present; `TestTheSessionWindowsAreReadable`, `TestASessionReportsHowItEnded` |
| `weida_amqp_session_events_fd`, `_next_event`, `weida_amqp_session_event_*` | `(*Session).NextEvent(ctx)` (`EventEnded` with its `Condition`, then `io.EOF`), `Events(ctx)` as `iter.Seq2` | — | present, an addition from the C ABI (as JavaScript's, the JVM's and BEAM's); `TestASessionReportsHowItEnded` |
| `weida_amqp_session_drop` | `(*Session).Close()` | garbage collection | present; `TestClosingASessionEndsItsPendingAttachWithClosed` |
| `weida_amqp_link_grant_credit`, `_drain`, `_stop`, `_replenish_session_window` and their ops | `GrantCredit(ctx, n)` (sets, does not add), `Drain(ctx)`, `Stop(ctx)`, `ReplenishSessionWindow(ctx)` | the same | present; `TestNothingArrivesBeforeCreditIsGranted`, `TestADrainAndAStopGoOutAsFlows`, `TestReplenishingAndAFlowGoOutAsFlows` |
| `weida_amqp_link_accept`, `_reject`, `_release`, `_modify`, `_settle` and their ops, `weida_amqp_outcome_new` and its setters | `Accept(ctx, id)`, `Reject(ctx, id, condition, description)`, `Release(ctx, id)`, `Modify(ctx, id, deliveryFailed, undeliverableHere *bool)` (nil leaves the node's policy in charge), `SettleRange(ctx, first, last, Disposition)`; `(*Disposition).Read()` builds the outcome and reads it back | `accept`, `reject`, `release`, `modify`, `settle_range` | present; `TestTheSettlingCallsReachThePeerAsTheirDispositions`, `TestTheFourOutcomesAnswerTheirTwoQuestions`, `TestAModificationsFlagsAreTriState`, `TestReceivedIsNotAnOutcome`, `TestAMisspelledNameIsRefusedNotDefaulted` |
| `weida_amqp_link_settled` and its op | `Settled(ctx, deliveryID)`; a delivery this end does not hold is `ErrConfiguration`; a wait whose context ends keeps the outcome for the next `Settled` of that delivery | `Link.settled` | present; `TestSendNowaitReturnsTheDeliveryAndSettledWaitsForItsOutcome`, `TestASettledWaitThatGivesUpLosesNothing` |
| `weida_amqp_link_send`, `_send_payload` and their ops, `weida_amqp_sent_*` | `Send(ctx, *Message) (*Outcome, error)` (nil on a link that settles on send; an `*OutcomeError` naming the delivery when ctx ends once it is on the wire), `SendNowait(ctx, *Message) (Sent, error)`, `SendPayload(ctx, octets)` and `SendPayloadNowait(ctx, octets)` (an encoded message sent as its octets) | `send`, `send_nowait` | present; `TestASendReturnsTheOutcomeThePeerCommittedTo`, `TestARejectionArrivesAsAnOutcomeWithItsReason`, `TestAnEncodedMessageIsSentAsItsOctets`, `TestASenderInSettledModeHasNoOutcomeToWaitFor`, `TestASendWhoseWaitEndsOnTheWireCarriesItsDeliveryID`, the fe2o3 tests |
| `weida_amqp_link_detach` and its op | `Detach(ctx)` (closed), `DetachWith(ctx, closed, condition, description)` | `Link.detach` | present; `TestDetachingEndingAndClosingSayWhy` |
| `weida_amqp_link_name`, `_role`, `_output_handle` | `Name()`, `Role()`, `OutputHandle()`, copied out when the link is made (they never change, and the library keeps them out of the link's lease) | `name()`, `role()`, `output_handle()` | present; `TestTheAnsweringAttachIsDataAndIsReadable` |
| `weida_amqp_link_input_handle`, `_get_state`, `_negotiated`, `_remote_source`, `_remote_target`, `_credit`, `_may_send`, `_unsettled`, and `weida_amqp_link_state_*`, `weida_amqp_negotiated_*`, `weida_amqp_credit_*`, `weida_amqp_unsettled_*`, `weida_amqp_pending_*` | `InputHandle(ctx)`, `State(ctx)`, `Negotiated(ctx)` (with `SourceAddress()`, `TargetAddress()`), `RemoteSource(ctx)`, `RemoteTarget(ctx)`, `Credit(ctx)` (with `DeliveryLimit` and `MaySend`), `MaySend(ctx)`, `Unsettled(ctx)` (`Pending`: `Ours`, `Theirs`, `SettledHere`, `SettledThere`); each waits for the operations of the link (§4) | `Link` methods | present; `TestTheAnsweringAttachIsDataAndIsReadable`, `TestAnUnsettledDeliveryIsPendingUntilItsOutcomeIsTaken`, `TestOneGoroutineReadsALinkWhileAnotherWaitsOnIt`, `TestTheReadsOfALinkWaitForItsOperation` |
| `weida_amqp_link_events_fd`, `_next_delivery`, `weida_amqp_delivery_*` | `NextDelivery(ctx)` (`io.EOF` once the link detached and every delivery was taken), `Deliveries(ctx)` as `iter.Seq2`; a `Delivery` is `ID`, `Tag`, `MessageFormat`, `Settled`, `Handle`, `Payload` and `Sections()` | `next_delivery()`, `async for` | present; `TestNothingArrivesBeforeCreditIsGranted`, `TestTheDeliveriesAreAnIteratorAndABreakLeavesTheLinkUsable`, `TestAReceiveCanceledWhileWaitingLosesNoDelivery`, `TestADeliveryFromAFe2o3SenderIsSettledFromGo` |
| `weida_amqp_link_next_event`, `weida_amqp_link_event_*` | `NextEvent(ctx)`: a `LinkEvent` of kind `EventDelivery`, `EventOutcome` (`DeliveryID`, `Outcome`, `Settled`), `EventFlow` (`Credit`) or `EventDetached` (`Condition`), then `io.EOF`; `Events(ctx)`. Reading an outcome here takes it, so a link is read either through its events or through `Send` and `Settled` | — | present, an addition from the C ABI (as JavaScript's, the JVM's and BEAM's); `TestTheLinkEventsReportTheFlowTheOutcomeAndTheDetach` |
| `weida_amqp_link_drop` | `(*Link).Close()` | garbage collection | present; `TestClosingALinkEndsItsPendingReceiveWithClosed` |
| `weida_amqp_message_new`, `_new_data`, `_new_value`, `_add_body_data`, `_add_body_sequence`, the header and properties setters, `_set_property_encoded`, the annotation and footer setters, `_encode` | `Message` (§6) built by the call that sends it: `Body` from `Data(...)` (data sections, each kept), `Text(s)`, `Value(v)` (one amqp-value) or `Sequence(...)` (amqp-sequence sections); `EncodeMessage` | `Message(...)` | present; `TestBytesAreOneDataSection` .. `TestAnnotationsAndTheFooterAreMapsWithSymbolKeys`, `TestEveryFieldOfASendReachesTheWire`, `TestDataAndSequenceSectionsASendWritesReachTheWire` |
| `weida_amqp_message_decode`, the message getters, `weida_amqp_message_body_*` | `DecodeMessage(octets)` and `(*Delivery).Sections()`: `Sections` (`Header`, `DeliveryAnnotations`, `MessageAnnotations`, `Properties`, `ApplicationProperties`, `Body`, `Footer`, `BareMessage`, `Length`) | `Delivery` sections | present; `TestTheSectionsAPeerWroteAreRead`, `TestSequenceSectionsAPeerWroteAreReadEach`, `TestTheBareMessageIsTheOctetsAfterTheDeliveryAnnotations`, `TestAMessageThatDoesNotDecodeIsADecodeFailureAndStaysSettleable` |
| `weida_amqp_bytes_*` | `[]byte` | `bytes` | present by construction |
| `weida_amqp_condition_name`, `_description`, `_has_description`, `_drop` | `Condition` (`Name`, `Description *string`) in states, events and outcomes | `(condition, description)` | present; `TestARejectionCarriesItsReason`, `TestAPeersConditionIsItsOwnKind` |
| `weida_amqp_outcome_kind`, `_name`, `_increments_delivery_count`, `_may_be_redelivered`, `_error`, `_delivery_failed`, `_undeliverable_here`, `_message_annotations`, `_drop` | `Outcome` (`Kind`, `MayBeRedelivered`, `IncrementsDeliveryCount`, `Error`, `DeliveryFailed`, `UndeliverableHere`, `MessageAnnotations`), `String()` its name | `Outcome` | present; `TestTheFourOutcomesAnswerTheirTwoQuestions`, `TestAModificationCarriesAnnotations` |
| `weida_amqp_version`, `weida_amqp_strerror`, `weida_amqp_unmapped_channel_condition` | `Version()`, `Code.String()`, `UnmappedChannelCondition()` | `version()` | present; `TestTheLibraryIsTheVersionWeidaReports`, `TestEveryCodeMatchesItsSentinelAndHasADescription`, `TestTheDefaultsAreTheLibrarys`, the combination |
| `weida_amqp_last_error_message`, `_reason`, `_condition`, `_os_code` | not called by the package: the generated `go_amqp_<name>` wrapper reads them in the cgo call that failed, into the `*Error`'s `Message`, `ReasonCode`, `Condition` and `OSCode` | read by `_errors.error` | present by construction; `TestARefusedOptionNamesTheValue`, `TestTheABICodesRecordNothingAndAreNotConfusedWithAnEarlierFailure`, `TestARefusedAuthenticationCarriesItsSASLCode` |
| the constants (R7) | Python's eight (`Port`, `SecurePort`, `DefaultMaxFrameSize`, `DefaultIdleTimeOut`, `DefaultChannelMax`, `DefaultHandshakeTimeout`, `DefaultWindow`, `DefaultHandleMax`) and every other bound (`DefaultCloseBudget`, `DefaultWriteTimeout`, `DefaultMaxResolvedAddresses`, `MaxTimeout`, `DefaultMaxMessageSize`, `MaxQueuedReports`, `DefaultMaxUnsettled`, `OutgoingQueue`, `MinKeepalive`, `SASLMaxRounds`, `SourceDescriptor`, `TargetDescriptor`), durations as `time.Duration`; the SASL codes; the enumerations as typed constants | the eight | present; `TestTheDefaultsAreTheLibrarys`, `TestEveryEnumerationIsTheHeadersConstants` |
| the `_fd` functions, `weida_amqp_poll` | not exposed: a waiting goroutine parks in Go's netpoller on a duplicate of the descriptor of its op, link or session (§4) | `fileno()` | refused: a goroutine waits by blocking, not on a descriptor |
| the ops (`*_op`, `*_op_fd`, `*_op_wait`, `*_op_drop`) | not exposed: a method starts its op, waits, and drops it with `defer` | `Op`, internal | refused: an op is the C caller's way to wait |

Every handle type (`Context`, `Connection`, `Session`, `Link`) has `Close() error`, which releases
its handle at once; a second `Close` does nothing, and one never closed is released by
`runtime.AddCleanup` once it is unreachable. A call holds the handle's read lock for its C call
only and a closed handle answers `ErrClosed` (`KindHandleClosed`) without calling C; closing a
handle ends the waits parked on it, in any goroutine, with `ErrClosed`. `Close` is not the AMQP
close, end or detach (`Shutdown`, `End`, `Detach`): the C connection lives on while a session or
link made from it does (R13), and an operation in flight goes on in the library. A session keeps
its connection value (`Session.Connection()`) and a link its session (`Link.Session()`), as
Python's parent references. A test keeps what it uses referenced until it is done with it (Go's
liveness is exact): every handle a test makes is closed by `t.Cleanup`. Present;
`TestClosingALinkEndsItsPendingReceiveWithClosed`,
`TestClosingAConnectionEndsItsPendingWaitsWithClosed`,
`TestClosingASessionEndsItsPendingAttachWithClosed`,
`TestAClosedContextRefusesAConnectWithClosed`.

## 3. Errors

A failure is an `*Error`:

- `Code`: the library's positive code as a `Code` (`CodeIO` .. `CodeConfiguration`, then the
  ABI's `CodeAgain`, `CodeIntr`, `CodeInval`, `CodeClosed`, `CodePanic`), whose `String()` is
  `weida_amqp_strerror`;
- `Kind`: what failed, **the name of the Python package's exception class for it** as a `Kind`
  constant: the 17 variants of the library's error (`KindIo`, ..., `KindConfiguration`), the 28
  conditions of Part 2 sections 2.8.15 to 2.8.18 and Part 4 section 4.5.8 (`KindNotFound`,
  `KindLinkStolen`, ...; `Kind.Symbol()` and `Conditions` give the `amqp:` symbol, Python's
  `CONDITIONS`), the ABI's five (`KindTimeout`, `KindInterrupted`, `KindInvalidArgument`,
  `KindHandleClosed`, `KindPanic`), and `KindAmqpError` for a code this package does not know;
- `Message`: the library's text (Python's `cause`), the code's description when it has none;
- `Condition`: the `amqp:` symbol the peer or this client closed with, as it appeared on the wire,
  or the step a handshake timed out in; `ReasonCode`: the SASL code of a `KindSasl` failure, -1
  otherwise; `OSCode`: the raw OS error of a `KindIo` failure (Python's `os_errno`).

`errors.Is` matches an `*Error` against the sentinel of its code (`ErrIO` .. `ErrConfiguration`,
`ErrAgain`, `ErrIntr`, `ErrInval`, `ErrClosed`, `ErrPanic`) and against its `Kind`: Python's
`except weida_amqp.LinkStolen` is `errors.Is(err, amqp.KindLinkStolen)`, its `except
weida_amqp.AmqpError` is `errors.As(err, &failure)`. The classification is Python's
`_errors.class_of`, implemented once in `errors.go` (`kindOf`): a condition of the specification's
table wins over the code that carried it where that code is a close (`CodeConnectionClosed`,
`CodeLocal`), a vendor condition keeps the code's kind with the symbol in `Condition`, and a
condition means nothing to a failure that is not a close. The peer closing the connection
(`KindClosed`, `CodeConnectionClosed`) is not a closed handle (`KindHandleClosed`, `CodeClosed`),
and the library's deadlines (`KindHandshakeTimeout`, ...) are not the caller's own wait giving up.
The status constants are written with the header's `WEIDA_AMQP_E*` constants, so one the library
removes fails the build, and `TestEveryStatusConstantOfTheHeaderHasAKind` reads the header and
holds every status constant to a kind, so one it adds fails the integration tier: Python's check
at import. Present; `errors_test.go` (all seventeen), `header_test.go`,
`TestAPeersConditionIsItsOwnKind`, `TestAPeerThatOffersAnotherMechanismIsANamedFailure`.

A caller's own wait giving up is not an `*Error`: the wait returns its context's error
(`context.Canceled`, `context.DeadlineExceeded`), the module's convention; `KindTimeout` for
`EAGAIN` exists for the classification's completeness, and no method returns it. A `Send` whose
wait for the outcome ends once the message is on the wire returns an `*OutcomeError` naming the
delivery, which unwraps to the context's error (BEAM's `delivery_id` in the failure map). A value
the package refuses itself (a string with a NUL in it, a negative duration, a nil message, a value
with no AMQP encoding, a terminus of this end named twice) is `ErrInval` with a message naming the
argument, before anything reaches C; a name outside its set (a role, a settle mode, a durability,
an expiry policy, a distribution mode, a TLS mode, an outcome, `Received`) and two SASL mechanisms
are `ErrConfiguration` with Python's texts, never defaulted. A refusal of the library is its own
code and text. Present; `TestAStringWithANulIsRefusedNamingIt`,
`TestADurationTheClockCannotExpressIsRefusedNamingIt`, `TestASettleModeOutsideTheSetIsRefusedWithTheNames`,
`TestARoleOutsideTheSetIsRefused`, `TestATLSModeOutsideTheSetNamesTheSet`,
`TestTwoSASLMechanismsAreRefused`, `TestAnOutcomeErrorNamesItsDeliveryAndUnwraps`.

## 4. Waiting

| Behaviour | Verdict |
| --- | --- |
| No goroutine blocks in C: every C call passes `timeout_ms = 0`, and a call that would block parks in Go's netpoller on a duplicate of its op's descriptor, or of the link's or session's `_events_fd` for a take (`internal.Library.Wait`, `Library.Try`, `Take`; [weida-go.md](weida-go.md) §4) | present by construction; every integration test past its first `EAGAIN` |
| Every method that waits takes a `context.Context` first; when it ends the method attempts once more and returns that attempt's result when it succeeded, `ctx`'s error otherwise, and drops the op, which cancels it in the library (a send not yet on the wire is withdrawn) | present; `TestAConnectThatIsGivenUpLeavesNothingBehind`, `TestAReadWhoseContextEndsWhileAnOperationHoldsTheLinkReturnsItsError` |
| A context that already ended tries once and does not wait | present; `TestAnEndedContextTriesOnceAndDoesNotWait` |
| A receive whose context ends loses nothing: the take stays in flight in the library, and a delivery or event taken in the last attempt is the receive's result. No result is taken without being returned, so there is nothing to give back (Python's kept-delivery buffer, the JVM's `unclaimed`) | present; `TestAReceiveThatTimesOutLosesNothingAndLeavesTheLinkUsable`, `TestAReceiveCanceledWhileWaitingLosesNoDelivery` |
| A `Settled` whose context ends keeps the outcome: an op that had not finished is dropped and leaves the outcome with the link for the next `Settled` of that delivery, and one that finished in the last attempt is returned (Python's salvage, the JVM's and JavaScript's wait once more). A `Send` whose context ends once its message is on the wire says which delivery (`*OutcomeError`) | present; `TestASettledWaitThatGivesUpLosesNothing`, `TestASendWhoseWaitEndsOnTheWireCarriesItsDeliveryID` |
| The streams as iterators (`Link.Deliveries`, `Link.Events`, `Session.Events`, Python's `async for`): breaking out of the loop loses nothing and leaves the link usable, and the end (a detach, an end) ends them | present; `TestTheDeliveriesAreAnIteratorAndABreakLeavesTheLinkUsable`, `TestASessionReportsHowItEnded` |
| The reads of a link or a session (`Credit`, `Negotiated`, `State`, `Windows`, `MaySend`, `Unsettled`, `InputHandle`, `IncomingChannel`, ...) answer `EAGAIN` in the library while an operation of the same object runs ([../c/amqp.md](../c/amqp.md), B-402): `internal.Library.Access` waits for the end of the operations this package started on the handle (`Handle.OpStarted` marks each), so a read never fails for it and never spins; a read whose context ends meanwhile returns its error. A take does not hold the link: reads answer while a receive waits | present; `TestTheReadsOfALinkWaitForItsOperation`, `TestOneGoroutineReadsALinkWhileAnotherWaitsOnIt`, `TestAReadWhoseContextEndsWhileAnOperationHoldsTheLinkReturnsItsError` |
| A receiver that waits for a message before it grants credit is fine: the take yields to `GrantCredit` | present; `TestAReceiverWaitingForAMessageDoesNotLockItsGrantAway` |
| The same calls from any goroutine | present; `TestTheSendToAcceptedRunsUnchangedFromAGoroutineOfItsOwn`, `TestAPipelinedSendIsSettledByTheSamePeer` |
| Closing a handle ends the waits on it with `ErrClosed`: a receive of a closed link, a begin and a closed wait of a closed connection, an attach of a closed session (B-403: as in JavaScript, the JVM and `mqtt`, where Python and BEAM let such a wait outlive the drop) | present; `TestClosingALinkEndsItsPendingReceiveWithClosed`, `TestClosingAConnectionEndsItsPendingWaitsWithClosed`, `TestClosingASessionEndsItsPendingAttachWithClosed` |

## 5. SASL and TLS

| Behaviour | Verdict |
| --- | --- |
| SASL PLAIN (`SASLPlain{Username, Password}`), ANONYMOUS (`SASLAnonymous`) and EXTERNAL (`SASLExternal{}`, or an authorization identity as `AuthzID`); one mechanism, since AMQP chooses one and does not negotiate: two are `ErrConfiguration` before a socket is opened | present; `TestPlainSendsTheUsernameAndThePassword`, `TestAnonymousSendsNoCredentials`, `TestAClientIdentityIsPresentedAndExternalAuthenticatesWithIt`, `TestAnExternalAuthorizationIdentityIsTheInitialResponse`, `TestTwoSASLMechanismsAreRefused` |
| A peer offering no mechanism the client asked for is `KindNoSharedSaslMechanism`; a refused authentication is `KindSasl` with its SASL code | present; `TestAPeerThatOffersAnotherMechanismIsANamedFailure`, `TestARefusedAuthenticationCarriesItsSASLCode` |
| TLS direct (Part 5 section 5.2, TLS from the first octet: `amqps`) and layered (the TLS protocol header in the clear, then TLS on the same socket); TLS terms alone are direct, a mode without terms is `ErrConfiguration` | present; `TestAServerTheClientTrustsIsAnEncryptedConnection`, `TestLayeredTLSIsNegotiatedInBand`, `TestAModeWithoutTermsIsRefused` |
| Trust, server names and identities as the module's TLS terms say: anchors as PEM, a file, `*x509.Certificate`s or several; a server of another authority or a certificate for another name is `KindTls` naming why; `InsecureSkipVerify` accepts any certificate; verifying with no anchor is `ErrConfiguration` before a socket is opened; `TLSServerName` names the server in place of the host; a client identity as a `*tls.Certificate` or as PEM; a key that is no key is `ErrConfiguration` | present; `tls_test.go` (all fifteen) |

## 6. Options and values

`ConnectOptions`, `SessionOptions` and `AttachOptions` are structs of Python's keywords as
fields; the zero value of every field is the library's default. Where Go's zero value cannot say
that default, a negative value or a pointer does (`IdleTimeOut` negative is none, `ChannelMax`,
the session windows and `HandleMax` are pointers because 0 is a value of their own,
`MaxMessageSize` negative is none). Durations are `time.Duration`, rounded to whole milliseconds,
a terminus `Timeout` to whole seconds. The options are judged where they are built: a connect,
a begin and an attach build them setter by setter and validate them before anything starts;
`Validate`, `Settings` and `AttachOptions.Validate` do the same and read every value back.

| Python keyword | Go field | Verdict |
| --- | --- | --- |
| `container_id` (`"weida-amqp-py"`) | `ContainerID` (`""` is `DefaultContainerID`, `"weida-amqp-go"`) | present; `TestTheDefaultsAreTheLibrarys` |
| `hostname`, `max_frame_size`, `channel_max`, `offered_capabilities`, `desired_capabilities`, `max_resolved_addresses`, `worker_threads` | `Hostname`, `MaxFrameSize`, `ChannelMax *uint16`, `OfferedCapabilities`, `DesiredCapabilities`, `MaxResolvedAddresses`, `WorkerThreads` | present; `TestTheOptionsReadBackThePasswordNever`, `TestAFrameSizeBelowTheMinimumNamesIt` |
| `idle_time_out`, `handshake_timeout`, `close_budget`, `write_timeout` (seconds) | `IdleTimeOut` (0 the library's 60 s, negative none), `HandshakeTimeout`, `CloseBudget`, `WriteTimeout` (0 the library's default, negative `ErrInval`) | present; `TestANegativeIdleTimeOutIsNoneAndAdvertisesNothing`, `TestMillisecondsRoundNotTruncate`, `TestADurationTheClockCannotExpressIsRefusedNamingIt` |
| `sasl_user` + `sasl_password`, `sasl_anonymous`, `sasl_external` | `SASLPlain`, `SASLAnonymous`, `SASLExternal` (§5) | present |
| `tls`, `tls_mode`, `tls_server_name` | `TLS`, `TLSMode`, `TLSServerName` (§5) | present |
| `begin(incoming_window=, outgoing_window=, handle_max=, offered_capabilities=, desired_capabilities=)` | `SessionOptions` with the same, pointers for the three numbers | present; `TestTheSessionOptionsReadBackTheDefaultsTheLibrarys`, `TestTheOptionsOfABeginReachTheWire` |
| `attach(..., snd_settle_mode=, rcv_settle_mode=, max_message_size=, dynamic=, source=, target=)` | `AttachOptions` with the same (`SndSettleMode` `Unsettled`, `Settled`, `Mixed`; `RcvSettleMode` `First`, `Second`), and `InitialDeliveryCount`, `OfferedCapabilities`, `DesiredCapabilities` from the link options of the C ABI | present; `TestEverySettleModeIsAccepted`, `TestTheTerminusOfThisEndIsNotNamedTwice`, `TestAWholeTerminusAndTheOtherEnds`, `TestTheAddressGoesInTheTerminusOfTheRole`, `TestTheOptionsOfAnAttachReachTheWire` |
| `Source(address, durable=, expiry_policy=, timeout=, dynamic=, dynamic_node_properties=, distribution_mode=, filter=, default_outcome=, outcomes=, capabilities=)`, `Target(...)` | `Source`, `Target` with the same, as enumerations (`DurableNone`, ...; `ExpireLinkDetach`, ...; `Move`, `Copy`) | present; the terminus tests of `values_test.go`, `TestADynamicSourceAsksThePeerForANodeAndReadsBackItsAddress` |
| `Message(body, text=, value=, **fields)` | `Message`: `Body` (`Data`, `Text`, `Value`, `Sequence`), the header fields `Durable`, `Priority`, `TTL`, `FirstAcquirer`, `DeliveryCount` (the header is sent only when one is set), the properties `MessageID`, `CorrelationID` (a string, an unsigned integer, `[]byte` or a `UUID`), `UserID`, `To`, `Subject`, `ReplyTo`, `ContentType`, `ContentEncoding`, `GroupID`, `GroupSequence`, `ReplyToGroupID`, `AbsoluteExpiryTime`, `CreationTime` (`time.Time`, milliseconds on the wire), `ApplicationProperties`, `MessageAnnotations`, `DeliveryAnnotations`, `Footer` (`Map`s; string keys of the last three are symbols) | present; `values_test.go`, `TestEveryFieldOfASendReachesTheWire` |
| the codec (`Symbol`, `Described`, `encode`, `decode`) | `Encode`, `EncodeWithSymbolKeys`, `Decode` (§6.1) | present; `value_test.go` (all eleven) |

### 6.1 The codec

`value.go` is the codec of the values the library carries as encoded bytes and interprets none of
(annotations, the footer, application property values, terminus filters and node properties, a
default outcome, an amqp-value or amqp-sequence body), the port of Python's `_amqp_value` with
Go's types for AMQP's: `nil` null, `bool` boolean, `int8`/`int16`/`int32`/`int`/`int64` byte,
short, int and long, `uint8`/`uint16`/`uint32`/`uint`/`uint64` ubyte, ushort, uint and ulong,
`float32` float, `float64` double, `Char` char, `time.Time` timestamp, `UUID` uuid, `Decimal32`,
`Decimal64`, `Decimal128` the decimals as their octets, `[]byte` binary, `string` string (UTF-8),
`Symbol` symbol (ASCII), `[]any` and any other slice list, `Map` and any Go map map, `Described` a
described value, and a named type of a basic kind as that kind. Decoding gives each AMQP type as
its Go type (a smalluint a `uint32`, a smalllong an `int64`), a timestamp as a `time.Time` in UTC,
a list and an array as `[]any` (the elements of a described array each a `Described`), a map as a
`Map` in the order of its encoding, whose keys may be any value (a `[]byte`, a list).
`Map.Get` finds a `Symbol` key by a string of its text and the other way round, as a Python dict
does; `MapOf` turns a Go map into a `Map` in the order of its keys. Octets that are not exactly one
value are `ErrDecode` naming why; a value with no encoding, a string that is not UTF-8 and a
symbol that is not ASCII are `ErrInval`.

## 7. Deliberate differences from the Python package

| Python | Go | Why |
| --- | --- | --- |
| two surfaces: `weida_amqp` (asyncio) and `weida_amqp.sync` (blocking) | one: every method that waits blocks its goroutine and takes a `context.Context` first, and concurrency is goroutines | a blocked goroutine is Go's future, as a blocked process is BEAM's ([mqtt-go.md](mqtt-go.md) §7); Python's sync suite is `waits_test.go` (the send from a goroutine of its own, the receive deadline as a context). `test_the_gil_is_released_while_a_call_blocks`, `test_ctrl_c_ends_next_delivery...`, `test_proactor.py` and the surface tests have no counterpart |
| `sync.Link.next_delivery(timeout=)` returns `None` when it elapses; the asyncio one is cancelled | every waiting method takes a context: its end is the context's error, never `nil` and never the end of the stream | Go has one cancellation idiom; a timeout is not the end of a stream (the JVM's and BEAM's choice) |
| `next_delivery()` returns `None` at the end, `async for` stops | `NextDelivery`, `NextEvent` return `io.EOF`; the iterators end | `io.EOF` is Go's end of a stream ([mqtt-go.md](mqtt-go.md) §7) |
| the caller's own wait giving up is `Timeout` | the context's error | the module's convention |
| `Connection.close()` is the AMQP close | `Shutdown(ctx)` / `ShutdownWith` is the AMQP close; `Close()` releases the handle | the module's rule: every handle type's `Close() error` releases it now and never waits on a peer; `net/http`'s `Server.Shutdown` beside `Close` is the Go name for the graceful one. `End` and `Detach` keep the protocol's names |
| keyword arguments with `None` defaults; `close(condition=, description=)` | struct fields whose zero value is the default (§6); `ShutdownWith`, `EndWith`, `DetachWith`, `Reject` take `condition, description string`, `""` for none | Go's idiom for options; a condition with an empty description is not one a caller writes |
| 51 exception classes | one `*Error` with `Code` and `Kind`, `errors.Is` on both (§3) | Go's errors are values; the class name is the `Kind` |
| `ValueError` / `TypeError` of the package's own checks | `ErrInval` naming the argument; a value of the wrong type does not compile, so Python's `TypeError` tests (`test_the_types_are_held`, `test_a_str_is_not_bytes_like_unless_it_is_text`, ...) have no counterpart | the module's convention |
| names as strings: roles, settle modes, durabilities, expiry policies, distribution modes, TLS modes, outcomes, states | typed constants, each with `String()` the specification's name and a `Parse` function that refuses another name with Python's text | the compiler refuses a misspelling a string would carry to run time; `Parse` keeps Python's refusal for a name read from configuration (as the JVM's `named`) |
| `Message(body)` with `text=True` or `value=`; a `str` body refused without `text=True` | `Body` from `Data`, `Text`, `Value` or `Sequence`, which choose the section; several data sections and amqp-sequence sections can be sent | the constructor chooses the section, so a string cannot be mistaken for bytes; every body form of the C ABI is reachable (as BEAM's `data` and `sequence`) |
| `send(body, **fields)` and `send(Message)` | `Send(ctx, *Message)` only | nothing to give twice; `test_a_message_and_its_fields_are_not_both_given` has no counterpart |
| `Delivery.body()`, `header()`, `properties()`, ... decoded once, each returning its section | `(*Delivery).Sections()` decoded once, returning a `*Sections` with a field per section; `Body.Bytes()` joins data sections (Python's `body()`) and `Body.Data` keeps each | a struct names its fields; the same `*Sections` on every call is Python's `d.body() is d.body()` |
| read-back dicts (`remote()`, `header()`, `properties()`) | structs (`RemoteOpen`, `Header`, `Properties` with pointers for what was absent) | a struct names its fields |
| `Outcome` compares equal to its name | `Outcome.Kind` is a typed constant; `Outcome.String()` is the name | Go has no operator overloading |
| `unsettled()` returns `(id, tag, ours, theirs, settled_here)` tuples with outcome names | `[]Pending` with `Outcome`s and `SettledThere` | the snapshot has six fields |
| `Symbol` is a `str`; a decoded `int` is any integer; `uuid` decodes to its 16 bytes, `timestamp` to milliseconds, `char` to a one-character `str` | `Symbol` is its own type, which `Map.Get` finds by text; each AMQP type decodes to its Go type (`UUID`, `time.Time`, `Char`, `uint32`, ...) and encodes from it | Go is typed: a value read and sent again keeps its AMQP type |
| `ttl=`, `idle_time_out=` and every other duration in seconds (floats); `Source(timeout=)` whole seconds | `time.Duration` | Go's durations |
| `idle_time_out=0` advertises none, `None` is the library's default | `IdleTimeOut` 0 is the library's default, a negative one none | Go's zero value is the default ([mqtt-go.md](mqtt-go.md)'s `KeepAlive`) |
| PLAIN refused with half its pair (`sasl_user` without `sasl_password`) | `SASLPlain{Username, Password}` holds both | the struct cannot hold half; `test_plain_needs_both...` has no counterpart |
| `connect()` makes its context and keeps it as the connection's parent | `Connect` makes a context and closes the caller's reference after the connect: the connection keeps its reactor (R13), as the JVM's and BEAM's | nothing of the context is reachable from a connection |
| an exception survives `pickle`; `__repr__` | — / `String()` on the values and handles | a Go error is a value a program sends where it likes; Go's `fmt.Stringer` |
| `library_path()`, the loader rule | — | the archive is linked statically (README §2 rule 4 of the plans: Go has no loader) |

What the package adds over Python, each from the C ABI (the JavaScript, JVM and BEAM packages'
additions): `Context.Connect` with the caller's context, `ConnectOptions.Validate` and
`Connection.Options` (`ConnectionSettings`), `SessionOptions.Settings`, `AttachOptions.Validate`,
`SendPayload` and `SendPayloadNowait`, the link's and the session's events (`NextEvent`,
`Events`), `RemoteSource`, `RemoteTarget`, the `Refusal`, `Failure` and `Condition` of a
connection state, `Windows.SeenRemoteBegin`, `MaySend` and `WireNextIncomingID`,
`Credit.DeliveryLimit` and `MaySend`, `Pending.SettledThere`, `InitialDeliveryCount` and the link
capabilities, `EncodeSource`, `DecodeSource`, `EncodeTarget`, `DecodeTarget`, `EncodeMessage`,
`DecodeMessage` with the bare message, the `Data` and `Sequence` bodies, `Disposition.Read`,
`UnmappedChannelCondition`, the bounds, `Code.String`, and the `Code` of a failure.

## 8. Test evidence

Every case of the Python suite has a Go test, in the tier Python has it in, except the rows of §7
that have no counterpart; the BEAM suite's additions (the link events, the session's end, every
settling call and flow read off the wire, the termini, the refusal, the waits) are here too. 152
tests: 81 unit, 71 integration.

**Against fe2o3-amqp 0.18** (`interop_test.go`, 3 tests, all run on darwin-arm64 with the example
built): `TestASendIsAcceptedByAFe2o3Receiver` (a foreign implementation's disposition as a Go
outcome), `TestADeliveryFromAFe2o3SenderIsSettledFromGo` (credit granted from Go, the peer's
message read with its sections, `Accept` reaching it: the peer's own send returns only once that
outcome landed, so the assertion is the peer's), `TestAPipelinedSendIsSettledByTheSamePeer` (the
send and the wait for its outcome apart, from a goroutine of its own). The CI images do not have
the built example where the tests look (B-400), so there these tests skip, naming the command that
builds it.

**Against the scripted peer** (`peer_test.go`, a `net` or `crypto/tls` listener answering frame
by frame, with an encoder and a reader of its own, independent of the package's codec): the send,
the rejection with its reason, the credit, the iterator, the answering attach, the windows, a
condition as its kind, a delivery as a value, the link events, the session's end, the settling
calls, drain, stop, replenish and flow on the wire, detach, end and close with their conditions,
the closed handles, a connect given up, the reads an operation holds (`link_test.go`, 19); every
field of a send on the wire, a message sent twice, refused sends, send-nowait, the pending
delivery, a payload sent as octets, the settled mode, the sections a peer wrote, sequence
sections, data, sequence and value bodies on the wire, a payload that does not decode, the remote
open, the options read back, the begin's and the attach's options on the wire
(`messages_test.go`, 15); the dynamic source, the anonymous relay, the offered capabilities, the
refusal (`termini_test.go`, 4); the waits (`waits_test.go`, 9); SASL (`sasl_test.go`, 4); TLS
(`tls_test.go`, 15). Those values are read through out-pointers, which gcc on x86-64 read before
the call when an addon of the JavaScript package read them in the same argument list
([mqtt-js.md](mqtt-js.md) §8); the package calls, checks, then reads, and these tests run in the
`ci` tier of both Linux jobs.

Not ported: the Python suite's wall-clock bounds (`test_next_delivery_takes_a_timeout_and_returns_none_when_it_elapses`
asserts the wait lasted 0.2 s; `AGENTS.md` forbids it, and
`TestAReceiveThatTimesOutLosesNothingAndLeavesTheLinkUsable` keeps what it is about); the GIL,
Ctrl-C, Proactor, pickle, loader and surface tests (§7: no counterpart); the tests of a
`TypeError` for an argument of the wrong type, which does not compile; `test_a_message_is_immutable`
and `test_a_terminus_is_a_value` (a Go struct is a value the caller owns; the library copies it
when the call that sends it is made).

## 9. Packaging

| Row | Verdict |
| --- | --- |
| The package links `libweida_full.a` with the module's system libraries ([weida-go.md](weida-go.md) §5); a binary that imports `weida`, `amqp` and the other protocol packages links the archive once (on darwin the linker warns that `-lweida_full` and the system libraries are named more than once, once per package, and takes each member once) | present; `cmd/weida-combination` imports them: `check.sh` checks it needs no weida shared library and defines `weida_version` once, and runs it, `go combination: ok libweida_full <version> (amqp, http, mqtt, weida)` |
| One archive serves weida and amqp: `amqp.Version()` is `weida.Version()` | present; `TestTheLibraryIsTheVersionWeidaReports`, the combination |
| The combination's amqp part needs no peer: a context, options validated and read back, a message encoded and decoded, an outcome made and read, a source's round trip, a refusal's record read through the same archive | present; `cmd/weida-combination/amqp.go` |
| The CI: `go-linux-amd64` and `go-linux-arm64` find the package by `./...` (no job names it), vet it with and without the `integration` tag, run its unit tier on a push and both tiers on the nightly and a release tag | present; `crates/go/weida/check.sh` |
| macOS | present on arm64 by hand: `develop.sh`, both tiers, and `-race`; no job runs it there (README §5 answer 7 of the plans) |
| Windows | absent: no Windows Go job, and the waits are on POSIX descriptors |
| A tagged module release | the module's: `publish-go` releases the module with every package in it ([weida-go.md](weida-go.md), "Publishing"), present there as a dry run; no package has a release of its own |

## 10. What is not mapped

Each row is a C function with no Go function of its own, and where its behaviour is reached.

| C ABI | Verdict |
| --- | --- |
| `weida_amqp_message_set_property_null`, `_boolean`, `_long`, `_ulong`, `_double`, `_string`, `_symbol`, `_binary`, `weida_amqp_message_property_kind`, `_property_boolean`, `_long`, `_ulong`, `_double`, `_string`, `_binary` | absent: `ApplicationProperties` goes through `weida_amqp_message_set_property_encoded` with the value encoded by the codec, which spells every simple type these setters do and more (byte, short, int, uint, char, timestamp, uuid, float), and comes back through `_property_encoded` decoded by the same codec, the kind being the Go type (as Python, JavaScript, the JVM and BEAM); `TestApplicationPropertiesKeepTheirOrderAndTypes` |
| `weida_amqp_message_remove_property`, `_clear_header`, `_clear_properties_section`, `_clear_message_id`, `_clear_correlation_id`, `_clear_absolute_expiry_time`, `_clear_creation_time`, `_clear_group_sequence`, `_clear_body`, `_set_body_data`, `_set_body_value` | absent: they change a built message; a `Message` is built whole by the call that sends it, and a field left out is never set (Python has no counterpart either) |
| `weida_amqp_message_body_value_kind`, `_body_value_string` | absent: the decoded `Body.Value` says both (a `string`, a `Symbol`, ...); `TestATextBodyIsAnAmqpValueString`, `TestAValueBodyIsAnyValue` |
| `weida_amqp_message_copy`, `weida_amqp_outcome_copy` | absent: messages and outcomes are Go values |
| `weida_amqp_delivery_message` | absent: `Delivery.Sections` decodes the payload with `weida_amqp_message_decode`, the same decoder with the same bare-message place, so a `Delivery` holds no C handle; `TestTheSectionsAPeerWroteAreRead`, `TestAMessageThatDoesNotDecodeIsADecodeFailureAndStaysSettleable` |
| `weida_amqp_condition_new` | absent: no C function takes a condition handle; the closing calls take the condition and description as strings, which `ShutdownWith`, `EndWith`, `DetachWith`, `Reject` and a rejected `Disposition` take |
| `weida_amqp_connection_options_set_container_id`, `weida_amqp_connection_options_set_sasl_none` | absent: `ContainerID` goes to `weida_amqp_connection_options_new`, which takes it, and no SASL layer is the default of new options; `TestTheDefaultsAreTheLibrarys` |
| `weida_amqp_connection_options_clear_offered_capabilities`, `_clear_desired_capabilities`, the same of `weida_amqp_session_options` and `weida_amqp_link_options`, `weida_amqp_source_clear_outcomes`, `_clear_capabilities`, `weida_amqp_target_clear_capabilities` | absent: a list is given whole and added in order to a new value |
| `weida_amqp_link_options_set_name`, `_set_role` | absent: the name and the role go to `weida_amqp_link_options_sender` or `_receiver` from `Attach`'s arguments; read back by `AttachOptions.Validate`, `Link.Name` and `Link.Role`; `TestTheLinkDefaultsAreValidForBothRoles`, `TestARoleOutsideTheSetIsRefused` |
| `weida_amqp_source_at`, `weida_amqp_target_at` | absent: `Attach`'s address, or `Source.Address`, sets the address on a new terminus through `_set_address` |
| `weida_amqp_source_new_dynamic` | absent: `AttachOptions.Dynamic` (or `Source{Dynamic: true}`) builds the same source through `_set_dynamic`; the address the peer assigned is `Negotiated.SourceAddress()` and `RemoteSource().Address`; `TestADynamicSourceAsksThePeerForANodeAndReadsBackItsAddress` |
| `weida_amqp_target_anonymous` | absent: a sender attached with the address `""` builds `weida_amqp_target_new`, which the header says is the same value; each message carries its `To`; `TestAnAnonymousSenderSendsEachMessageToItsOwnTo` |
| `weida_amqp_remote_open_offers` | absent: `RemoteOpen.Offers` answers from the copied `OfferedCapabilities`, as the C function does from the handle; `TestTheCapabilitiesThePeerOfferedAreReadBack` |
| `weida_amqp_poll`, `WEIDA_AMQP_POLLIN` | absent: Go's netpoller watches every descriptor; nothing waits in C |
| `WEIDA_AMQP_SETTLEMENT_*` | absent: no function returns one (../c/amqp.md, "Constants") |

## 11. Sources

`crates/go/weida/amqp/` (§1.1), `crates/go/weida/cmd/weida-combination/amqp.go`,
`crates/go/weida/internal/` (its `README.md` is the package contract),
`crates/go/weida/include/weida_amqp.h` and `weida_amqp_go.h`; [amqp-c.md](amqp-c.md),
[../c/amqp.md](../c/amqp.md), [amqp-py.md](amqp-py.md), [amqp-js.md](amqp-js.md),
[amqp-jvm.md](amqp-jvm.md), [amqp-beam.md](amqp-beam.md), [mqtt-go.md](mqtt-go.md),
[weida-go.md](weida-go.md), [amqp.md](amqp.md).
