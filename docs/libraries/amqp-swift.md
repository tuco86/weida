# AMQP 1.0 for Swift (`WeidaAMQP`, against the C ABI `libweida_amqp` and the Python package `weida_amqp`) — feature parity

## 1. What a row means

The product and module `WeidaAMQP` of the Swift package at the repository root (`Package.swift`,
its sources in `crates/swift/weida/Sources/WeidaAMQP/`) is Swift over `weida_amqp.h`, calling the
functions of `libweida_amqp` in `libweida_full.a` through the C module `CWeida`, the XCFramework
every target of the package links ([weida-swift.md](weida-swift.md) §5): the AMQP 1.0 client of
`crates/amqp/weida-amqp` for Swift, over its C ABI ([amqp-c.md](amqp-c.md), [../c/amqp.md](../c/amqp.md)).
It has two references, and every row is read against both:

- the **C ABI**: every function of `weida_amqp.h` is mapped here or has a row in §10 saying where
  its behaviour is reached instead;
- the **Python package** `weida_amqp` ([amqp-py.md](amqp-py.md)), which is the API reference: its
  classes, methods and options are here in Swift's idiom (`async throws` on every method that
  waits, cancellation of the waiting task as its timeout, final classes with `close()` and release
  with the last reference, one `AMQPError` with a `Kind` per Python exception class, structs of
  options with Python's keywords and defaults, an `AsyncSequence` of deliveries), and every
  deliberate difference is a row of §7.

The protocol-level parity against AMQP 1.0 itself is [amqp.md](amqp.md) and is not repeated. The
Go package ([amqp-go.md](amqp-go.md)) is the closest in shape, and the JavaScript, JVM and BEAM
packages ([amqp-js.md](amqp-js.md), [amqp-jvm.md](amqp-jvm.md), [amqp-beam.md](amqp-beam.md)) took
the same decisions where Swift has the same reasons. Verdicts are **present** (with the test),
**refused** (with the reason) or **absent** (with the reason); there is no "partial".

The infrastructure the target shares with `Weida` and the other protocol targets (handles, waits
on `DispatchSource` read sources, `Handle.access` for the reads an operation holds, the record of a
failure, the client TLS terms, values crossing into C) is the target `WeidaCore`; its `README.md`
is the target contract and [weida-swift.md](weida-swift.md) §2 to §4 describe it. It holds here
unless a row below says otherwise. The reference this target copies is
[mqtt-swift.md](mqtt-swift.md).

The tests are the test target `WeidaAMQPTests` (`crates/swift/weida/Tests/WeidaAMQPTests/`), in
swift-testing: 78 in the unit tier (`UnitTests.swift`: kinds and the classification, options read
back, contexts; `ValueTests.swift`: the codec, messages, termini and outcomes built and read back
through the library; no socket, no file) and 71 in the integration tier, the suites enabled by
`WEIDA_INTEGRATION=1` (`InteropTests.swift`, 3 against fe2o3-amqp 0.18; `LinkTests.swift`,
`WireTests.swift`, `WaitTests.swift`, `TerminiTests.swift`, `SASLTests.swift`, `TLSTests.swift`
against the scripted peer of `Script.swift` on loopback, plain, TLS direct and TLS layered, over
WeidaTestSupport's `Peer` with its throwaway certificates; and `HeaderTests.swift`, which reads
the header). No test has a time limit and none asserts a wall-clock bound (`AGENTS.md`); the CI
job's budget is the hang guard. Measured with Swift 6.4.2 and Xcode 27.2 on macOS 27.2,
darwin-arm64: `develop.sh ci` with the fe2o3 peer built (149 passed, none skipped).

**Which peer.** The foreign one is **fe2o3-amqp 0.18**, the Rust example
`crates/amqp/weida-amqp/examples/fe2o3_peer.rs`, as for the other packages: one connection per run
as a child process (`receiver` or `sender`), which announces its port on its first line and exits
0 once its own assertions passed. `Fe2o3.binary` finds it under `$CARGO_TARGET_DIR`, else the
workspace's `target/`, in the debug or the release profile; where it has not been built the suite
skips with the command that builds it, `cargo build -p weida-amqp --example fe2o3_peer`.
Everything else runs against the scripted peer, which needs nothing.

### 1.1 How the target is built

| File | What it holds |
| --- | --- |
| `Library.swift` | the module documentation, `Lib`, `Handle`, `check`, `pending`, `version`, `unmappedChannelCondition` and the argument helpers |
| `Errors.swift` | `AMQPError` with its `Code` (22 codes) and `Kind` (51 kinds), the condition table, `OutcomeError` |
| `Enums.swift` | the constants and bounds, `defaultContainerID`, `SASLCode`, `AMQPNamed` and the enumerations (`Role`, `SenderSettleMode`, `ReceiverSettleMode`, `Durability`, `ExpiryPolicy`, `DistributionMode`, `TLSMode`, `OutcomeKind`, the state and body kinds) |
| `Value.swift` | the AMQP value codec: `AMQPValue`, `AMQPMap` |
| `Options.swift` | `TLS` and `TLSIdentity` (WeidaCore's terms under the target's names), `SASL`, `ConnectOptions` and `ConnectionSettings`, `SessionOptions` and `SessionSettings`, `AttachOptions` and `LinkSettings` |
| `Terminus.swift`, `Message.swift` | `Source`, `Target`; `Body`, `MessageID`, `Message`, `Header`, `Properties`, `Sections`, `Delivery`, `Sent`, `Condition`, `Outcome`, `Disposition` |
| `Connection.swift`, `Session.swift`, `Link.swift` | the handle classes `Context`, `Connection`, `Session`, `Link`, and what they read: `RemoteOpen`, `ConnectionState`, `SessionState`, `SessionEvent`, `Windows`, `Credit`, `Negotiated`, `LinkState`, `Pending`, `LinkEvent` |

Every fallible C function is called with `timeout_ms = 0` in a synchronous Swift function that
reads the thread's record of a failure right after the call (`AMQPError(status:)`), before anything
can suspend and move the task to another thread. AMQP's values are many and nested, so, as in the
Go, JVM and JavaScript packages, a value the target builds (options, a terminus, a message, a
disposition, the TLS terms) becomes a C builder setter by setter for the call that needs it and is
dropped after it, and a value the target reads (a delivery, an outcome, a state, an event, credit,
windows, what the peer's `open` and `attach` said) is copied into Swift values getter by getter in
the call that made it and dropped. Each value read through an out-pointer is read in a statement
after the call that wrote it ([mqtt-js.md](mqtt-js.md) §8; Swift evaluates left to right, and the
target keeps the rule all the same).

## 2. Functions

| C ABI | Swift (`WeidaAMQP`) | Python | Verdict |
| --- | --- | --- | --- |
| `weida_amqp_context_owned`, `_drop` | `Context(workerThreads:)` (nil is one per active processor, fewer than one `.invalidArgument`), `close()` | the context `connect` makes | present; `aContextOwnsAReactorAndTheWorkerThreadsAreAtLeastOne`, `aClosedContextRefusesAConnectWithClosed` |
| `weida_amqp_connection_connect` and its op | `connect(_ host:, port:, options:) async throws -> Connection` (a context of `options.workerThreads` threads, one by default, made and released around the connect, as Python, Go, the JVM and BEAM do), `Context.connect(_:port:options:)` on the caller's context; the options built and validated before anything starts, the op awaited and dropped on every path, which aborts an unfinished connect | `connect(host, port, **kw)` | present; every integration test, `aConnectThatIsCancelledLeavesNothingBehind`, `aConnectRefusesWhatItCannotSendBeforeItStarts` |
| `weida_amqp_connection_options_*` (new, setters, the SASL choices, `_set_tls`, `_set_tls_mode`, `_validate`) | `ConnectOptions` (§6), `validate() throws -> ConnectionSettings`, which builds and validates them as a connect does | the keywords of `connect` | present; `OptionTests`, `theConnectionReadsBackTheOptionsItWasMadeWith` |
| the getters of `weida_amqp_connection_options` (`_container_id` .. `_max_resolved_addresses`, `_has_tls`, `_advertised_idle_time_out_ms`, `_max_sessions`, `_sasl_mechanism`, `_sasl_username`, `_sasl_authzid`), `weida_amqp_connection_get_options` | `ConnectionSettings`, read back by `ConnectOptions.validate()` and `Connection.options()`; the password never | — | present, an addition (as Go's, JavaScript's, the JVM's and BEAM's); `theDefaultsAreTheLibrarys`, `theOptionsReadBackThePasswordNever`, `theConnectionReadsBackTheOptionsItWasMadeWith`, `plainSendsTheUsernameAndThePassword` |
| `weida_amqp_tls_client_*` | `TLS`, WeidaCore's `TLSClient` (`anchors: [SecCertificate]`, `anchorsPEM`, `anchorFiles`, `identity: TLSIdentity?` as `.certificates(_:privateKey:)`, `.identity(_:chain:)` or `.pem(certificates:privateKey:)`, `serverName`, `verify`), built with `Lib.withTLSClient`; `tlsMode: TLSMode?` (`.direct`, the default with terms, or `.layered`); `tlsServerName` | `TlsClient(ca, identity=, server_name=, verify=)`, `tls_mode=`, `tls_server_name=` | present; `TLSTests.swift` (all fifteen, both modes), `theTLSTermsAreTheLibrarys` |
| `weida_amqp_connection_begin` and its op, `weida_amqp_session_options_*` | `Connection.begin(_ options: SessionOptions)`; `SessionOptions.settings()` builds them as a begin does and reads every value back | `Connection.begin(...)` | present; every integration test past the open, `theOptionsOfABeginReachTheWire`, `theSessionOptionsReadBackTheDefaultsTheLibrarys` |
| `weida_amqp_connection_close`, `_closed` and their ops | `Connection.shutdown(condition:description:)`, idempotent; `Connection.closed()` waits for the state the connection left `open` to | `Connection.close(...)`, `Connection.closed()` | present; `detachingEndingAndClosingSayWhy`, `theConnectionReportsWhatThePeerOpenedWith`, `aPeersConditionIsItsOwnKind` |
| `weida_amqp_connection_state` and `weida_amqp_state_*` (`kind`, `is_usable`, `condition`, `failure`, `refusal`) | `Connection.state()`, `isUsable`, and `closed()`'s result: a `ConnectionState` (`kind`, `isUsable`, `condition`, `failure`, `refusal`, the `AMQPError` a call on the connection gets once it is not usable); its `description` is Python's `closed()` text | `Connection.state()`, `is_usable()` | present; `aConnectionThePeerClosedSaysWhyACallIsRefused`, `detachingEndingAndClosingSayWhy` |
| `weida_amqp_connection_remote` and `weida_amqp_remote_open_*` | `Connection.remote()`: a `RemoteOpen` (`containerID`, `hostname`, `maxFrameSize`, `channelMax`, `idleTimeOut: Duration?`, `offeredCapabilities`, `desiredCapabilities`, `outgoingFrameSize`), `offers(_:)` | `Connection.remote()`, a dict of the eight | present; `theConnectionReportsWhatThePeerOpenedWith`, `theCapabilitiesThePeerOfferedAreReadBack` |
| `weida_amqp_connection_drop` | `Connection.close()`; the last reference going does the same | garbage collection | present; `closingAConnectionEndsItsPendingWaitsWithClosed` |
| `weida_amqp_session_attach` and its op, `weida_amqp_link_options_sender`, `_receiver`, the link options setters | `Session.attach(_ name:, _ role:, address:, options:)`: a sender names a target and a receiver a source; a whole `Source` or `Target` of this end takes the address's place, and an address or `dynamic` beside it is `.invalidArgument` | `Session.attach(name, role, address=None, **kw)` | present; every link test, `theOptionsOfAnAttachReachTheWire`, the attach tests of `OptionTests` |
| the link options getters, `weida_amqp_link_options_validate` | `AttachOptions.validate(_:_:address:) throws -> LinkSettings` with every value | — | present, an addition (BEAM's `link_options_validate/4`, Go's `AttachOptions.Validate`); `theLinkDefaultsAreValidForBothRoles`, `theFurtherOptionsOfAnAttachAreReadBackAsWritten` |
| `weida_amqp_source_*`, `weida_amqp_target_*` (new, setters, getters, `_encode`, `_decode`) | `Source`, `Target` (§6), built by the call that uses them; `encoded()`, `Source.decode(_:)`, `Target.decode(_:)` | `Source`, `Target` | present; `TerminusTests` (all five) |
| `weida_amqp_session_flow`, `_end` and their ops | `Session.flow(echo:)`, `end(condition:description:)` | `Session.flow`, `Session.end` | present; `replenishingAndAFlowGoOutAsFlows`, `detachingEndingAndClosingSayWhy` |
| `weida_amqp_session_outgoing_channel`, `_incoming_channel`, `_get_state`, `_windows`, `_may_send`, `weida_amqp_session_state_*`, `weida_amqp_windows_*` | `outgoingChannel` (copied out when the session is made), `incomingChannel()` (nil before the peer's begin), `state()` (`kind`, `isUsable`, `isDiscarding`, `condition`), `windows()` (the six variables, `seenRemoteBegin`, `maySend`, `wireNextIncomingID`), `maySend()` | `Session` methods | present; `theSessionWindowsAreReadable`, `aSessionReportsHowItEnded` |
| `weida_amqp_session_events_fd`, `_next_event`, `weida_amqp_session_event_*` | `Session.nextEvent()` (`.ended(Condition?)`, then nil), `events` as an `AsyncThrowingStream` | — | present, an addition from the C ABI (as Go's, JavaScript's, the JVM's and BEAM's); `aSessionReportsHowItEnded` |
| `weida_amqp_session_drop` | `Session.close()` | garbage collection | present; `closingASessionEndsItsPendingAttachWithClosed` |
| `weida_amqp_link_grant_credit`, `_drain`, `_stop`, `_replenish_session_window` and their ops | `grantCredit(_:)` (sets, does not add), `drain()`, `stop()`, `replenishSessionWindow()` | the same | present; `nothingArrivesBeforeCreditIsGranted`, `aDrainAndAStopGoOutAsFlows`, `replenishingAndAFlowGoOutAsFlows` |
| `weida_amqp_link_accept`, `_reject`, `_release`, `_modify`, `_settle` and their ops, `weida_amqp_outcome_new` and its setters | `accept(_:)`, `reject(_:condition:description:)`, `release(_:)`, `modify(_:deliveryFailed:undeliverableHere:)` (nil leaves the node's policy in charge), `settleRange(from:through:_:)` with a `Disposition`; `Disposition.read()` builds the outcome and reads it back | `accept`, `reject`, `release`, `modify`, `settle_range` | present; `theSettlingCallsReachThePeerAsTheirDispositions`, `theFourOutcomesAnswerTheirTwoQuestions`, `aModificationsFlagsAreTriState`, `receivedIsNotAnOutcome`, `aMisspelledNameIsRefusedNotDefaulted` |
| `weida_amqp_link_settled` and its op | `settled(_ deliveryID:) async throws -> Outcome`; a delivery this end does not hold is `.configuration`; a wait whose task is cancelled keeps the outcome for the next `settled` of that delivery | `Link.settled` | present; `sendNowaitReturnsTheDeliveryAndSettledWaitsForItsOutcome`, `aSettledWaitThatIsCancelledLosesNothing` |
| `weida_amqp_link_send`, `_send_payload` and their ops, `weida_amqp_sent_*` | `send(_:) async throws -> Outcome?` (nil on a link that settles on send; an `OutcomeError` naming the delivery when the task is cancelled once it is on the wire), `sendNowait(_:) -> Sent`, `sendPayload(_:)` and `sendPayloadNowait(_:)` (an encoded message sent as its octets) | `send`, `send_nowait` | present; `aSendReturnsTheOutcomeThePeerCommittedTo`, `aRejectionArrivesAsAnOutcomeWithItsReason`, `anEncodedMessageIsSentAsItsOctets`, `aSenderInSettledModeHasNoOutcomeToWaitFor`, `aSendWhoseWaitIsCancelledOnTheWireNamesItsDelivery`, the fe2o3 tests |
| `weida_amqp_link_detach` and its op | `detach(closed:condition:description:)` | `Link.detach` | present; `detachingEndingAndClosingSayWhy` |
| `weida_amqp_link_name`, `_role`, `_output_handle` | `name`, `role`, `outputHandle`, copied out when the link is made (they never change) | `name()`, `role()`, `output_handle()` | present; `theAnsweringAttachIsDataAndIsReadable` |
| `weida_amqp_link_input_handle`, `_get_state`, `_negotiated`, `_remote_source`, `_remote_target`, `_credit`, `_may_send`, `_unsettled`, and `weida_amqp_link_state_*`, `weida_amqp_negotiated_*`, `weida_amqp_credit_*`, `weida_amqp_unsettled_*`, `weida_amqp_pending_*` | `inputHandle()`, `state()`, `negotiated()` (with `sourceAddress`, `targetAddress`), `remoteSource()`, `remoteTarget()`, `credit()` (with `deliveryLimit` and `maySend`), `maySend()`, `unsettled()` (`Pending`: `ours`, `theirs`, `settledHere`, `settledThere`); each waits for the operations of the link (§4) | `Link` methods | present; `theAnsweringAttachIsDataAndIsReadable`, `anUnsettledDeliveryIsPendingUntilItsOutcomeIsTaken`, `oneTaskReadsALinkWhileAnotherWaitsOnIt`, `theReadsOfALinkWaitForItsOperation` |
| `weida_amqp_link_events_fd`, `_next_delivery`, `weida_amqp_delivery_*` | `nextDelivery()` (nil once the link detached and every delivery was taken), `for try await delivery in link` (`Link` is an `AsyncSequence` of `Delivery`); a `Delivery` is `id`, `tag`, `messageFormat`, `settled`, `handle`, `payload` and `sections()` | `next_delivery()`, `async for` | present; `nothingArrivesBeforeCreditIsGranted`, `theDeliveriesAreAnAsyncSequenceAndLeavingItKeepsTheLinkUsable`, `aReceiveCancelledWhileWaitingLosesNoDelivery`, `aDeliveryFromAFe2o3SenderIsSettledFromSwift` |
| `weida_amqp_link_next_event`, `weida_amqp_link_event_*` | `nextEvent()`: a `LinkEvent` (`.delivery`, `.outcome` with the delivery id, outcome and settled flag, `.flow` with the credit, `.detached` with the condition), then nil; `events`. Reading an outcome here takes it, so a link is read either through its events or through `send` and `settled` | — | present, an addition from the C ABI; `theLinkEventsReportTheFlowTheOutcomeAndTheDetach` |
| `weida_amqp_link_drop` | `Link.close()` | garbage collection | present; `closingALinkEndsItsPendingReceiveWithClosed` |
| `weida_amqp_message_new`, `_new_data`, `_new_value`, `_add_body_data`, `_add_body_sequence`, the header and properties setters, `_set_property_encoded`, the annotation and footer setters, `_encode` | `Message` (§6) built by the call that sends it: `Body` `.data([Data])` (data sections, each kept), `.bytes(_:)` (one), `.text(_:)` (an amqp-value string), `.value(_:)` (one amqp-value), `.sequence(_:)` (amqp-sequence sections); `Message.encoded()` | `Message(...)` | present; `MessageTests`, `everyFieldOfASendReachesTheWire`, `dataSequenceAndValueBodiesASendWritesReachTheWire` |
| `weida_amqp_message_decode`, the message getters, `weida_amqp_message_body_*` | `Sections.decode(_:)` and `Delivery.sections()`: `Sections` (`header`, `deliveryAnnotations`, `messageAnnotations`, `properties`, `applicationProperties`, `body`, `footer`, `bareMessage`, `length`) | `Delivery` sections | present; `theSectionsAPeerWroteAreRead`, `sequenceSectionsAPeerWroteAreReadEach`, `theBareMessageIsTheOctetsAfterTheDeliveryAnnotations`, `aMessageThatDoesNotDecodeIsADecodeFailureAndStaysSettleable` |
| `weida_amqp_bytes_*` | `Data` | `bytes` | present by construction |
| `weida_amqp_condition_name`, `_description`, `_has_description`, `_drop` | `Condition` (`name`, `description: String?`, `kind`) in states, events and outcomes | `(condition, description)` | present; `aRejectionCarriesItsReason`, `aPeersConditionIsItsOwnKind` |
| `weida_amqp_outcome_kind`, `_name`, `_increments_delivery_count`, `_may_be_redelivered`, `_error`, `_delivery_failed`, `_undeliverable_here`, `_message_annotations`, `_drop` | `Outcome` (`kind`, `mayBeRedelivered`, `incrementsDeliveryCount`, `error`, `deliveryFailed`, `undeliverableHere`, `messageAnnotations`), `description` its name | `Outcome` | present; `theFourOutcomesAnswerTheirTwoQuestions`, `aModificationCarriesAnnotations` |
| `weida_amqp_version`, `weida_amqp_strerror`, `weida_amqp_unmapped_channel_condition` | `WeidaAMQP.version`, `AMQPError.Code.description`, `unmappedChannelCondition` | `version()` | present; `theLibraryIsTheVersionWeidaReports`, `everyCodeIsTheHeadersCodeWithItsDescription`, the combination |
| `weida_amqp_last_error_message`, `_reason`, `_condition`, `_os_code` | not called by a caller: `AMQPError(status:)` reads them right after the failing call, into `message`, `reasonCode`, `condition` and `osCode` | read by `_errors.error` | present by construction; `aRefusedOptionNamesTheValue`, `theABICodesAreNotConfusedWithAnEarlierFailure`, `aRefusedAuthenticationCarriesItsSASLCode` |
| the constants (R7) | Python's eight (`port`, `securePort`, `defaultMaxFrameSize`, `defaultIdleTimeOut`, `defaultChannelMax`, `defaultHandshakeTimeout`, `defaultWindow`, `defaultHandleMax`) and every other bound (`defaultCloseBudget`, `defaultWriteTimeout`, `defaultMaxResolvedAddresses`, `maxTimeout`, `defaultMaxMessageSize`, `maxQueuedReports`, `defaultMaxUnsettled`, `outgoingQueue`, `minKeepalive`, `saslMaxRounds`, `sourceDescriptor`, `targetDescriptor`), durations as `Duration`; `SASLCode`; the enumerations as Swift enums | the eight | present; `theDefaultsAreTheLibrarys`, `everyEnumerationIsTheHeadersConstants` |
| the `_fd` functions, `weida_amqp_poll` | not exposed: a waiting task suspends on a `DispatchSource` read source over a duplicate of the descriptor of its op, link or session (§4) | `fileno()` | refused: a task waits by suspending, not on a descriptor |
| the ops (`*_op`, `*_op_fd`, `*_op_wait`, `*_op_drop`) | not exposed: a method starts its op, waits, and drops it with `defer` | `Op`, internal | refused: an op is the C caller's way to wait |

Every handle class (`Context`, `Connection`, `Session`, `Link`) has `close()`, which releases its
handle at once; a second `close()` does nothing, and one never closed is released when its last
reference goes (WeidaCore's `Handle`). A call holds the handle's lock for its C call only, and a
closed handle answers `.handleClosed` (code `.closed`) without calling C; closing a handle ends the
waits suspended on it, in any task, with it. `close()` is not the AMQP close, end or detach
(`shutdown`, `end`, `detach`): the C connection lives on while a session or link made from it does
(R13). A session keeps its connection (`Session.connection`) and a link its session
(`Link.session`), as Python's parent references. A test keeps what it uses referenced until it is
done with it (a `defer` that closes it): Swift releases an object after its last use. Present;
`closingALinkEndsItsPendingReceiveWithClosed`, `closingAConnectionEndsItsPendingWaitsWithClosed`,
`closingASessionEndsItsPendingAttachWithClosed`, `aClosedContextRefusesAConnectWithClosed`.

## 3. Errors

A failure is an `AMQPError`, one `Error` type:

- `code`: the library's positive code as an `AMQPError.Code` (`.io` .. `.configuration`, then the
  ABI's `.again`, `.intr`, `.inval`, `.closed`, `.panic`), a struct of static members as
  Foundation's `URLError.Code` is, so a code of a newer library is a value too; its `description`
  is `weida_amqp_strerror`;
- `kind`: what failed, **the name of the Python package's exception class for it** as an
  `AMQPError.Kind`: the 17 variants of the library's error (`.io`, ..., `.configuration`), the 28
  conditions of Part 2 sections 2.8.15 to 2.8.18 and Part 4 section 4.5.8 (`.notFound`,
  `.linkStolen`, ...; `Kind.symbol` and `AMQPError.conditions` give the `amqp:` symbol, Python's
  `CONDITIONS`), the ABI's five (`.timeout`, `.interrupted`, `.invalidArgument`, `.handleClosed`,
  `.panic`), and `.amqpError` for a code this target does not know; its `rawValue` is the class
  name;
- `message`: the library's text (Python's `cause`), the code's description when it has none;
- `condition`: the `amqp:` symbol the peer or this client closed with, as it appeared on the wire,
  or the step a handshake timed out in; `reasonCode`: the SASL code of a `.sasl` failure, nil
  otherwise; `osCode`: the raw OS error of an `.io` failure (Python's `os_errno`).

Python's `except weida_amqp.LinkStolen` is `catch let failure as AMQPError where failure.kind ==
.linkStolen`, its `except weida_amqp.AmqpError` is `catch let failure as AMQPError`. The
classification is Python's `_errors.class_of`, implemented once in `Errors.swift`
(`AMQPError.kind(of:condition:)`): a condition of the specification's table wins over the code
that carried it where that code is a close (`.connectionClosed`, `.local`), a vendor condition
keeps the code's kind with the symbol in `condition`, and a condition means nothing to a failure
that is not a close. The peer closing the connection (`.closed`, code `.connectionClosed`) is not
a closed handle (`.handleClosed`, code `.closed`), and the library's deadlines (`.handshakeTimeout`,
...) are not the caller's own wait giving up. The codes are written with the header's
`WEIDA_AMQP_E*` constants, so one the library removes fails the build, and
`everyStatusConstantOfTheHeaderHasAKind` reads the header and holds every status constant to a
kind, so one it adds fails the integration tier: Python's check at import. Present; `ErrorTests`
(all seventeen), `HeaderTests`, `aPeersConditionIsItsOwnKind`,
`aPeerThatOffersAnotherMechanismIsANamedFailure`.

A caller's own wait giving up is not an `AMQPError`: the wait throws `CancellationError`, Swift's
convention; `.timeout` for `EAGAIN` exists for the classification's completeness, and no method
throws it. A `send` whose wait for the outcome is cancelled once the message is on the wire
throws an `OutcomeError` naming the delivery (`deliveryID`, `cause` the `CancellationError`), so
the outcome can still be taken with `settled` (Go's `*OutcomeError`, BEAM's `delivery_id`). A value
the target refuses itself (a string with a NUL in it, a negative duration, a terminus of this end
named twice, fewer than one worker thread) is `.invalidArgument` with a message naming the
argument, before anything reaches C; a name outside its set read with `named(_:)` is
`.configuration` with Python's text, never defaulted. A refusal of the library is its own code and
text. Present; `aStringWithANulIsRefusedNamingIt`, `aNegativeDurationIsRefusedNamingIt`,
`aNameOutsideTheSetIsRefusedWithTheNames`, `theTerminusOfThisEndIsNotNamedTwice`,
`anOutcomeErrorNamesItsDelivery`, `aSendWhoseWaitIsCancelledOnTheWireNamesItsDelivery`.

## 4. Waiting

| Behaviour | Verdict |
| --- | --- |
| No task blocks in C: every C call passes `timeout_ms = 0`, and a call that would block suspends its task on a one-shot `DispatchSource` read source over a duplicate of its op's descriptor, or of the link's or session's `_events_fd` for a take (WeidaCore's `Lib.wait`, `Handle.take`; [weida-swift.md](weida-swift.md) §4) | present by construction; every integration test past its first `EAGAIN` |
| Every method that waits is `async throws`; cancelling its task ends it after one last attempt, which returns what it yields and throws `CancellationError` otherwise, and the op is dropped, which cancels it in the library (a send not yet on the wire is withdrawn). A timeout is the caller's (a task it cancels) | present; `aConnectThatIsCancelledLeavesNothingBehind`, `aReadWhoseTaskIsCancelledWhileAnOperationHoldsTheLinkThrowsCancellation` |
| A task that is cancelled already tries once and does not wait | present; `aCancelledTaskTriesOnceAndDoesNotWait` |
| A receive whose task is cancelled loses nothing: the take stays in flight in the library, and a delivery or event taken in the last attempt is the receive's result. No result is taken without being returned, so there is nothing to give back | present; `aReceiveThatIsCancelledLosesNothingAndLeavesTheLinkUsable`, `aReceiveCancelledWhileWaitingLosesNoDelivery` |
| A `settled` whose task is cancelled keeps the outcome: an op that had not finished is dropped and leaves the outcome with the link for the next `settled` of that delivery, and one that finished in the last attempt is returned (Python's salvage). A `send` cancelled once its message is on the wire says which delivery (`OutcomeError`) | present; `aSettledWaitThatIsCancelledLosesNothing`, `aSendWhoseWaitIsCancelledOnTheWireNamesItsDelivery` |
| The deliveries as an `AsyncSequence` (`for try await delivery in link`, Python's `async for`) and the events as `Link.events` and `Session.events`: each element is a take on the consuming task, so leaving the loop loses nothing and leaves the link usable, and the end (a detach, an end) ends them | present; `theDeliveriesAreAnAsyncSequenceAndLeavingItKeepsTheLinkUsable`, `aSessionReportsHowItEnded` |
| The reads of a link or a session (`credit`, `negotiated`, `state`, `windows`, `maySend`, `unsettled`, `inputHandle`, `incomingChannel`, ...) answer `EAGAIN` in the library while an operation of the same object runs ([../c/amqp.md](../c/amqp.md), B-402): `Handle.access` waits for the end of the operations this target started on the handle (`Handle.opStarted` marks each), so a read never fails for it and never spins; a read whose task is cancelled meanwhile throws `CancellationError`. A take does not hold the link: reads answer while a receive waits | present; `theReadsOfALinkWaitForItsOperation`, `oneTaskReadsALinkWhileAnotherWaitsOnIt`, `aReadWhoseTaskIsCancelledWhileAnOperationHoldsTheLinkThrowsCancellation` |
| A receiver that waits for a message before it grants credit is fine: the take yields to `grantCredit` | present; `aReceiverWaitingForAMessageDoesNotLockItsGrantAway` |
| The same calls from any task | present; `theSendToAcceptedRunsUnchangedFromATaskOfItsOwn`, `aPipelinedSendIsSettledByTheSamePeer` |
| Closing a handle ends the waits on it with `.handleClosed`: a receive of a closed link, a begin and a closed wait of a closed connection, an attach of a closed session (B-403: as in JavaScript, the JVM, Go and `WeidaMQTT`, where Python and BEAM let such a wait outlive the drop) | present; `closingALinkEndsItsPendingReceiveWithClosed`, `closingAConnectionEndsItsPendingWaitsWithClosed`, `closingASessionEndsItsPendingAttachWithClosed` |

## 5. SASL and TLS

| Behaviour | Verdict |
| --- | --- |
| SASL PLAIN (`.plain(username:password:)`), ANONYMOUS (`.anonymous`) and EXTERNAL (`.external()`, or an authorization identity as `.external(authzid:)`); one mechanism, since AMQP chooses one and does not negotiate: `SASL` is an enum, so two cannot be given | present; `plainSendsTheUsernameAndThePassword`, `anonymousSendsNoCredentials`, `aClientIdentityIsPresentedAndExternalAuthenticatesWithIt`, `anExternalAuthorizationIdentityIsTheInitialResponse` |
| A peer offering no mechanism the client asked for is `.noSharedSaslMechanism`; a refused authentication is `.sasl` with its SASL code | present; `aPeerThatOffersAnotherMechanismIsANamedFailure`, `aRefusedAuthenticationCarriesItsSASLCode` |
| TLS direct (Part 5 section 5.2, TLS from the first octet: `amqps`) and layered (the TLS protocol header in the clear, then TLS on the same socket); TLS terms alone are direct, a mode without terms is `.configuration` at the connect, before a socket is opened | present; `aServerTheClientTrustsIsAnEncryptedConnection`, `layeredTLSIsNegotiatedInBand`, `aModeWithoutTermsIsRefused` |
| Trust, server names and identities as WeidaCore's TLS terms say: anchors as PEM, a file, `SecCertificate`s or several; a server of another authority or a certificate for another name is `.tls` naming why; `verify: false` accepts any certificate; verifying with no anchor is `.configuration` before a socket is opened; `tlsServerName` names the server in place of the host; a client identity as `SecCertificate`s and a `SecKey`, a `SecIdentity` or PEM; a key that is no key is `.configuration` | present; `TLSTests.swift` (all fifteen; the material is WeidaTestSupport's `TLSMaterial`, made with the openssl command line and imported into memory, so nothing reaches a keychain; the suite skips without it and is compiled for macOS only) |

## 6. Options and values

`ConnectOptions`, `SessionOptions` and `AttachOptions` are structs of Python's keywords as
properties, each with Python's default, and an initializer whose arguments are those keywords in
Python's order, then the additions. Optional values are Swift optionals where nil is the library's
default. Durations are `Duration`, rounded to whole milliseconds, a terminus `timeout` to whole
seconds; a negative one is `.invalidArgument` naming it. The options are judged where they are
built: a connect, a begin and an attach build them setter by setter and validate them before
anything starts; `ConnectOptions.validate()`, `SessionOptions.settings()` and
`AttachOptions.validate(_:_:address:)` do the same and read every value back.

| Python keyword | Swift property | Verdict |
| --- | --- | --- |
| `container_id` (`"weida-amqp-py"`) | `containerID = defaultContainerID` (`"weida-amqp-swift"`) | present; `theDefaultsAreTheLibrarys` |
| `hostname`, `max_frame_size`, `channel_max`, `offered_capabilities`, `desired_capabilities`, `max_resolved_addresses`, `worker_threads` | `hostname: String?`, `maxFrameSize: UInt32?`, `channelMax: UInt16?`, `offeredCapabilities`, `desiredCapabilities`, `maxResolvedAddresses: UInt64?`, `workerThreads = 1` | present; `theOptionsReadBackThePasswordNever`, `aFrameSizeBelowTheMinimumNamesIt` |
| `idle_time_out`, `handshake_timeout`, `close_budget`, `write_timeout` (seconds) | `idleTimeOut: Duration?` (nil the library's 60 s, `.zero` none), `handshakeTimeout`, `closeBudget`, `writeTimeout` (`Duration?`, nil the library's default) | present; `anIdleTimeOutOfZeroIsNoneAndAdvertisesNothing`, `millisecondsRoundNotTruncate`, `aNegativeDurationIsRefusedNamingIt` |
| `sasl_user` + `sasl_password`, `sasl_anonymous`, `sasl_external` | `sasl: SASL?` (§5) | present |
| `tls`, `tls_mode`, `tls_server_name` | `tls: TLS?`, `tlsMode: TLSMode?`, `tlsServerName: String?` (§5) | present |
| `begin(incoming_window=, outgoing_window=, handle_max=, offered_capabilities=, desired_capabilities=)` | `SessionOptions` with the same, optionals for the three numbers | present; `theSessionOptionsReadBackTheDefaultsTheLibrarys`, `theOptionsOfABeginReachTheWire` |
| `attach(..., snd_settle_mode=, rcv_settle_mode=, max_message_size=, dynamic=, source=, target=)` | `AttachOptions` with the same (`SenderSettleMode` `.unsettled`, `.settled`, `.mixed`; `ReceiverSettleMode` `.first`, `.second`), and `initialDeliveryCount`, `offeredCapabilities`, `desiredCapabilities` from the link options of the C ABI | present; `everySettleModeIsAccepted`, `theTerminusOfThisEndIsNotNamedTwice`, `aWholeTerminusAndTheOtherEnds`, `theAddressGoesInTheTerminusOfTheRole`, `theOptionsOfAnAttachReachTheWire` |
| `Source(address, durable=, expiry_policy=, timeout=, dynamic=, dynamic_node_properties=, distribution_mode=, filter=, default_outcome=, outcomes=, capabilities=)`, `Target(...)` | `Source`, `Target` with the same, as enumerations (`Durability` `.notDurable`, `.configuration`, `.unsettledState`; `ExpiryPolicy`; `DistributionMode` `.move`, `.copy`) | present; `TerminusTests`, `aDynamicSourceAsksThePeerForANodeAndReadsBackItsAddress` |
| `Message(body, text=, value=, **fields)` | `Message(_ body:, ...)`: `Body` (§2), the header fields `durable`, `priority`, `ttl`, `firstAcquirer`, `deliveryCount` (the header is sent only when one is set), the properties `messageID`, `correlationID` (`MessageID`: a string, an unsigned long, binary or a UUID), `userID`, `to`, `subject`, `replyTo`, `contentType`, `contentEncoding`, `groupID`, `groupSequence`, `replyToGroupID`, `absoluteExpiryTime`, `creationTime` (`Date`, milliseconds on the wire), `applicationProperties`, `messageAnnotations`, `deliveryAnnotations`, `footer` (`AMQPMap`s; string keys of the last three are symbols) | present; `MessageTests`, `everyFieldOfASendReachesTheWire` |
| the codec (`Symbol`, `Described`, `encode`, `decode`) | `AMQPValue.encoded(symbolKeys:)`, `AMQPValue.decode(_:)` (§6.1) | present; `CodecTests` (all ten) |

### 6.1 The codec

`Value.swift` is the codec of the values the library carries as encoded bytes and interprets none
of (annotations, the footer, application property values, terminus filters and node properties, a
default outcome, an amqp-value or amqp-sequence body), the port of Python's `_amqp_value` as one
enum with a case per AMQP type: `.null`, `.bool`, `.ubyte` .. `.ulong`, `.byte` .. `.long`,
`.float`, `.double`, `.decimal32` .. `.decimal128` (their octets), `.char`, `.timestamp` (a `Date`),
`.uuid`, `.binary`, `.string`, `.symbol`, `.list`, `.map` (an `AMQPMap`, entries in the order of
their encoding, keys of any value), `.described`. Literals build the common ones (a string literal
is `.string`, an integer `.long`, a float `.double`, an array `.list`, a dictionary `.map`).
Decoding gives each AMQP type as its case (a smalluint a `.uint`, a smalllong a `.long`, an array
a `.list`); `AMQPMap`'s subscript finds a `.symbol` key by a `.string` of its text and the other way
round, as a Python dict does. Octets that are not exactly one value are `.decode` naming why; a
value with no encoding, a string that is not UTF-8 and a symbol that is not ASCII are refused.

## 7. Deliberate differences from the Python package

| Python | Swift | Why |
| --- | --- | --- |
| two surfaces: `weida_amqp` (asyncio) and `weida_amqp.sync` (blocking) | one: every method that waits is `async throws`, and concurrency is tasks | Swift's concurrency is `async`; a blocking surface would block a thread of the cooperative pool ([mqtt-swift.md](mqtt-swift.md) §7). Python's sync suite is `WaitTests.swift` (the send from a task of its own, the receive deadline as a cancelled task). The GIL, Ctrl-C, Proactor and surface tests have no counterpart |
| `sync.Link.next_delivery(timeout=)` returns `None` when it elapses | no timeout argument anywhere: the caller cancels the waiting task, which throws `CancellationError`, never nil and never the end of the stream | Swift has one cancellation idiom, the task's; a timeout is not the end of a stream (Go's, the JVM's and BEAM's choice) |
| the caller's own wait giving up is `Timeout` | `CancellationError` | Swift's convention, what every `async` API throws |
| `Connection.close()` is the AMQP close | `shutdown(condition:description:)` is the AMQP close; `close()` releases the handle | the package's rule: every handle class's `close()` releases it now and never waits on a peer (as Go's `Shutdown` beside `Close`); `end` and `detach` keep the protocol's names |
| 51 exception classes | one `AMQPError` with `code` and `kind` (§3) | Swift's errors are values of one type per domain; the class name is the `Kind`'s `rawValue` |
| `ValueError` / `TypeError` of the package's own checks | `.invalidArgument` naming the argument; a value of the wrong type does not compile, so Python's `TypeError` tests have no counterpart | the package's convention ([mqtt-swift.md](mqtt-swift.md) §7) |
| names as strings: roles, settle modes, durabilities, expiry policies, distribution modes, TLS modes, outcomes, states | Swift enums whose `rawValue` is the specification's name, each with `named(_:)` that refuses another name with Python's text (`AMQPNamed`) | the compiler refuses a misspelling a string would carry to run time; `named` keeps Python's refusal for a name read from configuration (the JVM's `named`, Go's `Parse`). Python's `"none"` durability is `.notDurable`, since `.none` reads as `Optional.none` |
| `Message(body)` with `text=True` or `value=`; a `str` body refused without `text=True` | `Body` cases `.data`, `.value`, `.sequence`, `.empty` and the builders `.bytes`, `.text`, which choose the section; several data sections and amqp-sequence sections can be sent | the case chooses the section, so a string cannot be mistaken for bytes; every body form of the C ABI is reachable (Go's `Data` and `Sequence`) |
| `send(body, **fields)` and `send(Message)` | `send(_ message:)` only | nothing to give twice |
| `Delivery.body()`, `header()`, `properties()`, ... decoded once, each returning its section | `Delivery.sections()` decoded once, returning `Sections` with a property per section; `Body.joinedData` joins data sections (Python's `body()`) and `.data` keeps each | a struct names its fields; the same `Sections` on every call is Python's `d.body() is d.body()` (`aDeliveryIsAValueItsSectionsTheSameOnEveryAccess`) |
| read-back dicts (`remote()`, `header()`, `properties()`) | structs (`RemoteOpen`, `Header`, `Properties` with optionals for what was absent) | a struct names its fields |
| `Outcome` compares equal to its name | `Outcome.kind` is an `OutcomeKind`; `description` is the name; `Disposition` is the enum of the four a caller sends | Swift has no comparison across types |
| `unsettled()` returns `(id, tag, ours, theirs, settled_here)` tuples with outcome names | `[Pending]` with `Outcome`s and `settledThere` | the snapshot has six fields |
| `Symbol` is a `str`; a decoded `int` is any integer; `uuid` decodes to its 16 bytes, `timestamp` to milliseconds, `char` to a one-character `str` | `AMQPValue`, an enum with a case per AMQP type; each decodes to its case (`.uuid(UUID)`, `.timestamp(Date)`, `.char(Unicode.Scalar)`, `.uint`, ...) and encodes from it | Swift is typed: a value read and sent again keeps its AMQP type (Go's choice) |
| `ttl=`, `idle_time_out=` and every other duration in seconds (floats); `Source(timeout=)` whole seconds | `Duration` | Swift's durations |
| `idle_time_out=0` advertises none, `None` is the library's default | the same: `idleTimeOut` nil is the library's default, `.zero` none | an optional says both without a sign (where Go needs a negative value) |
| PLAIN refused with half its pair; two mechanisms refused | `SASL` an enum whose `.plain` holds both | the type cannot hold half, nor two; `test_plain_needs_both...` has no counterpart |
| `connect()` makes its context and keeps it as the connection's parent | `connect` makes a `Context` and releases the caller's reference after the connect: the connection keeps its reactor (R13), as Go's, the JVM's and BEAM's | nothing of the context is reachable from a connection |
| the container id `"weida-amqp-py"` | `"weida-amqp-swift"` | each package names itself (`"weida-amqp-go"` in Go) |
| `__repr__` | `description` (`CustomStringConvertible`) on the values and handles | Swift's string conversion |
| an exception survives `pickle`; `library_path()`, the loader rule | — | no counterpart: a Swift error is a value; the archive is linked statically (README §2 rule 4 of the plans: Swift has no loader) |

What the target adds over Python, each from the C ABI (the Go, JavaScript, JVM and BEAM packages'
additions): `Context.connect` with the caller's context, `ConnectOptions.validate` and
`Connection.options` (`ConnectionSettings`), `SessionOptions.settings`, `AttachOptions.validate`,
`sendPayload` and `sendPayloadNowait`, the link's and the session's events (`nextEvent`,
`events`), `remoteSource`, `remoteTarget`, the `refusal`, `failure` and `condition` of a connection
state, `Windows.seenRemoteBegin`, `maySend` and `wireNextIncomingID`, `Credit.deliveryLimit` and
`maySend`, `Pending.settledThere`, `initialDeliveryCount` and the link capabilities,
`Source.encoded`, `Source.decode`, `Target.encoded`, `Target.decode`, `Message.encoded`,
`Sections.decode` with the bare message, the `.data` and `.sequence` bodies, `Disposition.read`,
`unmappedChannelCondition`, the bounds, `Code.description`, and the `code` of a failure.

A file that imports Network as well as `WeidaAMQP` writes `WeidaAMQP.TLS`: Network's recent SDKs
have a `TLS` of their own (`TLSTests.swift` does so).

## 8. Test evidence

Every case of the Python suite has a Swift test, in the tier Python has it in, except the rows of
§7 that have no counterpart; the Go and BEAM suites' additions (the link events, the session's end,
every settling call and flow read off the wire, the termini, the refusal, the waits) are here too.
149 tests: 78 unit, 71 integration.

**Against fe2o3-amqp 0.18** (`InteropTests.swift`, 3 tests, all run on darwin-arm64 with the
example built): `aSendIsAcceptedByAFe2o3Receiver` (a foreign implementation's disposition as a
Swift outcome), `aDeliveryFromAFe2o3SenderIsSettledFromSwift` (credit granted from Swift, the
peer's message read with its sections, `accept` reaching it: the peer's own send returns only once
that outcome landed, so the assertion is the peer's), `aPipelinedSendIsSettledByTheSamePeer` (the
send and the wait for its outcome apart, from a task of its own). The `swift-darwin-arm64` job does
not build the example, so there these tests skip, naming the command that builds it, unless the
job's target directory holds one already: its runs with the tier forced to `ci` (manual runs
#907 and #918) found one and ran all three (B-400).

**Against the scripted peer** (`Script.swift`, frames written and read over WeidaTestSupport's
`Peer`, a Network.framework listener on a free loopback port, with an encoder and a reader of its
own, independent of the target's codec): the send, the rejection with its reason, the credit, the
sequence, the answering attach, the windows, a condition as its kind, a delivery as a value, the
link events, the session's end, the settling calls, drain, stop, replenish and flow on the wire,
detach, end and close with their conditions, the closed handles, a connect cancelled, the reads an
operation holds, a read cancelled under one (`LinkTests.swift`, 20); every field of a send on the
wire, a message sent twice, refused sends, send-nowait, the pending delivery, a payload sent as
octets, the settled mode, the sections a peer wrote, sequence sections, data, sequence and value
bodies on the wire, a payload that does not decode, the remote open, the options read back, the
begin's and the attach's options on the wire (`WireTests.swift`, 15); the dynamic source, the
anonymous relay, the offered capabilities, the refusal (`TerminiTests.swift`, 4); the waits
(`WaitTests.swift`, 8); SASL (`SASLTests.swift`, 4); TLS direct and layered (`TLSTests.swift`, 15,
the layered one over `Peer.start(tls:after:)`). Those values are read through out-pointers, in a
statement after the call that wrote them.

Not ported: the Python suite's wall-clock bounds (`test_next_delivery_takes_a_timeout_and_returns_none_when_it_elapses`
asserts the wait lasted 0.2 s; `AGENTS.md` forbids it, and
`aReceiveThatIsCancelledLosesNothingAndLeavesTheLinkUsable` keeps what it is about); the GIL,
Ctrl-C, Proactor, pickle, loader and surface tests (§7: no counterpart); the tests of a `TypeError`
for an argument of the wrong type, which does not compile; `test_a_message_is_immutable` and
`test_a_terminus_is_a_value` (a Swift struct is a value the caller owns; the library copies it when
the call that sends it is made).

## 9. Packaging

| Row | Verdict |
| --- | --- |
| The target links `libweida_full.a` through `CWeida`, as every target does; a program that imports `Weida`, `WeidaMQTT` and `WeidaAMQP` links the archive once | present; `WeidaCombination` imports them: `check.sh` checks it defines `weida_version` once and links no weida dynamic library, and runs it, printing `amqp <version>` beside `weida <version>` and `mqtt <version>` |
| One archive serves weida and amqp: `WeidaAMQP.version` is `Weida.version` | present; `theLibraryIsTheVersionWeidaReports`, the combination |
| The combination's amqp part needs no peer: a context, options validated and read back, a message encoded and decoded, an outcome made and read, a source's round trip, a refusal's record read through the same archive | present; `Sources/WeidaCombination/AMQPPart.swift` |
| One line in `Package.swift`'s `protocols` makes the product, the target, the test target and the combination's dependency; the CI job finds all of it with no edit | present; `.zeughaus-ci/swift-darwin-arm64.sh` unchanged |
| macOS 13 and up | present; the tests run on darwin-arm64 (the TLS suite from macOS 15, which imports PKCS#12 into memory; it and the interop suite are compiled for macOS only) |
| iOS 16 and up, devices and the simulator | present for building and linking: `check.sh ios` builds the scheme `Weida-Package` with the target and its tests for both; absent for running, as for every target |
| A published release | the package's, as for every target ([weida-swift.md](weida-swift.md) §5); no target has a release of its own |

## 10. What is not mapped

Each row is a C function with no Swift function of its own, and where its behaviour is reached.

| C ABI | Verdict |
| --- | --- |
| `weida_amqp_message_set_property_null`, `_boolean`, `_long`, `_ulong`, `_double`, `_string`, `_symbol`, `_binary`, `weida_amqp_message_property_kind`, `_property_boolean`, `_long`, `_ulong`, `_double`, `_string`, `_binary` | absent: `applicationProperties` goes through `weida_amqp_message_set_property_encoded` with the value encoded by the codec, which spells every simple type these setters do and more, and comes back through `_property_encoded` decoded by the same codec, the kind being the `AMQPValue` case (as Python, Go, JavaScript, the JVM and BEAM); `applicationPropertiesKeepTheirOrderAndTypes` |
| `weida_amqp_message_remove_property`, `_clear_header`, `_clear_properties_section`, `_clear_message_id`, `_clear_correlation_id`, `_clear_absolute_expiry_time`, `_clear_creation_time`, `_clear_group_sequence`, `_clear_body`, `_set_body_data`, `_set_body_value` | absent: they change a built message; a `Message` is built whole by the call that sends it, and a field left out is never set (Python has no counterpart either) |
| `weida_amqp_message_body_value_kind`, `_body_value_string` | absent: the decoded `Body.value` says both (a `.string`, a `.symbol`, ...); `aTextBodyIsAnAmqpValueString`, `aValueBodyIsAnyValue` |
| `weida_amqp_message_copy`, `weida_amqp_outcome_copy` | absent as API: messages and outcomes are Swift values; `Disposition.read()` uses `_outcome_copy` internally to read what it built |
| `weida_amqp_delivery_message` | absent: `Delivery.sections()` decodes the payload with `weida_amqp_message_decode`, the same decoder with the same bare-message place, so a `Delivery` holds no C handle; `theSectionsAPeerWroteAreRead`, `aMessageThatDoesNotDecodeIsADecodeFailureAndStaysSettleable` |
| `weida_amqp_condition_new` | absent: no C function takes a condition handle; the closing calls take the condition and description as strings, which `shutdown`, `end`, `detach`, `reject` and a rejected `Disposition` take |
| `weida_amqp_connection_options_set_container_id`, `weida_amqp_connection_options_set_sasl_none` | absent: `containerID` goes to `weida_amqp_connection_options_new`, which takes it, and no SASL layer is the default of new options; `theDefaultsAreTheLibrarys` |
| `weida_amqp_connection_options_clear_offered_capabilities`, `_clear_desired_capabilities`, the same of `weida_amqp_session_options` and `weida_amqp_link_options`, `weida_amqp_source_clear_outcomes`, `_clear_capabilities`, `weida_amqp_target_clear_capabilities` | absent: a list is given whole and added in order to a new value |
| `weida_amqp_link_options_set_name`, `_set_role` | absent: the name and the role go to `weida_amqp_link_options_sender` or `_receiver` from `attach`'s arguments; read back by `AttachOptions.validate`, `Link.name` and `Link.role`; `theLinkDefaultsAreValidForBothRoles` |
| `weida_amqp_source_at`, `weida_amqp_target_at` | absent: `attach`'s address, or `Source.address`, sets the address on a new terminus through `_set_address` |
| `weida_amqp_source_new_dynamic` | absent: `AttachOptions.dynamic` (or `Source(dynamic: true)`) builds the same source through `_set_dynamic`; the address the peer assigned is `Negotiated.sourceAddress` and `remoteSource()?.address`; `aDynamicSourceAsksThePeerForANodeAndReadsBackItsAddress` |
| `weida_amqp_target_anonymous` | absent: a sender attached with no address builds `weida_amqp_target_new`, which the header says is the same value; each message carries its `to`; `anAnonymousSenderSendsEachMessageToItsOwnTo` |
| `weida_amqp_remote_open_offers` | absent: `RemoteOpen.offers(_:)` answers from the copied `offeredCapabilities`, as the C function does from the handle; `theCapabilitiesThePeerOfferedAreReadBack` |
| `weida_amqp_poll`, `WEIDA_AMQP_POLLIN` | absent: Dispatch watches every descriptor; nothing waits in C |
| `WEIDA_AMQP_SETTLEMENT_*` | absent: no function returns one (../c/amqp.md, "Constants") |

## 11. Sources

`Package.swift`; `crates/swift/weida/Sources/WeidaAMQP/` (§1.1);
`crates/swift/weida/Tests/WeidaAMQPTests/`; `crates/swift/weida/Tests/WeidaTestSupport/`;
`crates/swift/weida/Sources/WeidaCore/` (its `README.md`: the target contract);
`crates/swift/weida/Sources/WeidaCombination/AMQPPart.swift`;
`crates/weida-full-c/include/weida_amqp.h`; `crates/swift/weida/check.sh`, `develop.sh`;
[amqp-c.md](amqp-c.md), [../c/amqp.md](../c/amqp.md), [amqp-py.md](amqp-py.md),
[amqp-go.md](amqp-go.md), [amqp-js.md](amqp-js.md), [amqp-jvm.md](amqp-jvm.md),
[amqp-beam.md](amqp-beam.md), [mqtt-swift.md](mqtt-swift.md), [weida-swift.md](weida-swift.md),
[amqp.md](amqp.md).
