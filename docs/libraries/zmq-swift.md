# ZeroMQ for Swift (`WeidaZMQ`, against the C ABI `libweida_zmq` and the Python package `weida_zmq`) — feature parity

## 1. What a row means

The product and module `WeidaZMQ` of the Swift package at the repository root (`Package.swift`, its
sources in `crates/swift/weida/Sources/WeidaZMQ/`) is Swift over `weida_zmq.h`, calling the
functions of `libweida_zmq` in `libweida_full.a` through the C module `CWeida`, the XCFramework every
target of the package links ([weida-swift.md](weida-swift.md) §5): the ZeroMQ (ZMTP 3.1) library of
`crates/zmq/weida-zmq` for Swift, over its C ABI ([zmq-c.md](zmq-c.md), [../c/zmq.md](../c/zmq.md)),
with no libzmq in it. It has two references, and every row is read against both:

- the **C ABI**: every function of `weida_zmq.h` is mapped here or has a row in §10 saying why not;
- the **Python package** `weida_zmq` ([zmq-py.md](zmq-py.md)), which is the API reference: its
  classes, methods and options are here in Swift's idiom (`async throws` on every method that may
  wait, cancellation of the waiting task as its timeout, final classes with `close()` and release
  with the last reference, one `ZMQError` with a `Kind` per Python exception class, an
  `AsyncSequence` of a monitor's events), and every deliberate difference is a row of §7.

The protocol-level parity against libzmq itself is [zmq.md](zmq.md), and what a caller who knows
pyzmq gets is [zmq-py.md](zmq-py.md) §2 to §7; neither is repeated. The JavaScript, JVM, BEAM and Go
packages ([zmq-js.md](zmq-js.md), [zmq-jvm.md](zmq-jvm.md), [zmq-beam.md](zmq-beam.md),
[zmq-go.md](zmq-go.md)) took the same decisions in other idioms, and this document says where Swift
follows them; Go's is the closest in shape. Verdicts are **present** (with the test), **refused**
(with the reason) or **absent** (with the reason); there is no "partial".

The infrastructure the target shares with `Weida` and the other protocol targets (handles, waits on
`DispatchSource` read sources, accesses on a handle an op holds, the record of a failure, values
crossing into C) is the target `WeidaCore`; its `README.md` is the target contract and
[weida-swift.md](weida-swift.md) §2 to §4 describe it. It holds here unless a row below says
otherwise. The layout, conventions and test style are the reference target's,
[mqtt-swift.md](mqtt-swift.md).

The tests are the test target `WeidaZMQTests` (`crates/swift/weida/Tests/WeidaZMQTests/`), in
swift-testing: 36 in the unit tier (`UnitTests.swift`: kinds and errors, the three identities, the
option table, the shapes of the 21 classes, the values; a context and sockets are made and plain
calls the library answers at once are made on them, but no socket binds, connects or waits) and 69
in the integration tier, the suites enabled by `WEIDA_INTEGRATION=1` (`MessageTests.swift`,
`SocketTests.swift`, `WaitTests.swift`, `SplitTests.swift`, `MonitorTests.swift`,
`SecurityTests.swift` between sockets of this target over `inproc://`, `tcp://` and `ipc://`;
`InteropTests.swift` against libzmq, compiled for macOS only; `HeaderTests.swift`, which reads the
header), 105 tests in 176 runs; and `RoundTripCost.swift`, a measurement that runs only when asked
for (§8.1). No test has a time limit and none asserts a wall-clock bound (`AGENTS.md`); the CI
job's budget is the hang guard,
and a parked call is found by the count of waits suspended on its handle (`Handle.waiting`) or by a
plain call that finds its socket held, never by a pause. A test keeps the sockets it uses referenced
until it is done with them (a `defer` that closes them): Swift releases an object after its last use,
and a released socket takes its unsent messages with it.

**Which peer for the interop.** libzmq through **pyzmq 27.3.0 over libzmq 4.3.5 with CURVE**, the
peer of the Python, JavaScript, JVM and Go packages' interop suites, run as a subprocess: the
JavaScript package's `crates/js/weida-zmq/test/integration/pyzmq_peer.py` (one JSON request per line,
frames as hex; the Go package copied it, this target runs it where it is), under `uv run --offline
--no-project --with pyzmq python`, or the command `WEIDA_ZMQ_PYTHON` names. `--offline` keeps the
suite off the network: pyzmq comes from uv's cache, which `uv run --no-project --with pyzmq python -c
'import zmq'` fills. Where no Python imports zmq (the CI's Linux images, plan README §7 B-400), the
suite is skipped naming that command; the CURVE tests also skip for a libzmq without CURVE. The
`swift-darwin-arm64` job runs on atik's host, whose uv cache holds pyzmq, so the CI runs the interop
suite on its `ci` tier.

### 1.1 How the target is built

| File | What it holds |
| --- | --- |
| `Library.swift` | the module documentation, `Lib` (the library as WeidaCore sees it, with zmq's `notYet`), `Handle`, `check`, `pending`, `version`, the constants |
| `Errors.swift` | `ZMQError` with its `Code` (23 codes) and `Kind` (24 kinds), the table of the kinds |
| `Values.swift` | `Multipart`, `Sent`, `Published`, `Discarded`, `ProxyStatistics`, `ProxyControl`, `SocketType`, `MonitorEvents`, `MonitorEvent` |
| `Identity.swift` | `CurveKey`, `curveKeypair()`, `RoutingID`, `ZapUserID`, `Credentials`, `Peer`, `RoutingKey` |
| `Options.swift` | the option table (`ZMQOption`, `Scope`, `Refusal`), `OptionValue`, `SocketOptions`, `ContextOptions`, `SubscriptionForm` |
| `ZAP.swift` | `ZapStatus`, `ZapRequest`, `ZapReply` |
| `Context.swift`, `Sockets.swift`, `Monitor.swift`, `Devices.swift` | the handle classes: `Context`; `Socket`, the eleven socket types, `Half` and the ten halves, the families of methods; `Monitor`; `proxy`, `proxySteerable` |
| `Port.swift`, `Tables.swift` | what a socket is inside: `ZMQPort` (one handle, its state, the C functions of its type) and the per-type tables of C functions (`Kind`) |

The eleven socket types and the ten halves share their shapes (an endpoint surface, a receive, three
kinds of send, subscriptions, a split, a device end), which the C ABI writes once per type. In Swift a
C struct pointer is an `OpaquePointer` whatever its type, so each type's functions are values of one
Swift function type, kept in its `Kind` (`Tables.swift`), and each shape is written once: a public
protocol per family of methods, constrained to the public base class `ZMQPort`, with the methods in
its extension (`Receiving`, `Transmitting`, `Reporting`, `ReportingNow`, `Publishing`,
`Subscribing`, `SubscriptionListing`, `AudienceCounting`, `Forwarding`, `Routing`, `DeviceEnd`). The
endpoint surface is the base class `Socket`'s, and a half's base class is `Half`. A class conforms to
the families its pattern has, so zmq_socket(3)'s table is the compiler's: a `PubSocket` has no
`recv`, a `PullSocket` no `send`, a half no `bind`, `proxy` takes no REQ. It is the Swift counterpart
of Go's embedded families over one `port` and the JavaScript addon's one macro per shape.

Every fallible C function is called with `timeout_ms = 0` in a synchronous Swift function that reads
the thread's record of a failure right after the call (`ZMQError(status:)`), before anything can
suspend and move the task to another thread. "Not yet" is `-WEIDA_ZMQ_EAGAIN` **with no errno name**
in the record (zmq's `Lib.notYet`, WeidaCore's README "Waiting"): the library's own EAGAIN is the
failure it is (§3). What a call hands out and the target only reads (a message, an endpoint, a peer
list, an event, routing keys, a byte list, a ZAP request or reply, the counters of a publish, a
disconnect or a device) is copied into Swift values in the call that made it and dropped. Each value
read through an out-pointer is read in a statement after the call that wrote it (gcc on x86-64 reads
an argument list in an order of its own, [mqtt-js.md](mqtt-js.md) §8; Swift evaluates left to right,
and the target keeps the rule all the same).

## 2. Functions

| C ABI | Swift (`WeidaZMQ`) | Python | Verdict |
| --- | --- | --- | --- |
| `weida_zmq_context_config` (`_new`, `_set_max_sockets`, `_set_worker_threads`, `_set_close_budget_ms`, `_drop`), `weida_zmq_context_owned`, `_drop` and the getters (`_max_sockets`, `_worker_threads`, `_close_budget_ms`, `_socket_count`, `_is_terminated`) | `Context(options:maxSockets:workerThreads:closeBudget:)` (each nil for the default; the arguments over the options; a negative number or duration `EINVAL`), `Context.owned(...)`, `Context.sharing(_:options:maxSockets:closeBudget:)` (a context of its own with the other's worker threads), `Context.current()` (always `EMTHREAD`), `maxSockets`, `workerThreads`, `closeBudget: Duration`, `socketCount`, `isTerminated` (`get throws`), `close()` | `Context(options=, max_sockets=, worker_threads=, close_budget=)`, `owned`, `sharing`, `current`, the properties | present; `currentAndSharingAreTheConstructorsTheABIHas`, `aRefusedValueIsRefusedWhereItIsConfigured`, `theSocketCeilingIsTheContexts`, `theContextOptionsAndTheArgumentsAgree`, `theContextsAreTheConstructorsTheABIHas`, `theCloseBudgetIsFiniteByDefault` |
| `weida_zmq_context_clone`, `_shutdown` and its op | `shutdown() async throws -> Int`: the sockets still open when the close budget ran out; on a clone of the handle, which the call consumes, so it may run again and the context stays readable; a socket made afterwards is `ETERM` | `await Context.shutdown()` | present; `aContextMayShutDownAgainAndStaysReadable`, `reqRepRoundTripOverEveryTransport` |
| the eleven `weida_zmq_<t>_socket` types: `_new`, `_bind` (op), `_connect`, `_unbind`, `_disconnect`, `_last_endpoint`, `_peer_count`, `_connections`, `_socket_type`, `_monitor`, `_close`, `_drop` | `ReqSocket`, `RepSocket`, `DealerSocket`, `RouterSocket`, `PubSocket`, `SubSocket`, `XPubSocket`, `XSubSocket`, `PushSocket`, `PullSocket`, `PairSocket`: `init(_ context:, options:) throws`; `bind(_:) async throws -> String` (`tcp://127.0.0.1:0` comes back with the port), `connect(_:)`, `unbind(_:)`, `disconnect(_:) -> Discarded`, `lastEndpoint() -> String?`, `peerCount() -> Int`, `peers() -> [Peer]`, `monitor(_ events: MonitorEvents = .all) -> Monitor` (each `async throws`), `socketType: SocketType` (read from `_socket_type` once, when the socket is made), `close()` (§4) | the same classes and methods | present; `everySocketTypeBindsConnectsAndDisconnects` (11 runs), `aBoundTcpEndpointReportsThePortTheKernelChose`, `anIpcEndpointIsAPathThatExists`, `everySocketTypeSaysWhatItIs`, `aSocketTypeHasWhatItsPatternHas` (21 runs) |
| `_fd`, `_recv` of the nine receiving types and the five receiving halves | `Receiving`: `recv() async throws -> Multipart`, `recvNowait() throws -> Multipart`, `messages` (an `AsyncThrowingStream` over `recv()`) | `recv(timeout=)`, `recv_nowait()` | present; `MessageTests.swift` (all), `WaitTests.swift` |
| `_send` (op) and `_try_send` of REQ, DEALER, PUSH, PAIR and the sending halves of DEALER and PAIR | `Transmitting`: `send(_:) async throws`, `sendNowait(_:) throws` | `send(message, timeout=)`, `send_nowait` | present; `reqRep`, `pushPull`, `theNowaitCallsAreZmqDontwait`, `aCancelledSendThatHasNoRoomLeavesTheMessageTheCallers`, `aSendThatWaitedSndtimeoIsTheLibrarysEagain` |
| `_send` (op, its wait writing `WEIDA_ZMQ_SENT_*`) of REP, ROUTER, ROUTER's sending half; `_try_send` of the last two | `Reporting`: `send(_:) async throws -> Sent` (`.queued`, `.dropped`); `ReportingNow`: `sendNowait(_:) throws -> Sent` on ROUTER and its half (not on REP: its reply never waits for room) | the same | present; `reqRep`, `dealerRouterCarryTheRoutingID`, `aRouterSplitsIntoHalvesThatKnowItsPeers` |
| `_publish` of PUB, XPUB, XPUB's publishing half; `_send` of XSUB and its sending half (`weida_zmq_published`) | `Publishing`: `send(_:) async throws -> Published` (`delivered`, `dropped`, `unmatched`), `sendNowait(_:) throws -> Published` | the same | present; `pubSubWithPrefixMatching`, `xpubXsubCarryTheSubscriptionItself` |
| `_subscribe`, `_unsubscribe` of SUB, XPUB, XSUB, XPUB's receiving and XSUB's sending half | `Subscribing`: `subscribe(_ prefix: Data)`, `unsubscribe(_:)` (`async throws`) | the same | present; `pubSubWithPrefixMatching`, `aParkedReceiveDoesNotStopConnectOrSubscribeOnTheSameSocket`, `aSubscriptionSetAsAnOptionIsAppliedAtConstruction` |
| `_split` of DEALER, ROUTER, PAIR, XPUB, XSUB (**consumes**, R6) and the ten halves (`_drop` each) | `split() async throws` → `(send: DealerSend, recv: DealerRecv)`, `(send: RouterSend, recv: RouterRecv)`, `(send: PairSend, recv: PairRecv)`, `(publish: XPubPublish, recv: XPubRecv)`, `(send: XSubSend, recv: XSubRecv)`; `Half.close()`. The socket is retired at once (every later call `ENOTSOCK` naming the split, a second `split` too), the ops in flight on it end first, each with its result (waited for in Swift, §4: the library lets go of the socket before a send's own wait has its result, and consuming the handle would end that wait), then the C split runs; a task cancelled before that leaves the socket as it was | `await split()` → `(send, recv)` | present; `SplitTests.swift` (all ten) |
| `_as_device`, `weida_zmq_device_drop`, `weida_zmq_proxy`, `_proxy_steerable`, the proxy op, `weida_zmq_steer_command` | `proxy(_ frontend:, _ backend:, capture:) async throws -> ProxyStatistics`, `proxySteerable(_:_:control:capture:)`; the ends are `any DeviceEnd`, which REQ, REP and the halves are not; cancelling the task ends the device and gives the sockets back; `ProxyControl.pause`, `.resume`, `.terminate`, `.statistics` (one-frame `Multipart`s of libzmq's words) | `proxy`, `proxy_steerable`, `CONTROL_*` | present; `anXSubXPubProxyWithACaptureSocket`, `aSteerableProxyPausesResumesReportsAndTerminates`, `aStreamerDeviceForwardsAndAPlainCallWaitsForIt`, `closingAnyEndOfADeviceEndsItWithEnotsock` (3 runs), `oneSocketIsNotTwoEndsOfADevice`, `theControlWordsAreLibzmqs` |
| `weida_zmq_proxy_statistics_decode` | `ProxyStatistics(decoding:)` | — | present, an addition (the JavaScript package's); `aSteerableProxyPausesResumesReportsAndTerminates`, `whatIsNoStatisticsReplyOrMonitorEventIsRefused` |
| `weida_zmq_monitor`: `_fd`, `_recv`, `_resubscribe`, `_serve_pair` and its op, `_drop`; `weida_zmq_monitor_event` (`_id`, `_endpoint`, `_reason`, `_value`, `_drop`) | `Monitor`, an `AsyncSequence` of `MonitorEvent` (`for try await event in monitor`, ending once its socket is gone); `recv() async throws -> MonitorEvent?` (nil at the end), `recvNowait() throws -> MonitorEvent?`, `resubscribe() throws -> Monitor`, `servePair(_ pair: PairSocket) async throws`, `close()`; `MonitorEvent` (`id: MonitorEvents`, `endpoint`, `reason`, `value`, `name`) | `Monitor`: `async for`, `recv`, `recv_nowait`, `serve_pair` | present; `theMonitorIsAnAsyncSequenceOfTypedEvents`, `theSequenceEndsWhenItsSocketIsGone`, `theSameEventsArriveOverTheInprocPairForm`; `resubscribe` is an addition, `aSecondReceiverOfTheSameStreamSeesWhatFollows` |
| `weida_zmq_monitor_event_decode` | `MonitorEvent(decoding:)` (libzmq's two-frame form) | — | present, an addition; `theSameEventsArriveOverTheInprocPairForm`, `whatIsNoStatisticsReplyOrMonitorEventIsRefused` |
| `weida_zmq_message`: `_new`, `_single`, `_add_frame`, `_len`, `_frame_data`, `_drop` | `Multipart`: a `RandomAccessCollection` of `Data` frames, `frames`, `==` with `[Data]`, `description`; `Multipart(_ first:, _ rest...)`, `Multipart(_ frames:) throws` (`EINVAL` for none); built for the one call that sends it (`_single` for one frame), a received one copied out | `Multipart` | present; `aMessageCrossesACHandleWhole`, `aMessageOfNoFramesDoesNotExist`, `aMultipartIsASequenceOfFrames` |
| `weida_zmq_endpoint_text`, `_drop` | the string `bind` and `lastEndpoint` return, a peer's `endpoint` | the same | present |
| `weida_zmq_peers` (`_len`, `_at`, `_drop`), `weida_zmq_peer` (`_id`, `_connected`, `_attempts`, `_announced`, `_endpoint`, `_identity`, `_user_id`, `_credentials`, `_drop`) | `Peer` (`id`, `connected`, `announced`, `attempts`, `endpoint: String?`, `routingID: RoutingID?`, `userID: ZapUserID?`, `credentials: Credentials?`); `Credentials` (`uid`, `gid`, `pid: Int64?`, nil where the kernel gives none, macOS) | `Peer` (`credentials` a tuple) | present; `aPeerSnapshotSaysWhatTheHandshakeAndTheKernelSay`, `aSwiftZapHandlerAnswers200AndTheMessageFlows` |
| `weida_zmq_router_socket_peers` (and the halves'), `weida_zmq_routing_keys` (`_len`, `_at`, `_drop`), `weida_zmq_routing_key_data`, `_is_generated`, `_drop`, `_announced` | `Routing`: `routingKeys() async throws -> [RoutingKey]` on ROUTER and its halves (`key`, `isGenerated`); `RoutingID(_:)` checks an id with `_announced` | — | present, an addition; `dealerRouterCarryTheRoutingID`, `aRoutingIDSetAsAnOptionIsWhatThePeerAnnounces`, `aRouterSplitsIntoHalvesThatKnowItsPeers`, `theThreeIdentitiesConvertToNothingElse` |
| `_subscriptions` of SUB, XSUB and XSUB's sending half, `weida_zmq_byte_list` (`_len`, `_at`, `_drop`) | `SubscriptionListing`: `subscriptions() async throws -> [Data]` | — | present, an addition; `pubSubWithPrefixMatching`, `aSubscriptionSetAsAnOptionIsAppliedAtConstruction`, `anXSubSendsItsSubscriptionsFromItsSendingHalf` |
| `_subscriber_count`, `_anybody_wants` of PUB, XPUB, XPUB's publishing half | `AudienceCounting`: `subscriberCount() -> Int`, `anybodyWants(_ topic: Data) -> Bool` (`async throws`) | — | present, additions; `pubSubWithPrefixMatching`, `anXPubPublishesWhileSubscriptionsArrive` |
| `weida_zmq_pair_socket_has_peer`, `weida_zmq_req_socket_awaiting_reply`, `weida_zmq_rep_socket_owes_reply` | `PairSocket.hasPeer()`, `ReqSocket.awaitingReply()`, `RepSocket.owesReply()` (`async throws -> Bool`) | — | present, additions; `pair`, `theReqStateMachineReportsEfsm` |
| `_recv_forwarded`, `_refuse` of XPUB and its receiving half | `Forwarding`: `recvForwarded() async throws -> Multipart`, `refuse(_ reason:) async throws` | — | present, additions; installed, used by no test of this target (they are a forwarding device's), as in the JavaScript, JVM and Go packages |
| `weida_zmq_curve_keypair`, `_public_key_parse`, `_public_key_to_z85`, `_secret_key_public_key` | `curveKeypair() throws -> (public: CurveKey, secret: CurveKey)`; `CurveKey` (`init(_ data:)` of 32 octets or 40 characters of Z85, `init(z85:)`, `bytes`, `z85`, `publicKey()`, `==` in constant time, `Hashable`; its description, debug description and mirror show `CurveKey(redacted)`) | `curve_keypair()`, `CurveKey` | present; `IdentityTests` (all four), `curveAuthenticatesBothEndsAndZapSeesTheClientsKey`, `curveWithThisModuleAsTheServer`, `curveWithLibzmqAsTheServer` |
| — | `RoutingID` (1 to 255 octets, the first not zero; checked by the library), `ZapUserID` (`text`, `==` with a `String`) | the same | present; `theThreeIdentitiesConvertToNothingElse`, `aRoutingIDSetAsAnOptionIsWhatThePeerAnnounces` |
| `weida_zmq_zap_endpoint` | `zapEndpoint` | `ZAP_ENDPOINT` | present; `SecurityTests.swift` (every handler) |
| `weida_zmq_zap_request_*` (`_decode`, `_request_id`, `_domain`, `_address`, `_identity`, `_mechanism`, `_credential_count`, `_credential`, `_plain_credentials`, `_local_principal`, `_drop`), `weida_zmq_zap_reply_*` (`_allowed`, `_refused`, `_encode`, `_decode`, `_request_id`, `_status`, `_text`, `_user_id`, `_metadata`, `_drop`), `weida_zmq_zap_status_code` | `ZapRequest(decoding:)` (`requestID`, `domain`, `address`, `identity`, `mechanism`, `credentials`, `plain: (username:, password:)?`, `localPrincipal: Credentials?`); `ZapReply.allowed(requestID:userID:metadata:)`, `ZapReply.refused(requestID:status:text:)` → the frames; `ZapReply(decoding:)` (`requestID`, `status`, `text`, `userID`, `metadata`, `allowed`); `ZapStatus` (a struct of four statics; `description` the three octets) | — (a handler reads and writes the frames) | present, an addition (the JavaScript package's); `SecurityTests.swift`, `zapRepliesReadBackAsTheyWereWritten` |
| `weida_zmq_socket_options` (`_new`, `_set`, `_set_bytes` by libzmq's name, `_validate`, `_drop`) and the option table (`weida_zmq_option_count`, `_name`, `_scope`, `_honoured`, `_binding`, `_refusal_kind`, `_refusal`, `_honoured_binding`) | `SocketOptions` (a value: `set(_ name:, _ value: OptionValue) throws`, `validate()`, §6), `ContextOptions`, `ZMQOption.all` (98 rows), `ZMQOption.named(_:)`, `ZMQOption.honouredBinding(_:)` | `SocketOptions`, `ContextOptions`, `OPTIONS`, `option()` | present; `OptionTests` (all nine), `anHonouredRowChangesWhatTheSocketDoes`, `aSubscriptionSetAsAnOptionIsAppliedAtConstruction` |
| the typed setters of the nine fields libzmq does not have (`_set_max_message_frames`, `_max_subscriptions`, `_max_subscription_bytes`, `_max_peers`, `_max_resolved_addresses`, `_outgoing_max_bytes`, `_incoming_max_bytes`, `_subscription_form`, `_router_bind_identity_to_user`) | `SocketOptions.set` by the field's name: `"max_peers"`, ...; `"subscription_form"` a `.subscriptionForm`, `"router_bind_identity_to_user"` a flag | — | present, an addition (the JavaScript, JVM and Go packages'); `aValueTheOptionCannotTakeIsRefusedWhereItIsGiven` |
| `weida_zmq_version`, `weida_zmq_strerror` | `WeidaZMQ.version`, `ZMQError.Code.description` | `version()` | present; `theLibraryIsTheVersionWeidaReports`, `everyCodeIsTheHeadersWithItsKindAndDescription`, the combination |
| `weida_zmq_last_error_errno`, `_message` | not called by a caller: `ZMQError(status:)` reads them right after the failing call, into `errno` and `message` | read by `_errors.error` | present by construction; `aFailureCarriesItsErrnoAndItsCause` |
| the constants (R7) | `defaultCloseBudget` (a `Duration`), `defaultMaxMessageSize`, `defaultMaxSockets`, `monitorCapacity`, `zapEndpoint`, `ProxyControl`; the enumerations as Swift types written with the header's names, so one the library removes fails the build (`SocketType`, `MonitorEvents`, `Sent`, `Scope`, `Refusal`, `SubscriptionForm`, `ZapStatus`, `ZMQError.Code`) | the named ones | present; `HeaderTests` holds the codes, events and socket types to the header |
| the `_fd` functions, `weida_zmq_poll` | not exposed: a waiting task suspends on a `DispatchSource` read source over a duplicate of the handle's or op's descriptor (§4) | `fileno()` on each receiving socket and half | refused: a task waits by suspending, not on a descriptor |
| the ops (`*_op`) | not exposed: a method starts its op, waits, and drops it with `defer` | `Op`, internal | refused: an op is the C caller's way to wait |

Every handle class (`Context`, the sockets, the halves, `Monitor`) has `close()`; a second `close()`
does nothing, and one never closed is released when its last reference goes (WeidaCore's `Handle`).
A socket's `close()` is `zmq_close` and releases the handle (§4); a half's, `Monitor`'s and
`Context`'s release the handle, after which a call is `.closed` without calling C and a wait on it
ends with `.closed`. Present; `aClosedObjectIsRefusedWithoutCallingTheLibrary`, `aClosedHalfIsClosed`.

## 3. Errors

A failure is a `ZMQError`, one `Error` type:

- `code`: the library's positive code as a `ZMQError.Code` (`.fsm` .. `.io`, then the ABI's
  `.again`, `.intr`, `.inval`, `.closed`, `.panic`), a struct of static members as Foundation's
  `URLError.Code` is, so a code of a newer library is a value too; its `description` is
  `weida_zmq_strerror`;
- `kind`: what failed, **the name of the Python package's exception class for it** as a
  `ZMQError.Kind`, whose `rawValue` is the class name: libzmq's errno name for each of the library's
  18 codes and its would-block (`.EAGAIN`, `.EFSM`, ..., `.EIO`, spelled as Foundation's
  `POSIXErrorCode` spells errno names; `WEIDA_ZMQ_EINVALID_VALUE` is `.EINVAL` and
  `WEIDA_ZMQ_EINTERRUPTED` is `.EINTR`), `.invalidArgument`, `.interrupted`, `.closed` and `.panic`
  for the C ABI's own four, `.zmqError` for a code this target does not know;
- `errno`: libzmq's errno name the record carries (`weida_zmq_last_error_errno`), nil for a failure
  of the ABI's own;
- `message`: the library's text without its leading errno name (Python's `cause`), the code's
  description when it has none.

Python's `except weida_zmq.EFSM` is `catch let failure as ZMQError where failure.kind == .EFSM`, its
`except weida_zmq.ZmqError` is `catch let failure as ZMQError`. The kinds are Python's
`_errors.class_of`, one table in `Errors.swift` (`ZMQError.kinds`) written with the header's codes,
and `everyCodeOfTheHeaderIsTheKindOfItsName` reads the header and holds every code to the kind of its
name, so one the library adds fails the integration tier: Python's check at import. Present;
`ErrorTests` (all eight), `HeaderTests`.

**The two EAGAINs.** The C library gives "not ready yet" and its own would-block one code and tells
them apart by the record's errno ([../c/zmq.md](../c/zmq.md), "Names that read like an ABI code").
zmq's `Lib.notYet` is `-WEIDA_ZMQ_EAGAIN` with no errno name, so WeidaCore's waits and accesses retry
only that one, and the library's own EAGAIN (an expired `ZMQ_SNDTIMEO` or `ZMQ_RCVTIMEO`, a
`ZMQ_DONTWAIT` send that found no room, a monitor that dropped events) is a `ZMQError` with `kind`
`.EAGAIN` and `errno` `"EAGAIN"`, thrown at once. A nowait call that found the socket held by an op
is `.EAGAIN` with `errno` nil. A caller's own wait giving up is not a `ZMQError`: the waiting task's
cancellation ends it with `CancellationError`, Swift's convention. Present;
`theLibrarysEagainIsToldFromTheCallersOwnWait`, `aSendThatWaitedSndtimeoIsTheLibrarysEagain`,
`anHonouredRowChangesWhatTheSocketDoes`, `aPlainCallWaitsForTheSendThatHoldsTheSocket`.

A value the library's rules refuse that the target finds before calling C (a message of no frames, an
option value of the wrong kind, a negative count or duration, a context option on a socket) is the
library's `EINVAL` (`kind` `.EINVAL`, `errno` `"EINVAL"`, Python's `EINVAL`) with a message naming
the argument; a string with a NUL in it is the ABI's `.invalidArgument` naming it (WeidaCore's
`withCString`), where C would see it cut short. Present; `aStringWithANulIsRefusedNotTruncated`,
`aMessageOfNoFramesDoesNotExist`, `aValueTheOptionCannotTakeIsRefusedWhereItIsGiven`,
`aNegativeDurationIsRefusedNamingIt`.

## 4. Waiting

| Behaviour | Verdict |
| --- | --- |
| No task blocks in C: every C call passes `timeout_ms = 0`, and a call that would block suspends its task on a one-shot `DispatchSource` read source over a duplicate of the handle's or op's descriptor (WeidaCore's `Library.wait`, `Handle.take`, `Handle.access`; [weida-swift.md](weida-swift.md) §4) | present by construction; every integration test past its first "not yet" |
| Every method that may wait is `async throws`; cancelling its task ends it after one last attempt, which returns what it yields and throws `CancellationError` otherwise, and the op is dropped: a receive leaves the message queued for the next one, a send not yet queued is withdrawn, a device ends and gives its sockets back, `servePair` gives the PAIR back. A timeout is the caller's (a task it cancels) | present; `aReceiveWhoseTaskIsCancelledLeavesTheSocketUsable`, `aMessageArrivingAsTheTaskIsCancelledIsReturnedOrLeftForTheNext`, `aCancelledSendThatHasNoRoomLeavesTheMessageTheCallers`, `anXSubXPubProxyWithACaptureSocket`, `theSameEventsArriveOverTheInprocPairForm`, `aCancelledTaskTriesOnceAndDoesNotWait` |
| A receive whose task is cancelled loses nothing: the take stays in flight in the library's handle, and a message taken in the last attempt is the receive's result; two receives parked on one socket share it | present; `aReceiveThatTimesOutLosesNothing`, `aCancelledReceiveDoesNotSwallowTheMessageItDidNotTake`, `twoReceivesParkedOnOneSocketShareIt`, `lazyPirateGetsTheReplyToItsOwnRequest`, `lazyPirateAbandonsRatherThanHanging` |
| **The per-socket timeouts stay** (rule 2): `ZMQ_SNDTIMEO` and `ZMQ_RCVTIMEO` are options, enforced by the library; their expiry is the library's EAGAIN (`errno` `"EAGAIN"`, §3), told from the caller's own cancellation | present; `anHonouredRowChangesWhatTheSocketDoes`, `aSendThatWaitedSndtimeoIsTheLibrarysEagain`, `theLibrarysEagainIsToldFromTheCallersOwnWait` |
| **A send is not starved by a receive parked on the same socket.** A receive is a try at timeout 0 and a suspension on the readiness descriptor, never a held wait; a send (or a connect, a subscribe) from another task takes the library's ticket and goes first ([../c/zmq.md](../c/zmq.md), "Sockets and threads"), as the Python wave resolved it ([zmq-py.md](zmq-py.md) §9.6): `split` is for a send and a receive **in flight at once**, not for a send to get through | present; `aSendIsNotHeldUpByAReceiveParkedOnTheSameSocket` (five rounds), `aParkedReceiveDoesNotStopConnectOrSubscribeOnTheSameSocket`, `aReceiveLoopAndASendLoopRunAtOnce`, `aDealerSendsWhileItsReceiveIsParked` |
| **A plain call on a held socket waits for the op that holds it.** An op in flight (a send waiting for room, a bind, a device, `servePair`) holds its socket, and a plain call meanwhile answers `-WEIDA_ZMQ_EAGAIN` with no errno name; the C ABI signals nothing when the socket is released (B-402). Every op this target starts on a socket is counted on its handle from its start to its result (`Handle.startOp`, which counts it in the same hold of the handle's lock as the start; a device and `servePair` mark every socket they hold with `Handle.opStarted`), and a plain call that finds the socket held waits for that count to fall and calls again (`Handle.access`), without polling; one it cannot see is retried after 1 to 10 ms, as the JVM, BEAM and Go packages do. A split waits for the count to fall before its first attempt (`Handle.accessIdle`). The `Nowait` calls do not wait: they answer `.EAGAIN` | present; `aPlainCallWaitsForTheSendThatHoldsTheSocket`, `aStreamerDeviceForwardsAndAPlainCallWaitsForIt`, `aSplitWaitsForASendInFlightToEnd`, `aSplitRightAfterTheLibraryLetGoWaitsForTheSendsResult` |
| **`close()` is `zmq_close`**: it ends a receive, a send or a device waiting on the socket with `ENOTSOCK` (the library's `_close` takes no lock and raises the take's descriptor), every later call on it is `ENOTSOCK`, as libzmq answers, and the handle, the socket's slot under `ZMQ_MAX_SOCKETS`, is released; `close()` itself does not wait. A device ends whichever of its ends (frontend, backend, capture) is closed | present; `closeEndsAReceiveParkedOnTheSocketWithEnotsock`, `closeEndsASendThatHasNoRoomWithEnotsock`, `closingAnyEndOfADeviceEndsItWithEnotsock` (three runs), `aClosedObjectIsRefusedWithoutCallingTheLibrary` |
| A steerable proxy obeys its control socket in order: PAUSE holds what arrives, STATISTICS is answered while paused (the test awaits that reply before sending the message the pause must hold: a command and a message on another socket have no order between them, which made the Python and JavaScript tests race), RESUME releases it, TERMINATE ends the device with its counters | present; `aSteerableProxyPausesResumesReportsAndTerminates` |
| The messages and a monitor's events as an `AsyncSequence`: each `next()` receives on the consuming task, so leaving the loop loses nothing and leaves the socket or monitor usable | present; `theMessagesAreAnAsyncSequence`, `theMonitorIsAnAsyncSequenceOfTypedEvents` |
| Every method from any task | present; `WaitTests.swift`, `SplitTests.swift`, the whole suite under the thread sanitizer (§8) |
| Closing a half or a monitor ends the waits on it with `.closed` (B-403: as in JavaScript, the JVM and Go) | present; `aClosedHalfIsClosed` |
| A context's shutdown ends the waits on its sockets with `ETERM` | absent: the library does not (B-398); a shutdown counts the sockets still open and a wait on one ends when it is closed |

## 5. Security

| Behaviour | Verdict |
| --- | --- |
| ZAP (27/ZAP) needs no callback: a handler is an ordinary `RepSocket` bound to `zapEndpoint` on the context whose sockets it serves, reading `ZapRequest(decoding:)` and answering with `ZapReply.allowed` or `ZapReply.refused` from a task of its own | present; `aSwiftZapHandlerAnswers200AndTheMessageFlows`, `plainWithThisModuleAsTheServer` |
| A 200's user id reaches the server's `Peer.userID`, its own type, never the routing id | present; `aSwiftZapHandlerAnswers200AndTheMessageFlows`, `curveAuthenticatesBothEndsAndZapSeesTheClientsKey` |
| A refusal (400, 300, 500) stops the connection before any message flows, proved by the message's absence; the server's monitor reports `.handshakeFailedAuth` | present; `aRefusalStopsTheConnectionBeforeAnyMessageFlows` (three runs), `aRefusedConnectionIsAMonitorEvent` |
| PLAIN without a handler refuses rather than admits | present; `plainWithoutAHandlerRefusesRatherThanAdmits` |
| CURVE authenticates both ends; the handler sees the client's long-term public key | present; `curveAuthenticatesBothEndsAndZapSeesTheClientsKey`, `curveWithThisModuleAsTheServer`, `curveWithLibzmqAsTheServer` |
| `ZMQ_ROUTING_ID` set as an option is what the peer announces and ROUTER addresses | present; `aRoutingIDSetAsAnOptionIsWhatThePeerAnnounces` |

## 6. Options

Every one of the library's 98 option rows is reachable: `ZMQOption.all`, `ZMQOption.named(_:)`,
and `SocketOptions` / `ContextOptions`. An option this library does not implement **is refused with
`EINVAL` where it is set** (`set` throws at that line, the library's own words naming one of five
reasons, `Refusal`: no transport, draft only, deprecated in favour of ZAP, replaced by a
weida-runtime construct, absent), and never silently does nothing; a context option in
`SocketOptions` and a socket option in `ContextOptions` say where they live; `ZMQ_SUBSCRIBE` and
`ZMQ_UNSUBSCRIBE` are applied once the socket exists, in the order they were set, and refused for a
type without subscriptions. The rules between options (a keepalive tuning without the keepalive, a
heartbeat timeout without an interval, CURVE keys without a server or server key) are judged where
the socket is made, or by `validate()`. Present; `OptionTests` walks all 98 rows.

| | Python | Swift |
| --- | --- | --- |
| Naming | `options.set("ZMQ_SNDHWM", 1000)` | `try options.set("ZMQ_SNDHWM", 1000)`; and the library's own ceilings by their field names (`"max_peers"`, §2) |
| Kinds of value | one `set(name, value)`, the value's type checked at run time | one `set(_:_:)` taking an `OptionValue`: `.integer` (an integer literal) for a count or the three-valued switch, `.flag` (a boolean literal), `.duration`, `.bytes`, `.text` (a string literal; for an octet row its UTF-8, a CURVE key's Z85), `.curveKey`, `.routingID`, `.subscriptionForm`, `.none` for libzmq's sentinel; a value of a case the row does not take is `EINVAL` saying what it takes |
| Durations | **seconds**, `None` for libzmq's sentinels | `.duration(Duration)`, sent as whole milliseconds (whole seconds for `ZMQ_TCP_KEEPALIVE_IDLE` and `_INTVL`, libzmq's unit, a fraction refused); `.none` for the sentinels |
| `ZMQ_TCP_KEEPALIVE` | `None` or `-1`, `False` or `0`, `True` or `1` | the same (`.none`, `false`, `true`, the integers) |
| `ZMQ_LINGER` | `ContextOptions`, seconds; `None` refused | `ContextOptions`, a `.duration`; `.none` refused ("finite") |
| Context options | `Context(options=, max_sockets=, worker_threads=, close_budget=)` | `Context(options:maxSockets:workerThreads:closeBudget:)` |
| The object | a handle over the C builder, changed by `set` | a value (a struct): `set` checks the setting on a builder of its own at once, and the socket's initializer builds the options from every setting; one value makes many sockets |
| Reading back | absent | absent: the library has no getter beyond the table's binding (`ZMQOption.honouredBinding`) |

## 7. Deliberate differences from the Python package

| Python | Swift | Why |
| --- | --- | --- |
| two surfaces: `weida_zmq` (asyncio) and `weida_zmq.sync` (blocking classes without `split` and `monitor`) | one: every method that may wait is `async throws`, and concurrency is tasks | Swift's concurrency is `async`; a blocking surface would block a thread of the cooperative pool. `test_sync.py`'s cases are the tests of §4 run from tasks of their own; the GIL test and the surface tests have no counterpart |
| `recv(timeout=)`, `send(message, timeout=)` | no timeout argument: the caller cancels the waiting task; the library's own bounds stay options (rule 2) | Swift has one cancellation idiom, the task's; `test_a_timeout_that_is_not_a_bound_is_refused_where_it_is_given` has no counterpart |
| `EAGAIN.expired` for the caller's own wait | `CancellationError`, not a `ZMQError` | Swift's convention, what every `async` API throws |
| plain calls (`connect`, `subscribe`, `peers`, ...) are coroutines | `async throws`, since they may wait for an op that holds the socket (§4); `socketType` is read once when the socket is made, so it neither waits nor throws | the asyncio surface's reason |
| `socket.close()` is `zmq_close`, `drop()` releases (a shutdown counts a closed socket until it is dropped) | `close()` is `zmq_close` and releases the handle (a shutdown counts it no more) | one call keeps libzmq's `ENOTSOCK` for what was waiting and returns the socket's slot, as in Go; a half and a monitor have no `zmq_close`, so their `close()` releases (`.closed`, as Python's `drop`) |
| 23 exception classes under `ZmqError` | one `ZMQError` with `code`, `kind`, `errno`, `message` (§3) | Swift's errors are values of one type per domain; the class name is the `Kind`'s `rawValue` |
| `SocketOptions.set(name, value)` on a handle | `SocketOptions`, a struct, with the same `set(_:_:)` refusing at once; the value an `OptionValue` | a value is Swift's options; the refusal stays where the option is set |
| durations in seconds (floats) | `Duration` | Swift's durations |
| a message is a `Multipart`, one `bytes` frame or an iterable of frames | a `Multipart` of `Data` frames; `Multipart(_ frames:)` throws `EINVAL` for none, `Multipart(first, rest...)` cannot be empty | one value type; `test_a_str_is_not_a_payload` and the other `TypeError` tests do not compile |
| `split()` returns a tuple, `curve_keypair()` a tuple | named tuples (`(send:, recv:)`, `(publish:, recv:)`, `(public:, secret:)`) | Swift's tuples carry their names |
| `async for event in monitor`; `recv()` raises `StopAsyncIteration` at the end, `recv_nowait()` `ENOTSOCK` | `for try await event in monitor`; `recv()` and `recvNowait()` answer nil at the end | an `AsyncSequence`'s end is nil, for both calls alike |
| `monitor(events=int)`, `MonitorEvent.id` an int, `socket_type` a string, `Peer.credentials` a tuple, `Sent` with `queued`, `dropped` and a truth value | `MonitorEvents` (an `OptionSet` of the bits), `SocketType` (an enum with `name`), `Credentials` (a struct, `pid` nil where the kernel gives none), `Sent` (an enum, `.queued` or `.dropped`) | Swift's types for the same values |
| `RoutingId(b"x") == b"x"`, `ZapUserId("admin") == "admin"` | `RoutingID.bytes == Data("x".utf8)`; `ZapUserID("admin") == "admin"` (an `==` with a `String`) | a routing id is octets, compared as such; a user id is the handler's string |
| `CurveKey.__repr__` hides the octets, `hash()` keyed per process | `description`, `debugDescription` and the mirror (`dump`) show `CurveKey(redacted)`; `Hashable` through Swift's `Hasher`, seeded per process | Swift's hashing is keyed per process already; `test_a_curve_keys_hash_is_keyed_per_process` (three processes) has no counterpart |
| `proxy(req, rep)` raises `TypeError` | does not compile: the ends are `any DeviceEnd`, which REQ, REP and the halves are not | the type refuses them |
| `sock.fileno()` | — | refused, §2 |
| an exception survives `pickle`; the GIL released while blocked; the Proactor fallback; `library_path()`, the loader rule | — | no counterpart: a Swift error is a value, no task waits in C, Dispatch watches every descriptor, and the archive is linked statically (README §2 rule 4 of the plans: Swift has no loader) |

What the target adds over Python, each from the C ABI (the JavaScript, JVM and Go packages'
additions): `routingKeys`, `subscriptions`, `subscriberCount`, `anybodyWants`, `hasPeer`,
`awaitingReply`, `owesReply`, `recvForwarded`, `refuse`, `Monitor.resubscribe`,
`MonitorEvent(decoding:)`, `ProxyStatistics(decoding:)`, `ZapRequest`, `ZapReply`, the library's nine
own options by name, `SocketOptions.validate`, `ZMQOption.honouredBinding`, `monitorCapacity`,
`ZMQError.Code` and its `description`, `ZMQError.errno`, and a receiving socket's `messages`.

## 8. Test evidence

Every case of the Python suite has a Swift test, in the tier Python has it in, except the rows of §7
that have no counterpart and two tests that wait on a descriptor, which the unit tier does not
(`theLibrarysEagainIsToldFromTheCallersOwnWait`, `aContextMayShutDownAgainAndStaysReadable`, both
unit tests in Python, are integration tests here); the JavaScript, JVM and Go suites' additions are
here too. 105 tests in 176 runs: 36 unit (60 runs), 69 integration (116 runs).

| Python | Swift |
| --- | --- |
| `test_errors.py` | `ErrorTests` (8) |
| `test_identity.py` | `IdentityTests` (4) |
| `test_option_table.py` | `OptionTests` (9) |
| `test_surface.py`, `test_shapes.py` | `SurfaceTests` (7, 21 runs of the shapes) |
| `test_convert.py`, `test_values.py` | `ValueTests` (8) |
| `test_messages.py` | `MessageTests.swift` (14: the round trips per pattern, the nowait calls, a receive whose task is cancelled, two receives sharing a socket, a message arriving as the task is cancelled, the messages as a sequence) |
| `test_sockets.py`, `test_options.py` | `SocketTests.swift` (11 in 23 runs: three transports, every type's endpoint surface, the constructors, a shutdown, EFSM, the peer snapshot, the option rows, the two EAGAINs) |
| `test_waits.py`, `test_sync.py`, `test_proactor.py` | `WaitTests.swift` (11: the parked receive and the send beside it, SNDTIMEO, the plain call queued behind a send, Lazy Pirate, close ending a receive and a send, a cancelled task) |
| `test_split.py` | `SplitTests.swift` (10) |
| `test_monitor.py` | `MonitorTests.swift` (9 in 11 runs: the monitor, the PAIR form, the three devices, a close at each end, one socket as two ends) |
| `test_security.py` | `SecurityTests.swift` (6 in 8 runs) |
| `test_interop.py` | `InteropTests.swift` (6 in 37 runs) |
| — | `HeaderTests.swift` (2) |

**Against libzmq** (`InteropTests.swift`, 37 runs): the 32 pairings (REQ/REP, DEALER/ROUTER,
DEALER/REP, REQ/ROUTER, PUSH/PULL, PUB/SUB, XPUB/XSUB, PAIR/PAIR, each with this target as the
initiator and as the responder, binding and connecting), `plainWithThisModuleAsTheServer` (a ZAP
handler in Swift authorizing a libzmq client), `plainWithLibzmqAsTheServer` (pyzmq's
`ThreadAuthenticator`), `curveWithThisModuleAsTheServer`, `curveWithLibzmqAsTheServer`,
`aRepOfThisModuleAnswersALibzmqReq` (a receive parked before libzmq connects). All passed; nothing
disagreed.

Measured with Swift 6.4.2 and Xcode 27.2 on macOS 27.2, darwin-arm64 (Apple M4 Pro): `develop.sh
default`, `develop.sh ci` (uv's cache holding pyzmq 27.3.0 over libzmq 4.3.5 with CURVE: all 104
tests passed, none skipped), the whole target's tests under the thread sanitizer (`swift test
--sanitize=thread --filter WeidaZMQTests` with `WEIDA_INTEGRATION=1`: five runs passed, no report;
its timing found two races in the tests, both fixed in the tests: a send whose wait is suspended
has not yet taken its socket, so a test that needs the socket held waits until a plain call finds
it held, `untilHeld`; and the capture of `anXSubXPubProxyWithACaptureSocket` is a PUB that dropped
the subscription crossing the proxy before the trace's own subscription arrived, so the trace now
receives a probe before the proxy starts),
`develop.sh ios`, and the `swift-darwin-arm64` job at the default tier (manual run #917) and with the
tier forced to `ci` (#918: both tiers, the interop suite included, and the iOS build of the test
target, which an earlier run, #905, failed to compile until `InteropTests.swift` became macOS only).
Out-pointer reads (a
publish's counts, a disconnect's, a device's, a shutdown's number, a peer's credentials, a routing
key's flag, a report's `Sent`) are each a statement after the call. Not ported: the Python suite's
wall-clock bounds (`AGENTS.md`; each test keeps what it is about without one), the tests of a
`TypeError` for an argument of the wrong type, which does not compile, `test_the_module_names_what_it_exports`
(the compiler's), and `test_milliseconds_round_not_truncate` and `test_empty_bytes_are_a_pointer_and_none_is_null`,
which test helpers this target shares with the others and which WeidaCore's own tests hold.

### 8.1 What a round trip costs

`RoundTripCost.swift`, the shape of the Python package's `roundtrip_cost.py` (the median of 2000
REQ/REP round trips after 200 to warm up, both sockets driven from one task, a context of two worker
threads), run optimized on darwin-arm64 (Apple M4 Pro, Swift 6.4.2) with `WEIDA_INTEGRATION=1
WEIDA_ZMQ_COST=1 crates/swift/weida/develop.sh -c release -Xswiftc -enable-testing --filter
RoundTripCost` (the cases one at a time: the suite is serialized). The machine was not idle (load
average 22 to 37 on 12 cores, other builds ran), so the figures are an upper bound and the ratios
are what to read. pyzmq 27.3.0 over libzmq 4.3.5 was measured right after it in the same shape, and
the Go package's figures are its own measurement on the same machine under a similar load
([zmq-go.md](zmq-go.md) §8.1):

| | `WeidaZMQ` (Swift) | `zmq` (Go) | pyzmq |
| --- | --- | --- | --- |
| `inproc://`, empty payload | 121.2 µs | 52.5 µs | 14.9 µs |
| `inproc://`, 1 KiB | 109.8 µs | 55.4 µs | 15.0 µs |
| loopback `tcp://`, empty payload | 176.0 µs | 91.4 µs | 109.0 µs |
| loopback `tcp://`, 1 KiB | 166.0 µs | 102.3 µs | 107.5 µs |

A round trip is four waits (the send op, the receive, the reply's op, the receive), each a C call
that finds the result not ready and a suspension until the reactor's thread raises the descriptor,
so `inproc://` costs those wake-ups where pyzmq stays on one thread inside libzmq. A suspension here
is likely dearer than a park in Go's netpoller (read from the code, not profiled): WeidaCore gives
each one a duplicate of the descriptor and a `DispatchSource` of its own (so that tasks waiting on
one handle neither queue behind each other nor share a source), and the task resumes through a
dispatch queue onto the cooperative pool. The target is about twice Go's figure, and over loopback
`tcp://` within 1.7x of pyzmq. A cheaper suspension would be WeidaCore's, for every target.

## 9. Packaging

| Row | Verdict |
| --- | --- |
| The target links `libweida_full.a` through `CWeida`, as every target does; a program that imports `Weida`, `WeidaZMQ` and the other protocol targets links the archive once | present; `WeidaCombination` imports every target: `check.sh` checks it defines `weida_version` once and links no weida dynamic library, and runs it, printing `zmq <version>` beside `weida <version>` |
| One archive serves weida and zmq: `WeidaZMQ.version` is `Weida.version` | present; `theLibraryIsTheVersionWeidaReports`, the combination |
| The combination's zmq part needs no peer: a context, a REQ/REP round trip over `inproc://`, the option table and the record of a refusal read through the same archive | present; `Sources/WeidaCombination/ZMQPart.swift` |
| One line in `Package.swift`'s `protocols` makes the product, the target, the test target and the combination's dependency; the CI job finds all of it with no edit | present; `.zeughaus-ci/swift-darwin-arm64.sh` unchanged |
| macOS 13 and up | present; the tests run on darwin-arm64 |
| iOS 16 and up, devices and the simulator | present for building and linking: `check.sh ios` builds the scheme `Weida-Package` with the target and its tests for both; absent for running, as for every target (`ipc://` needs a path an iOS app may use) |
| A published release | the package's, as for every target ([weida-swift.md](weida-swift.md) §5); no target has a release of its own |

## 10. What is not mapped

| C ABI | Verdict |
| --- | --- |
| `weida_zmq_message_total_bytes` | absent: a `Multipart`'s size is Swift's to sum (`message.reduce(0) { $0 + $1.count }`) |
| `weida_zmq_endpoint_parse` and its accessors (`_transport`, `_tcp_host`, `_tcp_host_kind`, `_tcp_port`, `_ipc_path`, `_inproc_name`, `_has_wildcard_port`) | absent: `bind` and `connect` parse and refuse an endpoint with the library's own kind (`everyFailureOfAnEndpointIsItsOwnKind`); a separate parse is a C caller's, and Python has none (as in Go) |
| `weida_zmq_subscriptions_*`, `weida_zmq_subscription_counts_*`, `weida_zmq_subscription_read_message_form`, `_write_message_form`, `weida_zmq_peer_subscriptions`, `weida_zmq_upstream_share` | absent: the library's own subscription table, for an XPUB/XSUB written in C; a socket's subscriptions are `subscriptions()`, and Python has none (as in Go) |
| `weida_zmq_routing_key_generated`, `_from_wire` | absent: routing keys are read from a ROUTER (`routingKeys()`), never made by a caller |
| `weida_zmq_monitor_event_encode`, `weida_zmq_proxy_statistics_encode`, `weida_zmq_steer_parse` | absent: the encoders of what the library itself sends; the target decodes them |
| `weida_zmq_socket_options_set_*` (the typed setters of libzmq's rows), `_validate_for`, `_security`, `_message_limits`, `_subscription_limits`, `_authorizes`, `_next_reconnect_ivl_ms`, `weida_zmq_security_*`, `weida_zmq_option_find` | present through `_set` and `_set_bytes` by libzmq's name and the option table; the derived values are the library's to apply |
| `weida_zmq_curve_secret_key_parse`, `_secret_key_to_z85` | present through `CurveKey`: one type for both halves of a pair, read and written with the public functions, whose octets are the same |
| `weida_zmq_zap_name`, `_version`, `_status_parse`, `_status_is_allowed` | present through `ZapRequest(decoding:)`, `ZapReply(decoding:)` and `ZapReply.allowed` |
| `weida_zmq_poll` | refused (§2): Dispatch waits |

## 11. Sources

`Package.swift`; `crates/swift/weida/Sources/WeidaZMQ/` (`Library.swift`, `Errors.swift`,
`Values.swift`, `Identity.swift`, `Options.swift`, `ZAP.swift`, `Context.swift`, `Sockets.swift`,
`Port.swift`, `Tables.swift`, `Monitor.swift`, `Devices.swift`); `crates/swift/weida/Tests/WeidaZMQTests/`;
`crates/swift/weida/Sources/WeidaCore/` (its `README.md`: the target contract; `Wait.swift`,
`Handle.swift`, `Library.swift`, `Values.swift`); `crates/swift/weida/Sources/WeidaCombination/ZMQPart.swift`;
`crates/weida-full-c/include/weida_zmq.h`; `crates/js/weida-zmq/test/integration/pyzmq_peer.py`;
`crates/swift/weida/check.sh`, `develop.sh`; [zmq-c.md](zmq-c.md), [../c/zmq.md](../c/zmq.md),
[zmq-py.md](zmq-py.md), [zmq-js.md](zmq-js.md), [zmq-jvm.md](zmq-jvm.md), [zmq-beam.md](zmq-beam.md),
[zmq-go.md](zmq-go.md), [mqtt-swift.md](mqtt-swift.md), [weida-swift.md](weida-swift.md), [zmq.md](zmq.md).
