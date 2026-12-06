# ZeroMQ for Go (`crates/go/weida/zmq`, against the C ABI `libweida_zmq` and the Python package `weida_zmq`) — feature parity

## 1. What a row means

The package `zmq` of the Go module `git.doodleshnookie.net/tuco86/weida/crates/go/weida`
(imported as `.../crates/go/weida/zmq`) is cgo over `weida_zmq.h`, linking the functions of
`libweida_zmq` from `libweida_full.a`, the archive every package of the module links
([weida-go.md](weida-go.md) §5): the ZeroMQ (ZMTP 3.1) library of `crates/zmq/weida-zmq` for Go,
over its C ABI ([zmq-c.md](zmq-c.md), [../c/zmq.md](../c/zmq.md)), with no libzmq in it. It has two
references, and every row is read against both:

- the **C ABI**: every function of `weida_zmq.h` is mapped here or has a row in §10 saying why
  not;
- the **Python package** `weida_zmq` ([zmq-py.md](zmq-py.md)), which is the API reference: its
  classes, methods and options are here in Go's idiom (a `context.Context` first on every method
  that waits, `Close() error` on every handle type, `*Error` with sentinels and `errors.Is`,
  `iter.Seq2` for a stream), and every deliberate difference is a row of §7.

The protocol-level parity against libzmq itself is [zmq.md](zmq.md), and what a caller who knows
pyzmq gets is [zmq-py.md](zmq-py.md) §2 to §7; neither is repeated. The JavaScript and JVM packages
([zmq-js.md](zmq-js.md), [zmq-jvm.md](zmq-jvm.md)) took the same decisions in other idioms, and this
document says where Go follows them. Verdicts are **present** (with the test), **refused** (with
the reason) or **absent** (with the reason); there is no "partial".

The infrastructure the package shares with the root package and the other protocol packages
(handles, waits in Go's netpoller, the record of a failure, values crossing cgo) is
`crates/go/weida/internal`; its `README.md` is the package contract and [weida-go.md](weida-go.md)
§2 to §5 describe it. It holds here unless a row below says otherwise. The layout and test style are
the reference package's, [mqtt-go.md](mqtt-go.md).

The tests are in the package: 35 in the unit tier (`errors_test.go`, `identity_test.go`,
`options_test.go`, `surface_test.go`, `values_test.go`: kinds, identities, the option table, the
shapes, the values; no socket binds or connects) and 62 in the integration tier, build tag
`integration` (`messages_test.go`, `sockets_test.go`, `waits_test.go`, `split_test.go`,
`monitor_test.go`, `security_test.go` between sockets of this package over `inproc://`, `tcp://`
and `ipc://`; `interop_test.go` against libzmq; `header_test.go`, which reads the header), 97
tests in 149 runs. No test has a time limit and none asserts a wall-clock bound (`AGENTS.md`); go
test's `-timeout` is the hang guard, and a parked call is found by `testkit.UntilParked` (its
goroutine parked in `internal.(*Library).Wait`), never by a pause.

**Which peer for the interop.** libzmq through **pyzmq 27.3.0 over libzmq 4.3.5 with CURVE**, the
peer of the Python, JavaScript and JVM packages' interop suites, run as a subprocess:
`testdata/pyzmq_peer.py` is the JavaScript package's peer (one JSON request per line, frames as
hex), run under `uv run --offline --no-project --with pyzmq python`, or the command
`WEIDA_ZMQ_PYTHON` names. `--offline` keeps the suite off the network: pyzmq comes from uv's cache,
which `uv run --no-project --with pyzmq python -c 'import zmq'` fills. Where no Python imports zmq
(the CI, plan README §7 B-400), every interop test skips naming that command; the CURVE tests also
skip for a libzmq without CURVE.

### 1.1 How the package is built

| File | What it holds |
| --- | --- |
| `cgo.go` | the package documentation, the cgo preamble (`-lweida_full` and the system libraries, `weida_zmq_go.h`), `Version`, `lib`, `rec`, `check` |
| `errors.go` | `Code` and its 23 constants, `Kind` and its 23, `Error`, one sentinel per code |
| `values.go` | `Multipart`, `Sent`, `Published`, `Discarded`, `ProxyStatistics`, the control words, `SocketType`, `Event`, `MonitorEvent`, the constants |
| `identity.go` | `CurveKey`, `RoutingID`, `ZapUserID`, `RoutingKey`, `Credentials`, `Peer` |
| `options.go` | the option table (`Option`, `Options`, `LookupOption`), `SocketOptions`, `ContextOptions` |
| `zap.go` | `ZapEndpoint`, `ZapStatus`, `ZapRequest`, `ZapReply` and their encoders and decoders |
| `context.go`, `sockets.go`, `monitor.go`, `devices.go` | the handle types: `Context`, the eleven socket types and the ten halves, `Monitor`; `Proxy`, `ProxySteerable` |
| `port.go`, `tables.go` | what a socket is inside: one `port` (handle, state, the C functions of its type), and the per-type tables of C functions |

The eleven socket types and the ten halves share their shapes (an endpoint surface, a receive,
three kinds of send, subscriptions, a split, a device end), which the C ABI writes once per type. A
Go type embeds the **families of methods** of its shapes (`endpoints`, `receiver`, `transmitter`,
`reporter`, `publisher`, `subscriber`, `prefixes`, `audience`, `forwarder`, `router`), all over one
`*port`, whose `kind` (`tables.go`) holds the type's C function for each shape: the Go counterpart
of the JavaScript addon's one macro per shape and the JVM glue's port index. So zmq_socket(3)'s
table is the compiler's: a `PubSocket` has no `Recv`, a `PullSocket` no `Send`, a half no `Bind`.

Every fallible C function is called through its `go_zmq_<name>` wrapper of
`include/weida_zmq_go.h`, which passes `timeout_ms = 0` and copies the thread-local record of a
failure into Go's memory in the same cgo call. The wrapper records a `-WEIDA_ZMQ_EAGAIN` only when
the library named an errno for it (the library's own EAGAIN), so the shared waits tell it from "not
yet" (§3). What a call hands out and the package only reads (a message, an endpoint, a peer list,
an event, routing keys, a ZAP request or reply, the counters of a publish, a disconnect or a device)
is copied into Go values in the call that made it and dropped. Each value read through an
out-pointer is read in a statement after the call that wrote it (gcc on x86-64 reads an argument
list in an order of its own, [mqtt-js.md](mqtt-js.md) §8).

## 2. Functions

| C ABI | Go (`zmq`) | Python | Verdict |
| --- | --- | --- | --- |
| `weida_zmq_context_config` (`_new`, `_set_max_sockets`, `_set_worker_threads`, `_set_close_budget_ms`), `weida_zmq_context_owned`, `_drop` and the getters | `NewContext(ContextOptions)` (nil: one worker thread, `DefaultMaxSockets`, `DefaultCloseBudget`), `(*Context).Sharing(ContextOptions)` (a context of its own with this one's worker threads), `CurrentContext()` (always `ErrMThread`), `MaxSockets()`, `WorkerThreads()`, `CloseBudget()`, `SocketCount()`, `Terminated()`, `Close()` | `Context(...)`, `owned`, `sharing`, `current`, the properties | present; `TestCurrentAndSharingAreTheConstructorsTheABIHas`, `TestARefusedValueIsRefusedWhereItIsConfigured`, `TestTheSocketCeilingIsTheContexts`, `TestTheContextsAreTheConstructorsTheABIHas` |
| `weida_zmq_context_clone`, `_shutdown` and its op | `(*Context).Shutdown(ctx) (int, error)`: the sockets still open when the close budget ran out; on a clone of the handle, which the call consumes, so it may run again and the context stays readable; a socket made afterwards is `ErrTerm` | `await Context.shutdown()`, `sync.Context.shutdown()` | present; `TestAContextMayShutDownAgainAndStaysReadable`, `TestReqRepRoundTripOverEveryTransport` |
| the eleven `weida_zmq_<t>_socket` types: `_new`, `_bind` (op), `_connect`, `_unbind`, `_disconnect`, `_last_endpoint`, `_peer_count`, `_connections`, `_socket_type`, `_monitor`, `_close`, `_drop` | `ReqSocket`, `RepSocket`, `DealerSocket`, `RouterSocket`, `PubSocket`, `SubSocket`, `XPubSocket`, `XSubSocket`, `PushSocket`, `PullSocket`, `PairSocket`: `NewXSocket(c, SocketOptions)`; `Bind(ctx, endpoint) (string, error)` (`tcp://127.0.0.1:0` comes back with the port), `Connect`, `Unbind`, `Disconnect(ctx, endpoint) (Discarded, error)`, `LastEndpoint(ctx) (string, bool, error)`, `PeerCount(ctx)`, `Peers(ctx) ([]Peer, error)`, `Monitor(ctx, events ...Event) (*Monitor, error)` (none: `EventsAll`), `SocketType()`, `Close()` (§4) | the same classes and methods | present; `TestEverySocketTypeBindsConnectsAndDisconnects`, `TestABoundTcpEndpointReportsThePortTheKernelChose`, `TestAnIpcEndpointIsAPathThatExists`, `TestEverySocketTypeSaysWhatItIs`, `TestASocketTypeHasWhatItsPatternHas` |
| `_fd`, `_recv` of the nine receiving types and the five receiving halves | `Recv(ctx) (Multipart, error)`, `RecvNowait()` | `recv(timeout=)`, `recv_nowait()` | present; `messages_test.go` (all), `waits_test.go` |
| `_send` (op) and `_try_send` of REQ, DEALER, PUSH, PAIR and the sending halves of DEALER and PAIR | `Send(ctx, Multipart) error`, `SendNowait(Multipart) error` | `send(message, timeout=)`, `send_nowait` | present; `TestReqRep`, `TestPushPull`, `TestTheNowaitCallsAreZmqDontwait`, `TestATimeoutOnASendThatHasNoRoomLeavesTheMessageTheCallers`, `TestASendThatWaitedSndtimeoIsTheLibrarysEagain` |
| `_send` (op, its wait writing `WEIDA_ZMQ_SENT_*`) of REP, ROUTER, ROUTER's sending half; `_try_send` of the last two | `Send(ctx, Multipart) (Sent, error)` (`Queued`, `Dropped`); `SendNowait` on ROUTER and its half (not on REP: its reply never waits for room) | the same | present; `TestReqRep`, `TestDealerRouterCarryTheRoutingID` |
| `_publish` of PUB, XPUB, XPUB's publishing half; `_send` of XSUB and its sending half (`weida_zmq_published`) | `Send(ctx, Multipart) (Published, error)` (`Delivered`, `Dropped`, `Unmatched`), `SendNowait` | the same | present; `TestPubSubWithPrefixMatching`, `TestXPubXSubCarryTheSubscriptionItself` |
| `_subscribe`, `_unsubscribe` of SUB, XPUB, XSUB, XPUB's receiving and XSUB's sending half | `Subscribe(ctx, prefix []byte)`, `Unsubscribe(ctx, prefix)` | the same | present; `TestPubSubWithPrefixMatching`, `TestAParkedReceiveDoesNotStopConnectOrSubscribeOnTheSameSocket`, `TestASubscriptionSetAsAnOptionIsAppliedAtConstruction` |
| `_split` of DEALER, ROUTER, PAIR, XPUB, XSUB (**consumes**, R6) and the ten halves | `Split(ctx) (send, recv, error)`: `DealerSend`/`DealerRecv`, `RouterSend`/`RouterRecv`, `PairSend`/`PairRecv`, `XPubPublish`/`XPubRecv`, `XSubSend`/`XSubRecv`. The socket is retired at once (every later call `ErrNotSock` naming the split, a second `Split` too), the ops in flight on it end first (waited for in Go, §4), then the C split runs; `ctx` ending before that leaves the socket as it was | `await split()` → `(send, recv)` | present; `split_test.go` (all eight) |
| `_as_device`, `weida_zmq_device_drop`, `weida_zmq_proxy`, `_proxy_steerable`, the proxy op, `weida_zmq_steer_command` | `Proxy(ctx, frontend, backend, capture DeviceEnd)`, `ProxySteerable(ctx, frontend, backend, control, capture)` → `ProxyStatistics`; `ctx` ending ends the device and gives the sockets back; `capture` may be nil; the ends are `DeviceEnd`s, which REQ, REP and the halves are not, and only this package's sockets implement; `ControlPause`, `ControlResume`, `ControlTerminate`, `ControlStatistics` (one-frame `Multipart`s of libzmq's words) | `proxy`, `proxy_steerable`, `CONTROL_*` | present; `TestAnXSubXPubProxyWithACaptureSocket`, `TestASteerableProxyPausesResumesReportsAndTerminates`, `TestAStreamerDeviceForwardsAndAPlainCallWaitsForIt`, `TestClosingAnyEndOfADeviceEndsItWithEnotsock`, `TestOnlyTheSocketsOfThisPackageAreDeviceEnds` |
| `weida_zmq_proxy_statistics_decode` | `DecodeProxyStatistics(Multipart)` | — | present, an addition (the JavaScript package's); `TestASteerableProxyPausesResumesReportsAndTerminates`, `TestWhatIsNoStatisticsReplyOrMonitorEventIsRefused` |
| `weida_zmq_monitor`: `_fd`, `_recv`, `_resubscribe`, `_serve_pair` and its op; `weida_zmq_monitor_event` | `Monitor`: `Recv(ctx) (MonitorEvent, error)` (`io.EOF` once its socket is gone), `RecvNowait()`, `Events(ctx) iter.Seq2[MonitorEvent, error]`, `Resubscribe()`, `ServePair(ctx, *PairSocket)`, `Close()` | `Monitor`: `async for`, `recv`, `recv_nowait`, `serve_pair` | present; `TestTheMonitorHandsOutTypedEvents`, `TestTheStreamEndsWhenItsSocketIsGone`, `TestTheSameEventsArriveOverTheInprocPairForm`; `Resubscribe` is an addition, `TestASecondReceiverOfTheSameStreamSeesWhatFollows` |
| `weida_zmq_monitor_event_decode` | `MonitorEvent{ID, Endpoint, Reason, Value}`, `Name()`, `DecodeMonitorEvent(Multipart)` (libzmq's two-frame form) | `MonitorEvent` | present; `TestTheReportsSayWhatTheySay`, `TestTheSameEventsArriveOverTheInprocPairForm` |
| `weida_zmq_message`: `_new`, `_add_frame`, `_len`, `_frame_data`, `_drop` | `Multipart` (`[][]byte`), `Equal`, `String`; built for the one call that sends it, a received one copied out | `Multipart` | present; `TestAMessageCrossesACHandleWhole`, `TestAMessageOfNoFramesDoesNotExist`, `TestAMultipartIsASequenceOfFrames` |
| `weida_zmq_endpoint_text`, `_drop` | the string `Bind` and `LastEndpoint` return | the same | present |
| `weida_zmq_peers`, `weida_zmq_peer` (`_id`, `_connected`, `_attempts`, `_announced`, `_endpoint`, `_identity`, `_user_id`, `_credentials`) | `Peer{ID, Connected, Announced, Attempts, Endpoint, RoutingID *RoutingID, UserID *ZapUserID, Credentials *Credentials}`; `Credentials{UID, GID, PID}` (`PID` -1 where the kernel gives none, macOS) | `Peer` (`credentials` a tuple) | present; `TestAPeerSnapshotSaysWhatTheHandshakeAndTheKernelSay`, `TestAGoZapHandlerAnswers200AndTheMessageFlows` |
| `weida_zmq_router_socket_peers` (and the halves'), `weida_zmq_routing_keys`, `weida_zmq_routing_key_data`, `_is_generated`, `_announced` | `RoutingKeys(ctx) ([]RoutingKey, error)` on ROUTER and its halves (`Key`, `Generated`); `NewRoutingID` checks an id with `_announced` | — | present, an addition; `TestARoutingIDSetAsAnOptionIsWhatThePeerAnnounces`, `TestTheThreeIdentitiesConvertToNothingElse` |
| `_subscriptions` of SUB, XSUB and XSUB's sending half, `weida_zmq_byte_list` | `Subscriptions(ctx) ([][]byte, error)` | — | present, an addition; `TestASubscriptionSetAsAnOptionIsAppliedAtConstruction` |
| `_subscriber_count`, `_anybody_wants` of PUB, XPUB, XPUB's publishing half | `SubscriberCount(ctx)`, `AnybodyWants(ctx, topic)` | — | present, additions; `TestAnXPubPublishesWhileSubscriptionsArrive` |
| `weida_zmq_pair_socket_has_peer`, `weida_zmq_req_socket_awaiting_reply`, `weida_zmq_rep_socket_owes_reply` | `HasPeer(ctx)`, `AwaitingReply(ctx)`, `OwesReply(ctx)` | — | present, additions; `TestTheReqStateMachineReportsEfsm` |
| `_recv_forwarded`, `_refuse` of XPUB and its receiving half | `RecvForwarded(ctx)`, `Refuse(ctx, reason)` | — | present, additions; installed, used by no test of this package (they are a forwarding device's), as in the JavaScript and JVM packages |
| `weida_zmq_curve_keypair`, `_public_key_parse`, `_public_key_to_z85`, `_secret_key_public_key` | `CurveKeypair() (public, secret CurveKey, error)`; `CurveKey` (a comparable value of 32 octets: `NewCurveKey([]byte)`, `ParseCurveKey(z85)`, `Bytes()` a copy, `Z85()`, `PublicKey()`, `Equal` in constant time; every `fmt` verb prints `zmq.CurveKey(redacted)`) | `curve_keypair()`, `CurveKey` | present; `identity_test.go` (all four), `TestCurveAuthenticatesBothEndsAndZapSeesTheClientsKey`, `TestCurveWithThisPackageAsTheServer`, `TestCurveWithLibzmqAsTheServer` |
| — | `RoutingID` (1 to 255 octets, the first not zero; comparable), `ZapUserID` (a string type) | the same | present; `TestTheThreeIdentitiesConvertToNothingElse`, `TestARoutingIDSetAsAnOptionIsWhatThePeerAnnounces` |
| `weida_zmq_zap_endpoint` | `ZapEndpoint` | the same | present; `security_test.go` (every handler) |
| `weida_zmq_zap_request_*`, `weida_zmq_zap_reply_*` (`_decode`, the fields, `_allowed`, `_refused`, `_encode`, `_drop`), `weida_zmq_zap_status_code` | `DecodeZapRequest(Multipart)` → `*ZapRequest{RequestID, Domain, Address, Identity, Mechanism, Credentials, Plain *PlainCredentials, LocalPrincipal *Credentials}`; `ZapAllowed(requestID, userID, metadata)`, `ZapRefused(requestID, ZapStatus, text)` → the frames; `DecodeZapReply` → `*ZapReply{RequestID, Status, Text, UserID, Metadata}`, `Allowed()`; `ZapStatus.String()` the three octets | — (a handler reads and writes the frames) | present, an addition (the JavaScript package's); `security_test.go`, `TestZapRepliesReadBackAsTheyWereWritten` |
| `weida_zmq_socket_options` (`_new`, `_set`, `_set_bytes` by libzmq's name, `_validate`, `_drop`) and the option table (`weida_zmq_option_count`, `_name`, `_scope`, `_honoured`, `_binding`, `_refusal_kind`, `_refusal`) | `SocketOptions` (a map by name, §6), `(SocketOptions).Validate()`, `ContextOptions`, `Options()` (98 `Option`s), `LookupOption(name)` | the same | present; `options_test.go` (all nine), `TestAnHonouredRowChangesWhatTheSocketDoes`, `TestASubscriptionSetAsAnOptionIsAppliedAtConstruction` |
| the typed setters of the nine fields libzmq does not have (`_set_max_message_frames`, `_max_subscriptions`, `_max_subscription_bytes`, `_max_peers`, `_max_resolved_addresses`, `_outgoing_max_bytes`, `_incoming_max_bytes`, `_subscription_form`, `_router_bind_identity_to_user`) | `SocketOptions` by the field's name: `"max_peers"`, ...; `"subscription_form"` a `SubscriptionForm`, `"router_bind_identity_to_user"` a bool | — | present, an addition (the JavaScript and JVM packages'); `TestAValueTheOptionCannotTakeIsRefusedWhereItIsGiven` |
| `weida_zmq_version`, `weida_zmq_strerror` | `Version()`, `Code.String()` | `version()` | present; `TestEveryCodeMatchesItsSentinelAndItsKind`, the combination |
| `weida_zmq_last_error_errno`, `_message` | not called by the package: the generated `go_zmq_<name>` wrapper reads them in the cgo call that failed, into the `*Error`'s `Errno` and `Message` | read by `_errors.error` | present by construction; `TestAFailureCarriesItsErrnoAndItsCause` |
| the constants (R7) | `DefaultCloseBudget` (a `time.Duration`), `DefaultMaxMessageSize`, `DefaultMaxSockets`, `ZapEndpoint`, `Control*`; the enumerations as typed constants (`SocketType`, `Event`, `Sent`, `Scope`, `Refusal`, `SubscriptionForm`, `ZapStatus`, `Code`) written with the header's names, so one the library removes fails the build | the named ones | present; `header_test.go` holds the codes, events and socket types to the header |
| the `_fd` functions, `weida_zmq_poll` | not exposed: a waiting goroutine parks in Go's netpoller on a duplicate of the handle's descriptor (§4) | `fileno()` on each receiving socket and half | refused: a goroutine waits by blocking, not on a descriptor |
| the ops (`*_op`) | not exposed: a method starts its op, waits, and drops it with `defer` | `Op`, internal | refused: an op is the C caller's way to wait |

Every handle type (`Context`, the sockets, the halves, `Monitor`) has `Close() error`; a second
`Close` does nothing, and one never closed is released by `runtime.AddCleanup` once it is
unreachable. A socket's `Close` is `zmq_close` and releases the handle (§4); a half's, `Monitor`'s
and `Context`'s release the handle, after which a call is `ErrClosed` without calling C and a wait
on it ends with `ErrClosed`. A test keeps what it uses referenced until it is done with it
(`keep(t, v)`; Go's liveness is exact).

## 3. Errors

A failure is an `*Error`:

- `Code`: the library's positive code as a `Code` (`CodeFSM` .. `CodeIO`, then the ABI's
  `CodeAgain`, `CodeIntr`, `CodeInval`, `CodeClosed`, `CodePanic`), whose `String()` is
  `weida_zmq_strerror`;
- `Kind`: what failed, **the name of the Python package's exception class for it**: libzmq's errno
  name for each of the library's 18 codes and its would-block (`KindEAGAIN`, `KindEFSM`, ...,
  `KindEIO`; `WEIDA_ZMQ_EINVALID_VALUE` is `KindEINVAL` and `WEIDA_ZMQ_EINTERRUPTED` is
  `KindEINTR`), `KindInvalidArgument`, `KindInterrupted`, `KindClosed` and `KindPanic` for the C
  ABI's own four, `KindZmqError` for a code this package does not know;
- `Errno`: libzmq's errno name the record carries (`weida_zmq_last_error_errno`), `""` for a
  failure of the ABI's own;
- `Message`: the library's text without its leading errno name (Python's `cause`), the code's
  description when it has none.

`errors.Is` matches an `*Error` against the sentinel of its code (`ErrFSM` .. `ErrIO`, `ErrAgain`,
`ErrIntr`, `ErrInval`, `ErrClosed`, `ErrPanic`: one per code, the module's convention) and against
its `Kind`, which is an `error` for that purpose: Python's `except weida_zmq.EFSM` is
`errors.Is(err, zmq.KindEFSM)`, its `except weida_zmq.ZmqError` is `errors.As(err, &failure)`.
`TestEveryCodeOfTheHeaderIsTheKindOfItsName` reads the header and holds every code to the kind of
its name, so one the library adds fails the integration tier: Python's check at import. Present;
`errors_test.go` (all seven), `header_test.go`.

**The two EAGAINs.** The C library gives "not ready yet" and its own would-block one code and
tells them apart by the record's errno ([../c/zmq.md](../c/zmq.md), "Names that read like an ABI
code"). The module's waits retried every `-EAGAIN`, which would have turned an expired
`ZMQ_RCVTIMEO` into a wait without end; `internal` now records a `-WEIDA_ZMQ_EAGAIN` only where the
library named an errno, and `Library.Wait` and `Access` retry only an unrecorded one (`e1708ca`,
`TestTheLibrarysOwnEagainEndsAWaitAndAnAccess`). So the library's own EAGAIN (an expired
`ZMQ_SNDTIMEO` or `ZMQ_RCVTIMEO`, a nowait call that found nothing, a monitor that dropped events)
is an `*Error` with `Errno` `"EAGAIN"`, and a nowait call that found the socket held by an op is
`ErrAgain` with `Errno` `""`. A caller's own wait giving up is not an `*Error`: the method returns
its context's error (`context.Canceled`, `context.DeadlineExceeded`), the module's convention.
Present; `TestTheLibrarysEagainIsToldFromTheCallersOwnWait`, `TestASendThatWaitedSndtimeoIsTheLibrarysEagain`,
`TestAReceiveThatTimesOutLosesNothing`.

A value the library's rules refuse that the package finds before calling C (an empty message, a
routing id, an option value of the wrong kind, a string with a NUL) is `ErrInvalidValue` (`Kind`
`EINVAL`, Python's `EINVAL`) with a message naming the argument. Present;
`TestAStringWithANulIsRefusedNotTruncated`, `TestAMessageOfNoFramesDoesNotExist`,
`TestAValueTheOptionCannotTakeIsRefusedWhereItIsGiven`.

## 4. Waiting

| Behaviour | Verdict |
| --- | --- |
| No goroutine blocks in C: every C call passes `timeout_ms = 0`, and a call that would block parks in Go's netpoller on a duplicate of the handle's descriptor (`internal.Library.Wait`, `Take`, `Access`; [weida-go.md](weida-go.md) §4) | present by construction; every integration test past its first "not yet" |
| Every method that waits takes a `context.Context` first; when it ends the method attempts once more and returns that attempt's result when it succeeded, `ctx`'s error otherwise, and drops the op: a receive leaves the message queued for the next one, a send not yet queued is withdrawn, a device ends and gives its sockets back, `ServePair` gives the PAIR back | present; `TestAReceiveWhoseContextEndsLeavesTheSocketUsable`, `TestAMessageArrivingAsTheContextEndsIsReturnedOrLeftForTheNext`, `TestATimeoutOnASendThatHasNoRoomLeavesTheMessageTheCallers`, `TestAnXSubXPubProxyWithACaptureSocket`, `TestTheSameEventsArriveOverTheInprocPairForm` |
| A receive whose context ends loses nothing: the take stays in flight in the library's handle, and a message taken in the last attempt is the receive's result; two receives parked on one socket share it | present; `TestAReceiveThatTimesOutLosesNothing`, `TestTwoReceivesParkedOnOneSocketShareIt`, `TestLazyPirateGetsTheReplyToItsOwnRequest`, `TestLazyPirateAbandonsRatherThanHanging` |
| **The per-socket timeouts stay** (rule 2): `ZMQ_SNDTIMEO` and `ZMQ_RCVTIMEO` are options, enforced by the library; their expiry is the library's EAGAIN (`Errno` `"EAGAIN"`, §3), told from the caller's own context | present; `TestAnHonouredRowChangesWhatTheSocketDoes`, `TestASendThatWaitedSndtimeoIsTheLibrarysEagain`, `TestTheLibrarysEagainIsToldFromTheCallersOwnWait` |
| **A send is not starved by a receive parked on the same socket.** A receive is a try at timeout 0 and a park in the netpoller, never a held wait; a send (or a connect, a subscribe) from another goroutine takes the library's ticket and goes first ([../c/zmq.md](../c/zmq.md), "Sockets and threads"), as the Python wave resolved it ([zmq-py.md](zmq-py.md) §9.6): `Split` is for a send and a receive **in flight at once**, not for a send to get through | present; `TestASendIsNotHeldUpByAReceiveParkedOnTheSameSocket`, `TestAParkedReceiveDoesNotStopConnectOrSubscribeOnTheSameSocket`, `TestAReceiveLoopAndASendLoopRunAtOnce`, `TestADealerSendsWhileItsReceiveIsParked` |
| **A plain call on a held socket waits for the op that holds it.** An op in flight (a send waiting for room, a bind, a device, `ServePair`) holds its socket, and a plain call meanwhile answers `-WEIDA_ZMQ_EAGAIN` with no errno name; the C ABI signals nothing when the socket is released (B-402). Only this package's ops can hold its sockets, and each is counted on the handle while it runs (`Handle.OpStarted`); a plain call that finds the socket held waits in Go for that count to fall and calls again (`Library.Access`), without polling. The `Nowait` calls do not wait: they answer `ErrAgain` | present; `TestAPlainCallWaitsForTheSendThatHoldsTheSocket`, `TestAStreamerDeviceForwardsAndAPlainCallWaitsForIt`, `TestASplitWaitsForASendInFlightToEnd` |
| **`Close` is `zmq_close`**: it ends a receive, a send or a device waiting on the socket with `ErrNotSock` (the library's `_close` raises the take's descriptor), every later call on it is `ErrNotSock`, as libzmq answers, and the handle, the socket's slot under `ZMQ_MAX_SOCKETS`, is released; `Close` itself does not wait. A device ends whichever of its ends (frontend, backend, capture) is closed | present; `TestCloseEndsAReceiveParkedOnTheSocketWithEnotsock`, `TestCloseEndsASendThatHasNoRoomWithEnotsock`, `TestClosingAnyEndOfADeviceEndsItWithEnotsock` (three runs) |
| A steerable proxy obeys its control socket in order: PAUSE holds what arrives, STATISTICS is answered while paused (the test awaits that reply before sending the message the pause must hold), RESUME releases it, TERMINATE ends the device with its counters | present; `TestASteerableProxyPausesResumesReportsAndTerminates` |
| Every method from any goroutine | present; `waits_test.go`, `split_test.go`, the whole package under `go test -race` |
| A context's shutdown ends the waits on its sockets with `ETERM` | absent: the library does not (B-398); a shutdown counts the sockets still open and a wait on one ends when it is closed |

## 5. Security

| Behaviour | Verdict |
| --- | --- |
| ZAP (27/ZAP) needs no callback: a handler is an ordinary `RepSocket` bound to `ZapEndpoint` on the context whose sockets it serves, reading `DecodeZapRequest` and answering with `ZapAllowed` or `ZapRefused` | present; `TestAGoZapHandlerAnswers200AndTheMessageFlows`, `TestPlainWithThisPackageAsTheServer` |
| A 200's user id reaches the server's `Peer.UserID`, its own type, never the routing id | present; `TestAGoZapHandlerAnswers200AndTheMessageFlows`, `TestCurveAuthenticatesBothEndsAndZapSeesTheClientsKey` |
| A refusal (400, 300, 500) stops the connection before any message flows, proved by the message's absence; the server's monitor reports `EventHandshakeFailedAuth` | present; `TestARefusalStopsTheConnectionBeforeAnyMessageFlows` (three runs), `TestARefusedConnectionIsAMonitorEvent` |
| PLAIN without a handler refuses rather than admits | present; `TestPlainWithoutAHandlerRefusesRatherThanAdmits` |
| CURVE authenticates both ends; the handler sees the client's long-term public key | present; `TestCurveAuthenticatesBothEndsAndZapSeesTheClientsKey`, `TestCurveWithThisPackageAsTheServer`, `TestCurveWithLibzmqAsTheServer` |
| `ZMQ_ROUTING_ID` set as an option is what the peer announces and ROUTER addresses | present; `TestARoutingIDSetAsAnOptionIsWhatThePeerAnnounces` |

## 6. Options

Every one of the library's 98 option rows is reachable: `Options()`, `LookupOption(name)`, and
`SocketOptions` / `ContextOptions`. An option this library does not implement **is refused with
`ErrInvalidValue` where the socket or context is made** (or by `Validate`), with the library's own
words naming one of five reasons (`Refusal`: no transport, draft only, deprecated in favour of ZAP,
replaced by a weida-runtime construct, absent), and never silently does nothing; a context option
in `SocketOptions` and a socket option in `ContextOptions` say where they live; `ZMQ_SUBSCRIBE` and
`ZMQ_UNSUBSCRIBE` are applied once the socket exists, every subscription before every
cancellation, and refused for a type without subscriptions. Present; `options_test.go` walks all
98 rows.

| | Python | Go |
| --- | --- | --- |
| Naming | `options.set("ZMQ_SNDHWM", 1000)` | `SocketOptions{"ZMQ_SNDHWM": 1000}`; and the library's own ceilings by their field names (`"max_peers"`, §2) |
| Kinds of value | one `set(name, value)`, the value's type checked at run time | the map's values checked when the options are built: any Go integer for a count, `time.Duration` for a duration, `bool` for a flag, `[]byte`, `string` (a key's Z85), `CurveKey` or `RoutingID` for octets, `string` for text, `nil` for libzmq's sentinel; a value the row does not take is `ErrInvalidValue` saying what it takes |
| Durations | **seconds**, `None` for libzmq's sentinels | `time.Duration`, sent as whole milliseconds (whole seconds for `ZMQ_TCP_KEEPALIVE_IDLE` and `_INTVL`, libzmq's unit, a fraction refused); `nil` for the sentinels |
| `ZMQ_TCP_KEEPALIVE` | `None` or `-1`, `False` or `0`, `True` or `1` | the same in Go (`nil`, `false`, `true`, the integers); a tuning option without the keepalive on is refused where the socket is made |
| Cross-field rules (heartbeat timeout without an interval, PLAIN user without password, CURVE keys without server or server key, an empty domain enforced) | refused at construction | refused where the socket is made and by `Validate()` (`weida_zmq_socket_options_validate`) |
| `ZMQ_LINGER` | `ContextOptions`, seconds; `None` refused | `ContextOptions{"ZMQ_LINGER": d}`; `nil` refused ("finite") |
| Context options | `Context(options=, max_sockets=, worker_threads=, close_budget=)` | `ContextOptions{"ZMQ_MAX_SOCKETS": n, "ZMQ_LINGER": d, "worker_threads": n}` (`worker_threads` replaces the refused `ZMQ_IO_THREADS`) |
| Reading back | absent | absent: the library has no getter beyond the table's binding |

## 7. Deliberate differences from the Python package

| Python | Go | Why |
| --- | --- | --- |
| two surfaces: `weida_zmq` (asyncio) and `weida_zmq.sync` (blocking classes without `split` and `monitor`) | one: every method that waits blocks its goroutine and takes a `context.Context` first, and concurrency is goroutines | a blocked goroutine is Go's future; `test_sync.py`'s cases are the tests of §4 run from goroutines of their own |
| `recv(timeout=)`, `send(message, timeout=)` | the context's deadline; its end is the context's error | Go has one cancellation idiom; the library's own bounds stay options (rule 2) |
| plain calls (`connect`, `subscribe`, `peers`, ...) block while an op holds the socket | the same, with a context, since they may wait (§4); `SocketType()` alone does not | a call that may wait takes a context in Go |
| `socket.close()` is `zmq_close`, `drop()` releases | `Close()` is `zmq_close` and releases the handle | one call keeps libzmq's `ENOTSOCK` for what was waiting and returns the socket's slot; a half has no `zmq_close`, so its `Close` releases (`ErrClosed`, as Python's `drop`) |
| 23 exception classes under `ZmqError` | one `*Error` with `Code`, `Kind`, `Errno`, `Message`, `errors.Is` on code and kind (§3) | Go's errors are values; the class name is the `Kind` |
| `EAGAIN.expired` for the caller's own wait | the context's error, not an `*Error` | the module's convention |
| `SocketOptions.set(name, value)`, a handle | `SocketOptions`, a `map[string]any` read when the socket is made | a Go map literal is Go's keyword arguments; the map is never kept, so one map makes many sockets |
| durations in seconds (floats) | `time.Duration` | Go's durations |
| `split()` returns a tuple, `curve_keypair()` a tuple | two results each | Go's multiple results |
| `async for message in socket`, `for event in monitor` | `Monitor.Events(ctx)`, an `iter.Seq2`; a socket has no iterator | a loop over `Recv(ctx)` is the stream, and a monitor's end is `io.EOF` |
| `CurveKey.__repr__` hides the octets, `hash()` keyed per process | `CurveKey` prints `zmq.CurveKey(redacted)` under every `fmt` verb, `%#v` too; it is a comparable array, so `==` and map keys work | Go's map keys need comparability; `Equal` compares in constant time |
| `Context.current()` | `CurrentContext()`, always `ErrMThread` | a Go program has no ambient reactor |
| `sock.fileno()` | — | refused, §2 |
| an exception survives `pickle`; the GIL released while blocked; the Proactor fallback; `library_path()` | — | no counterpart: a Go error is a value, no goroutine waits in C, the netpoller watches every descriptor, the archive is linked statically |

What the package adds over Python, each from the C ABI (the JavaScript and JVM packages'
additions): `RoutingKeys`, `Subscriptions`, `SubscriberCount`, `AnybodyWants`, `HasPeer`,
`AwaitingReply`, `OwesReply`, `RecvForwarded`, `Refuse`, `Monitor.Resubscribe`,
`DecodeMonitorEvent`, `DecodeProxyStatistics`, `ZapRequest`, `ZapReply`, the library's nine own
options by name, `SocketOptions.Validate`, `Code.String`, `Error.Code`.

## 8. Test evidence

Every case of the Python suite has a Go test, in the tier Python has it in, except the rows of §7
that have no counterpart; the JavaScript and JVM suites' additions are here too. 97 tests, 149
runs: 35 unit, 62 integration. Measured on darwin-arm64 (`develop.sh`, both tiers, uv's cache
holding pyzmq 27.3.0 over libzmq 4.3.5 with CURVE: every run passed, none skipped; again under
`-race`) and in the `go-linux-amd64` and `go-linux-arm64` jobs (the unit tier, and both tiers with
the tier forced to `ci`; the interop tests skip there, no pyzmq).

| Python (JavaScript) | Go |
| --- | --- |
| `test_errors.py` (`errors.test.js`) | `errors_test.go` (7) |
| `test_identity.py` | `identity_test.go` (4) |
| `test_option_table.py` | `options_test.go` (9) |
| `test_surface.py`, `test_shapes.py` | `surface_test.go` (7) |
| `test_convert.py`, `test_values.py` | `values_test.go` (8) |
| `test_messages.py` | `messages_test.go` (12: the round trips per pattern, the nowait calls, a receive whose context ends, two receives sharing a socket, a message arriving as the context ends) |
| `test_sockets.py`, `test_options.py` | `sockets_test.go` (9 in 12 runs: three transports, every type's endpoint surface, the constructors, EFSM, the peer snapshot, the option rows) |
| `test_waits.py`, `test_sync.py`, `test_proactor.py` | `waits_test.go` (10: the parked receive and the send beside it, SNDTIMEO, the plain call queued behind a send, Lazy Pirate, close ending a receive and a send) |
| `test_split.py` | `split_test.go` (8) |
| `test_monitor.py` | `monitor_test.go` (9 in 11 runs: the monitor, the PAIR form, the three devices, a close at each end, `DeviceEnd`) |
| `test_security.py` | `security_test.go` (6 in 8 runs) |
| `test_interop.py` | `interop_test.go` (6 in 38 runs) |
| — | `header_test.go` (2) |

**Against libzmq** (`interop_test.go`, 38 runs): the 32 pairings (REQ/REP, DEALER/ROUTER,
DEALER/REP, REQ/ROUTER, PUSH/PULL, PUB/SUB, XPUB/XSUB, PAIR/PAIR, each with this package as the
initiator and as the responder, binding and connecting), `TestPlainWithThisPackageAsTheServer` (a
ZAP handler in Go authorizing a libzmq client), `TestPlainWithLibzmqAsTheServer` (pyzmq's
`ThreadAuthenticator`), `TestCurveWithThisPackageAsTheServer`, `TestCurveWithLibzmqAsTheServer`,
`TestARepOfThisPackageAnswersALibzmqReq` (a receive parked before libzmq connects). All passed;
nothing disagreed.

Out-pointer reads (a publish's counts, a disconnect's, a device's, a shutdown's number, a peer's
credentials, a routing key's flag) are each a statement after the call, and the tests that read
them run in the `ci` tier of both Linux jobs. Not ported: the Python suite's wall-clock bounds
(`AGENTS.md`; each test keeps what it is about without one), and the tests of a `TypeError` for an
argument of the wrong type, which does not compile.

### 8.1 What a round trip costs

`BenchmarkRoundTrip` in `roundtrip_cost_test.go` (integration tag), the shape of the Python
package's `roundtrip_cost.py` (the median of 2000 REQ/REP round trips after 200 to warm up, both
sockets driven from one goroutine, a context of two worker threads), run on darwin-arm64 (Apple M4
Pro, Go 1.27.4); pyzmq 27.3.0 over libzmq 4.3.5 measured right after it in the same shape. The
machine was not idle (load average 24 to 38 on 12 cores, other builds ran), so the figures are an
upper bound and the ratios are what to read:

| | `zmq` (Go) | pyzmq |
| --- | --- | --- |
| `inproc://`, empty payload | 52.5 µs | 14.3 µs |
| `inproc://`, 1 KiB | 55.4 µs | 15.0 µs |
| loopback `tcp://`, empty payload | 91.4 µs | 100.5 µs |
| loopback `tcp://`, 1 KiB | 102.3 µs | 102.3 µs |

A round trip is four waits (the send op, the receive, the reply's op, the receive), each a cgo
call that finds the result not ready and a park in the netpoller until the reactor's thread raises
the descriptor, so `inproc://` costs those wake-ups where pyzmq stays on one thread inside libzmq;
over loopback `tcp://` the wire dominates and the package is at pyzmq's figure. The JVM package
measured 60 to 65 µs over `inproc://` and 97 to 106 µs over `tcp://` on the same machine
([zmq-jvm.md](zmq-jvm.md) §9.1), the same order.

## 9. Packaging

| Row | Verdict |
| --- | --- |
| The package links `libweida_full.a` with the module's system libraries ([weida-go.md](weida-go.md) §5); a binary that imports several packages of the module links the archive once | present; `cmd/weida-combination` imports every package: `check.sh` checks it needs no weida shared library and defines `weida_version` once, and runs it, `go combination: ok libweida_full <version> (amqp, http, mqtt, nats, weida, zmq)` |
| One archive serves weida and zmq: `zmq.Version()` is `weida.Version()` | present; the combination |
| The combination's zmq part needs no peer: a context, a REQ/REP round trip over `inproc://`, the option table and the record of a refusal read through the same archive | present; `cmd/weida-combination/zmq.go` |
| The CI: `go-linux-amd64` and `go-linux-arm64` find the package by `./...` (no job names it), vet it with and without the `integration` tag, run its unit tier on a push and both tiers on the nightly and a release tag | present; `crates/go/weida/check.sh` |
| macOS | present on arm64 by hand: `develop.sh`, both tiers; no job runs it there |
| Windows | absent: no Windows Go job, and the waits are on POSIX descriptors |

## 10. What is not mapped

| C ABI | Verdict |
| --- | --- |
| `weida_zmq_message_single`, `_total_bytes` | absent: a `Multipart` is built with `_new` and `_add_frame` for every length, and its size is Go's to sum |
| `weida_zmq_endpoint_parse` and its accessors (`_transport`, `_tcp_host`, `_tcp_host_kind`, `_tcp_port`, `_ipc_path`, `_inproc_name`, `_has_wildcard_port`) | absent: `Bind` and `Connect` parse and refuse an endpoint with the library's own kind (`TestEveryFailureOfAnEndpointIsItsOwnKind`); a separate parse is a C caller's, and Python has none |
| `weida_zmq_subscriptions_*`, `weida_zmq_subscription_counts_*`, `weida_zmq_subscription_read_message_form`, `_write_message_form`, `weida_zmq_peer_subscriptions`, `weida_zmq_upstream_share` | absent: the library's own subscription table, for an XPUB/XSUB written in C; a socket's subscriptions are `Subscriptions`, and Python has none |
| `weida_zmq_routing_key_generated`, `_from_wire` | absent: routing keys are read from a ROUTER (`RoutingKeys`), never made by a caller |
| `weida_zmq_monitor_event_encode`, `weida_zmq_proxy_statistics_encode`, `weida_zmq_steer_parse` | absent: the encoders of what the library itself sends; the package decodes them |
| `weida_zmq_socket_options_set_*` (the typed setters of libzmq's rows), `_validate_for`, `_security`, `_message_limits`, `_subscription_limits`, `_authorizes`, `_next_reconnect_ivl_ms`, `weida_zmq_security_*`, `weida_zmq_option_find`, `_honoured_binding` | present through `_set` and `_set_bytes` by libzmq's name and the option table; the derived values are the library's to apply |
| `weida_zmq_curve_secret_key_parse`, `_secret_key_to_z85` | present through `CurveKey`: one type for both halves of a pair, read and written with the public functions, whose octets are the same |
| `weida_zmq_zap_name`, `_version`, `_status_parse`, `_status_is_allowed` | present through `DecodeZapRequest`, `DecodeZapReply` and `ZapReply.Allowed` |
| `weida_zmq_poll` | refused (§2): the netpoller waits |

## 11. Sources

`crates/go/weida/zmq/` (`cgo.go`, `errors.go`, `values.go`, `identity.go`, `options.go`,
`zap.go`, `context.go`, `sockets.go`, `port.go`, `tables.go`, `monitor.go`, `devices.go`, the
tests, `testdata/pyzmq_peer.py`); `crates/go/weida/internal/` (its `README.md`: the package
contract; `wait.go`, `record.go`, `handle.go`, `values.go`); `crates/go/weida/include/weida_zmq.h`
and `weida_zmq_go.h`; `crates/go/weida/cmd/weida-combination/`; `crates/go/weida/check.sh`,
`develop.sh`; [zmq-c.md](zmq-c.md), [../c/zmq.md](../c/zmq.md), [zmq-py.md](zmq-py.md),
[zmq-js.md](zmq-js.md), [zmq-jvm.md](zmq-jvm.md), [zmq-beam.md](zmq-beam.md),
[mqtt-go.md](mqtt-go.md), [weida-go.md](weida-go.md), [zmq.md](zmq.md).
