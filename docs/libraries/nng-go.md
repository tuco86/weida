# NNG for Go (`crates/go/weida/nng`, against the C ABI `libweida_nng` and the Python package `weida_nng`) — feature parity

## 1. What a row means

The package `nng` of the Go module `git.doodleshnookie.net/tuco86/weida/crates/go/weida`
(imported as `.../crates/go/weida/nng`) is cgo over `weida_nng.h`, linking the functions of
`libweida_nng` from `libweida_full.a`, the archive every package of the module links
([weida-go.md](weida-go.md)): the Scalability Protocols of `crates/nng/weida-nng` for Go, over
its C ABI ([nng-c.md](nng-c.md), [../c/nng.md](../c/nng.md)). It has two references, and every
row is read against both:

- the **C ABI**: every function of `weida_nng.h` is mapped here or has a row in §11 saying why
  not;
- the **Python package** `weida_nng` ([nng-py.md](nng-py.md)), which is the API reference: its
  classes, methods and options are here in Go's idiom (a `context.Context` first on every method
  that waits, `Close() error` on every handle type, `*Error` with sentinels and `errors.Is`, a
  struct for keyword arguments, `iter.Seq2` for the pipe-event stream), and every deliberate
  difference is a row of §8.

The protocol-level parity against NNG itself is [nng.md](nng.md) and is not repeated. The
JavaScript, JVM and BEAM packages ([nng-js.md](nng-js.md), [nng-jvm.md](nng-jvm.md),
[nng-beam.md](nng-beam.md)) took the same decisions where Go has the same reasons, and this
document says where. Verdicts are **present** (with the test), **refused** (with the reason) or
**absent** (with the reason); there is no "partial".

The infrastructure the package shares with the root package `weida` and the other protocol
packages (handles, waits in Go's netpoller, the record of a failure, request queues, the PEM TLS
helpers, values crossing cgo) is `crates/go/weida/internal`; its `README.md` is the package
contract. It holds here unless a row below says otherwise. The package's layout, conventions,
test style and this document's shape are the reference package `mqtt`'s
([mqtt-go.md](mqtt-go.md)).

The tests are in the package: 55 in the unit tier (`errors_test.go`, `options_test.go`,
`values_test.go`, `surfaces_test.go`: the error vocabulary, the options and the option table,
values and TLS terms, the method sets and the context; no file, no OS socket, no process) and 89
in the integration tier, build tag `integration` (`sockets_test.go`, `contexts_test.go`,
`lifecycle_test.go`, `pipes_test.go`, `raw_test.go`, `refusals_test.go`, `tls_test.go` between two
sockets of this package over `tcp://`, `tls+tcp://`, `ipc://` and `inproc://`;
`interop_test.go`, six against the NNG C library; `header_test.go`, which reads the header). No
test has a time limit and none asserts a wall-clock bound (`AGENTS.md`); go test's `-timeout` is
the hang guard. Go collects a handle no live code refers to, and a collected socket closes, so
every test holds what it uses until it ends (`held` in `helpers_test.go` registers its `Close`
with the test), the lesson of the BEAM package's tests ([nng-beam.md](nng-beam.md) §5).

**Which peer for the interop.** The NNG C library through **pynng 0.9.0 over NNG 1.11.0**, the
peer of the Python, JavaScript, JVM and BEAM suites, run as a subprocess: `interop_test.go` runs
`testdata/pynng-peer.py` (the JavaScript package's `test/integration/pynng-peer.py`, one scenario
per run) under `uv run --offline --no-project --with pynng python`. `--offline` keeps the suite
off the network: pynng comes from uv's cache, which `uv run --no-project --with pynng python -c
"import pynng"` fills. Where uv or a cached pynng is absent (the CI, plan README §5 answer 4),
every interop test skips naming that command. The versions are asserted, not assumed
(`TestTheCLibraryIsTheOneThisTestClaims`); the pynng version is not pinned, as in Python.

### 1.1 How the package is built

| File | What it holds |
| --- | --- |
| `cgo.go` | the package documentation, the cgo preamble (`-lweida_full` and the system libraries, `weida_nng_go.h`), `Version`, `lib`, `rec`, `check`, the value helpers |
| `errors.go` | `Code` and its 28 constants, `Kind` and its 27, `Error`, one sentinel per code |
| `values.go` | the constants, `Protocol`, `Role`, `Broadcast`, `Message`, `PipeInfo`, `Scope`, `Option`, `Options`, `OptionNamed`, `RequireHonoured` |
| `options.go` | `SocketOptions`, `EndpointOptions`, `AuthMode`, `TLS`, `ContextConfig` |
| `context.go` | `Context` |
| `socket.go`, `kinds.go` | the surface every socket type has, written once over a table per socket type and context type of the type's C functions |
| `sockets.go`, `raw.go` | the eleven socket types and their methods, the three context types; `RawSocket`, `Device` |
| `pipes.go` | `PipeEvents`, `PipeEvent` |

The C ABI writes the surface of every socket type once per type (`weida_nng_<t>_socket_dial`,
`..._listen`, `..._pipe_infos`, ...: docs/c/nng.md, "Decisions this mapping took"). The package
writes it once: `socket.go`'s `socket`, which every socket type embeds, calls the type's
functions through a table (`kinds.go`: one `socketKind` per socket type and one `ctxKind` per
context type, each entry a one-line call of the type's `go_nng_<name>` wrapper, nil where the
protocol has no such function). The Go types' method sets are NNG's direction table, so a table
entry a protocol lacks is never called. Every fallible C function is called through its
`go_nng_<name>` wrapper of `include/weida_nng_go.h`, which passes `timeout_ms = 0` and copies the
thread-local record of a failure into Go's memory in the same cgo call. What a call hands out and
the package only reads (a message's bytes, a pipe's facts, a dialler's URL, a subscriptions
snapshot, a broadcast's counts, the options read back, the option table) is copied into Go values
in the call that made it and dropped. A value the package builds (socket options with their TLS
terms, endpoint options, a context configuration, a raw message) is built from all of its fields
for the call that needs it and dropped after it. Each value read through an out-pointer is read
in a statement after the call that wrote it.

## 2. Functions

| C ABI | Go (`nng`) | Python | Verdict |
| --- | --- | --- | --- |
| `weida_nng_context_config_*`, `_owned_with`, `_drop` | `NewContext(*ContextConfig)` (`MaxSockets`, `WorkerThreads`, `CloseBudget *time.Duration`; nil and zero values are the library's defaults), `(*Context).Close()` | `Context(max_sockets=, worker_threads=, close_budget=)` | present; `TestAContextReadsItsConfigurationBack`, `TestTheDefaultsAreTheLibrarys`, `TestTheCountsAreNotNegative`, `TestANegativeCloseBudgetIsRefusedNotAPanic` |
| `weida_nng_context_owned` | `NewOwnedContext(workerThreads int)`: 0 is the library's refusal, `ErrInvalidValue` | `Context.owned(**kw)` | present; `TestOwnedIsTheConstructorWithItsWorkerThreads`, `TestAContextOfNoWorkerThreadsIsRefusedByTheLibrary` |
| — | `CurrentContext()` (`ErrState`), `SharingContext(other)` (`ErrNotSup`) | `Context.current()`, `Context.sharing(other)` | present, refused as in Python; `TestTheAmbientReactorIsAbsent`, `TestSharingAReactorIsRefusedWithAReason` |
| `weida_nng_context_socket_count`, `_is_closed`, `_max_sockets`, `_worker_threads`, `_close_budget_us`, `_max_inproc_name_bytes` | `SocketCount()`, `Closed()`, `MaxSockets()`, `WorkerThreads()`, `CloseBudget()`, `MaxInprocNameBytes()`; the configuration copied out when the context is made | `Context` properties | present; `TestAContextReadsItsConfigurationBack`, `TestAShutdownReportsTheSocketsStillOpenAndRefusesNewOnes` |
| `weida_nng_context_shutdown` and its op | `(*Context).Shutdown(ctx) (int, error)`: the sockets still open when the budget ran out; consumes the handle (R6); a second call answers the first's number (`ErrClosed` while the first still waits); a socket made afterwards is `ErrObjectClosed` (kind `ECLOSED`) | `await ctx.shutdown()`, `sync.Context.shutdown()` | present; `TestAShutdownReportsTheSocketsStillOpenAndRefusesNewOnes`, `TestAShutdownWithEverySocketClosedReportsNone`, `TestAClosedContextHasNoShutdownLeft`, the combination |
| the eleven `weida_nng_<t>_socket_new` | `NewReqSocket`, `NewRepSocket`, `NewPushSocket`, `NewPullSocket`, `NewPubSocket`, `NewSubSocket`, `NewPair0Socket`, `NewPair1Socket`, `NewSurveyorSocket`, `NewRespondentSocket`, `NewBusSocket`, each `(c *Context, options *SocketOptions)` (nil options are NULL, the defaults) | the eleven classes | present; `TestTheProtocolNamesAndStrings`, every test of `sockets_test.go` |
| `_dial`, `_dial_with` and the dial op | `Dial(ctx, url, *EndpointOptions) (string, error)`: returns once the peer's protocol header arrived, with the URL; the dialler handle is dropped (it keeps redialling) | `dial(url, options)` | present; every exchange, `TestADiallerTakesEndpointOptionsToo`, `TestAWrongProtocolPairingIsRefusedByTheDial`, `TestNothingListeningIsARefusedConnection` |
| `_listen`, `_listen_with` and the listen op | `Listen(ctx, url, *EndpointOptions) (string, error)`: the endpoint actually bound | `listen(url, options)` | present; `TestAWildcardListenReportsThePortItGot`, `TestAListenerWithAReceiveLimitOfItsOwnEndsAConnectionThatExceedsIt`, `TestASecondListenerOnOneAddressIsInUse` |
| `_dial_nonblocking` | `DialNowait(url) (string, error)` | `dial_nowait` | present; `TestADialThatDoesNotWaitFindsItsPeerLater`, `TestARefusedTransportCarriesTheReasonAndItsNNGName` |
| `_pipe_count`, `_pipe_infos`, `weida_nng_pipe_infos`, `weida_nng_pipe_info` | `PipeCount()`, `Pipes() ([]PipeInfo, error)`, a snapshot in id order: `ID`, `Role` (`RoleDial`, `RoleListen`), `Peer` (`Protocol`, 0 when the handshake did not tell), `URL`, `LocalAddr`, `RemoteAddr`, `UID`, `GID`, `PID` (`*uint32`, nil off `ipc://`), `TLSVerified` (`*bool`, nil off `tls+tcp://`), `TLSCommonName`, `TLSAltNames` | `pipe_count`, `pipes()`, `PipeInfo` | present; `TestAPipeSaysWhoItIsAndWhereItGoes`, `TestAnIPCPipeCarriesThePeerCredentialsTheKernelReported`, `TestThePipesOfASocketAreASnapshotInIDOrder`, `TestAListenerThatAsksForAClientCertificateSeesIt` |
| `_protocol` | `Protocol() Protocol` (`String()` is `"req"`, `"pair0"`, ...) | `protocol` | present; `TestTheProtocolNamesAndStrings` |
| `_close`, `_drop` | `CloseSocket()` (`nng_close`: every wait ends `ErrObjectClosed`), `Close()` (releases the handle, its gate first) | `close()`, `drop()` | present; `TestAClosedSocketSaysSoRatherThanHanging`, `TestAClosedSocketSaysSoOnEveryCallThatWaits`, `TestACloseEndsTheWaitOfABlockedGoroutineWithClosed`, `TestAClosedHandleRefusesUseWithClosed`; a deliberate difference, §8 |
| `_send` and the send op (REQ, REP, PUSH, PAIR v0/v1, SURVEYOR, RESPONDENT) | `Send(ctx, body []byte) error` | `send(body)` | present; every exchange |
| `_try_send` (PUSH, PAIR v0/v1) | `SendNowait(body) error`, `ErrTimedOut` when no peer can take it now | `send_nowait` | present; `TestWorkReachesAPullerAndAPushWithoutOneTimesOut`, `TestAPairTalksBothWays`, `TestAMessageTakenByACanceledReceiveIsReadByTheNextOne` |
| `_send` of PUB and BUS (two out-parameters) | `Send(body) (Broadcast, error)`, never waiting, so without a context | `send`, `send_nowait` → `Broadcast` | present; `TestASubscriberIsSentOnlyWhatItAskedFor`, `TestAPublicationWithNoSubscriberReachesNobodyAndSucceeds`, `TestABusMessageReachesEveryDirectlyConnectedPeer` |
| `_recv`, `_recv_fd` | `Recv(ctx) ([]byte, error)` | `recv()` | present; every exchange, `TestACanceledReceiveLeavesTheSocketUsable`, `TestAReceiveWhoseContextEndedLosesNothing`, `TestTwoGoroutinesMayUseOneSocketAtOnce` |
| `_recv` at timeout 0 (PULL, SUB, PAIR v0, BUS) | `RecvNowait() ([]byte, error)`, `ErrWouldBlock` (kind `EAGAIN`) when nothing is queued | `recv_nowait` | present; `TestAReceiveThatWouldBlockIsNNGsEAGAIN`, `TestTwoGoroutinesMayUseOneSocketAtOnce`, `TestARawPubSendsToEveryPipeOrAllButOne` |
| `weida_nng_sub_socket_subscribe`, `_unsubscribe`, `_subscriptions`, `weida_nng_subscriptions`, `_discarded` | `Subscribe(prefix)`, `Unsubscribe(prefix)` (`ErrNoEnt` for a prefix not held), `Subscriptions() ([][]byte, error)`, `Discarded()`; and `SocketOptions.Subscribe` | the same | present; `TestASubscriberIsSentOnlyWhatItAskedFor`, `TestSubscriptionsAreHeldUntilCanceled`, `TestAPublicationFromTheCLibraryIsFilteredByThisSubscriber` |
| `_dropped` (REP, RESPONDENT), `_discarded_late` (SURVEYOR), `_dropped_over_ttl` (PAIR v1) | `Dropped()`, `DiscardedLate()`, `DroppedOverTTL()` | the same | present; `TestTheCountersTheLibraryKeepsStartAtZero` |
| `_resend_time_us` (REQ), `_survey_time_us` (SURVEYOR), `_max_ttl` (PAIR v1) | `ResendTime()`, `SurveyTime()`, `MaxTTL()` | — | present, an addition (as JavaScript's and the JVM's; Python's §6 lists them absent); `TestTheReadingsOfTheProtocolsAreTheOptionsInForce` |
| `weida_nng_<c>_ctx` (REQ, REP, SURVEYOR, RESPONDENT), `_context` | `Context()` → `*ReqContext`, `*ReplyContext` (REP and RESPONDENT), `*SurveyContext`: `ID()`, `Send(ctx, body)`, `Recv(ctx)`, `Close()` (`nng_ctx_close`) | `context()`, the same three classes | present; `contexts_test.go` (all), `TestAContextObjectIsNamedAndCounted`, `TestACanceledReceiveOnAContextLeavesItUsable`, `TestClosingAContextEndsItsWaitWithClosed` |
| `_implicit_context` | `ImplicitContext()` | — | present, an addition (as JavaScript's and the JVM's); `TestTheImplicitContextIsTheOneTheSocketsOwnSendAndRecvUse` |
| `weida_nng_raw_socket` (`_open`, the endpoint surface, `_recv`, `_send`, `_send_to`, `_send_to_all`, `_send_to_all_excluding`) | `NewRawSocket(c, Protocol, *SocketOptions)`: `Send(ctx, Message) (uint32, error)` (the pipe the protocol chose), `SendTo(ctx, pipe, Message)`, `SendToAll(Message) (Broadcast, error)`, `SendToAllExcluding(pipe, Message)`, `Recv(ctx) (uint32, Message, error)` | `RawSocket`, `recv()` → `(pipe, Message)` | present; `raw_test.go` (all eight) |
| `weida_nng_device` and its op | `Device(ctx, first, second *RawSocket) (forwarded, dropped uint64, err error)`; ctx ending stops the forwarding | `device(first, second)` → `(forwarded, dropped)` | present; `TestADeviceForwardsARequestAndItsAnswerBetweenTwoRawSockets`, `TestADeviceRefusesProtocolsThatDoNotPair`, `TestADeviceStopsWhenItsContextEnds` |
| `weida_nng_pipe_queue`, `weida_nng_pipe_event`, `_notify`, `_set_bound_ms`, `_dropped` | `PipeEvents(bound) (*PipeEvents, error)`: `Serve(ctx) iter.Seq2[*PipeEvent, error]`, `SetBound(d)`, `Dropped()`, `Close()`; `PipeEvent`: `Kind()` (`AddPre`, `AddPost`, `RemPost`), `Pipe()`, `Answered()`, `Accept()`, `Reject(cause)`, `Close()` (§5) | `pipe_events(bound=)`, `PipeEvents`, `PipeEvent` | present; `pipes_test.go` (the eleven tests of the gate), the combination |
| `weida_nng_socket_options` (19 setters, `_set_tls`, `_validate`, the getters) | `SocketOptions` (§6), `Validate()`, `Resolved()` (validated and read back from the library) | `SocketOptions(**kw)` | present; `options_test.go` (all) |
| `weida_nng_socket_options_validate_for` | every socket validates its options for its protocol when it opens | — | present by construction (the library runs it in `_new`); `TestABufferAProtocolDoesNotHaveIsRefusedWhenTheSocketOpens` |
| `weida_nng_endpoint_options_new`, `_with_recv_max_size`, `_drop` | `EndpointOptions{RecvMaxSize *uint64}` (nil the socket's, 0 unlimited) | `EndpointOptions(recv_max_size=)` | present; `TestAListenerWithAReceiveLimitOfItsOwnEndsAConnectionThatExceedsIt`, `TestAnUnlimitedEndpointIsZero`, `TestADiallerTakesEndpointOptionsToo` |
| `weida_nng_tls_config` (`_new`, `_set_auth_mode`, `_set_ca_pem`, `_set_cert_pem`, `_set_key_pem`, `_set_server_name`, `_validate`, `_drop`) | `TLS{CA []*x509.Certificate, CAPEM, CAFiles, Certificate *tls.Certificate or CertificatePEM and KeyPEM, ServerName, AuthMode}`, `(*TLS).Validate(listening bool)`; `AuthRequired` (the zero value), `AuthOptional`, `AuthNone`; the certificates and key turned into PEM by `internal.AnchorsPEM` and `IdentityPEM` | `Tls(ca, cert=, key=, server_name=, auth_mode=)`, `AuthMode` | present; `tls_test.go` (all seven), `values_test.go`'s TLS tests |
| `weida_nng_message_from_parts`, `_header`, `_body`, `_drop` | `Message{Header, Body []byte}`, `Equal`; built from parts for each raw send and copied out of each raw receive | `Message(body, header=)` | present; `TestAMessageIsAHeaderAndABody`, `TestAMessageRoundTripsThroughTheLibrary`, `TestAMessageGoesOutHeaderFirst` |
| `weida_nng_option_count`, `_name`, `_scope`, `_is_honoured`, `_honoured_by`, `_note`, `_check`, `_lookup`, `_require_honoured` | `Options() []Option` (the 50 rows: `Name`, `Scope`, `Honoured`, `Note`, `Refusal`, `HonouredBy`), `OptionNamed(name)`, `RequireHonoured(name)` | `OPTIONS`, `option()` | present; `TestTheOptionTableAnswersForEveryNameItCarries`, `TestTheTableIsTheLibrarysFiftyRowsHonouredAndRefused`, `TestANameNNGDoesNotHaveIsNotInTheTable`, `TestARefusedOptionSaysWhy`; `RequireHonoured` an addition |
| `weida_nng_protocol_count`, `_at` | `Protocols() []Protocol` (the library's order), `ProtocolNamed(name)`; the constants `ProtocolPair0` .. `ProtocolBus` | `PROTOCOLS` | present; `TestTheProtocolNamesAreTheElevenTheLibraryHas`, `TestTheProtocolConstantsAreTheWireValues`, `TestEveryProtocolOfTheHeaderHasAName` |
| `weida_nng_version`, `weida_nng_strerror` | `Version()`, `Code.String()` | `version()` | present; `TestEveryCodeMatchesItsSentinel`, `TestAnUnknownCodeIsAnUnknownError`, the combination |
| `weida_nng_last_error_message`, `_condition` | not called by the package: the generated `go_nng_<name>` wrapper reads them in the cgo call that failed, into the `*Error`'s `Message` and `Condition` | read by `_errors.error` | present by construction; `TestARefusedTransportCarriesTheReasonAndItsNNGName`, `TestTheABICodesAreNotConfusedWithAnEarlierFailure` |
| the constants (R7) | Python's ten: `DefaultMaxSockets`, `DefaultMaxPipes`, `DefaultRecvMaxSize`, `MaxQueueDepth`, `NNGMaxTTL`, `SpecMaxTTL`, `MaxAddrLen`, `DefaultCloseBudget`, `DefaultSurveyTime`, `DefaultResendTime` (durations as `time.Duration`); and `DefaultHandshakeTimeout`, `PipeQueueCapacity`; the enumerations as typed constants (`Protocol`, `Role`, `Scope`, `AuthMode`, `PipeEventKind`, `Code`) | the ten | present; `TestTheDefaultsAreTheLibrarysOwnNumbers`, `TestEveryStatusCodeOfTheHeaderHasAKind`, `TestTheAuthModesAreTheLibrarysConstants` |
| the `_fd` functions, `weida_nng_poll` | not exposed: a waiting goroutine parks in Go's netpoller on a duplicate of the handle's descriptor (§4) | `fileno()` on each handle | refused: a goroutine waits by blocking, not on a descriptor |
| the ops (`*_op`) | not exposed: a method starts its op, waits, and drops it with `defer` | `Op`, internal | refused: an op is the C caller's way to wait |

Every handle type (`Context`, the twelve socket types, the three context types, `PipeEvents`,
`PipeEvent`) has `Close() error`, which releases its handle at once; a second `Close` does
nothing, and one never closed is released by `runtime.AddCleanup` once it is unreachable. A call
holds the handle's read lock for its C call only and a closed handle answers `ErrClosed` without
calling C; closing a handle ends the waits parked on it, in any goroutine, with `ErrClosed`. A
socket's `Close` closes its gate first (a queue dropped while installed would reject every new
pipe); a context keeps the socket it was opened on reachable, and a gate the socket it gates.
Present; `TestEveryHandleTypeHasClose`, `TestAClosedHandleRefusesUseWithClosed`,
`TestAClosedContextRefusesASocketWithClosed`, `TestACloseEndsTheWaitOfABlockedGoroutineWithClosed`,
`TestClosingAContextEndsItsWaitWithClosed`, `TestAClosedSocketClosesItsGateFirst`.

## 3. Errors

A failure is an `*Error`:

- `Code`: the library's positive code as a `Code`, the 23 variants named for the C constants
  (`CodeState`, `CodeTimedOut`, `CodeObjectClosed`, ..., `CodeSysErr`), then the ABI's
  `CodeAgain`, `CodeIntr`, `CodeInval`, `CodeClosed`, `CodePanic`; its `String()` is
  `weida_nng_strerror`;
- `Kind`: what failed, **the name of the Python package's exception class for it**, which is
  NNG's errno: `KindESTATE`, `KindETIMEDOUT`, `KindEPEERAUTH`, ... (23), `KindInvalidArgument`,
  `KindClosed`, `KindPanic` for the ABI's own codes, and `KindNngError` for a code this package
  does not know;
- `Message`: the library's text without its `NNG_E...: ` prefix (Python's `cause`), the code's
  description when it has none;
- `Condition`: NNG's name for the failure (`"NNG_ESTATE"`), empty for the ABI's own codes and a
  failure the package found itself (Python's `condition`);
- `Cause`, which `Unwrap` returns: for a dial the gate refused because its loop went away, why
  (§5, Python's `__cause__`).

`Error()` is the library's text again, `weida_nng: NNG_ESTATE: no request is outstanding`.
`errors.Is` matches an `*Error` against the sentinel of its code (`ErrState` .. `ErrSysErr`,
`ErrAgain`, `ErrIntr`, `ErrInval`, `ErrClosed`, `ErrPanic`: one per code, the module's
convention) and against its `Kind`: Python's `except weida_nng.ESTATE` is
`errors.Is(err, nng.KindESTATE)`. The mapping is Python's `_errors`: the 19 variants NNG names
as NNG names them, the four named like ABI codes as NNG's names (`WEIDA_NNG_EOBJECT_CLOSED`
`ECLOSED`, `_EINVALID_VALUE` `EINVAL`, `_EWOULD_BLOCK` `EAGAIN`, `_EINTERRUPTED` `EINTR`), and
the ABI's `EAGAIN` `ETIMEDOUT`, `EINTR` `EINTR`, `EINVAL` `InvalidArgument`, `ECLOSED` `Closed`,
`EPANIC` `Panic`. Python fails its import on a `WEIDA_NNG_E*` constant with no class; here every
constant is named in `errors.go`, so one the library removes fails the build, and
`TestEveryStatusCodeOfTheHeaderHasAKind` reads the header and holds every one to a kind and a
sentinel, so one it adds fails the integration tier. Present; `errors_test.go` (all fourteen),
`header_test.go`, every refusal of `refusals_test.go`.

A `RecvNowait` with nothing queued is NNG's `EAGAIN` (`ErrWouldBlock`, condition `NNG_EAGAIN`),
and a socket's `RecvTimeout` or `SendTimeout` running out is the library's `ETIMEDOUT`
(`ErrTimedOut`); the caller's own wait giving up is not an `*Error` but its context's error
(`context.Canceled`, `context.DeadlineExceeded`), the module's convention (`TestAStalledReceiveBecomesAnErrorRatherThanAHang`,
`TestAReceiveWhoseContextEndedLosesNothing`). A value the package refuses itself (a string with a
NUL in it, a negative duration or count, a nil context or socket, a protocol or `AuthMode` it does
not have, a TLS identity given twice) is `ErrInval` (kind `InvalidArgument`) with a message naming
the argument, before anything reaches C (`TestANegativeValueIsRefusedNamingIt`,
`TestTheABICodesAreNotConfusedWithAnEarlierFailure`, `TestASocketNeedsAContext`). A refusal of the
library is its own code and text: `ErrInvalidValue` for a value no configuration can hold,
`ErrNotSup` naming the NNG option a protocol does not have.

## 4. Waiting

| Behaviour | Verdict |
| --- | --- |
| No goroutine blocks in C: every C call passes `timeout_ms = 0`, and a call that would block parks in Go's netpoller on a duplicate of the handle's descriptor: the op's for a send, a dial, a listen, a raw send, a device and a shutdown (`internal.Library.Wait`), a socket's or a context's `_recv_fd` for a receive (`internal.Take`), the queue's for the gate (`internal.Queue`) | present by construction; every integration test past its first `EAGAIN` |
| Every method that waits takes a `context.Context` first: `Dial`, `Listen`, `Send`, `Recv` (sockets and contexts), `RawSocket.SendTo`, `Context.Shutdown`, `Device`, `PipeEvents.Serve`; what never waits does not (`DialNowait`, `SendNowait`, `RecvNowait`, PUB's and BUS's `Send`, `SendToAll`, `Pipes`, `PipeEvents`, `CloseSocket`) | present; `TestWhatNeverWaitsIsAPlainMethodAndTheRestTakeAContext` |
| When the context ends the method attempts once more, returns that attempt's result when it succeeded and the context's error otherwise, and drops the op: a send not yet queued is withdrawn, a dial or listen stops, a device stops | present; `TestACanceledReceiveLeavesTheSocketUsable`, `TestADeviceStopsWhenItsContextEnds` |
| A receive whose context ends loses nothing, on every protocol: the take stays in flight in the library's handle and the next receive continues it, and a message taken in the last attempt is the receive's result (Python's kept-message buffer, [nng-py.md](nng-py.md) §9.3, is not needed: no message is ever taken without being returned) | present; `TestAMessageTakenByACanceledReceiveIsReadByTheNextOne`, `TestAReceiveWhoseContextEndedLosesNothing`, `TestACanceledReceiveOnAContextLeavesItUsable` |
| A context that already ended tries once and does not wait | present; `TestAnEndedContextTriesOnceAndDoesNotWait` |
| Two goroutines may use one socket at once: a receive parked on a socket does not hold it against a send; a goroutine blocked in a receive does not stop another | present; `TestTwoGoroutinesMayUseOneSocketAtOnce`, `TestAGoroutineBlockedInAReceiveDoesNotStopAnother`, `TestTwoGoroutinesRunTwoTransactionsOnOneSocketAContextEach` |
| Closing a handle ends the waits on it with `ErrClosed` (B-403: as in JavaScript, the JVM and the mqtt package, where Python and BEAM let such a wait outlive the drop); `CloseSocket` ends them with the library's `ErrObjectClosed` | present; `TestACloseEndsTheWaitOfABlockedGoroutineWithClosed`, `TestClosingAContextEndsItsWaitWithClosed`, `TestAClosedSocketSaysSoOnEveryCallThatWaits` |
| A `Close` that comes while a wait on the handle is waking does not deadlock: `internal` ends a park by a read deadline, not by closing its descriptor under the handle's lock (found by this package's tests, fixed in `internal` for every package, commit d26f16f on `main`) | present; `TestAClosedSocketClosesItsGateFirst`, `internal`'s `TestClosingTheHandleWhileAWaitAttemptsDoesNotDeadlock` |

## 5. Pipe events: the gate

| Behaviour | Verdict |
| --- | --- |
| The library's `PipeCallback` is the pipe-event queue (docs/c/nng.md, "The pipe-event queue"), here `internal.Queue` as the module's request queues are (the mqtt package's authenticator): `socket.PipeEvents(bound)` installs it on the socket (`_notify`) and returns the gate; the caller ranges over `Serve(ctx)` in a goroutine of its own, so the queue is served while dials and listens wait, and answers each `AddPre` question with `Accept()` or `Reject(cause)`, in the loop body or from another goroutine; `AddPost` and `RemPost` are told (their events are answered already) | present; `TestAnAddPreQuestionIsAnsweredAndThePipeIsToldOfAfterwards`, `TestAnAnswerMayComeFromAnotherGoroutine`, the combination |
| A rejected pipe never becomes one: the dial fails with `ErrPeerAuth` whose text is the cause given to `Reject` | present; `TestARejectedPipeNeverBecomesOneAndTheDialSaysWhy` |
| A question nobody answers is rejected by the library when its bound runs out (`bound` 0 is `DefaultHandshakeTimeout`, the Python default; `SetBound` changes it for later questions); an unanswered question never hangs | present; `TestAQuestionNobodyAnswersRejectsThePipeWhenItsBoundRunsOut` |
| An `AddPre` event is answered once: a second answer, or an answer to a told event, is `ErrClosed`; `Answered()` says which | present; `TestAnEventAnswersOnce` |
| The loop going away fails the gate closed: a loop that breaks or returns holding an unanswered question, panics, or whose context ends closes the queue, so the question it held is rejected (with a text naming why) and every later pipe too, and the dial's `ErrPeerAuth` carries `Cause`: `ErrPipeEventsStopped`, `ErrPipeEventsPanicked`, or the context's cause (`context.Cause`) | present; `TestALoopThatStopsUnansweredRejectsWithItsCause`, `TestALoopWhoseContextEndsIsTheCause` |
| A socket has one gate until it is closed (another is `ErrState`); a gate is served by one loop (another `Serve` yields `ErrInval`); `Close()` removes the gate from its socket, then drops the queue, which ends the loop without an error, and later pipes enter unasked; the socket's `Close` closes its gate first | present; `TestASocketHasOneGateUntilItIsClosed`, `TestAGateIsServedByOneLoop`, `TestClosingTheGateEndsAWaitingLoopAndAdmitsLaterPipes`, `TestAClosedSocketClosesItsGateFirst` |

## 6. Options

`SocketOptions` is a struct of Python's nineteen keywords and `tls` as fields. The zero value of
every field is the library's default; a pointer is used only where none and zero differ, as in
the mqtt package: `RecvMaxSize *uint64` (0 is unlimited), `SendDepth`, `RecvDepth *int` (0 is a
rendezvous, nil the protocol's own), `SendTimeout`, `RecvTimeout *time.Duration` (nil waits
forever, NNG's default), `ReconnectMin`, `SurveyTime *time.Duration` (0 a value of its own). The
bounds whose 0 the library refuses (`MaxPipes`, `MaxAddresses`, `MaxPipesPerPeer`,
`MaxTLSHandshakes`, `HandshakeTimeout`, `MessageTimeout`, `IdleTimeout`, `ResendTime`, `MaxTTL`)
and `ReconnectMax` (whose default is 0) take 0 as the default. `NoSubPreferNew` is inverted so
that the zero value is Python's `sub_prefer_new=True`. Durations are `time.Duration`, rounded to
whole milliseconds. The options are judged where they are built: `Validate()` builds them with
every setter and the TLS terms and runs `weida_nng_socket_options_validate`, every socket does
the same when it opens (and the library validates them for its protocol), and `Resolved()`
returns them as the library holds them, every default filled in, so no default is typed twice
(Python reads its attributes back the same way).

| Python keyword | Go field | Verdict |
| --- | --- | --- |
| `recv_max_size`, `send_depth`, `recv_depth` | `RecvMaxSize *uint64`, `SendDepth`, `RecvDepth *int` | present; `TestEveryOptionIsReadBackAsWritten`, `TestZeroIsAValueWhereNoneAndZeroDiffer`, `TestRecvMaxSizeIsSettablePerSocketAndBoundsAPeersDeclaration` |
| `send_timeout`, `recv_timeout`, `reconnect_min`, `survey_time` (seconds) | `*time.Duration` | present; `TestAStalledReceiveBecomesAnErrorRatherThanAHang`, `TestAStalledSendBecomesAnErrorRatherThanAHang`, `TestMillisecondsRoundNotTruncate` |
| `reconnect_max`, `handshake_timeout`, `message_timeout`, `idle_timeout`, `resend_time` (seconds) | `time.Duration`, 0 the default | present; `TestTheConnectionBoundsDefaultToTheLibrarysOwnAndAreSettable`, `TestTheReadingsOfTheProtocolsAreTheOptionsInForce` |
| `max_pipes`, `max_addresses`, `max_pipes_per_peer`, `max_tls_handshakes`, `max_ttl` | `int`, 0 the default | present; `TestEveryOptionIsReadBackAsWritten`, `TestAnImpossibleConfigurationIsRefusedAtConfigurationTime` |
| `sub_prefer_new=True` | `NoSubPreferNew bool` | present, inverted; `TestTheDefaultsAreTheLibrarysOwnNumbers` |
| `subscribe` (a prefix or a list) | `Subscribe [][]byte`, subscribed in order when a SUB opens; any other socket refuses them by name (`NNG_OPT_SUB_SUBSCRIBE`) before it opens, so it holds no place in the context | present; `TestASubscriptionOnASocketWithoutSubscriptionsIsRefusedByName`, `TestARefusedSocketDoesNotHoldAPlaceInTheContext` |
| `tls` | `TLS *TLS` | present; `TestOptionsCarryTheTLSTheyWereGiven`, `tls_test.go` |
| an option a protocol does not have (`send_depth` on REQ) | refused when the socket opens, `ErrNotSup` naming `NNG_OPT_SENDBUF` | present; `TestABufferAProtocolDoesNotHaveIsRefusedWhenTheSocketOpens` |
| an impossible value (a depth past `MaxQueueDepth`, `max_ttl` 256, a reconnect ceiling under its floor) | `ErrInvalidValue` (kind `EINVAL`) from `Validate`, `Resolved` or the socket | present; `TestAnImpossibleConfigurationIsRefusedAtConfigurationTime` |
| `Tls(ca, cert=, key=, server_name=, auth_mode=)`: PEM bytes or a path read at construction, `ca` also a list | `TLS`: `CA` certificates, `CAPEM`, `CAFiles` (read when the terms are built; a missing file is the `fs.ErrNotExist` of that read), `Certificate` or `CertificatePEM` and `KeyPEM`; a CA that holds no PEM certificate is refused where the terms are built (`ErrInvalidValue`); the key is write only | present; `TestACAThatHoldsNoPEMCertificateIsRefusedWhereItIsBuilt`, `TestACAAsPEMACertificateOrSeveralIsAccepted`, `TestTheAuthoritiesAreReadFromFilesWhenTheTermsAreBuilt`, `TestTheKeyIsWriteOnly`, `TestTheIdentityIsOneOrTheOther` |
| `EndpointOptions(recv_max_size=)` | `EndpointOptions{RecvMaxSize *uint64}` | present; §2 |
| `Context(max_sockets=, worker_threads=, close_budget=)` | `ContextConfig{MaxSockets, WorkerThreads int; CloseBudget *time.Duration}` | present; §2 |

## 7. TLS

`TLS` is the library's one `TlsConfig` for both roles, built for the call that needs it:
`weida_nng_tls_config_new`, the mode, the authorities joined into one PEM (`CA` through
`internal.AnchorsPEM`, then `CAPEM`, then each of `CAFiles`), the identity (`Certificate`
through `internal.IdentityPEM`, its key exportable as in every package of the module, decision
0047; the key's PEM wiped once the library copied it), the server name; then
`weida_nng_socket_options_set_tls` copies it and it is dropped, which wipes the library's copy of
the key. There is no default trust store. The zero `AuthMode` is `AuthRequired`, the library's
default, which needs a CA even on a listener, so a listener that asks no client for a certificate
says `AuthNone` (the library's refusal reads "NNG_OPT_TLS_AUTH_MODE is Required and no CA is
configured"); `AuthMode`'s values are this package's, mapped to the library's constants
(`TestTheAuthModesAreTheLibrarysConstants`), so that the zero value verifies. What the library
cannot change is that `TlsConfig::key_pem` is not wiped in the Rust crate (B-396). A server the
dialler does not trust, or one certified for another name, fails the dial with `ErrPeerAuth`; a
dialler without the certificate a listener requires fails with the peer's alert
(`CertificateRequired`) in its message. Present; `tls_test.go` (all seven).

## 8. Deliberate differences from the Python package

| Python | Go | Why |
| --- | --- | --- |
| two surfaces: `weida_nng` (asyncio) and `weida_nng.sync` (blocking, `PipeEvents.recv(timeout=)`, a blocking `device`), the sockets, contexts and stream twice | one: every method that waits blocks its goroutine and takes a `context.Context` first, and concurrency is goroutines | a blocked goroutine is Go's future, as in the mqtt package ([mqtt-go.md](mqtt-go.md) §7); `test_sync.py`'s cases are the integration tests run from goroutines of their own. `test_the_two_surfaces_talk_to_each_other`, `test_sync_is_a_submodule_under_both_spellings`, `test_the_top_level_classes_are_the_asyncio_surface`, `test_the_context_the_sockets_and_the_pipe_stream_differ_and_nothing_else`, `test_the_asyncio_methods_are_coroutines_and_the_sync_ones_are_not` (here `TestWhatNeverWaitsIsAPlainMethodAndTheRestTakeAContext`) have no counterpart |
| the sync surface's calls take no timeout; the socket's `recv_timeout` and `send_timeout` bound them | every waiting method takes a context, the caller's own wait (its error the context's), beside the socket's options (`ErrTimedOut`) | Go's one cancellation idiom; the library's bounds stay options (R4) |
| `socket.close()` is `nng_close`, `socket.drop()` releases | `CloseSocket()` is `nng_close`, `Close()` releases | `Close() error` releases the handle on every type of the module (as the JVM's `closeSocket()` and `close()`) |
| `pipe_events()` as an async iterator and a blocking one, `next_event()`, `recv(timeout=)`; a canceled `next_event` loses nothing | `PipeEvents.Serve(ctx)`, the module's request-queue iterator (`internal.Queue`), served by one loop; the loop going away (its context ending included) fails the gate closed and is the dial's `Cause` | the convention of the module's request queues (the mqtt authenticator, the BEAM package's `weida_core:serve/6`): whoever serves the gate is the answering side, and a gate whose answerer is gone must not admit pipes. `test_a_cancelled_wait_for_an_event_loses_nothing` and `test_a_blocking_receive_with_a_deadline_times_out_and_keeps_the_queue` are replaced by `TestALoopWhoseContextEndsIsTheCause`; `test_the_blocking_stream_is_an_iterator_on_a_thread_of_its_own` is every gate test, which serve from a goroutine of their own |
| `PipeEvent.kind` `"add_pre"`, `"add_post"`, `"rem_post"`; `pipe` | `Kind()` → `AddPre`, `AddPost`, `RemPost` (`String()` Python's spelling); `Pipe()` | typed constants |
| `reject(cause=None)` | `Reject(cause string)`, `""` for none | Go's absent string |
| `bound=None` (seconds) | `PipeEvents(bound time.Duration)`, 0 the default; `SetBound` | the zero value is the default, so the library's "0 rejects every pipe at once" cannot be asked for (a gate that refuses every pipe is `Reject` in the loop) |
| 26 exception classes with `errno`, `cause`, `condition` | one `*Error` with `Code`, `Kind`, `Message`, `Condition` (§3) | Go's errors are values; the class name is the `Kind`, `cause` the message |
| `InvalidArgument` is also a `ValueError`; a value of the wrong type a `TypeError` | `ErrInval`, kind `InvalidArgument`; a value of the wrong type does not compile | `test_the_abi_code_that_is_a_caller_s_mistake_is_a_value_error`, `test_a_str_is_not_a_payload`, `test_seconds_that_are_not_numbers_are_type_errors`, `test_tls_must_be_a_tls`, `test_a_message_takes_bytes_and_not_text`, `test_a_raw_socket_takes_messages_and_not_bodies` and the type checks of `test_options.py` and `test_surfaces.py` are the compiler's |
| a duration no clock can hold (negative, NaN, infinite, past the C type) is `EINVAL`, the library's class | a negative `time.Duration` or count is `ErrInval` (kind `InvalidArgument`) naming the field; NaN and infinity do not exist, and the longest `time.Duration` fits the ABI's milliseconds | the module's convention (`internal.Millis`, as in the mqtt package); the library's own refusals stay `ErrInvalidValue` |
| `SocketOptions(**kw)` validated at construction and read back on every attribute | a struct literal, validated by `Validate()` and by every socket before it opens, read back by `Resolved()` | a struct literal cannot run code; the refusal still precedes the socket |
| keyword arguments with `None` defaults; `max_pipes=0` and the other bounds whose 0 the library refuses can be written (and are refused) | zero values are the defaults, pointers where none and zero differ (§6) | Go's idiom for options; the eight rows of `test_an_impossible_configuration_is_refused_at_configuration_time` that set a bound to 0 cannot be written (the library's own suite holds its refusal of 0), the three that can are `TestAnImpossibleConfigurationIsRefusedAtConfigurationTime`, with a reconnect ceiling under its floor |
| `Tls.ca`, `.cert`, `.server_name`, `.auth_mode`, `.has_key` read back; paths read at construction | the `TLS` value is the caller's struct; `CAFiles` read when the terms are built; `Certificate *tls.Certificate` and `CA []*x509.Certificate` beside PEM | the module's TLS types (decision 0047); the line that builds the terms is the one that fails for a missing file |
| `AuthMode.NONE` 0, `.OPTIONAL` 1, `.REQUIRED` 2, the library's numbers | `AuthRequired` (0), `AuthOptional`, `AuthNone`, mapped to the library's | the zero value of `TLS.AuthMode` must be the library's default, which verifies; a zero value that verified nothing would be a dialler that trusts any server |
| `PipeInfo.peer` a name or `None`; `uid`, `gid`, `pid`, `tls_verified` `None` off their transport | `Peer Protocol` (0 none); `*uint32`, `*bool` | Go's absent values |
| a raw receive answers `(pipe, Message)`, a device `(forwarded, dropped)` | multiple results | Go's tuples |
| `Message` and `Broadcast` compare with `==` | `Message.Equal`; `Broadcast` is comparable | `[]byte` fields make `Message` not comparable |
| `socket.protocol` a string | `Protocol()` a `Protocol`, whose `String()` is Python's name | a typed constant with its name |
| `__repr__` | `String()` on every value and handle; a closed handle says `(closed)` | Go's `fmt.Stringer` |
| an exception survives `pickle`; the GIL released while a sync call blocks; the Proactor fallback; no event loop in the process; Ctrl-C ends a blocked receive; `library_path()`, the loader rule | — | no counterpart: a Go error is a value; no goroutine waits in C (`TestAGoroutineBlockedInAReceiveDoesNotStopAnother` keeps what the GIL test is about); Go's netpoller watches every descriptor; Go has no ambient loop; a goroutine is stopped by its context, not a signal; the archive is linked statically (README §2 rule 4 of the plans). `test_proactor.py`, `test_load.py`, `test_an_exception_survives_pickling`, `test_a_blocked_thread_does_not_hold_the_gil`, `test_no_event_loop_*` and `test_ctrl_c_*` have no counterpart |
| `PAIR v1` has `send_nowait` and no `recv_nowait`; the raw socket has no `recv_nowait` | the same | kept as Python has it, as JavaScript and the JVM do |
| `BusSocket.send_excluding`, `rebroadcast`; `implicit_context` | `ImplicitContext()` present; the BUS extras absent | as JavaScript and the JVM: the BUS extras need a cooked BUS receive that names its pipe, which neither package has (§11) |

What the package adds over Python, each from the C ABI (the JavaScript and JVM packages'
additions): `ImplicitContext()`, `ResendTime()`, `SurveyTime()`, `MaxTTL()`,
`Context.MaxInprocNameBytes()`, `NewOwnedContext` as the C function it is, `PipeEvents.SetBound`,
`RequireHonoured`, `TLS.Validate(listening)`, `SocketOptions.Resolved()`, `Code.String`,
`DefaultHandshakeTimeout`, `PipeQueueCapacity`, and the `Code` of a failure.

## 9. Test evidence

Every case of the Python suite has a Go test, in the tier Python has it in, except the rows of §8
that have no counterpart; the JavaScript and JVM suites' additions are here too. 144 tests (147
runs: the first round trip over three transports): 55 unit, 89 integration. Measured on
darwin-arm64 (`develop.sh`, both tiers, uv's cache holding pynng 0.9.0: 144 passed, none skipped;
again under `-race`) and in the `go-linux-amd64` and `go-linux-arm64` jobs (the unit tier, and
both tiers with the tier forced to `ci`, manual runs #871 and #872 at the default tier, #874 and #873 at the forced one, after the last merge of `main`; the interop tests skip where uv or a cached pynng is absent, B-400).

| Python | Go |
| --- | --- |
| `tests/unit/test_errors.py` (16) | `errors_test.go` (14: thirteen of the sixteen, the parametrised `test_a_class_is_named_for_its_errno_and_exported` being `TestTheFamilyIsThe23KindsAndTheABICodes` and `TestEveryCodeMatchesItsSentinel`; `test_an_exception_survives_pickling` and `test_the_abi_code_that_is_a_caller_s_mistake_is_a_value_error` have no counterpart (§8), `test_a_success_is_returned` tests Python's internal `check`; and `TestAnUnknownCodeIsAnUnknownError`) |
| `tests/unit/test_options.py` (17) | `options_test.go` (13: the table's four, the impossible configurations, the negative durations, the connection bounds, the defaults, the read-back, the close budget, the worker threads; `test_one_prefix_or_a_list_of_them_is_a_subscription` and `test_options_are_immutable_values` are a struct's, `test_tls_must_be_a_tls` and `test_a_duration_that_is_not_a_number_is_a_type_error` the compiler's, `test_a_timeout_no_duration_can_hold_is_einval_not_a_panic` is `TestANegativeValueIsRefusedNamingIt` (§8); and `TestZeroIsAValueWhereNoneAndZeroDiffer`); `test_an_endpoint_option_is_a_receive_limit_or_nothing` is a struct's, its limit run by the endpoint tests of `refusals_test.go` |
| `tests/unit/test_convert.py` (9) | `TestMillisecondsRoundNotTruncate`, `TestEmptyBytesAreNotNone`, `TestTheABICodesAreNotConfusedWithAnEarlierFailure` (a NUL in a URL), `TestANegativeValueIsRefusedNamingIt`; the type checks are the compiler's (§8) |
| `tests/unit/test_values.py` (16) | `values_test.go` (14), `TestTheAuthoritiesAreReadFromFilesWhenTheTermsAreBuilt` (`test_a_path_is_read_when_the_object_is_built`, I/O) and `TestTheAuthModesAreTheLibrarysConstants` (it reads the header); the immutability tests are a struct's |
| `tests/unit/test_surfaces.py` (16) | `surfaces_test.go` (14: the direction table, contexts, subscriptions, the context's seven; the four about an event loop or a second surface have no counterpart (§8); and `TestEveryHandleTypeHasClose`, `TestAClosedContextRefusesASocketWithClosed`, `TestAClosedHandleRefusesUseWithClosed`) |
| `tests/unit/test_load.py` (3) | no counterpart: no loader (§8); the combination checks the version |
| `tests/integration/test_sockets.py` (13, the first over three transports) | `sockets_test.go` (20, the first over the same three transports: the thirteen; `test_sync.py`'s stalled receive and send and GIL case; the caller's own deadline, a context that ended already, subscriptions held until canceled, a dial that does not wait) |
| `tests/integration/test_contexts.py` (4) | `contexts_test.go` (6: the four, `test_sync.py`'s two transactions on one socket, the implicit context) |
| `tests/integration/test_lifecycle.py` (11) | `lifecycle_test.go` (12: the eleven, `test_the_blocking_shutdown_is_the_same_answer` inside the first; `test_a_dropped_handle_is_closed_and_not_undefined` is the unit tier's `TestAClosedHandleRefusesUseWithClosed`; and `TestAClosedContextHasNoShutdownLeft`, `TestTheReadingsOfTheProtocolsAreTheOptionsInForce`, `TestClosingAContextEndsItsWaitWithClosed`) |
| `tests/integration/test_pipes.py` (11) | `pipes_test.go` (14: nine of the eleven, two replaced (§8); and the JavaScript and JVM packages' "closing the stream ends a waiting iteration" and "a dropped socket closes its stream first", an answer from another goroutine, one loop per gate, a loop that stops and one whose context ends) |
| `tests/integration/test_raw.py` (9) | `raw_test.go` (8: seven of the nine, `test_the_blocking_device_and_raw_sockets_do_the_same_job` being every test of the file, `test_a_raw_socket_takes_messages_and_not_bodies` the compiler's; and `TestAMessageGoesOutHeaderFirst`) |
| `tests/integration/test_refusals.py` (10), `test_endpoints.py` (3) | `refusals_test.go` (13: the ten and the three; "options are checked by type" is the compiler's) |
| `tests/integration/test_tls.py` (7) | `tls_test.go` (7: the six; `test_the_same_exchange_on_the_blocking_surface` is every one of them; and the authorities read from a file) |
| `tests/integration/test_sync.py` (10) | seven: `TestAStalledReceiveBecomesAnErrorRatherThanAHang`, `TestAStalledSendBecomesAnErrorRatherThanAHang`, `TestAGoroutineBlockedInAReceiveDoesNotStopAnother`, `TestTwoGoroutinesRunTwoTransactionsOnOneSocketAContextEach`, the round trip and the subscription filter (every integration test blocks), `TestABufferAProtocolDoesNotHaveIsRefusedWhenTheSocketOpens`; `test_no_event_loop_is_running_while_this_suite_runs`, `test_the_two_surfaces_talk_to_each_other` and `test_ctrl_c_ends_a_receive_with_no_peer_and_no_deadline` have no counterpart (§8) |
| `tests/integration/test_proactor.py` (4) | no counterpart (§8) |
| `tests/integration/test_interop.py` (6) | `interop_test.go` (6, all run in the acceptance) |
| Python's import check of the header | `header_test.go` (3) |

**Against the NNG C library** (pynng 0.9.0 over NNG 1.11.0, `interop_test.go`, all six run on
darwin-arm64): `TestTheCLibraryIsTheOneThisTestClaims`,
`TestARequestFromTheCLibraryIsAnsweredByThisPackage` (REP bound, the C library dialling),
`TestARequestFromThisPackageIsAnsweredByTheCLibrary` (REQ dialling),
`TestAPublicationFromTheCLibraryIsFilteredByThisSubscriber` (the prefix filter and the
`Discarded` count asserted), `TestWorkPushedByThisPackageIsPulledByTheCLibrary`,
`TestASurveyFromTheCLibraryIsAnsweredByThisRespondent`. REQ/REP in both roles and on both sides
of the bind; the rest in one role each, over loopback TCP. Not covered, as in Python, JavaScript
and the JVM: PAIR v0, PAIR v1 and BUS against the C library, `ipc://` against it, and TLS against
it (every TLS test is this package on both sides).

Out-pointer reads (a broadcast's counts, a raw send's pipe, a raw receive's pipe, a device's
counts, a shutdown's number, a pipe's credentials, the options read back) are each a statement
after the call that writes them, and the tests that read them run in the `ci` tier of both Linux
jobs, where gcc on x86-64 builds them.

## 10. Packaging

| Row | Verdict |
| --- | --- |
| The package links `libweida_full.a` with the module's system libraries ([weida-go.md](weida-go.md)); a binary that imports every package of the module links the archive once | present; `cmd/weida-combination` imports them all: `check.sh` checks it needs no weida shared library and defines `weida_version` once, and runs it |
| One archive serves weida and nng: `nng.Version()` is `weida.Version()` | present; the combination |
| The combination's nng part needs no peer and no OS socket: a context on its own reactor, validated options, the option table, a REQ/REP round trip over `inproc://` whose pipe the replier's gate admits while the dial waits, a refused `ws://` dial's record read through the same archive, and the shutdown | present; `cmd/weida-combination/nng.go` |
| The CI: `go-linux-amd64` and `go-linux-arm64` find the package by `./...` (no job names it), vet it with and without the `integration` tag, run its unit tier on a push and both tiers on the nightly and a release tag | present; `crates/go/weida/check.sh` |
| macOS | present on arm64 by hand: `develop.sh`, both tiers; no job runs it there (README §5 answer 7 of the plans) |
| Windows | absent: no Windows Go job, and the waits are on POSIX descriptors |

## 11. What is not mapped

| C ABI | Verdict |
| --- | --- |
| `weida_nng_<t>_socket_dial`, `_listen` | present through `_dial_with` and `_listen_with`, which take NULL endpoint options as these do |
| `weida_nng_endpoint` and its accessors (`_parse`, `_url`, `_transport`, `_transport_name`, `_host_kind`, `_host`, `_port`, `_ipc_path`, `_inproc_name`, `_tls_server_name`, `_has_wildcard_port`, `_enforces_recv_max_size`) | absent, as in Python, JavaScript and the JVM: a URL is a string, `Dial` and `Listen` parse and refuse it, and a pipe's `URL` is `_endpoint_url` of its endpoint |
| `weida_nng_dialer_id`, `_endpoint`, `_close`; `weida_nng_listener_id`, `_endpoint`, `_close` | absent, as in Python ([nng-py.md](nng-py.md) §6): `Dial` and `Listen` answer the URL and drop the handle; closing one endpoint without the socket is not offered |
| `weida_nng_message_new`, `_from_body`, `_clone`, `_len`, `_is_empty`, `_wire_len`, the four `_header_u32` functions, `_split_header_off_body`, `_encoded_len`, `_encode`, `_equals`, `weida_nng_declared_len` | absent, as in Python and the other packages: a `Message` is a header and a body, built from parts for each raw send; the header words are bytes the application reads and writes itself |
| `weida_nng_socket_options_clone`, `_reconnect_delay_us`, `_tls`, `_pipe_config`; a socket's `_options` | absent: the `SocketOptions` value is the caller's copy, `Resolved` reads back what the library makes of it, and the library validates it for the protocol where the socket opens |
| `weida_nng_pipe_config` and its functions | absent, as in Python: the queue sizes a protocol derives from the options |
| `weida_nng_endpoint_options_set_recv_max_size`, `_recv_max_size` | absent: `EndpointOptions` holds the limit and is built with `_with_recv_max_size` or `_new` |
| `weida_nng_tls_config_auth_mode`, `_has_ca`, `_has_cert`, `_has_key`, `_has_server_name` | absent: the `TLS` value holds them; `Validate(listening)` judges them for a role |
| `weida_nng_protocol_name`, `_wire_id`, `_peer`, `_can_send`, `_can_recv`, `_has_contexts`, `_has_buffers`, `_full_when_sending`, `_full_when_receiving`, `_require_contexts`, `_require_buffers`, `_require_direction` | absent, as in Python: the Go types are the direction table (a PUB has no `Recv`), and an option a protocol lacks is refused where the socket opens |
| `weida_nng_option_refusal`, `weida_nng_refusal_reason` | present as each row's `Refusal` (the text of `_check`, which names the reason) |
| `weida_nng_polyamorous_absent` | refused, as in Python: no option asks for polyamorous PAIR v1 |
| `weida_nng_bus_socket_send_excluding`, `_rebroadcast`, `weida_nng_bus_ingress_of` | absent, as in Python: a cooked BUS receive does not name its pipe; `NewRawSocket(c, ProtocolBus, nil)` with `SendToAllExcluding` is a forwarder's shape |

## 12. Sources

`crates/go/weida/nng/` (§1.1), `crates/go/weida/internal/` (its `README.md`),
`crates/go/weida/cmd/weida-combination/nng.go`, `crates/go/weida/include/weida_nng.h` and
`weida_nng_go.h`; [nng-c.md](nng-c.md), [../c/nng.md](../c/nng.md), [nng-py.md](nng-py.md),
[nng-js.md](nng-js.md), [nng-jvm.md](nng-jvm.md), [nng-beam.md](nng-beam.md),
[mqtt-go.md](mqtt-go.md), [weida-go.md](weida-go.md), [nng.md](nng.md).

| Claim | Command | Result |
| --- | --- | --- |
| The tests and their tiers (§1, §9) | `grep -c '^func Test' crates/go/weida/nng/*_test.go`, the files with `//go:build integration` apart | 55 unit, 89 integration |
| The recorded run (§9) | `crates/go/weida/develop.sh` (both tiers) and `develop.sh -race -tags integration ./nng/` | 144 passed, 0 skipped (with uv's pynng); under `-race` the same |
| The peer's versions (§1) | `uv run --offline --no-project --with pynng python crates/go/weida/nng/testdata/pynng-peer.py version` | `0.9.0 1.11.0` |
