# NNG for the JVM and Android (`crates/jvm/weida-nng-jvm`, against the C ABI `libweida_nng` and the Python package `weida_nng`) — feature parity

## 1. What a row means

The package `weida-nng-jvm` (`net.doodleshnookie:weida-nng-jvm`, and
`net.doodleshnookie:weida-nng-jvm-android` for Android) is one JNI library written in C against
`weida_nng.h`, shared by the desktop JVM and Android, with a Java API on top in the package
`net.doodleshnookie.weida.nng`: the Scalability Protocols of `crates/nng/weida-nng` for Java, over
its C ABI `libweida_nng` ([nng-c.md](nng-c.md), [../c/nng.md](../c/nng.md)). It has two
references, and every row is read against both:

- the **C ABI**: every function of `weida_nng.h` is mapped here or has a row in §11 saying why
  not;
- the **Python package** `weida_nng` ([nng-py.md](nng-py.md)), which is the API reference: its
  classes, methods and options are here in Java idiom (builders, `CompletableFuture`s and their
  blocking twins with a timeout, `AutoCloseable`, `Iterable`, camelCase), and every deliberate
  difference is a row of §8.

The protocol-level parity against NNG itself is [nng.md](nng.md) and is not repeated. The
JavaScript package ([nng-js.md](nng-js.md)) took the same decisions in another idiom, and this
document says where Java follows it. Verdicts are **present** (with the test), **refused** (with
the reason) or **absent** (with the reason); there is no "partial".

The infrastructure the package shares with `weida-jvm` and `weida-mqtt-jvm` (handles, waits, the
waiter thread, the exception base, the loader, PEM) is `weida-jvm-core`, and the build, the JNI C
helpers and the test helpers are `crates/jvm/shared` (its `README.md`: the package contract, the
loader rule, the kind tables); [weida-jvm.md](weida-jvm.md) §2 to §6 describe them and hold here
unless a row below says otherwise. The package's layout, scripts and test style are the reference
package `weida-mqtt-jvm`'s ([mqtt-jvm.md](mqtt-jvm.md)).

The tests are `crates/jvm/weida-nng-jvm/src/test/java/net/doodleshnookie/weida/nng/`: 69 unit
tests (`ErrorsTest`, `OptionsTest`, `ValuesTest`, `ConvertTest`, `SurfacesTest`, `LoadTest`:
errors, options, values, conversions, the surface, the loader; no socket does I/O) and 85 tagged
`io` (`SocketsTest`, `ContextsTest`, `PipesTest`, `RawTest`, `RefusalsTest`, `EndpointsTest`,
`LifecycleTest`, `TlsTest` between two sockets of this package over `tcp://`, `tls+tcp://`,
`ipc://` and `inproc://`, `SocketsTest`'s first over three transports; `InteropTest`, six against
the NNG C library), 156 runs. `test.sh` runs them against
the package's jar with the JUnit Platform Console Standalone 6.1.3 and `-Xcheck:jni`. No test has a
time limit (`AGENTS.md`): a blocking call takes the shared `Waits.WAIT` (an hour), and the shared
`StillWaiting` extension reports a test running past ten seconds. `smoke/Smoke.java` runs from a
fresh directory holding only the two jars (§10).

**Which peer for the interop.** The NNG C library through **pynng 0.9.0 over NNG 1.11.0**, the
peer of the Python and JavaScript packages' interop suites ([nng-py.md](nng-py.md) §8,
[nng-js.md](nng-js.md) §1), run as a subprocess: `InteropTest` writes the JavaScript package's
`pynng-peer.py` (one scenario per run) to a temporary file and runs it under
`uv run --offline --no-project --with pynng python`. `--offline` keeps the suite off the network:
pynng comes from uv's cache, which `uv run --no-project --with pynng python -c "import pynng"`
fills. Where `uv` or a cached pynng is absent (the CI, plan README §5 answer 4), every interop test
is aborted by a JUnit assumption naming that command. The versions are asserted, not assumed
(`theCLibraryIsTheOneThisTestClaims`); the pynng version is not pinned, as in Python.

### 1.1 How the package is built

The JNI library is `src/main/c/weida_nng_jni.c` (one native method per `weida_nng.h` function the
package uses, or per value the package builds) and `src/main/c/glue.h` (what the shared C side
needs of `libweida_nng`), compiled with `crates/jvm/shared/src` (the loader, the handle kinds, the
strings, the byte-array pinning, the exceptions) against the loader stub `weida_nng_dyn.h`: it
links no weida library and opens `libweida_full` of weida-native-full when that is on the class
path at this version, else the `libweida_nng` the jar carries. `src/main/kinds.txt` lists the 61
handle kinds whose `_drop` and readiness function the shared tools generate the table of; a
socket's and a context's readiness entry is its `_recv_fd`, which `Kinds.java` takes where a type
has no `_fd` (a shared change this package needed, `crates/jvm/shared/README.md`, "Kind tables").

The eleven socket types and the raw socket share one surface, which the C ABI writes once per type
(docs/c/nng.md, "Decisions this mapping took"). A native of that surface takes the type as its
first argument, a cooked socket's `WEIDA_NNG_PROTOCOL_*` constant or the raw socket's -1
(`SocketType.java`), and switches over the types that have the function, made by one macro per
capability from one list per capability (`SOCKETS`, `ENDPOINTS`, `RECEIVERS`, `SENDERS`,
`TRY_SENDERS`, `BROADCASTERS`, `CONTEXTS`): the JNI counterpart of the JavaScript addon's one
object per type. Every call passes `timeout_ms = 0`; a wait that would block returns its "again"
value, and `weida-jvm-core`'s waiter thread watches the handle's descriptor (§5). A call that writes
an out-parameter runs in a statement of its own and the value is read after it (C leaves argument
order unspecified, and gcc on x86-64 reads such a value first). What a call hands out and the
package only reads (a message's bytes, a pipe's facts, a dialler's URL, a subscriptions snapshot, a
broadcast's counts) is copied into Java values in the same native call and dropped. A value the
package builds (socket options, endpoint options, TLS terms) is built by one native call from all
of its fields, used by the call that needs it, and dropped; a raw message is built, sent and dropped
inside the native that sends it.

| File | What it holds |
| --- | --- |
| `Nng.java` | the functions, the constants, the tables, the device (§2, §7) |
| `NngException.java` | the one exception class (§3) |
| `Context.java`, `NngSocket.java`, the eleven `*Socket.java`, `RawSocket.java`, `SocketContext.java`, `ReqContext.java`, `ReplyContext.java`, `SurveyContext.java`, `PipeEvents.java` | the handle classes |
| `SocketOptions.java`, `EndpointOptions.java`, `Tls.java`, `AuthMode.java`, `Message.java` | the values a caller builds |
| `PipeInfo.java`, `PipeEvent.java`, `Broadcast.java`, `Received.java`, `Forwarding.java`, `NngOption.java` | the values a caller reads |
| `Native.java`, `NngHandle.java`, `SocketType.java`, `Take.java`, `Values.java` | the native methods and what the package needs inside |

## 2. Classes

| C ABI | Java (`net.doodleshnookie.weida.nng`) | Python | Verdict |
| --- | --- | --- | --- |
| `weida_nng_context`, `_context_config`, `_owned_with` | `new Context()` (the library's defaults), `Context.builder()` with `maxSockets`, `workerThreads`, `closeBudget(duration, unit)`; `Context.owned()`; `maxSockets()`, `workerThreads()`, `closeBudgetMillis()`, `maxInprocNameBytes()`, `socketCount()`, `isClosed()`; `Context.current()` throws kind `"ESTATE"`, `Context.sharing(other)` kind `"ENOTSUP"`; `close()` | `Context(max_sockets=, worker_threads=, close_budget=)` and the same properties | present; `SurfacesTest.aContextReadsItsConfigurationBack`, `.theDefaultsAreTheLibrarys`, `.ownedIsTheConstructorByName`, `.theAmbientReactorIsAbsent`, `.sharingAReactorIsRefusedWithAReason`, `.theContextsNumbersAreNotNegative`, `OptionsTest.aContextOfNoWorkerThreadsIsRefusedByTheLibrary`, `.aNegativeCloseBudgetIsRefusedNotAPanic` |
| `weida_nng_context_shutdown` and its op | `shutdownAsync()` completing with the sockets still open when the budget ran out, `shutdown(timeout, unit)`; consumes the handle (R6); a second call answers the first's number (kind `"Closed"` while the first still waits); a socket made afterwards is kind `"ECLOSED"` | `await ctx.shutdown()`, `sync.Context.shutdown()` | present; `LifecycleTest.aShutdownReportsTheSocketsStillOpenAndRefusesNewOnes`, `.aShutdownWithEverySocketClosedReportsNone`, `.aClosedContextHasNoShutdownLeft` |
| the eleven `weida_nng_<t>_socket` | `ReqSocket`, `RepSocket`, `PushSocket`, `PullSocket`, `PubSocket`, `SubSocket`, `Pair0Socket`, `Pair1Socket`, `SurveyorSocket`, `RespondentSocket`, `BusSocket`: `new <T>Socket(context[, options])`, each extending `NngSocket` | the same eleven classes | present; `LifecycleTest.theProtocolNames`, every test of `SocketsTest` |
| `_dial`, `_dial_with` and the dial op | `dialAsync(url[, endpointOptions])` completing with the URL once the peer's protocol header arrived, `dial(url[, endpointOptions], timeout, unit)`; the dialler handle is dropped at once (it keeps redialling) | `dial(url, options)` | present; `SocketsTest` (every test), `EndpointsTest.aDiallerTakesEndpointOptionsToo`, `RefusalsTest.aWrongProtocolPairingIsRefusedByTheDial`, `.nothingListeningIsARefusedConnection` |
| `_listen`, `_listen_with` and the listen op | `listenAsync(url[, endpointOptions])` completing with the endpoint actually bound, `listen(..., timeout, unit)` | `listen(url, options)` | present; `SocketsTest.aWildcardListenReportsThePortItGot`, `EndpointsTest.aListenerWithAReceiveLimitOfItsOwnEndsAConnectionThatExceedsIt`, `RefusalsTest.aSecondListenerOnOneAddressIsInUse` |
| `_dial_nonblocking` | `dialNowait(url)` → the URL | `dial_nowait` | present; `SurfacesTest.whatNeverWaitsIsAPlainMethod`, `combination/Combination.java` |
| `_pipe_count`, `_pipe_infos`, `weida_nng_pipe_infos`, `weida_nng_pipe_info` | `pipeCount()`, `pipes()` → an unmodifiable list of `PipeInfo` snapshots in id order: `id()`, `role()`, `peer()`, `url()`, `localAddr()`, `remoteAddr()`, `uid()`, `gid()`, `pid()` (`OptionalLong`), `tlsVerified()` (`Optional<Boolean>`), `tlsCommonName()`, `tlsAltNames()` | `pipe_count`, `pipes()`, `PipeInfo` | present; `PipesTest.aPipeSaysWhoItIsAndWhereItGoes`, `.anIpcPipeCarriesThePeerCredentialsTheKernelReported`, `.thePipesOfASocketAreASnapshotInIdOrder`, `TlsTest.aListenerThatAsksForAClientCertificateSeesIt` |
| `_protocol` | `protocol()` → `"req"`, `"pair0"`, ... | `protocol` | present; `LifecycleTest.theProtocolNames` |
| `_close`, `_drop` | `closeSocket()` (`nng_close`: every wait ends kind `"ECLOSED"`), `close()` (releases the handle, `AutoCloseable`) | `close()`, `drop()` | present; `SocketsTest.aClosedSocketSaysSoRatherThanHanging`, `LifecycleTest.aSocketClosedByItsCloseSocketSaysSoOnEveryCallThatWaits`, `.aClosedHandleIsClosedAndNotUndefined`, `.aCloseEndsAPendingReceiveWithClosed`, `SurfacesTest.everySocketClassIsAutoCloseableAndRefusesUseOnceClosed`; a deliberate difference, §8 |
| `_send` and the send op (REQ, REP, PUSH, PAIR v0/v1, SURVEYOR, RESPONDENT) | `sendAsync(body)`, `send(body, timeout, unit)` | `send(body)` | present; every exchange of `SocketsTest` |
| `_try_send` (PUSH, PAIR v0/v1) | `sendNowait(body)` | `send_nowait` | present; `SocketsTest.workReachesAPullerAndAPushWithoutOneTimesOut`, `.aMessageTakenByACancelledReceiveIsReadByTheNextOne` |
| `_send` of PUB and BUS (two out-parameters) | `send(body)` and `sendNowait(body)` → `Broadcast`, never waiting | `send`, `send_nowait` → `Broadcast` | present; `SocketsTest.aPublicationWithNoSubscriberReachesNobodyAndSucceeds`, `.aBusMessageReachesEveryDirectlyConnectedPeer`, `.aSubscriberIsSentOnlyWhatItAskedFor` |
| `_recv`, `_recv_fd` | `recvAsync()` → `byte[]`, `recv(timeout, unit)` | `recv()` | present; every exchange; `SocketsTest.aCancelledReceiveLeavesTheSocketUsable`, `.aReceiveWhoseCallersOwnDeadlinePassedLosesNothing`, `.twoThreadsMayUseOneSocketAtOnce` |
| `_recv` at timeout 0 (PULL, SUB, PAIR v0, BUS) | `recvNowait()`, kind `"EAGAIN"` when nothing is queued | `recv_nowait` | present; `ErrorsTest.aReceiveThatWouldBlockIsNngsEagain`, `RawTest.aRawPubSendsToEveryPipeOrAllButOne` |
| `weida_nng_sub_socket_subscribe`, `_unsubscribe`, `_subscriptions`, `weida_nng_subscriptions`, `_discarded` | `subscribe(prefix)`, `unsubscribe(prefix)` (kind `"ENOENT"` for a prefix not held), `subscriptions()`, `discarded()`; and `SocketOptions.Builder.subscribe` | the same | present; `SocketsTest.aSubscriberIsSentOnlyWhatItAskedFor`, `ConvertTest.emptyBytesAreNotNone`, `InteropTest.aPublicationFromTheCLibraryIsFilteredByThisSubscriber` |
| `_dropped` (REP, RESPONDENT), `_discarded_late` (SURVEYOR), `_dropped_over_ttl` (PAIR v1) | `dropped()`, `discardedLate()`, `droppedOverTtl()` | the same | present; `LifecycleTest.theCountersTheLibraryKeepsAreGettersAndStartAtZero` |
| `_resend_time_us` (REQ), `_survey_time_us` (SURVEYOR), `_max_ttl` (PAIR v1) | `resendTimeMillis()`, `surveyTimeMillis()`, `maxTtl()` | — | present, an addition (as JavaScript's; Python's §6 lists them absent); `LifecycleTest.theReadingsOfTheProtocolsAreTheOptionsInForce` |
| `weida_nng_<c>_ctx` (REQ, REP, SURVEYOR, RESPONDENT), `_context` | `context()` → `ReqContext`, `ReplyContext` (REP and RESPONDENT), `SurveyContext`, each a `SocketContext`: `id()`, `sendAsync(body)`, `send(body, timeout, unit)`, `recvAsync()`, `recv(timeout, unit)`, `socket()`, `close()` | `context()`, the same three classes | present; `ContextsTest` (all), `LifecycleTest.aContextObjectIsNamedAndCounted`, `.aCancelledReceiveOnAContextLeavesItUsable` |
| `_implicit_context` | `implicitContext()` | — | present, an addition (as JavaScript's); `ContextsTest.theImplicitContextIsTheOneTheSocketsOwnSendAndRecvUse` |
| `weida_nng_raw_socket` (`_open`, the endpoint surface, `_recv`, `_send`, `_send_to`, `_send_to_all`, `_send_to_all_excluding`) | `new RawSocket(context, protocol[, options])` (`protocol` a name of `Nng.PROTOCOLS` or its constant): `sendAsync(message)` completing with the pipe id, `sendToAsync(pipe, message)`, their blocking twins, `sendToAll(message)` and `sendToAllExcluding(pipe, message)` → `Broadcast`, `recvAsync()` → `Received` (`pipe()`, `message()`) | `RawSocket`, `recv()` → `(pipe, Message)` | present; `RawTest` (all), `ValuesTest.aMessageIsAHeaderAndABody` |
| `weida_nng_device` and its op | `Nng.deviceAsync(first, second)` completing with a `Forwarding` (`forwarded()`, `dropped()`); `Nng.device(first, second, timeout, unit)`; cancelling the future stops the forwarding | `device(first, second)` → `(forwarded, dropped)`, both surfaces | present; `RawTest.aDeviceForwardsARequestAndItsAnswerBetweenTwoRawSockets`, `.theBlockingDeviceDoesTheSameJob`, `.aDeviceRefusesProtocolsThatDoNotPair`, `.aDeviceStopsWhenItIsCancelled` |
| `weida_nng_pipe_queue`, `weida_nng_pipe_event`, `_notify` | `pipeEvents()`, `pipeEvents(bound, unit)` → `PipeEvents` (`nextEventAsync()`, `nextEvent(timeout, unit)`, `Iterable<PipeEvent>`, `dropped()`, `close()`); `PipeEvent`: `kind()` (`ADD_PRE`, `ADD_POST`, `REM_POST`), `pipe()`, `answered()`, `accept()`, `reject([cause])` (§5) | `pipe_events(bound=)`, `PipeEvents`, `sync.PipeEvents`, `PipeEvent` | present; `PipesTest` (all thirteen), `smoke/Smoke.java` |
| `weida_nng_socket_options` (19 setters, `_validate`, the getters) | `SocketOptions.builder()...build()`, validated and read back by `build()` (§6) | `SocketOptions(**kw)` | present; `OptionsTest` (all) |
| `weida_nng_endpoint_options` | `EndpointOptions.builder().recvMaxSize(bytes).build()`, `recvMaxSize()` (`OptionalLong`) | `EndpointOptions(recv_max_size=)` | present; `EndpointsTest` (all), `OptionsTest.anEndpointOptionIsAReceiveLimitOrNothing` |
| `weida_nng_tls_config` | `Tls.builder()` with `ca(byte[] pem)`, `ca(X509Certificate...)`, `caFile(path)` (any number, in order), `cert(byte[])`, `cert(X509Certificate...)`, `certFile(path)`, `key(byte[])`, `key(PrivateKey)`, `keyFile(path)`, `serverName`, `authMode(AuthMode)`; `AuthMode` `NONE`, `OPTIONAL`, `REQUIRED` | `Tls(ca, cert=, key=, server_name=, auth_mode=)`, `AuthMode` | present; `TlsTest` (all seven), `ValuesTest.tlsDefaultsToRequiredAuthenticationAndNothingElse`, `.theModesAreTheLibrarysConstants`, `.aCaThatHoldsNoPemCertificateIsRefusedWhereItIsWritten`, `.aCaAsPemBytesACertificateObjectOrSeveralIsAccepted`, `.theKeyIsWriteOnly` |
| `weida_nng_message_from_parts`, `_header`, `_body` | `new Message([body[, header]])`, equal by value; built from parts for each raw send and copied out of each raw receive | `Message(body, header=)` | present; `ValuesTest.aMessageIsAHeaderAndABody`, `.messagesCompareByValue`, `RawTest.aMessageGoesOutHeaderFirstAndComesBackAsItArrived` |
| `weida_nng_option_count`, `_name`, `_scope`, `_is_honoured`, `_honoured_by`, `_note`, `_check` | `Nng.OPTIONS` (50 `NngOption` rows: `name()`, `scope()`, `honoured()`, `note()`, `refusal()`, `honouredBy()`), `Nng.option(name)` | `OPTIONS`, `option()` | present; `OptionsTest.theOptionTableAnswersForEveryNameItCarries`, `.theTableIsTheLibrarysFiftyRowsHonouredAndRefused`, `.aNameNngDoesNotHaveIsNotInTheTable`, `.aRefusedOptionSaysWhy` |
| `weida_nng_protocol_count`, `_at` | `Nng.PROTOCOLS` (name to constant, in the library's order), checked against the library's table when `Nng` loads | `PROTOCOLS` | present; `ValuesTest.theProtocolNamesAreTheElevenTheLibraryHas`, `.theProtocolConstantsAreTheWireValues` |
| `weida_nng_version`, `weida_nng_strerror` | `Nng.version()`, `Nng.strerror(code)`, `Nng.libraryPath()` | `version()`, `library_path()` | present; `LoadTest`, `ErrorsTest.everyStatusCodeCarriesItsR9NameAndDescription`, `smoke/Smoke.java` |
| the constants (R7) | `Nng.CONSTANTS` (every `WEIDA_NNG_*` of the header by name, unmodifiable), `Nng.constant(name)`, and Python's ten: `DEFAULT_MAX_SOCKETS`, `DEFAULT_MAX_PIPES`, `DEFAULT_RECV_MAX_SIZE`, `MAX_QUEUE_DEPTH`, `NNG_MAX_TTL`, `SPEC_MAX_TTL`, `NNG_MAXADDRLEN`, `DEFAULT_CLOSE_BUDGET_MS`, `DEFAULT_SURVEY_TIME_MS`, `DEFAULT_RESEND_TIME_MS`; and `DEFAULT_HANDSHAKE_TIMEOUT_MS`, `PIPE_QUEUE_CAPACITY` | the ten | present; `OptionsTest.theDefaultsAreTheLibrarysOwnNumbers`, `ErrorsTest.everyCodeIsTheHeadersConstantByNameAndValue` |
| the `_fd` functions, `weida_nng_poll` | not exposed: the waiter thread polls the descriptors (§5) | `fileno()` on each handle | refused: the JVM has no API that watches a raw descriptor; NIO selectors take channels only |
| the ops (`*_op`) | not exposed: a method starts its op, waits, and closes it when the wait ends | `Op`, internal | refused: an op is the C caller's way to wait |

Every handle class (`Context`, the sockets, the contexts, `PipeEvents`) is `AutoCloseable`:
`close()` releases the handle now, a second `close()` does nothing, and a closed object throws kind
`"Closed"` (`WEIDA_NNG_ECLOSED`) without calling C; its pending futures complete exceptionally
with it. A call takes a lease on the handle for its duration, so a `close()` racing it defers the C
drop until the call has returned, and a handle never closed is dropped once the garbage collector
finds it unreachable (`weida-jvm-core`, [weida-jvm.md](weida-jvm.md) §2). A socket's `close()`
closes its pipe-event stream first (a queue dropped while installed would reject every new pipe);
a context and a `PipeEvents` keep the socket they were made from reachable. Present;
`SurfacesTest.everySocketClassIsAutoCloseableAndRefusesUseOnceClosed`,
`.aClosedContextRefusesASocketWithClosed`, `.theClassesMadeByThePackageHaveNoPublicConstructor`,
`LifecycleTest.aCloseEndsAPendingReceiveWithClosed`, `PipesTest.aClosedSocketClosesItsStreamFirst`.

## 3. Errors

One class, `NngException`, extending `weida-jvm-core`'s `NativeException` (a `RuntimeException`
with `errno()`), the base every weida package's exception shares, so one `catch` handles weida and
the protocol packages alike. It carries:

- `code()`: the enum `NngException.Code`, one constant per R9 code, the `WEIDA_NNG_E*` name without
  its prefix and E (`STATE` to `SYSERR`, then the ABI's `AGAIN`, `INTR`, `INVAL`, `CLOSED`,
  `PANIC`), each with `errno()` and `constantName()` (`"WEIDA_NNG_ESTATE"`); `null` for a code this
  package does not know;
- `errno()`: the positive status code;
- `kind()`: what failed, **the name of the Python package's exception class for it**, which is
  NNG's errno: `"ESTATE"`, `"ETIMEDOUT"`, `"EPEERAUTH"`, ...; `"NngError"` for an unknown code;
- `condition()`: NNG's name for the failure (`"NNG_ESTATE"`), `null` for the ABI's own codes
  (Python's `condition`);
- `getMessage()`: the library's text without its `NNG_E...: ` prefix, which is `condition()`
  (Python's `cause`).

The JNI glue fills them from the thread-local record of the call that failed, read in the same
native call before any Java runs; the ABI's own codes record nothing, so their record is not read
(it would show an earlier failure of the thread).

**Python's 26 exception classes are `kind()` here**, as in the JavaScript package and for the same
reason `weida-jvm` has one `WeidaException` branched on by `code()`: `except weida_nng.ESTATE` is
`if ("ESTATE".equals(e.kind()))`. The mapping is Python's `_errors`, held by each `Code`:

| Library code | `kind()` |
| --- | --- |
| the 19 variants named as NNG names them (`WEIDA_NNG_ESTATE`, `_ETIMEDOUT`, `_EMSGSIZE`, `_ECONNREFUSED`, `_ECONNABORTED`, `_ECONNRESET`, `_EUNREACHABLE`, `_EADDRINUSE`, `_EADDRINVAL`, `_ENOTSUP`, `_EPROTO`, `_EPEERAUTH`, `_EPERM`, `_ENOENT`, `_EREADONLY`, `_EWRITEONLY`, `_ECANCELED`, `_ENOFILES`, `_ESYSERR`) | the name without the prefix |
| the four named like ABI codes (`docs/c/nng.md`, "Errors") | `WEIDA_NNG_EOBJECT_CLOSED` `"ECLOSED"`, `_EINVALID_VALUE` `"EINVAL"`, `_EWOULD_BLOCK` `"EAGAIN"`, `_EINTERRUPTED` `"EINTR"` |
| the ABI's codes | `EAGAIN` `"ETIMEDOUT"` (the caller's own wait giving up), `EINTR` `"EINTR"`, `EINVAL` `"InvalidArgument"`, `ECLOSED` `"Closed"`, `EPANIC` `"Panic"` |

Python fails its import on a `WEIDA_NNG_E*` constant with no class; here
`ErrorsTest.theFamilyIsThe23KindsAndTheAbiCodes` holds every status constant of the header to a
`Code` and a kind that is not the base, and `.everyCodeIsTheHeadersConstantByNameAndValue` every
`Code` to the header. Present; `ErrorsTest` (all fifteen), `RefusalsTest` (every refusal asserts
its kind and its text). A `recvNowait` with nothing queued is NNG's `"EAGAIN"` with condition
`"NNG_EAGAIN"`, and the caller's own timeout is `"ETIMEDOUT"` of code `AGAIN`, where the library's
`recvTimeout` is `"ETIMEDOUT"` of code `TIMEDOUT`: the two are different failures of different
calls (`SocketsTest.aReceiveWhoseCallersOwnDeadlinePassedLosesNothing`,
`.aStalledReceiveBecomesAnErrorRatherThanAHang`).

Strings cross as UTF-8, converted by the shared glue rather than through JNI's modified UTF-8: a
Java string holding a NUL character is refused with an `IllegalArgumentException` naming the
argument before C sees it. Present; `ConvertTest.aNullCharacterIsRefusedNotTruncated`,
`ValuesTest.theServerNameIsAStringWithoutANul`.

## 4. The two surfaces

| Behaviour | Verdict |
| --- | --- |
| Every waiting operation exists twice: `xAsync(..)` returns a `CompletableFuture`, `x(.., timeout, unit)` blocks for it; a passed timeout drops the operation and throws kind `"ETIMEDOUT"` (`Code.AGAIN`), an interrupt drops it and rethrows `InterruptedException`. Python's two surfaces, `weida_nng` (asyncio) and `weida_nng.sync`, are these two, over one set of classes | present; `SurfacesTest.everyMethodThatWaitsHasAFutureAndABlockingTwin` (reflection over every public method of every socket, context, `PipeEvents`, `Context` and `Nng`), the blocking tests (`SocketsTest.theRoundTripRunsUnchangedInBlockingForm`, `.aStalledSendBecomesAnErrorRatherThanAHang`, `ContextsTest.twoThreadsRunTwoTransactionsOnOneSocketAContextEach`, `PipesTest.theBlockingStreamIsAnIteratorOnAThreadOfItsOwn`, `RawTest.theBlockingDeviceDoesTheSameJob`) |
| What never waits is a plain method: `dialNowait`, `closeSocket`, `pipes`, `pipeEvents`, `sendNowait`, `recvNowait`, PUB's and BUS's `send`, `sendToAll` | present; `SurfacesTest.whatNeverWaitsIsAPlainMethod` |
| `nng(7)`'s direction table is the compiler's: a PUB has no receive, a PULL no send; only REQ, REP, SURVEYOR and RESPONDENT open contexts; only SUB subscribes | present; `SurfacesTest.aPubHasNoRecvAndAPullHasNoSend`, `.onlyTheFourProtocolsThatHaveThemOpenContexts`, `.onlySubSubscribes` |
| `cancel` on a future drops the operation: a send not yet queued is withdrawn, a dial or listen stops, a device stops | present; `RawTest.aDeviceStopsWhenItIsCancelled` |
| A receive that is cancelled or times out loses nothing, on every protocol: the take stays in flight in the library's handle, and a message the waiter thread took in the instant the caller gave up goes back to the socket or context (`Wait.Attempt.unclaimed`, `Take.java`) and is the next receive's, Python's kept-message buffer ([nng-py.md](nng-py.md) §9.3) | present; `SocketsTest.aCancelledReceiveLeavesTheSocketUsable`, `.aMessageTakenByACancelledReceiveIsReadByTheNextOne`, `.aReceiveWhoseCallersOwnDeadlinePassedLosesNothing`, `LifecycleTest.aCancelledReceiveOnAContextLeavesItUsable`, `PipesTest.aCancelledWaitForAnEventLosesNothing`, `.aBlockingWaitWithADeadlineTimesOutAndKeepsTheQueue` |
| A timeout of 0 tries once and does not wait | present; `SocketsTest.aTimeoutOfZeroTriesOnceAndDoesNotWait` |
| Two threads may use one socket at once: a receive parked on a socket does not hold it against a send | present; `SocketsTest.twoThreadsMayUseOneSocketAtOnce`, `.aThreadBlockedInAReceiveDoesNotStopAnother` |

## 5. Waiting

| Behaviour | Verdict |
| --- | --- |
| No Java thread blocks inside C: every native call passes `timeout_ms = 0`, and the glue returns "again" as a value instead of throwing it | present by construction (`src/main/c/weida_nng_jni.c`) |
| The daemon thread `weida-nng-waiter` runs `weida_nng_poll` over the descriptors of every pending wait on this package's handles plus a wake pipe; when a descriptor turns readable the timeout-0 attempt runs again there, and a result completes the future through `ForkJoinPool.commonPool()`, so no caller's stage runs on the waiter | present ([weida-jvm.md](weida-jvm.md) §4, `weida-jvm-core`); every `io` test past its first "again" |
| **The pipe-event queue is served while the operations that need it are awaited** (`docs/c/implementing.md`, "the rule for bindings"; mqtt-jvm's authenticator queue): a `nextEventAsync()`, or a thread in the stream's iterator, started before `socket.dialAsync(..)` waits on the queue's descriptor while the dial waits on the op's, both registered with the one waiter thread, so the `ADD_PRE` question the dial raises is answered while the dial is awaited. A thread that blocks in a dial and is also the only one that would answer deadlocks the dial until the queue's bound (the handshake timeout's default, or `pipeEvents(bound, unit)`) rejects the pipe, which is the C library's rule and is documented on `PipeEvents`; an unanswered question never hangs | present; `PipesTest.aRejectedPipeNeverBecomesOneAndTheDialSaysWhy` (the question and the dial both pending on the waiter), `.anAddPreQuestionIsAnsweredAndThePipeIsToldOfAfterwards`, `.theBlockingStreamIsAnIteratorOnAThreadOfItsOwn`, `.aQuestionNobodyAnswersRejectsThePipeWhenItsBoundRunsOut`, `smoke/Smoke.java` |
| The stream is the application's to iterate, with the verdict on the event, as in Python and JavaScript: an `ADD_PRE` arrives when a connection does, which for a listener is after `listen` returned, at no operation anyone awaits, so a handler served only during waits would answer some questions and not others ([nng-py.md](nng-py.md) §9.8, [nng-js.md](nng-js.md) §4). An `ADD_PRE` event is answered once (`accept()` or `reject(cause)`; again is kind `"Closed"`); one left unanswered and collected rejects; a socket has one stream until it is closed (kind `"ESTATE"` otherwise); `close()` removes the gate, then drops the queue, and ends a waiting `nextEventAsync()` with kind `"Closed"` and a waiting iteration with its end | present; `PipesTest.anEventAnswersOnce`, `.aSocketHasOneGateUntilItIsClosed`, `.closingTheStreamEndsAWaitingIterationAndAWaitingNextEvent` |
| An idle JVM exits: the waiter and cleaner threads are daemons | present; `smoke/Smoke.java` exits on its own |

## 6. Options

`SocketOptions.builder()` sets the options one per method; `build()` builds the C options (the TLS
terms included), runs `weida_nng_socket_options_validate`, and reads every field back from the
library, defaults included, so no default is typed twice; the options are immutable. A refusal of
the library is the `NngException` thrown by `build()` (kind `"EINVAL"`); an option a socket type
does not have is refused when that socket opens, by NNG's name for it (kind `"ENOTSUP"` naming
`NNG_OPT_SENDBUF` for a `sendDepth` on REQ, `NNG_OPT_SUB_SUBSCRIBE` for a `subscribe` on anything
but SUB, the latter before the socket opens so that it holds no place in the context). A value the
package refuses itself (negative, `null`) is an `IllegalArgumentException` or
`NullPointerException` where it is set.

| Python keyword | Java | Verdict |
| --- | --- | --- |
| `recv_max_size`, `send_depth`, `recv_depth`, `max_pipes`, `max_addresses`, `max_pipes_per_peer`, `max_tls_handshakes`, `max_ttl` | `recvMaxSize`, `sendDepth`, `recvDepth`, `maxPipes`, `maxAddresses`, `maxPipesPerPeer`, `maxTlsHandshakes`, `maxTtl` (a `long`; `sendDepth` and `recvDepth` read as `OptionalLong`, empty where the protocol's own applies) | present; `OptionsTest.everyOptionIsReadBackAsWritten`, `.anImpossibleConfigurationIsRefusedAtConfigurationTime`, `ConvertTest.integersAreHeldToTheirCType` |
| `send_timeout`, `recv_timeout`, `reconnect_min`, `reconnect_max`, `handshake_timeout`, `message_timeout`, `idle_timeout`, `resend_time`, `survey_time` (seconds) | `sendTimeout`, `recvTimeout`, `reconnectMin`, `reconnectMax`, `handshakeTimeout`, `messageTimeout`, `idleTimeout`, `resendTime`, `surveyTime`, each `(duration, unit)`, in whole milliseconds of the unit; read as `...Millis()`, an `OptionalLong` where NNG waits forever (`sendTimeoutMillis`, `recvTimeoutMillis`) or has no limit (`messageTimeoutMillis`, `idleTimeoutMillis`) | present; `OptionsTest.theConnectionBoundsDefaultToTheLibrarysOwnAndAreSettable`, `.aTimeoutNoDurationCanHoldIsRefusedOrSaturatedNotAPanic`, `ConvertTest.durationsAreWholeMillisecondsOfTheirUnit`, `.unsetIsTheAbisNoneAndZeroIsZero` |
| `sub_prefer_new`, `subscribe` (a prefix or a list), `tls` | `subPreferNew(boolean)`, `subscribe(prefix)` (repeatable, in order; the empty prefix admits everything), `tls(Tls)` | present; `OptionsTest.prefixesAreASubscriptionEachInOrder`, `ValuesTest.optionsCarryTheTlsTheyWereGiven`, `RefusalsTest.aSubscriptionOnASocketWithoutSubscriptionsIsRefusedByName` |
| An option a protocol does not have | refused when the socket opens, by NNG name | present; `RefusalsTest.aBufferAProtocolDoesNotHaveIsRefusedWhenTheSocketOpens`, `.aRefusedSocketDoesNotHoldAPlaceInTheContext` |
| `EndpointOptions(recv_max_size=)` | `EndpointOptions.builder().recvMaxSize(bytes)`; 0 is unlimited | present; `EndpointsTest` (all) |
| `Tls(ca, cert=, key=, server_name=, auth_mode=)`: PEM bytes or a path (read at construction), `ca` also a list | `Tls.builder()`: PEM bytes, a path read when the builder is told it (a missing file is a `FileNotFoundException` at that line), an `X509Certificate`, a `PrivateKey`; `ca` any number of times, joined in order; the key is write only (`hasKey()`); a CA that holds no PEM certificate is refused by `build()` (kind `"EINVAL"`) | present; `TlsTest.theTermsAreReadFromFilesKeysAndCertificatesAsObjects`, `ValuesTest` (the TLS rows) |
| `Context(max_sockets=, worker_threads=, close_budget=)` | `Context.builder().maxSockets(n).workerThreads(n).closeBudget(duration, unit)` | present; §2 |

## 7. Values a caller reads

`Nng.version()`, `Nng.libraryPath()`, `Nng.strerror(code)`, `Nng.PROTOCOLS`, `Nng.OPTIONS`,
`Nng.option(name)`, `Nng.CONSTANTS` (§2); `PipeInfo`, `PipeEvent`, `Broadcast`, `NngOption`,
`Received` and `Forwarding`: each copied out when it arrives and immutable, so holding one pins
nothing of the connection (an unanswered `PipeEvent` holds its question until answered). Every
class has a `toString()` (Python's `__repr__`): a value names its fields, a socket its protocol and
pipes, a context its id, and a closed one says `(closed)` rather than throwing.

## 8. Deliberate differences from the Python package

| Python | Java | Why |
| --- | --- | --- |
| two surfaces: `weida_nng` (asyncio) and `weida_nng.sync` (blocking, `PipeEvents.recv(timeout=)`, a blocking `device`), and the sockets, contexts and stream exist twice | one class per handle, each waiting method as `xAsync(..)` and as its blocking twin (§4) | Java has both idioms in one API, `CompletableFuture` and a blocking call with a timeout, as `weida-jvm` and `weida-mqtt-jvm` do; `test_sync.py`'s cases are the blocking tests of §4. Its cases about two surfaces (`test_the_two_surfaces_talk_to_each_other`, `test_the_context_the_sockets_and_the_pipe_stream_differ_and_nothing_else`, `test_sync_is_a_submodule_under_both_spellings`, `test_the_top_level_classes_are_the_asyncio_surface`) have no counterpart |
| `socket.close()` is `nng_close`, `socket.drop()` releases | `closeSocket()` is `nng_close`, `close()` releases | `close()` is `AutoCloseable`'s, which try-with-resources calls, and every handle of the JVM packages releases its handle there; `nng_close` keeps the Python name with the noun added |
| the sync surface's `send` and `recv` take no timeout; `recv_timeout` and `send_timeout` bound them | every blocking method takes `(timeout, unit)`, the caller's own wait (kind `"ETIMEDOUT"`, code `AGAIN`), beside the socket's options (code `TIMEDOUT`) | a Java blocking call is bounded by its caller (`Future.get(timeout, unit)`), as in every JVM package; the library's bounds stay options (R4) |
| durations in seconds (floats), rounded to milliseconds | `(duration, TimeUnit)` in, converted to whole milliseconds of the unit (`TimeUnit.toMillis`, truncating, saturating at `Long.MAX_VALUE`); `...Millis()` out, `OptionalLong` where Python returns `None` | Java's convention for durations, as `weida-mqtt-jvm`; `ConvertTest.durationsAreWholeMillisecondsOfTheirUnit` replaces `test_milliseconds_round_not_truncate` |
| a duration no clock can hold is `EINVAL`; an integer the C type cannot hold, a protocol name it does not have, an `auth_mode` that is not one: `ValueError`; a value of the wrong type: `TypeError` | a negative duration or count, an unknown protocol or mode: `IllegalArgumentException`; a missing value: `NullPointerException`; a value of the wrong type does not compile | the shared argument checks of the JVM packages (`weida-jvm-core`'s `Args`); a value the library itself refuses is still kind `"EINVAL"`. `test_a_str_is_not_a_payload`, `test_seconds_that_are_not_numbers_are_type_errors`, `test_tls_must_be_a_tls` and the JavaScript package's "options are checked by type" are the compiler's |
| keyword arguments | a builder per value (`SocketOptions`, `EndpointOptions`, `Tls`, `Context`), immutable once built | the Java idiom for many optional fields |
| 26 exception classes with `errno`, `cause`, `condition` | one `NngException` with `kind()`, `getMessage()`, `condition()`, `code()` (§3) | as `weida-jvm`, `weida-mqtt-jvm` and the JavaScript package; the class name is the `kind()`, `cause` is the message |
| a payload is `bytes`; other bytes-likes are copied | a `byte[]`, kept and read when the message is sent, not copied; a received body is its own array | Java has no immutable byte array, so a copy would only add one (`ConvertTest.aPayloadIsTheArrayGiven`), as in `weida-mqtt-jvm`; the library copies the body when the send starts |
| a raw receive answers `(pipe, Message)`, a device `(forwarded, dropped)` | `Received` (`pipe()`, `message()`), `Forwarding` (`forwarded()`, `dropped()`) | Java has no tuples |
| `PipeEvent.kind` `"add_pre"`, `"add_post"`, `"rem_post"` | `PipeEvent.Kind.ADD_PRE`, `ADD_POST`, `REM_POST` (and `UNKNOWN` for a newer library's) | an enum is Java's closed set of names |
| `pipe_events(bound=)` (seconds), `PipeEvents.next_event()`, `sync.PipeEvents.recv(timeout=)`, iteration | `pipeEvents(bound, unit)`, `nextEventAsync()`, `nextEvent(timeout, unit)`, `Iterable<PipeEvent>` (a blocking iterator, ending when the stream is closed) | the two surfaces in one (§4) |
| `PipeInfo.uid`, `gid`, `pid` and `tls_verified` are `None` off their transport | `OptionalLong` and `Optional<Boolean>` | Java's absent value |
| unsigned 64-bit counts and limits up to 2^64 - 1 | a `long`, so at most `Long.MAX_VALUE`; a larger value from the library is capped there | Java has no unsigned 64-bit type |
| a pipe id, a `uint32` | a `long` (0 to 4294967295; another is an `IllegalArgumentException`) | an `int` would turn the upper half negative |
| `Tls` paths are read at construction | `caFile`, `certFile`, `keyFile` read when the builder is told the path | the line that names the file is the one that fails, as in Python; a builder has no other line |
| the key's bytes are an immutable `bytes` the package does not wipe | the key is a `byte[]` held by the `Tls` value and not wiped | as in Python: the library's copy is wiped when the C terms are dropped (`docs/c/nng.md`), the caller's is the caller's ([nng-py.md](nng-py.md) §9.1) |
| `Message` and `Broadcast` compare with `==` | `equals` and `hashCode` by value | Java's value equality |
| an exception survives `pickle` | absent: `NngException` is `Serializable` as every `Throwable` is, but no test holds a round trip and the package does not promise one across versions | Java serialization of exceptions is no API a caller of this package needs |
| the GIL released while a sync call blocks (`test_a_blocked_thread_does_not_hold_the_gil`) | `SocketsTest.aThreadBlockedInAReceiveDoesNotStopAnother` | the same claim: one thread parked in a receive does not stop another; a blocked Java thread waits on a future, never inside C |
| Ctrl-C ends a blocked receive (`test_ctrl_c_ends_a_receive_with_no_peer_and_no_deadline`) | an interrupt of the blocked thread drops the wait and rethrows `InterruptedException`; a `PipeEvents` iterator rethrows kind `"EINTR"` with the interrupt status set | Java delivers no SIGINT to a thread; `Thread.interrupt()` is its way to end a blocking call (`weida-jvm-core`'s `Wait.get`) |
| no event loop in the process (`test_no_event_loop_is_running_while_this_suite_runs`, `test_no_event_loop_exists_in_this_process`) | — | no counterpart: the JVM has no ambient event loop |
| the Proactor fallback (`test_proactor.py`) | — | it serves an asyncio loop that cannot watch a descriptor (Windows); here the waiter thread watches every descriptor with the library's own `weida_nng_poll`, one path |
| `PAIR v1` has `send_nowait` and no `recv_nowait`; the raw socket has no `recv_nowait` | the same | kept as Python has it, as JavaScript does |
| `BusSocket.send_excluding`, `rebroadcast`; `implicit_context` | `implicitContext()` present; the BUS extras absent | as JavaScript: `implicit_context` is one line of the C ABI; the BUS extras need a cooked BUS receive that names its pipe, which neither package has (§11) |

What the package adds over Python, each from the C ABI (the JavaScript package's additions):
`implicitContext()`, `resendTimeMillis()`, `surveyTimeMillis()`, `maxTtl()`,
`Context.maxInprocNameBytes()`, `Nng.strerror`, `Nng.CONSTANTS`, `DEFAULT_HANDSHAKE_TIMEOUT_MS`,
`PIPE_QUEUE_CAPACITY`, `NngException.code()`, and `Tls` takes `X509Certificate` and `PrivateKey`
beside PEM bytes and paths.

## 9. Test evidence

Every case of the Python suite has a Java test, in the tier Python has it in, except the rows of §8
that have no counterpart; the JavaScript suite's additions are here too. 154 tests, 156 runs: 69
unit, 85 `io` in 87 runs. Measured on darwin-arm64 (Temurin 25, locally, uv's cache holding pynng
0.9.0: 156 run, 156
passed, none skipped or aborted) and in the `jvm-linux-amd64` and `jvm-linux-arm64` jobs (the unit
tier on every push: 69 passed; both tiers with the tier forced to `ci`: 150 passed, the six of
`InteropTest` aborted, no pynng there).

| Python | Java |
| --- | --- |
| `tests/unit/test_convert.py` (9) | `ConvertTest` (8: seven of the nine, `test_milliseconds_round_not_truncate` being `durationsAreWholeMillisecondsOfTheirUnit`; `test_a_str_is_not_a_payload` and `test_seconds_that_are_not_numbers_are_type_errors` are the compiler's, §8; and `aPayloadIsTheArrayGiven`) |
| `tests/unit/test_errors.py` (16) | `ErrorsTest` (15: fourteen of the sixteen, the parametrised `test_a_class_is_named_for_its_errno_and_exported` being `everyCodeIsTheHeadersConstantByNameAndValue`; `test_an_exception_survives_pickling` has no counterpart (§8), `test_a_success_is_returned` tests Python's internal `_errors.check`, whose JNI counterpart returns the status in C; and the JavaScript package's `everyStatusCodeCarriesItsR9NameAndDescription`) |
| `tests/unit/test_load.py` (3) | `LoadTest` (2: `test_the_package_version_is_pep_440` has no counterpart; `smoke/Smoke.java` checks the jar's version) |
| `tests/unit/test_options.py` (17) | `OptionsTest` (15: `test_tls_must_be_a_tls` and `test_a_duration_that_is_not_a_number_is_a_type_error` are the compiler's) |
| `tests/unit/test_surfaces.py` (16) | `SurfacesTest` (15: twelve of the sixteen, `test_the_asyncio_methods_are_coroutines_and_the_sync_ones_are_not` being `everyMethodThatWaitsHasAFutureAndABlockingTwin`; the four about an event loop or a second surface have no counterpart (§8); and `theClassesMadeByThePackageHaveNoPublicConstructor`, `aClosedContextRefusesASocketWithClosed`, `everySocketClassIsAutoCloseableAndRefusesUseOnceClosed`) |
| `tests/unit/test_values.py` (16) | `ValuesTest` (14), `TlsTest.theTermsAreReadFromFilesKeysAndCertificatesAsObjects` (`test_a_path_is_read_when_the_object_is_built`, I/O) and `RawTest.aMessageGoesOutHeaderFirstAndComesBackAsItArrived` (`test_a_message_round_trips_through_the_library`, a socket) |
| `tests/integration/test_contexts.py` (4) | `ContextsTest` (6: the four, `test_sync.py`'s two transactions on one socket, the implicit context) |
| `tests/integration/test_endpoints.py` (3) | `EndpointsTest` (3; `test_the_blocking_surface_takes_endpoint_options_too` is `aDiallerTakesEndpointOptionsToo`) |
| `tests/integration/test_interop.py` (6) | `InteropTest` (6, all run in the acceptance, §1) |
| `tests/integration/test_lifecycle.py` (11) | `LifecycleTest` (12: the eleven, `test_the_blocking_shutdown_is_the_same_answer` inside `aShutdownReportsTheSocketsStillOpenAndRefusesNewOnes`; and `aClosedContextHasNoShutdownLeft`, `theReadingsOfTheProtocolsAreTheOptionsInForce`) |
| `tests/integration/test_pipes.py` (11) | `PipesTest` (13: the eleven and the JavaScript package's "closing the stream ends a waiting iteration" and "a dropped socket closes its stream first") |
| `tests/integration/test_raw.py` (9) | `RawTest` (9: eight of the nine, `test_the_blocking_device_and_raw_sockets_do_the_same_job` being `theBlockingDeviceDoesTheSameJob`; `test_a_raw_socket_takes_messages_and_not_bodies` is the compiler's; and the message round trip of `test_values.py`) |
| `tests/integration/test_refusals.py` (10) | `RefusalsTest` (10) |
| `tests/integration/test_sockets.py` (13, the first over three transports: 15 runs) | `SocketsTest` (19, the first over the same three transports: 21 runs; the thirteen, `test_sync.py`'s round trip, stalled receive, stalled send and GIL case, the caller's own deadline, a timeout of 0) |
| `tests/integration/test_sync.py` (10) | seven: five in `SocketsTest` (the round trip, the stalled receive and send, the GIL case, the subscription filter: every `io` test of this package is on the blocking surface unless it names a future), `ContextsTest.twoThreadsRunTwoTransactionsOnOneSocketAContextEach` and `RefusalsTest.aBufferAProtocolDoesNotHaveIsRefusedWhenTheSocketOpens`; `test_no_event_loop_is_running_while_this_suite_runs`, `test_the_two_surfaces_talk_to_each_other` and `test_ctrl_c_ends_a_receive_with_no_peer_and_no_deadline` have no counterpart (§8) |
| `tests/integration/test_tls.py` (7) | `TlsTest` (7: the six; `test_the_same_exchange_on_the_blocking_surface` is every one of them, which block; and the path read of `test_values.py`) |
| `tests/integration/test_proactor.py` (4) | no counterpart (§8) |

**Against the NNG C library** (pynng 0.9.0 over NNG 1.11.0, `InteropTest`, all six run in the
acceptance on darwin-arm64): `theCLibraryIsTheOneThisTestClaims`,
`aRequestFromTheCLibraryIsAnsweredByThisPackage` (REP bound, the C library dialling),
`aRequestFromThisPackageIsAnsweredByTheCLibrary` (REQ dialling),
`aPublicationFromTheCLibraryIsFilteredByThisSubscriber` (the prefix filter and the `discarded`
count asserted), `workPushedByThisPackageIsPulledByTheCLibrary`,
`aSurveyFromTheCLibraryIsAnsweredByThisRespondent`. REQ/REP in both roles and on both sides of the
bind; the rest in one role each, over loopback TCP. Not covered, as in Python and JavaScript: PAIR
v0, PAIR v1 and BUS against the C library, `ipc://` against it, and TLS against it (every TLS test
is this package on both sides).

Out-pointer reads, which an addon of the JavaScript package read in the same argument list as the
call writing them and got before the call when gcc built it on x86-64 ([mqtt-js.md](mqtt-js.md)
§8), are each a statement after the call here, and the tests that read them (a broadcast's counts,
a raw send's pipe, a device's counts, a shutdown's number, a pipe's credentials) run in the CI's
`io` tier on both Linux platforms. No test asserts a wall-clock bound.

## 10. Packaging and Android

| Row | Verdict |
| --- | --- |
| `build/weida-nng-jvm.jar` (class files for Java 17, `--release 17`), carrying the natives of the platform it was built on as `native/<platform>/libweida_nng_jni.<ext>` and `native/<platform>/libweida_nng.<ext>`, each with its `.sha256`, extracted at first use into the cache directory of [weida-jvm.md](weida-jvm.md) §6; it keeps the package contract of `crates/jvm/shared/README.md` (`package.properties`), so the jvm jobs, `android-libweida` and `publish-maven` build, test, smoke, package and publish it with no job naming it | present; `build.sh`, `package.sh` checks what the jar carries, `crates/jvm/shared/check.sh` |
| The JNI library links no weida library: it is compiled against the loader stub `weida_nng_dyn.h` and opens its C library at run time, refusing one that reports another version | present; `build.sh` checks the JNI library's `NEEDED` entries (ELF) or load commands (Mach-O); `LoadTest.theLibraryIsOfThisPackagesVersion` |
| The loader rule: weida-nng-jvm opens `libweida_full` of weida-native-full when that is on its class path at exactly its version, else its own `libweida_nng`; `Nng.libraryPath()` says which | present; `LoadTest.thisProcessFollowsTheLoaderRule`, `combination/Combination.java` |
| weida-nng-jvm, weida-jvm and weida-native-full on one class path open `libweida_full` once and share its instance | present; `crates/jvm/shared/combine.sh` runs `combination/Combination.java`: both packages report weida-native-full's `libraryPath()`, weida's in-process round trip runs while an NNG receive waits on its descriptor (answered only after it), the JDK's foreign function API opening the same path reads the error record a failing call of weida-nng left on the same thread, and the process maps exactly one weida library (`/proc/self/maps`, dyld's image list on macOS) |
| The jars run alone with no Rust toolchain on `PATH` | present; `package.sh` runs `smoke/Smoke.java` from a fresh directory holding only `weida-nng-jvm.jar` and `weida-jvm-core.jar`: the jar's `Implementation-Version`, `WEIDA_WORKSPACE_VERSION` and `Nng.version()` agree, it opened its own `libweida_nng`, the values, the option table and the refusals, a REQ/REP round trip over `inproc://` with its pipe admitted by the pipe-event stream while the dial is awaited, a cancelled receive that loses nothing, the round trip over loopback TCP, a survey, and a dial to a closed port that fails kind `"ECONNREFUSED"` |
| The jar's `Implementation-Version` is the workspace version; no version is committed in the package | present; `smoke/Smoke.java` |
| Android: `libweida_nng` cross-built for arm64-v8a, armeabi-v7a, x86_64 and x86 at API 24 with the JNI library beside it (at `-Werror`, the 32-bit ABIs included), which has no `NEEDED` entry for a weida library; the Java sources compiled against API 24's `android.jar` at language level 8 (no lambdas or method references in the main sources, no `java.time`, `java.nio.file`, `java.util.Base64`, `Cleaner` or records: files are read with `java.io`) | present; `android-libweida` (`crates/jvm/shared/android.sh` over every package) |
| Android loading, R8: `System.loadLibrary("weida_nng_jni")` from the APK, which opens `libweida_full.so` or `libweida_nng.so` by file name; `src/main/consumer-rules.pro` keeps the constructors the JNI glue calls (`PipeInfo`, `Received`) on top of the shared rules | present by construction; not run (no device or emulator job, [weida-jvm.md](weida-jvm.md) §5) |
| Maven Central: `net.doodleshnookie:weida-nng-jvm` (the jar with the natives of `linux-amd64` and `linux-arm64`) and `net.doodleshnookie:weida-nng-jvm-android` (the AAR), each with its POM (`weida-jvm-core` a dependency, `weida-native-full` an optional one), sources and javadoc jars, signatures and checksums | present as a dry run: `publish-maven` on a manual run builds, signs, checks and lists both |
| macOS | present on arm64 by hand: `build.sh`, both test tiers, `package.sh` and the combination run on darwin-arm64; no job builds the package there |
| Windows | absent: no Windows JVM job, and the waiter's wake pipe is POSIX ([weida-jvm.md](weida-jvm.md) §6) |

## 11. What is not mapped

| C ABI | Verdict |
| --- | --- |
| `weida_nng_context_owned` | present through `_owned_with`, with a configuration that sets only what was given |
| `weida_nng_endpoint` and its accessors (`_parse`, `_url`, `_transport`, `_transport_name`, `_host_kind`, `_host`, `_port`, `_ipc_path`, `_inproc_name`, `_tls_server_name`, `_has_wildcard_port`, `_enforces_recv_max_size`) | absent, as in Python and JavaScript: a URL is a string, `dial` and `listen` parse and refuse it, and a pipe's `url()` is `_endpoint_url` of its endpoint |
| `weida_nng_dialer_id`, `_endpoint`, `_close`; `weida_nng_listener_id`, `_endpoint`, `_close` | absent, as in Python ([nng-py.md](nng-py.md) §6): `dial` and `listen` answer the URL and drop the handle; closing one endpoint without the socket is not offered |
| `weida_nng_message_new`, `_from_body`, `_clone`, `_len`, `_is_empty`, `_wire_len`, the four `_header_u32` functions, `_split_header_off_body`, `_encoded_len`, `_encode`, `_equals`, `weida_nng_declared_len` | absent, as in Python and JavaScript: a `Message` is an immutable header and body, built from parts for each raw send; the header words are bytes the application reads and writes itself |
| `weida_nng_socket_options_clone`, `_validate_for`, `_reconnect_delay_us`, `_tls`, `_pipe_config`; a socket's `_options` | absent: the `SocketOptions` value is the caller's copy, validated for the protocol where the socket opens |
| `weida_nng_pipe_config` and its functions | absent, as in Python: the queue sizes a protocol derives from the options |
| `weida_nng_endpoint_options_with_recv_max_size`, `_recv_max_size` | absent: the Java value holds the limit |
| `weida_nng_tls_config_validate`, `_auth_mode`, `_has_ca`, `_has_cert`, `_has_key`, `_has_server_name` | absent: the Java value holds them; a dial or listen validates for its role |
| `weida_nng_pipe_queue_set_bound_ms` | absent, as in Python: the bound is set when the stream is made (`pipeEvents(bound, unit)`) |
| `weida_nng_protocol_name`, `_wire_id`, `_peer`, `_can_send`, `_can_recv`, `_has_contexts`, `_has_buffers`, `_full_when_sending`, `_full_when_receiving`, `_require_contexts`, `_require_buffers`, `_require_direction` | absent, as in Python: the classes are the direction table (a PUB has no receive), and an option a protocol lacks is refused where the socket opens |
| `weida_nng_option_lookup`, `_require_honoured`, `_refusal`, `weida_nng_refusal_reason` | present as `Nng.option(name)` and each row's `refusal()` (the text of `_check`) |
| `weida_nng_polyamorous_absent` | refused, as in Python: no option asks for polyamorous PAIR v1 |
| `weida_nng_bus_socket_send_excluding`, `_rebroadcast`, `weida_nng_bus_ingress_of` | absent, as in Python ([nng-py.md](nng-py.md) §6): a cooked BUS receive does not name its pipe; `new RawSocket(context, "bus")` with `sendToAllExcluding` is a forwarder's shape |
| `weida_nng_context_shutdown` on a context that sockets outlive | present; the number of them is the answer, not an error |

## 12. Sources

`crates/jvm/weida-nng-jvm/`: `src/main/c/` (`weida_nng_jni.c`, `glue.h`), `src/main/kinds.txt`,
`src/main/consumer-rules.pro`, `src/main/java/net/doodleshnookie/weida/nng/`, `src/test/`,
`package.properties`, `build.sh`, `test.sh`, `develop.sh`, `package.sh`, `smoke/Smoke.java`,
`combination/Combination.java`, `README.md`; `crates/jvm/weida-jvm-core/` (`Wait.java`,
`Waiter.java`, `Handle.java`, `NativeException.java`, `Pem.java`, `Args.java`);
`crates/jvm/shared/` (its `README.md`, `src/`, `tools/Kinds.java`, the scripts, `testing/`);
`crates/nng/weida-nng-c/include/weida_nng.h` and `weida_nng_dyn.h`; [nng-c.md](nng-c.md),
[../c/nng.md](../c/nng.md), [nng-py.md](nng-py.md), [nng-js.md](nng-js.md),
[mqtt-jvm.md](mqtt-jvm.md), [weida-jvm.md](weida-jvm.md), [nng.md](nng.md).
