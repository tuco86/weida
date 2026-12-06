# AMQP 1.0 for the JVM and Android (`crates/jvm/weida-amqp-jvm`, against the C ABI `libweida_amqp` and the Python package `weida_amqp`) — feature parity

## 1. What a row means

The package `weida-amqp-jvm` (`net.doodleshnookie:weida-amqp-jvm`, and
`net.doodleshnookie:weida-amqp-jvm-android` for Android) is one JNI library written in C against
`weida_amqp.h`, shared by the desktop JVM and Android, with a Java API on top in the package
`net.doodleshnookie.weida.amqp`: the AMQP 1.0 client of `crates/amqp/weida-amqp` for Java, over
its C ABI `libweida_amqp` ([amqp-c.md](amqp-c.md), [../c/amqp.md](../c/amqp.md)). It has two
references, and every row is read against both:

- the **C ABI**: every function of `weida_amqp.h` is mapped here or has a row in §11 saying why
  not;
- the **Python package** `weida_amqp` ([amqp-py.md](amqp-py.md)), which is the API reference: its
  classes, methods and options are here in Java idiom (builders, `CompletableFuture`s and their
  blocking twins with a timeout, `AutoCloseable`, `Iterable`, camelCase), and every deliberate
  difference is a row of §8.

The protocol-level parity against AMQP 1.0 itself is [amqp.md](amqp.md) and is not repeated. The
JavaScript package ([amqp-js.md](amqp-js.md)) made the same choices where Java has the same
reasons, and this document says where; the MQTT package ([mqtt-jvm.md](mqtt-jvm.md)) set the Java
idiom. Verdicts are **present** (with the test), **refused** (with the reason) or **absent**
(with the reason); there is no "partial".

The infrastructure the package shares with `weida-jvm` (handles, waits, the waiter thread, the
exception base, the loader, PEM) is `weida-jvm-core`, and the build, the JNI C helpers and the
test helpers are `crates/jvm/shared` (its `README.md`: the package contract, the loader rule, the
kind tables); [weida-jvm.md](weida-jvm.md) §2 to §6 describe them and hold here unless a row
below says otherwise.

The tests are `crates/jvm/weida-amqp-jvm/src/test/java/net/doodleshnookie/weida/amqp/`: 105 unit
tests (`AmqpValueTest`, `ValuesTest`, `ErrorsTest`, `OptionsTest`, `ConvertTest`, `SurfacesTest`,
`LoadTest`: the codec, messages, termini, outcomes, errors, options, the surface; no socket but a
connect refused before it dials) and 50 tagged `io` (`LinkTest`, `MessagesTest`, `SaslTest`,
`TlsTest`, `SyncTest` against the scripted peer of `Peer.java` on loopback, TLS with certificates
from the `openssl` command line; `InteropTest` against fe2o3-amqp 0.18.4). `test.sh` runs them
against the package's jar with the JUnit Platform Console Standalone 6.1.3 and `-Xcheck:jni`. No
test has a time limit (`AGENTS.md`): a blocking call takes the shared `Waits.WAIT` (an hour), and
the shared `StillWaiting` extension reports a test running past ten seconds. `smoke/Smoke.java`
runs from a fresh directory holding only the two jars (§10).

**Which peer.** The foreign one is **fe2o3-amqp 0.18.4**, run as the Rust example
`crates/amqp/weida-amqp/examples/fe2o3_peer.rs` for one connection, as for the Python and
JavaScript packages. `Fe2o3.java` finds it under `$CARGO_TARGET_DIR`, else the workspace's
`target/`, in the debug or the release profile, and where it has not been built the three tests
are aborted by a JUnit assumption naming the command that builds it,
`cargo build -p weida-amqp --example fe2o3_peer`. Everything else runs against the scripted peer,
which needs nothing. The jvm jobs do not yet put the peer the `c-abi` job builds where the tests
look (the python jobs do), so in CI the three are aborted (§9).

### 1.1 How the package is built

The JNI library is `src/main/c/weida_amqp_jni.c` (one native method per `weida_amqp.h` function
the package uses, a few over two) and `src/main/c/glue.h` (what the shared C side needs of
`libweida_amqp`), compiled with `crates/jvm/shared/src` (the loader, the handle kinds, the
strings, the held byte arrays, the exceptions) against the loader stub `weida_amqp_dyn.h`: it
links no weida library and opens `libweida_full` of weida-native-full when that is on the class
path at this version, else the `libweida_amqp` the jar carries. `src/main/kinds.txt` lists the 44
handle kinds whose `_drop` and `_fd` the shared tools generate the table of (a link and a session
are watched through their `_events_fd`). Every call passes `timeout_ms = 0`; a wait that would
block returns `AGAIN` as a value, and `weida-jvm-core`'s waiter thread watches the handle's
descriptor (§5). Unlike the MQTT package, whose values are built by one native call from all their
fields, the natives here are fine-grained, as the JavaScript addon's: AMQP's values are many and
nested (a source inside link options, an outcome inside a settle), so the Java side builds a C
handle setter by setter and reads one getter by getter, and drops it. A `byte[]` goes into C
through the shared `held` helpers (pinned or copied for exactly one call); an out-value is read
after the call that writes it, in its own statement, never in the same argument list (the gcc
x86-64 ordering [mqtt-js.md](mqtt-js.md) §8 records).

| File | What it holds |
| --- | --- |
| `Amqp.java` | `connectAsync`, the functions and the constants (§2, §7) |
| `AmqpException.java` | the one exception class (§3) |
| `Connection.java`, `Session.java`, `Link.java` | the handle classes |
| `Message.java`, `Source.java`, `Target.java`, `TlsClient.java`, `ConnectOptions.java`, `BeginOptions.java`, `AttachOptions.java`, `Disposition.java` | the values a caller builds, each with its builder or factories |
| `Delivery.java`, `Sections.java`, `Outcome.java`, `Credit.java`, `Windows.java`, `Negotiated.java`, `Sent.java`, `Pending.java`, `RemoteOpen.java`, `ConnectionSettings.java`, `LinkEvent.java`, `SessionEvent.java`, `ErrorCondition.java` | the values a caller reads |
| `AmqpValue.java`, `Symbol.java`, `Described.java` | the small AMQP codec of what the library carries encoded (§7) |
| `Role.java`, `SenderSettleMode.java`, `ReceiverSettleMode.java`, `Durability.java`, `ExpiryPolicy.java`, `DistributionMode.java`, `TlsMode.java`, `ConnectionState.java`, `SessionState.java`, `LinkState.java`, `Named.java` | the enumerations, each the header's constants under the specification's names |
| `Native.java`, `Values.java`, `AmqpHandle.java` | the native methods and what the package needs inside |

## 2. Classes

| C ABI | Java (`net.doodleshnookie.weida.amqp`) | Python | Verdict |
| --- | --- | --- | --- |
| `weida_amqp_context_owned`, `weida_amqp_connection_connect` and its op | `Amqp.connectAsync(host, port[, options])` completing with a `Connection`, and the blocking `Amqp.connect(host, port[, options], timeout, unit)`: the options built and validated, a context of `workerThreads` (1) made, the connect started on it and the context dropped (the connection keeps its reactor), the op awaited through its descriptor and dropped on every path (cancelling the future drops it, which aborts the connect) | `connect(host, port, **kw)` | present; every `io` test; `LinkTest.aCancelledConnectLeavesNothingBehind` |
| `weida_amqp_connection` | `Connection`: `beginAsync([options])`, `closeAsync([condition, description])`, `closedAsync()` (`"closed"`, `"closed: <condition>"`, `"failed: <reason>"`), each with its blocking twin; `remote()`, `state()`, `isUsable()`, `options()`; `close()` | `Connection` with the same; no `options()` | present; `MessagesTest.theConnectionReportsWhatThePeerOpenedWith`, `.theConnectionReadsBackTheOptionsItWasMadeWith`, `LinkTest.detachingEndingAndClosingSayWhy`, `.aConditionIsItsOwnKind` |
| `weida_amqp_connection_remote`, `weida_amqp_remote_open_*` | `Connection.remote()`: a `RemoteOpen` (`containerId`, `hostname`, `maxFrameSize`, `channelMax`, `idleTimeOutMillis`, `offeredCapabilities`, `desiredCapabilities`, `outgoingFrameSize`) | `remote()`, a dict of the same eight | present; `MessagesTest.theConnectionReportsWhatThePeerOpenedWith` |
| `weida_amqp_connection_state`, `weida_amqp_state_kind`, `_is_usable`, `_condition`, `_failure`; `weida_amqp_connection_closed` and its op | `state()` (a `ConnectionState`), `isUsable()`, `closedAsync()` | `state()` (a word), `is_usable()`, `closed()` | present; as above |
| `weida_amqp_connection_get_options`, the getters of `weida_amqp_connection_options` | `Connection.options()`: a `ConnectionSettings`, every value the connection was made with (the TLS terms were spent building it; the password is never handed back) | — | present, an addition (as JavaScript's); `MessagesTest.theConnectionReadsBackTheOptionsItWasMadeWith`, `SaslTest`, `TlsTest`, `OptionsTest.theDefaultsAreTheLibrarys` |
| `weida_amqp_connection_begin` and its op, `weida_amqp_session_options` | `Connection.beginAsync(BeginOptions)`; NULL options where every value is the library's | `begin(**kw)` | present; every `io` test that begins |
| `weida_amqp_session` | `Session`: `attachAsync(name, role, address[, options])`, `flowAsync(echo)`, `endAsync([condition, description])`, `nextEventAsync()`, each with its blocking twin; `outgoingChannel()`, `incomingChannel()`, `windows()`, `state()`, `maySend()`, `events()`, `connection()`; `close()` | `Session`; no events | present; `LinkTest.theSessionWindowsAreReadable`, `.aSessionReportsHowItEnded` |
| `weida_amqp_session_attach` and its op, `weida_amqp_link_options` | `Session.attachAsync`: a sender names a target and a receiver a source; a whole `Source` or `Target` in `AttachOptions` takes the address's place, and an address or `dynamic` beside a terminus of this end is an `IllegalArgumentException` | `attach(name, role, address=None, **kw)` | present; `OptionsTest` (the attach tests), `LinkTest.theAnsweringAttachIsDataAndIsReadable` |
| `weida_amqp_session_events_fd`, `_next_event`, `weida_amqp_session_event_*` | `Session.nextEventAsync()`: a `SessionEvent` (`ENDED` with its `error()`) or `null`; `Session.events()`, an `Iterable` | — | present, an addition from the C ABI (as JavaScript's); `LinkTest.aSessionReportsHowItEnded` |
| `weida_amqp_link` | `Link`: reads `name()`, `role()`, `outputHandle()`, `inputHandle()`, `negotiated()`, `remoteSource()`, `remoteTarget()`, `credit()`, `state()`, `maySend()`, `unsettled()`, `session()`; credit `grantCreditAsync(n)`, `drainAsync()`, `stopAsync()`, `replenishSessionWindowAsync()`; sending `sendAsync(message \| body)`, `sendNowaitAsync(message)`, `sendPayloadAsync(octets)`, `settledAsync(deliveryId)`; receiving `nextDeliveryAsync()`, `for (Delivery d : link)`, `nextEventAsync()`, `events()`; settling `acceptAsync`, `rejectAsync`, `releaseAsync`, `modifyAsync`, `settleRangeAsync`; `detachAsync([closed, condition, description])`; each waiting one with its blocking twin; `close()` | `Link` with the same, no events | present; `LinkTest`, `MessagesTest`, `SyncTest` |
| `weida_amqp_link_send` and its op, `weida_amqp_sent` | `Link.sendAsync` completes with the delivery's terminal state, an `Outcome` (`null` on a link that settles on send); `sendNowaitAsync` with a `Sent` (`deliveryId`, `deliveryTag`, `frames`). Cancelling `sendAsync` cancels the send, or, once the message is on the wire, the wait for its outcome | `send`, `send_nowait` | present; `LinkTest.aSendCompletesWithTheOutcomeThePeerCommittedTo`, `.aRejectionArrivesAsAnOutcomeWithItsReason`, `MessagesTest.sendNowaitReturnsTheDeliveryAndSettledWaitsForItsOutcome`, `.aSenderInSettledModeHasNoOutcomeToWaitFor` |
| `weida_amqp_link_send_payload` and its op | `Link.sendPayloadAsync(octets)`: an encoded message sent as its octets (a forwarder's send) | — | present, an addition (as JavaScript's); `MessagesTest.anEncodedMessageIsSentAsItsOctets` |
| `weida_amqp_link_settled` and its op | `Link.settledAsync(deliveryId)`; a delivery this end does not hold is kind `"Configuration"`; an outcome the op took as a cancelled or timed-out wait gave up is kept for the next `settled` of that delivery (Python's salvage, §5) | `settled` | present; `MessagesTest.sendNowaitReturnsTheDeliveryAndSettledWaitsForItsOutcome`, `SyncTest.aSettledWaitThatTimesOutLosesNothing` |
| `weida_amqp_link_next_delivery`, `_events_fd`, `weida_amqp_delivery` | `Link.nextDeliveryAsync()`, `nextDelivery(timeout, unit)`, and the link as an `Iterable<Delivery>` | `next_delivery()`, `async for` | present; `LinkTest.nothingArrivesBeforeCreditIsGranted`, `.theDeliveriesAreIterable`, `.aReceiveCancelledWhileWaitingLosesNoDelivery`, `.aReceiveThatTimesOutLosesNothingAndLeavesTheLinkUsable`, `InteropTest.aDeliveryFromAFe2o3SenderIsSettledFromJava` |
| `weida_amqp_link_next_event`, `weida_amqp_link_event_*` | `Link.nextEventAsync()`: a `LinkEvent` of type `DELIVERY`, `OUTCOME` (`deliveryId`, `outcome`, `settled`), `FLOW` (`credit`) or `DETACHED` (`error`), or `null`; `Link.events()`. Reading an outcome here takes it, so a link is read either through the events or through a send and `settled`, not both | — | present, an addition from the C ABI (as JavaScript's); `LinkTest.theLinkEventsReportTheFlowTheOutcomeAndTheDetach` |
| `weida_amqp_link_grant_credit`, `_drain`, `_stop`, `_replenish_session_window` and their ops | `grantCreditAsync(n)` (sets, does not add), `drainAsync()`, `stopAsync()` (link-credit 0 with echo), `replenishSessionWindowAsync()` | the same | present; `LinkTest.nothingArrivesBeforeCreditIsGranted`, `.aDrainAndAStopGoOutAsFlows` |
| `weida_amqp_link_accept`, `_reject`, `_release`, `_modify`, `_settle` and their ops, `weida_amqp_outcome_new` and its setters | `acceptAsync(id)`, `rejectAsync(id[, condition, description])`, `releaseAsync(id)`, `modifyAsync(id, deliveryFailed, undeliverableHere)` (`Boolean`, `null` leaves the node's policy in charge), `settleRangeAsync(first, last, Disposition)` | the same, `settle_range(first, last, name, **kw)` | present; `LinkTest.theSettlingCallsReachThePeerAsTheirDispositions` (each disposition read off the wire), `ValuesTest.theFourStates`, `.receivedIsNotAnOutcome`, `.aMisspelledNameIsRefusedNotDefaulted` |
| `weida_amqp_link_detach`, `weida_amqp_session_end`, `weida_amqp_connection_close` and their ops | `detachAsync([closed, condition, description])`, `endAsync([condition, description])`, `closeAsync([condition, description])` | the same | present; `LinkTest.detachingEndingAndClosingSayWhy` (each performative read off the wire) |
| the link accessors (`_name`, `_role`, `_output_handle`, `_input_handle`, `_get_state`, `_negotiated`, `_remote_source`, `_remote_target`, `_credit`, `_may_send`, `_unsettled`), the session accessors (`_outgoing_channel`, `_incoming_channel`, `_get_state`, `_windows`, `_may_send`) | plain methods; an accessor that answers `EAGAIN` while an operation of the same object runs is asked again a millisecond later (§5) | the same, coroutines | present; `LinkTest.theAnsweringAttachIsDataAndIsReadable`, `.theSessionWindowsAreReadable`, `SyncTest.aLinkIsReadFromOneThreadWhileAnotherWaitsOnIt` |
| `weida_amqp_link_unsettled`, `weida_amqp_unsettled`, `weida_amqp_pending` | `Link.unsettled()`: `Pending` records (`deliveryId`, `deliveryTag`, `ours`, `theirs` as `Outcome`s or `null`, `settledHere`, `settledThere`) | `unsettled()`: `(id, tag, ours, theirs, settled_here)` tuples | present; `MessagesTest.sendNowaitReturnsTheDeliveryAndSettledWaitsForItsOutcome`, `LinkTest.theSettlingCallsReachThePeerAsTheirDispositions` |
| `weida_amqp_version`, `weida_amqp_strerror`, `weida_amqp_unmapped_channel_condition` | `Amqp.version()`, `Amqp.libraryPath()`, `Amqp.strerror(code)`, `Amqp.unmappedChannelCondition()` | `version()`, `library_path()` | present; `LoadTest`, `ErrorsTest.everyStatusCodeIsACodeCarryingItsNameAndADescription`, `OptionsTest.theDefaultsAreTheLibrarys`, `smoke/Smoke.java` |
| the constants (R7) | `Amqp.CONSTANTS` (every `WEIDA_AMQP_*` of the header by name, an unmodifiable map) and `Amqp.constant(name)`; `PORT`, `SECURE_PORT`, the `DEFAULT_*` and `MAX_TIMEOUT_MS`; the enumerations carry their constants | the constants Python exports | present; `OptionsTest.theDefaultsAreTheLibrarys`, `ConvertTest.everyEnumerationIsTheHeadersConstants` |
| the `_fd` functions, `weida_amqp_poll` | not exposed: the waiter thread polls the descriptors (§5) | `fileno()` | refused: the JVM has no API that watches a raw descriptor; NIO selectors take channels only |
| the ops (`*_op`) | not exposed: a method starts its op, waits, and closes it when the wait ends | `Op`, internal | refused: an op is the C caller's way to wait |

Every handle class (`Connection`, `Session`, `Link`) is `AutoCloseable`: `close()` releases the
handle now, a second `close()` does nothing, and a closed object throws kind `"HandleClosed"`
(`WEIDA_AMQP_ECLOSED`) without calling C; its pending futures complete exceptionally with it (a
link's pending `settled` waits too, whose ops it holds). A call takes a lease on the handle for
its duration, so a `close()` racing it defers the C drop until the call has returned, and a handle
never closed is dropped once the garbage collector finds it unreachable (`weida-jvm-core`,
[weida-jvm.md](weida-jvm.md) §2). `Connection.close()` is that release and not the AMQP `close`,
as `Client.close()` of the MQTT package is not its DISCONNECT and `Runtime.close()` of weida-jvm is
not its shutdown: the goodbye is `closeAsync()` (and `close(timeout, unit)`, its blocking twin),
said first; the C connection lives on while a session or link made from it does (R13). A session
keeps its connection object and a link its session (as Python's `_parent`). Present;
`LinkTest.closingALinkEndsItsPendingReceiveWithHandleClosed`,
`SurfacesTest.theHandlesAreMadeByTheLibraryAndClosedByTheCaller`.

## 3. Errors

One class, `AmqpException`, extending `weida-jvm-core`'s `NativeException` (a `RuntimeException`
with `errno()`), the base every weida package's exception shares. It carries:

- `code()`: the enum `AmqpException.Code`, one constant per R9 code (`IO` to `CONFIGURATION`, then
  the ABI's `AGAIN`, `INTR`, `INVAL`, `CLOSED`, `PANIC`), each with `errno()` and `constantName()`
  (`"WEIDA_AMQP_ECONNECTION_CLOSED"`); `null` for a code this package does not know;
- `errno()`: the positive status code;
- `kind()`: what failed, **the name of the Python package's exception class for it**;
- `condition()`: the `amqp:...` symbol the peer or this client closed with, as it appeared on the
  wire, or the step a handshake timed out in (Python's `condition`);
- `reasonCode()`: the SASL code of kind `"Sasl"` (Python's `reason_code`);
- `osCode()`: the raw OS error of kind `"Io"` (Python's `os_errno`);
- `getMessage()`: the library's text (Python's `cause`).

The JNI glue fills them from the thread-local record of the call that failed, read in the same
native call; the ABI's own codes record nothing and carry `strerror`'s text, never an earlier
failure's. `AmqpException.CONDITIONS` maps each condition kind to its symbol, unmodifiable
(Python's `CONDITIONS`).

**Python's exception classes are `kind()` here**, as in the JavaScript and MQTT packages: so
`except weida_amqp.LinkStolen` is `if ("LinkStolen".equals(e.kind()))`. The mapping is Python's
`_errors.class_of`, implemented once in `AmqpException`:

| Library code | `kind()` |
| --- | --- |
| `WEIDA_AMQP_ECONNECTION_CLOSED`, `WEIDA_AMQP_ELOCAL` with one of the 28 conditions of Part 2 §2.8.15-§2.8.18 and Part 4 §4.5.8 | the condition's: `"InternalError"`, `"NotFound"`, `"UnauthorizedAccess"`, `"DecodeError"`, `"ResourceLimitExceeded"`, `"NotAllowed"`, `"InvalidField"`, `"NotImplemented"`, `"ResourceLocked"`, `"PreconditionFailed"`, `"ResourceDeleted"`, `"IllegalState"`, `"FrameSizeTooSmall"`, `"ConnectionForced"`, `"ConnectionFramingError"`, `"ConnectionRedirect"`, `"SessionWindowViolation"`, `"SessionErrantLink"`, `"SessionHandleInUse"`, `"SessionUnattachedHandle"`, `"LinkDetachForced"`, `"LinkTransferLimitExceeded"`, `"LinkMessageSizeExceeded"`, `"LinkRedirect"`, `"LinkStolen"`, `"TransactionUnknownId"`, `"TransactionRollback"`, `"TransactionTimeout"` |
| the same with any other symbol (`com.example:...`), or none | `"Closed"`, `"Local"`, the symbol kept in `condition()` |
| the 17 library codes | `"Io"`, `"Runtime"`, `"Decode"`, `"Encode"`, `"BadProtocolHeader"`, `"SecurityLayerRequired"`, `"VersionMismatch"`, `"Sasl"`, `"NoSharedSaslMechanism"`, `"Tls"`, `"Closed"`, `"Local"`, `"IdleTimeout"`, `"WriteTimeout"`, `"HandshakeTimeout"`, `"ConnectionGone"`, `"Configuration"` |
| the ABI's codes | `EAGAIN` `"Timeout"` (the caller's own wait giving up), `EINTR` `"Interrupted"`, `EINVAL` `"InvalidArgument"`, `ECLOSED` `"HandleClosed"` (a dropped handle, not `"Closed"`, the peer closing), `EPANIC` `"Panic"` |
| a code this package does not know | `"AmqpError"` (Python's base class) |

Present; `ErrorsTest.theFamilyIsThe17VariantsThe28ConditionsAndTheAbiCodes` (the status codes
held to the header's constants), `.theConditionTableIsTheSpecifications`,
`.everyStatusCodeIsACodeCarryingItsNameAndADescription`, `.anInstanceCarriesItsKindItsCodeAndTheMessage`,
`.aConditionBeatsTheVariantThatCarriedIt`, `.aVendorConditionFallsBackToTheVariant`,
`.aConditionMeansNothingToAFailureThatIsNotAClose`, `.theNamesThatReadAlikeStayApart`,
`.aRefusedSaslCarriesItsCode`, `.aCodeThisPackageDoesNotKnowIsTheBaseAndSaysSo`,
`.anIoFailureCarriesTheOsError`, `.aRefusedOptionNamesTheValue`,
`.theAbiCodesRecordNothingAndAreNotConfusedWithAnEarlierFailure`; `LinkTest.aConditionIsItsOwnKind`
(a peer's close), `SaslTest.aPeerThatOffersAnotherMechanismIsANamedFailure`.

A refusal of a name (a role, a settle mode, a durability, an expiry policy, a distribution mode, a
TLS mode, an outcome) is kind `"Configuration"` with the names of the set, as Python's: the
enumerations' `named(String)` are the string entry points, and `"received"` is refused as an
outcome with its reason. Strings cross as UTF-8, converted by the shared glue; a Java string
holding a NUL character is refused with an `IllegalArgumentException` naming the argument before
C sees it. Present; `ConvertTest.aNulCharacterIsRefusedNotTruncated`,
`OptionsTest.aNameOutsideTheSetIsRefusedWithTheNames`, `ValuesTest.aNameOutsideTheSetIsRefusedWithTheNames`.

## 4. The two surfaces

| Behaviour | Verdict |
| --- | --- |
| Every waiting operation exists twice: `xAsync(..)` returns a `CompletableFuture`, `x(.., timeout, unit)` blocks for it through `weida-jvm-core`'s `Wait.get`; a passed timeout drops the operation and throws kind `"Timeout"` (`Code.AGAIN`), an interrupt drops it and rethrows `InterruptedException`, exactly as in the MQTT package. Python's two surfaces, `weida_amqp` (asyncio) and `weida_amqp.sync`, are these two | present; `SurfacesTest.everyWaitingOperationHasABlockingTwinThatTakesATimeout` (reflection over every public `xAsync`), `SyncTest`, the blocking calls of every `io` test |
| `cancel` on a future drops the operation, which cancels it in the library (as Python's cancelled task); a cancelled connect closes its socket | present; `LinkTest.aCancelledConnectLeavesNothingBehind` |
| A receive that is cancelled or times out loses nothing: the take stays in flight in the library, and a delivery or event the waiter thread took in the instant the caller gave up goes back to the link (`Wait.Attempt.unclaimed` of `weida-jvm-core`) and is the next receive's, Python's kept-event buffer | present; `LinkTest.aReceiveCancelledWhileWaitingLosesNoDelivery`, `.aReceiveThatTimesOutLosesNothingAndLeavesTheLinkUsable`, `SyncTest.anInterruptEndsABlockingReceiveAndTheDeliveryGoesToTheNextOne` |
| Leaving an iteration of a link early leaves it usable (as Python's `async for ... break`) | present; `LinkTest.theDeliveriesAreIterable` |
| One thread reads a link while another waits on it | present; `SyncTest.aLinkIsReadFromOneThreadWhileAnotherWaitsOnIt` |

## 5. Waiting

| Behaviour | Verdict |
| --- | --- |
| No Java thread blocks inside C: every native call passes `timeout_ms = 0`, and the glue returns `AGAIN` as a value instead of throwing it | present by construction (`src/main/c/weida_amqp_jni.c`) |
| The daemon thread `weida-amqp-waiter` runs `weida_amqp_poll` over the descriptors of every pending wait on this package's handles plus a wake pipe; when a descriptor turns readable the timeout-0 attempt runs again there, and a result completes the future through `ForkJoinPool.commonPool()`, so no caller's stage runs on the waiter | present ([weida-jvm.md](weida-jvm.md) §4, `weida-jvm-core`); every `io` test past its first `AGAIN` |
| A read of a link or a session (`credit()`, `negotiated()`, `remoteSource()`, `remoteTarget()`, `state()`, `windows()`, `maySend()`, `unsettled()`, `inputHandle()`, `incomingChannel()`) answers `EAGAIN` while an operation of the same object runs ([../c/amqp.md](../c/amqp.md)); there is no descriptor for "the operation ended", so the read asks again a millisecond later until it answers, as Python's `Read.sync` does; closing the handle ends it with `"HandleClosed"`, an interrupt with `"Interrupted"` (the interrupt status set again) | present; `LinkTest` (every read), `SyncTest.aLinkIsReadFromOneThreadWhileAnotherWaitsOnIt` |
| A cancelled or timed-out `settled` keeps an outcome its op took (Python's salvage): the op is a handle of the link's own, waited once more before it is closed when the wait ended without a result, and an outcome found, or one the waiter took in the instant the caller gave up, is the next `settled` of that delivery's; `sendAsync` cancelled once its message is on the wire keeps the outcome the same way | present; `SyncTest.aSettledWaitThatTimesOutLosesNothing` |
| An idle JVM exits: the waiter and cleaner threads are daemons | present; `smoke/Smoke.java` exits on its own |

## 6. Options

`ConnectOptions.builder()` sets the options one per method; `build()` checks the SASL choice and
validates the rest by building the C options and running `weida_amqp_connection_options_validate`,
and the options are immutable, every one read back by a getter (the password excepted). The TLS
terms are read when a connect configures the connection, and refused there, before it dials. A
refusal of the library is the `AmqpException` (kind `"Configuration"`); a value the package
refuses itself is an `IllegalArgumentException` or `NullPointerException` where it is set.
`BeginOptions` and `AttachOptions` are built the same way; the link options are validated
(`weida_amqp_link_options_validate`) where an attach starts.

| Python keyword | Java | Verdict |
| --- | --- | --- |
| `container_id` (`"weida-amqp-py"`) | `containerId` (`"weida-amqp-jvm"`) | present; `MessagesTest.theConnectionReadsBackTheOptionsItWasMadeWith`, `OptionsTest.theDefaultsAreTheLibrarys` |
| `hostname`, `max_frame_size`, `channel_max`, `offered_capabilities`, `desired_capabilities`, `max_resolved_addresses`, `worker_threads` | `hostname`, `maxFrameSize`, `channelMax`, `offeredCapabilities(...)`, `desiredCapabilities(...)`, `maxResolvedAddresses`, `workerThreads` | present; `OptionsTest.aFrameSizeBelowTheMinimumNamesIt`, `.theTypesAreHeld`, `MessagesTest.theConnectionReadsBackTheOptionsItWasMadeWith` |
| `idle_time_out`, `handshake_timeout`, `close_budget`, `write_timeout` (seconds) | `idleTimeOut`, `handshakeTimeout`, `closeBudget`, `writeTimeout`, each `(duration, unit)` in whole milliseconds of the unit; an idle time-out of 0 advertises none | present; `OptionsTest.aDurationTheClockCannotExpressIsAnException`, `.anIdleTimeOutOfZeroAdvertisesNone` |
| `sasl_user` + `sasl_password`, `sasl_anonymous`, `sasl_external` (True or an authorization identity) | `saslUser` + `saslPassword`, `saslAnonymous(true)`, `saslExternal(true)` or `saslExternal(authzid)`; two mechanisms, or PLAIN with half its pair, are kind `"Configuration"` at `build()` | present; `OptionsTest.twoSaslMechanismsAreRefused`, `.plainNeedsBothAUserAndAPassword`, `SaslTest`, `TlsTest.aClientIdentityIsPresentedAndExternalAuthenticatesWithIt`, `.anExternalAuthorizationIdentityIsTheInitialResponse` |
| `tls`, `tls_mode` (`"direct"` with `tls`, `"layered"`), `tls_server_name` | `tls(TlsClient)`, `tlsMode(TlsMode)` (`DIRECT` with TLS terms), `tlsServerName` | present; `TlsTest` |
| `begin(incoming_window=, outgoing_window=, handle_max=, offered_capabilities=, desired_capabilities=)` | `BeginOptions.builder()` with the same, camelCase | present; `LinkTest.theSessionWindowsAreReadable`, `ConvertTest.integersAreHeldToTheirCType` |
| `attach(..., snd_settle_mode=, rcv_settle_mode=, max_message_size=, dynamic=, source=, target=)` | `AttachOptions.builder()` with the same, camelCase, as enumerations; and `initialDeliveryCount`, `offeredCapabilities`, `desiredCapabilities` from the link options of the C ABI | present; `OptionsTest.everySettleModeIsAccepted`, `.theFurtherOptionsOfAnAttachAreReadBackAsWritten`, `.aWholeTerminusAndTheOtherEnds`, `.aDynamicNodeIsAskedForWithoutAnAddress`, `.theTerminusOfThisEndIsNotNamedTwice` |

## 7. Values a caller reads, and the codec

`Delivery`, `Sections`, `Outcome`, `Credit`, `Windows`, `Negotiated`, `Sent`, `Pending`,
`RemoteOpen`, `ConnectionSettings`, `LinkEvent`, `SessionEvent`: each copied out of its C handle
when it arrives (the handle dropped in the same Java call) and immutable, so holding one pins
nothing of the connection; none has a public constructor. A `Delivery`'s sections are decoded
once, on the first method that needs them, and kept (`body()`, `header()`, `properties()`,
`applicationProperties()`, `messageAnnotations()`, `deliveryAnnotations()`, `footer()`,
`bareMessage()`); a payload that does not decode throws kind `"Decode"` from each and is not
cached, and the delivery stays settleable. `Sections.decode(octets)` reads any encoded message.
Every class has a `toString()`; an `Outcome`'s is its name. Present;
`MessagesTest.theSectionsAPeerWroteAreReadOnceAndKept`,
`.aMessageThatDoesNotDecodeIsADecodeFailureAndStaysSettleable`, `LinkTest.aDeliveryHandsBackTheSameObjectsOnEveryAccess`,
`SurfacesTest.whatIsReadFromTheLibraryIsNotBuilt`.

`AmqpValue` is the codec of the values the library carries as encoded bytes and interprets none
of (annotations, the footer, application property values, terminus filters and node properties,
a default outcome, an `amqp-value` or `amqp-sequence` body), the port of Python's `_amqp_value`
and JavaScript's `amqp-value.js`: `encode(value[, symbolKeys])`, `decode(octets)`. `null`,
`Boolean`, `Long`/`Integer`/`Short`/`Byte` (long), `BigInteger` (long, or ulong above it),
`Double`/`Float` (double), `String`, `Symbol`, `byte[]` (binary), `UUID`, `List`, `Map` and
`Described` encode; decoding gives every integer and a timestamp as a `Long` (a ulong past
`Long.MAX_VALUE` as a `BigInteger`), a float or double as a `Double`, a char as a `String`, an
array as a `List`, a decimal as its octets, a map in the order of the encoding, every collection
unmodifiable. Octets that are not exactly one value (cut short, followed by more, an unknown
constructor, a map of an odd count) and a value with no encoding are an
`IllegalArgumentException` naming the type. Present; `AmqpValueTest` (all), `ValuesTest`.

## 8. Deliberate differences from the Python package

| Python | Java | Why |
| --- | --- | --- |
| two modules: `weida_amqp` (asyncio) and `weida_amqp.sync` (blocking) | one class per handle, each waiting method as `xAsync(..)` and as its blocking twin (§4) | Java has both idioms in one API, as `weida-jvm` and `weida-mqtt-jvm` do; the sync surface's tests (`test_sync.py`) are `SyncTest` and the blocking calls of the other `io` tests |
| `sync.Link.next_delivery(timeout=)` returns `None` when the timeout passes, as at the end of the link | `nextDelivery(timeout, unit)` throws kind `"Timeout"` when it passes and returns `null` only at the end; every blocking method takes a timeout | the convention of `core.Wait.get` and of `weida-mqtt-jvm`'s `Events.receive`: a timeout is not the end of the stream, and one blocking method returning `null` for it would be the odd one out; `LinkTest.aReceiveThatTimesOutLosesNothingAndLeavesTheLinkUsable` |
| `Connection.close()` is the AMQP close | `closeAsync()` / `close(timeout, unit)` is the AMQP close; `close()` (`AutoCloseable`) releases the handle | the convention of every JVM package: `close()` releases a handle now (mqtt's `Client.close()` beside `disconnect`, weida's `Runtime.close()` beside `shutdown`), and try-with-resources must not block on a peer; AMQP names its goodbye "close", so the goodbye keeps the name in its async form and its blocking twin (§2) |
| keyword arguments | a builder per value (`ConnectOptions`, `BeginOptions`, `AttachOptions`, `Source`, `Target`, `TlsClient`), factories for a message's body (`Message.data`, `Message.text`, `Message.value`, `new Message(bytes)`) and a disposition (`Disposition.accepted()`, ...), and overloads for the conditions of a close, an end, a detach and a rejection | the Java idiom for many optional fields; a value is immutable once built |
| names as strings: roles, settle modes, durabilities, expiry policies, distribution modes, TLS modes, outcomes, states | enumerations (`Role`, `SenderSettleMode`, ..., `Outcome.Type`, `ConnectionState`, ...), each with `specName()` and `named(String)`, which refuses another name with Python's text | the compiler refuses a misspelling a string would carry to run time; `named` keeps Python's refusal for a name read from configuration |
| `Message(body, text=True)`, a `str` body refused without it | `Message.text(String)`, `Message.data(byte[])`, `Message.value(Object)` | the factory chooses the section, so a string cannot be mistaken for bytes; Python's TypeError has no counterpart |
| a `Message` and fields given to `send` together are a TypeError | `send(Message)` and `send(byte[])` only | the overloads leave nothing to give twice |
| durations in seconds (floats): `idle_time_out`, `handshake_timeout`, `close_budget`, `write_timeout`, `ttl` | `(duration, TimeUnit)` in, whole milliseconds of the unit (`TimeUnit.toMillis`, truncating); `...Millis()` out, `OptionalLong` where Python returns `None` | Java's convention for durations, as in `weida-mqtt-jvm` |
| `Source(timeout=)`, whole seconds | `timeoutSeconds` | the protocol counts a terminus timeout in seconds, and the name says so |
| about 50 exception classes | one `AmqpException` with `kind()` (§3) | as `weida-jvm` and the other packages; the class name is the `kind()` |
| `ValueError`/`TypeError` for a value the package refuses | `IllegalArgumentException` / `NullPointerException` where it is set; a refusal that is kind `"Configuration"` in Python is an `AmqpException` of that kind | the mapping `weida-mqtt-jvm` set |
| `Symbol`, a `str` subclass equal to its text | `Symbol`, its own type, equal to another `Symbol` and never to a `String`; a decoded map's symbol keys are their text, so `annotations.get("x-opt-route")` reads an annotation | Java has no string subclass; the map keys follow the JavaScript package's plain object, and encoding an annotation-like map spells string keys as symbols again; `AmqpValueTest.aSymbolIsItsOwnTypeAndAMapKeyIsItsText` |
| `int` (long, ulong above), `float` (double) | `Long` and the smaller boxes as long, `BigInteger` as long or ulong, `Double`/`Float` as double; decoding gives `Long`, `BigInteger` past `Long.MAX_VALUE`, `Double` | Java's boxed types |
| `uuid.UUID` in, the 16 bytes out (a `message_id` read back as bytes) | `java.util.UUID` in and out | the round trip keeps the type the sender chose, as JavaScript's `Uuid`; `ValuesTest.anIdentifierIsOneOfFourTypes` |
| `datetime` with a time zone for a timestamp | milliseconds since the epoch, or a `java.util.Date` | the time type on every Android level the package supports (`java.time` is not on API 24 for every type) |
| `Outcome == "accepted"` | `outcome.name()`, `outcome.type() == Outcome.Type.ACCEPTED`, `toString()` | no operator overloading; two `Outcome`s with the same fields are `equals`, as two terminus values are |
| an outcome's `error` is a `(condition, description)` tuple | `ErrorCondition` (`condition()`, `description()`) | a record names its fields; the same type is a detach's and an end's error |
| `remote()` is a dict, `idle_time_out` in seconds | `RemoteOpen`, `idleTimeOutMillis()` | a value class per C value |
| `Windows.as_dict()` | `Windows.asMap()` and the getters | the same six |
| `unsettled()` gives `(id, tag, ours, theirs, settled_here)` tuples, outcomes by name | `Pending` records with the `Outcome`s and `settledThere` | every field of `weida_amqp_pending`, as the JavaScript package's records (which give the names) |
| `header()` and `properties()` are dicts | `Sections.Header` and `Sections.Properties` with typed getters and `asMap()` | a value class with the dict beside it |
| a `bytes` payload is kept, other bytes-likes copied | a `byte[]` given is kept and read when the message is encoded (at each send); a value read is the object's own array | Java has no immutable byte array, as in `weida-mqtt-jvm` |
| `__repr__`, pickling of an exception | `toString()`; `AmqpException` is `Serializable` as every `Throwable` is, but no test holds a round trip | as `weida-mqtt-jvm` |
| the GIL released while a sync call blocks | — | no counterpart: a blocked Java thread waits on a future, never inside C |
| the Proactor fallback (`test_proactor.py`) | — | it serves an asyncio loop that cannot watch a descriptor (Windows); here the waiter thread watches every descriptor with `weida_amqp_poll`, one path; its round trips are `LinkTest`'s |

What the package adds over Python, each from the C ABI (the JavaScript package's additions):
`Connection.options()`, session and link events, `Link.sendPayloadAsync`, `remoteSource()`,
`remoteTarget()`, `Delivery.bareMessage()`, `Sections.decode`, `Message.encode()`, `Source` and
`Target` `encode()` and `decode()`, the link's `initialDeliveryCount` and capabilities, the
`Credit`, `Windows` and `Pending` fields past Python's, `Amqp.strerror`, `Amqp.CONSTANTS`,
`unmappedChannelCondition()` and the further defaults, `AmqpException.code()`.

## 9. Test evidence

Every case of the Python suite has a Java test, in the tier Python has it in or a lower one,
except the rows of §8 that have no counterpart; the JavaScript suite's cases are here too. 155
tests: 105 unit, 50 `io`. Measured on darwin-arm64 (Temurin 25, locally, fe2o3_peer built,
`openssl` present: 155 run, 155 passed, none skipped or aborted) and in the `jvm-linux-amd64` and
`jvm-linux-arm64` jobs (the unit tier: 105 passed; both tiers, as on the nightly and a release tag:
152 passed, the three `InteropTest` cases aborted by their assumption because the jobs have no
fe2o3 peer).

**Against fe2o3-amqp 0.18.4** (`InteropTest`, 3): `aSendIsAcceptedByAFe2o3Receiver`,
`aDeliveryFromAFe2o3SenderIsSettledFromJava` (the peer's own send returns only once the accept has
landed, so the assertion is the peer's exit status), `aBlockingPipelinedSendIsSettledByTheSamePeer`
(Python's third case runs the first on its synchronous surface: here the blocking forms, the
delivery handed back at once and its outcome waited for apart).

**Against the scripted peer** (`Peer.java`, a `ServerSocket`, a `javax.net.ssl` listener or a
socket upgraded to TLS after the TLS protocol header, answering frame by frame, its encoder written
by hand and independent of the package's): `LinkTest` (17: the cases of `test_asyncio.py` and of
`link.test.js`, a cancelled receive and a cancelled connect, the link and session events, every
settling call read off the wire as its disposition, drain and stop read as flows, detach, end and
close read with their conditions, a closed link ending its receive), `MessagesTest` (10:
`test_messages.py`, a payload sent as its octets, a sender in settled mode, the options read back),
`SaslTest` (3: `test_sasl.py`), `TlsTest` (14: `test_tls.py`, direct and layered, an authority as
PEM, a file, `X509Certificate`s and several, a client identity as PEM and as an `X509Certificate`
chain with a `PrivateKey`), `SyncTest` (3: an interrupted receive, a `settled` that times out, a
link read from one thread while another waits). Those values are read through out-pointers, which
an addon of the JavaScript MQTT package read in the same argument list as the call writing them
and got before the call when gcc built it on x86-64 ([mqtt-js.md](mqtt-js.md) §8); the glue here
calls, checks, then reads, and these tests run in the CI's `io` tier on both Linux platforms.

**In process**: `AmqpValueTest` (`test_amqp_value.py`, and a uuid, a map of integer keys, a ulong
past the longs), `ValuesTest` (`test_values.py`, through the library's encoder and decoder),
`ErrorsTest` (`test_errors.py`), `OptionsTest` (`test_options.py`, and the refusals of the other
suites that open no socket), `ConvertTest` (`test_convert.py`, through the package's API, and every
enumeration held to the header), `SurfacesTest` (`test_surfaces.py`'s claims, by reflection),
`LoadTest` (`test_load.py`).

The Python suite's wall-clock bound (`test_sync.py` asserts the receive waited 0.2 s or more) is
not ported: `AGENTS.md` forbids asserting a wall-clock bound, and
`LinkTest.aReceiveThatTimesOutLosesNothingAndLeavesTheLinkUsable` keeps what it is about, that the
expiry leaves the link alone.

**What `closed()` reports after this end closed with a condition.** A connection's closed state
keeps the condition the peer's `close` carried, not one the caller gave `close`
([../c/amqp.md](../c/amqp.md)): a connection this end closed with a condition, answered by a plain
`close`, reports `closed`. `LinkTest.detachingEndingAndClosingSayWhy` asserts that and reads the
condition this end sent off the wire.

## 10. Packaging and Android

| Row | Verdict |
| --- | --- |
| `build/weida-amqp-jvm.jar` (class files for Java 17, `--release 17`), carrying the natives of the platform it was built on as `native/<platform>/libweida_amqp_jni.<ext>` and `native/<platform>/libweida_amqp.<ext>`, each with its `.sha256`, extracted at first use into the cache directory of [weida-jvm.md](weida-jvm.md) §6; it keeps the package contract of `crates/jvm/shared/README.md` (`package.properties`), so the jvm jobs, `android-libweida` and `publish-maven` build, test, smoke, package and publish it with no job naming it | present; `build.sh`, `package.sh` checks what the jar carries, `crates/jvm/shared/check.sh` |
| The JNI library links no weida library: it is compiled against the loader stub `weida_amqp_dyn.h` and opens its C library at run time, refusing one that reports another version | present; `build.sh` checks the JNI library's `NEEDED` entries (ELF) or load commands (Mach-O); `LoadTest.theLibraryIsOfThisPackagesVersion` |
| The loader rule: weida-amqp-jvm opens `libweida_full` of weida-native-full when that is on its class path at exactly its version, else its own `libweida_amqp`; `Amqp.libraryPath()` says which | present; `LoadTest.thisProcessFollowsTheLoaderRule`, `combination/Combination.java` |
| weida-amqp-jvm, weida-jvm and weida-native-full on one class path open `libweida_full` once and share its instance | present; `crates/jvm/shared/combine.sh` runs `combination/Combination.java`: both packages report weida-native-full's `libraryPath()`, weida's in-process round trip runs while an AMQP connect waits on its descriptor (the scripted peer answers only after it), the JDK's foreign function API opening the same path reads the error record a failing call of weida-amqp left on the same thread, and the process maps exactly one weida library (`/proc/self/maps`, dyld's image list on macOS) |
| The jars run alone with no Rust toolchain on `PATH` | present; `package.sh` runs `smoke/Smoke.java` from a fresh directory holding only `weida-amqp-jvm.jar` and `weida-jvm-core.jar`: the jar's `Implementation-Version`, `WEIDA_WORKSPACE_VERSION` and `Amqp.version()` agree, it opened its own `libweida_amqp`, the codec, a message's sections and a refusal, a connect to a closed port that fails with a named kind, and a send accepted by a scripted peer |
| The jar's `Implementation-Version` is the workspace version; no version is committed in the package | present; `smoke/Smoke.java` |
| Android: `libweida_amqp` cross-built for arm64-v8a, armeabi-v7a, x86_64 and x86 at API 24 with the JNI library beside it, which has no `NEEDED` entry for a weida library; the Java sources compiled against API 24's `android.jar` at language level 8 (no lambdas or method references in the main sources, no `java.time`, `java.nio.file`, `java.util.Base64`, `Cleaner` or records) | present; `android-libweida` (`crates/jvm/shared/android.sh` over every package) |
| Android loading, R8: `System.loadLibrary("weida_amqp_jni")` from the APK, which opens `libweida_full.so` or `libweida_amqp.so` by file name; the glue constructs no class but `AmqpException`, which the shared rules keep, so the package has no `consumer-rules.pro` of its own | present by construction; not run (no device or emulator job, [weida-jvm.md](weida-jvm.md) §5) |
| Maven Central: `net.doodleshnookie:weida-amqp-jvm` (the jar with the natives of `linux-amd64` and `linux-arm64`) and `net.doodleshnookie:weida-amqp-jvm-android` (the AAR), each with its POM (`weida-jvm-core` a dependency, `weida-native-full` an optional one), sources and javadoc jars, signatures and checksums | present as a dry run: `publish-maven` on a manual run builds, signs, checks and lists both |
| macOS | present on arm64 by hand: `build.sh`, both test tiers, `package.sh` and the combination run on darwin-arm64; no job builds the package there |
| Windows | absent: no Windows JVM job, and the waiter's wake pipe is POSIX ([weida-jvm.md](weida-jvm.md) §6) |

## 11. What is not mapped

| C ABI | Verdict |
| --- | --- |
| `weida_amqp_message_set_property_null`, `_boolean`, `_long`, `_ulong`, `_double`, `_string`, `_symbol`, `_binary`; `_property_kind` and the typed property getters; `_body_value_kind`, `_body_value_string` | present through `_set_property_encoded`, `_property_encoded` and `_body_encoded` with the package's codec, which spells every simple value the typed calls do |
| `weida_amqp_message_set_body_data`, `_add_body_data`, `_set_body_value`, `_add_body_sequence`, `_clear_body` | absent: a `Message` has one body, made by `_new_data` or `_new_value`, as Python's and JavaScript's; several `data` sections or `amqp-sequence` sections to send are expressible in none of the three (they are read: `body()` joins `data` sections and lists the sequences). `sendPayloadAsync` sends any encoding a caller made |
| `weida_amqp_message_clear_header`, `_clear_absolute_expiry_time`, `_clear_creation_time`, `_clear_group_sequence`, `_clear_message_id`, `_clear_correlation_id`, `_remove_property`, `_clear_properties_section`, `weida_amqp_message_copy` | absent: a `Message` is immutable and built into a fresh C message for each send, so nothing is cleared or copied |
| `weida_amqp_message_new`, `weida_amqp_delivery_message` | absent: a message is made from its body, and a delivery's sections are decoded from its payload with `_decode`, which also says where the bare message lies |
| `weida_amqp_source_at`, `_new_dynamic`, `weida_amqp_target_at`, `_anonymous`; the `_clear_*` of the termini and the options; `weida_amqp_link_options_set_name`, `_set_role`; `weida_amqp_connection_options_set_container_id`, `_set_sasl_none` | absent: the conveniences of a C caller; `_new` and the setters build every terminus, the link options' constructors take the name and the role, the connection options' constructor the container-id, and no SASL is the default |
| `weida_amqp_outcome_copy`, `weida_amqp_condition_new` | absent: an outcome is copied out into an immutable value, and a condition is passed to every call as its symbol and description |
| `weida_amqp_remote_open_offers` | absent: `remote().offeredCapabilities().contains(name)` |
| `weida_amqp_state_refusal` | absent: `closedAsync()` says why in its text, as Python's |
| the getters of `weida_amqp_session_options` | absent: the options a caller gave are its own `BeginOptions`; the link options' getters are read by `OptionsTest`, the connection options' by `Connection.options()` |
| the `_drop` functions | present through each handle's `close()` and the kind table (§1.1) |

## 12. Sources

`crates/jvm/weida-amqp-jvm/`: `src/main/c/` (`weida_amqp_jni.c`, `glue.h`), `src/main/kinds.txt`,
`src/main/java/net/doodleshnookie/weida/amqp/`, `src/test/`, `package.properties`, `build.sh`,
`test.sh`, `develop.sh`, `package.sh`, `smoke/Smoke.java`, `combination/Combination.java`,
`README.md`; `crates/jvm/weida-jvm-core/` (`Wait.java`, `Waiter.java`, `Handle.java`,
`NativeException.java`, `Pem.java`); `crates/jvm/shared/` (its `README.md`, `src/`, `tools/`, the
scripts, `testing/`); `crates/amqp/weida-amqp-c/include/weida_amqp.h` and `weida_amqp_dyn.h`;
`crates/amqp/weida-amqp-py/` (the API and the suite ported); `crates/js/weida-amqp/` (its codec and
its suite); `crates/amqp/weida-amqp/examples/fe2o3_peer.rs`; [amqp-c.md](amqp-c.md),
[../c/amqp.md](../c/amqp.md), [amqp-py.md](amqp-py.md), [amqp-js.md](amqp-js.md),
[mqtt-jvm.md](mqtt-jvm.md), [weida-jvm.md](weida-jvm.md), [amqp.md](amqp.md).
