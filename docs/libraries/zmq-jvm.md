# ZeroMQ for the JVM and Android (`crates/jvm/weida-zmq-jvm`, against the C ABI `libweida_zmq` and the Python package `weida_zmq`) — feature parity

## 1. What a row means

The package `weida-zmq-jvm` (`net.doodleshnookie:weida-zmq-jvm`, and
`net.doodleshnookie:weida-zmq-jvm-android` for Android) is one JNI library written in C against
`weida_zmq.h`, shared by the desktop JVM and Android, with a Java API on top in the package
`net.doodleshnookie.weida.zmq`: the ZeroMQ (ZMTP 3.1) library of `crates/zmq/weida-zmq` for Java,
over its C ABI `libweida_zmq` ([zmq-c.md](zmq-c.md), [../c/zmq.md](../c/zmq.md)), with no libzmq
in it. It has two references, and every row is read against both:

- the **C ABI**: every function of `weida_zmq.h` is mapped here or has a row in §11 saying why
  not;
- the **Python package** `weida_zmq` ([zmq-py.md](zmq-py.md)), which is the API reference: its
  classes, methods and options are here in Java idiom (`CompletableFuture`s and their blocking
  twins with a timeout, builders, `AutoCloseable`, camelCase), and every deliberate difference is
  a row of §8.

The protocol-level parity against libzmq itself is [zmq.md](zmq.md), and what a caller who knows
pyzmq gets is [zmq-py.md](zmq-py.md) §2 to §7; neither is repeated. The JavaScript package
([zmq-js.md](zmq-js.md)) took the same decisions in another idiom, and this document says where
Java follows it. Verdicts are **present** (with the test), **refused** (with the reason) or
**absent** (with the reason); there is no "partial".

The infrastructure the package shares with the other JVM packages (handles, waits, the waiter
thread, the exception base, the loader) is `weida-jvm-core`, and the build, the JNI C helpers and
the test helpers are `crates/jvm/shared` (its `README.md`: the package contract, the loader rule,
the kind tables); [weida-jvm.md](weida-jvm.md) §2 to §6 describe them and hold here unless a row
below says otherwise. The package's layout, scripts and test style are the reference package
`weida-mqtt-jvm`'s ([mqtt-jvm.md](mqtt-jvm.md)).

The tests are `crates/jvm/weida-zmq-jvm/src/test/java/net/doodleshnookie/weida/zmq/`: 39 unit
tests (`ErrorsTest`, `IdentityTest`, `OptionsTest`, `SurfaceTest`, `LoadTest`: errors, identities,
the option table, the surface and the shapes, the loader; no socket binds or connects) and 70
tagged `io` in 113 runs (`MessagesTest`, `SocketsTest`, `WaitsTest`, `SplitTest`, `MonitorTest`,
`SecurityTest` between sockets of this package over `inproc://`, `tcp://` and `ipc://`;
`InteropTest`, 37 runs against libzmq), 152 runs. `test.sh` runs them against the package's jar
with the JUnit Platform Console Standalone 6.1.3 and `-Xcheck:jni`. No test has a time limit
(`AGENTS.md`): a blocking call takes the shared `Waits.WAIT` (an hour), and the shared
`StillWaiting` extension reports a test running past ten seconds. `smoke/Smoke.java` runs from a
fresh directory holding only the two jars (§10).

**Which peer for the interop.** libzmq through **pyzmq 27.3.0 over libzmq 4.3.5 with CURVE**, the
peer of the Python and JavaScript packages' interop suites ([zmq-js.md](zmq-js.md) §8), run as a
subprocess: `Pyzmq.java` writes the JavaScript package's `pyzmq_peer.py`, in a tab-separated line
protocol instead of JSON (the JDK has no JSON reader), to a temporary file and runs it under
`uv run --offline --no-project --with pyzmq python`, or the command `WEIDA_ZMQ_PYTHON` names.
`--offline` keeps the suite off the network: pyzmq comes from uv's cache, which
`uv run --no-project --with pyzmq python -c 'import zmq'` fills. Where no Python imports zmq (the
CI, plan README §7 B-400), every interop test is aborted by a JUnit assumption naming that command;
the CURVE tests also by a libzmq without CURVE.

### 1.1 How the package is built

The JNI library is `src/main/c/weida_zmq_jni.c` (one native method per `weida_zmq.h` function the
package uses, or per shape the socket types share) and `src/main/c/glue.h` (what the shared C side
needs of `libweida_zmq`), compiled with `crates/jvm/shared/src` (the loader, the handle kinds, the
strings, the held byte arrays, the exceptions) against the loader stub `weida_zmq_dyn.h`: it links
no weida library and opens `libweida_full` of weida-native-full when that is on the class path at
this version, else the `libweida_zmq` the jar carries. `src/main/kinds.txt` lists the 48 handle
kinds whose `_drop` and readiness function the shared tools generate the tables of.

The eleven socket types and the ten halves of a split share their shapes (an endpoint surface, a
receive, three kinds of send, subscriptions, a split, a device end), which the C ABI writes once
per type. A native of a shape takes the **port**, the index of the type in one list of the glue
(`PORTS`), and switches over the types of that shape's list (`SOCKETS`, `RECEIVERS`,
`TRANSMITTERS`, `REPORTERS`, `REPORTERS_NOW`, `PUBLISHERS`, `SUBSCRIBERS`, `SUBSCRIPTION_LISTS`,
`SUBSCRIBER_COUNTS`, `ROUTING_TABLES`, `FORWARDERS`, `SPLITTERS`, `DEVICES`): the JNI counterpart of
the JavaScript addon's one macro per shape. `Native.ports()` hands the Java side the stems of that
list, and `Ports.java` looks each class's index up by its stem, so no second table numbers them
(`LoadTest.everyPortOfTheGlueIsAClassOfThisPackage`). Every call passes `timeout_ms = 0`; a wait
that would block returns its "again" value, and `weida-jvm-core`'s waiter thread watches the
handle's descriptor (§5). A call that writes an out-parameter runs in a statement of its own and
the value is read after it (C leaves argument order unspecified, and gcc on x86-64 reads such a
value first). Every byte array that goes into C is held for the one call with the shared `held`
helpers. What a call hands out and the package only reads (a message, an endpoint, a peer list, an
event, routing keys, a ZAP request or reply, the counters of a publish, a disconnect or a device) is
copied into Java values in the same native call and dropped.

| File | What it holds |
| --- | --- |
| `Zmq.java` | the functions, the constants, the option table, the devices (§2, §7) |
| `ZmqException.java` | the one exception class (§3) |
| `Context.java`, `Socket.java`, the eleven `*Socket.java`, `Half.java`, the ten halves, `Halves.java`, `Monitor.java` | the handle classes |
| `SocketOptions.java`, `ContextOptions.java`, `Multipart.java`, `CurveKey.java`, `RoutingId.java`, `ZapUserId.java`, `ZapReply.java` | the values a caller builds |
| `Sent.java`, `Published.java`, `Discarded.java`, `Peer.java`, `Credentials.java`, `RoutingKey.java`, `MonitorEvent.java`, `ProxyStatistics.java`, `ZapRequest.java`, `ZmqOption.java` | the values a caller reads |
| `DeviceEnd.java` | the type of a device's end: the nine socket types that may be one |
| `Native.java`, `ZmqHandle.java`, `Port.java`, `Ports.java`, `Busy.java`, `Devices.java`, `Rows.java`, `Values.java` | the native methods and what the package needs inside |

## 2. Classes

| C ABI | Java (`net.doodleshnookie.weida.zmq`) | Python | Verdict |
| --- | --- | --- | --- |
| `weida_zmq_context`, `weida_zmq_context_config`, `_owned`, `_clone` and the getters | `new Context()` (the library's defaults), `Context.builder()` with `options(ContextOptions)`, `maxSockets`, `workerThreads`, `closeBudget(duration, unit)`, `sharing(other)`; `Context.owned()`, `Context.sharing(other)` (a context of its own with `other`'s worker threads), `Context.current()` (always throws kind `"EMTHREAD"`); `maxSockets()`, `workerThreads()`, `closeBudgetMillis()`, `socketCount()`, `isTerminated()`; `close()` | `Context(...)`, `owned`, `sharing`, `current`, the same properties | present; `SurfaceTest.currentAndSharingAreTheConstructorsTheAbiHas`, `.aRefusedValueIsRefusedWhereItIsConfigured`, `.theSocketCeilingIsTheContexts`, `.aClosedContextAndClosedOptionsAreRefusedWithClosed`, `SocketsTest.sharingIsAContextOfItsOwn` |
| `weida_zmq_context_shutdown` and its op | `shutdownAsync()` completing with the sockets still open when the close budget ran out, `shutdown(timeout, unit)`; on a clone of the handle (`_clone`, which the call consumes), so it may run again and the context stays readable; a socket made afterwards is kind `"ETERM"` | `await Context.shutdown()`, `sync.Context.shutdown()` | present; `SocketsTest.aShutdownCountsTheSocketsStillOpenAndTheContextStaysReadable`, `.reqRepRoundTrip` (0 once the sockets are closed) |
| the eleven `weida_zmq_<t>_socket` types: `_new`, `_bind` (op), `_connect`, `_unbind`, `_disconnect`, `_last_endpoint`, `_peer_count`, `_connections`, `_monitor`, `_close` | `ReqSocket`, `RepSocket`, `DealerSocket`, `RouterSocket`, `PubSocket`, `SubSocket`, `XPubSocket`, `XSubSocket`, `PushSocket`, `PullSocket`, `PairSocket`, each extending `Socket`: `new XSocket(context[, options])`; `socketType()`; `bindAsync(endpoint)` → the endpoint bound (`tcp://127.0.0.1:0` comes back with the port), `connectAsync`, `unbindAsync`, `disconnectAsync` → `Discarded`, `lastEndpointAsync()` → a string or `null`, `peerCountAsync()`, `peersAsync()` → an unmodifiable `List<Peer>`, `monitorAsync([events])` → `Monitor`, each with its blocking twin; `close()` (§5) | the same classes and methods | present; `SocketsTest.everySocketTypeBindsConnectsAndDisconnects` (all eleven), `.aBoundTcpEndpointReportsThePortTheKernelChose`, `SurfaceTest.aSocketSaysWhatItIs`, `ErrorsTest.aMalformedEndpointIsTheLibrarysEinvalWithItsWords` |
| `_fd`, `_recv` of the nine receiving types and the five receiving halves | `recvAsync()` → `Multipart`, `recv(timeout, unit)`, `recvNowait()` | `recv(timeout=)`, `recv_nowait()` | present; `MessagesTest` (all), `WaitsTest` |
| `_send` (op) and `_try_send` of REQ, DEALER, PUSH, PAIR and the sending halves of DEALER and PAIR | `sendAsync(message)`, `send(message, timeout, unit)`, `sendNowait(message)` | `send(message, timeout=)`, `send_nowait` | present; `MessagesTest.reqRep`, `.pushPull`, `.theNowaitCallsAreZmqDontwait`, `WaitsTest.aTimeoutOnASendThatHasNoRoomIsEagainAndTheMessageIsStillTheCallers`, `.aSendThatWaitedSndtimeoIsTheLibrarysEagain`, `.aCancelledSendIsNotSent` |
| `_send` (op, its wait writing `WEIDA_ZMQ_SENT_*`) of REP, ROUTER, ROUTER's sending half; `_try_send` of the last two | `sendAsync(message)` → `Sent` (`queued()`, `dropped()`), `send(message, timeout, unit)`; `sendNowait(message)` → `Sent` on ROUTER and its half (not on REP: its reply never waits for room) | the same | present; `MessagesTest.reqRep`, `.dealerRouterCarryTheRoutingId`, `SurfaceTest.eachSendAnswersAsItsShapeDoesWhereThereIsNoPeer` |
| `_publish` of PUB, XPUB, XPUB's publishing half; `_send` of XSUB and its sending half (`weida_zmq_published`) | `sendAsync(message)` → `Published` (`delivered()`, `dropped()`, `unmatched()`), `send(message, timeout, unit)`, `sendNowait(message)` → `Published` | the same | present; `MessagesTest.pubSubWithPrefixMatching`, `.xpubXsubCarryTheSubscriptionItself`, `SurfaceTest.eachSendAnswersAsItsShapeDoesWhereThereIsNoPeer` |
| `_subscribe`, `_unsubscribe` of SUB, XPUB, XSUB, XPUB's receiving and XSUB's sending half | `subscribeAsync(prefix)`, `unsubscribeAsync(prefix)` (bytes), each with its blocking twin | the same | present; `MessagesTest.pubSubWithPrefixMatching`, `WaitsTest.aParkedReceiveDoesNotStopConnectOrSubscribeOnTheSameSocket`, `SocketsTest.aSubscriptionSetAsAnOptionIsAppliedAtConstruction` |
| `_split` of DEALER, ROUTER, PAIR, XPUB, XSUB (**consumes**, R6; waits for an op in flight) and the ten halves | `splitAsync()` → `Halves<S, R>` (`sending()`, `receiving()`, `AutoCloseable`): `DealerSend`/`DealerRecv`, `RouterSend`/`RouterRecv`, `PairSend`/`PairRecv`, `XPubPublish`/`XPubRecv`, `XSubSend`/`XSubRecv`, each extending `Half`; `split()` blocks for it. The object is retired at once (kind `"ENOTSOCK"` naming the split), an op it started runs to its end first, a receive waiting on it ends with kind `"Closed"`, and the C call, which waits for an op in flight, runs on `ForkJoinPool.commonPool()` | `await split()` → `(send, recv)` | present; `SplitTest` (all six) |
| `_as_device`, `weida_zmq_device`, `weida_zmq_proxy`, `_proxy_steerable`, the proxy op, `weida_zmq_steer_command` | `Zmq.proxyAsync(frontend, backend[, capture])`, `Zmq.proxySteerableAsync(frontend, backend, control[, capture])` → `ProxyStatistics`, each with its blocking twin; cancelling ends the device and gives the sockets back; the ends are `DeviceEnd`s, which REQ and REP are not; `CONTROL_PAUSE`, `CONTROL_RESUME`, `CONTROL_TERMINATE`, `CONTROL_STATISTICS` (one-frame `Multipart`s of libzmq's words) | `proxy`, `proxy_steerable`, `CONTROL_*` | present; `MonitorTest.anXsubXpubProxyWithACaptureSocket`, `.aSteerableProxyPausesResumesReportsAndTerminates`, `.aStreamerDeviceForwardsAndAPlainCallWaitsForIt`, `.closingTheEndADeviceReadsEndsItWithEnotsock`, `.closingTheEndADeviceOnlyWritesToEndsItWithEnotsock`, `.onlyTheSocketsOfThisPackageAreDeviceEnds` |
| `weida_zmq_proxy_statistics_decode` | `ProxyStatistics.decode(message)`: the counters of a STATISTICS reply | — | present, an addition (the JavaScript package's); `MonitorTest.aSteerableProxyPausesResumesReportsAndTerminates` |
| `weida_zmq_monitor`: `_fd`, `_recv`, `_resubscribe`, `_serve_pair` and its op; `weida_zmq_monitor_event` | `Monitor`: `recvAsync()` → `MonitorEvent` or `null` at the end, `recv(timeout, unit)`, `recvNowait()`, `resubscribe()`, `servePairAsync(pair)`, `servePair(pair, timeout, unit)`; `close()` | `Monitor`: `async for`, `recv`, `recv_nowait`, `serve_pair` | present; `MonitorTest.theMonitorHandsOutTypedEvents`, `.theStreamEndsWhenItsSocketIsGone`, `.theSameEventsArriveOverTheInprocPairForm`; `resubscribe` is an addition, `.aSecondReceiverOfTheSameStreamSeesWhatFollows` |
| `weida_zmq_monitor_event_decode` | `MonitorEvent` (`id()`, `name()`, `endpoint()`, `reason()`, `value()`, immutable), `MonitorEvent.decode(message)` (libzmq's two-frame form) | `MonitorEvent` | present; `SurfaceTest.theValuesSayWhatTheySay`, `MonitorTest.theSameEventsArriveOverTheInprocPairForm` |
| `weida_zmq_message`: `_new`, `_single`, `_add_frame`, `_len`, `_frame_data` | `Multipart`: `new Multipart(byte[]...)`, `new Multipart(List<byte[]>)`, `Multipart.of(...)`, `size()`, `frame(i)`, `frames()` (unmodifiable), iteration, `equals`/`hashCode` by octets | `Multipart` | present; `SurfaceTest.aMessageIsOneFrameOrMore`, `MessagesTest.aMessageCrossesACHandleWhole` |
| `weida_zmq_endpoint_text` | the string `bind` and `lastEndpoint` complete with | the same | present |
| `weida_zmq_peers`, `weida_zmq_peer` (`_id`, `_connected`, `_attempts`, `_announced`, `_endpoint`, `_identity`, `_user_id`, `_credentials`) | `Peer`, immutable: `id()`, `connected()`, `announced()`, `attempts()`, `endpoint()`, `routingId()` (`RoutingId` or `null`), `userId()` (`ZapUserId` or `null`), `credentials()` (`Credentials`: `uid()`, `gid()`, `pid()` an `OptionalLong`; or `null`) | `Peer` (`credentials` a tuple) | present; `SocketsTest.aPeerSnapshotSaysWhatTheHandshakeAndTheKernelSay`, `SecurityTest.aJavaZapHandlerAnswers200AndTheMessageFlows` |
| `weida_zmq_router_socket_peers` (and the halves'), `weida_zmq_routing_keys`, `weida_zmq_routing_key_data`, `_is_generated` | `routingKeysAsync()` on ROUTER and its halves → an unmodifiable `List<RoutingKey>` (`key()`, `generated()`) | — | present, an addition; `SocketsTest.aPeerSnapshotSaysWhatTheHandshakeAndTheKernelSay` |
| `_subscriptions` of SUB, XSUB and XSUB's sending half, `weida_zmq_byte_list` | `subscriptionsAsync()` → the prefixes | — | present, an addition; `SocketsTest.aSubscriptionSetAsAnOptionIsAppliedAtConstruction` |
| `_subscriber_count`, `_anybody_wants` of PUB, XPUB, XPUB's publishing half | `subscriberCountAsync()`, `anybodyWantsAsync(topic)` | — | present, additions; `SplitTest.anXpubPublishesWhileSubscriptionsArrive`, `SocketsTest.aSubscriptionSetAsAnOptionIsAppliedAtConstruction` |
| `weida_zmq_pair_socket_has_peer`, `weida_zmq_req_socket_awaiting_reply`, `weida_zmq_rep_socket_owes_reply` | `hasPeerAsync()`, `awaitingReplyAsync()`, `owesReplyAsync()` | — | present, additions; `SocketsTest.theReqStateMachineReportsEfsm`, `.aPairSaysWhetherItHasItsPeer` |
| `_recv_forwarded`, `_refuse` of XPUB and its receiving half | `recvForwardedAsync()`, `refuseAsync(reason)` | — | present, additions; installed, used by no test of this package (they are a forwarding device's; the library's own `proxy` uses them), as in the JavaScript package |
| `weida_zmq_curve_keypair`, `_public_key_parse`, `_public_key_to_z85`, `_secret_key_public_key` | `Zmq.curveKeypair()` → `CurveKey.Pair` (`publicKey()`, `secretKey()`); `CurveKey` (`new CurveKey(byte[] | String z85 | CurveKey)`, `bytes()` a copy, `z85()`, `publicKey()`, `equals` over every octet, `hashCode` keyed per process; `toString()` shows no octet) | `curve_keypair()` → a tuple, `CurveKey` | present; `IdentityTest` (all four), `SecurityTest.curveAuthenticatesBothEndsAndZapSeesTheClientsKey`, `InteropTest.curveWith...` |
| — | `RoutingId` (1 to 255 octets, the first not zero; `bytes()`, `equals`), `ZapUserId` (`text()`, `equals`) | the same | present; `IdentityTest.theThreeIdentitiesAreThreeTypesThatConvertToNothingElse`, `SecurityTest.aRoutingIdSetAsAnOptionIsWhatThePeerAnnounces` |
| `weida_zmq_zap_endpoint` | `Zmq.ZAP_ENDPOINT` | the same | present; `SecurityTest` (every handler) |
| `weida_zmq_zap_request_*`, `weida_zmq_zap_reply_*` (`_decode`, the fields, `_allowed`, `_refused`, `_encode`, `_drop`) | `ZapRequest.decode(message)` (`requestId()`, `domain()`, `address()`, `identity()`, `mechanism()`, `credentials()`, `plain()`, `localPrincipal()`), `ZapReply.allowed(requestId, userId[, metadata])`, `ZapReply.refused(requestId, status, text)`, `ZapReply.decode(message)` (`status()`, `text()`, `userId()`, `metadata()`, `isAllowed()`, `frames()`) | — (a handler reads and writes the frames) | present, an addition (the JavaScript package's); `SecurityTest` (every handler reads with `ZapRequest` and answers with `ZapReply`), `.zapRepliesReadBackAsTheyWereWritten` |
| `weida_zmq_socket_options`, `_set` and `_set_bytes` by libzmq's name, and the option table (`weida_zmq_option_count`, `_name`, `_scope`, `_honoured`, `_binding`, `_refusal_kind`, `_refusal`) | `SocketOptions` (`set(name, ...)` overloads, `setNone(name)`, `subscriptions()`, `close()`), `ContextOptions` (`set`, `setNone`, `maxSockets()`, `closeBudgetMillis()`), `Zmq.OPTIONS` (98 `ZmqOption`s), `Zmq.option(name)` (§6) | the same | present; `OptionsTest` (all nine), `SocketsTest.anHonouredRowChangesWhatTheSocketDoes`, `.aSubscriptionSetAsAnOptionIsAppliedAtConstruction` |
| the typed setters of the nine fields libzmq does not have (`_set_max_message_frames`, `_max_subscriptions`, `_max_subscription_bytes`, `_max_peers`, `_max_resolved_addresses`, `_outgoing_max_bytes`, `_incoming_max_bytes`, `_subscription_form`, `_router_bind_identity_to_user`) | `SocketOptions.set` by the field's name: `"maxPeers"`, ...; `"subscriptionForm"` is `"commands"` or `"legacyMessage"`, `"routerBindIdentityToUser"` a boolean | — | present, an addition (the JavaScript package's); `OptionsTest.aValueTheOptionCannotTakeIsRefusedWhereItIsGiven` |
| `weida_zmq_version`, `weida_zmq_strerror` | `Zmq.version()`, `Zmq.strerror(code)`, `Zmq.libraryPath()` | `version()`, `library_path()` | present; `LoadTest`, `ErrorsTest.everyStatusCodeHasADescriptionEitherSign`, `smoke/Smoke.java` |
| the constants (R7) | `Zmq.CONSTANTS` (every `WEIDA_ZMQ_*` of the header by name, unmodifiable), `Zmq.constant(name)`, and Python's: `DEFAULT_CLOSE_BUDGET_MS` (Python's `DEFAULT_CLOSE_BUDGET`, seconds), `DEFAULT_MAX_MESSAGE_SIZE`, `DEFAULT_MAX_SOCKETS`, `ZAP_ENDPOINT`, `CONTROL_*` | the named ones | present; `SurfaceTest.theConstantsAreTheHeaders` |
| the `_fd` functions, `weida_zmq_poll` | not exposed: the waiter thread polls the descriptors (§5) | `fileno()` on each receiving socket and half | refused: the JVM has no idiom for watching a raw descriptor, and every wait is a future already |
| the ops (`*_op`) | not exposed: a method starts its op, waits, and drops it when the wait ends | `Op`, internal | refused: an op is the C caller's way to wait |

Every handle class (`Context`, `SocketOptions`, the sockets, the halves, `Monitor`) is
`AutoCloseable`, and a handle never closed is released by the `weida-cleaner` thread once the
garbage collector finds it unreachable. A socket's `close()` is `zmq_close` (§5); a half's,
`Monitor`'s, `Context`'s and `SocketOptions`' release the handle, after which every call is kind
`"Closed"` and a wait on it ends with it. The handle and value classes the library makes have no
public constructor (`SurfaceTest.theHandleAndValueClassesTheLibraryMakesHaveNoPublicConstructor`).

## 3. Errors

One class, `ZmqException`, extending `weida-jvm-core`'s `NativeException` (a `RuntimeException`
with `errno()`), the base every weida package's exception shares. It carries:

- `code()`: the enum `ZmqException.Code`, one constant per R9 code, the `WEIDA_ZMQ_*` name without
  its prefix (`EFSM` to `EIO`, then the ABI's `EAGAIN`, `EINTR`, `EINVAL`, `ECLOSED`, `EPANIC`),
  each with `errno()` and `constantName()`; `null` for a code this package does not know;
- `errno()`: the positive status code;
- `kind()`: what failed, **the name of the Python package's exception class for it**: libzmq's
  errno name for each of the library's 18 codes and its would-block (`"EAGAIN"`, `"EFSM"`,
  `"ETERM"`, `"EHOSTUNREACH"`, `"EMFILE"`, `"EINVAL"`, `"EPROTONOSUPPORT"`, `"ENOCOMPATPROTO"`,
  `"EACCES"`, `"EADDRINUSE"`, `"EADDRNOTAVAIL"`, `"ENOTSOCK"`, `"EINTR"`, `"EMTHREAD"`,
  `"EMSGSIZE"`, `"ENOTSUP"`, `"ETIMEDOUT"`, `"ENOENT"`, `"EIO"`: `WEIDA_ZMQ_EINVALID_VALUE` is
  `"EINVAL"` and `WEIDA_ZMQ_EINTERRUPTED` is `"EINTR"`), `"InvalidArgument"`, `"Closed"`,
  `"Panic"` and `"Interrupted"` for the C ABI's own four, `"ZmqError"` for an unknown code;
- `zmqErrno()`: libzmq's errno name the thread-local record carries
  (`weida_zmq_last_error_errno`), `null` for a failure of the ABI's own and for a caller's wait
  giving up;
- `expired()`: true for the EAGAIN of the caller's own wait (a blocking call's timeout, Python's
  `EAGAIN.expired`), false for the library's (`ZMQ_SNDTIMEO`, `ZMQ_RCVTIMEO`, `ZMQ_DONTWAIT`, a
  lagging monitor);
- `getMessage()`: the library's text without its leading errno name (Python's `cause`).

The JNI glue fills them from the record of the call that failed, read in the same native call
before any Java runs. Every failure of this library records, the ABI's own codes included, so the
record is read for every code. **Python's 23 exception classes are `kind()` here**, as
`weida-mqtt-jvm` and the JavaScript package have one class each: `except weida_zmq.EFSM` is
`if ("EFSM".equals(e.kind()))`. Present; `ErrorsTest` (all nine), `WaitsTest.aReceivesOwnTimeoutIsAnEagainThatSaysItExpired`.

**The two EAGAINs.** The C library gives the caller's wait running out and its own would-block one
code and tells them apart by the record's errno ([../c/zmq.md](../c/zmq.md), "Names that read like
an ABI code"); the shared waiter takes "again" as "not ready". So the glue answers "again" (its
`zmq_settled`) only for `-WEIDA_ZMQ_EAGAIN` with no errno name and throws the library's own (an
expired `ZMQ_RCVTIMEO` or `ZMQ_SNDTIMEO`, a lagging monitor) as the exception it is, as the
JavaScript addon does. A Nowait call that finds nothing queued or the socket held is the library's
`"EAGAIN"` with `zmqErrno()` `"EAGAIN"` too.

Strings cross as UTF-8, converted by the shared glue rather than through JNI's modified UTF-8: a
Java string holding a NUL character is refused with an `IllegalArgumentException` naming the
argument before C sees it. Present; `SurfaceTest.aValueTheAbiCannotTakeIsRefusedBeforeAnythingStarts`,
`OptionsTest.aValueTheOptionCannotTakeIsRefusedWhereItIsGiven`.

## 4. The two surfaces

| Behaviour | Verdict |
| --- | --- |
| Every waiting operation exists twice: `xAsync(..)` returns a `CompletableFuture` (cancelling it cancels the operation), `x(.., timeout, unit)` blocks for it; a passed timeout cancels the operation and throws kind `"EAGAIN"` with `expired()` true, an interrupt cancels it and rethrows `InterruptedException`. Python's two surfaces, `weida_zmq` (asyncio) and `weida_zmq.sync`, are these two, over one set of classes. `split()` alone blocks without a timeout: a split cannot be undone, so there is nothing to give up at | present; `SurfaceTest.everyMethodThatWaitsHasAFutureAndABlockingTwin` (reflection over every public method of `Context`, `Monitor`, `Zmq`, the eleven sockets and the ten halves), the blocking tests (every `io` test is on the blocking surface unless it names a future), `WaitsTest.anInterruptedReceiveLosesNothing` |
| What never waits is a plain method: `recvNowait`, `sendNowait`, `Monitor.recvNowait`, `resubscribe`, `close`, the values | present; `MessagesTest.theNowaitCallsAreZmqDontwait`, `SurfaceTest.eachSendAnswersAsItsShapeDoesWhereThereIsNoPeer` |
| zmq_socket(3)'s table is the compiler's: a PUB has no receive, a PULL no send, only SUB, XPUB, XSUB and two halves subscribe, only DEALER, ROUTER, PAIR, XPUB and XSUB split, a half has no endpoint surface, REQ and REP are not `DeviceEnd`s | present; `SurfaceTest.aSocketTypeHasWhatItsPatternHas` |
| A receive that is cancelled or times out loses nothing: the take stays in flight in the library's handle, and a message the waiter thread took in the instant the caller gave up goes back to the socket (`Wait.Attempt.unclaimed`, the core's give-back) and is the next receive's, Python's kept-message buffer; a receive already waiting on the socket then looks again, though no descriptor turns readable for what was kept | present; `MessagesTest.aCancelledReceiveLeavesTheSocketUsable`, `.aCancelledReceiveDoesNotSwallowTheMessageItDidNotTake`, `.aCancelledReceiveGivesTheMessageBackToAReceiveAlreadyWaiting` (200 rounds of a cancel racing a message with a second receive waiting), `.twoReceivesParkedOnOneSocketShareIt`, `WaitsTest.aReceiveThatTimesOutLosesNothing`, `.anInterruptedReceiveLosesNothing` |
| A timeout of 0 tries once and does not wait | present; `WaitsTest.aReceivesOwnTimeoutIsAnEagainThatSaysItExpired` |

## 5. Waiting

| Behaviour | Verdict |
| --- | --- |
| No Java thread blocks inside C: every native call passes `timeout_ms = 0`, and the glue returns "again" as a value instead of throwing it; only `_split` blocks, which runs on `ForkJoinPool.commonPool()` | present by construction (`src/main/c/weida_zmq_jni.c`) |
| The daemon thread `weida-zmq-waiter` runs `weida_zmq_poll` over the descriptors of every pending wait on this package's handles plus a wake pipe; when a descriptor turns readable the timeout-0 attempt runs again there, and a result completes the future through `ForkJoinPool.commonPool()`, so no caller's stage runs on the waiter | present ([weida-jvm.md](weida-jvm.md) §4, `weida-jvm-core`); every `io` test past its first "again" |
| **The per-socket timeouts stay** (rule 2): `ZMQ_SNDTIMEO` and `ZMQ_RCVTIMEO` are options, enforced by the library, and their expiry is kind `"EAGAIN"` with `expired()` false; the blocking call's timeout is the caller giving up (R4), kind `"EAGAIN"` with `expired()` true, and loses nothing: a receive in flight is resumed by the next one, a send given up on is not sent | present; `SocketsTest.anHonouredRowChangesWhatTheSocketDoes`, `WaitsTest.aSendThatWaitedSndtimeoIsTheLibrarysEagain`, `.aReceivesOwnTimeoutIsAnEagainThatSaysItExpired`, `.aTimeoutOnASendThatHasNoRoomIsEagainAndTheMessageIsStillTheCallers`, `.aReceiveThatTimesOutLosesNothing`, `ErrorsTest.theLibrarysEagainUnderRcvtimeoIsNotTheCallersOwn` |
| **A send is not starved by a receive parked on the same socket.** A receive is a try at timeout 0 and a watch, never a held wait; a send (or any other call) on the socket takes the library's ticket and goes first ([../c/zmq.md](../c/zmq.md), "Sockets and threads", `held.rs`), as the Python wave resolved it (zmq-py.md §9.6): no usage rule, and `split` is for a receive and a send **in flight at once**, not for a send to get through | present; `WaitsTest.aSendIsNotHeldUpByAReceiveParkedOnTheSameSocket` (five rounds), `.aSendFromAnotherThreadGoesThroughABlockingReceive`, `.aParkedReceiveDoesNotStopConnectOrSubscribeOnTheSameSocket` |
| **A plain call on a held socket waits for the op that holds it.** An op in flight (a send waiting for room, a bind, a device, `servePair`) holds its socket, and a plain call meanwhile (a connect, a subscribe, a peer list, a publish, the start of another send or bind) answers `-WEIDA_ZMQ_EAGAIN` with no errno name. The C ABI signals nothing when the socket is released and has no blocking form of a plain call (docs/c/zmq.md: "wait for the op or drop it, then call again"), so the Python package (`_Blocking._ready`, `_Awaiting._ready`) and the JavaScript package (`ready`) call again after a pause growing from 1 to 10 ms. Here the package knows every op that can hold a socket: only its own can, and each is counted in flight on the `Port` it holds (a device on each of its sockets, `servePair` on the PAIR). So a call that finds its socket held is **queued behind those ops and made again when one of them completes**, on the thread that completed it (`Busy.ready`, `Port.released`): completion, not a timer. Only where the library still answers "held" while no op of the socket is in flight (the instant between an op's completion and the library releasing the socket, or a cancelled op whose drop waits for a waiter's try still holding its lease) is the call made again after a pause of 1 to 10 ms on the daemon thread `weida-zmq-retry` | present; `WaitsTest.aPlainCallWaitsForTheSendThatHoldsTheSocket` (a peer count parked behind a send waiting for room, made once the send is cancelled), `MonitorTest.aStreamerDeviceForwardsAndAPlainCallWaitsForIt` (`lastEndpoint` on a device's socket, made once the device ends), `SplitTest.aSplitWaitsForASendInFlightToEnd` |
| Cancelling a future (or a blocking call's timeout, or an interrupt) drops the operation: a receive leaves the message queued for the next one, a send that has not left is withdrawn, a device ends and gives its sockets back, `servePair` gives the PAIR back | present; `MessagesTest.aCancelledReceiveLeavesTheSocketUsable`, `WaitsTest.aCancelledSendIsNotSent`, `MonitorTest.anXsubXpubProxyWithACaptureSocket`, `.theSameEventsArriveOverTheInprocPairForm` |
| **`close()` is `zmq_close`**: it ends a receive, a send or a device waiting on the socket with kind `"ENOTSOCK"` (the library's `_close` takes no lock and raises the take's descriptor), every later call on it throws `"ENOTSOCK"`, as libzmq answers, and the handle, the socket's slot under `ZMQ_MAX_SOCKETS`, is released as soon as nothing waits on the socket any more; `close()` itself does not wait. A device ends whichever of its ends is closed, the one it reads and the one it only writes to | present; `WaitsTest.closeEndsAReceiveParkedOnTheSocketWithEnotsock`, `.closeEndsASendThatHasNoRoomWithEnotsock`, `.closeFromAnotherThreadEndsABlockingReceive`, `MonitorTest.closingTheEndADeviceReadsEndsItWithEnotsock`, `.closingTheEndADeviceOnlyWritesToEndsItWithEnotsock`, `SurfaceTest.aClosedSocketIsNotASocketAndGivesItsSlotBack` |
| An idle JVM exits: the waiter, retry and cleaner threads are daemons | present; `smoke/Smoke.java` exits on its own |

## 6. Options

Every one of the library's 98 option rows is reachable: `Zmq.OPTIONS`, `Zmq.option(name)`, and
`SocketOptions.set(name, ...)` / `ContextOptions.set(...)`. An option this library does not
implement **throws kind `"EINVAL"` at the `set` call** with the library's own words, naming the
option and one of five reasons (`ZmqOption.Reason`: no transport, draft only, deprecated in favour
of ZAP, replaced by a weida-runtime construct, absent), and never silently does nothing; a context
option on `SocketOptions` and a socket option on `ContextOptions` say where they live;
`ZMQ_SUBSCRIBE` and `ZMQ_UNSUBSCRIBE` are held and applied when a socket is made, refused there
for a type without subscriptions. Present; `OptionsTest` walks all 98 rows.

| | Python | Java |
| --- | --- | --- |
| Naming | `options.set("ZMQ_SNDHWM", 1000)` | the same; and the library's own ceilings by their field names (`"maxPeers"`, §2) |
| Kinds of value | one `set(name, value)`, the value's type checked at run time | overloads by the kind of value: `set(name, long)` for a count, `set(name, duration, TimeUnit)` for a duration, `set(name, boolean)` for a flag, `set(name, byte[])`, `set(name, String)`, `set(name, CurveKey)` (the CURVE rows only), `set(name, RoutingId)` (`ZMQ_ROUTING_ID`, `ZMQ_IDENTITY` only), `setNone(name)` for libzmq's sentinel; an overload the row does not take is kind `"EINVAL"` saying what it takes |
| Durations | **seconds**, `None` for libzmq's sentinels | `(duration, TimeUnit)`, sent as whole milliseconds of the unit (whole seconds for `ZMQ_TCP_KEEPALIVE_IDLE` and `_INTVL`, libzmq's unit for them, a fraction refused); `setNone` for the sentinels (`-1` for the timeouts, the reconnect interval and the keepalive rows, `0` for `ZMQ_RECONNECT_IVL_MAX`, the handshake and connect bounds and the heartbeats) |
| `ZMQ_TCP_KEEPALIVE` | `None` or `-1`, `False` or `0`, `True` or `1` | `setNone` or `-1`, `false` or `0`, `true` or `1`; a tuning option without the keepalive on is refused where the socket is made |
| A value the row cannot take | `EINVAL` | kind `"EINVAL"`, the same rows (`OptionsTest.aValueTheOptionCannotTakeIsRefusedWhereItIsGiven`) |
| `ZMQ_LINGER` | `ContextOptions`, seconds; `None` refused | `ContextOptions.set("ZMQ_LINGER", duration, unit)`; `setNone` refused ("finite") |
| Context options | `Context(options=, max_sockets=, worker_threads=, close_budget=)`, the keyword winning | `Context.builder().options(o).maxSockets(n)...`, the named setting winning |
| Reading back | absent | absent: the library has no getter beyond the table's binding |

## 7. Values a caller reads

`Zmq.version()`, `Zmq.libraryPath()`, `Zmq.strerror(code)`, `Zmq.option(name)`, `Zmq.OPTIONS`,
`Zmq.CONSTANTS`, `Zmq.curveKeypair()` (§2); `Multipart`, `Sent`, `Published`, `Discarded`,
`ProxyStatistics`, `MonitorEvent`, `Peer`, `Credentials`, `RoutingKey`, `ZmqOption`, `ZapRequest`,
`ZapReply`: each copied out when it arrives and immutable, so holding one pins nothing of the
library. Every class has a `toString()` (Python's `__repr__`); `CurveKey`'s, `CurveKey.Pair`'s and
PLAIN's credentials' show no secret.

## 8. Deliberate differences from the Python package

| Python | Java | Why |
| --- | --- | --- |
| two surfaces: `weida_zmq` (asyncio) and `weida_zmq.sync` (blocking classes, the same eleven types without `split` and `monitor`) | one class per handle, each waiting method as `xAsync(..)` and as its blocking twin (§4) | Java has both idioms in one API, `CompletableFuture` and a blocking call with a timeout, as every JVM package; `test_sync.py`'s cases are the blocking tests of §4 |
| `socket.close()` is `zmq_close`, `drop()` releases | `close()` is `zmq_close` and releases the handle once nothing waits on the socket (§5) | `close()` is `AutoCloseable`'s, which try-with-resources calls; one call keeps libzmq's `ENOTSOCK` for what was waiting and returns the socket's slot without a second method. A half has no `zmq_close`, so its `close()` releases (kind `"Closed"`, as Python's `drop`) |
| the sync surface's `send` and `recv` take `timeout=None`, waiting forever | every blocking method takes `(timeout, unit)`, the caller's own wait (`expired()` true), beside the socket's options (`expired()` false) | a Java blocking call is bounded by its caller (`Future.get(timeout, unit)`), as in every JVM package; the library's bounds stay options (R4) |
| plain calls (`connect`, `subscribe`, `peers`, ...) are methods that may block while an op holds the socket | each such call is `xAsync(..)` with its blocking twin | a call that may wait is a waiting method here (§5's queueing); no Java call blocks without a bound |
| durations in seconds (floats) | `(duration, TimeUnit)` in, converted to whole milliseconds of the unit; `closeBudgetMillis()` out; `DEFAULT_CLOSE_BUDGET_MS` | Java's convention for durations, as `weida-mqtt-jvm` |
| one `SocketOptions.set(name, value)` | overloads by the kind of value and `setNone(name)` (§6) | Java's static types; what Python refuses as `EINVAL` for a value of the wrong kind is the same `"EINVAL"` here, and a value of no row's type does not compile |
| the package's own checks of a value of the wrong kind: `TypeError`; of a timeout, a duration or a count out of range, and of a string with a null byte: `EINVAL` | a missing value: `NullPointerException`; a negative timeout, a negative count of a builder, an event mask past 16 bits, a string with a NUL: `IllegalArgumentException`; kind `"EINVAL"` stays for what is the library's rule: an option's value at `set`, an empty message, a routing id, a CURVE key | the shared argument checks of the JVM packages (`weida-jvm-core`'s `Args`) |
| 23 exception classes under `ZmqError` | one `ZmqException` with `kind()`, `zmqErrno()`, `expired()`, `code()` (§3) | as `weida-jvm`, `weida-mqtt-jvm` and the JavaScript package |
| `bytes` are immutable | a `byte[]` given as a frame is kept, not copied; a received message's arrays are its own | Java has no immutable byte array, so a copy would only add one (`SurfaceTest.aMessageIsOneFrameOrMore`), as in `weida-mqtt-jvm` |
| `Multipart` slices, `message[3]`, `==` against a list | `frames()` (unmodifiable), `frame(i)`, `size()`, `equals` against another `Multipart` | Java has no operator overloading |
| `split()` returns a tuple; `curve_keypair()` a tuple | `Halves<S, R>` (`sending()`, `receiving()`); `CurveKey.Pair` (`publicKey()`, `secretKey()`) | Java has no tuples |
| `CurveKey`'s `hash()` keyed per process, `==` | `hashCode()` keyed per process, `equals` comparing every octet in constant time | the same promise in Java's protocol |
| `ZapReply.allowed(request_id, user_id=, metadata=)` keywords | `allowed(requestId, userId[, metadata])` | Java has no keywords |
| `async for message in socket`, `for event in monitor` | absent: a loop over `recv(timeout, unit)` until kind `"ENOTSOCK"`, a loop over `Monitor.recv` until `null` | an `Iterator` cannot take a timeout, and every blocking call here has one; the future of each receive is the stream |
| `sock.fileno()` | — | refused, §2 |
| an exception survives `pickle` | absent: `ZmqException` is `Serializable` as every `Throwable` is, but no test holds a round trip and the package does not promise one across versions | Java serialization of exceptions is no API a caller of this package needs |
| the GIL released while a sync call blocks | `WaitsTest.aSendFromAnotherThreadGoesThroughABlockingReceive`, `.aReceiveLoopAndASendLoopRunAtOnce` | the same claim: one thread parked in a receive does not stop another; a blocked Java thread waits on a future, never inside C |
| Ctrl-C ends a blocked receive | an interrupt of the blocked thread cancels the wait and rethrows `InterruptedException`; the message stays queued | Java delivers no SIGINT to a thread; `Thread.interrupt()` is its way to end a blocking call (`WaitsTest.anInterruptedReceiveLosesNothing`) |
| the Proactor fallback (`test_proactor.py`) | — | it serves an asyncio loop that cannot watch a descriptor (Windows); here the waiter thread watches every descriptor with the library's own `weida_zmq_poll`, one path. Its cases are here where they are not already: `WaitsTest.aCancelledSendIsNotSent` |

What the package adds over Python, each from the C ABI (the JavaScript package's additions):
`routingKeysAsync`, `subscriptionsAsync`, `subscriberCountAsync`, `anybodyWantsAsync`,
`hasPeerAsync`, `awaitingReplyAsync`, `owesReplyAsync`, `recvForwardedAsync`, `refuseAsync`,
`Monitor.resubscribe`, `MonitorEvent.decode`, `ProxyStatistics.decode`, `ZapRequest`, `ZapReply`,
the library's nine own options by name, `Zmq.strerror`, `Zmq.CONSTANTS`, `ZmqException.code()`.

## 9. Test evidence

Every case of the Python suite has a Java test, in the tier Python has it in, except the rows of §8
that have no counterpart; the JavaScript suite's additions are here too, each ported from its
`test/unit/` and `test/integration/` file of the same name. 109 tests, 152 runs: 39 unit, 70 `io`
in 113 runs. Measured on darwin-arm64 (Temurin 25, locally, uv's cache holding pyzmq 27.3.0 over
libzmq 4.3.5 with CURVE: 152 run, 152 passed, none skipped or aborted) and in the `jvm-linux-amd64`
and `jvm-linux-arm64` jobs (the unit tier on every push: 39 passed; both tiers with the tier forced
to `ci`: 115 passed, the 37 runs of `InteropTest` aborted, no pyzmq there).

| JavaScript (Python) | Java |
| --- | --- |
| `test/unit/errors.test.js` (`test_errors.py`) | `ErrorsTest` (9: the nine; the endpoint, transport and unbind failures in one) |
| `test/unit/identity.test.js` (`test_identity.py`) | `IdentityTest` (4) |
| `test/unit/options.test.js` (`test_option_table.py`) | `OptionsTest` (9) |
| `test/unit/surface.test.js`, `shapes.test.js`, `convert.test.js`, `values.test.js` (`test_surface.py`, `test_shapes.py`, `test_convert.py`, `test_values.py`) | `SurfaceTest` (14: the reflection over every waiting method, the shapes, the constructors, the constants, the values, the refusals before anything starts, the closed objects; what is the compiler's in Java, a string as a payload or an option object of the wrong type, has no test) |
| `test/unit/load.test.js` (`test_load.py`) | `LoadTest` (3: the two and `everyPortOfTheGlueIsAClassOfThisPackage`) |
| `test/integration/messages.test.js` (`test_messages.py`) | `MessagesTest` (14: the thirteen and the give-back to a receive already waiting, weida-mqtt-jvm's `aCancelledReceiveGivesTheDeliveryBack`; the iteration over a socket is §8's) |
| `test/integration/sockets.test.js`, `options.test.js` (`test_sockets.py`, `test_options.py`) | `SocketsTest` (11 in 23 runs: the round trip over three transports, every socket type's endpoint surface, the shutdown, the constructors, EFSM, the peer snapshot, `hasPeer`, the two option rows) |
| `test/integration/waits.test.js` (`test_waits.py`, `test_sync.py`, `test_proactor.py`) | `WaitsTest` (16: the JavaScript twelve, the blocking receive on one thread and the send on another, the interrupt, close from another thread, and the plain call queued behind a send) |
| `test/integration/split.test.js` (`test_split.py`) | `SplitTest` (6: the five, splitting twice inside the retirement test, and a closed half) |
| `test/integration/monitor.test.js` (`test_monitor.py`) | `MonitorTest` (10: the seven, REQ and REP being the compiler's; a close ending a device at either end; a `DeviceEnd` of another class) |
| `test/integration/security.test.js`, `test/unit/zap.test.js` (`test_security.py`) | `SecurityTest` (7: the refusal for 400, 300 and 500 in one test, and the ZAP values' round trip) |
| `test/integration/interop.test.js` (`test_interop.py`) | `InteropTest` (6 in 37 runs) |

**Against libzmq** (`InteropTest`, 37 runs): the 32 pairings (REQ/REP, DEALER/ROUTER, DEALER/REP,
REQ/ROUTER, PUSH/PULL, PUB/SUB, XPUB/XSUB, PAIR/PAIR, each with this package as the initiator and
as the responder, binding and connecting), `plainWithThisPackageAsTheServer` (a ZAP handler in
Java authorizing a libzmq client), `plainWithLibzmqAsTheServer` (pyzmq's `ThreadAuthenticator`),
`curveWithThisPackageAsTheServer`, `curveWithLibzmqAsTheServer`,
`aRepOfThisPackageAnswersALibzmqReq`. All 37 passed; nothing disagreed.

Out-pointer reads (a publish's counts, a disconnect's, a device's, a shutdown's number, a peer's
credentials, a routing key's flag) are each a statement after the call, and the tests that read
them run in the CI's `io` tier on both Linux platforms. No test asserts a wall-clock bound: a
parked call is asserted as not done after a pause, never as done within one.

### 9.1 What a round trip costs

`crates/jvm/weida-zmq-jvm/RoundtripCost.java`, the shape of the Python package's
`roundtrip_cost.py` and the JavaScript package's `roundtrip_cost.mjs` (the median of 2000 REQ/REP
round trips after 200 to warm the JIT, `ns`, on the blocking surface), run on darwin-arm64 (Apple
silicon, Temurin 25.0.5.1); pyzmq 27.3.0 over libzmq 4.3.5 measured on the same machine right after
it, in the same shape (a REQ and a REP on one thread). The machine was not idle (load average 12 to
21 on 12 cores, other builds ran), so the figures are an upper bound and the ratios are what to
read:

| | weida-zmq-jvm | pyzmq |
| --- | --- | --- |
| `inproc://`, empty payload | 60.3 µs | 26.0 µs |
| `inproc://`, 1 KiB | 64.8 µs | 28.3 µs |
| loopback `tcp://`, empty payload | 97.0 µs | 220.4 µs |
| loopback `tcp://`, 1 KiB | 105.8 µs | 196.2 µs |

A round trip is four waits (the send op, the receive, the reply's op, the receive). Each that
finds nothing ready is a wake of the waiter thread handed to `ForkJoinPool.commonPool()` and from
there to the blocked caller, so `inproc://` costs those hand-offs where pyzmq stays on one thread;
over loopback `tcp://` the wire dominates and the package is below pyzmq on this machine. The
JavaScript package measured 96 to 121 µs over `inproc://` and 154 to 210 µs over `tcp://` on the
same machine under a heavier load ([zmq-js.md](zmq-js.md) §8.1), the same order.

## 10. Packaging and Android

| Row | Verdict |
| --- | --- |
| `build/weida-zmq-jvm.jar` (class files for Java 17, `--release 17`), carrying the natives of the platform it was built on as `native/<platform>/libweida_zmq_jni.<ext>` and `native/<platform>/libweida_zmq.<ext>`, each with its `.sha256`, extracted at first use into the cache directory of [weida-jvm.md](weida-jvm.md) §6; it keeps the package contract of `crates/jvm/shared/README.md` (`package.properties`), so the jvm jobs, `android-libweida` and `publish-maven` build, test, smoke, package and publish it with no job naming it | present; `build.sh`, `package.sh` checks what the jar carries, `crates/jvm/shared/check.sh` |
| The JNI library links no weida library: it is compiled against the loader stub `weida_zmq_dyn.h` and opens its C library at run time, refusing one that reports another version | present; `build.sh` checks the JNI library's `NEEDED` entries (ELF) or load commands (Mach-O); `LoadTest.theLibraryIsOfThisPackagesVersion` |
| The loader rule: weida-zmq-jvm opens `libweida_full` of weida-native-full when that is on its class path at exactly its version, else its own `libweida_zmq`; `Zmq.libraryPath()` says which | present; `LoadTest.thisProcessFollowsTheLoaderRule`, `combination/Combination.java` |
| weida-zmq-jvm, weida-jvm and weida-native-full on one class path open `libweida_full` once and share its instance | present; `crates/jvm/shared/combine.sh` runs `combination/Combination.java`: both packages report weida-native-full's `libraryPath()`, weida's in-process round trip runs while a ZeroMQ receive waits on its descriptor (the message sent only after it), the JDK's foreign function API opening the same path reads the error record a failing call of weida-zmq left on the same thread, and the process maps exactly one weida library (`/proc/self/maps`, dyld's image list on macOS) |
| The jars run alone with no Rust toolchain on `PATH` | present; `package.sh` runs `smoke/Smoke.java` from a fresh directory holding only `weida-zmq-jvm.jar` and `weida-jvm-core.jar`: the jar's `Implementation-Version`, `WEIDA_WORKSPACE_VERSION` and `Zmq.version()` agree, it opened its own `libweida_zmq`, the option table and a refusal naming its option, a CURVE key pair, a REQ/REP round trip over loopback `tcp://`, the caller's own timeout as an EAGAIN that says it expired, a PUSH/PULL pair over `inproc://` and a closed socket's `"ENOTSOCK"` |
| The jar's `Implementation-Version` is the workspace version; no version is committed in the package | present; `smoke/Smoke.java` |
| Android: `libweida_zmq` cross-built for arm64-v8a, armeabi-v7a, x86_64 and x86 at API 24 with the JNI library beside it (at `-Werror`, the 32-bit ABIs included), which has no `NEEDED` entry for a weida library; the Java sources compiled against API 24's `android.jar` at language level 8 (no lambdas or method references in the main sources, no `java.time`, `java.nio.file`, `java.util.Base64`, `Cleaner` or records: every callback is an anonymous class) | present; `android-libweida` (`crates/jvm/shared/android.sh` over every package) |
| Android loading, R8: `System.loadLibrary("weida_zmq_jni")` from the APK, which opens `libweida_full.so` or `libweida_zmq.so` by file name; `src/main/consumer-rules.pro` keeps the constructors the JNI glue calls (`Peer`, `MonitorEvent`, `RoutingKey`, `ZapRequest`, `ZapReply`) on top of the shared rules | present by construction; not run (no device or emulator job, [weida-jvm.md](weida-jvm.md) §5) |
| Maven Central: `net.doodleshnookie:weida-zmq-jvm` (the jar with the natives of `linux-amd64` and `linux-arm64`) and `net.doodleshnookie:weida-zmq-jvm-android` (the AAR), each with its POM (`weida-jvm-core` a dependency, `weida-native-full` an optional one), sources and javadoc jars, signatures and checksums | present as a dry run: `publish-maven` on a manual run builds, signs, checks and lists both |
| macOS | present on arm64 by hand: `build.sh`, both test tiers, `package.sh` and the combination run on darwin-arm64; no job builds the package there |
| Windows | absent: no Windows JVM job, and the waiter's wake pipe is POSIX ([weida-jvm.md](weida-jvm.md) §6) |

## 11. What is not mapped

| C ABI | Verdict |
| --- | --- |
| the typed setters of the libzmq-named rows (`weida_zmq_socket_options_set_sndhwm`, `_set_send_timeout_ms`, `_set_routing_id`, `_set_curve_publickey`, ... 37 of them) | present through `weida_zmq_socket_options_set` and `_set_bytes`, which land on the same fields and validate as they do, by the name a refusal can name (§6) |
| `weida_zmq_socket_options_validate`, `_validate_for`, `_subscription_limits`, `_security`, `_authorizes`, `_message_limits`, `_next_reconnect_ivl_ms`; `weida_zmq_security_as_server`, `_encrypts`, `_mechanism` | absent: the pure methods of the options, which the socket's constructor runs (every refusal arrives there); the Python package has none either |
| `weida_zmq_option_find`, `weida_zmq_option_honoured_binding` | present as `Zmq.option(name)` over the table read once when `Zmq` loads |
| `weida_zmq_endpoint_parse` and the endpoint accessors (`_transport`, `_tcp_host`, `_tcp_host_kind`, `_tcp_port`, `_ipc_path`, `_inproc_name`, `_has_wildcard_port`) | absent: an endpoint crosses as its text, checked where it is bound or connected (`ErrorsTest.aMalformedEndpointIsTheLibrarysEinvalWithItsWords`); the parts of a URL are `java.net.URI`'s |
| `weida_zmq_routing_key_announced`, `_generated`, `_from_wire` | absent: a ROUTER's first frame is the routing id's bytes already; `routingKeysAsync()` reads the table |
| `weida_zmq_message_total_bytes` | absent: the sum of the frames' lengths |
| `weida_zmq_monitor_event_encode`, `weida_zmq_proxy_statistics_encode`, `weida_zmq_steer_parse` | absent: the library writes those forms (`servePair`, a steerable proxy) and reads the control words; the package reads the first two back (`MonitorEvent.decode`, `ProxyStatistics.decode`) |
| `weida_zmq_subscriptions_*`, `weida_zmq_subscription_counts_*`, `weida_zmq_peer_subscriptions`, `weida_zmq_subscription_write_message_form`, `_read_message_form`, `weida_zmq_upstream_share` | absent: the subscription table as a value of its own, for a device written in C; the library's `proxy` and XPUB/XSUB keep it, a socket's own prefixes are `subscriptionsAsync()`, and the one-frame form is `\x01` or `\x00` and the prefix |
| `weida_zmq_curve_secret_key_parse`, `_secret_key_to_z85` | present through `_public_key_parse` and `_to_z85`, which read and write any 32 octets: `CurveKey` is one type for both halves, as the Python package's is |
| `weida_zmq_zap_name`, `_zap_version`, `_zap_status_parse`, `_zap_status_code`, `_zap_status_is_allowed` | present inside `ZapRequest` and `ZapReply` (`status()` a number, `isAllowed()`); the `"ZAP"` name and `"1.0"` are the library's to write |
| the `_socket_type` functions | absent: `socketType()` is the class's, a constant of its constructor |

## 12. Sources

`crates/jvm/weida-zmq-jvm/`: `src/main/c/` (`weida_zmq_jni.c`, `glue.h`), `src/main/kinds.txt`,
`src/main/consumer-rules.pro`, `src/main/java/net/doodleshnookie/weida/zmq/`, `src/test/`,
`package.properties`, `build.sh`, `test.sh`, `develop.sh`, `package.sh`, `smoke/Smoke.java`,
`combination/Combination.java`, `RoundtripCost.java`, `README.md`; `crates/jvm/weida-jvm-core/`
(`Wait.java`, `Waiter.java`, `Handle.java`, `NativeException.java`, `Args.java`);
`crates/jvm/shared/` (its `README.md`, `src/`, `tools/Kinds.java`, the scripts, `testing/`);
`crates/zmq/weida-zmq-c/include/weida_zmq.h` and `weida_zmq_dyn.h`; [zmq-c.md](zmq-c.md),
[../c/zmq.md](../c/zmq.md), [zmq-py.md](zmq-py.md), [zmq-js.md](zmq-js.md),
[mqtt-jvm.md](mqtt-jvm.md), [weida-jvm.md](weida-jvm.md), [zmq.md](zmq.md).
