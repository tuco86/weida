# MQTT 5 for the JVM and Android (`crates/jvm/weida-mqtt-jvm`, against the C ABI `libweida_mqtt` and the Python package `weida_mqtt`) — feature parity

## 1. What a row means

The package `weida-mqtt-jvm` (`net.doodleshnookie:weida-mqtt-jvm`, and
`net.doodleshnookie:weida-mqtt-jvm-android` for Android) is one JNI library written in C against
`weida_mqtt.h`, shared by the desktop JVM and Android, with a Java API on top in the package
`net.doodleshnookie.weida.mqtt`: the MQTT 5.0 client of `crates/mqtt/weida-mqtt` for Java, over its
C ABI `libweida_mqtt` ([mqtt-c.md](mqtt-c.md), [../c/mqtt.md](../c/mqtt.md)). It has two
references, and every row is read against both:

- the **C ABI**: every function of `weida_mqtt.h` is mapped here or has a row in §11 saying why
  not;
- the **Python package** `weida_mqtt` ([mqtt-py.md](mqtt-py.md)), which is the API reference: its
  classes, methods and options are here in Java idiom (builders, `CompletableFuture`s and their
  blocking twins with a timeout, `AutoCloseable`, `Iterable`, camelCase), and every deliberate
  difference is a row of §8.

The protocol-level parity against MQTT 5.0 itself is [mqtt.md](mqtt.md) and is not repeated. The
JavaScript package ([mqtt-js.md](mqtt-js.md)) made the same choices where Java has the same
reasons, and this document says where. Verdicts are **present** (with the test), **refused**
(with the reason) or **absent** (with the reason); there is no "partial".

The infrastructure the package shares with `weida-jvm` (handles, waits, the waiter thread, the
exception base, the loader, PEM) is `weida-jvm-core`, and the build, the JNI C helpers and the
test helpers are `crates/jvm/shared` (its `README.md`: the package contract, the loader rule, the
kind tables); [weida-jvm.md](weida-jvm.md) §2 to §6 describe them and hold here unless a row
below says otherwise.

The tests are `crates/jvm/weida-mqtt-jvm/src/test/java/net/doodleshnookie/weida/mqtt/`: 78 unit
tests (`ErrorsTest`, `ValuesTest`, `OptionsTest`, `ContextTest`, `SessionTest`, `ConvertTest`,
`LoadTest`: values, topics, errors, options, sessions, contexts; no socket) and 49 tagged `io`
(`InteropTest`, 23 against rumqttd 0.20.0; `AuthTest`, `TlsTest`, `HardeningTest` and `AcksTest`
against scripted peers on loopback, `Peer.java`, TLS with certificates from the `openssl` command
line). `test.sh` runs them against the package's jar with the JUnit Platform Console Standalone
6.1.3 and `-Xcheck:jni`. No test has a time limit (`AGENTS.md`): a blocking call takes the shared
`Waits.WAIT` (an hour), and the shared `StillWaiting` extension reports a test running past ten
seconds. `smoke/Smoke.java` runs from a fresh directory holding only the two jars (§10).

**Which broker.** One: **rumqttd 0.20.0** on `127.0.0.1:21884`, the listener of
`crates/mqtt/weida-mqtt/tests/interop/rumqttd.toml`, as for the Python and JavaScript packages.
`Broker.assume()` probes the port once and skips the tests that need it, naming the command that
starts one, where nothing answers. `cargo +1.99.1 install rumqttd --version 0.20.0` builds it
([mqtt-js.md](mqtt-js.md) §1).

### 1.1 How the package is built

The JNI library is `src/main/c/weida_mqtt_jni.c` (one native method per `weida_mqtt.h` function
the package uses, or per value the package builds, §2) and `src/main/c/glue.h` (what the shared C
side needs of `libweida_mqtt`), compiled with `crates/jvm/shared/src` (the loader, the handle
kinds, the strings, the exceptions) against the loader stub `weida_mqtt_dyn.h`: it links no weida
library and opens `libweida_full` of weida-native-full when that is on the class path at this
version, else the `libweida_mqtt` the jar carries. `src/main/kinds.txt` lists the 19 handle kinds
whose `_drop` and `_fd` the shared tools generate the table of. Every call passes
`timeout_ms = 0`; a wait that would block returns `AGAIN` as a value, and `weida-jvm-core`'s
waiter thread watches the handle's descriptor (§5). What a call hands out and the package only
reads (an event, a delivery, the server's limits, reason codes, a subscriptions snapshot, a text)
is copied into Java values in the same native call and dropped. A value the package builds (a
message, a will, a subscription, the TLS terms, the limits, the connect options) is built by one
native call from all of its fields, used by the call that needs it, and dropped.

| File | What it holds |
| --- | --- |
| `Mqtt.java` | the functions and the constants (§2, §7) |
| `MqttException.java` | the one exception class (§3) |
| `Context.java`, `Connection.java`, `Client.java`, `Events.java`, `Session.java`, `AuthRequest.java` | the handle classes |
| `Message.java`, `Will.java`, `Subscription.java`, `Tls.java`, `ConnectOptions.java` | the values a caller builds, each with its `Builder` |
| `Delivery.java`, `Event.java`, `Completion.java`, `ServerLimits.java`, `SubscriptionRecord.java` | the values a caller reads |
| `Authenticator.java`, `Serving.java` | enhanced authentication (§5) |
| `Native.java`, `Taken.java`, `Values.java`, `MqttHandle.java` | the native methods and what the package needs inside |

## 2. Classes

| C ABI | Java (`net.doodleshnookie.weida.mqtt`) | Python | Verdict |
| --- | --- | --- | --- |
| `weida_mqtt_context` | `new Context()` (one worker thread per core), `new Context(n)`, `Context.owned(n)`, `Context.sharing(other)` (the same C context: closing either closes it), `Context.current()` (always throws kind `"Runtime"`), `.connectAsync(address, options?, authenticator?)`, `.connectSessionAsync(address, session, options, authenticator?)`, each completing with a `Connection`, and the blocking `.connect(..., timeout, unit)`, `.connectSession(..., timeout, unit)`; `close()` | `Context`, `.connect(...) -> (client, events)` | present; `ContextTest.aContextOwnsAReactorAndSharesIt`, `.theWorkerThreadsAreAtLeastOne`, `.theAmbientReactorIsAbsent`, `.aConnectRefusesWhatItCannotSendBeforeItStarts`, `.aClosedContextRefusesAConnectWithClosed`, every round trip of `InteropTest` |
| `weida_mqtt_client_connect_full` and its op | `Context.connectAsync` / `connectSessionAsync`: the op started, awaited through its descriptor and dropped on every path (cancelling the future drops it, which aborts the connect) | the same | present; `InteropTest.theWholeRoundTripFromJava`, `.aSessionSurvivesAReconnect`, `AuthTest.theRoundsAreAnsweredByTheAuthenticator` |
| — | `Connection`: `client()`, `events()`, `close()` closing both | the tuple `(client, events)` | present; every `InteropTest`; a deliberate difference, §8 |
| `weida_mqtt_client` | `Client`: `publishAsync(message)`, `subscribeAsync(subscriptions[, subscriptionId])`, `unsubscribeAsync(filters)`, `disconnectAsync([reasonCode[, sessionExpiry, unit]])`, `pingAsync()`, `reauthenticateAsync()`, each with its blocking twin taking `(timeout, unit)`; getters `clientId()`, `sessionPresent()`, `resumption()`, `isEncrypted()`, `keepAliveMillis()`, `responseInformation()`, `server()`, `session()`, `subscriptions()`; `responseTopic([suffix])`; `close()` | `Client` with the same operations and properties | present; `InteropTest` (every test), `HardeningTest.gettersAndDisconnectDoNotWaitForAStalledPublish`, `ContextTest.everyMethodThatWaitsHasAFutureAndABlockingTwin` |
| `weida_mqtt_client_publish` and its op | `Client.publishAsync(message) -> Completion`, `publish(message, timeout, unit)` | `Client.publish` | present; `InteropTest.aQos2PublishIsAwaitedToItsPubcomp`, `.theQos2RoundTripRunsUnchangedInBlockingForm`, `.aCancelledPublishLeavesTheClientUsable` |
| `weida_mqtt_client_subscribe_with` and its op, `weida_mqtt_reason_codes` | `Client.subscribeAsync(subscriptions[, subscriptionId]) -> List<Integer>`, one code per filter in order (the codes copied out and dropped) | `Client.subscribe(..., subscription_id=)` | present; `InteropTest.theWholeRoundTripFromJava`, `.aSubscriptionIdentifierNamesTheFilterThatMatched`, `.aRefusalCarriesTheCodeTheServerWouldHaveSent`, `AcksTest` |
| `weida_mqtt_client_unsubscribe` and its op | `Client.unsubscribeAsync(filters) -> List<Integer>` | `Client.unsubscribe` | present; `InteropTest.anUnsubscribeLengthMismatchIsReportedAndNotGuessed`, `AcksTest` |
| `weida_mqtt_client_disconnect_with` and its op | `Client.disconnectAsync(reasonCode, sessionExpiry, unit)`; a byte that is not a DISCONNECT code is an `IllegalArgumentException` before anything starts | `Client.disconnect(reason_code, session_expiry=)` | present; `InteropTest.aSessionSurvivesAReconnect`, `HardeningTest.badArgumentsAreRefusedBeforeAnythingStarts` |
| `weida_mqtt_client_ping`, `_reauthenticate` and their ops | `Client.pingAsync()`, `Client.reauthenticateAsync()` (answered by the connection's authenticator, §5) | the same | present; `InteropTest.theConnackReachesJava`, `AuthTest.aReauthenticationAsksTheSameAuthenticatorAgain`, `.aBlockingReauthenticationWithAnAuthenticatorThatWaits`, `.reauthenticatingWithoutAMethodIsAConfigurationError` |
| `weida_mqtt_client_server_limits`, `weida_mqtt_server_limits` | `Client.server()`: an immutable `ServerLimits` of Python's 14 fields (`maximumQos`, `retainAvailable`, `receiveMaximum`, `maximumPacketSize`, `topicAliasMaximum`, `wildcardSubscriptionAvailable`, `subscriptionIdentifiersAvailable`, `sharedSubscriptionAvailable`, `serverKeepAliveMillis`, `sessionExpiryIntervalMillis`, `assignedClientIdentifier`, `responseInformation`, `serverReference`, `reasonString`) and `sendPacketCeiling` | `Client.server`, a dict of 14 keys | present; `InteropTest.theConnackReachesJava`, `AcksTest` (Maximum Packet Size) |
| `weida_mqtt_client_resumption` | `Client.resumption()`: `RESUMED`, `FRESH` or `DISCARDED` | — | present, an addition to Python's (as JavaScript's); `InteropTest.aSessionSurvivesAReconnect`, `.theSessionOfAPlainConnectResumes` |
| `weida_mqtt_client_session` | `Client.session()`: the Session given to `connectSessionAsync`, or the connection's own (a handle sharing its state), the same object on every read | `Client.session`: the session given, else `None` | present; `InteropTest.theSessionOfAPlainConnectResumes`; a deliberate difference, §8 |
| `weida_mqtt_client_subscriptions`, `weida_mqtt_subscriptions` | `Client.subscriptions()`, as `Session.subscriptions()` | — (Python reads the session's) | present; `InteropTest.aSubscriptionIdentifierNamesTheFilterThatMatched` |
| `weida_mqtt_events`, `weida_mqtt_event` | `Events`: `receiveAsync()` and `receive(timeout, unit)` returning a `Delivery` or `null` (deliveries only; `null` once the connection ended in order; a server DISCONNECT throws its `MqttException`), `nextEventAsync()` and `nextEvent(timeout, unit)` returning an `Event` (`DELIVERED` with its delivery, `COMPLETED` with its packet identifier and `Completion`, `ABANDONED` with its packet identifier and cause) or `null` (the end throws, an orderly one kind `"NotConnected"`), and `Iterable<Delivery>` (a blocking iterator over `receive`) | `Events`: `async for`, `next_event()`; `weida_mqtt.sync.Deliveries.recv(timeout=)` | present; `InteropTest.theIteratorYieldsDeliveries`, `.nextEventReportsTheEndAsAnError`, `.aUseAfterDisconnectIsNotConnected`, `.aCancelledReceiveGivesTheDeliveryBack`, `.aReceiveThatTimesOutLosesNothing`, `.aTimeoutOfZeroTriesOnceAndDoesNotWait`, `.oneThreadPublishesWhileAnotherConsumes` |
| `weida_mqtt_delivery` | `Delivery`, immutable: `topic()`, `payload()`, `qos()`, `retain()`, `dup()`, `packetId()` (`OptionalInt`), `subscriptionIds()`, `properties()` (`payloadFormatUtf8`, `messageExpiryMillis`, `contentType`, `responseTopic`, `correlationData`, `userProperties`, `subscriptionIds`, `truncated`), `origin([retainAsPublished])` (`RETAINED`, `LIVE`, `UNKNOWABLE`); no public constructor | `Delivery` | present; `InteropTest.theWholeRoundTripFromJava`, `.aRetainedValueIsStoredAndThenDeleted`, `.emptyBytesArriveAsEmptyBytesAndNotAsNone`, `AcksTest` |
| `weida_mqtt_message` | `new Message(topic, payload)`, `Message.builder(topic, payload)` with `qos`, `retain`, `contentType`, `responseTopic`, `correlationData`, `messageExpiry(duration, unit)`, `payloadFormatUtf8`, `userProperty(name, value)`; `Message.deleteRetained(topic[, qos])`; immutable, built into the C message for each publish and dropped | `Message(topic, payload, **kw)`, `Message.delete_retained` | present; `ValuesTest.aMessageCarriesWhatAPublisherSets`, `.thePayloadDefaultsToEmptyRatherThanNull`, `.theDeleteIsRetainOneAndAnEmptyPayload`, `.qosOutsideZeroOneAndTwoIsRefused`, `ConvertTest.thePayloadIsTheArrayGiven` |
| `weida_mqtt_subscription` | `new Subscription(filter, qos)`, `Subscription.builder(filter)` with `qos`, `noLocal`, `retainAsPublished`, `retainHandling`; `shared()` asks the library | `Subscription(filter, qos, **kw)` | present; `ValuesTest.aSubscriptionCarriesTheFourOptionsOf3831`, `.retainHandlingThreeIsAProtocolErrorAndNotAValue`, `.aSharePrefixMakesASubscriptionShared` |
| `weida_mqtt_will` | `new Will(topic, payload)`, `Will.builder(topic, payload)` with `qos`, `retain`, `delay(duration, unit)`, `messageExpiry(duration, unit)`, `contentType`, `responseTopic`, `correlationData` | `Will` | present; `OptionsTest.aWillIsReadBackAsWritten`, `.theWillPayloadDefaultsToEmpty`, `ValuesTest.aWillTopicIsATopicName` |
| `weida_mqtt_tls_client` | `Tls.builder()` with `ca(byte[] pem)`, `ca(X509Certificate...)`, `caFile(path)` (any number, in order), `identity(byte[] chainPem, byte[] keyPem)` or `identity(X509Certificate[] chain, PrivateKey key)` (PEM-encoded by `weida-jvm-core`'s `Pem`), `serverName`, `verify` | `Tls(ca, identity=(chain, key), server_name=, verify=)` | present; `TlsTest` (all ten), `OptionsTest.aTrustAnchorIsEnoughToBuildTheOptions`, `.anchorsAreAListInOrder`, `.anX509CertificateIsAnAnchor`, `.verifyingWithNoAnchorIsRefusedWhereTheOptionsAreBuilt`, `.notVerifyingNeedsNoAnchor`, `.textThatIsNotPemIsRefused`, `.aServerNameThatIsNeitherADnsNameNorAnAddressIsRefused` |
| `weida_mqtt_connect_options`, `weida_mqtt_limits` | `ConnectOptions.builder([clientId])...build()`, immutable, validated at `build()` (§6) | `ConnectOptions(client_id, **kw)` | present; `OptionsTest` (all) |
| `weida_mqtt_session` | `new Session(clientId[, options])`: `clientId()`, `inFlight()`, `awaitingPubrel()`, `isEmpty()`, `receiveMaximum()`, `sendQuota()`, `subscriptions()` (immutable `SubscriptionRecord`s: `filter`, `maximumQos`, `noLocal`, `retainAsPublished`, `retainHandling`, `subscriptionId`, `granted`), `matching(topic)`, `clear()`, `close()` | `Session` | present; `SessionTest` (all), `InteropTest.aSessionSurvivesAReconnect`, `.theSendQuotaIsTheServersReceiveMaximum` |
| `weida_mqtt_auth_queue`, `weida_mqtt_auth_request` | the `Authenticator` of `connectAsync` and `connectSessionAsync` (§5); `AuthRequest`: `kind()` (`CHALLENGE`, `FINISH`), `data()`, `respond([data])`, `refuse()` | `authenticator=`, `AuthRequest` | present; `AuthTest` (all thirteen) |
| `weida_mqtt_matches`, `_check_topic_filter`, `_check_topic_name`, `_split_shared`, `weida_mqtt_shared` | `Mqtt.matches(filter, topic)`, `Mqtt.checkTopicFilter(filter)`, `Mqtt.checkTopicName(topic[, allowEmpty])`, `Mqtt.splitShared(filter) -> Mqtt.Shared` (`name()`, `filter()`) or `null` | `matches`, `check_topic_filter`, `check_topic_name` | present; `ValuesTest.theSpecificationsOwnWorkedExamplesMatch`, `.aLeadingWildcardNeverMatchesADollarTopic`, `.aSharedFilterMatchesOnItsFilterAlone`, `.theGrammarOf471`, `.aTopicNameIsNotAPattern`, `.aSharePrefixMakesASubscriptionShared` |
| `weida_mqtt_completion_is_error`, the publish op's kind and reason | `Completion` (`new Completion(kind[, reasonCode])`, immutable): `kind()` (`SENT`, `ACKNOWLEDGED`, `COMPLETE`, `REFUSED`), `reasonCode()`, `accepted()`, `isError()` | `Completion` (no `is_error`) | present; `ContextTest.aCompletionIsOneOfFourKindsAndSaysWhetherItWasAccepted`, `InteropTest.aQos2PublishIsAwaitedToItsPubcomp` |
| `weida_mqtt_version`, `weida_mqtt_strerror` | `Mqtt.version()`, `Mqtt.strerror(code)`, `Mqtt.libraryPath()` | `version()`, `library_path()` | present; `LoadTest`, `ErrorsTest.everyStatusCodeIsACodeCarryingItsR9NameAndDescription`, `smoke/Smoke.java` |
| the constants (R7) | `Mqtt.CONSTANTS` (every `WEIDA_MQTT_*` of the header by name, an unmodifiable map) and `Mqtt.constant(name)`, Python's six: `NORMAL_DISCONNECTION`, `DISCONNECT_WITH_WILL_MESSAGE`, `DEFAULT_RECEIVE_MAXIMUM`, `DEFAULT_TOPIC_ALIAS_MAXIMUM`, `MAX_TOPIC_BYTES`, `SHARE_PREFIX`; and `MAX_PACKET_SIZE`, `MAX_KEEP_ALIVE_MS`, `MAX_INTERVAL_MS`, `MAX_TIMEOUT_MS` | the six | present; `ContextTest.theConstantsAreTheHeaders` |
| the `_fd` functions, `weida_mqtt_poll` | not exposed: the waiter thread polls the descriptors (§5) | `fileno()` on each handle | refused: the JVM has no API that watches a raw descriptor; NIO selectors take channels only |
| the ops (`*_op`) | not exposed: a method starts its op, waits, and closes it when the wait ends | `Op`, internal | refused: an op is the C caller's way to wait |

Every handle class (`Context`, `Client`, `Events`, `Session`, `AuthRequest`, and `Connection`
over its two) is `AutoCloseable`: `close()` releases the handle now, a second `close()` does
nothing, and a closed object throws kind `"Closed"` (`WEIDA_MQTT_ECLOSED`) without calling C; its
pending futures complete exceptionally with it. A call takes a lease on the handle for its
duration, so a `close()` racing it defers the C drop until the call has returned, and a handle
never closed is dropped once the garbage collector finds it unreachable (`weida-jvm-core`,
[weida-jvm.md](weida-jvm.md) §2). Present; `SessionTest.aClosedSessionIsRefusedWithClosed`,
`.aSessionIsAutoCloseable`, `ContextTest.aClosedContextRefusesAConnectWithClosed`,
`ContextTest.theHandleClassesHaveNoPublicConstructor`,
`InteropTest.closingAClientEndsItsPendingWaitsWithClosed`.

## 3. Errors

One class, `MqttException`, extending `weida-jvm-core`'s `NativeException` (a `RuntimeException`
with `errno()`), the base every weida package's exception shares, so one `catch` handles weida and
the protocol packages alike. It carries:

- `code()`: the enum `MqttException.Code`, one constant per R9 code (`CONNECTION_REFUSED` to
  `RUNTIME`, then the ABI's `AGAIN`, `INTR`, `INVAL`, `CLOSED`, `PANIC`), each with `errno()` and
  `constantName()` (`"WEIDA_MQTT_ECONNECTION_REFUSED"`); `null` for a code this package does not
  know;
- `errno()`: the positive status code;
- `kind()`: what failed, **the name of the Python package's exception class for it**:
  `"NotAuthorized"`, `"RetainNotSupported"`, `"Timeout"`, `"InvalidTopic"`, ...; `"MqttError"`
  for an unknown code;
- `reasonCode()`: the MQTT reason code byte of `kind()` (`0x87` for `"NotAuthorized"`), empty for
  a failure MQTT gives no byte (Python's `reason_code`);
- `condition()`: the rule or wait that failed, when the library names one (Python's `condition`);
- `osCode()`: the raw OS error of an `"Io"` failure (Python's `os_errno`);
- `getMessage()`: the library's text (Python's `cause`); `getCause()`, for a failed connect or
  re-authentication, what the authenticator threw (Python's `__cause__`).

The JNI glue fills them from the thread-local record of the call that failed, read in the same
native call, or from the event that ended a connection.

**Python's 51 exception classes are `kind()` here**, as in the JavaScript package and for the
same reason `weida-jvm` has one `WeidaException` branched on by `code()`: so
`except weida_mqtt.NotAuthorized` is `if ("NotAuthorized".equals(e.kind()))`. The mapping is
Python's `_errors.class_of`, implemented once in `MqttException`, with the CONNECT and DISCONNECT
tables derived from the library's `WEIDA_MQTT_CONNECT_*` and `WEIDA_MQTT_DISCONNECT_*`
constants (the CamelCase of each name), so a code the library adds arrives under its own name:

| Library code | `kind()` |
| --- | --- |
| `WEIDA_MQTT_ECONNECTION_REFUSED` | the class of its CONNACK code (22 `WEIDA_MQTT_CONNECT_*` names), `"UnspecifiedError"` for a byte no name has |
| `WEIDA_MQTT_ESERVER_DISCONNECTED` | the class of its DISCONNECT code (29 `WEIDA_MQTT_DISCONNECT_*` names), `"UnspecifiedError"` likewise |
| `WEIDA_MQTT_EUNAVAILABLE` | the code the server would have sent: `"RetainNotSupported"`, `"QosNotSupported"`, `"SharedSubscriptionsNotSupported"`, `"SubscriptionIdentifiersNotSupported"`, `"WildcardSubscriptionsNotSupported"`, `"TopicAliasInvalid"`; else `"Configuration"` |
| `WEIDA_MQTT_EPROTOCOL` | the code this client would send (`"MalformedPacket"` 0x81, `"ProtocolError"` 0x82, or another DISCONNECT name); `"ProtocolError"` with no byte |
| `WEIDA_MQTT_ERECEIVE_MAXIMUM_EXCEEDED` | `"ReceiveMaximumExceeded"` (0x93) |
| the other 14 library codes | `"ConnectionClosed"`, `"UnexpectedPacket"`, `"AuthenticationMethodMismatch"`, `"AuthenticationFailed"`, `"SessionPresentWithoutState"`, `"QuotaExhausted"`, `"InvalidTopic"`, `"AcknowledgementLengthMismatch"`, `"EncodeError"`, `"Configuration"`, `"Timeout"`, `"NotConnected"`, `"Io"`, `"Runtime"` |
| the ABI's codes | `EAGAIN` `"Timeout"` (the caller's own wait giving up), `EINTR` `"Interrupted"`, `EINVAL` `"InvalidArgument"`, `ECLOSED` `"Closed"`, `EPANIC` `"Panic"` |

So the 36 reason-code kinds, the 14 without a byte, the four of the ABI and the base: Python's
family, every name. Present; `ErrorsTest.theFamilyIsThe51KindsOfThePythonPackageAndTheAbiCodes`,
`.everyConnectAndDisconnectConstantIsTheKindOfItsNameAndByte` (the tables held to the header's
constants, the check Python makes at import), `.aCodedKindCarriesItsByte`,
`.aFailureWithNoByteHasNone`, `.aRefusedConnectIsTheKindOfItsConnackCode`,
`.aServerDisconnectIsTheKindOfItsDisconnectCode`,
`.aRefusedFeatureIsTheKindOfTheCodeTheServerWouldHaveSent`,
`.aProtocolFailureIsTheCodeThisClientWouldSend`,
`.aReasonByteNoKindNamesIsNotSilentlyAnotherKind`, `.theFailuresWithNoByteMapOneToOne`,
`.aCallersOwnWaitGivingUpIsATimeout`, `.aCodeThisPackageDoesNotKnowIsTheBaseAndSaysSo`,
`.anIoFailureCarriesTheOsError`, `.theAbiCodesThatAreACallersMistakeAreInvalidArgument`,
`.aRefusedTopicFilterCarriesTheRuleItBroke`,
`.theAbiCodesRecordNothingAndAreNotConfusedWithAnEarlierFailure`,
`ValuesTest.everyReasonCodeIsItsOwnKindUnderOneClass`,
`InteropTest.aRefusalCarriesTheCodeTheServerWouldHaveSent`.

Strings cross as UTF-8, converted by the shared glue rather than through JNI's modified UTF-8: a
Java string holding a NUL character is refused with an `IllegalArgumentException` naming the
argument before C sees it, because a C string cannot carry one. Present;
`ConvertTest.aNullCharacterIsRefusedNotTruncated`,
`OptionsTest.aStringWithANullCharacterIsRefusedNotTruncated`.

## 4. The two surfaces

| Behaviour | Verdict |
| --- | --- |
| Every waiting operation exists twice: `xAsync(..)` returns a `CompletableFuture`, `x(.., timeout, unit)` blocks for it; a passed timeout drops the operation and throws kind `"Timeout"` (`Code.AGAIN`), an interrupt drops it and rethrows `InterruptedException`. Python's two surfaces, `weida_mqtt` (asyncio) and `weida_mqtt.sync`, are these two | present; `ContextTest.everyMethodThatWaitsHasAFutureAndABlockingTwin` (reflection over every public method), the blocking tests of `InteropTest` (`.theQos2RoundTripRunsUnchangedInBlockingForm`, `.subscribePublishReceiveBlocking`, `.aRefusalIsTheSameFromBothForms`, `.aTimeoutOfZeroTriesOnceAndDoesNotWait`) |
| `cancel` on a future drops the operation: a publish not yet on the wire is withdrawn, one on the wire is session state and runs to its end (the caller only stops waiting), as in Python's cancelled task | present; `InteropTest.aCancelledPublishLeavesTheClientUsable` |
| A receive that is cancelled or times out loses nothing: the take stays in flight in the library, and an event the waiter thread took in the instant the caller gave up goes back to `Events` (`Wait.Attempt.unclaimed` of `weida-jvm-core`) and is the next receive's, Python's kept-event buffer, also when that receive already waits on the descriptor | present; `InteropTest.aCancelledReceiveGivesTheDeliveryBack`, `.aReceiveThatTimesOutLosesNothing`, `WaitTest.aResultNoCallerReceivesGoesBackToItsAttempt`, `.aResultGivenBackReachesTheTakeAlreadyWatchingTheDescriptor` |
| A timeout of 0 tries once and does not wait | present; `InteropTest.aTimeoutOfZeroTriesOnceAndDoesNotWait` |
| Leaving an iteration of `Events` early leaves it usable (as Python's `async for ... break`) | present; `InteropTest.theIteratorYieldsDeliveries` |
| One thread publishes while another receives on the same connection | present; `InteropTest.oneThreadPublishesWhileAnotherConsumes` |

## 5. Waiting

| Behaviour | Verdict |
| --- | --- |
| No Java thread blocks inside C: every native call passes `timeout_ms = 0`, and the glue returns `AGAIN` as a value instead of throwing it | present by construction (`src/main/c/weida_mqtt_jni.c`) |
| The daemon thread `weida-mqtt-waiter` runs `weida_mqtt_poll` over the descriptors of every pending wait on this package's handles plus a wake pipe; when a descriptor turns readable the timeout-0 attempt runs again there, and a result completes the future through `ForkJoinPool.commonPool()`, so no caller's stage runs on the waiter | present ([weida-jvm.md](weida-jvm.md) §4, `weida-jvm-core`); every `io` test past its first `AGAIN` |
| The getters and `disconnect` never wait for an operation in progress | present; `HardeningTest.gettersAndDisconnectDoNotWaitForAStalledPublish` |
| Enhanced authentication: `connectAsync` with an `Authenticator` creates the connection's authentication queue (bound 30 s, Python's `BOUND_MS`), and the queue is served from the connect on: its descriptor is registered with the waiter beside the op's, one poll over both, so the library's AUTH round never waits on a connect that waits on it (`docs/c/mqtt.md`). Each request is answered by the authenticator on a thread of the common pool, one at a time; it returns its answer, answers the request itself, or refuses by returning `null`, calling `refuse()` or throwing, and what it threw is the cause of the failed connect or re-authentication | present; `AuthTest` (all thirteen) |
| The queue is served until the `Client` is closed, where the JavaScript package serves it only while an operation that needs it is awaited: its requests come only during the connect and a re-authentication, so between them it is one idle registration on the waiter and no thread, and a re-authentication needs no second start of the serving | present; `AuthTest.aReauthenticationAsksTheSameAuthenticatorAgain`, `.aBlockingReauthenticationWithAnAuthenticatorThatWaits` |
| A connect that failed closes its queue; `Client.close()` closes the client and its queue | present by construction (`Context.java`, `Client.close`) |
| An idle JVM exits: the waiter and cleaner threads are daemons | present; `smoke/Smoke.java` exits on its own |

## 6. Options

`ConnectOptions.builder(clientId)` (`builder()` for an empty identifier, which asks the server to
assign one) sets the options one per method; `build()` validates them by building the C options
(every setter, the Will and the TLS terms included) and running
`weida_mqtt_connect_options_validate`, and the options are immutable, every one read back by a
getter. The defaults are the protocol's and Python's. A refusal of the library is the
`MqttException` thrown by `build()` (kind `"Configuration"` or `"InvalidTopic"`); a value the
package refuses itself (out of its C type, negative, `null`) is an `IllegalArgumentException` or
`NullPointerException` where it is set.

| Python keyword | Java | Verdict |
| --- | --- | --- |
| `client_id` (positional) | `builder(clientId)` | present |
| `clean_start`, `request_response_information`, `request_problem_information` | `cleanStart`, `requestResponseInformation`, `requestProblemInformation` | present; `OptionsTest.theDefaultsAreTheProtocols`, `.everyOptionIsReadBackAsWritten` |
| `keep_alive` (seconds, 60.0) | `keepAlive(duration, unit)`, read as `keepAliveMillis()` (60000; 0 disables the mechanism) | present; `ValuesTest.keepAliveZeroIsLegalAndMeansOff` |
| `session_expiry`, `connect_timeout`, `ping_timeout` (seconds) | `sessionExpiry`, `connectTimeout`, `pingTimeout`, each `(duration, unit)`, in whole milliseconds of the unit; read as `OptionalLong` `...Millis()`, empty where unset | present; `ConvertTest.durationsAreWholeMillisecondsOfTheirUnit`, `.badMillisecondsAreExceptions`, `.noneIsEmptyAndZeroIsZero`, `ValuesTest.aNegativeIntervalIsRefused` |
| — | `writeTimeout(duration, unit)` (`weida_mqtt_connect_options_set_write_timeout_ms`) | present, an addition (as JavaScript's): how long a write may make no progress; `OptionsTest.everyOptionIsReadBackAsWritten` |
| `user_name`, `password` (bytes), `authentication_method`, `authentication_data` (bytes) | `userName`, `password(byte[])`, `authenticationMethod`, `authenticationData(byte[])` | present; `ValuesTest.anUnusableOptionIsRefusedWhereItIsWritten` |
| `will`, `tls`, `user_properties` | `will(Will)`, `tls(Tls)`, `userProperty(name, value)` (repeatable, in order) | present; `OptionsTest.aWillIsReadBackAsWritten`, `.aTrustAnchorIsEnoughToBuildTheOptions` |
| `receive_maximum`, `maximum_packet_size`, `topic_alias_maximum`, `max_subscription_ids`, `incoming_queue` | `receiveMaximum`, `maximumPacketSize`, `topicAliasMaximum`, `maxSubscriptionIds`, `incomingQueue` | present; `OptionsTest.aValueTheCTypeCannotHoldIsRefused`, `.aReceiveMaximumOfZeroIsRefusedByTheLibrary`, `ConvertTest.integersAreHeldToTheirCType` |
| — (Python's §5 row: six `Limits` fields with no keyword) | `maxUserProperties`, `incomingQueueBytes`, `maxInflight`, `maxInflightBytes`, `maxAliasBytes`, `maxAddresses` | present, an addition (as JavaScript's): every setter of `weida_mqtt_limits` has an option; `OptionsTest.everyOptionIsReadBackAsWritten` |

## 7. Functions and values a caller reads

`Mqtt.version()`, `Mqtt.libraryPath()`, `Mqtt.strerror(code)`, `Mqtt.matches`,
`Mqtt.checkTopicFilter`, `Mqtt.checkTopicName`, `Mqtt.splitShared` (§2); `Delivery`,
`Completion`, `ServerLimits`, `SubscriptionRecord`, `Event`: each copied out when it arrives and
immutable, so holding one pins nothing of the connection. Every class has a `toString()`
(Python's `__repr__`): a value names its fields, a `Client` its client identifier, and a closed
client says `Client(closed)` rather than throwing.

## 8. Deliberate differences from the Python package

| Python | Java | Why |
| --- | --- | --- |
| two modules: `weida_mqtt` (asyncio) and `weida_mqtt.sync` (blocking) | one class per handle, each waiting method as `xAsync(..)` and as its blocking twin (§4) | Java has both idioms in one API, `CompletableFuture` and a blocking call with a timeout, as `weida-jvm` does; Python's sync surface's tests (`test_sync.py`) are the blocking tests of `InteropTest` |
| `weida_mqtt.sync`'s `publish` takes no timeout | `publish(message, timeout, unit)` takes one, as every blocking method here; a passed timeout drops the operation as a cancel does (a publish on the wire runs to its end) | a Java blocking call is bounded by its caller (`Future.get(timeout, unit)`); one blocking method without a timeout would be the odd one out, and `ContextTest.everyMethodThatWaitsHasAFutureAndABlockingTwin` holds every twin to the same shape |
| `Deliveries.recv(timeout=)` raises `NotConnected` once the connection ended in order | `receive` returns `null`, the end of the stream, and the iterator ends; `nextEvent` throws kind `"NotConnected"` as Python's `next_event` | a `null` ends a Java read loop as JavaScript's does, and as Python's `async for` ends; `InteropTest.aUseAfterDisconnectIsNotConnected`, `.nextEventReportsTheEndAsAnError` |
| `Context.connect` returns a tuple `(client, events)` | a `Connection` with `client()` and `events()`, `AutoCloseable` | Java has no tuples; the record lets try-with-resources close both |
| keyword arguments | a builder per value (`Message`, `Will`, `Subscription`, `Tls`, `ConnectOptions`), and a constructor for the common case (`new Message(topic, payload)`, `new Subscription(filter, qos)`) | the Java idiom for many optional fields; a value is immutable once built |
| durations in seconds (floats), rounded to milliseconds | `(duration, TimeUnit)` in, converted to whole milliseconds of the unit (`TimeUnit.toMillis`, truncating); `...Millis()` out, `OptionalLong` where Python returns `None` | Java's convention for durations; a sub-millisecond rest is below what the C ABI takes |
| 51 exception classes | one `MqttException` with `kind()` (§3) | as `weida-jvm` and the JavaScript package; the class name is the `kind()` |
| a refusal of the library at construction (`ConnectOptions`, `check_topic_filter`, `check_topic_name`) raised as `ValueError(cause)` | the `MqttException` itself (kind `"Configuration"` or `"InvalidTopic"`, the same text, `condition()` the rule) | it keeps the code and the rule, as in JavaScript; checks the package makes itself throw `NullPointerException` (a missing value) or `IllegalArgumentException` (one the C type or the protocol cannot hold), Python's `TypeError` and `ValueError` |
| `MqttError.reason_code` is the class's byte | `reasonCode()` is the kind's byte | the same values |
| a `bytes` payload is kept, other bytes-likes are copied | a `byte[]` is kept and read when the message is published, not copied; a `Delivery`'s arrays are its own and returned as they are | Java has no immutable byte array, so a copy would only add one; a caller that changes the array before the publish publishes the change (`ConvertTest.thePayloadIsTheArrayGiven`), as in JavaScript |
| unsigned 64-bit limits up to 2^64 - 1 | a `long`, so at most `Long.MAX_VALUE` (2^63 - 1); a larger value from the library is capped there | Java has no unsigned 64-bit type; no limit means anything above 2^63 bytes or items |
| `Client.session` is `None` for a connect without a session | the connection's own session (`weida_mqtt_client_session`), which a later `connectSessionAsync` resumes | the C ABI hands it out for exactly that, as in JavaScript; `InteropTest.theSessionOfAPlainConnectResumes` |
| `Session.subscriptions` are `(filter, granted_qos, subscription_id)` triples | `SubscriptionRecord`s with every field of the snapshot, `granted` the SUBACK byte | the snapshot has seven fields, a record names them (as in JavaScript) |
| a plain or a coroutine authenticator | one `Authenticator` interface, which may block (it runs on the common pool, not on the waiter) or answer the `AuthRequest` itself | one surface; `AuthTest.anAuthenticatorMayWaitForAnAnswerAnotherThreadComputes`, `.anAuthenticatorMayAnswerTheRequestItself` |
| an exception survives `pickle` | absent: `MqttException` is `Serializable` as every `Throwable` is, but no test holds a round trip and the package does not promise one across versions | Java serialization of exceptions is no API a caller of this package needs |
| the GIL released while a sync call blocks | — | no counterpart: a blocked Java thread waits on a future, never inside C |
| the Proactor fallback (`test_proactor.py`) | — | it serves an asyncio loop that cannot watch a descriptor (Windows); here the waiter thread watches every descriptor with the library's own `weida_mqtt_poll`, one path |

What the package adds over Python, each from the C ABI (the JavaScript package's additions):
`Client.resumption()`, `Client.subscriptions()`, `ServerLimits.sendPacketCeiling()`,
`Mqtt.splitShared`, `checkTopicName`'s `allowEmpty`, `writeTimeout` and the six further `Limits`
options, `Completion.isError()`, `Mqtt.strerror`, `Mqtt.CONSTANTS`, the maxima constants, and
`MqttException.code()`.

## 9. Test evidence

Every case of the Python suite has a Java test, in the tier Python has it in, except the rows of
§8 that have no counterpart; the JavaScript suite's cases are here too. 127 tests: 78 unit, 49
`io`. Measured on darwin-arm64 (Temurin 25, locally, rumqttd 0.20.0 running: 127 run, 127 passed,
none skipped) and in the `jvm-linux-amd64` and `jvm-linux-arm64` jobs (the unit tier on every
push: 78 passed; both tiers on the nightly and a release tag: 104 passed, the 23 below aborted).

**Against rumqttd 0.20.0**, this client on both sides of the broker (`InteropTest`, 23 tests, all
run in the acceptance with the broker started): `aQos2PublishIsAwaitedToItsPubcomp`,
`theQos2RoundTripRunsUnchangedInBlockingForm`, `theWholeRoundTripFromJava`,
`subscribePublishReceiveBlocking`, `emptyBytesArriveAsEmptyBytesAndNotAsNone`,
`theIteratorYieldsDeliveries`, `aSubscriptionIdentifierNamesTheFilterThatMatched`,
`aRetainedValueIsStoredAndThenDeleted`, `theSessionOfAPlainConnectResumes`,
`aSessionSurvivesAReconnect`, `theSendQuotaIsTheServersReceiveMaximum`, `theConnackReachesJava`,
`aRefusalCarriesTheCodeTheServerWouldHaveSent`, `aRefusalIsTheSameFromBothForms`,
`anUnsubscribeLengthMismatchIsReportedAndNotGuessed` (rumqttd 0.20.0's measured disagreement,
[mqtt-py.md](mqtt-py.md) §8), `aUseAfterDisconnectIsNotConnected`,
`nextEventReportsTheEndAsAnError`, `aCancelledPublishLeavesTheClientUsable`,
`aCancelledReceiveGivesTheDeliveryBack`, `aReceiveThatTimesOutLosesNothing`,
`aTimeoutOfZeroTriesOnceAndDoesNotWait`, `oneThreadPublishesWhileAnotherConsumes`,
`closingAClientEndsItsPendingWaitsWithClosed`. The CI images have no rumqttd, so there these
tests are aborted by `Broker.assume()` (a JUnit assumption), naming the command that starts one.

**Against scripted peers** (`Peer.java`, a `ServerSocket` or a `javax.net.ssl` listener answering
packet by packet): TLS with trusted and untrusted authorities, an anchor as PEM bytes, an
`X509Certificate`, a file and a list, a certificate for another name, no verification, and a
client identity in both forms the server asks for (`TlsTest`, 10); the AUTH rounds from the
asynchronous and the blocking connect, a refused round, `null` as a refusal, a server that does
not prove itself, a throwing authenticator and a checked exception as the failure's cause, an
authenticator that waits for another thread and one that answers the request itself, the
challenge without an authenticator, and a re-authentication from both forms and without a method
(`AuthTest`, 13); a publish that is never acknowledged and arguments refused before anything
starts (`HardeningTest`, 2); the codes of a SUBACK (one a refusal) and an UNSUBACK, a QoS 1
delivery's packet identifier and its PUBACK, and the CONNACK's Maximum Packet Size (`AcksTest`,
1). Those values are read through out-pointers, which an addon of the JavaScript package read in
the same argument list as the call writing them and got before the call when gcc built it on
x86-64 ([mqtt-js.md](mqtt-js.md) §8); the glue here calls, checks, then reads, and `AcksTest` runs
in the CI's `io` tier on both Linux platforms.

The Python suite's wall-clock bound (`test_the_deadline_is_where_cancellation_goes` asserts the
receive waited more than 0.2 s) is not ported: `AGENTS.md` forbids asserting a wall-clock bound,
and `InteropTest.aReceiveThatTimesOutLosesNothing` keeps what it is about, that the expiry leaves
the connection alone.

## 10. Packaging and Android

| Row | Verdict |
| --- | --- |
| `build/weida-mqtt-jvm.jar` (class files for Java 17, `--release 17`), carrying the natives of the platform it was built on as `native/<platform>/libweida_mqtt_jni.<ext>` and `native/<platform>/libweida_mqtt.<ext>`, each with its `.sha256`, extracted at first use into the cache directory of [weida-jvm.md](weida-jvm.md) §6; it keeps the package contract of `crates/jvm/shared/README.md` (`package.properties`), so the jvm jobs, `android-libweida` and `publish-maven` build, test, smoke, package and publish it with no job naming it | present; `build.sh`, `package.sh` checks what the jar carries, `crates/jvm/shared/check.sh` |
| The JNI library links no weida library: it is compiled against the loader stub `weida_mqtt_dyn.h` and opens its C library at run time, refusing one that reports another version | present; `build.sh` checks the JNI library's `NEEDED` entries (ELF) or load commands (Mach-O); `LoadTest.theLibraryIsOfThisPackagesVersion` |
| The loader rule: weida-mqtt-jvm opens `libweida_full` of weida-native-full when that is on its class path at exactly its version, else its own `libweida_mqtt`; `Mqtt.libraryPath()` says which | present; `LoadTest.thisProcessFollowsTheLoaderRule`, `combination/Combination.java` |
| weida-mqtt-jvm, weida-jvm and weida-native-full on one class path open `libweida_full` once and share its instance | present; `crates/jvm/shared/combine.sh` runs `combination/Combination.java`: both packages report weida-native-full's `libraryPath()`, weida's in-process round trip runs while an MQTT connect waits on its descriptor (the scripted broker answers only after it), the JDK's foreign function API opening the same path reads the error record a failing call of weida-mqtt left on the same thread, and the process maps exactly one weida library (`/proc/self/maps`, dyld's image list on macOS) |
| The jars run alone with no Rust toolchain on `PATH` | present; `package.sh` runs `smoke/Smoke.java` from a fresh directory holding only `weida-mqtt-jvm.jar` and `weida-jvm-core.jar`: the jar's `Implementation-Version`, `WEIDA_WORKSPACE_VERSION` and `Mqtt.version()` agree, it opened its own `libweida_mqtt`, the values, the matcher and the refusals, a session and a context, a connect to a closed port that fails with a named kind, and a round trip against a scripted broker |
| The jar's `Implementation-Version` is the workspace version; no version is committed in the package | present; `smoke/Smoke.java` |
| Android: `libweida_mqtt` cross-built for arm64-v8a, armeabi-v7a, x86_64 and x86 at API 24 with the JNI library beside it, which has no `NEEDED` entry for a weida library; the Java sources compiled against API 24's `android.jar` at language level 8 (no lambdas or method references in the main sources, no `java.time`, `java.nio.file`, `java.util.Base64`, `Cleaner` or records) | present; `android-libweida` (`crates/jvm/shared/android.sh` over every package) |
| Android loading, R8: `System.loadLibrary("weida_mqtt_jni")` from the APK, which opens `libweida_full.so` or `libweida_mqtt.so` by file name; `src/main/consumer-rules.pro` keeps the constructors the JNI glue calls (`Delivery`, `Taken`, `SubscriptionRecord`, `ServerLimits`) on top of the shared rules | present by construction; not run (no device or emulator job, [weida-jvm.md](weida-jvm.md) §5) |
| Maven Central: `net.doodleshnookie:weida-mqtt-jvm` (the jar with the natives of `linux-amd64` and `linux-arm64`) and `net.doodleshnookie:weida-mqtt-jvm-android` (the AAR), each with its POM (`weida-jvm-core` a dependency, `weida-native-full` an optional one), sources and javadoc jars, signatures and checksums | present as a dry run: `publish-maven` on a manual run builds, signs, checks and lists both |
| macOS | present on arm64 by hand: `build.sh`, both test tiers, `package.sh` and the combination run on darwin-arm64; no job builds the package there |
| Windows | absent: no Windows JVM job, and the waiter's wake pipe is POSIX ([weida-jvm.md](weida-jvm.md) §6) |

## 11. What is not mapped

| C ABI | Verdict |
| --- | --- |
| `weida_mqtt_client_connect`, `_connect_session`, `_connect_with` | present through `weida_mqtt_client_connect_full`, which takes the session and the queue as NULL where these leave them out |
| `weida_mqtt_client_subscribe`, `weida_mqtt_client_disconnect` | present through `_subscribe_with` (identifier -1 for none) and `_disconnect_with` (expiry -1 for none) |
| `weida_mqtt_message_delete_retained` | present as `Message.deleteRetained`, a Message with RETAIN 1 and an empty payload, built like any other |
| `weida_mqtt_message_check`, `weida_mqtt_subscription_check`, `weida_mqtt_server_limits_require`, `_check_topic_alias` | absent: the publish and subscribe ops run the same checks against the same limits before the wire and fail with the same kinds (`InteropTest.aRefusalCarriesTheCodeTheServerWouldHaveSent`); a separate pre-check is the C caller's way to ask before building an op, and Python has none |
| `weida_mqtt_limits_validate` | absent: `ConnectOptions.Builder.build()` validates the limits with the rest of the options |
| `weida_mqtt_connect_options_keep_alive_seconds`, `_effective_ping_timeout_us`, `_effective_write_timeout_us` | absent: values derived from the options for a C caller's own timers; the library applies them, and `Client.keepAliveMillis()` reads the one in force |
| `weida_mqtt_auth_queue_set_bound_ms` | absent: the bound is 30 s, given when the queue is made, as Python's; the connect is bounded by `connectTimeout` first |
| `weida_mqtt_subscriptions_find` and the per-index getters | present as the copied-out records; `find` is a loop over the list |
| `weida_mqtt_text` | present inside `Client.responseTopic`, copied out and dropped |

## 12. Sources

`crates/jvm/weida-mqtt-jvm/`: `src/main/c/` (`weida_mqtt_jni.c`, `glue.h`), `src/main/kinds.txt`,
`src/main/consumer-rules.pro`, `src/main/java/net/doodleshnookie/weida/mqtt/`, `src/test/`,
`package.properties`, `build.sh`, `test.sh`, `develop.sh`, `package.sh`, `smoke/Smoke.java`,
`combination/Combination.java`, `README.md`; `crates/jvm/weida-jvm-core/` (`Wait.java`,
`Waiter.java`, `Handle.java`, `NativeException.java`, `Pem.java`); `crates/jvm/shared/` (its
`README.md`, `src/`, the scripts, `testing/`); `crates/mqtt/weida-mqtt-c/include/weida_mqtt.h` and
`weida_mqtt_dyn.h`; [mqtt-c.md](mqtt-c.md), [../c/mqtt.md](../c/mqtt.md), [mqtt-py.md](mqtt-py.md),
[mqtt-js.md](mqtt-js.md), [weida-jvm.md](weida-jvm.md), [mqtt.md](mqtt.md).
