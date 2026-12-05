# Core NATS for the JVM and Android (`crates/jvm/weida-nats-jvm`, against the C ABI `libweida_nats` and the Python package `weida_nats`) — feature parity

## 1. What a row means

The package `weida-nats-jvm` (`net.doodleshnookie:weida-nats-jvm`, and
`net.doodleshnookie:weida-nats-jvm-android` for Android) is one JNI library written in C against
`weida_nats.h`, shared by the desktop JVM and Android, with a Java API on top in the package
`net.doodleshnookie.weida.nats`: the Core NATS client of `crates/nats/weida-nats` for Java, over
its C ABI `libweida_nats` ([nats-c.md](nats-c.md), [../c/nats.md](../c/nats.md)). It has two
references, and every row is read against both:

- the **C ABI**: every function of `weida_nats.h` is mapped here or has a row in §11 saying why
  not;
- the **Python package** `weida_nats` ([nats-py.md](nats-py.md)), which is the API reference: its
  functions, classes and options are here in Java idiom (builders, `CompletableFuture`s and their
  blocking twins with a timeout, `AutoCloseable`, `Iterable`, camelCase), and every deliberate
  difference is a row of §8.

The protocol-level parity against the NATS client protocol is [nats.md](nats.md) and the
comparison with nats-py is [nats-py.md](nats-py.md)'s; neither is repeated. The JavaScript
package ([nats-js.md](nats-js.md)) made the same choices where Java has the same reasons, and this
document says where; the reference package of the JVM wave is weida-mqtt-jvm
([mqtt-jvm.md](mqtt-jvm.md)), whose structure this package copies. Verdicts are **present** (with
the test), **refused** (with the reason) or **absent** (with the reason); there is no "partial".

The infrastructure the package shares with `weida-jvm` (handles, waits, the waiter thread, the
exception base, the loader, PEM) is `weida-jvm-core`, and the build, the JNI C helpers and the
test helpers are `crates/jvm/shared` (its `README.md`: the package contract, the loader rule, the
kind tables, a JNI library's C side); [weida-jvm.md](weida-jvm.md) §2 to §6 describe them and
hold here unless a row below says otherwise.

The tests are `crates/jvm/weida-nats-jvm/src/test/java/net/doodleshnookie/weida/nats/`: 69 unit
tests (`ErrorsTest`, `OptionsTest`, `ValuesTest`, `SurfaceTest`, `LoadTest`: errors, options,
conversions, values, subjects, the surface, the loader; no socket) and 81 tagged `io`
(`ConnectionTest`, `CredentialsTest` and `RefusalsTest` against the scripted routing server
`Scripted.java`, `TlsTest` against a TLS peer that upgrades in place with certificates from the
`openssl` command line, and `InteropTest`, 9 against a real `nats-server`). `test.sh` runs them
against the package's jar with the JUnit Platform Console Standalone 6.1.3 and `-Xcheck:jni`. No
test has a time limit (`AGENTS.md`): a blocking call takes the shared `Waits.WAIT` (an hour), a
request that is expected to be answered a window of an hour, and the shared `StillWaiting`
extension reports a test running past ten seconds. `smoke/Smoke.java` runs from a fresh directory
holding only the two jars (§10).

**Which server.** The interop tests start their own **nats-server** (2.15.3 when measured) per
test on `127.0.0.1` at a port it chooses (`-a 127.0.0.1 -p -1`, read back from its log, readiness
observed in the log rather than slept on), as the JavaScript package's do; where `nats-server` is
not on `PATH` they are aborted by a JUnit assumption naming the four ways to install it. No CI
image has one ([../BACKLOG.md](../BACKLOG.md) B-400), so in the CI they abort.

### 1.1 How the package is built

The JNI library is `src/main/c/weida_nats_jni.c` (one native method per `weida_nats.h` function
the package uses, or per value the package builds, §2) and `src/main/c/glue.h` (what the shared C
side needs of `libweida_nats`), compiled with `crates/jvm/shared/src` (the loader, the handle
kinds, the strings, the exceptions, the byte arrays held for one call) against the loader stub
`weida_nats_dyn.h`: it links no weida library and opens `libweida_full` of weida-native-full when
that is on the class path at this version, else the `libweida_nats` the jar carries.
`src/main/kinds.txt` lists the 18 handle kinds whose `_drop` and `_fd` the shared tools generate
the table of. Every call passes `timeout_ms = 0`; a wait that would block returns `AGAIN` as a
value, and `weida-jvm-core`'s waiter thread watches the handle's descriptor (§5). What a call
hands out and the package only reads (a message, the replies of a scatter-gather, the server's
INFO, a state, a refusal) is copied into Java values in the same native call and dropped. A value
the package builds (the connection options, a header block, the TLS terms) is built by one native
call from all of its fields, used by the call that needs it, and dropped. A `byte[]` (a payload,
PEM material) goes into C without a copy, pinned for that one call.

| File | What it holds |
| --- | --- |
| `Nats.java` | `connectAsync`/`connect`, the functions and the constants (§2, §7) |
| `NatsException.java` | the one exception class (§3) |
| `Connection.java`, `Subscription.java`, `Refusals.java` | the handle classes |
| `ConnectOptions.java`, `TlsConfig.java`, `Signer.java`, `SignedNonce.java` | the values a caller builds, and the signer |
| `Message.java`, `RemoteInfo.java`, `State.java`, `Refusal.java`, `RefusalKind.java` | the values a caller reads |
| `Serving.java` | the nonce queue, served while a connect is awaited (§5) |
| `Native.java`, `Stream.java`, `Reactor.java`, `Values.java`, `NatsHandle.java` | the native methods and what the package needs inside |

## 2. Classes and functions

| C ABI | Java (`net.doodleshnookie.weida.nats`) | Python | Verdict |
| --- | --- | --- | --- |
| `weida_nats_context`, `weida_nats_connection_connect`, `_connect_tls` and the connect op | `Nats.connectAsync(host, port[, options])` completing with a `Connection` that owns a reactor of `options.workerThreads()` threads (1 by default, as Python's), and the blocking `Nats.connect(host, port, options, timeout, unit)`; `_connect_tls` when the options carry a `TlsConfig`; the op started, awaited through its descriptor and dropped on every path (cancelling the future aborts the connect) | `await weida_nats.connect(host, port, worker_threads=1, tls=None, **options)`, `sync.connect` | present; every test of `ConnectionTest`, `SurfaceTest.aReactorNeedsAWorkerThread`, `.aConnectRefusesWhatItCannotSendBeforeItStarts` |
| the context shared | `Connection.connectSharingAsync(other, host, port, options)` and `connectSharing(..., timeout, unit)`: a second connection on `other`'s reactor; `workerThreads` in its options is kind `"Configuration"` | `Connection.connect_sharing`, `sync.connect_sharing` | present; `ConnectionTest.aSecondConnectionCanShareTheFirstOnesReactor`, `InteropTest.aResponderOnOneConnectionAnswersARequesterOnAnother` |
| — | `Connection.connectCurrent()`: always throws kind `"Runtime"` naming the absent ambient reactor | `Connection.connect_current` | present as Python's refusal; `SurfaceTest.theAmbientReactorIsAbsent` |
| `weida_nats_connection` getters | `Connection`: `info()`, `maxPayload()`, `headersSupported()`, `isLameDuck()`, `state()`, `refusals()`; `close()` (§2, below) | the same methods | present; `ConnectionTest.aPublishReachesASubscription`, `.infoIsASnapshotOfEveryFieldTheServerSent`, `.aLaterInfoCarriesTheLameDuckNotice` |
| `weida_nats_connection_publish`, `_publish_with` and their op | `publishAsync(subject, payload)`, `publishWithAsync(subject, replyTo, headers, payload)` (each optional `null`), and `publish(..., timeout, unit)`, `publishWith(..., timeout, unit)` | `publish`, `publish_with(subject, *, reply_to=, headers=, payload=)` | present; `ConnectionTest.headersCrossInBothDirections`, `.aPublishWithAReplySubjectCarriesIt`, `.aPayloadAboveMaxPayloadIsRefusedBeforeTheWire`, `.emptyBytesArriveAsEmptyBytes`, `InteropTest.headersAndAReplySubjectCrossNatsServer` |
| `weida_nats_connection_subscribe`, `_subscribe_with_queue_group` and their op | `subscribeAsync(subject)`, `subscribeWithQueueGroupAsync(subject, queueGroup)`, and their blocking twins | the same | present; `ConnectionTest.theTwoWildcardsReachTheRightSubscription`, `.aQueueGroupTravelsInTheSubLine`, `InteropTest.aQueueGroupGetsOneCopyPerPublicationFromNatsServer` |
| `weida_nats_connection_request` and its op | `requestAsync(subject, payload, window, unit)` and `request(subject, payload, window, unit)`: the window mandatory; a `Message`, kind `"NoResponders"` or kind `"RequestTimeout"`; the blocking form waits for the outcome the window bounds | `request(subject, payload, timeout)` | present; `ConnectionTest.aRequestIsAnswered`, `.aRequestAnsweredByTheServersOwnResponder`, `.aRequestWithoutAResponderTimesOut`, `.a503IsNoRespondersAndNotTheTimeoutKind`, `.aCancelledRequestLeavesTheConnectionUsable`, `SurfaceTest.aRequestHasAWindowAndNoDefaultForIt`, `InteropTest.theRoundTripAgainstNatsServer` |
| `weida_nats_connection_request_many`, its op, `weida_nats_replies` | `requestManyAsync(subject, payload, maxReplies, window, unit)` and `requestMany(...)` completing with an unmodifiable `List<Message>` in arrival order, which may be empty | `request_many(subject, payload, timeout, max_replies)` | present; `ConnectionTest.requestManyCollectsWhatArrivedInTheWindow`, `.requestManyCollectsTheServersRespondersReplies`, `InteropTest.requestManyCollectsEveryResponderOfNatsServer` |
| `weida_nats_connection_flush`, `_close`, `_lame_duck_notice`, `_closed` and their ops | `flushAsync()`, `closeAsync()` (idempotent), `lameDuckNoticeAsync()` (a `Boolean`), `closedAsync()` (the `State` it left to), each with its blocking twin | the same | present; `ConnectionTest.closingTwiceIsNotAFailure`, `.aLaterInfoCarriesTheLameDuckNotice`, `.theConnectionEndsWhenTheServerGoesAway`, `.aFailedConnectionKeepsTheReasonInItsState`, `InteropTest.theConnectionEndsWhenNatsServerGoesAway` |
| `weida_nats_subscription` | `Subscription`: `nextAsync()` and `next(timeout, unit)` (a `Message`, or `null` once ended), `tryNext()`, `Iterable<Message>` (a blocking iterator), `unsubscribeAsync()`, `unsubscribeAfterAsync(maxMsgs)` and their twins, `subject()`, `queueGroup()` (octets), `sid()`, `dropped()`, `refusal()`; `close()` unsubscribes | `Subscription` with the same | present; `ConnectionTest.aSubscriptionIsAnIterationThatEndsWithIt`, `.unsubscribeAfterOneEndsTheSubscription`, `.anUnsubscribeDoesNotWaitBehindAPendingReceive`, `.aCancelledNextLeavesTheSubscriptionUsable`, `.aMessageTakenByACancelledNextIsNotLost`, `RefusalsTest.aFullQueueDropsACopyAndCountsIt`, `.aRefusalThatEndsASubscriptionIsOnTheSubscription` |
| `weida_nats_refusals`, `weida_nats_refusal` | `Refusals`: `nextAsync()`, `next(timeout, unit)`, `tryNext()`, `Iterable<Refusal>`, `lost()`; `Refusal` (immutable: `kind()`, `subject()`, `reason()`); `RefusalKind` (`PERMISSION_VIOLATION`, `INVALID_SUBJECT`, `SUBSCRIPTION_LIMIT`, `UNKNOWN`, `of(code)`, `code()`) | `Refusals`, `Refusal`, `RefusalKind` | present; `RefusalsTest` (all eight), `ValuesTest.aRefusalKindThePackageDoesNotKnowIsUnknown`, `.everyRefusalKindOfTheHeaderHasAMember` |
| `weida_nats_message`, `weida_nats_header_block` | `Message` (immutable, no public constructor): `subject()` and `replyTo()` as octets, `subjectStr()` and `replyToStr()` (text, `null` where not UTF-8), `sid()`, `payload()`, `headers()` (unmodifiable `(name, value)` pairs or `null`), `status()`, `isNoResponders()` | `Message` | present; `ConnectionTest.aPublishReachesASubscription`, `.headersCrossInBothDirections`, `.aSubjectThatIsNotUtf8ReadsBackUnchanged`, `.messageBytesAreOneArrayPerMessage`, `ValuesTest.aMessageIsWhatItCarried` |
| `weida_nats_info` | `RemoteInfo` (immutable): the fifteen INFO fields, `port()` an `OptionalLong`, `connectUrls()` an unmodifiable list | `RemoteInfo` | present; `ConnectionTest.infoIsASnapshotOfEveryFieldTheServerSent`, `InteropTest.theRoundTripAgainstNatsServer` |
| `weida_nats_state` | `State` (immutable): `kind()` (`CONNECTED`, `CLOSED`, `FAILED`), `why()`, `isUsable()` | `State` (`name`, `why`, `is_usable`) | present; `ConnectionTest.aFailedConnectionKeepsTheReasonInItsState`, `ValuesTest.aStateIsOneOfThree` |
| `weida_nats_connection_options` | `ConnectOptions.builder()...build()` (§6) | `**options` | present; `OptionsTest` (all) |
| `weida_nats_headers` | the `headers` of `publishWith`: an `Iterable` of `Map.Entry<String, String>`, a list (which can repeat a name) or a map's `entrySet()` | a mapping or a list of pairs | present; `ValuesTest.aListOfPairsCanRepeatANameAndKeepsItsOrder`, `.aMapsEntriesKeepTheMapsOrder`, `.aBlockIsBuiltFromThePairs` |
| `weida_nats_tls_client` | `TlsConfig.builder()` with `ca(byte[] pem)`, `ca(X509Certificate...)`, `caFile(path)` (any number, in order), `identity(byte[] chainPem, byte[] keyPem)` or `identity(X509Certificate[] chain, PrivateKey key)` (PEM-encoded by `weida-jvm-core`'s `Pem`), `serverName`, `verify`; given to `ConnectOptions.Builder.tls` | `TlsConfig(ca, identity=(chain, key), server_name=, verify=)` | present; `TlsTest` (all fourteen), `ValuesTest.anchorsAreBytesOrAPathInOrder`, `.anchorsThatAreNotPemCertificatesAreRefusedWhereTheOptionsAreBuilt`, `.verifyingWithNoAnchorIsRefusedByTheConnectNotByTheBuilder` |
| `weida_nats_nonce_queue`, `weida_nats_nonce_request` | the `signer` (JWT) and `nkeySigner` options: a `Signer` answering a `SignedNonce` (§5) | `signer=`, `nkey_signer=` | present; `CredentialsTest` (all twelve) |
| `weida_nats_subject_matches`, `_check_publish_subject`, `_check_subscribe_subject`, `_check_queue_group` | `Nats.matches(pattern, subject)`, `Nats.checkPublishSubject`, `checkSubscribeSubject`, `checkQueueGroup` | the same | present; `ValuesTest.matchesFollowsTheServersRule` and the four subject tests, `ErrorsTest.aRefusedSubjectCarriesTheRuleItBroke` |
| `weida_nats_version`, `weida_nats_strerror` | `Nats.version()`, `Nats.libraryPath()`, `Nats.strerror(code)` | `version()`, `library_path()` | present; `LoadTest`, `ErrorsTest.everyStatusCodeIsANatsExceptionCarryingItsR9NameAndDescription`, `smoke/Smoke.java` |
| the constants (R7) | `Nats.CONSTANTS` (every `WEIDA_NATS_*` of the header by name, an unmodifiable map), `Nats.constant(name)`, `NO_RESPONDERS`, `DEFAULT_PORT`, `INBOX_PREFIX` | the last three | present; `SurfaceTest.theModuleConstantsAreTheLibrarys` |
| the `_fd` functions, `weida_nats_poll` | not exposed: the waiter thread polls the descriptors (§5) | `fileno()` on each handle | refused: the JVM has no API that watches a raw descriptor; NIO selectors take channels only |
| the ops (`*_op`) | not exposed: a method starts its op, waits, and closes it when the wait ends | `Op`, internal | refused: an op is the C caller's way to wait |

Every handle class (`Connection`, `Subscription`, `Refusals`) is `AutoCloseable`: `close()`
releases the handle now, a second `close()` does nothing, and a closed object throws kind
`"Closed"` (`WEIDA_NATS_ECLOSED`) without calling C; its pending futures complete exceptionally
with it. A call takes a lease on the handle for its duration, so a `close()` racing it defers the
C drop until the call has returned, and a handle never closed is dropped once the garbage
collector finds it unreachable (`weida-jvm-core`, [weida-jvm.md](weida-jvm.md) §2). On a
`Connection`, `close()` releases this object's handle; the connection ends with its last handle
(this one, and every subscription and refusals reader made from it), after writing what was
queued, and `closeAsync()` ends it now (§8). A subscription keeps its connection alive in the
library, so a program that keeps a subscription and lets go of the `Connection` object still has
its messages (Python's parent link). A connection's reactor is counted: released with the last
connection that owns or shares it. Present; `ConnectionTest.closingAConnectionEndsItsPendingWaitsWithClosed`,
`.aSubscriptionOutlivesTheCallersConnectionObject`, `.aSecondConnectionCanShareTheFirstOnesReactor`,
`ValuesTest.whatArrivesIsNotBuilt`.

## 3. Errors

One class, `NatsException`, extending `weida-jvm-core`'s `NativeException` (a `RuntimeException`
with `errno()`), the base every weida package's exception shares, so one `catch` handles weida and
the protocol packages alike. It carries:

- `code()`: the enum `NatsException.Code`, one constant per R9 code (`IO` to `CONFIGURATION`, then
  the ABI's `AGAIN`, `INTR`, `INVAL`, `CLOSED`, `PANIC`), each with `errno()`, `constantName()`
  (`"WEIDA_NATS_ENO_RESPONDERS"`) and `kind()`; `null` for a code this package does not know;
- `errno()`: the positive status code;
- `kind()`: what failed, **the name of the Python package's exception class for it**:
  `"NoResponders"`, `"RequestTimeout"`, `"InvalidSubject"`, ...; `"NatsError"` for an unknown code;
- `condition()`: the rule or step that failed, where the library names one (Python's `condition`);
- `max()`: the bound that was exceeded, where there is one (Python's `max`);
- `osCode()`: the raw OS error of an `"Io"` failure (Python's `os_errno`);
- `getMessage()`: the library's text (Python's `cause`); `getCause()`, for a failed connect with
  a signer, what the signer threw (Python's `__cause__`).

The JNI glue fills them from the thread-local record of the call that failed, read in the same
native call before any Java runs; the ABI's own codes record nothing, so their record is not read.

**Python's 29 exception classes under `NatsError` are `kind()` here**, as in the JavaScript
package and in weida-mqtt-jvm: `except weida_nats.NoResponders` is
`if ("NoResponders".equals(e.kind()))`. Each of the library's 25 codes is the CamelCase of its
constant's name, as Python derives its classes (`Io`, `Runtime`, `Decode`, `Encode`, `Protocol`,
`Server`, `AuthenticationRequired`, `NonceMissing`, `Signature`, `TlsRequired`, `TlsUnsupported`,
`Tls`, `PayloadTooLarge`, `ControlLineTooLong`, `HeadersUnsupported`, `NoResponders`,
`RequestTimeout`, `StaleConnection`, `HandshakeTimeout`, `WriteTimeout`, `ConnectionGone`,
`TooManySubscriptions`, `TooManyPendingRequests`, `InvalidSubject`, `Configuration`), and the ABI's
are `EAGAIN` `"RequestTimeout"` (the caller's own wait giving up, what Python's blocking
`next_msg` has always raised), `EINTR` `"Interrupted"`, `EINVAL` `"InvalidArgument"`, `ECLOSED`
`"Closed"`, `EPANIC` `"Panic"`. Present; `ErrorsTest.theFamilyIsTheLibrarysEnumAndTheAbiCodes`,
`.aLibraryConstantIsTheKindOfItsName` (the enum held to the header's constants, the check Python
makes at import), `.theCodesAreTheLibrarysDeclarationOrder`,
`.theTwoFailuresOfRequestReplyAreDistinctKinds`, `.anErrorCarriesItsCodeKindMessageAndRecord`,
`.aCallersOwnWaitGivingUpIsARequestTimeout`, `.theOtherAbiCodes`,
`.aCodeThisPackageDoesNotKnowIsTheBaseAndSaysSo`, `.anIoFailureCarriesTheOsError`,
`.theBoundAndTheRuleAreFields`, `.theAbiCodeThatIsACallersMistakeIsInvalidArgument`,
`.theAbiCodesRecordNothingAndAreNotConfusedWithAnEarlierFailure`.

What the package refuses itself, where the value is given, naming the argument: a missing value
is a `NullPointerException` and a string holding a NUL character an `IllegalArgumentException`
(Python's `TypeError` and `ValueError`; a C string cannot carry a NUL), and a number the library
would not accept (a negative duration or window, a count beyond its C type, a queue above
2^61 - 1, a port above 65535) is a `NatsException` of kind `"Configuration"`, the class Python
raises for it. Present; `ValuesTest.aNulCharacterIsRefusedNotTruncated`,
`.durationsAreWholeMillisecondsOfTheirUnit`, `.integersAreHeldToTheirCType`,
`OptionsTest.aStringWithANulIsRefusedNotTruncated`, `.anIntegerIsHeldToItsCType`,
`ConnectionTest.aBadWindowIsAConfigurationError`, `.anUnboundedQueueIsAConfigurationError`.

## 4. The two surfaces

| Behaviour | Verdict |
| --- | --- |
| Every waiting operation exists twice: `xAsync(..)` returns a `CompletableFuture`, `x(.., timeout, unit)` blocks for it; a passed timeout drops the operation and throws kind `"RequestTimeout"` (`Code.AGAIN`), an interrupt drops it and rethrows `InterruptedException`. A request and a scatter-gather block for the outcome their window bounds, with no second timeout. Python's two surfaces, `weida_nats` (asyncio) and `weida_nats.sync`, are these two | present; `SurfaceTest.everyMethodThatWaitsHasAFutureAndABlockingTwin` (reflection over every public method), `ConnectionTest.theBlockingAndTheFutureFormsAgree` (Python's `test_the_two_surfaces_agree`), `.anInterruptEndsABlockingNextAndLeavesTheSubscriptionUsable` (Python's Ctrl-C ending a blocking `next_msg`), `InteropTest.theRoundTripAgainstNatsServer` and `.theFutureFormsAgainstNatsServer` (one per Python surface) |
| `cancel` on a future drops the operation: a request is withdrawn and the connection stays usable | present; `ConnectionTest.aCancelledRequestLeavesTheConnectionUsable` |
| A receive that is cancelled or times out loses nothing: the library's take stays in flight and the next receive gets the message; a message the waiter thread took in the instant the caller gave up goes back to the stream (`Wait.Attempt.unclaimed` of `weida-jvm-core`) and is the next receive's, Python's kept-message buffer | present; `ConnectionTest.aMessageTakenByACancelledNextIsNotLost`, `.aReceiveThatTimesOutLosesNothing`, `.aCancelledNextLeavesTheSubscriptionUsable`, `WaitTest.aResultNoCallerReceivesGoesBackToItsAttempt` (weida-jvm-core) |
| A blocking receive with a timeout throws kind `"RequestTimeout"` rather than blocking forever; a timeout of 0 tries once; a negative one is kind `"Configuration"` | present; `ConnectionTest.aReceiveWithATimeoutThrowsRatherThanBlockingForever`, `.aTimeoutOfZeroTriesOnceAndDoesNotWait`, `.aBadWindowIsAConfigurationError`, `RefusalsTest.theReaderWaitsWithATimeoutAndEndsWithTheConnection` |
| One reader at a time: while a receive waits, `tryNext()` throws `IllegalStateException` rather than say "no message" about a stream that may have one | present; `ConnectionTest.aCancelledNextLeavesTheSubscriptionUsable` |
| `unsubscribe` does not wait behind a pending receive, which completes with `null`; messages the server had already written stay readable | present; `ConnectionTest.anUnsubscribeDoesNotWaitBehindAPendingReceive`, `.aSubscriptionIsAnIterationThatEndsWithIt` |
| Leaving an iteration of a `Subscription` or `Refusals` early leaves it usable (as Python's `async for ... break`) | present by construction (the iterator only calls `nextAsync()`) |

## 5. Waiting, and the signers

| Behaviour | Verdict |
| --- | --- |
| No Java thread blocks inside C: every native call passes `timeout_ms = 0`, and the glue returns `AGAIN` as a value instead of throwing it | present by construction (`src/main/c/weida_nats_jni.c`) |
| The daemon thread `weida-nats-waiter` runs `weida_nats_poll` over the descriptors of every pending wait on this package's handles plus a wake pipe; when a descriptor turns readable the timeout-0 attempt runs again there, and a result completes the future through `ForkJoinPool.commonPool()`, so no caller's stage runs on the waiter | present ([weida-jvm.md](weida-jvm.md) §4, `weida-jvm-core`); every `io` test past its first `AGAIN` |
| **The nonce queue is served while the connect that needs it is awaited** (`docs/c/nats.md`, "The nonce queue"): a connect whose credentials sign (`nkeySigner`, or `jwt` with `signer`) creates a queue (bound 30 s, Python's `BOUND_MS`), served from before the connect op starts: its descriptor registered with the waiter beside the op's, one poll over both; the queue is closed when the connect finished. Each request is answered by the signer on a thread of the common pool, never the waiter's or the caller's, and it may block | present; `CredentialsTest.anNkeySignerGetsTheNonceUnchangedAndAnswersAPair` (the thread it ran on), `.aJwtSignerAnswersABareSignature`, `.aSignerMayWaitForAnAnswerAnotherThreadComputes`, `.theAsynchronousConnectServesTheSignerToo` |
| The nonce arrives as `byte[]`, the octets `INFO` carried, unchanged; the answer is `SignedNonce.of(signature)` or `SignedNonce.of(signature, publicKey)` (an NKey needs the key). A throw (checked or not) or a `null` answer refuses the request, and the connect fails with kind `"Signature"`, its `getCause()` what was thrown (a `NullPointerException` for `null`); an NKey answer without a public key fails the connect with kind `"Signature"` | present; `CredentialsTest.aSignerThatThrowsFailsTheConnectWithWhatItThrewAsTheCause`, `.aCheckedExceptionIsTheCauseTheSameWay`, `.anAnswerOfNoneFailsTheConnect`, `.anNkeyAnswerWithoutAPublicKeyFailsTheConnect` |
| The queue's descriptor exists before anything waits, and a closed queue refuses a take with kind `"Closed"` | present; `CredentialsTest.aNonceQueueHasADescriptorAndNothingWaiting` |
| An idle JVM exits: the waiter and cleaner threads are daemons | present; `smoke/Smoke.java` exits on its own |

## 6. Options

`ConnectOptions.builder()` sets the options one per method; `build()` checks the credential forms,
builds the C options (and the TLS terms, reading an anchor file) and runs
`weida_nats_connection_options_validate`, so a refusal arrives where the options are built, before
anything is dialled; the options are immutable, every one read back by a getter (empty where
unset). The defaults are the library's (`ConnectionOptions::new`, the `WEIDA_NATS_DEFAULT_*`
constants), not written in the package. A connect builds them again, as Python's does at each
connect.

| Python keyword | Java | Verdict |
| --- | --- | --- |
| `name`, `verbose`, `pedantic`, `headers`, `no_responders`, `echo`, `require_tls`, `tls_server_name`, `inbox_prefix` | `name`, `verbose`, `pedantic`, `headers`, `noResponders`, `echo` (unset sends nothing, as Python's `echo=None`), `requireTls`, `tlsServerName`, `inboxPrefix`; the flags read back as `Optional<Boolean>` | present; `OptionsTest.everyOptionIsReadBackAsWritten`, `.anEchoLeftUnsetSendsNothing`, `.noRespondersNeedsHeaders`, `ConnectionTest.aConnectionOptionReachesTheConnectLine`, `TlsTest.theOptionsServerNameIsTheNameWhenTheTermsHaveNone` |
| `ping_interval`, `handshake_timeout`, `write_timeout` (seconds) | `pingInterval`, `handshakeTimeout`, `writeTimeout`, each `(duration, unit)` in whole milliseconds of the unit; read as `OptionalLong` `...Millis()` | present; `OptionsTest.aDurationIsWholeMillisecondsOfItsUnitAndANegativeOneIsRefused` |
| `max_pings_out`, `max_subscriptions`, `max_pending_requests`, `subscription_queue`, `max_queued_bytes`, `outgoing_queue`, `refusal_queue`, `max_connect_urls`, `max_header_entries`, `max_control_line`, `max_inbound_control_line`, `max_info_line`, `max_inbound_payload`, `max_resolved_addresses` | the camelCase of each, a `long` held to its C type (`maxPingsOut`, `maxConnectUrls`, `maxHeaderEntries` a `uint32_t`; `subscriptionQueue`, `outgoingQueue` at most 2^61 - 1) | present; `OptionsTest.anIntegerIsHeldToItsCType`, `.anUnboundedQueueIsAConfigurationError`, `.theLibrarysValidationHasTheLastWord`, `RefusalsTest.aReaderThatFallsBehindCountsWhatItLost`, `.aFullQueueDropsACopyAndCountsIt` |
| `token`, `user` and `password`, `jwt` with `signer`, `nkey_signer` | `token`, `user` and `password`, `jwt` with `signer`, `nkeySigner` (each `null` for none); at most one form, a user with its password, a signer with a JWT, each else kind `"Configuration"` at `build()` | present; `OptionsTest.aToken`, `.aUserAndAPassword`, `.aJwtWithoutASignerSignsNothing`, `.aJwtWithASignerSignsTheNonce`, `.anNkeyAlwaysSigns` (the form the library holds, `weida_nats_connection_options_credentials_kind`), `.twoFormsAreAContradictionNotAnOrderOfOptions`, `.aUserWithoutAPasswordIsRefused`, `.aSignerWithoutAJwtIsRefused`, `CredentialsTest` |
| `tls`, `worker_threads` | `tls(TlsConfig)`, `workerThreads(n)` (1 by default; 0 is the library's `"Runtime"`; refused by `connectSharingAsync`) | present; `SurfaceTest.aReactorNeedsAWorkerThread`, `ConnectionTest.aSecondConnectionCanShareTheFirstOnesReactor` |

32 options, as Python's 32 keywords, plus `tls` and `workerThreads`; `OptionsTest.thereAre32OptionsAndTlsAndTheReactorsThreads`
holds the builder's setters to that list.

## 7. Functions and values a caller reads

`Nats.version()`, `Nats.libraryPath()`, `Nats.strerror(code)`, `Nats.matches`, the three subject
checks, `Nats.CONSTANTS` and `Nats.constant(name)` (§2); `Message`, `RemoteInfo`, `State`,
`Refusal` and the replies of `requestMany`: each copied out when it arrives and immutable, so
holding one pins nothing of the connection. Every class has a `toString()` (Python's `__repr__`):
a value names its fields, a `Connection` its state and `maxPayload`, a released one says
`Connection(released)` rather than throwing, a `Subscription` its subject, sid and queue group.

## 8. Deliberate differences from the Python package

| Python | Java | Why |
| --- | --- | --- |
| two modules: `weida_nats` (asyncio) and `weida_nats.sync` (blocking: `sync.connect`, `next_msg(timeout)`, `Refusals.next(timeout)`, `sync.connect_sharing`) | one class per handle, each waiting method as `xAsync(..)` and as its blocking twin (§4) | Java has both idioms in one API, as weida-jvm and weida-mqtt-jvm do; `test_sync.py`'s cases are the blocking tests of `ConnectionTest`, and `test_the_two_surfaces_agree` is `ConnectionTest.theBlockingAndTheFutureFormsAgree` |
| `sync.request(subject, payload, timeout)` blocks until the window decides | `request(subject, payload, window, unit)` blocks the same way; its window is its only timeout (an interrupt withdraws it) | a second timeout would race the window and turn a `RequestTimeout` of the library into the caller's own; the other blocking methods take `(timeout, unit)` |
| `connect(host, port, worker_threads=, tls=, **options)`; an unknown keyword is `Configuration` naming every real one | `Nats.connectAsync(host, port, ConnectOptions)`, with `tls` and `workerThreads` among the builder's options; an unknown option does not compile | the Java idiom for many optional fields is a builder, which makes Python's runtime refusal of a misspelt keyword a compile error; `workerThreads` given to `connectSharingAsync` is still `"Configuration"`, as Python's and JavaScript's |
| keyword arguments | a builder (`ConnectOptions`, `TlsConfig`) and a factory for the signer's answer (`SignedNonce.of`) | as weida-mqtt-jvm; a value is immutable once built |
| durations in seconds (floats), rounded to milliseconds | `(duration, TimeUnit)` in, converted to whole milliseconds of the unit (`TimeUnit.toMillis`, truncating); `...Millis()` out | Java's convention for durations, as weida-mqtt-jvm; a negative one is `"Configuration"` as in Python; infinity and NaN cannot be written |
| 29 exception classes; `errno` is the class name | one `NatsException` with `kind()` (§3); `errno()` is the number | as weida-jvm, weida-mqtt-jvm and the JavaScript package |
| a refusal of the subject helpers raised as `ValueError(cause)` | the `NatsException` itself (kind `"InvalidSubject"`, `condition()` the rule) | it keeps the code and the rule, as in JavaScript |
| unsigned 64-bit counts up to 2^64 - 1 | a `long`, so at most `Long.MAX_VALUE` (2^63 - 1); a larger value from the library (a `max_payload`, a count) is capped there | Java has no unsigned 64-bit type; as weida-mqtt-jvm |
| a subject, reply subject or queue group is a `str` or bytes-like, and bytes that are not UTF-8 are `InvalidArgument` | a `String` | the C ABI takes UTF-8 only, so the octets a `byte[]` could add beyond a `String`'s are refused anyway; a subject received is octets (`subject()`, `replyTo()`, unchanged, `ConnectionTest.aSubjectThatIsNotUtf8ReadsBackUnchanged`), and `replyToStr()` (an addition) is the text a response is published to |
| `Message.headers` is a fresh list of tuples on every access; a header argument is a mapping or a list of pairs | an unmodifiable `List<Map.Entry<String, String>>`; the argument an `Iterable` of entries: a list or a map's `entrySet()` | immutable instead of copied, as JavaScript's frozen pairs; one type covers both of Python's spellings |
| a `bytes` payload is kept, other bytes-likes copied | a `byte[]` is pinned for the call and not copied; a `Message`'s arrays are its own and returned as they are | Java has no immutable byte array, so a copy would only add one; as weida-mqtt-jvm |
| `State.name` is `"connected"`, `"closed"` or `"failed"` | `State.kind()`, the enum `CONNECTED`, `CLOSED`, `FAILED` | the Java idiom for a closed set; `toString()` keeps Python's `"failed: why"` |
| `RefusalKind` is an `IntEnum`, `RefusalKind(99)` is `UNKNOWN` | an enum with `of(code)` (`UNKNOWN` for one it does not know) and `code()` | Java's enum carries no value of its own |
| `try_next` raises `BlockingIOError` while another coroutine reads (asyncio), answers `None` while another thread is in `next_msg` (sync) | `tryNext()` throws `IllegalStateException` while any receive waits | one surface: a blocking `next` is a pending future too, and "nothing queued" and "somebody else is reading" are different facts (Python's asyncio refusal, [nats-py.md](nats-py.md) §8; JavaScript's `EAGAIN`) |
| `async for message in subscription` | `Iterable<Message>`: a blocking iterator over `nextAsync()` that ends with the subscription | a `for` loop is the Java read loop, as weida-mqtt-jvm's `Events` |
| a signer returns `str` or `(signature, public_key)`; on the asyncio surface it may be a coroutine function and runs on the loop, on the synchronous one it runs on the calling thread | a `Signer` returns a `SignedNonce`; it runs on a thread of the common pool and may block | one surface; a signer that waits for another thread is Python's coroutine signer (`CredentialsTest.aSignerMayWaitForAnAnswerAnotherThreadComputes`); a `null` answer is Python's answer of another shape, refused with a `NullPointerException` as the cause |
| `TlsConfig(ca, identity=(chain, key))`; a missing anchor file is refused by the connect | `TlsConfig.builder()`, which also takes an `X509Certificate` and a `PrivateKey`; a missing anchor file or PEM that holds no certificate is refused where the `ConnectOptions` are built | the builder idiom of weida-mqtt-jvm's `Tls`, the class keeping Python's name; refused where it is built, as every value here (`TlsTest.aMissingAuthorityFileIsRefusedWhereTheOptionsAreBuilt`) |
| `Connection.close()` ends the connection | `closeAsync()` and `close(timeout, unit)` end it; `close()` without arguments is `AutoCloseable`'s and releases the handle, the connection ending with its last handle after writing what was queued | in every weida package for the JVM `close()` releases a handle, and try-with-resources must not wait on the network; JavaScript's `drop()` is the same split |
| `subject()`, `queue_group()` and `sid()` of a subscription are read once and cached | read from the handle on each call; a closed subscription throws kind `"Closed"` | no second copy of the library's state, as JavaScript's |
| `Connection.connect_current(host, port, **options)` | `Connection.connectCurrent()`, no arguments, throwing kind `"Runtime"` | it can only refuse, as weida-mqtt-jvm's `Context.current()` |
| an exception survives `pickle`; `__repr__` | `NatsException` is `Serializable` as every `Throwable` is, but no test holds a round trip; `toString()` | Java serialization of exceptions is no API a caller of this package needs |
| the GIL released while a sync call blocks | — | no counterpart: a blocked Java thread waits on a future, never inside C |
| the Proactor fallback (`test_proactor.py`) | — | it serves an asyncio loop that cannot watch a descriptor (Windows); here the waiter thread watches every descriptor with the library's own `weida_nats_poll`, one path. Of its four cases, the two about what a cancelled wait leaves behind are ported (`ConnectionTest.aReceiveThatTimesOutLosesNothing`, `.aCancelledRequestLeavesTheConnectionUsable`); its round trip without a descriptor and its signer served from the fallback's thread exercise the fallback itself |

What the package adds over Python, each from the C ABI or the Java idiom: `Nats.strerror`,
`Nats.CONSTANTS` and `Nats.constant`, `NatsException.code()`, `RefusalKind.of` and `code()`,
`Message.replyToStr()`, `TlsConfig`'s `X509Certificate` and `PrivateKey` forms, and a
`ConnectOptions` value whose every option is read back.

## 9. Test evidence

Python's suite is ported case by case, in the tier Python has it in, and the JavaScript suite's
additions with it. Python's cases without a Java test are the rows of §8 with no counterpart
(pickling, the GIL, the Proactor fallback's own two), the cases about Python's module layout (the
`sync` submodule and its spellings, the top-level classes, which methods are coroutines, no event
loop in the process, a coroutine signer needing the asyncio surface, the PEP 440 version) and the
checks of a type the Java compiler makes (a `str` as a payload, a signer that is not callable,
TLS terms or header shapes of another class, an unknown keyword). 150 tests: 69 unit, 81 `io`.
Measured on darwin-arm64 (Temurin 25, locally, nats-server 2.15.3 from Homebrew on `PATH`: 150
run, 150 passed, none aborted) and in the `jvm-linux-amd64` and `jvm-linux-arm64` jobs (the unit
tier on every push: 69 passed; both tiers on the nightly and a release tag, where no `nats-server`
is installed: 141 passed, the 9 below aborted).

**Against nats-server 2.15.3** (`InteropTest`, 9 tests, each starting its own server; all run in
the acceptance with the binary on `PATH`): `theRoundTripAgainstNatsServer` (the blocking forms:
INFO, a subscription, a request answered by a responder through the server, the 503 of a request
nobody subscribed to), `theFutureFormsAgainstNatsServer` (the same with the futures: Python's two
interop tests, one per surface), `aResponderOnOneConnectionAnswersARequesterOnAnother`,
`headersAndAReplySubjectCrossNatsServer`, `aQueueGroupGetsOneCopyPerPublicationFromNatsServer`,
`unsubscribeAfterACountIsHonouredByNatsServerAndTheClient`,
`requestManyCollectsEveryResponderOfNatsServer`,
`aPayloadAboveNatsServersMaxPayloadIsRefusedBeforeTheWire`,
`theConnectionEndsWhenNatsServerGoesAway`. The server starts with `-a 127.0.0.1 -p -1` only, as
the JavaScript package's: nats-server 2.15 has no `--no_sys_acc` flag.

**Against the scripted server** (`Scripted.java`, a `ServerSocket` that routes: it records SUB,
delivers a publication to every matching subscription by its own sid, one copy per queue group,
answers a request nobody subscribed to with the 503 where the client negotiated it, and honours
`UNSUB <sid> <max>`): `ConnectionTest` (38: Python's `test_asyncio.py`, the cases of `test_sync.py`
with a Java meaning, two of `test_proactor.py`, and the JavaScript package's additions: closing a
connection ends its pending waits, empty bytes arrive as empty bytes, an unsubscribe does not wait
behind a pending receive, a subject that is not UTF-8 reads back unchanged), `CredentialsTest`
(12: a token, a user and password, a JWT on the CONNECT line; signers that answer, wait for
another thread, throw a runtime or a checked exception, answer `null` or an NKey without its key;
the asynchronous connect serving the signer; the nonce queue's descriptor), `RefusalsTest` (8).

**Against a TLS peer** (`TlsTest.Peer`, `javax.net.ssl` upgrading the connection in place after its
INFO, with certificates from the shared `TlsMaterial` of `crates/jvm/shared/testing`, made with the `openssl`
command line): `TlsTest` (14): trusted and untrusted authorities, an authority as a path, an
`X509Certificate` or a list, the default and the options' server name, a certificate for another
name, no verification, a client identity as PEM or as an `X509Certificate` chain and a
`PrivateKey`, a key that is not a key, a missing authority file, verifying with no authority, and
the `TlsRequired` of a client that gave none.

**Ported with a changed assertion.** `test_sync.py`'s `next_msg(0.25)` asserted that it waited
more than 0.2 s; `AGENTS.md` forbids asserting a wall-clock bound, and
`ConnectionTest.aReceiveWithATimeoutThrowsRatherThanBlockingForever` keeps what it is about, that
the timeout throws rather than blocks. Python's Ctrl-C sent to a child process blocked in
`next_msg` is the JVM's interrupt of a thread blocked in `next`. `test_the_gil_is_released_while_a_call_blocks` has no
counterpart (§8). Python's unit test of the nonce queue's descriptor opens a socket pair, which is
I/O here, so it is `CredentialsTest.aNonceQueueHasADescriptorAndNothingWaiting`. Python's unit
test of a missing authority file reads a file, so it is in `TlsTest`.

## 10. Packaging and Android

| Row | Verdict |
| --- | --- |
| `build/weida-nats-jvm.jar` (class files for Java 17, `--release 17`), carrying the natives of the platform it was built on as `native/<platform>/libweida_nats_jni.<ext>` and `native/<platform>/libweida_nats.<ext>`, each with its `.sha256`, extracted at first use into the cache directory of [weida-jvm.md](weida-jvm.md) §6; it keeps the package contract of `crates/jvm/shared/README.md` (`package.properties`), so the jvm jobs, `android-libweida` and `publish-maven` build, test, smoke, package and publish it with no job naming it | present; `build.sh`, `package.sh` checks what the jar carries, `crates/jvm/shared/check.sh` |
| The JNI library links no weida library: it is compiled against the loader stub `weida_nats_dyn.h` and opens its C library at run time, refusing one that reports another version | present; `build.sh` checks the JNI library's `NEEDED` entries (ELF) or load commands (Mach-O); `LoadTest.theLibraryIsOfThisPackagesVersion` |
| The loader rule: weida-nats-jvm opens `libweida_full` of weida-native-full when that is on its class path at exactly its version, else its own `libweida_nats`; `Nats.libraryPath()` says which | present; `LoadTest.thisProcessFollowsTheLoaderRule`, `combination/Combination.java` |
| weida-nats-jvm, weida-jvm and weida-native-full on one class path open `libweida_full` once and share its instance | present; `crates/jvm/shared/combine.sh` runs `combination/Combination.java`: both packages report weida-native-full's `libraryPath()`, weida's in-process round trip runs while a NATS connect waits on its descriptor (the scripted server sends its INFO only after it), the JDK's foreign function API opening the same path reads the error record a failing call of weida-nats left on the same thread, and the process maps exactly one weida library (`/proc/self/maps`, dyld's image list on macOS) |
| The jars run alone with no Rust toolchain on `PATH` | present; `package.sh` runs `smoke/Smoke.java` from a fresh directory holding only `weida-nats-jvm.jar` and `weida-jvm-core.jar`: the jar's `Implementation-Version`, `WEIDA_WORKSPACE_VERSION` and `Nats.version()` agree, it opened its own `libweida_nats`, the subject helpers and the refusals, a connect to a closed port that fails with a named kind, and a round trip against a scripted server (a subscription, a publish, a header block, the 503 of a request nobody answers) |
| The jar's `Implementation-Version` is the workspace version; no version is committed in the package | present; `smoke/Smoke.java` |
| Android: `libweida_nats` cross-built for arm64-v8a, armeabi-v7a, x86_64 and x86 at API 24 with the JNI library beside it, which has no `NEEDED` entry for a weida library; the Java sources compiled against API 24's `android.jar` at language level 8 (no lambdas or method references in the main sources, no `java.time`, `java.nio.file`, `java.util.Base64`, `Cleaner` or records) | present; `android-libweida` (`crates/jvm/shared/android.sh` over every package) |
| Android loading, R8: `System.loadLibrary("weida_nats_jni")` from the APK, which opens `libweida_full.so` or `libweida_nats.so` by file name; `src/main/consumer-rules.pro` keeps the constructors the JNI glue calls (`Message`, `RemoteInfo`, `State`, `Refusal`) on top of the shared rules | present by construction; not run (no device or emulator job, [weida-jvm.md](weida-jvm.md) §5) |
| Maven Central: `net.doodleshnookie:weida-nats-jvm` (the jar with the natives of `linux-amd64` and `linux-arm64`) and `net.doodleshnookie:weida-nats-jvm-android` (the AAR), each with its POM (`weida-jvm-core` a dependency, `weida-native-full` an optional one), sources and javadoc jars, signatures and checksums | present as a dry run: `publish-maven` on a manual run builds, signs, checks and lists both |
| macOS | present on arm64 by hand: `build.sh`, both test tiers, `package.sh` and the combination run on darwin-arm64; no job builds the package there |
| Windows | absent: no Windows JVM job, and the waiter's wake pipe is POSIX ([weida-jvm.md](weida-jvm.md) §6) |

## 11. What is not mapped

| C ABI | Verdict |
| --- | --- |
| `weida_nats_connection_publish`, `_subscribe` | present through the package's one publish and one subscribe native, which call them where no reply subject, header block or queue group is given and `_publish_with`, `_subscribe_with_queue_group` where one is |
| `weida_nats_connection_options_set_credentials_none` | absent: no credentials is the options' default, and one set of options carries one form |
| `weida_nats_connection_options_credentials_kind` | present in the glue for `OptionsTest`, which holds the form the library keeps to the one given; not part of the API, as in Python and JavaScript |
| `weida_nats_headers_set_status`, `_set_description`, `weida_nats_header_block_status`, `_description`, `_find` | absent: a block to publish carries name-value pairs only, as Python's; a received message's status is `Message.status()` (`weida_nats_message_status`), and `find` is a loop over `Message.headers()` |
| `weida_nats_headers_len` | present in the glue for `ValuesTest.aBlockIsBuiltFromThePairs` |
| `weida_nats_nonce_queue_set_bound_ms` | absent: the bound is 30 s, given when the queue is made, as Python's; the connect is bounded by `handshakeTimeout` first |

## 12. Sources

`crates/jvm/weida-nats-jvm/`: `src/main/c/` (`weida_nats_jni.c`, `glue.h`), `src/main/kinds.txt`,
`src/main/consumer-rules.pro`, `src/main/java/net/doodleshnookie/weida/nats/`, `src/test/`,
`package.properties`, `build.sh`, `test.sh`, `develop.sh`, `package.sh`, `smoke/Smoke.java`,
`combination/Combination.java`, `README.md`; `crates/jvm/weida-jvm-core/` (`Wait.java`,
`Waiter.java`, `Handle.java`, `NativeException.java`, `Pem.java`); `crates/jvm/shared/` (its
`README.md`, `src/`, the scripts, `testing/`); `crates/nats/weida-nats-c/include/weida_nats.h` and
`weida_nats_dyn.h`; [nats-c.md](nats-c.md), [../c/nats.md](../c/nats.md), [nats-py.md](nats-py.md),
[nats-js.md](nats-js.md), [mqtt-jvm.md](mqtt-jvm.md), [weida-jvm.md](weida-jvm.md), [nats.md](nats.md).
