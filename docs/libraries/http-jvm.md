# HTTP for the JVM and Android (`crates/jvm/weida-http-jvm`, against the C ABI `libweida_http` and the Python package `weida_http`) — feature parity

## 1. What a row means

The package `weida-http-jvm` (`net.doodleshnookie:weida-http-jvm`, and
`net.doodleshnookie:weida-http-jvm-android` for Android) is one JNI library written in C against
`weida_http.h`, shared by the desktop JVM and Android, with a Java API on top in the package
`net.doodleshnookie.weida.http`: the HTTP/1.1, HTTP/2 and HTTP/3 client and server of
`crates/http/weida-http` for Java, over its C ABI `libweida_http` ([http-c.md](http-c.md),
[../c/http.md](../c/http.md)). It has two references, and every row is read against both:

- the **C ABI**: every function of `weida_http.h` is mapped here or has a row in §11 saying why
  not;
- the **Python package** `weida_http` ([http-py.md](http-py.md)), which is the API reference: its
  classes, methods and options are here in Java idiom (builders, `CompletableFuture`s and their
  blocking twins with a timeout, `AutoCloseable`, `Iterable`, camelCase), and every deliberate
  difference is a row of §8.

Where a shape could follow the JDK's own HTTP types (`java.net.http.HttpClient`, `HttpRequest`,
`HttpResponse` and `HttpHeaders`, `java.net.URI`, `com.sun.net.httpserver.HttpServer`,
`InputStream`), §6 says which precedent each choice follows or declines and why; Android API 24
has none of `java.net.http`, so no public signature names one of its types. The protocol-level
parity (versions, framing, transports, interop against hyper and h3) is [http.md](http.md) and is
not repeated. The JavaScript package ([http-js.md](http-js.md)) took the same decisions in its
idiom, and this document says where. Verdicts are **present** (with the test), **refused** (with
the reason) or **absent** (with the reason); there is no "partial".

The infrastructure the package shares with `weida-jvm` (handles, waits, the waiter thread, the
exception base, the loader, PEM) is `weida-jvm-core`, and the build, the JNI C helpers and the
test helpers are `crates/jvm/shared` (its `README.md`: the package contract, the loader rule, the
kind tables); [weida-jvm.md](weida-jvm.md) §2 to §6 describe them and hold here unless a row
below says otherwise. The reference package of the JVM wave is
[mqtt-jvm.md](mqtt-jvm.md), whose layout this document follows.

The tests are `crates/jvm/weida-http-jvm/src/test/java/net/doodleshnookie/weida/http/`: 84 unit
tests (`ErrorsTest`, `ValuesTest`, `OptionsTest`, `RequestsTest`, `ContextTest`, `LoadTest`:
values, errors, options, the refusals before a connection, contexts and handles; no socket is
opened and no file is read) and 68 tagged `io` (`ClientTest`, `CancelTest`, `PeerTest`,
`TlsTest`: the package's own client against its own server on loopback over HTTP/1.1, HTTP/2 over
TLS and HTTP/3 over QUIC, scripted peers, TLS with certificates from the `openssl` command line).
`test.sh` runs them against the package's jar with the JUnit Platform Console Standalone 6.1.3 and
`-Xcheck:jni`. No test has a time limit (`AGENTS.md`): a blocking call takes the shared
`Waits.WAIT` (an hour), futures are awaited with `Waits.within`, which reports instead of
failing, and the shared `StillWaiting` extension reports a test running past ten seconds; no test
asserts a wall-clock bound. `smoke/Smoke.java` runs from a fresh directory holding only the two
jars (§10).

### 1.1 How the package is built

The JNI library is `src/main/c/weida_http_jni.c` (one native method per `weida_http.h` function
the package uses, or per value the package builds, §2 to §5) and `src/main/c/glue.h` (what the
shared C side needs of `libweida_http`), compiled with `crates/jvm/shared/src` (the loader, the
handle kinds, the strings, the byte arrays held for one call, the exceptions) against the loader
stub `weida_http_dyn.h`: it links no weida library and opens `libweida_full` of
weida-native-full when that is on the class path at this version, else the `libweida_http` the jar
carries. `src/main/kinds.txt` lists the 27 handle kinds whose `_drop` and `_fd` the shared tools
generate the table of. Every call passes `timeout_ms = 0`; a wait that would block returns `AGAIN`
as a value, and `weida-jvm-core`'s waiter thread watches the handle's descriptor (§4). What a call
hands out and the package only reads (a chunk, a received field list, a parsed URL, a bound
address) is copied into Java values in the same native call and dropped: strings, byte arrays and
name/value pairs, so the glue makes no object of the package's but its exception and its
`glue_init` caches no other class. A value the package builds (fields, limits, the TLS terms, the
options) is built by one native call from all of its fields, used by the call that needs it, and
dropped. Every out-parameter is read in a statement after the call that writes it, never in that
call's argument list.

| File | What it holds |
| --- | --- |
| `Http.java` | the functions and the constants (§5, §7) |
| `HttpException.java` | the one exception class (§7) |
| `Context.java`, `Client.java`, `OpenRequest.java`, `Response.java`, `Body.java`, `Server.java`, `Exchange.java`, `BodyWriter.java` | the handle classes |
| `Fields.java`, `Url.java`, `Address.java`, `Limits.java`, `ClientTls.java`, `ServerTls.java`, `ClientOptions.java`, `ServerOptions.java` | the values a caller builds, the last five with their `Builder` |
| `Method.java`, `Status.java`, `Version.java`, `Protocol.java`, `ClientAuth.java` | the constants and their checks |
| `Native.java`, `Values.java`, `HttpHandle.java` | the native methods and what the package needs inside |

## 2. The client

| C ABI | Java (`net.doodleshnookie.weida.http`) | Python | Verdict |
| --- | --- | --- | --- |
| `weida_http_client_new` | `new Client()`, `new Client(options)`, `new Client(options, context)`: a `ClientOptions` or `null` (the defaults); without a `Context` the client runs on a reactor of its own (§5) | `Client(options=None, *, context=None)` | present; `RequestsTest.aClientTakesOptionsOrNull`, `ContextTest.aClientAndAServerCanShareOneContext`, every test of `ClientTest` |
| `weida_http_client_request` and its op | `requestAsync(method, url[, headers, body]) -> Response`, `request(..., timeout, unit)`: `method` a token string, `url` a `String` or a `Url`, `headers` `Fields` or `null`, `body` a `byte[]` or `null`, both read before the call returns | `await client.request(method, url, headers=None, body=None)` | present; `ClientTest.aPlainRequestReadsBackItsHeadFieldsAndBody`, `.aMegabytePostedIsEchoedAndARequestFieldComesBack`, `RequestsTest` (every refusal before a connection) |
| `weida_http_client_open` and its op, `weida_http_open_request` | `openAsync(method, url[, headers]) -> OpenRequest`, `open(..., timeout, unit)`; `OpenRequest.writeAsync(data)`, `finishAsync([trailers]) -> Response` and their twins | `await client.open(...)`, `write`, `finish(trailers=None)` | present; `ClientTest.aStreamedUploadCarriesItsTrailersToTheServer`, `.aStreamedUploadWithoutTrailers`, `RequestsTest.aRefusedOpenIsRefusedAsARequestIs` |
| `weida_http_open_request_write`, `_finish`, `_finish_with_trailers` and their ops | a write completes once the part reached the connection (the backpressure); `finish` without trailers calls `_finish`, with them `_finish_with_trailers` | the same | present; same tests, `TlsTest` (an upload with trailers over each protocol) |
| `weida_http_response`: `_status`, `_version`, `_fields`, `_take_body` | `Response`: `status()` (an `int`), `version()` (a `Version`), `headers()` (`Fields`), copied out when the response arrived; `body()` (a `Body`, taken on first use), `contentLength()`, `trailers()`, `readAsync(max)`, `readAllAsync()`, `Iterable<byte[]>` | `Response.status`, `.version`, `.headers`, `.body`, `content_length`, `trailers`, `read`, `async for` | present; `ClientTest.aPlainRequestReadsBackItsHeadFieldsAndBody`, `.aStatusAndAMethodAreWhatThePeerWrote` |
| `weida_http_body_reader_chunk` (try) | `Body.recvAsync() -> byte[]` (`null` once the body ended), `recv(timeout, unit)`, `Iterable<byte[]>` (a blocking iterator over `recv`) | `async for chunk in body`; sync `Body.recv(timeout=)` | present; `ClientTest.aBodyIsAStreamOfChunksEndingWithTrailers`, `CancelTest.aCancelledReceiveOfAChunkLosesNothing`, `.aReceiveCancelledAsTheChunkArrivesGivesItBack`, `.aReceiveThatTimesOutLeavesTheBodyAlone` |
| `weida_http_body_reader_collect` and its op | `Body.readAsync(int max)`: kind `"TooLarge"` with `max()` the cap the caller named, from a declared length before anything is read; `readAllAsync()` asks for no cap of the caller's by name, under the largest Java array (§8) | `await response.read(max)`, `read(None)` | present; `ClientTest.aBodyPastTheCapIsRefusedWithTheCapRecorded`, `.aDeclaredLengthPastTheCapIsRefusedBeforeAnythingIsRead`, `.noCapIsAskedForByName`, `.aReadAfterSomeChunksCollectsTheRestAndLosesNoByte`, `.aCapCountsTheChunksAlreadyTaken` |
| `weida_http_body_reader_content_length`, `_trailers` | `Body.contentLength()` (`OptionalLong`, empty where none was declared), `Body.trailers()` (`null` until the body ended, empty `Fields` where a chunked body ended with none) | `content_length`, `trailers` | present; `ClientTest.aBodyIsAStreamOfChunksEndingWithTrailers`, `PeerTest.aChunkedBodyWithTrailers`, `.aChunkedBodyArrivesAsTheChunksThePeerFramed` |
| — | `Body.inputStream()`: the body as an `InputStream`, each read waiting for the next chunk with no timeout; a failure is an `IOException` whose cause is the `HttpException`; closing it closes the body | — | present, an addition (§6); `ClientTest.aBodyIsAnInputStreamToo`, `.aBodyFailureThroughTheStreamIsAnIoException` |

## 3. The server

The Rust server is **pull-style**: `Server::accept` yields an exchange, and there is no router, no
handler registry and no middleware ([http.md](http.md) §7). That is the shape here too (§6).

| C ABI | Java | Python | Verdict |
| --- | --- | --- | --- |
| `weida_http_server_new` | `new Server()`, `new Server(options)`, `new Server(options, context)` | `Server(options=None, *, context=None)` | present; `ContextTest.aClientAndAServerCanShareOneContext`, `.aServerNobodyBoundShutsDownAtOnce` |
| `weida_http_server_bind_tcp`, `_bind_tls`, `_bind_quic` and their ops, `weida_http_text` | `bindTcpAsync(address)`, `bindTlsAsync(address, tls)`, `bindQuicAsync(address, tls)` and their twins, `-> Address`: `address` is `"ip:port"` text or an `Address`, port 0 picks one; `tls` a `ServerTls`, built by the bind | `bind_tcp(address)`, `bind_tls`, `bind_quic` `-> Address(host, port)` | present; `ClientTest.anExchangeIsAnsweredOnce` (an `Address`), `TlsTest` (TLS and QUIC), `RequestsTest.anAddressThatIsNotIpAndPort` (kind `"InvalidArgument"`), `.anAddressIsTextOrAnAddress`, `.tlsTermsAreRequiredForTlsAndQuic` |
| `weida_http_server_accept` (try), `weida_http_server_fd` | `acceptAsync() -> Exchange`, `accept(timeout, unit)`; `Iterable<Exchange>`, whose blocking iterator ends once the shutdown began; an accept after it is kind `"ConnectionClosed"` | `await server.accept()`, `async for exchange in server` | present; `ClientTest.shuttingTheServerDownEndsTheIterationAndRefusesAccept`, `CancelTest.aCancelledAcceptLosesNothing`, `.anAcceptCancelledAsTheExchangeArrivesGivesItBack`, `.anAcceptThatTimesOutLosesNothing`, `.aServerShutDownUnderAWaitingAcceptEndsTheIteration`, `RequestsTest.aCancelledAcceptLosesNothing` |
| `weida_http_server_close` and its op | `shutdownAsync()`, `shutdown(timeout, unit)`: stops accepting, lets the exchanges in flight finish within `closeTimeout`, then drops the rest; `close()` is `AutoCloseable`'s and releases the handle (§8) | `await server.close()`; `drop()` | present; every test that runs the application (`Apps.App.stop`) |
| `weida_http_exchange`: `_method`, `_scheme`, `_authority`, `_path`, `_version`, `_peer`, `_fields` | `Exchange`: `method()`, `scheme()` (`"http"`, `"https"`), `authority()`, `path()` (path and query), `version()`, `peer()` (`ip:port` text), `headers()` (no pseudo-fields, no `host`), copied out when the exchange arrived | the same attributes | present; `ClientTest.anExchangeIsAnsweredOnce`, `PeerTest.theRequestHeadIsWhatTheClientWrote` |
| `weida_http_exchange_take_body` | `exchange.body()`, iteration, `readAsync(max)`, `readAllAsync()`, `trailers()`: the same `Body` as a response's | the same | present; `ClientTest.aStreamedUploadCarriesItsTrailersToTheServer` (the application reads by chunks and answers the trailer) |
| `weida_http_exchange_take_responder`, `weida_http_responder_respond_bytes` and its op | `respondAsync(status[, headers, body])`, `respond(..., timeout, unit)`: `content-length` set from `body`; the responder is taken, used and dropped in the one native call (the op holds what it answers with), and a second answer is kind `"Closed"` | `await exchange.respond(status, headers=None, body=None)` | present; every route of `Apps`, `ClientTest.anExchangeIsAnsweredOnce` |
| `weida_http_responder_respond` and its op, `weida_http_body_writer` | `respondStreamAsync(status[, headers]) -> BodyWriter`; `writer.writeAsync(data)`, `finishAsync([trailers])` and their twins | `respond_stream`, `BodyWriter.write`, `finish(trailers=None)` | present; `ClientTest.aBodyIsAStreamOfChunksEndingWithTrailers`, `CancelTest.aHundredReceivesWaitingLeaveRoomForTheNextAccept` |
| an exchange dropped unanswered answers 500 | `exchange.close()`, or the garbage collector | `exchange.drop()` | present; `ClientTest.anExchangeNobodyAnswersIsAnswered500` |
| a status the library refuses | `respond(1000)` fails with kind `"ProtocolError"` and spends the exchange (the client sees 500); a status outside 0 to 65535 is an `IllegalArgumentException` before anything is taken | the same | present; `ClientTest.aStatusTheLibraryRefusesFailsTheRespondAndSpendsTheExchange`, `.anExchangeIsAnsweredOnce` |

## 4. Waiting: the two surfaces

| Behaviour | Verdict |
| --- | --- |
| Every waiting operation exists twice: `xAsync(..)` returns a `CompletableFuture`, `x(.., timeout, unit)` blocks for it; a passed timeout drops the operation and throws kind `"Timeout"` (`Code.AGAIN`), an interrupt drops it and rethrows `InterruptedException`. Python's two surfaces, `weida_http` (asyncio) and `weida_http.sync`, are these two | present; `ContextTest.everyMethodThatWaitsHasAFutureAndABlockingTwin` (reflection over every public method of the seven handle classes that wait), the blocking and the future forms side by side in `ClientTest` and `CancelTest` |
| No Java thread blocks inside C: every native call passes `timeout_ms = 0`, and the glue returns `AGAIN` as a value instead of throwing it; the daemon thread `weida-http-waiter` polls the descriptors of every pending wait of this package with `weida_http_poll`, and a result completes the future through `ForkJoinPool.commonPool()`, so no caller's stage runs on the waiter | present by construction ([weida-jvm.md](weida-jvm.md) §4, `weida-jvm-core`); every `io` test past its first `AGAIN` |
| Cancelling a future (or a timeout passing) drops the operation: a request is abandoned and the client serves on; a read or a write of a body leaves that body unusable, as in Python's cancelled task | present; `CancelTest.aCancelledRequestLeavesTheClientUsable`, `.aTimeoutOfTheCallerIsACancelAndTheClientServesOn` |
| A receive that is cancelled or times out loses nothing: `weida_http_body_reader_chunk` and `weida_http_server_accept` are tries, a try that gives up leaves the take in flight in the library, and a chunk or an exchange the waiter thread took in the instant the caller gave up goes back to the `Body` or `Server` (`Wait.Attempt.unclaimed` of `weida-jvm-core`) and is the next receive's, Python's kept-item buffer; a `readAsync` after it collects the kept chunks first and counts them against its cap | present; `CancelTest.aCancelledReceiveOfAChunkLosesNothing`, `.aReceiveCancelledAsTheChunkArrivesGivesItBack`, `.aReceiveThatTimesOutLeavesTheBodyAlone`, `.aCancelledAcceptLosesNothing`, `.anAcceptCancelledAsTheExchangeArrivesGivesItBack`, `.anAcceptThatTimesOutLosesNothing` |
| A timeout of 0 tries once and does not wait; a negative one is a timeout of 0, as `Future.get`'s | present; `RequestsTest.anAcceptWithNoTimeToWaitTimesOutAndLosesNothing` |
| Many waits at once on one waiter thread: two hundred requests in flight, a hundred bodies each waiting for a chunk while a second server accepts | present; `CancelTest.twoHundredRequestsInFlightAllFinish`, `.aHundredReceivesWaitingLeaveRoomForTheNextAccept` |
| One client serves several threads at once | present; `ClientTest.aClientServesFromSeveralThreads`, `.fiftyRequestsInFlightAtOnceAreEachAnswered` |
| Closing a handle ends its pending waits with kind `"Closed"`, also a thread blocked in a blocking twin | present; `CancelTest.aHandleClosedWhileAWaitIsPendingEndsTheWaitWithClosed`, `.aBlockedThreadIsReleasedByAClose` |
| Leaving an iteration of a `Body` or a `Server` early leaves it usable (as Python's `async for ... break`) | present by construction: the iterators only call `recvAsync` and `acceptAsync` |
| An idle JVM exits: the waiter and cleaner threads are daemons | present; `smoke/Smoke.java` exits on its own |

## 5. Values and options

| C ABI | Java | Python | Verdict |
| --- | --- | --- | --- |
| `weida_http_fields` (`_new`, `_append`, `_append_sensitive`) | `Fields`: `new Fields()`, `new Fields(map)`, `new Fields(other)`, `Fields.of(name, value, ...)`; `add(name, value)`, `addSensitive`, `set`, `remove -> boolean`, `get(name[, fallback])`, `getAll`, `contains`, `size`, `isEmpty`, `raw()` (name and octets), `copy()`, `equals`/`hashCode`, `Iterable` of name/value entries, `toString()` (a sensitive value `<redacted>`). Names lowercased, repeats and order kept; a value is a `String` (ISO-8859-1; a character past U+00FF is an `IllegalArgumentException`) or a `byte[]` (copied); the library judges each field where it is written (kind `"EncodeError"`) on a scratch list, and a request builds the C list for the one call | `Fields` with `add`, `set`, `remove`, `get`, `get_all`, `raw`, `copy`, `__contains__`, `__len__`, `__iter__`, `__getitem__`, `__eq__`, `__repr__` | present; `ValuesTest` (twelve `Fields` tests), `PeerTest.repeatedFieldsArriveInOrder`, `.aRequestIsSentAsTheWireExpectsIt` |
| `weida_http_field_list` (`_len`, `_name_at`, `_value_at`) | the `headers()` of a `Response` or an `Exchange` and every `trailers()`: `Fields` copied out of the list, which is dropped | `Fields` | present; `ClientTest`, `PeerTest` |
| `weida_http_url_parse` and its getters | `new Url(text)` / `Url.parse(text)`, immutable: `scheme()`, `host()`, `port()`, `pathAndQuery()`, `authority()`, `toString()`, `equals`/`hashCode`; kind `"InvalidUrl"` naming the rule | `Url(text)`, `Url.parse` | present; `ValuesTest` (five `Url` tests), `ErrorsTest.aUrlTheLibraryRefusesNamesTheRule` |
| `weida_http_status_is_informational`, `_success`, `_redirection`, `WEIDA_HTTP_STATUS_*` | `Status`: the six constants (`int`s), `Status.check(code)` (kind `"ProtocolError"` outside 100 to 999, as `Status::new`), `isInformational`, `isSuccess`, `isRedirection` | `Status(int)` with properties | present; `ValuesTest.theSixStatusesAreTheLibrarys`, `.aStatusIsClassifiedByItsHundreds`, `.aStatusOutsideThreeDigitsIsRefused` |
| — (methods are strings to the ABI) | `Method`: the nine constants (`String`s) and `Method.check(token)` (kind `"EncodeError"`, as the library refuses one) | `Method(str)` | present; `ValuesTest.theNineMethodsAreStrings`, `.anyTokenIsAMethod`, `.aNonTokenIsRefusedAsTheLibraryRefusesIt` |
| `WEIDA_HTTP_VERSION_*`, `_PROTOCOL_*`, `_SCHEME_*`, `_CLIENT_AUTH_*` | `Version` (`HTTP_1_1`, `HTTP_2`, `HTTP_3`, whose `text()` and `toString()` are `"HTTP/1.1"`, `"HTTP/2"`, `"HTTP/3"`), `Protocol` (`AUTO`, `HTTP1`, `HTTP2`, `HTTP3`), `ClientAuth` (`NONE`, `OPTIONAL`, `REQUIRED`), enums; schemes as `"http"`/`"https"` | `Version` (a `str` enum), `Protocol` and `ClientAuth` (`IntEnum`s), schemes as `str` | present; `ValuesTest.aVersionIsSpelledAsThePythonPackageSpellsIt`, `.theProtocolsAndClientAuthenticationsAreTheLibrarys` |
| — (a bind's wait yields the port and the address text) | `Address` (`new Address(host, port)`, `Address.parse(text)`, immutable, `toString()` the `ip:port` text a bind takes) | `Address(host, port)`, a `NamedTuple` | present; `ValuesTest.aBoundAddressIsHostAndPort`, `ClientTest.anExchangeIsAnsweredOnce` |
| `weida_http_limits` (4 setters), `WEIDA_HTTP_DEFAULT_MAX_*` | `Limits.builder().maxHeadBytes(..).maxFields(..).maxChunkLine(..).maxFrameSize(..).build()`, immutable, each read back as an `OptionalLong`, empty for the library's default; `Http.DEFAULT_MAX_HEAD_BYTES`, `_FIELDS`, `_CHUNK_LINE`, `_FRAME_SIZE` | `Limits(...)`, `DEFAULT_MAX_*` | present; `OptionsTest.theDefaultIsEmptyForEveryBound`, `.aBoundIsACount`, `.theLimitsAreValidatedWithTheOptions`, `ValuesTest.theDefaultLimitsAreTheRustLibrarys`, `PeerTest.aHeadPastTheLimitIsRefused`, `.aRequestHeadPastTheLimitNeverReachesTheApplication` |
| `weida_http_tls_client` (`_new`, `_add_anchors_pem`, `_add_anchors_path`, `_set_identity_pem`, `_set_verify`) | `ClientTls.builder()` with `ca(byte[] pem)`, `ca(X509Certificate...)`, `caFile(path)` (any number, in order; a file is read when the options are built), `identity(byte[] chainPem, byte[] keyPem)` or `identity(X509Certificate[] chain, PrivateKey key)` (PEM-encoded by `weida-jvm-core`'s `Pem`), `verify`; no server name (the name checked is the URL's host) | `ClientTls(ca, *, identity=(chain, key), verify=True)` | present; `OptionsTest.clientTermsKeepTheirAnchorsInOrder`, `.anchorsThatAreNotPemAreRefusedWhenTheOptionsAreBuilt`, `.verifyingWithNoAnchorIsRefusedWhereTheOptionsAreBuilt`, `.noVerificationNeedsNoAnchor`, `.termsHaveNoServerName`, `TlsTest` (all) |
| `weida_http_tls_server` (`_new`, `_set_identity_pem`, `_add_client_anchors_pem`, `_set_client_auth`) | `ServerTls.builder(chainPem, keyPem)` or `builder(X509Certificate[] chain, PrivateKey key)`, with `clientCa(byte[] pem)`, `clientCa(X509Certificate...)`, `clientCaFile(path)` (read where it is given, since the ABI takes PEM), `clientAuth(ClientAuth)` | `ServerTls((chain, key), *, client_ca=, client_auth=)` | present; `OptionsTest.serverTermsCheckTheirParts`, `TlsTest.aClientCertificateIsRequiredWhenTheServerRequiresOne`, `.anIdentityIsPemOrTheJdksCertificatesAndKey`, `.aServerNeedsAnIdentityItCanUse` |
| `weida_http_client_options` (9 setters, `_validate`) | `ClientOptions.builder()` with `tls`, `protocol`, `connectTimeout(duration, unit)`, `idleTimeout(duration, unit)`, `maxIdlePerOrigin`, `maxResolvedAddresses`, `streamWindow`, `connectionWindow`, `limits`; `build()` builds and validates the C options, so kind `"Configuration"` (or `"Tls"`) is thrown at the line that built them, naming the option; every option read back by a getter | `ClientOptions(...)` | present; `OptionsTest` (eight client tests) |
| `weida_http_server_options` (9 setters, `_validate`) | `ServerOptions.builder()` with `maxConnections`, `acceptQueue`, `maxConcurrentStreams`, `headerTimeout`, `idleTimeout`, `closeTimeout`, `streamWindow`, `connectionWindow`, `limits`, the same way | `ServerOptions(...)` | present; `OptionsTest.everyServerSettingIsKeptAsWritten`, `.theLibraryRefusesServerOptionsThatCannotWorkNamingTheOption` |
| `weida_http_context_owned` | `new Context()` (one worker thread per core), `new Context(n)`, `Context.owned(n)`, `Context.sharing(other)` (the same C context: closing either closes it), `Context.current()` (always throws kind `"Runtime"`); `close()` | `Context` | present; `ContextTest.aContextOwnsAReactorAndSharesIt`, `.theWorkerThreadsAreAtLeastOne`, `.theAmbientReactorIsAbsent` |
| `weida_http_version`, `weida_http_strerror` | `Http.version()`, `Http.libraryPath()`, `Http.strerror(code)` | `version()`, `library_path()` | present; `LoadTest`, `ErrorsTest.everyStatusCodeIsAnHttpExceptionCarryingItsR9NameAndDescription`, `smoke/Smoke.java` |
| the constants (R7) | `Http.CONSTANTS` (every `WEIDA_HTTP_*` of the header by name, an unmodifiable map) and `Http.constant(name)` | the constants of `lib` | present; `ContextTest.theConstantsAreTheHeaders` |
| the `_fd` functions, `weida_http_poll` | not exposed: the waiter thread polls the descriptors (§4) | `fileno()` on each handle | refused: the JVM has no API that watches a raw descriptor; NIO selectors take channels only |
| the ops (`*_op`) | not exposed: a method starts its op, waits, and closes it when the wait ends | `Op`, internal | refused: an op is the C caller's way to wait |

Every handle class (`Context`, `Client`, `Server`, `Response`, `Exchange`, `Body`, `OpenRequest`,
`BodyWriter`) is `AutoCloseable`: `close()` releases the handle now, a second `close()` does
nothing, and a closed object throws kind `"Closed"` (`WEIDA_HTTP_ECLOSED`) without calling C; its
pending futures complete exceptionally with it. A call takes a lease on the handle for its
duration, so a `close()` racing it defers the C drop until the call has returned, and a handle
never closed is dropped once the garbage collector finds it unreachable (`weida-jvm-core`,
[weida-jvm.md](weida-jvm.md) §2). Closing a `Response` or an `Exchange` closes the `Body` taken
from it (§8). Present; `ContextTest.aClosedHandleRefusesWithClosedAndClosingTwiceIsFine`,
`.aHandleIsAutoCloseable`, `.theHandleClassesHaveNoPublicConstructor`,
`ErrorsTest.aClosedObjectIsClosed`, `ClientTest.aBodyIsAnInputStreamToo`.

## 6. Which JDK precedent each shape follows

| Shape | Follows | Declines | Why |
| --- | --- | --- | --- |
| the client | the Python and Rust `Client`: `requestAsync(method, url, headers, body) -> Response` and `openAsync` for a body the caller writes | `java.net.http.HttpClient.send(HttpRequest, BodyHandler)` with an `HttpRequest` built per request | the Python package is the API reference; an `HttpRequest` builder and a `BodyPublisher` would be a second way to say the four arguments, and `java.net.http` is not in Android API 24, so a signature naming its types would not compile for the AAR |
| the async form | `java.net.http.HttpClient.sendAsync`: a `CompletableFuture`, whose `cancel` abandons the request | — | the same idiom, which `weida-jvm` and `weida-mqtt-jvm` use too |
| a method | a `String`, as `HttpRequest.Builder.method(String, ...)` takes it; `Method` holds the nine constants and `check` | Python's `Method`, a `str` subclass | `String` is final |
| a status | an `int`, as `HttpResponse.statusCode()` and `HttpURLConnection.HTTP_OK` | Python's `Status`, an `int` subclass | `int` cannot be subclassed; the classifications are `Status.isSuccess(code)` and its siblings |
| `Version` | `HttpClient.Version`'s names (`HTTP_1_1`, `HTTP_2`), plus `HTTP_3`; `text()` is Python's spelling | — | the JDK names its enum constants so; Python's `"HTTP/2"` spelling is the one the application's `x-version` field and a log show |
| `Fields` | the Rust and Python `Fields`: ordered, a repeated name kept as many fields, `get` the first value, `getAll` | `java.net.http.HttpHeaders` (`firstValue`, `allValues`) and `com.sun.net.httpserver.Headers` | both are maps of a name to its values, which cannot keep what a peer sent in the order it sent it and have no sensitive flag for a credential the header compression must not index |
| `Response` and `Body` | Python's: status, version, headers, a body taken once, `readAsync(max)` with a cap, iteration over chunks, `trailers()`, `contentLength()` | `BodyHandlers.ofString()`, `ofByteArray()` | every one of the JDK's handlers reads unbounded, which is what a cap exists to prevent; `readAll` is the explicit no-cap read |
| `Body.inputStream()` | `BodyHandlers.ofInputStream()`: blocking reads, an `IOException` for a failure, close discards the rest | — | what a Java program hands to a parser; it is a view of the `Body`, which keeps the cap, the trailers and the declared length |
| writing a body | `OpenRequest.writeAsync(byte[])` and `BodyWriter.writeAsync(byte[])`, each completing once the part reached the connection | an `OutputStream` (`HttpURLConnection.getOutputStream()`, `HttpExchange.getResponseBody()`), `BodyPublisher` | a stream's `write` has no future and no timeout, and its `close` cannot say "with these trailers"; each write here is the backpressure the caller waits on |
| the URL argument | a `String` or a `Url` | `java.net.URI` as `HttpRequest.newBuilder(URI)` takes it | `URI` accepts userinfo, any scheme and a relative reference, all of which this client refuses; `Url` is the library's reading, the one the request uses, and a `URI` is one `toString()` away |
| the server | Python's pull: `for (Exchange e : server)` or `acceptAsync()` | `com.sun.net.httpserver.HttpServer.createContext(path, handler)` | the JDK's server pushes a request into a handler per path; the Rust server is pull-style ([http.md](http.md) §7), and a handler is one loop away. `com.sun.net.httpserver` is not in Android either |
| bind addresses | `"ip:port"` text or an `Address` | `InetSocketAddress` as `HttpServer.create(InetSocketAddress, backlog)` takes it | the library takes IP text and resolves no name; an `InetSocketAddress` may hold an unresolved name |
| shutting down | `shutdown(timeout, unit)`, as `ExecutorService.shutdown` and `weida-jvm`'s `Runtime.shutdown` | `HttpServer.stop(delay)` | `close()` is `AutoCloseable`'s; the graceful end is a waiting operation with its future and twin |
| durations | `(duration, TimeUnit)` in, whole milliseconds out (`...Millis()`) | `java.time.Duration` | API 24 has no `java.time`; `weida-jvm` and `weida-mqtt-jvm` take the same |
| release | `AutoCloseable`, try-with-resources | Python's `async with` | the Java idiom |

## 7. Errors

One class, `HttpException`, extending `weida-jvm-core`'s `NativeException` (a `RuntimeException`
with `errno()`), the base every weida package's exception shares, so one `catch` handles weida and
the protocol packages alike. It carries:

- `code()`: the enum `HttpException.Code`, one constant per R9 code (`IO` to `INVALID_URL`, then
  the ABI's `AGAIN`, `INTR`, `INVAL`, `CLOSED`, `PANIC`), each with `errno()` and `constantName()`
  (`"WEIDA_HTTP_ETOO_LARGE"`); `null` for a code this package does not know;
- `errno()`: the positive status code;
- `kind()`: what failed, **the name of the Python package's exception class for it**;
  `"HttpError"` for an unknown code;
- `condition()`: the step of a `"Timeout"` or the feature of an `"Unsupported"` (Python's
  `condition`);
- `osCode()`: the raw OS error of an `"Io"` failure (Python's `os_errno`);
- `reasonCode()`: the stream reset code of a `"Reset"` (Python's `reason_code`);
- `max()`: the cap of a `"TooLarge"` (Python's `max`); `readAsync(max)` sets it to the cap the
  caller named;
- `getMessage()`: the library's text (Python's `cause`).

The JNI glue fills them from the thread-local record of the call that failed, read in the same
native call before any Java runs; each field is kept only on the kind that carries it, as Python's
`_errors.build`. The ABI's own codes record nothing, so their record is not read: it would show an
earlier failure of the thread.

| Library code | `kind()` |
| --- | --- |
| `WEIDA_HTTP_EIO` | `"Io"` |
| `ERUNTIME` | `"Runtime"` |
| `EDECODE` | `"DecodeError"` |
| `EENCODE` | `"EncodeError"` |
| `ETLS` | `"Tls"` |
| `ETIMEOUT` | `"Timeout"` |
| `EPROTOCOL` | `"ProtocolError"` |
| `ERESET` | `"Reset"` |
| `EGOING_AWAY` | `"GoingAway"` |
| `ECONNECTION_CLOSED` | `"ConnectionClosed"` |
| `ETOO_LARGE` | `"TooLarge"` |
| `EUNSUPPORTED` | `"Unsupported"` |
| `ECONFIGURATION` | `"Configuration"` |
| `EINVALID_URL` | `"InvalidUrl"` |
| the ABI's codes | `EAGAIN` `"Timeout"` (the caller's own wait giving up), `EINTR` `"Interrupted"`, `EINVAL` `"InvalidArgument"`, `ECLOSED` `"Closed"`, `EPANIC` `"Panic"` |

So Python's 18 classes below `HttpError`, every name. Present;
`ErrorsTest.theFamilyIsThe14VariantsAndTheAbiCodes`,
`.everyCodeOfTheHeaderHasAKind` (the check Python makes at import),
`.everyKindCarriesItsNameAndNothingItDoesNotHave`, `.aCodeIsItsKind`,
`.aCodeTheHeaderDoesNotHaveIsTheBaseAndSaysSo`, `.anIoFailureKeepsTheOsErrorAndOnlyAnIoFailure`,
`.aResetKeepsTheCodeAndATooLargeTheCap`, `.theConditionIsKept`, `.anAbiCodeReadsNoRecord`;
`RequestsTest.connectIsAMethodAndIsRefusedNamingTheFeature`;
`ClientTest.aConnectToAPortNobodyListensOnFailsWithTheTransport`.

Strings cross as UTF-8, converted by the shared glue rather than through JNI's modified UTF-8: a
Java string holding a NUL character is refused with an `IllegalArgumentException` naming the
argument before C sees it, because a C string cannot carry one. Present;
`ErrorsTest.aStringWithANulCharacterIsRefusedNotTruncated`,
`RequestsTest.aNulCharacterIsRefusedBeforeAnythingStarts`.

## 8. Deliberate differences from the Python package

| Python | Java | Why |
| --- | --- | --- |
| two modules: `weida_http` (asyncio) and `weida_http.sync` (blocking, `timeout=` on every call that waits) | one class per handle, each waiting method as `xAsync(..)` and as its blocking twin with `(timeout, unit)` (§4) | Java has both idioms in one API, as `weida-jvm` and `weida-mqtt-jvm` do; the sync surface's tests (`test_sync.py`) are the blocking tests of `ClientTest` and `CancelTest`, and `ContextTest.everyMethodThatWaitsHasAFutureAndABlockingTwin` holds every twin to the same shape. `test_surfaces.py`'s checks that `sync` is a submodule, that its methods are not coroutines and that no event loop runs have no counterpart |
| `Server.close()` (graceful) and `drop()` (release) | `shutdownAsync()` / `shutdown(timeout, unit)` and `close()` | `close()` is `AutoCloseable`'s, which releases; the graceful end is a waiting operation (§6) |
| `read(max)` with `read(None)` for no cap; `read()` a `TypeError` | `readAsync(int max)` and `readAllAsync()`; a negative cap is an `IllegalArgumentException` | the result is a `byte[]`, so no cap means the largest Java array (`Body.MAX_ARRAY`), past which `readAll` fails with kind `"TooLarge"` rather than run out of memory; `InputStream.readAllBytes()` names the no-cap read the same way. A missing argument does not compile in Java, so `test_no_cap_is_asked_for_by_name`'s `read()` half has no counterpart |
| `headers=` a `Fields`, a mapping or a list of pairs | a `Fields` or `null`; a map or pairs become `Fields` through `new Fields(map)` or `Fields.of(...)` | one parameter type; overloads for each shape would double every request method |
| `Status` an `int` subclass, `Method` a `str` subclass, `Version` a `str` enum, `Protocol` and `ClientAuth` `IntEnum`s | `int`, `String`, and the enums `Version`, `Protocol`, `ClientAuth` | §6 |
| `Address`, a `NamedTuple`; a bind takes `(host, port)` | `Address`, immutable, with `parse` and `toString`; a bind takes it or `"ip:port"` text | the Java spelling of the same pair |
| `ClientTls(ca, identity=(chain, key))`, `ServerTls((chain, key), client_ca=)` | `ClientTls.builder().ca(..).identity(chain, key)`, `ServerTls.builder(chain, key).clientCa(..)`, also taking `X509Certificate`s and a `PrivateKey` | `weida-mqtt-jvm`'s `Tls` shapes, one convention for every weida package |
| durations in seconds (floats), rounded to milliseconds | `(duration, TimeUnit)` in, converted to whole milliseconds of the unit (`TimeUnit.toMillis`, truncating); `...Millis()` out, `OptionalLong` where Python returns `None` | Java's convention for durations; a sub-millisecond rest is below what the C ABI takes |
| 18 exception classes, four of them also `ValueError` | one `HttpException` with `kind()` (§7); the checks the package makes itself throw `NullPointerException` (a missing value) or `IllegalArgumentException` (one the C type or the protocol cannot hold), Python's `TypeError` and `ValueError` | as `weida-jvm`, `weida-mqtt-jvm` and the JavaScript package; `test_a_refusal_of_a_value_is_a_value_error_too` and `test_a_failure_of_the_exchange_is_not` have no counterpart |
| `HttpError.errno` is the class name, `cause` the text | `kind()` is the class name, `errno()` the number (the shared base's), `getMessage()` the text | the shared base's fields |
| dropping a `Response` or an `Exchange` releases that handle only | closing a `Response` or an `Exchange` also closes the `Body` taken from it | `AutoCloseable`'s contract is that closing an object releases what it holds, so try-with-resources over a response leaves nothing open; a `Body` whose `Response` was only dropped by the garbage collector stays usable |
| `Fields.__getitem__` (KeyError), `__eq__` with `__hash__ = None` | `get` returns `null`; `equals` with a `hashCode` over the content | Java has no operator overloading, and its `equals` contract needs a `hashCode`; a `Fields` is mutable, as an `ArrayList` is |
| a `bytes` body is kept, other bytes-likes are copied | a `byte[]` body, a part and a field value of bytes are read when the call returns (the library copies a body or a part, `Fields` copies a value), so the caller may reuse the array | Java has no immutable byte array |
| `__repr__` of every class; an exception and a `Status` survive `pickle` | `toString()` of every class (a value names its fields, a sensitive field value is `<redacted>`); `HttpException` is `Serializable` as every `Throwable` is, but no test holds a round trip | Java serialization of exceptions is no API a caller of this package needs; `test_an_exception_survives_pickling` and `test_values_survive_pickling` are not ported |
| the Proactor fallback (`test_cancel.py`'s second loop kind) | — | it serves an asyncio loop that cannot watch a descriptor (Windows); here the waiter thread watches every descriptor with the library's own `weida_http_poll`, one path |
| the GIL released while a sync call blocks | — | no counterpart: a blocked Java thread waits on a future, never inside C |
| `fileno()` on a handle (`test_a_handle_with_no_descriptor_says_so`, `test_a_server_has_a_readiness_descriptor`) | — | refused (§5) |
| `timeout=None` waits for ever; a negative `timeout` is a `ValueError` (`test_a_timeout_is_checked_before_anything_starts`, the last lines of `test_an_accept_with_no_time_to_wait_times_out_and_loses_nothing`) | no timeout without a value: `Long.MAX_VALUE` of any unit waits for ever; a negative timeout waits not at all, as `Future.get(timeout, unit)` and every blocking method of `java.util.concurrent` treat one | the `java.util.concurrent` convention, which the blocking twins pass on unchanged, as `weida-jvm` and `weida-mqtt-jvm` do |
| a `TypeError` for an argument of the wrong type (`test_a_wrong_kind_is_a_type_error`, the `Method`, `Status` and `Url` `test_a_non_..._is_a_type_error`, `test_a_str_body_is_refused_because_the_encoding_is_the_callers`, `test_a_value_of_the_wrong_kind`, `test_a_method_and_a_url_are_strings`, `test_a_client_takes_options_or_none`'s second half, `test_an_address_is_text_or_a_pair`, `test_tls_terms_are_server_terms`, `test_a_server_takes_only_its_own_options`, `test_client_terms_check_their_kinds`, `test_options_are_immutable`) | the compiler refuses each: a body is a `byte[]`, a client takes `ClientOptions`, a bind `ServerTls`, and the options have no setter; what remains at run time is `null`, a `NullPointerException` before anything starts (`RequestsTest.aMissingArgumentIsANullPointerBeforeAnythingStarts`, `.anAddressIsTextOrAnAddress`, `ValuesTest.aMissingValueIsANullPointer`) | static types |
| `test_the_package_version_is_pep_440` | the jar's `Implementation-Version` is the workspace version (`smoke/Smoke.java`) | Maven versions are no PEP 440 versions |

What the package adds over Python, each from the JDK or the C ABI: `Body.inputStream()`,
`X509Certificate` and `PrivateKey` anchors and identities, `Fields.of`, `Address.parse`,
`Http.strerror` and `HttpException.code()`.

## 9. Test evidence

Every case of the Python suite has a Java test, except the rows of §8 that have no counterpart.
152 tests: 84 unit, 68 `io`. Measured on darwin-arm64 (Temurin 25, locally: 152 run, 152 passed,
none skipped) and in the
`jvm-linux-amd64` and `jvm-linux-arm64` jobs (the unit tier on every push; both tiers on the
nightly and a release tag).

**Unit** (no socket of the test's own, no file; a client or a server is created and the library
refuses before it connects): `ErrorsTest` (13: the family, the mapping, the fields, the record),
`ValuesTest` (27: `Fields`, `Method`, `Status`, `Version`, the enums, the default limits, `Url`,
`Address`), `OptionsTest` (16: client and server options, limits, TLS terms), `RequestsTest` (16:
what the library refuses before a connection, what the arguments refuse, a server nobody bound),
`ContextTest` (10: the twins, no public constructors, the context, the handles, the constants),
`LoadTest` (2).

**The package's own client against its own server** (`ClientTest`, 22, HTTP/1.1 on loopback): a
plain request reading back head, fields and body; a megabyte posted and echoed with a request
field returned; a body as chunks ending with trailers and staying ended; a body as an
`InputStream`, and a failure through it; a streamed upload with and without trailers; the cap on a
streamed and on a declared length, `readAll`; a read after a chunk losing no byte and the cap of
the rest; 404 and HEAD; an exchange nobody answers (500) and a status the library refuses; an
exchange answered once; fifty requests in flight; one client on eight threads; the server's
shutdown ending the iteration; a closed port as kind `"Io"` with its OS error; the client after
failures; connections reused and released.

**All three protocols with the same calls** (`TlsTest`, 14, certificates made with the `openssl`
command line by `crates/jvm/shared/testing/TlsMaterial`): HTTP/1.1 over TLS, HTTP/2 by ALPN,
HTTP/2 as the only protocol and HTTP/3 over QUIC, each with a GET, a 256 KiB echo, a streamed
response with trailers and a streamed upload with trailers; fifty concurrent requests on one
HTTP/2 connection (after one warming request, B-394, §12); a certificate of another authority; no
verification; the name checked being the URL's host (a second server certificate for
`elsewhere.test` only, refused at the URL host the first one serves, as Python's test does); a
client certificate the server requires;
anchors as PEM, a path, an `X509Certificate` and several; an anchor file read when the options are
built; identities as `X509Certificate`s and a `PrivateKey`; identity material the library cannot
use at bind; `https` without TLS terms.

**Against scripted peers** (`PeerTest`, 18; `Peer.java`, a `ServerSocket` and a few lines): a
chunked body with trailers, the chunks the peer framed, an HTTP/1.0 close-delimited body, interim
responses skipped, a `101` refused, a response that is not HTTP, a connection dropping mid-body
and before the head, a head past the limit, repeated fields in order, the request line as the wire
expects it; and, with a raw client socket, the server reading a plain request, HTTP/1.0,
pipelined requests, a malformed request, a transfer coding other than `chunked`, an oversized
head, and the request head the application sees.

**Waiting** (`CancelTest`, 14): a round trip over the waiter; two hundred requests in flight; a
hundred receives waiting while a second server accepts; a cancelled receive of a chunk and of an
exchange losing nothing, also when the cancel meets the item in flight; a receive and an accept
that time out losing nothing; a cancelled request and a caller's timeout leaving the client
usable; a server shut down under a waiting iteration; a handle closed under a pending future and
under a blocked thread. Where a wait must not have finished, the peer withholds its answer until
the test released it, so the outcome is certain.

## 10. Packaging and Android

| Row | Verdict |
| --- | --- |
| `build/weida-http-jvm.jar` (class files for Java 17, `--release 17`), carrying the natives of the platform it was built on as `native/<platform>/libweida_http_jni.<ext>` and `native/<platform>/libweida_http.<ext>`, each with its `.sha256`, extracted at first use into the cache directory of [weida-jvm.md](weida-jvm.md) §6; it keeps the package contract of `crates/jvm/shared/README.md` (`package.properties`), so the jvm jobs, `android-libweida` and `publish-maven` build, test, smoke, package and publish it with no job naming it | present; `build.sh`, `package.sh` checks what the jar carries, `crates/jvm/shared/check.sh` |
| The JNI library links no weida library: it is compiled against the loader stub `weida_http_dyn.h` and opens its C library at run time, refusing one that reports another version | present; `build.sh` checks the JNI library's `NEEDED` entries (ELF) or load commands (Mach-O); `LoadTest.theLibraryIsOfThisPackagesVersion` |
| The loader rule: weida-http-jvm opens `libweida_full` of weida-native-full when that is on its class path at exactly its version, else its own `libweida_http`; `Http.libraryPath()` says which | present; `LoadTest.thisProcessFollowsTheLoaderRule`, `combination/Combination.java` |
| weida-http-jvm, weida-jvm and weida-native-full on one class path open `libweida_full` once and share its instance | present; `crates/jvm/shared/combine.sh` runs `combination/Combination.java`: both packages report weida-native-full's `libraryPath()`, weida's in-process round trip runs while an HTTP request waits on its descriptor (the package's own server accepts it only after), the JDK's foreign function API opening the same path reads the error record a failing call of weida-http left on the same thread, and the process maps exactly one weida library (`/proc/self/maps`, dyld's image list on macOS) |
| The jars run alone with no Rust toolchain on `PATH` | present; `package.sh` runs `smoke/Smoke.java` from a fresh directory holding only `weida-http-jvm.jar` and `weida-jvm-core.jar`: the jar's `Implementation-Version`, `WEIDA_WORKSPACE_VERSION` and `Http.version()` agree, it opened its own `libweida_http`, the values and the refusals, a request to a closed port that fails with a named kind, and a round trip of the package's own client and server (an echoed body and a streamed response with a trailer) |
| The jar's `Implementation-Version` is the workspace version; no version is committed in the package | present; `smoke/Smoke.java` |
| Android: `libweida_http` cross-built for arm64-v8a, armeabi-v7a, x86_64 and x86 at API 24 with the JNI library beside it (compiled with `-Werror` for the two 32-bit ABIs too: every pointer crosses as `jlong` through `intptr_t`, every length as `size_t` from a checked `jsize`), which has no `NEEDED` entry for a weida library; the Java sources compiled against API 24's `android.jar` at language level 8 (no lambdas or method references in the main sources, no `java.time`, `java.nio.file`, `java.util.Base64`, `java.net.http`, `Cleaner` or records) | present; `android-libweida` (`crates/jvm/shared/android.sh` over every package) |
| Android loading, R8: `System.loadLibrary("weida_http_jni")` from the APK, which opens `libweida_full.so` or `libweida_http.so` by file name; the JNI glue finds by name only `HttpException`'s constructor, which the shared `consumer-rules.pro` keeps, so the package has no rules of its own | present by construction; not run (no device or emulator job, [weida-jvm.md](weida-jvm.md) §5) |
| Maven Central: `net.doodleshnookie:weida-http-jvm` (the jar with the natives of `linux-amd64` and `linux-arm64`) and `net.doodleshnookie:weida-http-jvm-android` (the AAR), each with its POM (`weida-jvm-core` a dependency, `weida-native-full` an optional one), sources and javadoc jars, signatures and checksums | present as a dry run: `publish-maven` on a manual run builds, signs, checks and lists both |
| macOS | present on arm64 by hand: `build.sh`, both test tiers, `package.sh` and the combination run on darwin-arm64; no job builds the package there |
| Windows | absent: no Windows JVM job, and the waiter's wake pipe is POSIX ([weida-jvm.md](weida-jvm.md) §6) |

## 11. What is not mapped

| C ABI | Verdict |
| --- | --- |
| `weida_http_fields_insert`, `_remove`, `_len`, `_snapshot` | absent: `Fields` keeps its entries in Java (as Python's and JavaScript's do) and builds a C list with `_new`, `_append` and `_append_sensitive` for the one call that sends it; `set`, `remove` and `size` work on those entries |
| `weida_http_field_list_get`, `_count`, `_get_nth` | absent: a received list is copied out whole into `Fields`, whose `get` and `getAll` answer the same questions |
| `weida_http_client_options_validate`, `weida_http_server_options_validate` | present inside `ClientOptions.Builder.build()` and `ServerOptions.Builder.build()` |
| `weida_http_chunk_len` | absent: `weida_http_chunk_data` gives the length with the pointer |
| `weida_http_text_data`, `_text_drop` | present inside the bind waits, copied out and dropped |
| `weida_http_url_drop` and the URL getters | present inside `new Url(text)`, copied out and dropped |
| `weida_http_responder_drop` | present inside `respondAsync` and `respondStreamAsync`, which take the responder, start the answer and drop it in one native call |
| the `_drop` functions | present as each handle's release (`close()`, the garbage collector) |

## 12. Findings in the library

- **B-394** ([BACKLOG](../BACKLOG.md)): requests that dial one origin at the same moment each make
  an HTTP/2 connection, and all but the first fail with kind `"Reset"` (code `0x5`,
  `STREAM_CLOSED`). Handled as the Python and JavaScript packages do ([http-py.md](http-py.md)
  §10, [http-js.md](http-js.md) §12): `TlsTest.fiftyRequestsShareOneHttp2Connection` warms the
  connection with one request first, and the fifty then share it. HTTP/1.1 is unaffected
  (`ClientTest.fiftyRequestsInFlightAtOnceAreEachAnswered` and
  `CancelTest.twoHundredRequestsInFlightAllFinish` are cold).
- **B-395**: `accept` on a server that was never bound does not end after the shutdown (it waits
  on, where a bound server's fails with kind `"ConnectionClosed"`); the shutdown itself completes
  (`ContextTest.aServerNobodyBoundShutsDownAtOnce`). Not reachable with a server that has a
  listener; the tests of a server nobody bound cancel their accepts instead
  (`RequestsTest.aCancelledAcceptLosesNothing`).

## 13. Sources

`crates/jvm/weida-http-jvm/`: `src/main/c/` (`weida_http_jni.c`, `glue.h`), `src/main/kinds.txt`,
`src/main/java/net/doodleshnookie/weida/http/`, `src/test/`, `package.properties`, `build.sh`,
`test.sh`, `develop.sh`, `package.sh`, `smoke/Smoke.java`, `combination/Combination.java`,
`README.md`; `crates/jvm/weida-jvm-core/` (`Wait.java`, `Waiter.java`, `Handle.java`,
`NativeException.java`, `Pem.java`); `crates/jvm/shared/` (its `README.md`, `src/`, the scripts,
`testing/`); `crates/http/weida-http-c/include/weida_http.h` and `weida_http_dyn.h`;
[http-c.md](http-c.md), [../c/http.md](../c/http.md), [http-py.md](http-py.md),
[http-js.md](http-js.md), [mqtt-jvm.md](mqtt-jvm.md), [weida-jvm.md](weida-jvm.md),
[http.md](http.md).
