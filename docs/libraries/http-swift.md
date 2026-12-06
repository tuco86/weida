# HTTP for Swift (`WeidaHTTP`, against the C ABI `libweida_http` and the Python package `weida_http`) — feature parity

## 1. What a row means

The product and module `WeidaHTTP` of the Swift package at the repository root (`Package.swift`,
its sources in `crates/swift/weida/Sources/WeidaHTTP/`) is Swift over `weida_http.h`, calling the
functions of `libweida_http` in `libweida_full.a` through the C module `CWeida`, the XCFramework
every target of the package links ([weida-swift.md](weida-swift.md) §5): the HTTP/1.1, HTTP/2 and
HTTP/3 client and server of `crates/http/weida-http` for Swift, over its C ABI
([http-c.md](http-c.md), [../c/http.md](../c/http.md)). It has two references, and every row is
read against both:

- the **C ABI**: every function of `weida_http.h` is mapped here or has a row in §11 saying why
  not;
- the **Python package** `weida_http` ([http-py.md](http-py.md)), which is the API reference: its
  classes, methods and options are here in Swift's idiom (`async throws` on every method that
  waits, cancellation of the waiting task as its timeout, final classes with `close()` and release
  with the last reference, one `HTTPError` with a `Kind` per Python exception class, structs of
  options with Python's keywords and defaults, an `AsyncSequence` of chunks and of exchanges), and
  every deliberate difference is a row of §8.

Where a shape could follow Foundation's HTTP types (`URLSession`, `URLRequest`, `HTTPURLResponse`,
`URL`), swift-http-types (`HTTPFields`, `HTTPRequest.Method`, `HTTPResponse.Status`) or the server
side of SwiftNIO, AsyncHTTPClient and Hummingbird, §6 says which precedent each choice follows or
declines and why; no public signature names a type of a package outside the SDK. The
protocol-level parity (versions, framing, transports, interop against hyper and h3) is
[http.md](http.md) and is not repeated. The JavaScript, JVM, BEAM and Go packages
([http-js.md](http-js.md), [http-jvm.md](http-jvm.md), [http-beam.md](http-beam.md),
[http-go.md](http-go.md)) took the same decisions where Swift has the same reasons, and this
document says where; Go's is the closest in shape. Verdicts are **present** (with the test),
**refused** (with the reason) or **absent** (with the reason); there is no "partial".

The infrastructure the target shares with `Weida` and the other protocol targets (handles, waits
on `DispatchSource` read sources, the record of a failure, the client TLS terms and the PEM of
server terms, values crossing into C) is the target `WeidaCore`; its `README.md` is the target
contract and [weida-swift.md](weida-swift.md) §2 to §4 describe it. It holds here unless a row
below says otherwise. The target follows the reference target [mqtt-swift.md](mqtt-swift.md) in
structure, conventions and test style.

The tests are the test target `WeidaHTTPTests` (`crates/swift/weida/Tests/WeidaHTTPTests/`), in
swift-testing: 69 in the unit tier (`UnitTests.swift`: kinds and the mapping, fields, methods,
statuses, versions, URLs, options, TLS terms, contexts, closed handles, and what the library
refuses in a request's op before it dials or in a bind before it binds; no socket, no file) and 62
in the integration tier, the suites enabled by `WEIDA_INTEGRATION=1` (`ExchangeTests.swift` and
`CancelTests.swift`: the target's own client against its own server on loopback, the application
of `App.swift`; `TLSTests.swift`: HTTP/1.1 and HTTP/2 over TLS and HTTP/3 over QUIC with
WeidaTestSupport's `TLSMaterial`; `PeerTests.swift`: scripted peers on both sides, WeidaTestSupport's
`Peer` and a raw Network.framework connection; `HeaderTests.swift`, which reads the header). No
test has a time limit and none asserts a wall-clock bound (`AGENTS.md`); the CI job's budget is the
hang guard. A test acts on a wait only once the wait is suspended on its handle (`until {
handle.waiting == 1 }`), and a peer withholds what the wait waits for until then, so every
cancellation outcome is certain. Measured with Swift 6.4.2 and Xcode 27.2 on macOS 27.2,
darwin-arm64: `develop.sh default` and `develop.sh ci` (131 passed, none skipped; five runs of the
integration tier in a row), the integration tier under the thread sanitizer (`swift test
--sanitize=thread`, 131 passed, no report), `develop.sh ios`, and the `swift-darwin-arm64` job at
the default tier (manual run #910) and with the tier forced to `ci` (manual run #908).

### 1.1 How the target is built

| File | What it holds |
| --- | --- |
| `Library.swift` | the module documentation, `Lib` (the library as WeidaCore sees it), `Handle`, `check`, `pending`, `version` |
| `Errors.swift` | `HTTPError` with its `Code` (19 codes) and `Kind` (19 kinds), the mapping |
| `Values.swift` | `HTTPMethod`, `Status`, `Version`, `HTTPProtocol`, `ClientAuth`, the default limits, `Field`, `Fields`, `HTTPURL`, `Address` |
| `Options.swift` | `TLS` and `TLSIdentity` (WeidaCore's terms under the target's names), `ServerTLS`, `Limits`, `ClientOptions`, `ServerOptions` |
| `Client.swift` | `Context`, `Client`, `OpenRequest`, `Response` |
| `Body.swift` | `Body`, `BodyWriter` |
| `Server.swift` | `Server`, `Exchange` |

Every fallible C function is called with `timeout_ms = 0` in a synchronous Swift function that
reads the thread's record of a failure right after the call (`HTTPError(status:)`), before
anything can suspend and move the task to another thread. What a call hands out and the target
only reads (a response's and an exchange's head, a field list, a chunk, a URL, a bound address's
text) is copied into Swift values in the call that made it and dropped. A value the target builds
(fields, limits, the TLS terms, the options) is built from all of its fields for the call that
needs it and dropped after it. Each value read through an out-pointer is read in a statement after
the call that wrote it, the bind ops' two outs (the port and the address text) included
([mqtt-js.md](mqtt-js.md) §8; Swift evaluates left to right, and the target keeps the rule all the
same).

## 2. Functions

| C ABI | Swift (`WeidaHTTP`) | Python | Verdict |
| --- | --- | --- | --- |
| `weida_http_context_owned`, `_drop` | `Context(workerThreads:)` (nil is one per active processor, fewer than one `.invalidArgument`), `Context.current()` (always `.runtime`), `close()` | `Context(worker_threads=)`, `Context.current()` | present; `aContextOwnsAReactor`, `theWorkerThreadsAreAtLeastOne`, `theAmbientReactorIsAbsent`, `aClosedContextRefusesWithClosed`, `aClientOutlivesItsContext` |
| `weida_http_client_new`, `_drop` | `Client(options:context:)`: nil `context` is a context of the client's own, released once the client holds the reactor (R13); the options built and validated first; `close()` | `Client(options, context=)` | present; `aClientAndAServerTakeOptions`, `aClientAndAServerCanShareOneContext`, every round trip |
| `weida_http_client_request` and its op | `request(_ method:, _ url:, headers:, body:) async throws -> Response`: the op started, awaited and dropped on every path, which abandons an unfinished request | `await client.request(method, url, headers, body)` | present; `aPlainRequestReadsBackItsHeadFieldsAndBody`, `aMegabytePostedIsEchoedAndARequestFieldComesBack`, `RequestTests` |
| `weida_http_client_open` and its op | `open(_ method:, _ url:, headers:) async throws -> OpenRequest` | `await client.open(...)` | present; `aStreamedUploadCarriesItsTrailersToTheServer`, `aRefusedOpenIsRefusedAsARequestIs` |
| `weida_http_open_request_write`, `_finish`, `_finish_with_trailers` and their ops, `_drop` | `OpenRequest.write(_ data: Data) async throws`, `finish(trailers: Fields? = nil) async throws -> Response` (nil trailers is `_finish`), `close()` | `request.write(data)`, `request.finish(trailers=)` | present; `aStreamedUploadCarriesItsTrailersToTheServer` (parts, an empty part, a write after the finish is `.connectionClosed`), `aStreamedUploadWithoutTrailers` |
| `weida_http_response_status`, `_version`, `_fields`, `_take_body`, `_drop` | `Response`, a struct: `status`, `version`, `headers` copied out when the head arrived, `body` taken at once and the response dropped; `contentLength`, `trailers`, `read(max:)`, the `AsyncSequence` of chunks and `close()` forward to the body | `Response.status`, `.version`, `.headers`, `.body`, `.read`, `async for` | present; `aPlainRequestReadsBackItsHeadFieldsAndBody`, `aStatusAndAMethodAreWhatThePeerWrote` |
| `weida_http_body_reader_chunk`, `_fd`, `_drop` | `Body.next() async throws -> Data?` (a copy, never empty; nil at the end and after it), `for try await chunk in body` (the `AsyncSequence`, over `next()`), `close()` | `async for chunk in body`, sync `Body.recv(timeout=)` | present; `aBodyIsAStreamOfChunksEndingWithTrailers`, `aChunkedBodyArrivesAsTheChunksThePeerFramed`, `aCancelledReceiveOfAChunkLosesNothing` |
| `weida_http_body_reader_collect` and its op | `Body.read(max: Int?) async throws -> Data`: the cap is required, nil is none, by name; a negative cap `.invalidArgument` | `body.read(max)` (`None` no cap) | present; `aBodyPastTheCapIsRefusedWithTheCapRecorded`, `aDeclaredLengthPastTheCapIsRefusedBeforeAnythingIsRead`, `noCapIsAskedForByName`, `aNegativeCapIsRefusedAndLeavesTheBodyAlone`, `aReadAfterSomeChunksCollectsTheRestAndLosesNoByte`, `aCapCountsTheChunksAlreadyTaken` |
| `weida_http_body_reader_content_length` | `Body.contentLength: UInt64?`: read when the body is taken (a take in flight lends the body away, so a later read could not see it) | `body.content_length` (`None` none) | present; `aPlainRequestReadsBackItsHeadFieldsAndBody`, `aBodyIsAStreamOfChunksEndingWithTrailers` |
| `weida_http_body_reader_trailers` | `Body.trailers: Fields? { get throws }`: nil before the end, while a `next()` is in flight, and for a body that ended with none | `body.trailers` | present; `aBodyIsAStreamOfChunksEndingWithTrailers`, `ourClientReadsAChunkedBodyWithTrailers` |
| `weida_http_chunk_data`, `_drop` | inside `next()` and `read(max:)`: copied into a `Data`, dropped (`_len` is not called: `_data` writes the length) | `bytes` | present by construction |
| `weida_http_server_new`, `_drop` | `Server(options:context:)`, `close()` | `Server(options, context=)` | present; `aClientAndAServerTakeOptions`, `aClosedHandleRefusesWithClosedAndClosingTwiceIsFine` |
| `weida_http_server_bind_tcp`, `_bind_tls`, `_bind_quic` and their ops, `weida_http_text` | `bindTCP(_ address:) async throws -> Address`, `bindTLS(_:tls:)`, `bindQUIC(_:tls:)`: the port and the address text the op yields, read after the wait call, as one `Address` | `await server.bind_tcp(address)` -> `Address(host, port)` | present; every round trip, `anExchangeIsAnsweredOnce` (the authority is the `Address`), `anAddressThatIsNotIPAndPort`, `aServerNeedsAnIdentityItCanUse` |
| `weida_http_server_accept`, `_fd` | `accept() async throws -> Exchange` (`.connectionClosed` once the shutdown began), `for try await exchange in server` (the `AsyncSequence`, ending at the shutdown) | `await server.accept()`, `async for exchange in server` | present; `anExchangeIsAnsweredOnce`, `shuttingTheServerDownEndsTheIterationAndRefusesAccept`, `aCancelledAcceptLosesNothing`, `aServerShutDownUnderAWaitingIterationEndsIt` |
| `weida_http_server_close` and its op | `shutdown() async throws` (§6) | `await server.close()` | present; `aServerNobodyBoundShutsDownAtOnce`, every `App.stop()` |
| `weida_http_exchange_method`, `_scheme`, `_authority`, `_path`, `_version`, `_peer`, `_fields`, `_take_body`, `_take_responder`, `_drop` | `Exchange`, a final class: `method`, `scheme`, `authority`, `path`, `version`, `peer`, `headers` copied out when it arrived, `body` and the responder taken at once and the exchange dropped; `contentLength`, `trailers`, `read(max:)` and the `AsyncSequence` forward to the body; `close()` | `Exchange` attributes, `.body`, `.read`, `async for` | present; `anExchangeIsAnsweredOnce`, `theRequestHeadIsWhatTheClientWrote`, `theRequestHeadIsWhatARawClientWrote` |
| `weida_http_responder_respond_bytes` and its op | `Exchange.respond(_ status:, headers:, body:) async throws` | `await exchange.respond(status, headers, body)` | present; every route of `App.swift`, `anExchangeIsAnsweredOnce`, `aStatusTheLibraryRefusesFailsTheRespondAndSpendsTheExchange` |
| `weida_http_responder_respond` and its op, `weida_http_responder_drop` | `Exchange.respondStream(_ status:, headers:) async throws -> BodyWriter`; the responder is dropped once an answer's op ended, and by `close()` (or the exchange's last reference) unanswered, which answers 500 | `exchange.respond_stream(...)`, `exchange.drop()` | present; `aBodyIsAStreamOfChunksEndingWithTrailers`, `anExchangeNobodyAnswersIsAnswered500` |
| `weida_http_body_writer_write`, `_finish`, `_finish_with_trailers` and their ops, `_drop` | `BodyWriter.write(_ data: Data) async throws`, `finish(trailers: Fields? = nil) async throws`, `close()` | `writer.write(data)`, `writer.finish(trailers=)` | present; `aBodyIsAStreamOfChunksEndingWithTrailers`, `aRequestRunsOverEachProtocolWithTheSameCalls` |
| `weida_http_fields_new`, `_append`, `_append_sensitive`, `_drop` | `Fields` (§5) has the library judge each field it is given on a list of the library's (`add`, `set`, the initializers), and a call that takes fields builds the library's list from it for that call | `Fields` | present; `theLibraryJudgesWhatTheWireCannotCarry`, `everyFormOfFieldsReachesTheLibrary` |
| `weida_http_field_list_len`, `_name_at`, `_value_at`, `_drop` | a received list (a head, trailers) copied into `Fields` and dropped | `Fields` | present; `repeatedFieldsArriveInOrder`, `theRequestHeadIsWhatTheClientWrote` |
| `weida_http_url_parse`, `_scheme`, `_host`, `_port`, `_path_and_query`, `_authority`, `_drop` | `HTTPURL(_ text:) throws`: `scheme`, `host`, `port`, `pathAndQuery`, `authority`, a `Hashable` value, `description` | `Url(text)`, `Url.parse` | present; `aURLReadsBackItsPartsWithTheSchemesDefaultPort`, `aPortThatIsNotTheDefaultIsInTheAuthority`, `anIPv6HostIsWithoutBracketsAndInBracketsInTheAuthority`, `aURLTheClientCannotRequestIsRefusedNamingTheRule`, `aURLIsAHashableValue` |
| `weida_http_status_is_informational`, `_is_success`, `_is_redirection` | `Status.isInformational`, `isSuccess`, `isRedirection` (false outside 100 to 999, which the library refuses); `Status(code:) throws` (the library's `.protocolError` outside 100 to 999, `Status::new`) | `Status(code)`, its properties | present; `aStatusIsClassifiedByItsHundreds`, `aStatusOutsideThreeDigitsIsRefused` |
| `weida_http_tls_client_*` | `TLS`, WeidaCore's `TLSClient`: `anchors: [SecCertificate]`, `anchorsPEM: [Data]`, `anchorFiles: [URL]`, `identity: TLSIdentity?` (`.certificates([SecCertificate], privateKey: SecKey)`, `.identity(SecIdentity, chain:)`, `.pem(certificates:privateKey:)`), `verify`, built with `Lib.withTLSClient` and copied by `_client_options_set_tls`. `serverName` is `.invalidArgument`: the name is the URL's host | `ClientTls(ca, identity=, verify=)` | present; `TLSTests.swift`, `verifyingWithNoAnchorIsRefusedWhereTheOptionsAreBuilt`, `notVerifyingNeedsNoAnchor`, `anchorsThatAreNotPEMAreRefusedWhenTheOptionsAreBuilt`, `anchorsArePEMOrCertificates`, `theTermsHaveNoServerName`, `theShapeOfAnIdentityIsChecked` |
| `weida_http_tls_server_*` | `ServerTLS(identity:clientAnchors:clientAnchorsPEM:clientAnchorFiles:clientAuth:)`, built for each bind from `Lib.identityPEM` and `Lib.anchorsPEM` (the key's PEM wiped once the library copied it), the files read by Swift (the C ABI takes PEM) | `ServerTls(identity, client_ca=, client_auth=)` | present; `aClientCertificateIsRequiredWhenTheServerRequiresOne`, `aClientAnchorFileIsReadWhenABindStarts`, `serverTermsAsPEMAndAnchorsAsCertificatesServeHTTP3`, `aServerNeedsAnIdentityItCanUse`, `serverTermsThatAreNotPEMAreRefusedBeforeABindStarts` |
| `weida_http_limits_*`, `weida_http_client_options_*`, `weida_http_server_options_*`, `_validate` | `Limits`, `ClientOptions`, `ServerOptions` (§5), `ClientOptions.validate()`, `ServerOptions.validate()`, which build and validate them as `Client.init` and `Server.init` do | `Limits`, `ClientOptions`, `ServerOptions` (validated at construction) | present; `OptionTests` |
| `weida_http_version`, `weida_http_strerror` | `WeidaHTTP.version`, `HTTPError.Code.description` | `version()` | present; `theLibraryIsTheVersionWeidaReports`, `everyCodeIsTheHeadersCodeWithItsDescription`, the combination |
| `weida_http_last_error_message`, `_os_code`, `_reason`, `_condition`, `_max` | not called by a caller: `HTTPError(status:)` reads them right after the failing call, into `message`, `osCode`, `reasonCode`, `condition` and `max` | read by `_errors.error` | present by construction; `aConnectToAPortNobodyListensOnFailsWithTheTransport`, `aBodyPastTheCapIsRefusedWithTheCapRecorded`, `connectIsAMethodAndIsRefusedNamingTheFeature`, `anABICodeIsNotConfusedWithAnEarlierFailure` |
| the constants (R7) | `HTTPMethod.get` .. `.connect`, `Status.ok` .. `.notImplemented` (the six of the header), `Version.http11` .. `.http3`, `HTTPProtocol.auto` .. `.http3`, `ClientAuth.none` .. `.required`, `defaultMaxHeadBytes` .. `defaultMaxFrameSize`; the schemes as text | `Method.*`, `Status.*`, `Version`, `Protocol`, `ClientAuth`, `DEFAULT_MAX_*` | present; `theNineMethodsAreTokens`, `theSixStatusesAreTheLibrarys`, `theEnumerationsAreTheLibrarysConstants`, `theDefaultLimitsAreTheRustLibrarys` |
| the `_fd` functions, `weida_http_poll` | not exposed: a waiting task suspends on a `DispatchSource` read source over a duplicate of the descriptor of its handle (a body's, a server's) or of its op (§4) | `fileno()` | refused: a task waits by suspending, not on a descriptor |
| the ops (`*_op`) | not exposed: a method starts its op, waits, and drops it with `defer` | `Op`, internal | refused: an op is the C caller's way to wait |

Every handle class (`Context`, `Client`, `OpenRequest`, `Body`, `BodyWriter`, `Server`,
`Exchange`) has `close()`, which releases its handle at once; a second `close()` does nothing, and
one never closed is released when its last reference goes (WeidaCore's `Handle`; an `Exchange` so
released answers 500, as Python's garbage-collected one). A call holds the handle's lock for its C
call only and a closed handle answers `.closed` without calling C; closing a handle ends the waits
suspended on it, in any task, with `.closed`. `Response` holds no handle: its `body` is the one to
close (`Response.close()` closes it). A test keeps what it uses referenced until it is done with it
(a `defer` that closes it): Swift releases an object after its last use, not at the end of its
scope. Present; `aClosedHandleRefusesWithClosedAndClosingTwiceIsFine`,
`closingAHandleEndsTheWaitsOnItWithClosed`.

## 3. Errors

A failure is an `HTTPError`, one `Error` type:

- `code`: the library's positive code as an `HTTPError.Code` (`.io` .. `.invalidURL`, then the
  ABI's `.again`, `.intr`, `.inval`, `.closed`, `.panic`), a struct of static members as
  Foundation's `URLError.Code` is, so a code of a newer library is a value too; its `description`
  is `weida_http_strerror`;
- `kind`: what failed, **the name of the Python package's exception class for it** as an
  `HTTPError.Kind` (`.io`, `.decodeError`, `.tls`, `.timeout`, `.protocolError`, `.reset`,
  `.connectionClosed`, `.tooLarge`, `.invalidURL`, ...; `.httpError` for a code this target does
  not know), whose `rawValue` is the class name (`"InvalidUrl"`);
- `message`: the library's text (Python's `cause`), the code's description when it has none;
- `condition: String?`: the step of a `.timeout` (`the TCP connect`, `the response head`), the
  feature of an `.unsupported` (`CONNECT`), nil otherwise;
- `osCode: Int32?`: the raw OS error of an `.io` (Python's `os_errno`);
- `reasonCode: Int32?`: the reset code of a `.reset` (Python's `reason_code`; 0 is HTTP/2's
  `NO_ERROR`, a code of its own), nil otherwise;
- `max: Int?`: the cap of a `.tooLarge`, the `max` the caller named (Python's `max`), nil
  otherwise.

Python's `except weida_http.Reset` is `catch let failure as HTTPError where failure.kind ==
.reset`, its `except weida_http.HttpError` is `catch let failure as HTTPError`. The classification
is Python's `_errors._BY_NAME`, implemented once in `Errors.swift` (`HTTPError.kinds`), exactly as
[http-go.md](http-go.md) §3 tabulates it: the 14 variants one to one (`Decode` is `DecodeError`,
`Encode` `EncodeError`, `Protocol` `ProtocolError`, `Closed` `ConnectionClosed`, `InvalidUrl`
`InvalidUrl`), and the ABI's `EAGAIN` `.timeout`, `EINTR` `.interrupted`, `EINVAL`
`.invalidArgument`, `ECLOSED` `.closed`, `EPANIC` `.panic`. So 18 kinds and the base: Python's
family, every name. The codes are written with the header's `WEIDA_HTTP_E*`, so a constant the
library removes fails the build, and `everyErrorConstantOfTheHeaderHasAKind` reads the header and
holds every constant to a kind and a code, so one it adds fails the integration tier: Python's
check at import. Present; `ErrorTests` (all eleven), `HeaderTests`.

The record is read for every negative status, the ABI's codes included: the core records the
ABI's own failures too, so a library `EINVAL` reads its own text and never an earlier failure's
(Python reads no record for the ABI's codes and gives their description instead). A caller's own
wait giving up is not an `HTTPError`: the wait throws `CancellationError`, Swift's convention;
`.timeout` for `EAGAIN` exists for the classification's completeness, and no method throws it. A
value the target refuses itself (a string with a NUL in it, which names the argument, a negative
duration or cap, a field value past ISO-8859-1, a status no `uint16_t` holds, the shape of a TLS
identity, a `serverName` in client terms, a client anchor file that cannot be read) is
`.invalidArgument` before anything reaches C. A refusal of the library (a field the wire cannot
carry, a URL, options, TLS material) is its own code and text. `HTTPMethod(token:)` and
`Status(code:)` refuse with the library's kinds (`.encodeError`, `.protocolError`), Python's
`Method(token)` and `Status(code)`. Present; `aMethodAndAURLWithANulAreRefusedNotTruncated`,
`aNegativeDurationIsRefusedNamingIt`, `valuesAreOctetsReadAsISO88591`,
`aStatusTheABICannotCarryIsRefusedBeforeTheRespond`, `theShapeOfAnIdentityIsChecked`,
`anABICodeIsNotConfusedWithAnEarlierFailure`.

## 4. Waiting

| Behaviour | Verdict |
| --- | --- |
| No task blocks in C: every C call passes `timeout_ms = 0`, and a call that would block suspends its task on a one-shot `DispatchSource` read source over a duplicate of the descriptor of its handle or op (WeidaCore's `Library.wait`, `Handle.take`; [weida-swift.md](weida-swift.md) §4) | present by construction; every integration test past its first `EAGAIN` |
| Every method that waits is `async throws`; cancelling its task ends it after one last attempt, which returns what it yields and throws `CancellationError` otherwise, and the op is dropped: a request is abandoned (its connection may be closed) and the client serves on, a write or a finish leaves its request or writer unusable, a `shutdown()` stops waiting and the shutdown runs on. A timeout is the caller's (a task it cancels; Python's `timeout=`, `asyncio.timeout`) | present; `aCancelledRequestLeavesTheClientUsable`, `aRequestWhoseTaskIsCancelledIsAbandonedAndTheClientServesOn` |
| A task that is cancelled already tries once and does not wait | present; `anAcceptOfACancelledTaskLosesNothing` (both tiers) |
| A receive whose task is cancelled loses nothing: `next()` and `accept()` are takes that stay in flight in the library, and an item taken in the last attempt is the receive's result. No result is ever taken without being returned, so there is nothing to give back (`Handle.giveBack` is for a pump, which this target has none of) | present; `aCancelledReceiveOfAChunkLosesNothing`, `aReceiveWhoseTaskIsCancelledLeavesTheBodyToRead`, `aCancelledAcceptLosesNothing` |
| Switching from `next()` to `read(max:)` loses no byte: the collect takes what a gave-up take left in flight (the C ABI) | present; `aReadAfterSomeChunksCollectsTheRestAndLosesNoByte`, `aReceiveWhoseTaskIsCancelledLeavesTheBodyToRead` |
| The streams as `AsyncSequence`s (`Body`, `Response`, `Exchange`: chunks; `Server`: exchanges; Python's `async for`): each `next()` takes on the consuming task, so leaving the loop loses nothing; a body's ends at its end, a server's at the shutdown | present; `aBodyIsAStreamOfChunksEndingWithTrailers`, `shuttingTheServerDownEndsTheIterationAndRefusesAccept`, `aServerShutDownUnderAWaitingIterationEndsIt` |
| A caller who stops waiting without cancelling the request's task leaves the request running (Python's `wait_for(shield(...))`) | present; `aCallerWhoStopsWaitingLeavesTheRequestRunning` |
| Every method from any task; many waits at once: 200 requests in flight with the server's own waits as many, and 100 receives suspended while another server takes a request | present; `fiftyRequestsInFlightFromFiftyTasksAreEachAnswered`, `twoHundredRequestsInFlightAllFinish`, `aHundredTakesWaitingLeaveRoomForTheNext` |
| Closing a handle ends the waits on it with `.closed`: an accept of a closed `Server`, a receive of a closed `Body`, a request of a closed `Client` (B-403: as in JavaScript, the JVM and Go, where Python and BEAM let such a wait outlive the drop) | present; `closingAHandleEndsTheWaitsOnItWithClosed` |

## 5. Values and options

| Python | Swift | Verdict |
| --- | --- | --- |
| `Fields`: `add(name, value, sensitive=)`, `set`, `get`, `get_all`, `remove`, iteration, `len`, `in`, `[]`, `raw()`, `copy()`, `==`, a `repr` that redacts | `Fields`, a value type: `add(_:_:sensitive:)`, `set(_:_:)`, `subscript(_ name:) -> String?` (the first value), `values(_:)` (`get_all`), `remove(_:) -> Bool`, a `Sequence` of `Field` (`name`, `value`, `rawValue`, `isSensitive`), `count`, `isEmpty`, `contains(_:)`, `fields` (Python's `raw()`), `==` (names and octets in order), `description` (`<redacted>`); `init(_: KeyValuePairs<String, String>) throws` and `init(_: some Sequence<(String, String)>) throws`; a copy is an assignment | present; `FieldTests` (all nine) |
| a field value `str` (ISO-8859-1) or `bytes`, read as `str`, `raw()` the octets | a `String` whose characters are ISO-8859-1 (one octet each; past U+00FF `.invalidArgument`) or `Data`; read as `value` (the octets as ISO-8859-1) and `rawValue` | present; `valuesAreOctetsReadAsISO88591` |
| `Method(token)`, a `str` subclass, `EncodeError` for a non-token; the nine constants | `HTTPMethod`, a struct with `rawValue`; a string literal or `HTTPMethod(rawValue:)` taken as written (the request refuses a non-token), `HTTPMethod(token:) throws` (Python's check); `.get` .. `.connect` | present; `theNineMethodsAreTokens`, `aNonTokenIsRefusedAsTheLibraryRefusesIt`, `aMethodThatIsNotATokenIsRefusedByTheRequest` |
| `Status(code)`, an `int` subclass | `Status`, a struct with `code`; an integer literal taken as written (the respond refuses a status the library does not take), `Status(code:) throws` | present (§2) |
| `Version` (`"HTTP/1.1"`, `"HTTP/2"`, `"HTTP/3"`) | `Version`, an enum whose `description` spells them so | present; `aVersionIsSpelledAsHttpxSpellsIt` |
| `Protocol`, `ClientAuth` (`IntEnum`s) | `HTTPProtocol` (§8), `ClientAuth`: enums, the default `.auto` and `.none` | present; `theEnumerationsAreTheLibrarysConstants` |
| the scheme `"http"`, `"https"` | the same text (`Exchange.scheme`, `HTTPURL.scheme`) | present |
| `Address(host, port)` | `Address(host:port:)`, `Hashable`, its `description` the "ip:port" or "[v6]:port" a bind and a URL take | present; `anAddressIsWrittenAsABindTakesIt`, `anExchangeIsAnsweredOnce` |
| `Url` | `HTTPURL` (§2, §8) | present |
| `DEFAULT_MAX_*` | `defaultMaxHeadBytes`, `defaultMaxFields`, `defaultMaxChunkLine`, `defaultMaxFrameSize` | present; `theDefaultLimitsAreTheRustLibrarys` |

`ClientOptions`, `ServerOptions` and `Limits` are structs of Python's keywords as properties, each
with Python's default, and an initializer whose arguments are those keywords in Python's order.
Optional values are Swift optionals where Python's are `None` (the library's default), so a value
whose 0 is a value of its own (`ClientOptions.idleTimeout: .zero` and `maxIdlePerOrigin: 0`: keep no
idle connection; `ServerOptions.headerTimeout`, `idleTimeout`, `closeTimeout` of `.zero`) is written
as it is, with no sign trick (Go's negative values, [http-go.md](http-go.md) §5). Durations are
`Duration`, rounded to whole milliseconds; a negative one is `.invalidArgument` naming it. Counts
and windows are the C types' unsigned integers (`UInt64`, `UInt32`), so a negative one does not
compile. The options are judged where they are built: `validate()` builds them with every setter,
the limits and the TLS terms (which the library builds there, refusing verification with no anchor
with `.tls`) and runs the library's `_validate`, and `Client.init` and `Server.init` do the same, so
a refusal is `.configuration` naming the option. Present; `everyClientSettingIsOneTheLibraryTakes`,
`everyServerSettingIsOneTheLibraryTakes`, `theLibraryRefusesClientOptionsThatCannotWorkNamingTheOption`,
`theLibraryRefusesServerOptionsThatCannotWorkNamingTheOption`, `theLimitsAreValidatedWithTheOptions`,
`aNegativeDurationIsRefusedNamingIt`, `aHeadPastTheLimitIsRefused`,
`aRequestHeadPastTheLimitNeverReachesTheApplication`.

## 6. Which Foundation and Swift precedent each shape follows

| Shape | Follows | Declines | Why |
| --- | --- | --- | --- |
| the client | the Python and Rust `Client`: `request(method, url, headers:, body:) async throws -> Response`, and `open` for a body the caller writes | `URLSession.data(for: URLRequest)`, `bytes(for:)`, `upload(for:from:)` with a `URLRequest` built per call, a `URLSessionConfiguration` and a delegate; AsyncHTTPClient's `HTTPClientRequest` | the Python package is the API reference; a request value would be a second way to say the four arguments, and `URLRequest` carries what this client does not have (a cache policy, cookies, a timeout interval, redirects, `httpShouldHandleCookies`) |
| a method | swift-http-types' `HTTPRequest.Method`: a struct with a `rawValue` and static constants | its failable `init?(_:)`; `URLRequest.httpMethod: String?` | a string literal is taken as written so that the library's refusal names the method (`.encodeError`), and `HTTPMethod(token:)` is Python's check where the caller wants it earlier |
| a status | swift-http-types' `HTTPResponse.Status`: a struct with `code` and an integer literal | its precondition on a literal outside 0 to 999, `reasonPhrase` and `kind`; `HTTPURLResponse.statusCode: Int` and `localizedString(forStatusCode:)` | a status the library refuses is the library's to refuse (`.protocolError` from the respond, which spends the exchange as in every other package), not a trap; the library has no reason phrases; the three classifications are Python's and the C ABI's |
| `Fields` | swift-http-types' `HTTPFields`: an ordered, repeatable value type, a subscript for the first value and all of them by name (`values(_:)`, its `subscript(values:)`), the never-indexed flag (its `indexingStrategy` `.disallow`, `isSensitive` here) | `HTTPURLResponse.allHeaderFields` and `value(forHTTPHeaderField:)` (a dictionary that merges repeats); `HTTPField.Name` (names are the lowercased `String`s the library keeps); `ExpressibleByDictionaryLiteral` (a literal cannot refuse what the wire cannot carry; `try Fields([...])` with `KeyValuePairs` keeps the order and the repeats); its UTF-8 value strings | a dictionary cannot keep what a peer sent in the order it sent it (a `set-cookie` between two others); a field value's characters are ISO-8859-1 (RFC 9110 §5.5), as the Python, JavaScript and JVM packages read them, and `Data` carries any octets |
| `Response` | `URLSession.bytes(for:)`'s pair of a response and an `AsyncSequence` of its body: a struct of `status`, `version`, `headers` and `body`, which the caller closes | `HTTPURLResponse` (`statusCode`, `expectedContentLength` with -1 for none, `mimeType`, `textEncodingName`) | Python's names are the reference; the declared length is `UInt64?`, and the trailers are the body's, where the library keeps them, existing only once it ended |
| the body that arrives | an `AsyncSequence` of `Data` chunks as they were read (`URLSession.AsyncBytes` is one of bytes; AsyncHTTPClient's `HTTPClientResponse.Body` and Hummingbird's `RequestBody` are ones of buffers), `next()` by call, and a whole body under a cap the caller names: AsyncHTTPClient's `collect(upTo:)` as `read(max:)` (Python's name) | an unbounded read (`URLSession.data(for:)`, `Data(contentsOf:)`) | a chunk sequence loses nothing when a loop breaks; an unbounded read of a peer's body is the thing a bound exists to prevent (Python §9.2), so the cap is a required argument and nil says "none" by name |
| the body that is sent | Hummingbird's `ResponseBodyWriter`: `write(_:)` per part, `finish(_:)` with the trailing fields or none; `OpenRequest` the same for a request | `URLSession.uploadTask(withStreamedRequest:)` and its `InputStream`; a body as an `AsyncSequence` the library pulls (AsyncHTTPClient's `HTTPClientRequest.Body.stream`) | the head is sent with its status and fields at once, every write is the backpressure the caller waits on, and only `finish` can say "with these trailers" |
| the server | SwiftNIO's `NIOAsyncChannel`, whose inbound connections a loop pulls: `accept()` and `for try await exchange in server` | Hummingbird's `Router` and `Application`, a handler closure pushed each request | the Rust server is pull-style ([http.md](http.md) §7); a handler is one loop away (`App.swift` is one), and a push into a handler would put the library's accept queue, its backpressure, behind a callback |
| binding | `bindTCP("ip:port")`, `bindTLS`, `bindQUIC`, returning the `Address` bound | SwiftNIO's `ServerBootstrap.bind(host:port:)` with a name resolved and a `SocketAddress` | the library owns its listeners and its QUIC endpoint; it takes IP text and resolves no name |
| shutting down | `shutdown()`: stop accepting, let what is in flight finish (SwiftNIO's `shutdownGracefully`, swift-service-lifecycle's graceful shutdown) | Python's `close()` as the graceful end | `close()` releases a handle in every class of the package; the graceful end needs a name of its own |
| the peer's address | `Exchange.peer`, "ip:port" text | SwiftNIO's `SocketAddress` | the library hands out the text |
| TLS terms | Security's types: `SecCertificate` anchors, a `SecIdentity` or a chain and an exportable `SecKey`, PEM as an alternative (decision 0047, WeidaCore's terms) | `URLSessionDelegate`'s `URLAuthenticationChallenge` and `SecTrust` evaluation; swift-nio-ssl's `TLSConfiguration` | the library builds its own rustls configuration from material it is given; a trust evaluation callback would run inside the library's handshake |
| URLs | a `String` to the request, `HTTPURL` for the library's reading | Foundation's `URL` and `URLComponents` | `URL` accepts userinfo, any scheme and a relative reference, all of which this client refuses; `HTTPURL` is the reading the request uses, and a `URL`'s `absoluteString` is the text |
| durations | `Duration` | `TimeInterval` | the Swift concurrency's durations, as in every target |
| waiting | `async throws`, the task's cancellation as the timeout (`URLSession`'s `async` methods cancel their task when the calling task is cancelled) | a `timeoutInterval` | Swift has one cancellation idiom |

## 7. Transports and TLS

| Behaviour | Verdict |
| --- | --- |
| HTTP/1.1 over TCP, both roles | present; `ExchangeTests`, `CancelTests`, `PeerTests` |
| HTTP/2 over TLS by ALPN, both roles; HTTP/2 only (`.http2`); HTTP/1.1 over TLS (`.http1`) | present; `aRequestRunsOverEachProtocolWithTheSameCalls` (`https-alpn-http2`, `https-http2`, `https-http1`): a GET, a 256 KiB echo, a streamed response with trailers, a streamed upload with trailers, and the version and scheme the server saw |
| HTTP/3 over QUIC, both roles, with the same calls | present; `aRequestRunsOverEachProtocolWithTheSameCalls` (`quic-http3`), `serverTermsAsPEMAndAnchorsAsCertificatesServeHTTP3` |
| fifty requests on one HTTP/2 connection | present, warmed by one request first (B-394, §12); `fiftyRequestsShareOneHTTP2Connection` |
| a certificate of another authority is `.tls`; `verify: false` accepts any | present; `aCertificateOfAnotherAuthorityIsRefused`, `noVerificationAcceptsAnyCertificate` |
| the name checked is the host of the URL: a certificate for `localhost` and 127.0.0.1 is accepted under both hosts, one for `elsewhere.test` alone (`TLSMaterial.issue(name:)`) is refused under 127.0.0.1 (a second certificate, since a second loopback address does not answer on macOS) | present; `theNameCheckedIsTheHostOfTheURL` |
| a client certificate the server requires, as a `SecIdentity`, as PEM and as `SecCertificate`s with a `SecKey`; without it the request or the read of its body fails (TLS 1.3 reports the refusal after the handshake) | present; `aClientCertificateIsRequiredWhenTheServerRequiresOne` |
| anchors as PEM, as `SecCertificate`s, as a file read when the options are built (a missing one `.tls` naming it); client anchors as a file read when a bind starts (a missing one `.invalidArgument` naming it), with `.optional` client authentication | present; `anAnchorFileIsReadWhenTheOptionsAreBuilt`, `aClientAnchorFileIsReadWhenABindStarts`, `serverTermsAsPEMAndAnchorsAsCertificatesServeHTTP3` |
| server terms the library cannot use: no identity, an identity that is not PEM, client anchors that are not PEM, client certificates asked for with no client anchor, each `.tls` from `bindTLS` and `bindQUIC` | present; `aServerNeedsAnIdentityItCanUse`, `serverTermsThatAreNotPEMAreRefusedBeforeABindStarts` |
| h2c, HTTP/3 without TLS, `CONNECT`, a `101` | refused by the library: `.unsupported`, `.protocolError` ([http.md](http.md) §2); `connectIsAMethodAndIsRefusedNamingTheFeature`, `aSwitchOfProtocolsIsRefused` |
| a default trust store | absent, as in Python ([http-py.md](http-py.md) §5): which authorities a program trusts is its decision; the system's cannot be enumerated (decision 0047) |
| redirects, cookies, content decoding, proxies, UNIX sockets | absent by decision of the Rust library ([http.md](http.md) §2 to §4) |

## 8. Deliberate differences from the Python package

| Python | Swift | Why |
| --- | --- | --- |
| two surfaces: `weida_http` (asyncio) and `weida_http.sync` (blocking) | one: every method that waits is `async throws`, and concurrency is tasks | a blocking surface would block a thread of the cooperative pool ([mqtt-swift.md](mqtt-swift.md) §7); a case both Python suites have is one Swift test, and `test_surfaces.py`'s assertions about the two surfaces have no counterpart |
| a blocking call's `timeout=`, raising `Timeout` | the caller cancels the waiting task, which throws `CancellationError` | Swift has one cancellation idiom; `.timeout` is the library's `ETIMEOUT` alone |
| 19 exception classes, four also `ValueError` | one `HTTPError` with `code` and `kind` (§3) | Swift's errors are values of one type per domain; the class name is the `Kind`'s `rawValue`. Which kinds refuse a value the caller wrote (`.encodeError`, `.configuration`, `.invalidURL`, `.invalidArgument`) is in their documentation rather than a second hierarchy |
| `Method`, `Protocol`, `Url` | `HTTPMethod`, `HTTPProtocol`, `HTTPURL` | the Objective-C runtime's `Method` and `Protocol` and Foundation's `URL` are in every file that imports Foundation, and a type of the same name would be ambiguous there |
| `Method(token)`, `Status(code)` | `HTTPMethod(token:)`, `Status(code:)`, labelled | `HTTPMethod("GET")` and `Status(404)` are the literal's initializers (SE-0213), which take the value as written |
| `ClientOptions(...)` validated at construction | structs, validated by `validate()` and by `Client.init` and `Server.init` | an initializer that throws for a value a property can still be set to would check nothing; the refusal still precedes any request ([mqtt-swift.md](mqtt-swift.md) §7) |
| `headers=` a mapping, a list of pairs or `Fields` | `Fields?`, made from `KeyValuePairs` or pairs; a copy of `Fields` is an assignment (Python's `copy()`) | a type is a type; a Swift dictionary has no order |
| `body=` any bytes-like, never `str` | `Data?` | a `String` body does not compile, as Python refuses one |
| `Fields.get(name, default)`, `[]` raising `KeyError`, `get_all`, `in`, `len`, `raw()` | `fields[name]` (nil when none), `values(_:)`, `contains(_:)`, `count`, `fields` | swift-http-types' and Swift's collection idiom |
| `Response.body` and `Exchange.body` taken on first use | taken when the response or the exchange arrives, the response and the exchange dropped then; `Response` a struct | a property is clearer than a getter that may fail; the head is copied out anyway, so nothing else holds the response (as Go) |
| `read(None)` for no cap | `read(max: nil)` | the cap is required in both; nil is Swift's "none" |
| `Body.recv(timeout=)` returns `None` at the end | `next()` returns nil at the end, the sequence ends | an `AsyncIteratorProtocol`'s end is nil |
| `Exchange.respond_stream` | `respondStream` | Swift's spelling |
| `Server.close()` (graceful) and `drop()` | `shutdown()` and `close()` | `close()` releases a handle in every class of the package (§6) |
| `Address(host, port)`; `(host, port)` as a bind address | `Address`, its `description` the "ip:port" text; a bind takes the text alone | one spelling, which `Address.description` writes |
| `ClientTls(ca, identity=(chain_pem, key_pem), verify=)`, `ServerTls(identity, client_ca=path)` read at construction | `TLS` and `ServerTLS` with Security's types or PEM; `ServerTLS.clientAnchorFiles` read when a bind starts | decision 0047: Security's types, and PEM for what a caller holds as text; a struct cannot read at construction, and the error is the bind's, before it starts |
| `Context.sharing(other)` | — | a `Context` is shared by passing the reference |
| `fileno()` | — | refused (§2) |
| `async with` | `close()`, or release with the last reference | Swift has no `with`; a `defer` closes it |
| `__repr__` | `description` (`CustomStringConvertible`) on the values and handles | Swift's string conversion |
| durations in seconds (floats) | `Duration` | Swift's durations |
| `pickle`; the GIL; the Proactor fallback (`test_cancel.py`'s second parametrization); `library_path()` and the loader rule | — | no counterpart: a Swift error is a value, no task waits in C, Dispatch watches every descriptor, the archive is linked statically (README §2 rule 4 of the plans) |

What the target adds over Python, each from the C ABI or Swift (the JavaScript, JVM, BEAM and Go
packages' additions where they have them): `next()` by call on the asynchronous surface,
`HTTPError.Code` and its `description`, `Field.isSensitive` in `fields`, `Fields` initializers
from pairs and literals, `TLS.anchors` and `ServerTLS.clientAnchors` as `SecCertificate`s, an
identity as a `SecIdentity` or a `SecKey`, `Response.close()`, and the `code` of a failure.

A file that imports Network as well as `WeidaHTTP` writes `WeidaHTTP.TLS`: Network's recent SDKs
have a `TLS` of their own ([mqtt-swift.md](mqtt-swift.md) §7).

## 9. Test evidence

Every case of the Python suite has a Swift test, in the tier Python has it in (a request refused in
its op before it dials is unit, as in Python), except the rows of §8 that have no counterpart; the
Go suite's additions are here too. 131 tests: 69 unit, 62 integration.

**Client against the target's own server**, HTTP/1.1 (`ExchangeTests.swift`, 22, Python's
`test_asyncio.py` and `test_sync.py`): a plain request reading back head fields and body; a
megabyte posted and echoed with a request field returned; a response with no length read as chunks
ending with trailers, ended for good; a streamed upload carrying trailers (with an empty part), and
one without; a body past the cap and a declared length past it, refused with the cap recorded; no
cap by name; a negative cap; `read(max:)` after `next()` and a cap counting the taken chunks; a 404,
a `HEAD`; a 500 for an exchange nobody answers; a status the library refuses failing the respond
and spending the exchange, and one the ABI cannot carry refused before it; an exchange answered
once, with its head; fifty requests from fifty tasks; the shutdown ending the iteration and
refusing `accept`; a refused port as `.io` with its OS error; a client usable after a refusal and a
failure; connections reused and released by a body closed unread; a request head with repeated and
sensitive fields as the server sees it.

**Waits** (`CancelTests.swift`, 11, Python's `test_cancel.py` and the deadlines of `test_sync.py`):
a receive of a chunk cancelled three times losing nothing, and one whose task was cancelled leaving
the body to `read(max:)`; an accept cancelled three times and one of a task cancelled before it
began; a cancelled request leaving the client usable; a request abandoned and answered late while
the client serves on; a caller who stops waiting leaving the request running; a shutdown ending a
waiting iteration; a close ending a waiting accept, a waiting receive and a waiting request with
`.closed`; 200 requests in flight; 100 receives suspended while another server takes a request.

**All three protocols with the same calls** (`TLSTests.swift`, 10, Python's `test_tls.py`,
WeidaTestSupport's `TLSMaterial`: certificates made with the openssl command line, the identities
imported from PKCS#12 into memory, and the `elsewhere.test` certificate issued by the same
authority; compiled for macOS only, and skipped without openssl or before macOS 15): §7.

**Against scripted peers** (`PeerTests.swift`, 18, Python's `test_peer.py`; WeidaTestSupport's
`Peer` and a few lines): a chunked body with trailers, a chunked body arriving as the peer framed
it, an HTTP/1.0 close-delimited body, interim responses skipped, a `101` refused, repeated fields
in order, a response that is not HTTP, a connection dropping mid-body and before the head, a head
past the limit, the request line as the wire expects it; and, with a raw Network.framework client,
the server reading a plain request, HTTP/1.0, pipelined requests, a malformed request, a transfer
coding other than `chunked`, an oversized head, and the request head the application sees.

**Not ported**: `test_the_blocking_surface_speaks_https_too` and the other second-surface twins
(§8: one surface); `test_surfaces.py`, `test_load.py` and the pickle tests (§8: no counterpart);
the tests of a `TypeError` for an argument of the wrong type, which does not compile, and of
`timeout=` arguments (a cancelled task); `test_options_are_immutable` and the read-back of every
option, which a Swift struct makes a tautology (every option is instead one the library takes,
`everyClientSettingIsOneTheLibraryTakes`); `test_the_worker_threads_are_at_least_one`'s `1.5`.

## 10. Packaging

| Row | Verdict |
| --- | --- |
| The target links `libweida_full.a` through `CWeida`, as every target does; a program that imports `Weida`, `WeidaMQTT` and `WeidaHTTP` links the archive once | present; `WeidaCombination` imports them: `check.sh` checks it defines `weida_version` once and links no weida dynamic library, and runs it, printing `http <version>` beside `weida <version>` |
| One archive serves weida and http: `WeidaHTTP.version` is weida's | present; `theLibraryIsTheVersionWeidaReports`, the combination |
| The combination's http part needs no peer and no socket: a context shared by a client and a server, options validated, a URL parsed and a field judged by the library, a status classified, `CONNECT` and an ftp URL refused in their ops with their records read through the same archive, a server nobody bound shut down | present; `Sources/WeidaCombination/HTTPPart.swift` |
| One line in `Package.swift`'s `protocols` makes the product, the target, the test target and the combination's dependency; the CI job finds all of it with no edit | present; `.zeughaus-ci/swift-darwin-arm64.sh` unchanged |
| macOS 13 and up | present; the tests run on darwin-arm64 (the TLS suite from macOS 15, which imports PKCS#12 into memory) |
| iOS 16 and up, devices and the simulator | present for building and linking: `check.sh ios` builds the scheme `Weida-Package` with the target and its tests for both; absent for running, as for every target |
| A published release | the package's, as for every target ([weida-swift.md](weida-swift.md) §5); no target has a release of its own |

## 11. What is not mapped

| C ABI | Verdict |
| --- | --- |
| `weida_http_fields_insert`, `_remove`, `_len`, `_snapshot` | absent: `Fields` is Swift's value, which `set`, `remove` and `count` change and read; the library judges each field as it is added (`_append` on a scratch list), and a call builds the library's list with `_append` and `_append_sensitive` in order, which is what `_insert` would leave too (as in Go) |
| `weida_http_field_list_get`, `_count`, `_get_nth` | present as `Fields`' subscript and `values(_:)` over the copied-out list |
| `weida_http_chunk_len` | absent: `weida_http_chunk_data` writes the length |
| `weida_http_client_options_drop`, `_server_options_drop`, `_limits_drop`, `_tls_client_drop`, `_tls_server_drop`, `_text_drop`, the `_op_drop`s | present inside the methods that built them, on every path |
| `weida_http_last_error_*` | present inside `HTTPError(status:)` (§2) |
| `weida_http_poll` | refused (§2): Dispatch waits |

## 12. Findings in the library

- **B-394** ([BACKLOG](../BACKLOG.md)): requests that dial one origin at the same moment each make
  an HTTP/2 connection, and all but the first fail with `.reset` (code `0x5`, `STREAM_CLOSED`).
  Handled as the Python, JavaScript, JVM and Go packages do ([http-py.md](http-py.md) §10,
  [http-go.md](http-go.md) §12): `fiftyRequestsShareOneHTTP2Connection` warms the connection with
  one request first, and the fifty then share it. HTTP/1.1 is unaffected
  (`fiftyRequestsInFlightFromFiftyTasksAreEachAnswered` and `twoHundredRequestsInFlightAllFinish`
  are cold).
- **B-395**: `accept` on a server that was never bound does not end after the shutdown (it waits
  on, where a bound server's fails with `.connectionClosed`); the shutdown itself completes
  (`aServerNobodyBoundShutsDownAtOnce`). Not reachable with a server that has a listener; the tests
  of a server nobody bound end their accepts with a cancelled task instead
  (`anAcceptOfACancelledTaskLosesNothing` in `RequestTests`).

## 13. Sources

`Package.swift`; `crates/swift/weida/Sources/WeidaHTTP/` (`Library.swift`, `Errors.swift`,
`Values.swift`, `Options.swift`, `Client.swift`, `Body.swift`, `Server.swift`);
`crates/swift/weida/Tests/WeidaHTTPTests/`; `crates/swift/weida/Tests/WeidaTestSupport/`
(`TLSMaterial.issue(name:)`); `crates/swift/weida/Sources/WeidaCore/` (its `README.md`: the target
contract; `Wait.swift`, `Handle.swift`, `TLS.swift`, `Values.swift`);
`crates/swift/weida/Sources/WeidaCombination/HTTPPart.swift`;
`crates/weida-full-c/include/weida_http.h`; `crates/swift/weida/check.sh`, `develop.sh`;
[http-c.md](http-c.md), [../c/http.md](../c/http.md), [http-py.md](http-py.md),
[http-js.md](http-js.md), [http-jvm.md](http-jvm.md), [http-beam.md](http-beam.md),
[http-go.md](http-go.md), [mqtt-swift.md](mqtt-swift.md), [weida-swift.md](weida-swift.md),
[http.md](http.md). The precedents are the documented public APIs of Foundation (`URLSession`,
`URLRequest`, `HTTPURLResponse`, `URL`, `URLError.Code`), swift-http-types 1.x (`HTTPFields`,
`HTTPField`, `HTTPRequest.Method`, `HTTPResponse.Status`), SwiftNIO (`NIOAsyncChannel`,
`ServerBootstrap`, `SocketAddress`), AsyncHTTPClient, Hummingbird 2 and swift-service-lifecycle;
none is a dependency, and none is run here.
