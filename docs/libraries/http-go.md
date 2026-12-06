# HTTP for Go (`crates/go/weida/http`, against the C ABI `libweida_http` and the Python package `weida_http`) — feature parity

## 1. What a row means

The package `http` of the Go module `git.doodleshnookie.net/tuco86/weida/crates/go/weida`
(imported as `.../crates/go/weida/http`, under a name of the caller's own since `net/http` has the
same one: `import whttp ".../http"`) is cgo over `weida_http.h`, linking the functions of
`libweida_http` from `libweida_full.a`, the archive every package of the module links
([weida-go.md](weida-go.md) §5): the HTTP/1.1, HTTP/2 and HTTP/3 client and server of
`crates/http/weida-http` for Go, over its C ABI ([http-c.md](http-c.md), [../c/http.md](../c/http.md)).
It has two references, and every row is read against both:

- the **C ABI**: every function of `weida_http.h` is mapped here or has a row in §11 saying why
  not;
- the **Python package** `weida_http` ([http-py.md](http-py.md)), which is the API reference: its
  classes, methods and options are here in Go's idiom (a `context.Context` first on every method
  that waits, `Close() error` on every handle type, `*Error` with sentinels and `errors.Is`, a
  struct for keyword arguments, `iter.Seq2` for streams, `io.Reader` and `io.Writer` where a body
  is one), and every deliberate difference is a row of §8.

Where the Go shape follows or declines a precedent of the standard library's `net/http`, §6 says
which and why. The protocol-level parity (versions, framing, transports, interop against hyper and
h3) is [http.md](http.md) and is not repeated. The JavaScript, JVM and BEAM packages
([http-js.md](http-js.md), [http-jvm.md](http-jvm.md), [http-beam.md](http-beam.md)) took the same
decisions where Go has the same reasons, and this document says where. Verdicts are **present**
(with the test), **refused** (with the reason) or **absent** (with the reason); there is no
"partial".

The infrastructure the package shares with the root package `weida` and the other protocol
packages (handles, waits in Go's netpoller, the record of a failure, the client TLS terms and
their builder, the PEM helpers, values crossing cgo) is `crates/go/weida/internal`; its
`README.md` is the package contract and [weida-go.md](weida-go.md) §2 to §5 describe it. It holds
here unless a row below says otherwise. The package follows the reference package
[mqtt-go.md](mqtt-go.md) in structure, conventions and test style.

The tests are in the package: 69 in the unit tier (`errors_test.go`, `values_test.go`,
`options_test.go`, `requests_test.go`: kinds, fields, methods, statuses, URLs, options, TLS terms,
contexts, closed handles, and what the library refuses in a request's op before it dials or in a
bind before it binds; no socket, no file) and 61 in the integration tier, build tag `integration`
(`exchange_test.go`, `cancel_test.go`, `tls_test.go`: the package's own client against its own
server on loopback, HTTP/1.1, HTTP/2 over TLS and HTTP/3 over QUIC, with certificates made by
`testkit.NewAuthority` in the test; `peer_test.go`, scripted peers on both sides; `header_test.go`,
which reads the header). No test has a time limit and none asserts a wall-clock bound
(`AGENTS.md`); go test's `-timeout` is the hang guard. A test acts on a wait only once
`testkit.UntilParked` saw it parked, and a peer withholds what the wait waits for until then, so
every cancellation outcome is certain. Measured on darwin-arm64 (`develop.sh`, both tiers: 130
passed, none skipped; again under `-race` and under `GOEXPERIMENT=cgocheck2`) and in the `go-linux-amd64` and `go-linux-arm64` jobs
(the unit tier, and both tiers with the tier forced to `ci`).

### 1.1 How the package is built

| File | What it holds |
| --- | --- |
| `cgo.go` | the package documentation, the cgo preamble (`-lweida_full` and the system libraries, `weida_http_go.h`), `Version`, `lib`, `rec`, `check` |
| `errors.go` | `Code` and its 19 constants, `Kind` and its 19, `Error`, one sentinel per code |
| `values.go` | `Fields` and `Field`, the method constants and `CheckMethod`, `Status`, `HTTPVersion`, `Protocol`, `ClientAuth`, `URL` and `ParseURL`, the default limits |
| `options.go` | `ClientTLS`, `ServerTLS`, `Limits`, `ClientOptions`, `ServerOptions` |
| `client.go` | `Context`, `Client`, `OpenRequest`, `Response` |
| `body.go` | `Body`, `BodyWriter`, `NoCap` |
| `server.go` | `Server`, `Exchange` |

Every fallible C function is called through its `go_http_<name>` wrapper of
`include/weida_http_go.h`, which passes `timeout_ms = 0` and copies the thread-local record of a
failure into Go's memory in the same cgo call. What a call hands out and the package only reads (a
response's and an exchange's head, a field list, a chunk, a URL, a bound address's text) is copied
into Go values in the call that made it and dropped. A value the package builds (fields, limits,
the TLS terms, the options) is built from all of its fields for the call that needs it and dropped
after it. Each value read through an out-pointer is read in a statement after the call that wrote
it (gcc on x86-64 reads an argument list in an order of its own, [mqtt-js.md](mqtt-js.md) §8).

## 2. Functions

| C ABI | Go (`http`) | Python | Verdict |
| --- | --- | --- | --- |
| `weida_http_context_owned`, `_drop` | `NewContext(workerThreads int)` (0 is one thread per logical CPU, a negative number `ErrInval`), `CurrentContext()` (always `ErrRuntime`), `(*Context).Close()` | `Context(worker_threads=)`, `Context.owned`, `Context.current()` | present; `TestAContextOwnsAReactor`, `TestTheWorkerThreadsAreAtLeastOne`, `TestTheAmbientReactorIsAbsent`, `TestAClosedContextRefusesWithClosed`, `TestAClientOutlivesItsContext` |
| `weida_http_client_new`, `_drop` | `NewClient(c *Context, *ClientOptions) (*Client, error)`: nil `c` is a context of the client's own, nil options the defaults; options built and validated first; `(*Client).Close()` | `Client(options, context=)` | present; `TestAClientAndAServerTakeOptionsOrNil`, `TestAClientAndAServerCanShareOneContext`, every round trip |
| `weida_http_client_request` and its op | `Request(ctx, method, url string, header *Fields, body []byte) (*Response, error)`: the op started, awaited and dropped on every path, which abandons an unfinished request | `await client.request(method, url, headers, body)` | present; `TestAPlainRequestReadsBackItsHeadFieldsAndBody`, `TestAMegabytePostedIsEchoedAndARequestFieldComesBack`, `requests_test.go` |
| `weida_http_client_open` and its op | `Open(ctx, method, url string, header *Fields) (*OpenRequest, error)` | `await client.open(...)` | present; `TestAStreamedUploadCarriesItsTrailersToTheServer`, `TestARefusedOpenIsRefusedAsARequestIs` |
| `weida_http_open_request_write`, `_finish`, `_finish_with_trailers` and their ops, `_drop` | `(*OpenRequest).Write(ctx, []byte) error`, `Writer(ctx) io.Writer` (one part per `Write`, for `io.Copy`), `Finish(ctx, trailers *Fields) (*Response, error)` (nil trailers is `_finish`), `Close()` | `request.write(data)`, `request.finish(trailers=)` | present; `TestAStreamedUploadCarriesItsTrailersToTheServer` (parts, an empty part, `io.Copy`, a write after the finish is `ErrConnectionClosed`), `TestAStreamedUploadWithoutTrailers` |
| `weida_http_response_status`, `_version`, `_fields`, `_take_body`, `_drop` | `Response{Status, Version, Header, Body}`: the head copied out when it arrived, the body taken at once and the response dropped (§6) | `Response.status`, `.version`, `.headers`, `.body` | present; `TestAPlainRequestReadsBackItsHeadFieldsAndBody`, `TestAStatusAndAMethodAreWhatThePeerWrote` |
| `weida_http_body_reader_chunk`, `_fd`, `_drop` | `(*Body).Next(ctx) ([]byte, error)` (a copy, never empty; `io.EOF` at the end and after it), `Chunks(ctx) iter.Seq2[[]byte, error]`, `Read([]byte)` (`io.Reader`), `Close()` | `async for chunk in body`, `sync` `Body.recv(timeout=)` | present; `TestABodyIsAStreamOfChunksEndingWithTrailers`, `TestTheBodyIsAnIOReaderThatLosesNoByte`, `TestAChunkedBodyArrivesAsTheChunksThePeerFramed`, `TestACanceledReceiveOfAChunkLosesNothing` |
| `weida_http_body_reader_collect` and its op | `(*Body).ReadAll(ctx, max uint64) ([]byte, error)`; `NoCap` is none, by name | `body.read(max)` (`None` no cap) | present; `TestABodyPastTheCapIsRefusedWithTheCapRecorded`, `TestADeclaredLengthPastTheCapIsRefusedBeforeAnythingIsRead`, `TestNoCapIsAskedForByName`, `TestAReadAllAfterSomeChunksCollectsTheRestAndLosesNoByte`, `TestACapCountsTheChunksAlreadyTaken` |
| `weida_http_body_reader_content_length` | `(*Body).ContentLength() (uint64, bool)`: read when the body is taken (the declared length; a take in flight lends the body away, so a later read could not see it) | `body.content_length` (`None` none) | present; `TestAPlainRequestReadsBackItsHeadFieldsAndBody`, `TestABodyIsAStreamOfChunksEndingWithTrailers` |
| `weida_http_body_reader_trailers` | `(*Body).Trailers() (*Fields, error)`: nil before the end and for a body that ended with none | `body.trailers` | present; `TestABodyIsAStreamOfChunksEndingWithTrailers`, `TestOurClientReadsAChunkedBodyWithTrailers` |
| `weida_http_chunk_data`, `_drop` | inside `Next` and `ReadAll`: copied into a `[]byte`, dropped (`_len` is not called: `_data` writes the length) | `bytes` | present by construction |
| `weida_http_server_new`, `_drop` | `NewServer(c *Context, *ServerOptions) (*Server, error)`, `(*Server).Close()` | `Server(options, context=)` | present; `TestAClientAndAServerTakeOptionsOrNil`, `TestAClosedHandleRefusesWithClosedAndClosingTwiceIsFine` |
| `weida_http_server_bind_tcp`, `_bind_tls`, `_bind_quic` and their ops, `weida_http_text` | `BindTCP(ctx, address string) (netip.AddrPort, error)`, `BindTLS(ctx, address, *ServerTLS)`, `BindQUIC(ctx, address, *ServerTLS)`: the port and the address text the op yields, as one `netip.AddrPort` | `await server.bind_tcp(address)` -> `Address(host, port)` | present; every round trip, `TestAnAddressThatIsNotIPAndPort`, `TestAServerNeedsAnIdentityItCanUse`, `TestTheShapeOfAnIdentityIsChecked` |
| `weida_http_server_accept`, `_fd` | `Accept(ctx) (*Exchange, error)` (`ErrConnectionClosed` once the shutdown began), `Exchanges(ctx) iter.Seq2[*Exchange, error]` (ends at the shutdown) | `await server.accept()`, `async for exchange in server` | present; `TestAnExchangeIsAnsweredOnce`, `TestShuttingTheServerDownEndsTheIterationAndRefusesAccept`, `TestACanceledAcceptLosesNothing`, `TestAServerShutDownUnderAWaitingIterationEndsIt` |
| `weida_http_server_close` and its op | `Shutdown(ctx) error` (`net/http`'s `Server.Shutdown`, §6) | `await server.close()` | present; `TestAServerNobodyBoundShutsDownAtOnce`, every test's `stop` |
| `weida_http_exchange_method`, `_scheme`, `_authority`, `_path`, `_version`, `_peer`, `_fields`, `_take_body`, `_take_responder`, `_drop` | `Exchange{Method, Scheme, Authority, Path, Version, Peer, Header, Body}`: the head copied out when it arrived, the body and the responder taken at once and the exchange dropped; `(*Exchange).Close()` | `Exchange` attributes, `.body` | present; `TestAnExchangeIsAnsweredOnce`, `TestTheRequestHeadIsWhatTheClientWrote`, `TestTheRequestHeadIsWhatARawClientWrote` |
| `weida_http_responder_respond_bytes` and its op | `(*Exchange).Respond(ctx, Status, header *Fields, body []byte) error` | `await exchange.respond(status, headers, body)` | present; every route of `app_test.go`, `TestAnExchangeIsAnsweredOnce`, `TestAStatusTheLibraryRefusesFailsTheRespondAndSpendsTheExchange` |
| `weida_http_responder_respond` and its op, `weida_http_responder_drop` | `(*Exchange).RespondStream(ctx, Status, header *Fields) (*BodyWriter, error)`; the responder is dropped once an answer's op ended, and by `Close` unanswered, which answers 500 | `exchange.respond_stream(...)`, `exchange.drop()` | present; `TestABodyIsAStreamOfChunksEndingWithTrailers`, `TestAnExchangeNobodyAnswersIsAnswered500` |
| `weida_http_body_writer_write`, `_finish`, `_finish_with_trailers` and their ops, `_drop` | `(*BodyWriter).Write(ctx, []byte) error`, `Writer(ctx) io.Writer`, `Finish(ctx, trailers *Fields) error`, `Close()` | `writer.write(data)`, `writer.finish(trailers=)` | present; `TestABodyIsAStreamOfChunksEndingWithTrailers`, `TestARequestRunsOverEachProtocolWithTheSameCalls` |
| `weida_http_fields_new`, `_append`, `_append_sensitive`, `_drop` | `Fields` (§5) judges each field it is given on a list of the library's (`Add`, `AddSensitive`, `Set`, `NewFields`), and a call that takes fields builds the library's list from it for that call | `Fields` | present; `TestTheLibraryJudgesWhatTheWireCannotCarry`, `TestEveryFormOfFieldsReachesTheLibrary` |
| `weida_http_field_list_len`, `_name_at`, `_value_at`, `_drop` | a received list (a head, trailers) copied into `*Fields` and dropped | `Fields` | present; `TestRepeatedFieldsArriveInOrder`, `TestTheRequestHeadIsWhatTheClientWrote` |
| `weida_http_url_parse`, `_scheme`, `_host`, `_port`, `_path_and_query`, `_authority`, `_drop` | `ParseURL(text) (URL, error)`: `URL{Scheme, Host, Port, PathAndQuery, Authority}`, a comparable value, `String()` | `Url(text)`, `Url.parse` | present; `TestAURLReadsBackItsPartsWithTheSchemesDefaultPort`, `TestAPortThatIsNotTheDefaultIsInTheAuthority`, `TestAnIPv6HostIsWithoutBracketsAndInBracketsInTheAuthority`, `TestAURLTheClientCannotRequestIsRefusedNamingTheRule`, `TestAURLIsAComparableValue` |
| `weida_http_status_is_informational`, `_is_success`, `_is_redirection` | `Status.IsInformational()`, `IsSuccess()`, `IsRedirection()` (false outside 100 to 999, which the library refuses); `NewStatus(code)` (`ErrProtocol` outside 100 to 999, `Status::new`) | `Status(code)`, its properties | present; `TestAStatusIsClassifiedByItsHundreds`, `TestAStatusOutsideThreeDigitsIsRefused` |
| `weida_http_tls_client_*` | `ClientTLS`, the module's `internal.TLSClient`: `RootCAs []*x509.Certificate`, `RootCAsPEM`, `RootCAFiles`, `Certificate *tls.Certificate` or `CertificatePEM` and `KeyPEM`, `InsecureSkipVerify`; built with `internal.BuildTLSClient` and copied by `_client_options_set_tls`. `ServerName` is `ErrInval`: the name is the URL's host | `ClientTls(ca, identity=, verify=)` | present; `tls_test.go`, `TestVerifyingWithNoAnchorIsRefusedWhereTheOptionsAreBuilt`, `TestNotVerifyingNeedsNoAnchor`, `TestAnchorsThatAreNotPEMAreRefusedWhenTheOptionsAreBuilt`, `TestTheTermsHaveNoServerName`, `TestTheShapeOfAnIdentityIsChecked` |
| `weida_http_tls_server_*` | `ServerTLS{Certificate *tls.Certificate` or `CertificatePEM` and `KeyPEM`, `ClientCAs []*x509.Certificate`, `ClientCAsPEM`, `ClientCAFiles`, `ClientAuth}`, built for each bind from `internal.IdentityPEM` and `internal.AnchorsPEM`, the files read by Go (the C ABI takes PEM) | `ServerTls(identity, client_ca=, client_auth=)` | present; `TestAClientCertificateIsRequiredWhenTheServerRequiresOne`, `TestServerTermsAsPEMAndAnchorsAsCertificatesServeHTTP3`, `TestAServerNeedsAnIdentityItCanUse`, `TestServerTermsThatAreNotPEMAreRefusedBeforeABindStarts` |
| `weida_http_limits_*`, `weida_http_client_options_*`, `weida_http_server_options_*`, `_validate` | `Limits`, `ClientOptions`, `ServerOptions` (§5), `(*ClientOptions).Validate()`, `(*ServerOptions).Validate()`, which build and validate them as `NewClient` and `NewServer` do | `Limits`, `ClientOptions`, `ServerOptions` (validated at construction) | present; `options_test.go` |
| `weida_http_version`, `weida_http_strerror` | `Version()`, `Code.String()` | `version()` | present; `TestTheLibraryIsTheVersionWeidaReports`, `TestEveryCodeMatchesItsSentinel`, `TestAnUnknownCodeIsAnUnknownError`, the combination |
| `weida_http_last_error_message`, `_os_code`, `_reason`, `_condition`, `_max` | not called by the package: the generated `go_http_<name>` wrapper reads them in the cgo call that failed, into the `*Error`'s `Message`, `OSCode`, `ReasonCode`, `Condition` and `Max` | read by `_errors.error` | present by construction; `TestAConnectToAPortNobodyListensOnFailsWithTheTransport`, `TestABodyPastTheCapIsRefusedWithTheCapRecorded`, `TestConnectIsAMethodAndIsRefusedNamingTheFeature`, `TestAnABICodeIsNotConfusedWithAnEarlierFailure` |
| the constants (R7) | `MethodGet` .. `MethodConnect` (untyped strings, `net/http`'s names), `StatusOK` .. `StatusNotImplemented` (the six of the header, `net/http`'s names), `HTTP11`, `HTTP2`, `HTTP3`, `ProtocolAuto` .. `ProtocolHTTP3`, `ClientAuthNone` .. `ClientAuthRequired`, `DefaultMaxHeadBytes` .. `DefaultMaxFrameSize`; the schemes as text | `Method.*`, `Status.*`, `Version`, `Protocol`, `ClientAuth`, `DEFAULT_MAX_*` | present; `TestTheNineMethodsAreTokens`, `TestTheSixStatusesAreTheLibrarys`, `TestTheEnumerationsAreTheLibrarysConstants`, `TestTheDefaultLimitsAreTheRustLibrarys` |
| the `_fd` functions, `weida_http_poll` | not exposed: a waiting goroutine parks in Go's netpoller on a duplicate of the handle's or the op's descriptor (§4) | `fileno()` | refused: a goroutine waits by blocking, not on a descriptor |
| the ops (`*_op`) | not exposed: a method starts its op, waits, and drops it with `defer` | `Op`, internal | refused: an op is the C caller's way to wait |

Every handle type (`Context`, `Client`, `OpenRequest`, `Body`, `BodyWriter`, `Server`, `Exchange`)
has `Close() error`, which releases its handle at once; a second `Close` does nothing, and one
never closed is released by `runtime.AddCleanup` once it is unreachable (an `Exchange` so released
answers 500, as Python's garbage-collected one). A call holds the handle's read lock for its C call
only and a closed handle answers `ErrClosed` without calling C; closing a handle ends the waits
parked on it, in any goroutine, with `ErrClosed`. `Response` holds no handle: its `Body` is the one
to close, as `net/http`'s. A test keeps what it uses referenced until it is done with it (Go's
liveness is exact). Present; `TestAClosedHandleRefusesWithClosedAndClosingTwiceIsFine`,
`TestAServerClosedUnderAWaitingAcceptEndsItWithClosed`,
`TestABodyClosedUnderAWaitingReceiveEndsItWithClosed`.

## 3. Errors

A failure is an `*Error`:

- `Code`: the library's positive code as a `Code` (`CodeIO` .. `CodeInvalidURL`, then the ABI's
  `CodeAgain`, `CodeIntr`, `CodeInval`, `CodeClosed`, `CodePanic`), whose `String()` is
  `weida_http_strerror`;
- `Kind`: what failed, **the name of the Python package's exception class for it** as a `Kind`
  constant (`KindIo`, `KindDecodeError`, `KindTls`, `KindTimeout`, `KindProtocolError`,
  `KindReset`, `KindConnectionClosed`, `KindTooLarge`, `KindInvalidUrl`, ...; `KindHttpError` for
  a code this package does not know);
- `Message`: the library's text (Python's `cause`), the code's description when it has none;
- `Condition`: the step of a `KindTimeout` (`the TCP connect`, `the response head`), the feature of
  a `KindUnsupported` (`CONNECT`), `""` otherwise;
- `OSCode`: the raw OS error of a `KindIo` (Python's `os_errno`), 0 otherwise;
- `ReasonCode`: the reset code of a `KindReset` (Python's `reason_code`; 0 is HTTP/2's `NO_ERROR`,
  a code of its own), -1 otherwise;
- `Max`: the cap of a `KindTooLarge`, the `max` the caller named (Python's `max`), -1 otherwise.

`errors.Is` matches an `*Error` against the sentinel of its code (`ErrIO` .. `ErrInvalidURL`,
`ErrAgain`, `ErrIntr`, `ErrInval`, `ErrClosed`, `ErrPanic`: one per code, the module's convention)
and against its `Kind`, which is an `error` for that purpose: Python's `except weida_http.Reset` is
`errors.Is(err, http.KindReset)`, its `except weida_http.HttpError` is `errors.As(err, &failure)`.
The classification is Python's `_errors._BY_NAME`: the 14 variants one to one (`Decode` is
`DecodeError`, `Encode` `EncodeError`, `Protocol` `ProtocolError`, `Closed` `ConnectionClosed`,
`InvalidUrl` `InvalidUrl`), and the ABI's `EAGAIN` `Timeout`, `EINTR` `Interrupted`, `EINVAL`
`InvalidArgument`, `ECLOSED` `Closed`, `EPANIC` `Panic`. So 18 kinds and the base: Python's family,
every name. The code constants are written with the header's `WEIDA_HTTP_E*`, so a constant the
library removes fails the build, and `TestEveryErrorConstantOfTheHeaderHasAKind` reads the header
and holds every constant to a kind and a sentinel, so one it adds fails the integration tier:
Python's check at import. Present; `errors_test.go` (all thirteen), `header_test.go`.

A caller's own wait giving up is not an `*Error`: the wait returns its context's error
(`context.Canceled`, `context.DeadlineExceeded`), the module's convention; `KindTimeout` for
`EAGAIN` exists for the classification's completeness, and no method returns it. A value the
package refuses itself (a string with a NUL in it, which names the argument, a negative duration,
nil server terms, an odd count of field pairs, a status no `uint16_t` holds, the shape of a TLS
identity, a `ServerName` in client terms) is `ErrInval` before anything reaches C. A refusal of the
library (a field the wire cannot carry, a URL, options, TLS material) is its own code and text.
Present; `TestAMethodAndAURLWithANulAreRefusedNotTruncated`, `TestANegativeDurationIsRefusedNamingIt`,
`TestTheShapeOfAnIdentityIsChecked`, `TestPairsAndACloneConvert`, `TestAnABICodeIsNotConfusedWithAnEarlierFailure`.

## 4. Waiting

| Behaviour | Verdict |
| --- | --- |
| No goroutine blocks in C: every C call passes `timeout_ms = 0`, and a call that would block parks in Go's netpoller on a duplicate of the descriptor of its handle (a body's, a server's) or of its op (`internal.Library.Wait`, `Library.Try`, `Take`; [weida-go.md](weida-go.md) §4) | present by construction; every integration test past its first `EAGAIN` |
| Every method that waits takes a `context.Context` first; when it ends the method attempts once more and returns that attempt's result when it succeeded, `ctx`'s error otherwise, and drops the op: a request is abandoned (its connection may be closed) and the client serves on, a write or a finish leaves its request or writer unusable, a `Shutdown` stops waiting and the close runs on. A deadline is the timeout (Python's `timeout=`) | present; `TestACanceledRequestLeavesTheClientUsable`, `TestARequestWhoseContextEndsIsAbandonedAndTheClientServesOn` |
| A receive whose context ends loses nothing: `Next` and `Accept` are takes that stay in flight in the library, and an item taken in the last attempt is the receive's result. No result is ever taken without being returned, so there is nothing to give back (`Handle.GiveBack` is for a pump into a channel, which this package has none of) | present; `TestACanceledReceiveOfAChunkLosesNothing`, `TestAReceiveWhoseContextEndsLeavesTheBodyToReadAll`, `TestACanceledAcceptLosesNothing`, `TestAnAcceptWhoseContextEndedLosesNothing`, `TestAnAcceptWithNoTimeToWaitLosesNothing` |
| Switching from `Next` or `Read` to `ReadAll` loses no byte: the collect takes what a gave-up take left in flight (the C ABI), and what a `Read` kept back of a chunk is the start of `ReadAll`'s result, under the same cap | present; `TestAReadAllAfterSomeChunksCollectsTheRestAndLosesNoByte`, `TestTheBodyIsAnIOReaderThatLosesNoByte` |
| The streams as iterators (`Body.Chunks`, `Server.Exchanges`, Python's `async for`): breaking out of the loop loses nothing; a body's ends at its end, a server's at the shutdown | present; `TestABodyIsAStreamOfChunksEndingWithTrailers`, `TestShuttingTheServerDownEndsTheIterationAndRefusesAccept`, `TestAServerShutDownUnderAWaitingIterationEndsIt` |
| A caller who stops waiting without ending the request's context leaves the request running (Python's `wait_for(shield(...))`) | present; `TestACallerWhoStopsWaitingLeavesTheRequestRunning` |
| Every method from any goroutine; many waits at once: 200 requests in flight with the server's own waits as many, and 100 receives parked while another server takes a request | present; `TestFiftyRequestsInFlightFromFiftyGoroutinesAreEachAnswered`, `TestTwoHundredRequestsInFlightAllFinish`, `TestAHundredTakesWaitingLeaveRoomForTheNext` |
| Closing a handle ends the waits on it with `ErrClosed` (B-403: as in JavaScript and the JVM, where Python and BEAM let such a wait outlive the drop) | present; `TestAServerClosedUnderAWaitingAcceptEndsItWithClosed`, `TestABodyClosedUnderAWaitingReceiveEndsItWithClosed` |

## 5. Values and options

| Python | Go | Verdict |
| --- | --- | --- |
| `Fields`: `add(name, value, sensitive=)`, `set`, `get`, `get_all`, `remove`, iteration, `len`, `in`, `[]`, `raw()`, `copy()`, `==`, a `repr` that redacts | `*Fields`: `Add`, `AddSensitive`, `Set`, `Get` (`(string, bool)`), `Values` (`net/http`'s name for `get_all`), `Remove` (`bool`), `All()` (`iter.Seq2[name, value]`), `Len`, `Has`, `List()` (`[]Field{Name, Value, Sensitive}`, Python's `raw()`), `Clone`, `Equal`, `String()` (`<redacted>`); `NewFields(name, value, ...)`; the zero value is empty and nil is no fields | present; `values_test.go` (`TestNamesAreCaseInsensitiveAndKeptLowercased` .. `TestASensitiveValueNeverPrints`) |
| a field value `str` (ISO-8859-1) or `bytes`, read as `str`, `raw()` the octets | a `string`, which holds any octets: no encoding to choose | present; `TestValuesAreOctets` |
| `Method(token)`, a `str` subclass, `EncodeError` for a non-token; the nine constants | a `string`; `CheckMethod(token)` (`ErrEncode`, Python's check); `MethodGet` .. `MethodConnect` | present; `TestTheNineMethodsAreTokens`, `TestANonTokenIsRefusedAsTheLibraryRefusesIt` |
| `Status(code)`, an `int` subclass | `Status`, an `int`; `NewStatus` | present (§2) |
| `Version` (`"HTTP/1.1"`, `"HTTP/2"`, `"HTTP/3"`) | `HTTPVersion`, whose `String()` spells them so | present; `TestAVersionIsSpelledAsProtoSpellsIt`. Renamed: `Version()` is the library's version in every package of the module |
| `Protocol`, `ClientAuth` (`IntEnum`s) | typed constants, the zero value the default (`ProtocolAuto`, `ClientAuthNone`) | present |
| the scheme `"http"`, `"https"` | the same text (`Exchange.Scheme`, `URL.Scheme`) | present |
| `Address(host, port)` | `netip.AddrPort` | present; `TestAnExchangeIsAnsweredOnce` reads the authority back from it |
| `Url` | `URL` (§2) | present |
| `DEFAULT_MAX_*` | `DefaultMaxHeadBytes`, `DefaultMaxFields`, `DefaultMaxChunkLine`, `DefaultMaxFrameSize` | present; `TestTheDefaultLimitsAreTheRustLibrarys` |

`ClientOptions`, `ServerOptions` and `Limits` are structs of Python's keywords as fields; the zero
value of every field is the library's default (Python's `None`). Durations are `time.Duration`,
rounded to whole milliseconds; counts and windows are the C types' unsigned integers. The library
refuses 0 for every count, window and bound but three, so 0 loses no value a caller could set
there; where 0 is a value of its own (`ClientOptions.IdleTimeout` and `MaxIdlePerOrigin`: keep no
idle connection; `ServerOptions.HeaderTimeout`, `IdleTimeout`, `CloseTimeout`) a negative value asks
for it, as `mqtt.ConnectOptions.KeepAlive` does ([mqtt-go.md](mqtt-go.md) §6), and elsewhere a
negative duration is `ErrInval`. The options are judged where they are built: `Validate()` builds
them with every setter, the limits and the TLS terms (which the library builds there, refusing
verification with no anchor with `ErrTLS`) and runs the library's `_validate`, and `NewClient` and
`NewServer` do the same, so a refusal is `ErrConfiguration` naming the option. Present;
`TestEveryClientSettingIsOneTheLibraryTakes`, `TestEveryServerSettingIsOneTheLibraryTakes`,
`TestTheLibraryRefusesClientOptionsThatCannotWorkNamingTheOption`,
`TestTheLibraryRefusesServerOptionsThatCannotWorkNamingTheOption`,
`TestTheLimitsAreValidatedWithTheOptions`, `TestANegativeDurationIsRefusedNamingIt`,
`TestAHeadPastTheLimitIsRefused`, `TestARequestHeadPastTheLimitNeverReachesTheApplication`.

## 6. Which `net/http` precedent each shape follows

| Shape | Follows | Declines | Why |
| --- | --- | --- | --- |
| the client | the Python and Rust `Client`: `Request(ctx, method, url, header, body) (*Response, error)` and `Open` for a body the caller writes | `http.Client.Do(*http.Request)` with a `Request` built per call, `http.NewRequestWithContext` | the Python package is the API reference; a request value and an `io.Reader` body would be a second way to say the four arguments, and `net/http`'s `Request` carries fields (`Host`, `Form`, `TLS`, redirects, cookies) this client does not have |
| a method | a `string` and untyped constants named `MethodGet` .. as `net/http`'s | Python's `Method`, a `str` subclass | Go's `net/http` takes a method as a string; `CheckMethod` is Python's check |
| a status | an `int` (`Status`) and the constants named `StatusOK` .. as `net/http`'s, the six of the header | `http.StatusText` | the library has no reason phrases; a status is three digits and its class |
| `Fields` | the Rust and Python `Fields`, with `net/http`'s `Header.Get` and `Header.Values` as method names | `http.Header` (`map[string][]string` of canonical names) | a map cannot keep what a peer sent in the order it sent it (a `set-cookie` between two others), canonicalizes rather than lowercases, and has no sensitive flag for a credential the header compression must not index |
| `Response` | `net/http`'s `Response`: a struct of `Status`, `Version` (`Proto`), `Header` and `Body`, and the caller closes `Body` | `Response.StatusCode` and `Proto` as names, `ContentLength` and `Trailer` as fields | Python's names (`status`, `version`) are the reference; the declared length and the trailers are the body's (`Body.ContentLength`, `Body.Trailers`), where the library keeps them, and trailers exist only once the body ended |
| the body that arrives | `io.ReadCloser`, as `Response.Body` and `Request.Body`: `Read` waits without a deadline and `Close` ends it; besides, `Next(ctx)`, `Chunks(ctx)` and `ReadAll(ctx, max)` | `io.ReadAll(body)` as the way to read a whole body | a `Read` has no context, so the chunk-by-call and the iterator take one, and lose nothing when it ends; a whole body is read under a cap the caller names (`NoCap` by name), which `io.ReadAll` does not have (Python §9.2) |
| the body that is sent | `Write(ctx, p)` per part, returning once it reached the connection, with `Writer(ctx) io.Writer` for `io.Copy`; `Finish(ctx, trailers)` | `http.ResponseWriter` (`Header()`, `WriteHeader`, `Write`, `http.Flusher`), an `io.Pipe` as a request body | the head is sent by `RespondStream` with its status and fields at once, every write is the backpressure the caller waits on, and only `Finish` can say "with these trailers" (`net/http`'s `Trailer` prefix fields are a convention of its own) |
| the server | Python's pull: `Accept(ctx)` and `for exchange, err := range server.Exchanges(ctx)` | `http.Handler`, `http.ServeMux`, `http.Server.Serve(net.Listener)` | the Rust server is pull-style ([http.md](http.md) §7); a handler is one loop away (`app_test.go` is one), and a push into a handler would put the library's accept queue, its backpressure, behind a callback |
| binding | `BindTCP(ctx, "ip:port")`, `BindTLS`, `BindQUIC`, returning the `netip.AddrPort` bound | `net.Listen` and `http.Server.Serve(listener)`, `ListenAndServeTLS(certFile, keyFile)` | the library owns its listeners and its QUIC endpoint; it takes IP text and resolves no name (`net.JoinHostPort` writes the text) |
| shutting down | `Server.Shutdown(ctx)`: stop accepting, let what is in flight finish | `http.Server.Close` as the graceful end | `net/http`'s own split: `Shutdown` is graceful, `Close` releases; here `Close` releases the handle, the module's convention |
| the peer's address | `Exchange.Peer`, `"ip:port"` text as `Request.RemoteAddr` | a `net.Addr` | the library hands out the text |
| TLS terms | `crypto/tls` and `crypto/x509` values: `*x509.Certificate` anchors, a `*tls.Certificate` identity, `ClientAuth` as `tls.Config.ClientAuth` names it, PEM as an alternative | `*tls.Config`, `*x509.CertPool` | the library builds its own rustls configuration from material it is given; a pool cannot be enumerated and a `tls.Config` holds callbacks the library cannot run (decision 0047) |
| URLs | a `string` to the request, `URL` for the library's reading | `*url.URL` | `net/url` accepts userinfo, any scheme and a relative reference, all of which this client refuses; `ParseURL` is the reading the request uses |
| durations | `time.Duration` | Python's seconds | Go's durations |

## 7. Transports and TLS

| Behaviour | Verdict |
| --- | --- |
| HTTP/1.1 over TCP, both roles | present; `exchange_test.go`, `cancel_test.go`, `peer_test.go` |
| HTTP/2 over TLS by ALPN, both roles; HTTP/2 only (`ProtocolHTTP2`); HTTP/1.1 over TLS (`ProtocolHTTP1`) | present; `TestARequestRunsOverEachProtocolWithTheSameCalls` (`https-alpn-http2`, `https-http2`, `https-http1`): a GET, a 256 KiB echo, a streamed response with trailers, a streamed upload with trailers, and the version and scheme the server saw |
| HTTP/3 over QUIC, both roles, with the same calls | present; `TestARequestRunsOverEachProtocolWithTheSameCalls` (`quic-http3`), `TestServerTermsAsPEMAndAnchorsAsCertificatesServeHTTP3` |
| fifty requests on one HTTP/2 connection | present, warmed by one request first (B-394, §12); `TestFiftyRequestsShareOneHTTP2Connection` |
| a certificate of another authority is `ErrTLS`; `InsecureSkipVerify` accepts any | present; `TestACertificateOfAnotherAuthorityIsRefused`, `TestNoVerificationAcceptsAnyCertificate` |
| the name checked is the host of the URL: a certificate for `localhost` and 127.0.0.1 is accepted under both hosts, one for `elsewhere.test` alone is refused under 127.0.0.1 (a second certificate, since a second loopback address does not answer on macOS) | present; `TestTheNameCheckedIsTheHostOfTheURL` |
| a client certificate the server requires, as a `tls.Certificate` and as PEM; without it the request or the read of its body fails (TLS 1.3 reports the refusal after the handshake) | present; `TestAClientCertificateIsRequiredWhenTheServerRequiresOne` |
| anchors as PEM, as `*x509.Certificate`, as a file read when the options are built (a missing one `ErrTLS` naming it) | present; `TestAnAnchorFileIsReadWhenTheOptionsAreBuilt`, `TestServerTermsAsPEMAndAnchorsAsCertificatesServeHTTP3` |
| server terms the library cannot use: no identity, an identity that is not PEM, client certificates asked for with no client anchor, each `ErrTLS` from `BindTLS` and `BindQUIC` | present; `TestAServerNeedsAnIdentityItCanUse`, `TestServerTermsThatAreNotPEMAreRefusedBeforeABindStarts` |
| h2c, HTTP/3 without TLS, `CONNECT`, a `101` | refused by the library: `ErrUnsupported`, `ErrProtocol` ([http.md](http.md) §2); `TestConnectIsAMethodAndIsRefusedNamingTheFeature`, `TestASwitchOfProtocolsIsRefused` |
| a default trust store | absent, as in Python ([http-py.md](http-py.md) §5): which authorities a program trusts is its decision |
| redirects, cookies, content decoding, proxies, UNIX sockets | absent by decision of the Rust library ([http.md](http.md) §2 to §4) |

## 8. Deliberate differences from the Python package

| Python | Go | Why |
| --- | --- | --- |
| two surfaces: `weida_http` (asyncio) and `weida_http.sync` (blocking) | one: every method that waits blocks its goroutine and takes a `context.Context` first, and concurrency is goroutines | a blocked goroutine is Go's future, as in [mqtt-go.md](mqtt-go.md) §7; a case both Python suites have is one Go test, and `test_surfaces.py`'s assertions about the two surfaces (coroutines, `timeout=` keywords, the shared value classes) have no counterpart |
| a blocking call's `timeout=`, raising `Timeout` | the context's deadline, returning its error | Go has one cancellation idiom; `KindTimeout` is the library's `ETIMEOUT` alone |
| 19 exception classes, four also `ValueError` | one `*Error` with `Code` and `Kind`, `errors.Is` on both (§3) | Go's errors are values; the class name is the `Kind`. Which kinds refuse a value the caller wrote (`EncodeError`, `Configuration`, `InvalidUrl`, `InvalidArgument`) is in their documentation rather than a second hierarchy |
| `ClientOptions(...)` validated at construction | a struct literal, validated by `Validate()` and by `NewClient`, `NewServer` | a struct literal cannot run code; the refusal still precedes any request |
| keyword arguments with `None` defaults | struct fields whose zero value is the default, a negative value for the three settings whose 0 is a value of its own (§5) | Go's idiom for options |
| `Response.body` and `Exchange.body` taken on first use | taken when the response or the exchange arrives, the response and the exchange dropped then | a field (`Response.Body`, as `net/http`'s) is clearer than a getter that may fail; the head is copied out anyway, so nothing else holds the response |
| `response.read(max)`, `async for chunk in response` on the response | on its body: `r.Body.ReadAll(ctx, max)`, `r.Body.Chunks(ctx)` | `net/http`'s `r.Body`; the body is the handle to close |
| `read(None)` for no cap | `ReadAll(ctx, NoCap)` | the cap is required in both; Go names "none" with a constant |
| `Body.recv(timeout=)` returns `None` at the end | `Next(ctx)` returns `io.EOF`, the iterator ends | `io.EOF` is Go's end of a stream |
| `Exchange.respond_stream` | `RespondStream` | Go's spelling |
| `Server.close()` (graceful) and `drop()` | `Shutdown(ctx)` and `Close()` | `net/http`'s names (§6) |
| `Version` | `HTTPVersion` | `Version()` is the library version in every package of the module |
| `Address(host, port)` | `netip.AddrPort` | Go's value for an address and a port |
| `(host, port)` as a bind address | `"ip:port"` text only | `net.JoinHostPort` writes it; one spelling |
| `headers=` a mapping, a list of pairs or `Fields`; `body=` any bytes-like, never `str` | `*Fields` (`NewFields(pairs...)`), `[]byte` | a type is a type; a `str` body does not compile |
| `ServerTls(client_ca=path)` read at construction | `ServerTLS.ClientCAFiles`, read when a bind starts | a struct literal cannot read; the error is the bind's, before it starts |
| `Context.sharing(other)` | — | a `*Context` is shared by passing the pointer |
| `fileno()` | — | refused (§2) |
| `async with` | `defer x.Close()` | the Go idiom |
| `__repr__` | `String()` on the values and handles | Go's `fmt.Stringer` |
| `pickle`; the GIL; the Proactor fallback (`test_cancel.py`'s second parametrization); `library_path()` and the loader rule | — | no counterpart: a Go error is a value, no goroutine waits in C, Go's netpoller watches every descriptor, the archive is linked statically |

What the package adds over Python, each from the C ABI or Go: `Body.Read` (`io.Reader`),
`OpenRequest.Writer` and `BodyWriter.Writer` (`io.Writer`), `Code` and `Code.String`,
`Fields.List` with the sensitive flag, `ClientTLS.RootCAs` and `ServerTLS.ClientCAs` as
certificates, `Certificate` as a `tls.Certificate`.

## 9. Test evidence

Every case of the Python suite has a Go test, in the tier Python has it in (a request refused in
its op before it dials is unit, as in Python), except the rows of §8 that have no counterpart. 130
tests: 69 unit, 61 integration.

**Client against the package's own server**, HTTP/1.1 (`exchange_test.go`, Python's
`test_asyncio.py` and `test_sync.py`): a plain request reading back head fields and body; a
megabyte posted and echoed with a request field returned; a response with no length read as chunks
ending with trailers, ended for good; a streamed upload carrying trailers (with an empty part and
`io.Copy`), and one without; a body past the cap and a declared length past it, refused with the
cap recorded; no cap by name; `ReadAll` after `Next`, a cap counting the taken chunks, and the
`io.Reader` losing no byte between `Read`, `Next` and `ReadAll`; a 404, a `HEAD`; a 500 for an
exchange nobody answers; a status the library refuses failing the respond and spending the
exchange; an exchange answered once, with its head; fifty requests from fifty goroutines; the
shutdown ending the iteration and refusing `Accept`; a refused port as `Io` with its OS error; a
client usable after a refusal and a failure; connections reused and released by a body closed
unread; a request head with repeated and sensitive fields as the server sees it.

**Waits** (`cancel_test.go`, Python's `test_cancel.py` and the deadlines of `test_sync.py`): a
receive of a chunk canceled three times losing nothing, and one whose context ended leaving the
body to `ReadAll`; an accept canceled three times and one whose context ended before it began; a
canceled request leaving the client usable; a request abandoned and answered late while the client
serves on; a caller who stops waiting leaving the request running; a shutdown ending a waiting
iteration; a close ending a waiting accept and a waiting receive with `ErrClosed`; 200 requests in
flight; 100 receives parked while another server takes a request.

**All three protocols with the same calls** (`tls_test.go`, Python's `test_tls.py`, certificates
made by `testkit.NewAuthority` and, for `elsewhere.test`, by the test from the same authority): §7.

**Against scripted peers** (`peer_test.go`, Python's `test_peer.py`; a `net` listener or
connection and a few lines): a chunked body with trailers, a chunked body arriving as the peer
framed it, an HTTP/1.0 close-delimited body, interim responses skipped, a `101` refused, repeated
fields in order, a response that is not HTTP, a connection dropping mid-body and before the head, a
head past the limit, the request line as the wire expects it; and, with a raw client, the server
reading a plain request, HTTP/1.0, pipelined requests, a malformed request, a transfer coding other
than `chunked`, an oversized head, and the request head the application sees.

**Not ported**: `test_the_blocking_surface_speaks_https_too` and the other second-surface twins
(§8: one surface); `test_surfaces.py`, `test_load.py` and the pickle tests (§8: no counterpart);
the tests of a `TypeError` for an argument of the wrong type, which does not compile, and of
`timeout=` arguments (a context); `test_the_worker_threads_are_at_least_one`'s `1.5`.

## 10. Packaging

| Row | Verdict |
| --- | --- |
| The package links `libweida_full.a` with the module's system libraries ([weida-go.md](weida-go.md) §5); a binary that imports `weida`, `mqtt` and `http` links the archive once | present; `cmd/weida-combination` imports them: `check.sh` checks it needs no weida shared library and defines `weida_version` once, and runs it |
| One archive serves weida and http: `http.Version()` is `weida.Version()` | present; `TestTheLibraryIsTheVersionWeidaReports`, the combination |
| The combination's http part needs no peer and no socket: a context shared by a client and a server, options validated, a URL parsed and a field judged by the library, a status classified, `CONNECT` and an `ftp` URL refused in their ops with their records read through the same archive, a server nobody bound shut down | present; `cmd/weida-combination/http.go` |
| The CI: `go-linux-amd64` and `go-linux-arm64` find the package by `./...` (no job names it), vet it with and without the `integration` tag, run its unit tier on a push and both tiers on the nightly and a release tag | present; `crates/go/weida/check.sh` |
| macOS | present on arm64 by hand: `develop.sh`, both tiers; no job runs it there (README §5 answer 7 of the plans) |
| Windows | absent: no Windows Go job, and the waits are on POSIX descriptors |
| A tagged module release | the module's: `publish-go` releases the module with every package in it ([weida-go.md](weida-go.md), "Publishing"), present there as a dry run; no package has a release of its own |

## 11. What is not mapped

| C ABI | Verdict |
| --- | --- |
| `weida_http_fields_insert`, `_remove`, `_len`, `_snapshot` | absent: `Fields` is Go's list, which `Set`, `Remove` and `Len` change and read; the library judges each field as it is added (`_append`), and a call builds the library's list with `_append` and `_append_sensitive` in order, which is what `_insert` would leave too |
| `weida_http_field_list_get`, `_count`, `_get_nth` | present as `Fields.Get` and `Values` over the copied-out list |
| `weida_http_client_options_drop`, `_server_options_drop`, `_limits_drop`, `_tls_client_drop`, `_tls_server_drop`, `_text_drop`, the `_op_drop`s | present inside the methods that built them, on every path |
| `weida_http_last_error_*` | present inside the `go_http_` wrappers (§2) |
| `weida_http_poll` | refused (§2): the netpoller waits |

## 12. Findings in the library

- **B-394** ([BACKLOG](../BACKLOG.md)): requests that dial one origin at the same moment each make
  an HTTP/2 connection, and all but the first fail with `KindReset` (code `0x5`, `STREAM_CLOSED`).
  Handled as the Python, JavaScript and JVM packages do ([http-py.md](http-py.md) §10,
  [http-jvm.md](http-jvm.md) §12): `TestFiftyRequestsShareOneHTTP2Connection` warms the connection
  with one request first, and the fifty then share it. HTTP/1.1 is unaffected
  (`TestFiftyRequestsInFlightFromFiftyGoroutinesAreEachAnswered` and
  `TestTwoHundredRequestsInFlightAllFinish` are cold).
- **B-395**: `accept` on a server that was never bound does not end after the shutdown (it waits on,
  where a bound server's fails with `ErrConnectionClosed`); the shutdown itself completes
  (`TestAServerNobodyBoundShutsDownAtOnce`). Not reachable with a server that has a listener; the
  tests of a server nobody bound end their accepts with a context instead
  (`TestAnAcceptWithNoTimeToWaitLosesNothing`).

## 13. Sources

`crates/go/weida/http/` (`cgo.go`, `errors.go`, `values.go`, `options.go`, `client.go`, `body.go`,
`server.go`, the tests); `crates/go/weida/internal/` (its `README.md`: the package contract;
`wait.go`, `handle.go`, `tls.go`, `values.go`, `testkit/`); `crates/go/weida/include/weida_http.h`
and `weida_http_go.h`; `crates/go/weida/cmd/weida-combination/`; `crates/go/weida/check.sh`,
`develop.sh`; [http-c.md](http-c.md), [../c/http.md](../c/http.md), [http-py.md](http-py.md),
[http-js.md](http-js.md), [http-jvm.md](http-jvm.md), [http-beam.md](http-beam.md),
[mqtt-go.md](mqtt-go.md), [weida-go.md](weida-go.md), [http.md](http.md).
