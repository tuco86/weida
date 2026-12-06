# weida for Go (`crates/go/weida`, against the C ABI `libweida`) — feature parity

## 1. What a row means

The package is the root of one Go module, `git.doodleshnookie.net/tuco86/weida/crates/go/weida`
(package `weida`): cgo against `weida.h` with `libweida_full.a` linked statically
([decisions/0046](../decisions/0046-how-each-language-binds-libweida.md)), the archive every
package of the module links (§5). Its API mirrors the C ABI: one type per handle, one method
per function with the `weida_<type>_` prefix dropped and the rest in Go's spelling, and a
`context.Context` first on every method that waits. Its reference is therefore
[weida-c.md](weida-c.md): every row present there is present here unless a row below says
otherwise, and every row absent there is absent here for the same reason. This
document lists what the Go surface adds or changes. Verdicts are **present** (with the test),
**refused** (with the reason) or **absent** (with the reason); there is no "partial".

The module's layout: the root package `weida`; one package per protocol library, `weida/<p>`
(`<p>-go.md` each, as they arrive); `internal/`, the infrastructure they all share (handles,
waiting, errors, request queues, TLS terms, values; its `README.md` is the contract a package
follows, with the survey of the protocol headers); `internal/gen`, the generator of `include/`;
`internal/testkit`, the tests' helpers; `include/`, what the C compiler sees (§5); `cmd/`, the
QUIC smoke and the combination of every package; `check.sh`, the CI's check; `develop.sh`.

The tests are `weida_test.go` (the unit tier: in-process transport only, each test well under a
second), `identity_test.go` (the unit tier: key material in and out of an identity, no file or
socket) and `quic_test.go` and `mtls_test.go` (the integration tier, build tag `integration`:
QUIC on localhost); the shared code's are `internal/internal_test.go` and `internal/gen/gen_test.go`
(the unit tier) and `internal/wait_test.go` (the integration tier: waits and request queues over
pipes).
`cmd/weida-smoke` makes one QUIC round trip from a binary that carries the archive inside it;
`cmd/weida-combination` runs every package's part in one binary.
Measured on Go 1.27.3 on linux-amd64 and linux-arm64 (the `go-linux-*` jobs) and Go 1.27.4 on
darwin-arm64 (`develop.sh`), both tiers; the tests also under `-race` and
`GOEXPERIMENT=cgocheck2` on the workstation.

## 2. Types

| C ABI | Go (`weida`) | Verdict |
| --- | --- | --- |
| `weida_runtime_config` | `RuntimeConfig{WorkerThreads uint32; ShutdownTimeout time.Duration}`, turned into a handle by `NewRuntime`; `NewRuntime(nil)` takes weida's defaults, a config sets both fields | present; `TestARuntimeWithNoWorkerThreadsIsARuntimeFailure` |
| `weida_runtime` | `NewRuntime(*RuntimeConfig)`, `.Listener()`, `.Requester(*ClientTLS)`, `.Shutdown(ctx)` (consumes), `.Close()` | present; every round-trip test |
| `weida_trust` | `NewTrust()`, `.AddPin(fp) error`, `.AddAnchor(pem []byte) error`, `.AddAnchorFile(path) error`, `.AddAnchorCertificates(...*x509.Certificate) error` (their PEM goes to `AddAnchor`; none or a nil one is `ErrInval`) | present; `TestAMalformedPinIsAnInvalidFingerprint`, `TestAWrongPinIsUntrustedAndCarriesTheFingerprint`, `TestArgumentErrors`, `TestAnAnchorAcceptsTheDialledNameAndRefusesAnother`, `TestIdentityAndAnchorFilesReadBack` |
| `weida_identity` | `GenerateIdentity()`, `GenerateIdentityFor(names ...string)`, `IdentityFromPEM(cert, key []byte)`, `IdentityFromPEMFile(path)`, `IdentityFromPEMFiles(certChain, key)` (nothing is read until first use: a missing file is `ErrTLS` there), `IdentityFromTLS(tls.Certificate)` (the key an `*ecdsa.PrivateKey`, `*rsa.PrivateKey` or `ed25519.PrivateKey`, through PKCS#8), `.Fingerprint() (string, error)`, `.CertificatePEM()` and `.ToPEM()` (`[]byte`; `ToPEM` holds the key and the caller wipes it with `clear`), `.Certificates() ([]*x509.Certificate, error)`, `.TLSCertificate() (tls.Certificate, error)` | present; `TestARoundTripOverQUICWithAPinnedKey`, `TestToPEMReadsBackWithTheSameFingerprint`, `TestCertificatesAreTheIdentitysKey`, `TestGenerateIdentityForNamesTheCertificate`, `TestIdentityFromTLSTakesGosKeyTypes`, `TestASignerThatIsNotExportableNamesCase2`, `TestArgumentErrors`, `TestIdentityAndAnchorFilesReadBack` |
| `weida_client_tls`, `weida_server_tls` | `NewClientTLS(*Trust)`, `(*ClientTLS).SetIdentity(*Identity)`, `NewServerTLS(*Identity)`, `(*ServerTLS).RequireClient(*Trust)`, `.RequireAnyKey()`; the argument is copied, the last call wins, an empty trust fails the bind with `ErrTLS` | present; `TestAPinnedClientKeyIsAcceptedAndTheServerSeesItsKeyAndChain`, `TestAnAnonymousOrUnknownClientIsRefusedWithTLSAndNothingReachesTheServer`, `TestABindingThatRequiresClientsFromAnEmptyTrustDoesNotBind`, `TestAnyKeyExposesTheFingerprintAndTheChain`, `TestArgumentErrors` |
| `weida_pem` | not exposed: `CertificatePEM` and `ToPEM` copy it into a `[]byte` and drop it (which wipes it) in the same cgo call | refused: a Go caller needs the bytes, not a handle |
| `weida_transfer_meta` | `TransferMeta{ContentType string}`, turned into a handle per call; `""` sets no content type | present; `TestAStreamedRoundTripCarriesTheBodyAndTheContentType` |
| `weida_listener` | `(*Listener).BindQUIC(ctx, addr, *ServerTLS) (*Binding, error)`, `.BindInproc(bus) (*LocalBinding, error)`, `.Replier(path)` | present |
| `weida_binding`, `weida_local_binding` | `(*Binding).LocalAddr()`, `(*LocalBinding).Bus()`, each a `string`, `""` once closed | present |
| `weida_requester` | `(*Requester).Connect(ctx, url) error`, `.Request(ctx, body []byte) (*IncomingTransfer, error)` | present; `TestAStreamedRoundTripCarriesTheBodyAndTheContentType` |
| `weida_replier` | `(*Replier).Path()`, `.Accept(ctx) (*IncomingRequest, error)` | present; `TestTwoGoroutinesAcceptingOnOneReplierBothGetARequest` |
| `weida_incoming_request` | `(*IncomingRequest).Meta()`, `.TakeBody()`, `.Reply(ctx, *TransferMeta) (*OutgoingTransfer, error)` (consumes) | present; `TestASecondReplyIsClosed` |
| `weida_incoming_transfer` | `(*IncomingTransfer).Meta()`, `.Read(p) (int, error)` implementing `io.Reader` (`io.EOF` at the end), `.ReadContext(ctx, p)`, `.Collect(ctx, maxBytes uint64) (*Message, error)` (consumes) | present; `TestReadsOf3BytesReassembleTheBody`, `TestACollectOverItsCeilingIsLimitExceeded`, `TestAReplyDroppedUnfinishedReadsAsCanceled` (through `io.ReadAll`) |
| `weida_outgoing_transfer` | `(*OutgoingTransfer).Write(p) (int, error)` implementing `io.Writer`, `.WriteContext(ctx, p)`, `.Finish() (*Delivery, error)` (consumes) | present; `Write` writes all of `p`, the Go loop R3c leaves to the caller, and returns how much it wrote when it fails |
| `weida_delivery` | `(*Delivery).Delivered(ctx) error` (consumes) | present |
| `weida_incoming_meta` | `IncomingMeta`, a struct copied out at once: `Endpoint`, `ContentType`, `Topic`, `PeerFingerprint` as `*string`, `ContentLen`, `Sequence` as `*uint64`, `nil` when absent; `PeerChainDER [][]byte`, the certificates the peer presented, leaf first, `nil` when absent, and `PeerChain() ([]*x509.Certificate, error)`, which parses them on each call (`ErrTLS` when one does not parse, so copying the metadata never fails over a certificate) | present; `TestAPinnedClientKeyIsAcceptedAndTheServerSeesItsKeyAndChain`, `TestAnyKeyExposesTheFingerprintAndTheChain`, `TestAnAnchorAcceptsTheDialledNameAndRefusesAnother` |
| `weida_msg` | `Message{Payload []byte; Meta IncomingMeta}`, copied out at once and the C message dropped in the same call | present |
| the ops (`*_op`) | not exposed: a waiting method starts its op, waits, and drops it with `defer`, which cancels it only when it did not finish | refused: an op is the C caller's way to wait, not a value a Go caller needs |
| the `_fd` functions, `weida_poll` | not exposed: the package hands the descriptor to Go's netpoller (§4) | refused: a goroutine waits by blocking, not on a descriptor |
| `weida_version`, `weida_strerror` | `Version()`, `Code.String()` | present; `cmd/weida-smoke`, `TestAnUnknownCodeIsAnUnknownError` |

The conversions to Go's types follow [0047](../decisions/0047-key-material-in-the-language-packages.md):
an `*x509.CertPool` is refused as an anchor, since it cannot be enumerated (`AddAnchorCertificates`
takes the certificates themselves), and any other `crypto.Signer` is case 2 of the decision: a key
that never leaves its store needs a signer handle, which weida does not have yet, so
`IdentityFromTLS` returns `ErrInval` naming it.

Every handle type has `Close() error` (an `io.Closer`), which releases its handle at once; one
never closed is released by a `runtime.AddCleanup` once it is unreachable (Go's liveness is
exact: a value no live code uses is unreachable while the function that made it still runs, and
a goroutine parked on a handle keeps it alive). A call holds the handle's read lock for its C
call only; `Close` and the consuming methods take the write lock, so no call starts after the C
drop returned (R5), and a closed or consumed value answers every call with `ErrClosed` without
calling C. Closing a handle ends the waits parked on it, in any goroutine, with `ErrClosed`. The
handle is `internal.Handle`, shared by every package of the module. Present;
`TestClosingAReplierEndsAPendingAcceptWithClosed`.

## 3. Errors

`*Error` with `Code` (the positive R9 code as a `Code`), `Message` (the `Display` text, or the
code's description), and the thread-local record as `LossCause` (0 or one of `LossIdleTimeout`
.. `LossTransportError`), `Fingerprint` (`""` when absent), `Max` (`-1` when absent) and
`OSCode`. There is one sentinel per code, `ErrRuntime` .. `ErrTransport` for the 24 variants plus
`ErrAgain`, `ErrIntr`, `ErrInval`, `ErrClosed` and `ErrPanic`, and `(*Error).Is` matches equal
codes, so a caller writes `errors.Is(err, weida.ErrUntrusted)` and `errors.As` for the record.
A goroutine may move to another OS thread between two cgo calls, so every fallible function is
called through a C wrapper (`go_<name>`, generated in `include/weida_go.h`) that copies the
record into an `internal.Record` in the same cgo call. A string
argument with a NUL in it is `ErrInval`, where C would see it cut short; a nil `*ClientTLS`,
`*ServerTLS`, `*Trust` or `*Identity` argument is `ErrInval` too. Present;
`TestEveryCodeMatchesItsSentinel`, `TestAWrongPinIsUntrustedAndCarriesTheFingerprint`.

## 4. Waiting

| Behaviour | Verdict |
| --- | --- |
| No call blocks in C: every C call passes `timeout_ms = 0`, and a try or op wait that would block returns `EAGAIN` to the Go side | present by construction (`include/weida_go.h`) |
| The waiting goroutine parks in Go's netpoller: on `EAGAIN` the shared wait (`internal.Library.Wait`) duplicates the handle's readiness descriptor (`F_DUPFD_CLOEXEC`), opens it with `os.NewFile` (the descriptor is non-blocking, R11, so the file joins the netpoller), and retries the call in `SyscallConn().Read`'s callback each time the descriptor turns readable | present; `TestTwoGoroutinesAcceptingOnOneReplierBothGetARequest` and `TestClosingAReplierEndsAPendingAcceptWithClosed` wait until their goroutines are in `IO wait` inside it |
| Every park watches a duplicate of its own, so two goroutines waiting on one handle neither queue behind each other on the file's read lock nor share a read deadline; both wake on news, and the one that finds nothing parks again | present; `TestTwoGoroutinesAcceptingOnOneReplierBothGetARequest`, `TestTwoTakesOnOneHandleBothGetAnItem` |
| A context ends a wait: `context.AfterFunc` sets a read deadline in the past, the wait attempts once more and returns what that attempt yields when it succeeds (a result that arrived in that instant is not lost), `ctx.Err()` otherwise, and an op is dropped, which cancels it when it did not finish; the runtime stays usable. A deadline is the timeout | present; `TestARequestWhoseContextExpiresLeavesTheRuntimeAbleToShutDown`, `TestAnEndedContextEndsTheParkAndLosesNothing` |
| `Read` and `Write` without a context wait without bound | present by construction |
| Signals and `EINTR`: no thread waits in C, so `ErrIntr` never reaches a caller | present by construction |

## 5. Packaging

| Row | Verdict |
| --- | --- |
| Every package of the module links `libweida_full.a` statically (README §2 rule 4 of the plans: two Rust archives in one binary collide), and the linker takes each member once however many packages name it: the `c-abi-linux-*` jobs build it with `cargo rustc -p weida-full-c --lib --crate-type staticlib` (not one of the manifest's crate types: a third one failed the Windows debug links on the PDB) and hand it on in `lib-static/`, and the caller names its directory in `CGO_LDFLAGS=-L<dir>`; the module commits nothing machine-specific | present; `check.sh` fails when `ldd` (`otool -L` on macOS) of a binary of `cmd/` lists a weida library, or when the binary defines `weida_version` other than once |
| What it costs (below): a binary of weida alone grows by 0.19 to 0.28 MiB, 1.4 to 1.8 %, with `libweida_full.a` in place of `libweida.a`; the linker leaves out the protocols it does not use | measured on all three platforms, 2026-12-06 |
| The system libraries the archive needs are `cgo.go`'s `#cgo LDFLAGS`, what `cargo rustc -p weida-full-c --lib --crate-type staticlib -- --print native-static-libs` prints: Linux (amd64 and arm64) `-lgcc_s -lutil -lrt -lpthread -lm -ldl -lc`; macOS (arm64) `-liconv -lSystem -lc -lm`, without `-lSystem`, which cgo's link names already (the linker warned of the duplicate). The archive names no framework; Security and CoreFoundation come with Go's own `crypto/x509` | present; linux-amd64, linux-arm64 and darwin-arm64 link and run |
| The headers are inside the module: `include/` holds a copy of `weida.h` and of every `weida_<p>.h`, the go_ wrappers generated from each (`weida_go.h`, `weida_<p>_go.h`), and the hand-written `weida_go_core.h`; the root package takes `-I${SRCDIR}/include`, a protocol package `-I${SRCDIR}/../include`. `go run ./internal/gen` (also `go generate ./...`) writes them from the C crates' headers; `go run ./internal/gen -verify`, which `check.sh` runs, fails on a stale, missing or stray file, so a fetched module builds from what it carries | present; the `go-linux-*` jobs run the verify |
| The go command's build cache does not see a change of `include/` or of the archive (it tracks a cgo package's own directory only), so `check.sh` puts a checksum of both into `CGO_CFLAGS`, which rebuilds what uses them; a build by hand after such a change takes `go clean -cache` or `-a` | present by construction (`check.sh`) |
| The CI (`go-linux-amd64`, `go-linux-arm64`, through `build.sh`'s `go_check` and `check.sh`): the C smoke against `libweida_full`, `include/` verified, `gofmt`, `go vet` with and without the `integration` tag, `go test ./...` on a push and `go test -tags integration ./...` on the nightly and a release tag, every package found by `./...` so a new package needs no job edit, and the binaries of `cmd/` built, checked as above and run: the combination on every tier, the QUIC smoke on the nightly and a release tag | present |
| macOS | present on the workstation only: `develop.sh` builds `libweida_full.a` and runs `check.sh` on darwin-arm64, both tiers; no CI job builds or runs the package there (README §5 answer 7 of the plans) |
| Windows | absent: no Windows Go job, and the package waits on POSIX descriptors |
| The module is used by path or a `replace` directive | present; `develop.sh` and the jobs build in the checkout |
| A tagged Go module release | absent: no tag of this repository names the Go module |

**The measurement** (WP-70 step 1): `cmd/weida-smoke`, built against the release `libweida.a`
and against the release `libweida_full.a`, the program unchanged (Go 1.27.3 in the `go` image on
Linux, through `run_jobs` of `c-abi-linux-*` and `go-linux-*`; Go 1.27.4 on darwin-arm64):

| Platform, stripping | with `libweida.a` | with `libweida_full.a` | difference |
| --- | --- | --- | --- |
| linux-amd64, `strip --strip-all` | 15,963,984 B (15.22 MiB) | 16,185,168 B (15.44 MiB) | +221,184 B (0.21 MiB, 1.4 %) |
| linux-arm64, `strip --strip-all` | 14,466,416 B (13.80 MiB) | 14,663,056 B (13.98 MiB) | +196,640 B (0.19 MiB, 1.4 %) |
| darwin-arm64, `-ldflags='-s -w'` | 15,945,714 B (15.21 MiB) | 16,234,706 B (15.48 MiB) | +288,992 B (0.28 MiB, 1.8 %) |
| darwin-arm64, `strip` | 18,094,000 B (17.26 MiB) | 18,343,008 B (17.49 MiB) | +249,008 B (0.24 MiB, 1.4 %) |
| linux-amd64, not stripped | 23,693,784 B | 24,001,856 B | +308,072 B (0.29 MiB) |
| linux-arm64, not stripped | 23,370,336 B | 23,667,096 B | +296,760 B (0.28 MiB) |
| darwin-arm64, not stripped | 23,765,762 B | 24,106,882 B | +341,120 B (0.33 MiB) |

The archives themselves: `libweida.a` 67,324,512 B and `libweida_full.a` 107,512,920 B on
linux-amd64, 68,364,686 B and 109,518,874 B on linux-arm64, 48,161,264 B and 75,428,960 B on
darwin-arm64. The default of the plans stands: every package links the one archive. The
alternative (weida linking `libweida.a`, and a build tag `weida_full`, which every protocol
package would require, switching it) would save a program of weida alone about 0.2 MiB.

## 6. What is not mapped

Every pattern, stream, cursor and statistic the C ABI does not map yet is absent here exactly as
it is absent from the C ABI ([weida-c.md](weida-c.md) §5 to §7), and arrives when the ABI maps it.

The C ABI's *config* area is absent here: every row of [weida-c.md](weida-c.md) marked
(*config*), that is the rest of `RuntimeConfig`, `Limits`, `GuaranteeSet`, `ReconnectPolicy`,
the `TransferMeta` setters beyond the content type, `Requester::request_with`, the trace and
achieved getters and `OutgoingTransfer::trace`, `set_priority` and `expire_at`. This package
keeps its two configuration fields and the content type.

The C ABI's *refusals* area is absent here: the rows of [weida-c.md](weida-c.md) marked
(*refusals*), `IncomingRequest::refuse` with the `WEIDA_ERROR_CODE_*` constants and
`IncomingRequest::canceled`. A request is still declined only by dropping it, which answers
`NO_REPLY`.

The C ABI's *streams* area is absent here: the rows of [weida-c.md](weida-c.md) marked
(*streams*), `Requester::open` with `weida_reply_stream` and its `recv`. A request body is still
sent whole, as one buffer.

The C ABI's *stats* area is absent here: the rows of [weida-c.md](weida-c.md) marked
(*stats*), the connection statistics snapshot, the runtime's two counters, connection numbers
and the peer event queue.

The C ABI's *drain* area is absent here: the rows of [weida-c.md](weida-c.md) marked (*drain*),
`weida_runtime_drain` and its `weida_drained` report. A runtime still ends only by shutdown, which
is abortive.

The C ABI's *binding lifecycle* area is absent here: the rows of [weida-c.md](weida-c.md)
marked (*binding lifecycle*), a binding's close, hand-over and take-over with `weida_handoff`,
`weida_listener_bind_quic_socket`, `weida_binding_disconnect`, and relay serving
(`weida_listener_bind_relay`, `weida_listener_relay`, `weida_relay_request`,
`weida_binding_relay_events`). A QUIC binding still ends with its runtime's shutdown.

The C ABI's *local transports* area is absent here: the rows of [weida-c.md](weida-c.md)
marked (*local transports*), `weida_listener_bind_unix`, `weida_listener_bind_pipe` with
`weida_unix_binding` and `weida_pipe_binding`, and the local peer principal
(`weida_incoming_meta_peer_uid`, `_peer_gid`, `_peer_pid`, `_peer_sid`). A listener still
serves QUIC and in-process bindings only.

The sources and ALPN of the C ABI's *identity* area are absent here: `weida_trust_is_empty`,
the ALPN setters (`weida_client_tls_set_alpn`, `weida_server_tls_set_alpn`), the `_source` forms
of the TLS terms, `weida_identity_source`, `weida_trust_source`, their weak forms,
`weida_files_options`, and the event queue `weida_identity_events` with `weida_identity_event`.
TLS terms still take an identity and a trust as values, under `weida/0`.

Push/Pull, Pub/Sub, PAIR, SURVEY, BUS and RADIO/DISH of the C ABI's *patterns* area are absent
here: `weida_pusher`, `weida_puller`, `weida_publisher`, `weida_subscriber`, `weida_fan_out`,
`weida_topic_drops`, `weida_incoming_meta_gap`, `weida_paired`, `weida_surveyor`,
`weida_survey_run`, `weida_survey_answer`, `weida_respondent`, `weida_bus_member`, `weida_radio`,
`weida_segment`, `weida_segment_terms`, `weida_dish`, `weida_join_terms`, `weida_received`,
`weida_dish_drops`, `weida_incoming_meta_segment` and `weida_incoming_meta_layer`.

The C ABI's *cursors* area is absent here: `weida_transfer_meta_set_report`,
`weida_transfer_meta_set_report_mode`, `weida_incoming_meta_report`,
`weida_incoming_meta_report_mode`, `weida_incoming_meta_report_id`,
`weida_outgoing_transfer_cursors`, `weida_cursors`, `weida_cursor_set`,
`weida_incoming_transfer_reporter` and `weida_reporter`.

The C ABI's *flows* and *raw peers* areas are absent here: `weida_runtime_peer`, `weida_peer`,
`weida_listener_acceptor`, `weida_acceptor`, `weida_incoming`, `weida_consumer`,
`weida_credit_grant`, `weida_flow_meta`, `weida_flow`, `weida_incoming_flow`, `weida_datagram`
and `weida_path_stats`.

The C ABI's *swarm* area is absent here: `weida_runtime_swarm`, `weida_swarm`,
`weida_fetch_options`, `weida_fetch`, `weida_piece`, `weida_listener_seeder`, `weida_seeder`,
`weida_seed_session`, `weida_blob`, `weida_piece_list`, `weida_tree_hasher`, `weida_bits` and
`weida_blob_id_of`.

## 7. Sources

`crates/go/weida/` (`cgo.go`, `errors.go`, `runtime.go`, `reqrep.go`, `go.mod`, `check.sh`,
`develop.sh`, `weida_test.go`, `identity_test.go`, `quic_test.go`, `mtls_test.go`, `include/`,
`internal/` with its `README.md`, `internal/gen/`, `internal/testkit/`, `cmd/weida-smoke/`,
`cmd/weida-combination/`); `crates/weida-full-c/Cargo.toml`; `.zeughaus-ci/build.sh` (`c_abi`,
`go_check`), `.zeughaus-ci/go-linux-amd64.sh`, `.zeughaus-ci/go-linux-arm64.sh`;
[weida-c.md](weida-c.md); [docs/c/](../c/README.md);
[decisions/0046](../decisions/0046-how-each-language-binds-libweida.md).
