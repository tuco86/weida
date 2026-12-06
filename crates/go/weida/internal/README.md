# crates/go/weida/internal

The infrastructure every package of the Go module shares: the root package `weida` and the
protocol packages `weida/<p>` (mqtt, nats, amqp, nng, zmq, http), each a cgo package over its
library's functions in the one `libweida_full.a` (README §2 rule 4 of the plans). Importable by
the module's packages only (Go's `internal/` rule). [weida-go.md](../../../../docs/libraries/weida-go.md)
is the user's side; this file is the contract a package follows.

| Path | What |
| --- | --- |
| `record.go` | `Record` (the C record of a failure), `Failure`, `Library` (`Check`, `Fail`, `Closed`, `Inval`), the ABI codes `EAGAIN` .. `EPANIC` |
| `handle.go` | `Handle`: `Track`, `Call`, `CallAll`, `Consume`, `Close`, `Closed`, `Attach`, `GiveBack`, `OpStarted` |
| `wait.go` | `Library.Wait` (ops), `Library.Try` (tries), `Take` (tries with give-back), `Library.Access` (plain calls an op holds), `Seq` (streams as iterators) |
| `queue.go` | `Queue`, `NewQueue`, `Serve`, `Fail`, `Cause`: request queues |
| `tls.go` | `TLSClient`, `TLSClientFuncs`, `Library.BuildTLSClient`, `AnchorsPEM`, `IdentityPEM` |
| `values.go` | `CString`, `CStringArg`, `OptCString`, `CStrings`, `Free`, `FreeAll`, `BytesIn`, `String`, `OptString`, `Bytes`, `List`, `Millis`, `OptMillis`, `Micros` |
| `gen/` | the generator of `../include/` (below) |
| `archive/` | the archives a release carries: `Asset`, `Tag`, `ParseSums`, `Pinned` (its `SHA256SUMS`, empty but on the commit a module tag names), `ModuleVersion`, `Fetch`, `LinkFile`; `cmd/weida-fetch` runs it ([weida-go.md](../../../../docs/libraries/weida-go.md), "Packaging") |
| `release/` | the publish-go job's tool (`pack`, `proxy`), run by `publish.sh` beside `go.mod`; never part of a program built with the module. The forge release itself is `crates/forge-release`, shared with publish-swift |
| `testkit/` | test helpers: `Must`, `Must2`, `Async`, `Await`, `Result`, `UntilParked`, `Authority` |
| `../include/` | what the C compiler sees: copies of `weida.h` and every `weida_<p>.h`, each library's generated `weida[_<p>]_go.h`, and the hand-written `weida_go_core.h` |

## A package

A protocol package is a directory `crates/go/weida/<p>/` (package `<p>`, imported as
`git.doodleshnookie.net/tuco86/weida/crates/go/weida/<p>`). Nothing in `.zeughaus-ci/`, `check.sh`
or `develop.sh` names it: `./...` finds it.

| File | What |
| --- | --- |
| `cgo.go` | the package doc, the cgo preamble below, `Version()` (`<prefix>_version`), `lib`, `rec`, `check` |
| `errors.go` | `Code` (its `String` is `<prefix>_strerror`), the library's codes in its R9 order and the five ABI codes, `Error`, `(*Error).Is`, one sentinel per code, the `Library.Error` function |
| the API | one type per handle, `context.Context` first on every method that waits, `Close() error` on every handle type |
| `*_test.go` | the unit tier: no sockets, files, processes or clock waits beyond the in-process transports |
| `*_test.go` with `//go:build integration` | the integration tier: sockets, peers, a real clock |
| `../cmd/weida-combination/<p>.go` | its part of the combination (below) |
| `../../../../docs/libraries/<p>-go.md` | its parity document |

The preamble, the same in every package but for the library:

```go
/*
#cgo CFLAGS: -I${SRCDIR}/../include
#cgo linux LDFLAGS: -lweida_full -lgcc_s -lutil -lrt -lpthread -lm -ldl -lc
#cgo darwin LDFLAGS: -lweida_full -liconv -lc -lm
#include "weida_mqtt_go.h"
*/
import "C"

var lib = &internal.Library{Name: "weida_mqtt", Error: failure}

func rec(e *internal.Record) *C.weida_go_error { return (*C.weida_go_error)(unsafe.Pointer(e)) }

func check[S ~int | ~int32](rc S, e *internal.Record) error { return lib.Check(int(rc), e) }
```

Every package names the same archive and the same system libraries (root `cgo.go` says where they
come from); the linker takes each member of the archive once however many packages name it.

## Calling C

- **cgo gives each package its own C types.** Nothing in `internal` takes another package's C
  type: pointers cross as `unsafe.Pointer` or as a type parameter (`internal.CString[C.char](lib,
  s)` returns the caller's `*C.char`), lengths as Go integers, the record as `*internal.Record`,
  which `rec` converts.
- **The wrappers.** A fallible function is called through `C.go_<p>_<name>` (root: `go_<name>`),
  generated in `../include/weida_<p>_go.h` for every `int` function of the header but `_poll`. It
  calls the function and, when it fails, copies the thread-local record into the `Record` in the
  same cgo call (a goroutine may change threads between two cgo calls). `timeout_ms` is pinned
  to 0 except in a `_set_` function: the Go side never blocks in C. A getter that returns a value
  (an enum, a count, -1 for none) is called directly, not through its wrapper.
- **Call, check, read.** Call the C function in a statement of its own, check its status, then
  read what it wrote: `rc := C.go_x(p, &out, rec(&e)); if err := check(rc, &e); err != nil {...};
  use(out)`. Never in one C expression (`g(f(&out), out)`): gcc on x86-64 reads `out` first.
  Go's own argument order is defined, so `internal.String(C.f(p, &n), n)` is not this case, but
  the statement form is the one to write.
- **Every status goes through `check`** (`Library.Check`), which frees the strings the record
  holds; a status ignored leaks them.

## Errors

`Library.Error` is the package's function from an `internal.Failure` to its own `*Error`, whose
fields are the ones its library's record has (below), `Message` the failure's or, when empty, the
code's `String()`. `(*Error).Is` matches an `*Error` of the same code, so a caller writes
`errors.Is(err, mqtt.ErrProtocol)`. `lib.Fail(code, message)` is an error the Go side finds
itself (a NUL in a string, a nil argument); `lib.Closed()` and `lib.Inval()` are ECLOSED and
EINVAL. The root package's `errors.go` is the reference.

## Handles

A Go value embeds an `internal.Handle` (`type Client struct{ h internal.Handle }`) and hands its
C pointer to `internal.Track(v, &v.h, unsafe.Pointer(p), drop)` once it has one. `h.Call` runs a
C call under the read lock (`-ECLOSED` without calling C once closed), `h.Consume` a consuming
one (R6) under the write lock, `h.Close` drops once and ends every wait parked on it.
`internal.CallAll` locks an array of handles in address order (mqtt's subscriptions). A value
never closed is dropped by `runtime.AddCleanup` once unreachable; Go's liveness is exact, so a
test keeps the values it needs referenced (`runtime.KeepAlive`, a struct field) until it is done
with them, and a goroutine parked on a handle keeps it alive. `h.Attach(&other.h)` makes another
handle live and die with this one (a request queue with the connection it serves); an attached
handle whose value refers back is a cycle the cleanup never frees.

## Waiting

- **An op** (`_op_fd`, `_op_wait(op, 0, outs...)`, `_op_drop`): start it under the owner's
  `Call`, `defer C.<op>_drop(op)`, then `lib.Wait(ctx, &owner.h, fd, wait)`. Closing the owner
  ends the wait with `ErrClosed`; ctx ends it with `ctx.Err()` after one last attempt, so a
  result that arrived in that instant is returned rather than dropped with the op.
- **A try** (a receive, an accept, a queue's recv): `lib.Try(ctx, &v.h, fd, try)`, both given
  the handle's pointer under its read lock; `internal.Take` is the same for a take with a result.
  The descriptor is whichever readiness function the handle has: `_fd`, `_recv_fd` (nng's
  sockets and contexts) or `_events_fd` (amqp's links and sessions, for both of their takes).
  Each park watches a duplicate of the descriptor of its own, so goroutines waiting on one handle
  neither queue behind each other nor share a deadline, and a stale wake (R11) only tries again.
- **A result taken but not handed on** (a pump into a channel whose reader went away) goes back
  with `h.GiveBack(v)`: the next `Take` on the handle returns it first, and every take parked on
  the handle tries again at once (no descriptor turns readable for it). A stream exposed as an
  iterator (`internal.Seq`) never needs it: the loop body owns what it was handed.
- **A plain call an op holds** (zmq's socket accesses, amqp's link accessors: `-EAGAIN` while an
  op in flight holds the handle, no descriptor, B-402): `lib.Access(ctx, &v.h, call)`. Mark each
  op the package starts on the handle with `ended := v.h.OpStarted()` and call `ended()` when it
  was waited on or dropped; Access waits for those, and for one it cannot see retries after 1 to
  10 ms.
- **"Not yet" is `-EAGAIN` without an errno name.** Every wait and `Access` tries again on it.
  libweida_zmq's own EAGAIN (an expired `ZMQ_RCVTIMEO` or `ZMQ_SNDTIMEO`, a `ZMQ_DONTWAIT` call
  that found nothing, a lagging monitor) carries libzmq's errno name, which its generated record
  copies (`<p>_go_record` copies the record of `-EAGAIN` where the library sets an errno name),
  and ends the wait or the access as the failure it is, with `Failure.Errno` `"EAGAIN"`.

## Request queues

`internal.NewQueue(lib, &q.h, fd, recv, refuse)` keeps one queue handle (mqtt's
`auth_queue`, nats's `nonce_queue`, nng's `pipe_queue`); `recv` returns the request, or ok false
at the queue's end (0 and NULL); `refuse` refuses one not answered. `q.Serve(ctx)` is the
`iter.Seq2[R, error]` the package exposes: the caller ranges over it in a goroutine of its own
while the operation that needs the queue waits (a connect, a dial, a socket taking connections),
answering each request in the loop body or from another goroutine while the loop runs. When the
loop goes away (ctx ends, a break, a return, a panic), the queue is closed (the library refuses
what waits and everything later), the request handed last is refused unless answered, and
`q.Cause()` says why (ctx's `context.Cause`, `ErrStopped`, `ErrPanicked`), for the error the
package returns from the operation the refusal failed. A request the caller refuses for a cause
of its own (a signer that failed: Python's handler that raised) goes through `q.Fail(cause)`
before the package refuses it, and `Cause` reports that cause; the first cause recorded wins.
mqtt's `AuthRequest.Refuse(cause)` and the `Cause` of its connect's `*Error` are the reference.

## TLS

`internal.TLSClient` is the client terms of the four libraries with the core's builder (mqtt,
amqp, nats, http): `RootCAs []*x509.Certificate`, `RootCAsPEM`, `RootCAFiles`, `Certificate
*tls.Certificate` or `CertificatePEM` and `KeyPEM`, `ServerName`, `InsecureSkipVerify`. A
package exposes it under its own name (`type TLS = internal.TLSClient`) and builds it with
`lib.BuildTLSClient(t, &funcs)`, `funcs` its seven `<p>_tls_client_*` wrappers (`SetServerName`
nil for http); the builder goes to the option that copies it (`set_tls`), then `funcs.Drop`.
`internal.AnchorsPEM` and `internal.IdentityPEM` turn Go's certificates and a `tls.Certificate`
(its key exportable, decision 0047) into PEM for the libraries that take PEM otherwise (nng's
`tls_config`, http's server terms). `x509.CertPool` is never taken: it cannot be enumerated.

## The survey of the protocol headers

What the six headers (`crates/*/weida-*-c/include/weida_*.h`, `0.1.0-alpha.18-dev`) need of a
Go package beyond one method per function, and the helper for each:

| Shape | Where | Helper |
| --- | --- | --- |
| the record of a failure | weida: message, loss_cause, fingerprint, max, os_code; mqtt and amqp: message, os_code, reason, condition; nats: message, os_code, condition, max; nng: message, condition; zmq: message, errno; http: message, os_code, reason, condition, max | `Record`, `Failure` (the generated `<p>_go_record` copies the fields the library has; `Max` is -1 where it has none) |
| an op, with one or more outs | every library; two outs: mqtt `client_connect_op_wait` (client, events), http `server_bind_*_op_wait` (port, address text) | `Library.Wait` |
| a try handle with `_fd` | mqtt `events`, `auth_queue`; nats `subscription`, `refusals`, `nonce_queue`; zmq's receiving sockets (all but `pub` and `push`), their receiving halves (`dealer_recv`, `router_recv`, `pair_recv`, `xpub_recv`, `xsub_recv`) and `monitor`; http `server`, `body_reader`; weida's | `Library.Try`, `Take` |
| a try handle with only `_recv_fd` | nng's sockets but `pub` and `push`, and its four contexts (`req_ctx`, `rep_ctx`, `surveyor_ctx`, `respondent_ctx`) | `Library.Try`, `Take`, with the `_recv_fd` wrapper |
| a try handle with only `_events_fd` | amqp `link` (`next_event`, `next_delivery`), `session` (`next_event`) | `Library.Try`, `Take`, with the `_events_fd` wrapper for both takes |
| a plain call that answers EAGAIN while an op holds the handle | zmq socket accesses (B-402), amqp link accessors | `Library.Access`, `Handle.OpStarted` |
| a request queue | mqtt `auth_queue` (`client_connect_with`, `_full`; asked again by `reauthenticate`), nats `nonce_queue` (`connection_connect`, `_tls`), nng `pipe_queue` (`<socket>_notify`; `ADD_POST` and `REM_POST` are told, not asked; `_dropped`) | `Queue`, `Serve`, `Cause`, `Handle.Attach` |
| a callback that is no queue | zmq ZAP: a REP socket the application serves (`zap_request_decode`, `zap_reply_*`) | none: a socket |
| client TLS terms | mqtt, amqp (with a TLS mode and an options server name), nats (with an options server name), http (no server name) | `TLSClient`, `TLSClientFuncs`, `BuildTLSClient` |
| PEM TLS | nng `tls_config` (auth mode, one CA PEM, cert and key PEM, server name, `validate`; files are not read); http `tls_server` | `AnchorsPEM`, `IdentityPEM` |
| a handle array in | mqtt `client_subscribe` (`const weida_mqtt_subscription *const *`) | `CallAll` |
| a string array in | mqtt `client_unsubscribe`; weida `identity_generate_for` | `CStrings`, `FreeAll` |
| an optional string in | NULL arguments across all libraries | `OptCString` |
| a string argument the caller named | every library's strings in: the EINVAL of a NUL in it names the argument (`Topic holds a NUL byte`) | `CStringArg` |
| a duration in (`_ms`, -1 none) and out (`_us`) | every library's timeouts, intervals and expiries | `Millis` (rounded to the nearest millisecond; a negative duration is EINVAL naming the argument), `OptMillis`, `Micros` |
| a string or bytes a handle lends | `const char *x(h, size_t *len_out)`, `const uint8_t *`: every library; nng's message pointers are valid until the message changes | `String`, `OptString`, `Bytes` (copied at once) |
| string and bytes out-parameters | zmq `option_honoured_binding` (`const char **`), `subscription_read_message_form`, `zap_request_plain_credentials` (`const uint8_t **`) | `String`, `Bytes`, read after the call's statement |
| an owned text or bytes handle | mqtt `text`, http `text`, amqp `bytes` (`_data`, `_drop`) | `String`, `Bytes`, then the drop |
| a list handle | zmq `byte_list`, http `field_list`, nng `pipe_infos`, `pipe_info` alt names, weida's peer chain | `List` |
| an optional value out (1 or 0 and `*out`, R2) | every library's getters | the package's own `if C.f(h, &v) == 1` |
| key material out | weida `pem` (wiped on drop) | `Bytes`, then the drop, in one `Call` |
| a stream of events or deliveries | mqtt `events`, amqp link and session events, nats `subscription`, zmq `monitor`, nng pipe events | `Seq` over a `Take` |

## The generator

`go run ./internal/gen` (in `crates/go/weida`, or `go generate ./...`) writes `../include/`: a
copy of each library header from its C crate and, from each, `weida[_<p>]_go.h`. It refuses a
header whose declarations depend on a preprocessor condition (a wrapper would not compile
everywhere), a parameter it cannot name, and a record field it does not know. `-verify` writes
nothing and fails on a stale, missing or stray file: `check.sh` runs it, so a header change
without a regenerated `include/` fails the CI. The `internal` package includes every generated
header, so its build compiles them all in one translation unit on every platform's compiler.

## Tests and the combination

`testkit` holds what a package's tests share: `Must(f())(t)`, `Must2` for two values,
`Async`/`Await`, `UntilParked(t, "(*Replier).Accept", n)`, which waits until n goroutines are
parked in the netpoller inside `Library.Wait` called from that function, so a test acts only once
they wait, and `NewAuthority`, a throwaway certificate authority made in memory whose `Issue`
makes a server's or a client's certificate for a test's TLS peer (`IdentityPEM` as PEM).
No helper has a time limit (`AGENTS.md`); go test's `-timeout` is the hang guard.

`cmd/weida-combination` is one binary importing every package: each package adds
`cmd/weida-combination/<p>.go`, whose `init` registers a part (`register("mqtt", run)`) that
exercises the package in-process and returns its library's version, which must equal weida's.
`check.sh` builds it, checks it needs no weida shared library and defines `weida_version` once,
and runs it on every tier.
