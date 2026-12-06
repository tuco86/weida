# weida

weida is a messaging framework for Rust built from first principles around QUIC. Every user
data flow maps to one QUIC stream, and a flow whose units are worthless once late maps to QUIC
datagrams, so a 40-byte transfer and a 40-GB transfer use the same protocol semantics and
neither requires the payload to be materialized in memory.

It is built in layers. **L0** is a stream core: ZeroMQ's idea rebuilt on QUIC, whose
primitives are unidirectional and bidirectional streams and datagram flows with exactly the
guarantees QUIC gives — ordered bytes within a stream, none across streams, flow control, a
transport delivery receipt, and cancellation by reset. **L1** is the ZeroMQ/nanomsg pattern
family as thin wrappers over L0: Req/Rep, Push/Pull, Pub/Sub, PAIR, SURVEY and BUS — the whole
nanomsg set — and RADIO/DISH for lossy fan-out of segments; only RADIO/DISH adds wire
vocabulary (DATA key 13, SUBSCRIBE key 2). **L2** is a RabbitMQ-analog broker,
`weida-broker`: queues at endpoint paths, publisher confirms, an absolute per-subscription
credit, and consumer settlement with requeue when a consumer is lost. The redelivery count on
the wire, relaying a consumer's report to the producer and retiring a queue are still to come.

A completion is a **cursor**, not a verdict: a level plus an **absolute byte offset**, reported
on a unidirectional stream of its own that never shares a stream with payload. So a Push
producer gets a reliable `Accepted` without an exchange, a reader learns how far the far end
got rather than only whether it finished, and no pattern changes shape to gain any of it.

**Status:** alpha. `weida`, `weida-core`, `weida-protocol`, `weida-runtime`, `weida-winpipe`,
`weida-broker`, `weida-raft`, `weida-openbao`, `weida-http-codec` and `weida-http` are
published on crates.io, all at `0.1.0-alpha.17`. From the next release the other protocol
libraries follow: `weida-zmq` (with `weida-zmtp`), `weida-nng` (with `weida-sp`),
`weida-mqtt` (with `weida-mqtt-codec`), `weida-amqp` (with `weida-amqp-codec`) and
`weida-nats` (with `weida-nats-codec`), twenty of the thirty-one members in all. Each
protocol library works on its own and shares the caller's Tokio runtime; `weida` re-exports
them behind the features `mqtt`, `amqp`, `nats`, `nng`, `zmq`, `http` and `full`. The other
eleven members are never published: `weida-c`, `weida-c-core`, the six protocol C libraries,
`weida-full-c` with its link helper, and `weida-testkit`, which only tests use. The one
earlier release on crates.io, `weida-zmtp` `0.1.0-alpha.2`, is an old release that the next one
supersedes. The Python package
`weida` goes to pypi.org with every `v*` tag from `0.1.0-alpha.16` on, as wheels for manylinux
x86_64 and aarch64, macOS 11 arm64 and win_amd64 and with no sdist; from the next release
`weida-native-full` and the six protocol packages `weida-mqtt`, `weida-amqp`, `weida-nats`,
`weida-nng`, `weida-zmq` and `weida-http` go with it, as the same four wheels each.
The JavaScript package `weida` goes to npmjs.org with every `v*` tag from `0.1.0-alpha.14` on,
with prebuilt `libweida` for linux-x64, linux-arm64, darwin-arm64 and win32-x64; up to
`0.1.0-alpha.13` it was `@tuco86/weida` on the forge's npm registry. From the next release
npmjs.org has the same names as pypi.org: `weida-native-full` (`libweida_full` and its path)
and the protocol packages `weida-mqtt`, `weida-amqp`, `weida-nats`, `weida-nng`, `weida-zmq`
and `weida-http`, each a Node-API addon with its own library, prebuilt for the same four
platforms; `weida` names them as optional peer dependencies at its own version and re-exports
each protocol package as `weida/<p>`. Maven Central gets the JVM packages, group
`net.doodleshnookie`, from the first release after the owner's Central Portal account and its
verified namespace exist (until then `publish-maven` runs as a dry run): `weida-jvm`,
`weida-jvm-core`, `weida-native-full` and the protocol packages `weida-mqtt-jvm`,
`weida-amqp-jvm`, `weida-nats-jvm`, `weida-nng-jvm`, `weida-zmq-jvm` and `weida-http-jvm`, each
as a jar, with its natives for linux-amd64 and linux-arm64 where it has a native library, and
as an Android AAR `<name>-android` for arm64-v8a, armeabi-v7a, x86_64 and x86 at API 24; every
package depends on `weida-jvm-core` and names `weida-native-full` as an optional dependency at
its own version. Hex gets the Erlang/OTP applications from the first release after the owner's
hex.pm account and its API key exist (until then `publish-hex` runs as a dry run): `weida`,
`weida_core`, `weida_native_full` and the protocol applications `weida_mqtt`, `weida_amqp`,
`weida_nats`, `weida_nng`, `weida_zmq` and `weida_http`, each with its NIF and C library
prebuilt for linux-amd64 and linux-arm64 in `priv/<platform>/` where it has natives; every
application but `weida_core` requires `weida_core`, and every one with a C library names
`weida_native_full` as an optional dependency, both at its own version. The Go module
`git.doodleshnookie.net/tuco86/weida/crates/go/weida` (the root package `weida` and the packages
`mqtt`, `amqp`, `nats`, `nng`, `zmq` and `http`, all linking one `libweida_full.a` statically)
is published from the first release after the forge token for release assets exists (until
then `publish-go` runs as a dry run) as the module tag `crates/go/weida/v<version>` beside the
`v*` tag, with `libweida_full.a` for linux-amd64 and linux-arm64 as assets of the forge
release, whose checksums the module tag's commit pins; `cmd/weida-fetch`, run by `go generate`
in the consumer's module, puts the archive in place, so a build needs no Rust. The forge
repository is private, so fetching the module and its archives needs credentials for it
([docs/libraries/weida-go.md](docs/libraries/weida-go.md) §5). The Swift package whose
`Package.swift` is at the repository root (the products `Weida`, `WeidaMQTT`, `WeidaAMQP`,
`WeidaNATS`, `WeidaNNG`, `WeidaZMQ` and `WeidaHTTP`, all linking one `libweida_full.a` through
the XCFramework `CWeida`) is published from the first release after the same forge token
exists (until then `publish-swift` runs as a dry run) as the `v*` tag itself, whose
`Package.swift` pins the URL and checksum of `CWeida.xcframework.zip`, an asset of the forge
release that the tag's job rebuilds byte for byte, so SwiftPM resolves the package with no
Rust; resolving it and downloading the asset need credentials for the private forge repository
too ([docs/libraries/weida-swift.md](docs/libraries/weida-swift.md) §5). Wire protocol version
`0` is experimental and breaking changes are permitted within `0.x`. Phase status lives in
[docs/IMPLEMENTATION.md](docs/IMPLEMENTATION.md) §1.

Beside weida the repository ships **six protocol libraries**, none of which has weida in its
picture: ZeroMQ (`weida-zmtp` + `weida-zmq`), the nanomsg SP protocols (`weida-sp` +
`weida-nng`), MQTT 5 (`weida-mqtt-codec` + `weida-mqtt`), AMQP 1.0 (`weida-amqp-codec` +
`weida-amqp`), Core NATS (`weida-nats-codec` + `weida-nats`) and HTTP/1.1, HTTP/2 and HTTP/3
(`weida-http-codec` + `weida-http`), each with a parity document under
[docs/libraries/](docs/libraries/) and each measured against a real peer where one exists.
Each has a C library, `libweida_<p>`, and over it a Python package and a JavaScript package of
the library's name, a JVM package `weida-<p>-jvm`, an Erlang/OTP application `weida_<p>`, a
Go package `<p>` of the module `crates/go/weida` and a Swift target `Weida<P>` of the package
at the repository root.
`weida-zmq` is complete against
[decisions/0013](docs/decisions/0013-competitor-libraries.md) §4.7's definition of
first-class — every socket type of `zmq_socket(3)` bar `ZMQ_STREAM`, `tcp`/`ipc`/`inproc`,
NULL/PLAIN/CURVE with ZAP, the option table honoured or refused row by row, the monitor and
the devices, the zguide's canonical recipes as examples that assert the guide's own claims,
and interop against libzmq 4.3.5 and the pure-Rust `zeromq` crate in both roles
([docs/libraries/zmq.md](docs/libraries/zmq.md)). Its typed `proxy` and
`proxy_steerable` devices include the canonical ROUTER/DEALER queue, XSUB/XPUB
forwarder and PULL/PUSH streamer without involving the weida protocol.

## Documents

**Start with the guide.** The rest of this table specifies; [docs/GUIDE.md](docs/GUIDE.md)
teaches, in the shape ZeroMQ's zguide established — every program in it is a file in this
repository and a test asserts the claim the text makes. It is organised around one question,
**C8B: how do you scale a software system to eight billion people?**, which is this project's
C10K: utopian on purpose, and useful because the arithmetic settles structural questions before
anything is built ([decisions/0026](docs/decisions/0026-the-guide-and-the-c8b-question.md)).

| Document | What it covers |
| --- | --- |
| [docs/GUIDE.md](docs/GUIDE.md) | the guide: the C8B question and its arithmetic, then one chapter per scaling step, each with programs you can run |
| [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) | layer model, terminology, addressing, crate map, runtime internals, public API v0 |
| [docs/PATTERNS.md](docs/PATTERNS.md) | the pattern reference: per-pattern tables in the shape of `zmq_socket(3)`, and what QUIC streams do underneath, measured |
| [docs/PROTOCOL.md](docs/PROTOCOL.md) | normative wire protocol v0: framing, frame headers, golden vectors, limits |
| [docs/GUARANTEES.md](docs/GUARANTEES.md) | guarantee vocabulary and what is actually implemented in v0 |
| [docs/FAILURE_MODEL.md](docs/FAILURE_MODEL.md) | failure scope, required scenarios, sender outcome rules, `Indeterminate` |
| [docs/INVARIANTS.md](docs/INVARIANTS.md) | the short invariant list every change is checked against |
| [docs/STORE.md](docs/STORE.md) | the store interface, specified ahead of the store |
| [docs/IMPLEMENTATION.md](docs/IMPLEMENTATION.md) | phase tracker, development loop, agent rules, verified results, decisions, known debt |
| [docs/STATUS.md](docs/STATUS.md) | where the project stands, layer by layer |
| [docs/libraries/zmq.md](docs/libraries/zmq.md) | the ZeroMQ feature-parity table against libzmq 4.3.5, row by row, with [docs/libraries/README.md](docs/libraries/README.md) as the parity-document index |
| [Master Architecture and Implementation Plan - QUIC-native Messaging Framework.md](Master%20Architecture%20and%20Implementation%20Plan%20-%20QUIC-native%20Messaging%20Framework.md) | the normative architectural source of truth for the whole project |

## Crates

This repository holds **two kinds of product**: weida itself, and standalone implementations
of foreign protocols that are usable with no weida in the picture, with a C library, a Python
package, a JavaScript package, a JVM package, an Erlang/OTP application, a Go package and a
Swift target beside each finished library. A user may compose those public APIs explicitly.
The workspace does not define a general translation from foreign socket types onto weida
patterns.
The `kind` column says which product a crate belongs to
([decisions/0013](docs/decisions/0013-competitor-libraries.md) §4). The table lists **every
one of the thirty-one `[workspace] members`** and is read off `cargo metadata`, not kept by
hand.

| Path | Package | kind | Responsibility |
| --- | --- | --- | --- |
| `crates/core` | `weida-core` | weida | I/O-free model: errors, endpoint addresses, limits, trace context |
| `crates/protocol` | `weida-protocol` | weida | wire codec, no I/O: varints, framing, CBOR headers, negotiation, error codes |
| `crates/runtime` | `weida-runtime` | weida | the reactor and the OS plumbing, with no protocol in it: tasks, timers, DNS with a capped resolver, the three reactor-ownership constructors, a bounded close budget, an in-process name registry, `AF_UNIX` bind hygiene with peer credentials and, on Windows, named-pipe hygiene with the client's SID |
| `crates/winpipe` | `weida-winpipe` | weida | the Win32 calls a named pipe needs and nothing else — an owner-only DACL, the client's token SID, the pipe's owner SID, both process ids — behind a safe surface; the one crate that may use `unsafe`, and empty off Windows |
| `crates/weida` | `weida` | weida | runtime, the QUIC, in-process, `AF_UNIX` and named-pipe transports, the raw stream core, every pattern — Req/Rep, Push/Pull, Pub/Sub, PAIR, SURVEY, BUS, RADIO/DISH and, behind the feature `swarm`, SWARM — and the cursor back channel |
| `crates/weida-c` | `weida-c` | weida | the C ABI every other language binds, `libweida` and `weida.h`: typed handles, status codes, readiness descriptors and `weida_poll`; so far the runtime, TLS values and streamed Req/Rep ([docs/c/](docs/c/README.md), [0045](docs/decisions/0045-the-c-abi-is-the-boundary.md), [docs/libraries/weida-c.md](docs/libraries/weida-c.md)) |
| `crates/weida-c-core` | `weida-c-core` | weida | what every C library shares: handles, errors and the thread-local record, readiness, tries, ops, `poll`, request queues, TLS values, and `tools/dynload`, which generates each library's loader stub; never published ([docs/c/implementing.md](docs/c/implementing.md)) |
| `crates/weida-full-c` | `weida-full-c` | weida | `libweida_full`: weida and every protocol library in one native library and one static archive, the library the `weida[mqtt]`-style extras and the npm packages beside `weida-native-full` share; never published ([0049](docs/decisions/0049-protocol-libraries-in-every-language.md)) |
| `crates/weida-zz-full-link` | `weida-zz-full-link` | weida | helper of `weida-full-c`: its build script carries the macOS install name and MSVC PDB link arguments, in a crate named to sort last so they win; never published |
| `crates/py/weida-py` | `weida` (PyPI) | binding | weida for Python over `libweida` with cffi, synchronous and asyncio; one wheel per platform for CPython, free-threaded CPython and PyPy; not a Cargo member ([docs/libraries/weida-py.md](docs/libraries/weida-py.md)) |
| `crates/py/weida-native-full` | `weida-native-full` (PyPI) | binding | `libweida_full` as a Python package with no Python code; not a Cargo member |
| `crates/py/shared` | (shared sources) | binding | the loader, wait, hook and version check every Python package uses; not a Cargo member |
| `crates/js/weida-js` | `weida` (npm) | binding | weida for JavaScript, a Node-API addon in C over `libweida` for Node, Bun and Deno, with a Promise per waiting method and `{ signal }`; re-exports the protocol packages as `weida/mqtt`, ..., `weida/http`; not a Cargo member ([docs/libraries/weida-js.md](docs/libraries/weida-js.md)) |
| `crates/js/weida-native-full` | `weida-native-full` (npm) | binding | `libweida_full` as an npm package: the four prebuilds, `libraryPath()` and `version`, no addon; not a Cargo member |
| `crates/js/shared` | (shared sources) | binding | the loader, handle, wait and error bases, the waiter thread and the build every npm package uses, and the package contract by which the CI finds each package; not a Cargo member ([crates/js/shared/README.md](crates/js/shared/README.md)) |
| `crates/jvm/weida-jvm` | `weida-jvm` (Maven) | binding | weida for the JVM and Android, one JNI library in C over `libweida` with a `CompletableFuture` and a blocking twin per waiting method, opening `libweida` or `libweida_full` at run time through the loader stub; a jar with its natives and the AAR `weida-jvm-android`; not a Cargo member ([docs/libraries/weida-jvm.md](docs/libraries/weida-jvm.md)) |
| `crates/jvm/weida-jvm-core` | `weida-jvm-core` (Maven) | binding | the Java infrastructure every JVM package depends on, with no natives: handles, waits and the waiter thread, the `NativeException` base, the loader with its native cache, PEM; and its AAR `weida-jvm-core-android`; not a Cargo member |
| `crates/jvm/weida-native-full` | `weida-native-full` (Maven) | binding | `libweida_full` as a Maven package: a jar of the natives with `NativeFull.version()` and `libraryPath()`, and the AAR `weida-native-full-android`; an optional dependency of every other JVM package; not a Cargo member |
| `crates/jvm/shared` | (shared sources) | binding | the JNI C helpers, the kind-table generator, the build, test, Android and Maven scripts and the test helpers every JVM package uses, and the package contract by which the CI finds each package; not a Cargo member ([crates/jvm/shared/README.md](crates/jvm/shared/README.md)) |
| `crates/beam/weida` | `weida` (Hex) | binding | weida for Erlang and Elixir, an OTP application with a NIF in C over `libweida` (`:weida` from Elixir), one function per C function with a trailing timeout and no NIF call blocking a scheduler, opening `libweida` or `libweida_full` at run time through the loader stub; its natives prebuilt for linux-amd64 and linux-arm64 in `priv/<platform>/`; not a Cargo member ([docs/libraries/weida-beam.md](docs/libraries/weida-beam.md)) |
| `crates/beam/weida_core` | `weida_core` (Hex) | binding | the Erlang infrastructure every OTP application depends on, with no natives: the waits, results given back to their handle, deliveries as messages, request queues served to a process, the client TLS terms and the loader rule; not a Cargo member |
| `crates/beam/weida_native_full` | `weida_native_full` (Hex) | binding | `libweida_full` as an OTP application, prebuilt in `priv/<platform>/`, with `version/0` and `library_path/0` and no NIF; an optional dependency of every application with a C library; not a Cargo member |
| `crates/beam/shared` | (shared sources) | binding | the NIF C helpers (waiting, attachments, the client TLS builder), the kind-table generator, the build, check, package, combination and Hex scripts and the test helpers every OTP application uses, and the application contract by which the CI finds each application; not a Cargo member ([crates/beam/shared/README.md](crates/beam/shared/README.md)) |
| `crates/go/weida` | `weida` (Go) | binding | weida for Go, the root package of one module with a package per protocol library, cgo over `libweida_full.a` linked statically into the binary, once however many of the module's packages a program imports; one type per handle with a `context.Context` first on every waiting method and no call blocking in C; the headers and their generated wrappers in `include/`, so a fetched module builds; released as the module tag `crates/go/weida/v<version>` pinning the checksums of the archives for linux-amd64 and linux-arm64; not a Cargo member ([docs/libraries/weida-go.md](docs/libraries/weida-go.md)) |
| `crates/go/weida/internal` | (shared sources) | binding | the Go infrastructure every package of the module shares: handles with `runtime.AddCleanup`, waits in Go's netpoller, the failure record, request queues as iterators, `Access` for the plain calls an op holds, the client TLS terms and values crossing cgo; the generator of `include/`, the archive checksums the module pins and the release tool; and the package contract each package follows; not a Cargo member ([crates/go/weida/internal/README.md](crates/go/weida/internal/README.md)) |
| `crates/go/weida/cmd/weida-fetch` | `weida-fetch` (Go) | binding | the command a consumer's `go generate` runs: it downloads the release archive of the module version the consumer requires, checks it against the checksum that version pins and writes it beside a package of the consumer's module with the cgo file that links it, so `go build` needs no Rust; not a Cargo member ([docs/libraries/weida-go.md](docs/libraries/weida-go.md) §5) |
| `crates/swift/weida` | `Weida` (Swift) | binding | weida for Swift and iOS, the product `Weida` of one package whose `Package.swift` is at the repository root, with a product per protocol library; every target links `libweida_full.a` through the XCFramework `CWeida`, once however many of the products a program imports; one class per handle with `async throws` on every waiting method and no call blocking in C; released as the `v*` tag, whose `Package.swift` pins the URL and checksum of the XCFramework on the forge release; not a Cargo member ([docs/libraries/weida-swift.md](docs/libraries/weida-swift.md)) |
| `crates/swift/weida/Sources/WeidaCore` | (shared sources) | binding | the Swift infrastructure every target of the package shares at `package` access: handles, waits on `DispatchSource` read sources, `access` for the plain calls an op holds, request queues as `AsyncThrowingStream`s, the client TLS terms over Security's types and values crossing into C; and the target contract each target follows; not a Cargo member ([crates/swift/weida/Sources/WeidaCore/README.md](crates/swift/weida/Sources/WeidaCore/README.md)) |
| `crates/broker` | `weida-broker` | weida | L2, and a layer rather than a fork: queues at endpoint paths, the publisher confirm, the absolute per-subscription credit and consumer settlement with requeue; depends only on `weida`, and nothing depends on it ([0018](docs/decisions/0018-minimal-broker.md) §4.1) |
| `crates/raft/weida-raft` | `weida-raft` | weida | openraft plus the I/O it deliberately does not have — weida's transport under it — so a Raft service supplies only its state machine and log store ([0021](docs/decisions/0021-consensus-openraft.md)) |
| `crates/openbao/weida-openbao` | `weida-openbao` | weida | OpenBao/Vault for weida: token, AppRole and wrapped hand-off authentication, and identity sources signed by a PKI mount, anchored on its CA, or read from KV; its own crate because it carries the HTTP client and JSON the core does not ([0032](docs/decisions/0032-identity-sources-and-the-handoff.md) §4.3, [docs/libraries/weida-openbao.md](docs/libraries/weida-openbao.md)) |
| `crates/testkit` | `weida-testkit` | test support | waits for tests that report instead of killing: an expected time, a "still waiting" line at each multiple of it, and a hard limit only on a paused clock, where reaching it means a hang; a dev-dependency named by path, never published |
| `crates/zmq/weida-zmtp` | `weida-zmtp` | codec | ZMTP 3.1 — greeting, framing, commands, metadata — with no I/O and no dependency on weida at all |
| `crates/zmq/weida-zmq` | `weida-zmq` | library | the ZeroMQ implementation: every socket type of `zmq_socket(3)` bar `ZMQ_STREAM`, `tcp`/`ipc`/`inproc`, NULL/PLAIN/CURVE with ZAP, the option table, the monitor and the devices, interop-tested against libzmq 4.3.5 in both roles ([docs/libraries/zmq.md](docs/libraries/zmq.md)) |
| `crates/zmq/weida-zmq-py` | `weida-zmq` (PyPI) | binding | the Python package for ZeroMQ, cffi over `libweida_zmq` (not a Cargo member): all eleven socket types, the three transports, the option table, PLAIN/CURVE/ZAP with a handler in Python, and a synchronous surface beside the asyncio one ([docs/libraries/zmq-py.md](docs/libraries/zmq-py.md)) |
| `crates/js/weida-zmq` | `weida-zmq` (npm) | binding | the JavaScript package for ZeroMQ, a Node-API addon over `libweida_zmq` with no libzmq (not a Cargo member): all eleven socket types, the three transports, the option table, PLAIN/CURVE/ZAP with a handler in JavaScript, the monitor and the devices, one asynchronous surface ([docs/libraries/zmq-js.md](docs/libraries/zmq-js.md)) |
| `crates/jvm/weida-zmq-jvm` | `weida-zmq-jvm` (Maven) | binding | the JVM and Android package for ZeroMQ, a JNI library over `libweida_zmq` with no libzmq (not a Cargo member): all eleven socket types, the three transports, the option table, PLAIN/CURVE/ZAP with a handler in Java, the monitor and the devices, a future and a blocking twin per waiting method; a jar and the AAR `weida-zmq-jvm-android` ([docs/libraries/zmq-jvm.md](docs/libraries/zmq-jvm.md)) |
| `crates/beam/weida_zmq` | `weida_zmq` (Hex) | binding | the Erlang/OTP application for ZeroMQ, a NIF over `libweida_zmq` with no libzmq (not a Cargo member): all eleven socket types and the ten halves, the three transports, the option table, PLAIN/CURVE/ZAP with the handler in Erlang, the monitor and the devices, a trailing timeout on every waiting function ([docs/libraries/zmq-beam.md](docs/libraries/zmq-beam.md)) |
| `crates/go/weida/zmq` | `zmq` (Go) | binding | the Go package for ZeroMQ, cgo over `libweida_zmq` in `libweida_full.a` with no libzmq (not a Cargo member): all eleven socket types and the ten halves, the three transports, the option table, PLAIN/CURVE/ZAP with the handler in Go, the monitor and the devices, a `context.Context` first on every waiting method ([docs/libraries/zmq-go.md](docs/libraries/zmq-go.md)) |
| `crates/swift/weida/Sources/WeidaZMQ` | `WeidaZMQ` (Swift) | binding | the Swift target for ZeroMQ, over `libweida_zmq` in `libweida_full.a` with no libzmq (not a Cargo member): all eleven socket types and the ten halves, the three transports, the option table, PLAIN/CURVE/ZAP with the handler in Swift, the monitor and the devices, `async throws` on every method that may wait ([docs/libraries/zmq-swift.md](docs/libraries/zmq-swift.md)) |
| `crates/zmq/weida-zmq-c` | `weida-zmq-c` | binding | `libweida_zmq`, the C ABI of weida-zmq ([docs/c/zmq.md](docs/c/zmq.md)); never published |
| `crates/nng/weida-sp` | `weida-sp` | codec | nanomsg/NNG Scalability Protocols — the eight-octet header, the 64-bit framing, the REQ/REP tag stacks — with no I/O and no dependency on weida |
| `crates/nng/weida-nng` | `weida-nng` | library | the SP implementation: one socket type per protocol, endpoints and pipes, the option table, TLS and IPC credentials, interop-tested against NNG 1.4.0-rc.0 in both roles ([docs/libraries/nng.md](docs/libraries/nng.md)) |
| `crates/nng/weida-nng-py` | `weida-nng` (PyPI) | binding | the Python package for SP, cffi over `libweida_nng` (not a Cargo member): one class per protocol, contexts as objects, asyncio and synchronous |
| `crates/js/weida-nng` | `weida-nng` (npm) | binding | the JavaScript package for SP, a Node-API addon over `libweida_nng` (not a Cargo member): one class per protocol, contexts, pipes with the pipe-event gate, raw sockets and the device, TLS, one asynchronous surface ([docs/libraries/nng-js.md](docs/libraries/nng-js.md)) |
| `crates/jvm/weida-nng-jvm` | `weida-nng-jvm` (Maven) | binding | the JVM and Android package for SP, a JNI library over `libweida_nng` (not a Cargo member): one class per protocol, contexts, pipes with the pipe-event gate, raw sockets and the device, TLS, a future and a blocking twin per waiting method; a jar and the AAR `weida-nng-jvm-android` ([docs/libraries/nng-jvm.md](docs/libraries/nng-jvm.md)) |
| `crates/beam/weida_nng` | `weida_nng` (Hex) | binding | the Erlang/OTP application for SP, a NIF over `libweida_nng` (not a Cargo member): one socket type per protocol, contexts, pipes with the pipe-event gate as messages to a process, raw sockets and the device, TLS, a trailing timeout on every waiting function ([docs/libraries/nng-beam.md](docs/libraries/nng-beam.md)) |
| `crates/go/weida/nng` | `nng` (Go) | binding | the Go package for SP, cgo over `libweida_nng` in `libweida_full.a` (not a Cargo member): one socket type per protocol, contexts, pipes with the pipe-event gate as an iterator of questions the caller answers, raw sockets and the device, TLS, a `context.Context` first on every waiting method ([docs/libraries/nng-go.md](docs/libraries/nng-go.md)) |
| `crates/swift/weida/Sources/WeidaNNG` | `WeidaNNG` (Swift) | binding | the Swift target for SP, over `libweida_nng` in `libweida_full.a` (not a Cargo member): one socket type per protocol, contexts, pipes with the pipe-event gate as an `AsyncSequence` of questions the caller answers, raw sockets and the device, TLS, `async throws` on every waiting method ([docs/libraries/nng-swift.md](docs/libraries/nng-swift.md)) |
| `crates/nng/weida-nng-c` | `weida-nng-c` | binding | `libweida_nng`, the C ABI of weida-nng ([docs/c/nng.md](docs/c/nng.md)); never published |
| `crates/mqtt/weida-mqtt-codec` | `weida-mqtt-codec` | codec | MQTT 5.0 — the fixed header, Variable Byte Integers, the property framework and every control packet — sans-I/O |
| `crates/mqtt/weida-mqtt` | `weida-mqtt` | library | the MQTT 5.0 **client**: connection, session, both QoS machines, subscriptions, retain and Will, aliases, TLS and AUTH, interop-tested against `rumqttd` 0.20.0 and `rmqtt` 0.23.1 ([docs/libraries/mqtt.md](docs/libraries/mqtt.md)) |
| `crates/mqtt/weida-mqtt-py` | `weida-mqtt` (PyPI) | binding | the Python package for MQTT, cffi over `libweida_mqtt` (not a Cargo member): publish, subscribe and an iterator of deliveries, 51 exception classes, asyncio and synchronous |
| `crates/js/weida-mqtt` | `weida-mqtt` (npm) | binding | the JavaScript package for MQTT, a Node-API addon over `libweida_mqtt` (not a Cargo member): publish, subscribe and async iterators of deliveries, the authenticator, TLS, 51 error kinds on one `MqttError` ([docs/libraries/mqtt-js.md](docs/libraries/mqtt-js.md)) |
| `crates/jvm/weida-mqtt-jvm` | `weida-mqtt-jvm` (Maven) | binding | the JVM and Android package for MQTT, a JNI library over `libweida_mqtt` (not a Cargo member): publish, subscribe and an `Iterable` of deliveries, the authenticator, TLS, 51 error kinds on one `MqttException`, a future and a blocking twin per waiting method; a jar and the AAR `weida-mqtt-jvm-android` ([docs/libraries/mqtt-jvm.md](docs/libraries/mqtt-jvm.md)) |
| `crates/beam/weida_mqtt` | `weida_mqtt` (Hex) | binding | the Erlang/OTP application for MQTT, a NIF over `libweida_mqtt` (not a Cargo member): publish, subscribe and deliveries by call and as messages, the authenticator a process, TLS, Python's exception classes as the `kind` of one error map, a trailing timeout on every waiting function ([docs/libraries/mqtt-beam.md](docs/libraries/mqtt-beam.md)) |
| `crates/go/weida/mqtt` | `mqtt` (Go) | binding | the Go package for MQTT, cgo over `libweida_mqtt` in `libweida_full.a` (not a Cargo member): publish, subscribe and an iterator of deliveries, the authenticator an iterator of requests the caller answers, TLS, Python's exception classes as the `Kind` of one `*Error`, a `context.Context` first on every waiting method ([docs/libraries/mqtt-go.md](docs/libraries/mqtt-go.md)) |
| `crates/swift/weida/Sources/WeidaMQTT` | `WeidaMQTT` (Swift) | binding | the Swift target for MQTT, over `libweida_mqtt` in `libweida_full.a` (not a Cargo member): publish, subscribe and an `AsyncSequence` of deliveries, the authenticator an `AsyncSequence` of requests the caller answers, TLS, Python's exception classes as the `Kind` of one `MQTTError`, `async throws` on every waiting method ([docs/libraries/mqtt-swift.md](docs/libraries/mqtt-swift.md)) |
| `crates/mqtt/weida-mqtt-c` | `weida-mqtt-c` | binding | `libweida_mqtt`, the C ABI of weida-mqtt ([docs/c/mqtt.md](docs/c/mqtt.md)); never published |
| `crates/amqp/weida-amqp-codec` | `weida-amqp-codec` | codec | AMQP 1.0 — the Part 1 type system, frames, performatives and message sections — sans-I/O |
| `crates/amqp/weida-amqp` | `weida-amqp` | library | the AMQP 1.0 client: connection, session and link with both credit schemes, the settle modes, dispositions and SASL, interop-tested against `fe2o3-amqp` 0.18.4 in both roles ([docs/libraries/amqp.md](docs/libraries/amqp.md)) |
| `crates/amqp/weida-amqp-py` | `weida-amqp` (PyPI) | binding | the Python package for AMQP, cffi over `libweida_amqp` (not a Cargo member): connection, session and link as objects, `send` returning the delivery's terminal state, asyncio and synchronous |
| `crates/js/weida-amqp` | `weida-amqp` (npm) | binding | the JavaScript package for AMQP, a Node-API addon over `libweida_amqp` (not a Cargo member): connection, session and link as objects, `send` resolving with the delivery's terminal state, deliveries as an async iterator, SASL and TLS ([docs/libraries/amqp-js.md](docs/libraries/amqp-js.md)) |
| `crates/jvm/weida-amqp-jvm` | `weida-amqp-jvm` (Maven) | binding | the JVM and Android package for AMQP, a JNI library over `libweida_amqp` (not a Cargo member): connection, session and link as objects, `send` completing with the delivery's terminal state, deliveries as an `Iterable`, SASL and TLS, a future and a blocking twin per waiting method; a jar and the AAR `weida-amqp-jvm-android` ([docs/libraries/amqp-jvm.md](docs/libraries/amqp-jvm.md)) |
| `crates/beam/weida_amqp` | `weida_amqp` (Hex) | binding | the Erlang/OTP application for AMQP, a NIF over `libweida_amqp` (not a Cargo member): connection, session and link as handles, `link_send/3` returning the delivery's terminal state, deliveries by call and as messages, SASL and TLS, the AMQP value codec, a trailing timeout on every waiting function ([docs/libraries/amqp-beam.md](docs/libraries/amqp-beam.md)) |
| `crates/go/weida/amqp` | `amqp` (Go) | binding | the Go package for AMQP, cgo over `libweida_amqp` in `libweida_full.a` (not a Cargo member): connection, session and link as handles, `Send` returning the delivery's terminal state, deliveries as an iterator, SASL and TLS, the AMQP value codec, a `context.Context` first on every waiting method ([docs/libraries/amqp-go.md](docs/libraries/amqp-go.md)) |
| `crates/swift/weida/Sources/WeidaAMQP` | `WeidaAMQP` (Swift) | binding | the Swift target for AMQP, over `libweida_amqp` in `libweida_full.a` (not a Cargo member): connection, session and link as handles, `send` returning the delivery's terminal state, deliveries as an `AsyncSequence`, SASL and TLS, the AMQP value codec, `async throws` on every waiting method ([docs/libraries/amqp-swift.md](docs/libraries/amqp-swift.md)) |
| `crates/amqp/weida-amqp-c` | `weida-amqp-c` | binding | `libweida_amqp`, the C ABI of weida-amqp ([docs/c/amqp.md](docs/c/amqp.md)); never published |
| `crates/nats/weida-nats-codec` | `weida-nats-codec` | codec | the NATS client protocol — twelve control-line verbs and the `NATS/1.0` header block — sans-I/O |
| `crates/nats/weida-nats` | `weida-nats` | library | the Core NATS client: subjects and wildcards, queue groups, request-reply over an inbox, five credential forms and TLS; its interop tests are written and **not run**, because they need a `nats-server` ([docs/libraries/nats.md](docs/libraries/nats.md)) |
| `crates/nats/weida-nats-py` | `weida-nats` (PyPI) | binding | the Python package for NATS, cffi over `libweida_nats` (not a Cargo member): publish with headers, subscriptions as iterators, queue groups, `request` with a mandatory timeout, asyncio and synchronous |
| `crates/js/weida-nats` | `weida-nats` (npm) | binding | the JavaScript package for NATS, a Node-API addon over `libweida_nats` (not a Cargo member): publish with headers, subscriptions as async iterators, queue groups, `request` and `requestMany`, TLS, the signers ([docs/libraries/nats-js.md](docs/libraries/nats-js.md)) |
| `crates/jvm/weida-nats-jvm` | `weida-nats-jvm` (Maven) | binding | the JVM and Android package for NATS, a JNI library over `libweida_nats` (not a Cargo member): publish with headers, subscriptions as `Iterable`s, queue groups, `request` and `requestMany`, TLS, the signers, a future and a blocking twin per waiting method; a jar and the AAR `weida-nats-jvm-android` ([docs/libraries/nats-jvm.md](docs/libraries/nats-jvm.md)) |
| `crates/beam/weida_nats` | `weida_nats` (Hex) | binding | the Erlang/OTP application for NATS, a NIF over `libweida_nats` (not a Cargo member): publish with headers, subscriptions by call and as messages, queue groups, `request` and `request_many`, TLS, the signers as processes, a trailing timeout on every waiting function ([docs/libraries/nats-beam.md](docs/libraries/nats-beam.md)) |
| `crates/go/weida/nats` | `nats` (Go) | binding | the Go package for NATS, cgo over `libweida_nats` in `libweida_full.a` (not a Cargo member): publish with headers, subscriptions as iterators, queue groups, `Request` and `RequestMany`, TLS, the signers as iterators of nonce requests the caller answers, a `context.Context` first on every waiting method ([docs/libraries/nats-go.md](docs/libraries/nats-go.md)) |
| `crates/swift/weida/Sources/WeidaNATS` | `WeidaNATS` (Swift) | binding | the Swift target for NATS, over `libweida_nats` in `libweida_full.a` (not a Cargo member): publish with headers, subscriptions as `AsyncSequence`s, queue groups, `request` and `requestMany`, TLS, the signers as `AsyncSequence`s of nonce requests the caller answers, `async throws` on every waiting method ([docs/libraries/nats-swift.md](docs/libraries/nats-swift.md)) |
| `crates/nats/weida-nats-c` | `weida-nats-c` | binding | `libweida_nats`, the C ABI of weida-nats ([docs/c/nats.md](docs/c/nats.md)); never published |
| `crates/http/weida-http-codec` | `weida-http-codec` | codec | HTTP/1.1 heads and chunked bodies, HPACK with Huffman, HTTP/2 frames, QUIC varints, static-table QPACK and HTTP/3 frames — sans-I/O, every cap an argument |
| `crates/http/weida-http` | `weida-http` | library | the HTTP client and pull-style server: HTTP/1.1, HTTP/2 over TLS by ALPN, HTTP/3 over QUIC (feature `h3`), per-origin pooling, interop-tested against hyper 1.12.0 and h3 0.0.8 in both roles ([docs/libraries/http.md](docs/libraries/http.md)) |
| `crates/http/weida-http-c` | `weida-http-c` | binding | `libweida_http`, the C ABI of weida-http ([docs/c/http.md](docs/c/http.md)); never published |
| `crates/http/weida-http-py` | `weida-http` (PyPI) | binding | the Python package for HTTP, cffi over `libweida_http` (not a Cargo member): client and pull-style server, asyncio and synchronous ([docs/libraries/http-py.md](docs/libraries/http-py.md)) |
| `crates/js/weida-http` | `weida-http` (npm) | binding | the JavaScript package for HTTP, a Node-API addon over `libweida_http` (not a Cargo member): client and pull-style server over HTTP/1.1, HTTP/2 and HTTP/3, one asynchronous surface ([docs/libraries/http-js.md](docs/libraries/http-js.md)) |
| `crates/jvm/weida-http-jvm` | `weida-http-jvm` (Maven) | binding | the JVM and Android package for HTTP, a JNI library over `libweida_http` (not a Cargo member): client and pull-style server over HTTP/1.1, HTTP/2 and HTTP/3, a future and a blocking twin per waiting method; a jar and the AAR `weida-http-jvm-android` ([docs/libraries/http-jvm.md](docs/libraries/http-jvm.md)) |
| `crates/beam/weida_http` | `weida_http` (Hex) | binding | the Erlang/OTP application for HTTP, a NIF over `libweida_http` (not a Cargo member): client and pull-style server over HTTP/1.1, HTTP/2 and HTTP/3, bodies and exchanges by call and as messages, a trailing timeout on every waiting function ([docs/libraries/http-beam.md](docs/libraries/http-beam.md)) |
| `crates/go/weida/http` | `http` (Go) | binding | the Go package for HTTP, cgo over `libweida_http` in `libweida_full.a` (not a Cargo member): client and pull-style server over HTTP/1.1, HTTP/2 and HTTP/3, bodies as `io.Reader`, `io.Writer` and iterators, a `context.Context` first on every waiting method ([docs/libraries/http-go.md](docs/libraries/http-go.md)) |
| `crates/swift/weida/Sources/WeidaHTTP` | `WeidaHTTP` (Swift) | binding | the Swift target for HTTP, over `libweida_http` in `libweida_full.a` (not a Cargo member): client and pull-style server over HTTP/1.1, HTTP/2 and HTTP/3, bodies and exchanges as `AsyncSequence`s, `async throws` on every waiting method ([docs/libraries/http-swift.md](docs/libraries/http-swift.md)) |

## Quick start, without writing a program

```
$ cargo run -q -p weida --bin weida -- serve --echo 'weida://127.0.0.1:7443/echo'
weida://sha256:22ed30a8…9f25@127.0.0.1:7443/echo
```

```
$ printf 'hello weida' | cargo run -q -p weida --bin weida -- request 'weida://sha256:22ed30a8…9f25@127.0.0.1:7443/echo'
hello weida
```

Four verbs: `serve` (with `--echo`, `--sink` or `--pub`), `request`, `send` and `sub`. The
payload is on stdin and stdout and nothing else is, so `weida request … | sha256sum` means
what it looks like; addresses, receipts and topics go to stderr. The address `serve` printed
is the whole client configuration, exactly as in the section below. Every transport works
the same way — `weida+unix://%2Ftmp%2Fs.sock/echo` for a socket, `weida+pipe://NAME/echo` for
a Windows pipe — and the exit code names the error a script can act on: `3` refused, `4`
unknown endpoint, `5` no reply, `6` untrusted, `7` connection lost. `weida --help` lists every
option, including `sub --framing line|raw|nul|length`, because a newline after each payload is
readable and is not framing.

## Identity in one line

A weida peer is its public key. The server generates an identity and prints an address that
names it; the client trusts that address and nothing else:

```
$ cargo run -p weida --example transform_server -- --bind 127.0.0.1:7443
weida://sha256:22ed30a8…9f25@127.0.0.1:7443/transform
weida://sha256:22ed30a8…9f25@127.0.0.1:7443/echo
```

```
$ printf 'hello weida' | cargo run -p weida --example transform_client -- 'weida://sha256:22ed30a8…9f25@127.0.0.1:7443/transform'
HELLO WEIDA
```

No certificate file changes hands, no CA exists, and a peer with any other key is refused with
`Untrusted(sha256:…)` naming the key that answered. `--identity PATH` keeps the server's key
across restarts so the address stays stable; `--cert-out PATH` plus `transform_client --ca
PATH` is the same exchange through a trusted certificate and a plain address instead. In
code: `Identity::generate()`, `Trust::by_address()` / `Trust::pin(fp)` / `Trust::anchor(pem)`,
`ServerTls::require_client(trust)` for mutual identity or
`ServerTls::require_client(ClientTrust::AnyKey)` for clients whose key is their only identity,
and `IncomingMeta::peer` to see who sent what.

Expected on stderr: `delivered` — QUIC's transport receipt for the request, not an application
acknowledgement — and a trace id that also appears in the server's log line for the request.

## Other patterns

Push/Pull and Pub/Sub each have a self-contained example: both halves run in one
process on loopback, so there is nothing to configure.

```
cargo run -p weida --example push_pull   # fire-and-forget, and one transport receipt
cargo run -p weida --example pub_sub     # prefix-filtered topics, two subscribers
```

Messages arrive out of order in both. Each transfer is its own QUIC stream, so ordering
is `None` for these patterns — see [docs/PATTERNS.md](docs/PATTERNS.md) §1.7.

## No reactor of your own

weida does not require you to be inside `#[tokio::main]`. `quinn` needs a Tokio reactor and
nothing else in the library does, so `Runtime::owned` creates and owns one — one worker
thread by default — and hands back ordinary futures that any executor can drive. Transfers
implement both the `tokio::io` and the `futures-io` trait pairs for the same reason.

```
cargo run -p weida --example owned_runtime   # a full exchange from a plain `fn main`
```

`Runtime::new` takes the ambient reactor and fails with `Error::Runtime` when there is none;
`Runtime::with_handle` takes somebody else's. See
[docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) §5.

## Build and test

```
cargo test --workspace
cargo test -p weida --test it streams::          # QUIC stream mechanics, measured
cargo test -p weida --test it transports::       # one pattern suite over QUIC, inproc and AF_UNIX
cargo test -p weida --test it identity::         # pins, anchors, addresses, client identity
cargo test -p weida --test large -- --ignored     # 1 GiB echo, asserts bounded peak RSS
cargo test -p weida-zmtp                         # ZMTP golden vectors and hostile input
cargo test -p weida-zmq                         # native ZeroMQ sockets, devices and interop
cargo bench                                      # codec and loopback QUIC throughput
cargo test -p weida-nng                         # native SP sockets and protocol semantics
```

## The website

[weida.doodleshnookie.net](https://weida.doodleshnookie.net) is this document set, rendered.
It is built in a separate repository that imports `README.md` and `docs/` at build time and
changes nothing in them but links and code-fence labels, so every sentence on a reference page
is a sentence in this tree; the landing page is the only page written there, and it quotes
this file, `cargo metadata` and crates.io
([decisions/0033](docs/decisions/0033-the-website-moves-out.md)). The loop's
bookkeeping, third parties' requirements, the research sheets and the master plan are not
published there; links to them lead into this repository.

## License

Dual-licensed under either of

- Apache License, Version 2.0 ([LICENSE-APACHE](LICENSE-APACHE) or
  <https://www.apache.org/licenses/LICENSE-2.0>)
- MIT License ([LICENSE-MIT](LICENSE-MIT) or <https://opensource.org/licenses/MIT>)

at your option. This is the Rust ecosystem's own form: the MIT arm is the permissive minimum,
and the Apache-2.0 arm carries an explicit patent grant.

Unless you state otherwise, any contribution intentionally submitted for inclusion in this
work, as defined in the Apache-2.0 license, shall be dual-licensed as above, with no
additional terms or conditions.
