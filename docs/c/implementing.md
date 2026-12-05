# Implementing a C library on the core

For the author of a C crate: `libweida` and every protocol library (`libweida_mqtt`, ...) are
thin layers over `crates/weida-c-core`, which holds everything that does not depend on the
library. The rules the layers implement are R1 to R13 in [README.md](README.md); this page is
how to build one without reimplementing any of them. The compiled form of every snippet is
`crates/weida-c-core/examples/machinery.rs`, which `cargo clippy -p weida-c-core --all-targets`
builds, so the template cannot rot.

## What the core holds

| Module | Holds | Rule |
| --- | --- | --- |
| `error` | the `Abi` trait, the thread-local record, `fail`, `fail_abi`, `null_arg`, `closed`, the panic guards, `strerror`, the `last_error_*` readers, the codes 100 to 104 | R9, R10 |
| `handle` | `into_handle`, `share`, `borrow`, `release`, the argument readers (`cstr`, `names`, `bytes`, `out_ptr`, `write_out`), `CText` | R5, R7 |
| `ready`, `try_handle` | the readiness descriptor, `Tried` (a handle whose calls are tries), `Lent` (a take that needs `&mut self`) | R3a, R4, R11 |
| `op` | `Op`, `AsOp`, `op_fd`, `op_wait`, `op_drop` | R3b, R11 |
| `poll` | `poll` and the layout of `PollItem` | R11 |
| `request` | the request queue and its blocking bridge | below |
| `reactor` | `Reactor`, the context base | R12, R13 |
| `value` | `count`, `ms`, `optional`, `wire`, `Builder`, and the builder helpers `create`, `update`, `try_update`, `value_or_default`, `optional_str`, `optional_bytes` | R7 |
| `tls` (feature `tls`) | `ClientTlsBuilder`, `ServerTlsBuilder` and the rustls configurations they build | below |

## One library, one `Abi`

A library implements `weida_c_core::Abi` on a marker type of its own: the error type of its Rust
crate, the code of each variant (one exhaustive match, so a new variant does not compile without
one), what a failure records beyond its text, and the description of each of its codes. The
marker, not the error type, carries the trait, so the error type may be a foreign one (orphan
rule) and one crate may serve two libraries.

```rust
pub struct Demo;

impl Abi for Demo {
    type Error = DemoError;
    fn code(e: &DemoError) -> c_int { /* 1.. one per variant */ }
    fn record(e: &DemoError, record: &mut Record) { /* set_os_code, set_reason, ... */ }
    fn describe(code: c_int) -> Option<&'static CStr> { /* the library's own codes */ }
    fn io(e: std::io::Error) -> DemoError { /* an OS failure of the machinery itself */ }
    fn runtime_ended(why: &str) -> DemoError { /* an op whose runtime shut down */ }
}
```

`Record` keeps what `libweida` reports (loss cause, fingerprint, max, OS code) and two fields of
a library's own: `set_reason` (an integer: an AMQP reply code, an MQTT reason code, an HTTP
status) and `set_condition` (a string: an AMQP condition, a NATS error). Export the ones the
library has data for as `<prefix>_last_error_reason` and `<prefix>_last_error_condition`. The
generic pieces take the marker as a type parameter, `Tried<S, Demo>`, `Op<T, Demo>`,
`fail::<Demo>(e)`; a crate names them once in aliases, as `weida-c` does
(`type Op<T> = weida_c_core::Op<T, Weida>`).

The record is one thread-local in the core, so in `libweida_full` a failure recorded by any
library is what every library's `last_error_message` reads on that thread: after a failing call,
read the library that failed.

## `src/machinery.rs`

cbindgen does not see items a macro generates (that needs a nightly compiler), so the core does
not emit `#[no_mangle]` functions. Each C crate has one file of explicit exports under its
prefix, each a one-line delegation. The file is the same in every protocol crate with the prefix
replaced:

```rust
use weida_c_core as core;

pub const WEIDA_DEMO_EAGAIN: c_int = 100;
pub const WEIDA_DEMO_EINTR: c_int = 101;
pub const WEIDA_DEMO_EINVAL: c_int = 102;
pub const WEIDA_DEMO_ECLOSED: c_int = 103;
pub const WEIDA_DEMO_EPANIC: c_int = 104;
pub const WEIDA_DEMO_POLLIN: i16 = 1;

#[repr(C)]
pub struct weida_demo_poll_item { pub fd: i64, pub events: i16, pub revents: i16 }

#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_demo_version() -> *const c_char { core::version() }

#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_demo_strerror(code: c_int) -> *const c_char {
    core::strerror::<Demo>(code)
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_demo_last_error_message() -> *const c_char {
    core::last_error_message()
}
// ... `_os_code`, `_reason`, `_condition`, `_loss_cause`, `_fingerprint`, `_max` as the library
// has the datum.

#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_demo_poll(
    items: *mut weida_demo_poll_item,
    n: usize,
    timeout_ms: i64,
) -> c_int {
    // SAFETY: `weida_demo_poll_item` has the layout of the core's `PollItem`.
    unsafe { core::poll::<Demo>(items.cast(), n, timeout_ms) }
}
```

The five ABI codes are literals in each crate because the header generator reads source, not
values; a unit test of the crate compares them with `weida_c_core::EAGAIN` and the others, and
another compares the size, alignment and field offsets of the item with `PollItem`'s, as
`weida-c` does. Doc comments on exports are the header's documentation: keep them.

`libweida` keeps its own machinery where it always was (`error.rs`, `poll.rs`, `lib.rs`):
cbindgen writes the header in source order, and moving the exports to a new file would reorder
`weida.h`, which must not change by a byte.

## Handles

A handle is a Rust struct of exactly its C name, handed out with `into_handle` and borrowed for
one call with `borrow`; `release` gives the caller's reference back. Every export body runs in
`guard` (R10), reads its arguments through the core's readers before doing any work, and writes
outputs only after `out_ptr` passed. Release functions run in `guard_void`.

**Tries** (R3a): a handle that holds a stream or a queue is a `Tried<State, Demo>`, and a call
is `tried.attempt(timeout_ms, |state, cx| state.poll_something(cx))`. The mutex is held while
polling and not while waiting. `Tried::arm` polls a source once without consuming it, so a
source that produces before the first try still raises the descriptor; its `_fd` is
`Tried::fd`, which changes no readiness. A take that starts only at a try (`Lent`) registers no
waker before it, so its `_fd` is `Tried::fd_raised_once`: the first ask raises the descriptor
(that first try may find nothing, the stale wake R11 allows) and no later ask does, so a caller
that asks in every wait round does not spin.

**Ops** (R3b): an operation is `Op::<T, Demo>::start(reactor.exec(), async move { ... })`, the
handle wrapping it implements `AsOp` (`type Output`, `type Lib = Demo`, `fn op(&self)`), and its
`_op_fd`, `_op_wait` and `_op_drop` exports call `op_fd`, `op_wait` and `op_drop`.

## Taking from a `&mut self` receive

R5 says any handle is usable from any thread, and several receives of the Rust crates take
`&mut self` (zmq sockets, mqtt `Events::next`, nats `Subscription::next`, amqp
`Link::next_event`). The pattern is a try under the handle's mutex, made by `Lent`: the state
moves into the future of the take and comes back with the result.

```rust
struct Socket { /* the Rust socket */ }
pub struct weida_demo_socket { tried: Tried<Lent<Socket, Message>, Demo> }

// the `_recv` export:
let message = tried.attempt(timeout_ms, |lent, cx| {
    lent.poll_take(cx, |mut socket| Box::pin(async move {
        let message = socket.recv().await;
        (socket, message)
    }))
})?;
```

Concurrent callers serialise on the mutex and nothing is `!Sync` at the ABI. A try that gives up
(`-EAGAIN`) leaves the take in flight and the next try resumes it, so a message the take
already received is not lost. While a take is in flight the socket is not at the handle: an
accessor that needs it (`Lent::idle`) gets `None`, and the library decides whether that is
`EAGAIN` or a wait (`Tried::wake` raises the descriptor after an accessor took something
back).

## Synchronous callbacks: the request queue

Three Rust libraries take a callback that is **synchronous** and runs on a reactor thread: mqtt's
`Authenticator` (AUTH rounds, `connection.rs`), nats's `SignNonce` (`options.rs`) and nng's
`PipeCallback` (`engine.rs`, `AddPre` gates a connection). `libweida`'s resolver answers through
a future and could be a queue read by the caller; a synchronous trait has no future to park, so
the ABI takes no callback (decision 10 of
[decisions/0045](../decisions/0045-the-c-abi-is-the-boundary.md)) and the C side serves a queue
instead:

```text
reactor thread                               caller (any thread)
bridge.ask(query)  --- Request ---------->   queue_recv(q, timeout, &req)
   blocks in block_in_place                  request_query(req) ...
   until answered or the bound expires  <--- request_answer(req, ...)
returns Some(answer) / None (refused)        request_drop(req)   (refuses)
```

`request_queue::<Q, A, Demo>(bound)` makes both halves. The **bridge** implements the library's
synchronous trait: `ask(query)` enqueues a `Request`, blocks the calling thread in
`tokio::task::block_in_place`, and returns `Some(answer)`, or `None` when the caller refused
(`Request::refuse`, or dropping the request), when the bound expired, when the queue ended, or
when the runtime is single-threaded (it refuses at once instead of panicking). The **queue**
is a try handle: `recv(timeout_ms)` takes the next request (`Ok(None)` once every bridge is
gone), `fd()` is its readiness descriptor, `set_bound_ms` changes the bound of later requests,
`close` refuses what waits and everything that comes. A `Request` is read with `query()` and
answered once with `answer(a)`; a second answer, or one after the bound expired, is
`-ECLOSED` ("the request no longer waits").

- **The bound** is per queue, with a default the protocol crate chooses and may expose as a
  setter: interactive callbacks (mqtt AUTH rounds, nats nonce signing) want seconds to
  minutes, a connection gate (nng `AddPre`) wants the connect timeout. An expired request
  refuses; the library then fails the handshake or the connection with its own error.
- **The rule for bindings.** A caller that waits on an op whose progress needs an answer must
  serve the queue at the same time: put the queue's descriptor in the same `<prefix>_poll` set as
  the op's, or serve it on another thread. A blocking single-threaded caller that only waits on
  the op deadlocks until the bound refuses. Every language binding's documentation says so.
- **Contexts are multi-thread runtimes.** `Reactor::owned` builds one (`Exec::owned`), and
  `block_in_place` requires one. Each pending request holds one thread until it is answered or
  its bound expires: Tokio hands the worker's other tasks to a replacement thread, so the
  reactor's I/O keeps running, and the number of requests pending at once is bounded by
  Tokio's blocking pool (512 threads by default). An application that answers slowly keeps the
  bound short.
- A request is a handle (`weida_demo_auth_request`) with `_query` accessors for the fields the
  library asks about, `_answer` taking the answer, and `_drop` refusing. The example file shows
  the queue, the `recv` export and the request exports.

## The context base

`Reactor` is an `Exec` plus the `OwnedReactor` behind it when it was created by the value.
`Reactor::owned(worker_threads, "weida-demo")` is what every protocol's `<prefix>_context_new`
wraps (R13: its reactor shuts down in the background once the last Rust reference is gone;
`Exec::owned` blocks every signal on its threads, R12). Each context owns its reactor, as the
Rust crates do (`Context { exec, reactor }`); inside `libweida_full` that is one reactor per
context. `Reactor::from_exec` exists and is crate-private: it is the door to sharing weida's
reactor with a protocol later, which is additive.

## TLS values

Four of the six protocols take a rustls `ClientConfig` (mqtt, amqp, nats, http), nng takes its
own PEM options, zmq has no TLS. `weida_c_core::tls` (feature `tls`) is one implementation of
the values a C caller builds, so every library's `<prefix>_tls_client_*` and
`<prefix>_tls_server_*` exports delegate to the same Rust code:

- `ClientTlsBuilder`: trust anchors from PEM bytes (`add_anchors_pem`) or a file
  (`add_anchors_path`), an optional client identity as a PEM certificate chain plus a PEM key
  (`set_identity_pem`; the key is held in zeroizing memory), a server name that overrides the
  host that is dialled, and `Verify::Verify` (the chain must lead to an anchor and name the
  server) or `Verify::None` (nng's `AuthMode::None`: any certificate is accepted, signatures
  are still checked, nothing is authenticated). `build()` gives `ClientTls { config:
  Arc<ClientConfig>, server_name }`; verifying with no anchor is refused there, with a reason,
  because it could only fail every handshake.
- `ServerTlsBuilder`: an identity, and `ClientAuth::None`, `Optional` or `Required` with the
  anchors client certificates are verified against; `build()` gives `Arc<ServerConfig>`.

Both build on `rustls::crypto::aws_lc_rs::default_provider()`, named explicitly (decision 0048),
never on the process default, and return `TlsError` (a text) for the library's `Tls` error. The
builder is `Clone`, so a handle holds it in a `Mutex` and `Builder::get` hands a copy to the
call that takes it (R7). The library with its own PEM options (nng) uses the builders for the
values it shares and its own struct for the rest.

## The reference crate

`crates/mqtt/weida-mqtt-c` (`libweida_mqtt`, [mqtt.md](mqtt.md)) is the crate the other protocol
libraries copy: the plan's WP-12 to WP-16 start from its layout, its names and its tests. What
follows is what it settled; where a protocol has no counterpart for a row, the row is skipped, not
reinvented.

**Layout.** One crate per library, named `weida-<p>-c`, in its protocol's directory:

```text
crates/<family>/weida-<p>-c/
  Cargo.toml  build.rs  cbindgen.toml  cbindgen-cffi.toml  header.sh  smoke.sh
  include/weida_<p>.h                    generated, committed
  include/weida_<p>_dyn.h                the loader stub's header, generated, committed
  src/weida_<p>_dyn.c                    the loader stub, generated, committed
  src/lib.rs                             module table, `mod x; pub use x::*;`
  src/error.rs                           the marker, the codes, the `Abi` impl
  src/machinery.rs                       the template of this page, with the prefix
  src/op.rs                              the `Op<T>` alias (the only private helper)
  src/values.rs                          enumerations and reason-code constants
  src/<area>.rs                          one module per area of the Rust API
  tests/main.rs  tests/io/abi.rs  tests/io/broker.rs  tests/c/smoke.c
  examples/smoke_broker.rs               only where the smoke needs a peer
```

The cffi declarations are written to `crates/<family>/weida-<p>-py/src/weida_<p>/_cdef.h` by
`header.sh`, which regenerates both headers and the loader stub ("Loading a library at run
time" below) and checks them with `--verify`; the two warnings it
prints, `Skip <crate>::_ - (not pub)`, are the compile-time assertions (`const _: () = ..`) and
`weida-c` prints them too. The manifest has the renamed Rust dependency
(`weida_<p>_rs = { package = "weida-<p>", .. }`), `weida-c-core` with `tls` where the library has
TLS, `unsafe_op_in_unsafe_fn = "forbid"`, and `[lib]` as WP-10 says (`doc = false`,
`doctest = false`, `cdylib` and `rlib`, no `staticlib`: Go and Swift link `libweida_full.a`).
`build.rs` is `weida-c`'s with the library's own names.

**Names.** A handle is a struct named exactly as its C type, `weida_<p>_<snake(T)>` (R1); an op
of method `m` on type `T` is `weida_<p>_<t>_<m>_op` with `_fd`, `_wait` and `_drop`, one type per
method, and an op that two Rust methods share (`subscribe` and `subscribe_with`) is one type.
Every public name starts with `weida_<p>_` or `WEIDA_<P>_`; the error codes are
`WEIDA_<P>_E<VARIANT>` in the Rust variant's declaration order. A Rust variant whose name
resembles an ABI code but means something else gets a distinct name (`ECONNECTION_CLOSED`, not
`ECLOSED`; `ETIMEOUT`, not `EAGAIN`) and the table in `docs/c/<p>.md` says so.
Setters are `_set_<field>`, a list field is `_add_<item>`, a duration field `_<field>_ms`, an
optional one takes a negative value for none, an optional string NULL, optional bytes NULL with a
length of 0.

**Widths.** A setter takes the Rust field's own width: `uint16_t` for a `u16`, `uint32_t` for a
`u32`, `uint64_t` for a `u64` or a `usize` (a count, R7). Only an argument whose range the C type
cannot express is checked (`-EINVAL`, R7); a value the Rust library refuses is its own error
(`ECONFIGURATION` here), raised where the owning call runs, so a start function never fails for a
value the library will judge.

**The five kinds of handle**, each with its pattern in the reference crate:

| Kind | Pattern | Example |
| --- | --- | --- |
| builder | `Mutex<Value>` and `impl Builder`; `create`, `update` and `try_update` of `weida_c_core::value` write the setters; the call that takes it copies it (`Builder::get`); NULL stands for the default where R7 says | `weida_mqtt_limits`, `weida_mqtt_connect_options` |
| read only | the Rust value, with a `CText` made at construction for every string or bytes getter; a getter past the end returns -1 or NULL | `weida_mqtt_delivery`, `weida_mqtt_server_limits` |
| shared state | the Rust handle (`Session` is `Clone` over shared state), shared by every connection that uses it | `weida_mqtt_session` |
| try | `Tried<Lent<State, Item>>` for a `&mut self` receive (`events.rs`), `Tried<State>` for a `&self` one; its `_fd` is `Tried::fd_raised_once` (a take not yet started registers no waker) | `weida_mqtt_events` |
| op | `Op::start(reactor.exec(), async move { .. })`, the handle holds the `Reactor`; `AsOp` and the three exports | `weida_mqtt_client_publish_op` |

A start function validates its handles and out-parameter with `out_ptr` **before** it spawns, and
a `_wait` checks every out-parameter **before** it takes the result (the result is taken once, so
failing after would lose it). Every handle that spawns work or serves a try holds a clone of the
`Reactor` (R13), which is why dropping the context first is safe.

**The context** wraps the core `Reactor` (`Reactor::owned(worker_threads, "weida-<p>")`). A library
whose Rust crate has its own context type makes it on the reactor with the reactor entered
(`let _entered = reactor.exec().enter(); Context::new()`), so R12 and R13 are implemented once
and the Rust constructors `new` and `with_handle` have no counterpart; a crate with no context
type uses the `Reactor` directly.

**Private helpers a crate keeps for itself.** Only `op.rs`, the `Op<T>` alias over the core's `Op`
(`pub(crate) type Op<T> = weida_c_core::Op<T, <Marker>>`), which the exports name and the core
cannot. The builder helpers are the core's, imported from `weida_c_core::value`: `create`,
`update`, `try_update`, `value_or_default`, `optional_str` and `optional_bytes`, with
`Builder`, `count`, `ms`, `optional`, `out_of_range` and `wire`. `libweida`'s `config.rs` uses
the same ones.

**Tests.** Each module ends in a `mod tests` of the unit tier, named for what it proves: the
mapping at the Rust level (every variant has its own code and a description, every setter lands on
its field, every constant equals the Rust library's value or the byte of the codec's variant, with
the family's count so a new variant fails the test), the exports at timeout 0 and on a handle made
without a connection (a read-only handle built from a Rust value, a request queue on a
multi-thread runtime with `weida_testkit::until`). The integration tier, `tests/io/abi.rs`,
calls the exports as a C program does against a **loopback peer** the crate carries
(`tests/io/broker.rs`: a minimal server for the handful of packets the tests exercise, plans for
the faults a test needs, a TLS plan). It cannot reuse the Rust library's own scripted server: that
one is another crate's test code, and the Rust lib's name (`weida_<p>`) is also this crate's.
`smoke.c` is one real round trip of the protocol through the C ABI alone; `smoke.sh` builds the
library and the peer (`examples/smoke_broker.rs`, a few lines over the same module), starts the
peer with its port on a FIFO (no sleep), compiles the program with `-Wall -Wextra -Werror`
against the committed header, runs it, and kills the peer. Every wait of the integration tests
goes through `weida_testkit` and reports past its expected time; none kills.

**Documentation.** `docs/c/<p>.md` holds the library's tables in this order: handles, context,
errors (with the record fields and the names that read like ABI codes), constants, TLS, options,
connecting, the client, messages, events, the callback queue, readiness, and "Decisions this
mapping took". `docs/libraries/<p>-c.md` has one row per public item of the Rust library, in the
order of the Rust crate's own modules, each present with the test that proves it, refused with the
rule, or absent with why; it never says "partial".

### What the reference crate decided where the plan left it open

- **Per-method op types**, as R1 names them, over one shared op type per result shape: a binding
  maps the C types one to one, and a type per method keeps `_wait`'s outputs in its signature.
- **A result that is a list is a read-only handle with `_len` and `_at`** (`weida_mqtt_reason_codes`),
  not a caller buffer: the op's result is taken once, and a buffer too small would lose it.
- **An `Option` accessor on a connected object is `1`/`0` with an out-parameter** (R2); a getter
  of a plain value past the end is -1 or NULL.
- **A function that is a pure computation over the caller's own values** (`ConnectOptions::keep_alive_seconds`,
  `effective_ping_timeout`) is mapped as a getter on the builder, because it is part of the
  Rust API and costs one export each; the ones that the parity document calls a loop over what
  the C side has already (`Subscriptions::matching`) are refused.
- **Rust's internal-facing public items are refused with the item named**: the connection's alias
  tables, the session's retransmission bookkeeping, the types that wrap a codec packet.
- **A `Session`-like state shared with a connection is a handle on the shared state**, so the
  application reads the live counts while connected.
- **The default bound of a request queue is the caller's argument** (`_queue_new(bound_ms, ..)`):
  a default belongs in the documentation where the protocol knows what an interactive answer is.

### What the other libraries found

- **A C function and a C type must not share a name.** The header is one namespace and cffi's
  cdef refuses the clash. `weida-nats-c` names the received header block
  `weida_nats_header_block` because the accessor is `weida_nats_message_headers`;
  `weida-amqp-c` renamed three accessors to `_get_state` and `_get_options` for the same
  reason. Check every `weida_<p>_<x>` function against the type names before choosing a type
  name.
- **A readiness descriptor can stay readable after a take** (R11 allows one stale wake). A
  caller, and a test, that sees `-EAGAIN` right after a wake treats it as stale and waits
  again; it is not a failure and not proof that nothing arrived.
- **Header constants are literals.** A `pub const` that cbindgen emits as `#define` must be a
  literal, not an expression such as `a * b`: cffi's cdef rejects the expression. `amqp` and
  `zmq` hit it; write the product out and keep a unit test that compares it with the Rust
  value.

### Candidates for the core

Three crates grew a pattern the core does not hold yet. A later change may hoist each into
`weida-c-core` once a second library needs it; until then they stay where they are:

- `crates/amqp/weida-amqp-c/src/held.rs`: a value taken from the Rust side and held for the
  caller until it asks for it.
- `crates/zmq/weida-zmq-c/src/held.rs`: the same, with a waiting-call ticket that keeps a
  re-arming receive from starving the other calls waiting on the handle.
- `crates/nng/weida-nng-c/src/gate.rs`: `NoticeQueue` and `NoticeBridge`, the queue of
  notices a synchronous callback leaves and the bridge that lets a C caller drain it, beside
  the core's request queue.

## Loading a library at run time

The loader rule of [decision 0049](../decisions/0049-protocol-libraries-in-every-language.md)
§4.3 has a package choose its native library when it loads: `libweida_full` when the full native
package of the same version is installed, its own library otherwise. Glue that cargo does not
build (the Node-API addon, the JNI library, the BEAM NIF) links one library by name
(`-lweida`) and cannot choose. So every library has a **loader stub**, generated from its
header by `crates/weida-c-core/tools/dynload/dynload.py`, which `header.sh` runs after cbindgen
and checks with `--verify`:

| File | Holds |
| --- | --- |
| `include/<lib>_dyn.h` | the original header, the table `<lib>_dyn` (one function pointer per function, in the header's order), `<lib>_dyn_load`, `<lib>_dyn_version`, and one macro per function that names its entry |
| `src/<lib>_dyn.c` | the loader: `dlopen` (`RTLD_NOW \| RTLD_LOCAL`) and `dlsym`; on Windows `LoadLibraryExW` of the full path with `LOAD_WITH_ALTERED_SEARCH_PATH`, as `crates/js/weida-js/src/win32.c` loads `weida.dll`, the UTF-8 path converted to UTF-16, and `GetProcAddress` |

Glue includes `<lib>_dyn.h` in place of `<lib>.h` and compiles unchanged: a call
`weida_runtime_owned(..)` becomes a call through `weida_dyn.weida_runtime_owned`, while the
constants, the types and `weida_easy.h`'s helpers stay as they were. It compiles
`src/<lib>_dyn.c` once into itself (plain C99 with no dependency beyond the platform loader;
`-ldl` where glibc is older than 2.34) and calls `<lib>_dyn_load(path, err, errlen)` before the
first call, with the path the loader rule chose. `<lib>_dyn_load`:

- refuses a file that lacks a function of the header, naming the first, and a library whose
  `<lib>_version()` differs from `<LIB>_DYN_EXPECTED_VERSION`, naming both versions (0049
  §4.2 rule 6). A refusal changes nothing, so the glue may try another path;
- returns 0 for a later call that opens the library it holds and -1 for another library;
- keeps the library loaded for the life of the process (a Rust library with thread-locals is
  not safe to unload), and may be called from several threads at once: a spin lock over the
  compiler's atomics (`InterlockedExchange` on Windows) keeps pthreads out of the dependencies.

**The expected version is a definition of the glue's build**:
`-D<LIB>_DYN_EXPECTED_VERSION='"0.1.0"'`, the package's version, which the build derives from the
workspace version as the Python build hook and `crates/js/weida-js/package.sh` do; without it
`src/<lib>_dyn.c` does not compile. The generator does not write the version into the stub: a
version commit touches only `Cargo.toml` and the lockfiles (`AGENTS.md`, "Version cycle"), and a
version in seven generated files would fail `header.sh --verify` on every release commit that
did not regenerate them. Where a quoted `/D` does not survive the command line (PowerShell
passes embedded quotes differently from version to version), a forced include of a one-line
header defines it (`test.ps1`).

**Two packages share one `libweida_full` because the platform loader keeps one instance per
file.** `dlopen` of a file already loaded and `LoadLibraryExW` of a module already loaded return
the instance there is and count a reference, whichever shared object asks. So the glue of
`weida` and the glue of `weida_mqtt`, each with its own stub, that open the path the full
package names call into one library: one copy of each static, one thread-local error record.
A copy of the file at another path is another instance, which is why the full library lives in
one package the others find, not in each of them. The stub's own symbols are hidden
(`<LIB>_DYN_LOCAL`: visibility hidden on ELF and Mach-O, not exported on Windows), so two glue
libraries never share a table, even when one of them is loaded `RTLD_GLOBAL`.

**The test** is `tools/dynload/test.sh` (`test.ps1` on Windows, with MSVC), which `c_abi` runs on
the nightly and a release tag: each crate's `tests/c/smoke.c`, unchanged, compiled with
`<lib>_dyn.h` force-included into a program that does not link the library, runs on the
library's own file and on `libweida_full`, and `tests/c/easy.c` runs over `weida_dyn.h`; every
stub header compiles in one translation unit as C99 and as C++; weida's stub built for another
version refuses what it must (`tests/refuse.c`); and four glue libraries in one process
(`tests/twins.c`) show one instance for one path across two copies of weida's stub and
weida_mqtt's, another instance for a copy at another path, and the refusal of a second library.

## Tests

The unit tier of a C crate has no I/O: the record and the panic guard, a try or an op at timeout
0, a request queue and its bridge on a runtime, a TLS handshake between two in-memory
connections. What blocks in `poll(2)` on a readiness pair, waits out a bound on a real clock, or
round-trips through the exports is I/O: `mod io` in a source file, `tests/io/` in a `tests/`
binary (`crates/weida-c/tests/io/abi.rs` is the model). The core's own tests are the model for
the first kind.

## Decisions taken while building it

- **The trait is on a marker, not on the error type** (the plan said "the library implements it
  for its error"). `weida-c` cannot implement a core trait for `weida_core::Error` (orphan
  rule), and a marker lets one error type serve two libraries.
- **The core's `poll` messages say "poll"**, not `weida_poll`: the text is shared, and no
  contract names it.
- **`Tried`, `Op` and `poll` take the library as a type parameter** only to report an OS failure
  of the machinery itself (`Abi::io`) and an op's runtime having shut down in the library's
  error; `weida-c` hides it behind aliases.
