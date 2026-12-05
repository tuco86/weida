//! The client: the connect ops, the accessors, and one op per operation
//! (docs/c/mqtt.md, "Connecting" and "Operations"; R3b).

use std::ffi::{c_char, c_int};
use std::sync::Arc;

use std::ptr::null;

use weida_c_core::{
    AsOp, CText, Reactor, borrow, cstr, guard, guard_or, guard_ptr, guard_void, into_handle, names,
    null_arg, out_ptr, release, share, text_out, write_out,
};
use weida_mqtt_rs::{Client, Completion, Events, Session, Subscription};

use crate::auth::weida_mqtt_auth_queue;
use crate::context::weida_mqtt_context;
use crate::error::{Mqtt, fail};
use crate::events::weida_mqtt_events;
use crate::limits::{duration_out, weida_mqtt_server_limits};
use crate::message::weida_mqtt_message;
use crate::op::{Op, op_drop, op_fd};
use crate::options::weida_mqtt_connect_options;
use crate::output::{weida_mqtt_reason_codes, weida_mqtt_text};
use crate::session::weida_mqtt_session;
use crate::subscription::{weida_mqtt_subscription, weida_mqtt_subscriptions};
use crate::values::{completion_wire, disconnect_reason, resumption_wire};
use weida_c_core::value::{Builder, ms, optional, out_of_range};

/// The application's end of one connection (`Client`): every call on it is
/// thread-safe (R5), and an operation is an op (R3b) that holds the client
/// until it finishes. Releasing the last reference closes the connection's
/// command channel as dropping a Rust `Client` does; say goodbye with
/// `weida_mqtt_client_disconnect` first.
pub struct weida_mqtt_client {
    client: Client,
    reactor: Reactor,
    client_id: CText,
    server_limits: Arc<weida_mqtt_server_limits>,
}

impl weida_mqtt_client {
    fn new(client: Client, reactor: Reactor) -> weida_mqtt_client {
        weida_mqtt_client {
            client_id: CText::new(client.client_id()),
            server_limits: Arc::new(weida_mqtt_server_limits::new(client.server_limits())),
            client,
            reactor,
        }
    }
}

/// What a successful connect yields: the client and its event stream. Public
/// only because the connect op's `AsOp` impl names it; the module is
/// private.
pub struct Connected {
    client: Client,
    events: Events,
}

/// Which of the four Rust constructors a connect export is.
enum Mode {
    Plain,
    Session,
    With,
    Full,
}

/// What a connect op runs: the constructor, with the values it takes.
enum Flavor {
    Plain,
    Session(Session),
    With(Arc<dyn weida_mqtt_rs::Authenticator>),
    Full(Session, Option<Arc<dyn weida_mqtt_rs::Authenticator>>),
}

/// The pending connect of the `weida_mqtt_client_connect*` functions.
pub struct weida_mqtt_client_connect_op {
    op: Arc<Op<Connected>>,
    reactor: Reactor,
}

impl AsOp for weida_mqtt_client_connect_op {
    type Output = Connected;
    type Lib = Mqtt;
    fn op(&self) -> &Op<Connected> {
        &self.op
    }
}

/// Starts the connect every `weida_mqtt_client_connect*` function is.
///
/// # Safety
///
/// The pointers are as the exports' contracts say; `session` and `auth` are
/// read only where `mode` takes them.
unsafe fn start_connect(
    ctx: *const weida_mqtt_context,
    address: *const c_char,
    options: *const weida_mqtt_connect_options,
    mode: Mode,
    session: *const weida_mqtt_session,
    auth: *const weida_mqtt_auth_queue,
    out: *mut *mut weida_mqtt_client_connect_op,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let (ctx, address, options) = unsafe {
            (
                borrow(ctx)?,
                cstr(address)?.to_owned(),
                borrow(options)?.get(),
            )
        };
        // SAFETY: forwarded from this function's contract.
        let flavor = unsafe {
            match mode {
                Mode::Plain => Flavor::Plain,
                Mode::Session => Flavor::Session(borrow(session)?.session.clone()),
                Mode::With => Flavor::With(borrow(auth)?.authenticator()),
                Mode::Full => {
                    // No session is a session of the connection's own, as
                    // `Client::connect` makes one.
                    let session = if session.is_null() {
                        Session::new(options.client_id.clone(), &options.limits)
                    } else {
                        borrow(session)?.session.clone()
                    };
                    let authenticator = if auth.is_null() {
                        None
                    } else {
                        Some(borrow(auth)?.authenticator())
                    };
                    Flavor::Full(session, authenticator)
                }
            }
        };
        let context = ctx.context.clone();
        let reactor = ctx.reactor.clone();
        let op = Op::start(reactor.exec(), async move {
            let (client, events) = match flavor {
                Flavor::Plain => Client::connect(&context, &address, options).await?,
                Flavor::Session(s) => {
                    Client::connect_session(&context, &address, options, &s).await?
                }
                Flavor::With(a) => Client::connect_with(&context, &address, options, a).await?,
                Flavor::Full(s, a) => {
                    Client::connect_full(&context, &address, options, &s, a).await?
                }
            };
            Ok(Connected { client, events })
        });
        // SAFETY: `out` passed `out_ptr`.
        unsafe {
            write_out(
                out,
                into_handle(weida_mqtt_client_connect_op { op, reactor }),
            )
        };
        Ok(0)
    })
}

/// Connects to `address` (`host:port` or `[v6]:port`), sends CONNECT and
/// awaits CONNACK, on a session of its own (`Client::connect`): the session
/// is created here and dies with the client, so nothing is carried across
/// connections. `options` is copied now. Never blocks; the connect runs as
/// the op written to `out`. Release the op with
/// `weida_mqtt_client_connect_op_drop`.
///
/// # Safety
///
/// `ctx` is NULL or a live context; `address` is NULL or a NUL-terminated
/// string; `options` is NULL or live options; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_client_connect(
    ctx: *const weida_mqtt_context,
    address: *const c_char,
    options: *const weida_mqtt_connect_options,
    out: *mut *mut weida_mqtt_client_connect_op,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { start_connect(ctx, address, options, Mode::Plain, null(), null(), out) }
}

/// As `weida_mqtt_client_connect`, on a session the caller owns and reuses
/// (`Client::connect_session`): the reconnect path, and the only place
/// retransmission happens. `session` must not be NULL.
///
/// # Safety
///
/// As `weida_mqtt_client_connect`; `session` is NULL or a live session.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_client_connect_session(
    ctx: *const weida_mqtt_context,
    address: *const c_char,
    options: *const weida_mqtt_connect_options,
    session: *const weida_mqtt_session,
    out: *mut *mut weida_mqtt_client_connect_op,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { start_connect(ctx, address, options, Mode::Session, session, null(), out) }
}

/// As `weida_mqtt_client_connect`, answering the server's AUTH challenges
/// through `auth` (`Client::connect_with`). `options` must name an
/// `authentication_method`, or the op fails with
/// `-WEIDA_MQTT_ECONFIGURATION`. Serve `auth` while the op runs: put
/// `weida_mqtt_auth_queue_fd` in the same `weida_mqtt_poll` set as the op's
/// descriptor, or serve it on another thread. `auth` must not be NULL.
///
/// # Safety
///
/// As `weida_mqtt_client_connect`; `auth` is NULL or a live queue.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_client_connect_with(
    ctx: *const weida_mqtt_context,
    address: *const c_char,
    options: *const weida_mqtt_connect_options,
    auth: *const weida_mqtt_auth_queue,
    out: *mut *mut weida_mqtt_client_connect_op,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { start_connect(ctx, address, options, Mode::With, null(), auth, out) }
}

/// The one implementation the others funnel through
/// (`Client::connect_full`): a session the caller owns and an authentication
/// queue, either of which may be NULL. A NULL `session` is a session of the
/// connection's own.
///
/// # Safety
///
/// As `weida_mqtt_client_connect`; `session` and `auth` are NULL or live.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_client_connect_full(
    ctx: *const weida_mqtt_context,
    address: *const c_char,
    options: *const weida_mqtt_connect_options,
    session: *const weida_mqtt_session,
    auth: *const weida_mqtt_auth_queue,
    out: *mut *mut weida_mqtt_client_connect_op,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { start_connect(ctx, address, options, Mode::Full, session, auth, out) }
}

/// The readiness descriptor of a connect op: readable once it finished.
///
/// # Safety
///
/// `op` is NULL or a live connect op; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_client_connect_op_fd(
    op: *const weida_mqtt_client_connect_op,
    out: *mut i64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_fd(op, out) }
}

/// Waits up to `timeout_ms` (R4) for the connect and writes the client and
/// its events to `out_client` and `out_events`. A refused connect, a
/// timeout of the handshake, a configuration refusal and the rest fail here
/// with the library's codes. Release the results with
/// `weida_mqtt_client_drop` and `weida_mqtt_events_drop`.
///
/// # Safety
///
/// `op` is NULL or a live connect op; `out_client` and `out_events` are NULL
/// or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_client_connect_op_wait(
    op: *const weida_mqtt_client_connect_op,
    timeout_ms: i64,
    out_client: *mut *mut weida_mqtt_client,
    out_events: *mut *mut weida_mqtt_events,
) -> c_int {
    guard(|| {
        let (out_client, out_events) = (out_ptr(out_client)?, out_ptr(out_events)?);
        // SAFETY: forwarded from this function's contract.
        let h = unsafe { borrow(op) }?;
        let Connected { client, events } = h.op.wait(timeout_ms)?;
        let client = weida_mqtt_client::new(client, h.reactor.clone());
        let events = weida_mqtt_events::new(events, h.reactor.clone());
        // SAFETY: both passed `out_ptr`.
        unsafe {
            write_out(out_client, into_handle(client));
            write_out(out_events, into_handle(events));
        }
        Ok(0)
    })
}

/// Releases a connect op, aborting an unfinished connect. NULL does
/// nothing.
///
/// # Safety
///
/// `op` is NULL or a live connect op, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_client_connect_op_drop(op: *mut weida_mqtt_client_connect_op) {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_drop(op) }
}

/// `Client::server_limits`: what the server declared in CONNACK, with the
/// defaults applied to what it left out, as a read-only handle shared with
/// the client. Release it with `weida_mqtt_server_limits_drop`.
///
/// # Safety
///
/// `c` is NULL or a live client; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_client_server_limits(
    c: *const weida_mqtt_client,
    out: *mut *mut weida_mqtt_server_limits,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let c = unsafe { borrow(c) }?;
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, share(Arc::clone(&c.server_limits))) };
        Ok(0)
    })
}

/// `Client::session_present`: `Session Present` from CONNACK, 1 or 0; 0 for
/// NULL.
///
/// # Safety
///
/// `c` is NULL or a live client.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_client_session_present(c: *const weida_mqtt_client) -> c_int {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || {
        unsafe { borrow(c) }.map_or(0, |c| c_int::from(c.client.session_present()))
    })
}

/// `Client::client_id` (R7 string getter): the Client Identifier in force,
/// the one sent or the `Assigned Client Identifier` the server chose for a
/// zero-length one.
///
/// # Safety
///
/// `c` is NULL or a live client; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_client_client_id(
    c: *const weida_mqtt_client,
    len_out: *mut usize,
) -> *const c_char {
    guard_ptr(|| {
        // SAFETY: forwarded from this function's contract.
        let Ok(c) = (unsafe { borrow(c) }) else {
            return std::ptr::null();
        };
        // SAFETY: forwarded from this function's contract; the text lives as
        // long as the handle.
        unsafe { text_out(Some(&c.client_id), len_out) }
    })
}

/// `Client::response_information` (R7 string getter): the namespace the
/// server offered to build a Response Topic from, NULL when it offered none.
///
/// # Safety
///
/// `c` is NULL or a live client; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_client_response_information(
    c: *const weida_mqtt_client,
    len_out: *mut usize,
) -> *const c_char {
    guard_ptr(|| {
        // SAFETY: forwarded from this function's contract.
        let Ok(c) = (unsafe { borrow(c) }) else {
            return std::ptr::null();
        };
        // SAFETY: forwarded from this function's contract.
        unsafe { text_out(c.server_limits.response_information(), len_out) }
    })
}

/// `Client::response_topic`: a Response Topic under the namespace the server
/// offered, joined to `suffix` with one `/`. 1 and a `weida_mqtt_text` in
/// `*out` (release it with `weida_mqtt_text_drop`), 0 and NULL when the
/// server offered no namespace (there is no honest fallback),
/// `-WEIDA_MQTT_EINVALID_TOPIC` when the joined text is not a Topic Name.
///
/// # Safety
///
/// `c` is NULL or a live client; `suffix` is NULL or a NUL-terminated
/// string; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_client_response_topic(
    c: *const weida_mqtt_client,
    suffix: *const c_char,
    out: *mut *mut weida_mqtt_text,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let (c, suffix) = unsafe { (borrow(c)?, cstr(suffix)?) };
        let topic = c.client.response_topic(suffix).map_err(fail)?;
        let handle = topic.map_or(std::ptr::null_mut(), |t| {
            into_handle(weida_mqtt_text::new(&t))
        });
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, handle) };
        Ok(c_int::from(!handle.is_null()))
    })
}

/// `Client::is_encrypted`: whether the transport is encrypted, 1 or 0; 0
/// for NULL.
///
/// # Safety
///
/// `c` is NULL or a live client.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_client_is_encrypted(c: *const weida_mqtt_client) -> c_int {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || {
        unsafe { borrow(c) }.map_or(0, |c| c_int::from(c.client.is_encrypted()))
    })
}

/// `Client::keep_alive`, in microseconds (R7): 1 and `*out` for the Keep
/// Alive in force (the client's, or `Server Keep Alive` where the server
/// sent one), 0 when the mechanism is disabled.
///
/// # Safety
///
/// `c` is NULL or a live client; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_client_keep_alive_us(
    c: *const weida_mqtt_client,
    out: *mut u64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    match unsafe { borrow(c) } {
        Ok(c) => unsafe { duration_out(c.client.keep_alive(), out) },
        Err(code) => code,
    }
}

/// `Client::resumption`: what `Session Present` obliged the client to do, a
/// `WEIDA_MQTT_RESUMPTION_*` constant; -1 for NULL.
///
/// # Safety
///
/// `c` is NULL or a live client.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_client_resumption(c: *const weida_mqtt_client) -> c_int {
    // SAFETY: forwarded from this function's contract.
    guard_or(-1, || {
        unsafe { borrow(c) }.map_or(-1, |c| resumption_wire(c.client.resumption()))
    })
}

/// `Client::session`: the session this connection runs on, as a new handle
/// sharing its state. Keep it across a reconnect and give it to
/// `weida_mqtt_client_connect_session`. Release it with
/// `weida_mqtt_session_drop`.
///
/// # Safety
///
/// `c` is NULL or a live client; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_client_session(
    c: *const weida_mqtt_client,
    out: *mut *mut weida_mqtt_session,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let c = unsafe { borrow(c) }?;
        let session = c.client.session().clone();
        let client_id = CText::new(session.client_id());
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, into_handle(weida_mqtt_session { session, client_id })) };
        Ok(0)
    })
}

/// `Client::subscriptions`: a snapshot of the client's mirror of what it is
/// subscribed to. Release it with `weida_mqtt_subscriptions_drop`.
///
/// # Safety
///
/// `c` is NULL or a live client; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_client_subscriptions(
    c: *const weida_mqtt_client,
    out: *mut *mut weida_mqtt_subscriptions,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let c = unsafe { borrow(c) }?;
        let snapshot = weida_mqtt_subscriptions::new(c.client.subscriptions());
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, into_handle(snapshot)) };
        Ok(0)
    })
}

/// Releases the caller's reference to a client. Operations still running
/// hold it until they finish. NULL does nothing.
///
/// # Safety
///
/// `c` is NULL or a live client, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_client_drop(c: *mut weida_mqtt_client) {
    // SAFETY: forwarded from this function's contract.
    guard_void(|| drop(unsafe { release(c) }));
}

/// The pending `Client::publish`.
pub struct weida_mqtt_client_publish_op {
    op: Arc<Op<Completion>>,
    _reactor: Reactor,
}

impl AsOp for weida_mqtt_client_publish_op {
    type Output = Completion;
    type Lib = Mqtt;
    fn op(&self) -> &Op<Completion> {
        &self.op
    }
}

/// Publishes a copy of `message` (`Client::publish`). Never blocks; the
/// publish runs as the op written to `out`, which finishes when the hop has
/// certified what it is going to (QoS 0: at once, QoS 1: the PUBACK, QoS 2:
/// the PUBCOMP). A publish past the send quota waits in the op; dropping the
/// op before the message is on the wire withdraws it. Release the op with
/// `weida_mqtt_client_publish_op_drop`.
///
/// # Safety
///
/// `c` is NULL or a live client; `message` is NULL or a live message; `out`
/// is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_client_publish(
    c: *const weida_mqtt_client,
    message: *const weida_mqtt_message,
    out: *mut *mut weida_mqtt_client_publish_op,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let (c, message) = unsafe { (borrow(c)?, borrow(message)?.get()) };
        let reactor = c.reactor.clone();
        let op = Op::start(
            reactor.exec(),
            async move { c.client.publish(message).await },
        );
        // SAFETY: `out` passed `out_ptr`.
        unsafe {
            write_out(
                out,
                into_handle(weida_mqtt_client_publish_op {
                    op,
                    _reactor: reactor,
                }),
            );
        }
        Ok(0)
    })
}

/// The readiness descriptor of a publish op.
///
/// # Safety
///
/// `op` is NULL or a live publish op; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_client_publish_op_fd(
    op: *const weida_mqtt_client_publish_op,
    out: *mut i64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_fd(op, out) }
}

/// Waits up to `timeout_ms` (R4) for the publish and writes what the hop
/// certified: a `WEIDA_MQTT_COMPLETION_*` kind to `out_kind` and the hop's
/// reason code to `out_reason` (-1 at QoS 0). A reason code of 0x80 or above
/// is a refusal that still completed the exchange (see
/// `weida_mqtt_completion_is_error`); `0x10` is a success that says nobody
/// was subscribed. The op fails instead with `-WEIDA_MQTT_EUNAVAILABLE` for
/// a QoS or RETAIN the server declared unavailable, `-WEIDA_MQTT_ENOT_CONNECTED`
/// when the connection ended and `-WEIDA_MQTT_EQUOTA_EXHAUSTED`.
///
/// # Safety
///
/// `op` is NULL or a live publish op; `out_kind` and `out_reason` are NULL
/// or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_client_publish_op_wait(
    op: *const weida_mqtt_client_publish_op,
    timeout_ms: i64,
    out_kind: *mut c_int,
    out_reason: *mut c_int,
) -> c_int {
    guard(|| {
        let (out_kind, out_reason) = (out_ptr(out_kind)?, out_ptr(out_reason)?);
        // SAFETY: forwarded from this function's contract.
        let completion = unsafe { weida_c_core::op_wait(op, timeout_ms) }?;
        let (kind, reason) = completion_wire(completion);
        // SAFETY: both passed `out_ptr`.
        unsafe {
            write_out(out_kind, kind);
            write_out(out_reason, reason);
        }
        Ok(0)
    })
}

/// Releases a publish op; one unfinished is aborted (a message not yet on
/// the wire is withdrawn). NULL does nothing.
///
/// # Safety
///
/// `op` is NULL or a live publish op, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_client_publish_op_drop(op: *mut weida_mqtt_client_publish_op) {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_drop(op) }
}

/// `Completion::is_error`: 1 when the hop reported a failure (the 0x80 line
/// of 2.4), 0 otherwise. `reason` is the code a publish op wrote (-1 for
/// none, which is not an error); `0x10` (no matching subscribers) is a
/// success. Pure; takes no handle.
///
/// # Safety
///
/// Always safe to call; it is `unsafe` like every export of this library.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_completion_is_error(reason: c_int) -> c_int {
    c_int::from(reason >= 0x80)
}

/// The pending `Client::subscribe` or `Client::subscribe_with`.
pub struct weida_mqtt_client_subscribe_op {
    op: Arc<Op<Vec<u8>>>,
    _reactor: Reactor,
}

impl AsOp for weida_mqtt_client_subscribe_op {
    type Output = Vec<u8>;
    type Lib = Mqtt;
    fn op(&self) -> &Op<Vec<u8>> {
        &self.op
    }
}

/// The subscriptions behind an array of handles, copied.
///
/// # Safety
///
/// `subs` is NULL or points to `n` pointers, each NULL or a live
/// subscription.
unsafe fn subscriptions(
    subs: *const *const weida_mqtt_subscription,
    n: usize,
) -> Result<Vec<Subscription>, c_int> {
    if n == 0 {
        return Ok(Vec::new());
    }
    if subs.is_null() {
        return Err(null_arg());
    }
    // SAFETY: by this function's contract `subs` points to `n` pointers.
    let list = unsafe { std::slice::from_raw_parts(subs, n) };
    list.iter()
        // SAFETY: each element is NULL or a live subscription.
        .map(|s| unsafe { borrow(*s) }.map(|s| s.get()))
        .collect()
}

/// Starts a SUBSCRIBE of copies of the `n` subscriptions in `subs`
/// (`Client::subscribe`). The op's wait yields one reason code per filter,
/// in order; a refused filter leaves the others granted, so the op fails
/// only for the call as a whole: `-WEIDA_MQTT_ECONFIGURATION` for an empty
/// list, `-WEIDA_MQTT_EINVALID_TOPIC` for a bad filter,
/// `-WEIDA_MQTT_EUNAVAILABLE` for a wildcard or shared subscription the
/// server declared unavailable, `-WEIDA_MQTT_ENOT_CONNECTED`. Release the op
/// with `weida_mqtt_client_subscribe_op_drop`.
///
/// # Safety
///
/// `c` is NULL or a live client; `subs` is NULL (only with `n == 0`) or
/// points to `n` pointers, each a live subscription; `out` is NULL or
/// writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_client_subscribe(
    c: *const weida_mqtt_client,
    subs: *const *const weida_mqtt_subscription,
    n: usize,
    out: *mut *mut weida_mqtt_client_subscribe_op,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { start_subscribe(c, subs, n, None, out) }
}

/// As `weida_mqtt_client_subscribe`, with a `Subscription Identifier` the
/// server reports back on every delivery it caused
/// (`Client::subscribe_with`); negative is none (R7). One identifier serves
/// every filter of the call; 0 and anything above 268,435,455 fail the op
/// with `-WEIDA_MQTT_ECONFIGURATION`, a value above `UINT32_MAX` is
/// `-WEIDA_MQTT_EINVAL`.
///
/// # Safety
///
/// As `weida_mqtt_client_subscribe`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_client_subscribe_with(
    c: *const weida_mqtt_client,
    subs: *const *const weida_mqtt_subscription,
    n: usize,
    identifier: i64,
    out: *mut *mut weida_mqtt_client_subscribe_op,
) -> c_int {
    guard(|| {
        let identifier = optional(identifier)
            .map(|v| u32::try_from(v).map_err(|_| out_of_range()))
            .transpose()?;
        // SAFETY: forwarded from this function's contract.
        match unsafe { start_subscribe(c, subs, n, identifier, out) } {
            0 => Ok(0),
            code => Err(code),
        }
    })
}

/// # Safety
///
/// As `weida_mqtt_client_subscribe`.
unsafe fn start_subscribe(
    c: *const weida_mqtt_client,
    subs: *const *const weida_mqtt_subscription,
    n: usize,
    identifier: Option<u32>,
    out: *mut *mut weida_mqtt_client_subscribe_op,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let (c, subscriptions) = unsafe { (borrow(c)?, subscriptions(subs, n)?) };
        let reactor = c.reactor.clone();
        let op = Op::start(reactor.exec(), async move {
            let codes = match identifier {
                None => c.client.subscribe(subscriptions).await,
                Some(_) => c.client.subscribe_with(subscriptions, identifier).await,
            }?;
            Ok(codes.into_iter().map(|code| code.as_byte()).collect())
        });
        // SAFETY: `out` passed `out_ptr`.
        unsafe {
            write_out(
                out,
                into_handle(weida_mqtt_client_subscribe_op {
                    op,
                    _reactor: reactor,
                }),
            );
        }
        Ok(0)
    })
}

/// The readiness descriptor of a subscribe op.
///
/// # Safety
///
/// `op` is NULL or a live subscribe op; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_client_subscribe_op_fd(
    op: *const weida_mqtt_client_subscribe_op,
    out: *mut i64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_fd(op, out) }
}

/// Waits up to `timeout_ms` (R4) for the SUBACK and writes its reason codes
/// to `out`. Release them with `weida_mqtt_reason_codes_drop`.
///
/// # Safety
///
/// `op` is NULL or a live subscribe op; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_client_subscribe_op_wait(
    op: *const weida_mqtt_client_subscribe_op,
    timeout_ms: i64,
    out: *mut *mut weida_mqtt_reason_codes,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let codes = unsafe { weida_c_core::op_wait(op, timeout_ms) }?;
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, into_handle(weida_mqtt_reason_codes::new(codes))) };
        Ok(0)
    })
}

/// Releases a subscribe op, aborting an unfinished one. NULL does nothing.
///
/// # Safety
///
/// `op` is NULL or a live subscribe op, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_client_subscribe_op_drop(
    op: *mut weida_mqtt_client_subscribe_op,
) {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_drop(op) }
}

/// The pending `Client::unsubscribe`.
pub struct weida_mqtt_client_unsubscribe_op {
    op: Arc<Op<Vec<u8>>>,
    _reactor: Reactor,
}

impl AsOp for weida_mqtt_client_unsubscribe_op {
    type Output = Vec<u8>;
    type Lib = Mqtt;
    fn op(&self) -> &Op<Vec<u8>> {
        &self.op
    }
}

/// Starts an UNSUBSCRIBE of the `n` filters in `filters`
/// (`Client::unsubscribe`). The op's wait yields one reason code per
/// filter; `WEIDA_MQTT_UNSUBACK_NO_SUBSCRIPTION_EXISTED` is a success.
/// Release the op with `weida_mqtt_client_unsubscribe_op_drop`.
///
/// # Safety
///
/// `c` is NULL or a live client; `filters` is NULL (only with `n == 0`) or
/// points to `n` NUL-terminated strings; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_client_unsubscribe(
    c: *const weida_mqtt_client,
    filters: *const *const c_char,
    n: usize,
    out: *mut *mut weida_mqtt_client_unsubscribe_op,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let (c, filters) = unsafe { (borrow(c)?, names(filters, n)?) };
        let reactor = c.reactor.clone();
        let op = Op::start(reactor.exec(), async move {
            let codes = c.client.unsubscribe(filters).await?;
            Ok(codes.into_iter().map(|code| code.as_byte()).collect())
        });
        // SAFETY: `out` passed `out_ptr`.
        unsafe {
            write_out(
                out,
                into_handle(weida_mqtt_client_unsubscribe_op {
                    op,
                    _reactor: reactor,
                }),
            );
        }
        Ok(0)
    })
}

/// The readiness descriptor of an unsubscribe op.
///
/// # Safety
///
/// `op` is NULL or a live unsubscribe op; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_client_unsubscribe_op_fd(
    op: *const weida_mqtt_client_unsubscribe_op,
    out: *mut i64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_fd(op, out) }
}

/// Waits up to `timeout_ms` (R4) for the UNSUBACK and writes its reason codes
/// to `out`. Release them with `weida_mqtt_reason_codes_drop`.
///
/// # Safety
///
/// `op` is NULL or a live unsubscribe op; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_client_unsubscribe_op_wait(
    op: *const weida_mqtt_client_unsubscribe_op,
    timeout_ms: i64,
    out: *mut *mut weida_mqtt_reason_codes,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let codes = unsafe { weida_c_core::op_wait(op, timeout_ms) }?;
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, into_handle(weida_mqtt_reason_codes::new(codes))) };
        Ok(0)
    })
}

/// Releases an unsubscribe op, aborting an unfinished one. NULL does
/// nothing.
///
/// # Safety
///
/// `op` is NULL or a live unsubscribe op, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_client_unsubscribe_op_drop(
    op: *mut weida_mqtt_client_unsubscribe_op,
) {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_drop(op) }
}

/// The pending `Client::ping`.
pub struct weida_mqtt_client_ping_op {
    op: Arc<Op<()>>,
    _reactor: Reactor,
}

impl AsOp for weida_mqtt_client_ping_op {
    type Output = ();
    type Lib = Mqtt;
    fn op(&self) -> &Op<()> {
        &self.op
    }
}

/// Sends a PINGREQ now (`Client::ping`), for a caller that wants to probe
/// liveness on its own schedule; the timer sends one by itself. Release the
/// op with `weida_mqtt_client_ping_op_drop`.
///
/// # Safety
///
/// `c` is NULL or a live client; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_client_ping(
    c: *const weida_mqtt_client,
    out: *mut *mut weida_mqtt_client_ping_op,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let c = unsafe { borrow(c) }?;
        let reactor = c.reactor.clone();
        let op = Op::start(reactor.exec(), async move { c.client.ping().await });
        // SAFETY: `out` passed `out_ptr`.
        unsafe {
            write_out(
                out,
                into_handle(weida_mqtt_client_ping_op {
                    op,
                    _reactor: reactor,
                }),
            );
        }
        Ok(0)
    })
}

/// The readiness descriptor of a ping op.
///
/// # Safety
///
/// `op` is NULL or a live ping op; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_client_ping_op_fd(
    op: *const weida_mqtt_client_ping_op,
    out: *mut i64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_fd(op, out) }
}

/// Waits up to `timeout_ms` (R4) for the PINGREQ to be sent.
///
/// # Safety
///
/// `op` is NULL or a live ping op.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_client_ping_op_wait(
    op: *const weida_mqtt_client_ping_op,
    timeout_ms: i64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    guard(|| unsafe { weida_c_core::op_wait(op, timeout_ms) }.map(|()| 0))
}

/// Releases a ping op, aborting an unfinished one. NULL does nothing.
///
/// # Safety
///
/// `op` is NULL or a live ping op, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_client_ping_op_drop(op: *mut weida_mqtt_client_ping_op) {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_drop(op) }
}

/// The pending `Client::disconnect` or `Client::disconnect_with`.
pub struct weida_mqtt_client_disconnect_op {
    op: Arc<Op<()>>,
    _reactor: Reactor,
}

impl AsOp for weida_mqtt_client_disconnect_op {
    type Output = ();
    type Lib = Mqtt;
    fn op(&self) -> &Op<()> {
        &self.op
    }
}

/// Starts a DISCONNECT and the close (`Client::disconnect`) with a
/// `WEIDA_MQTT_DISCONNECT_*` reason code; any other value is
/// `-WEIDA_MQTT_EINVAL`. `WEIDA_MQTT_DISCONNECT_NORMAL_DISCONNECTION` makes
/// the server discard the Will without publishing it,
/// `WEIDA_MQTT_DISCONNECT_DISCONNECT_WITH_WILL_MESSAGE` asks for it anyway.
/// The event stream ends with a `WEIDA_MQTT_EVENT_DISCONNECTED`. Release the
/// op with `weida_mqtt_client_disconnect_op_drop`.
///
/// # Safety
///
/// `c` is NULL or a live client; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_client_disconnect(
    c: *const weida_mqtt_client,
    reason_code: c_int,
    out: *mut *mut weida_mqtt_client_disconnect_op,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { start_disconnect(c, reason_code, None, false, out) }
}

/// As `weida_mqtt_client_disconnect`, revising the `Session Expiry
/// Interval` at close in milliseconds (`Client::disconnect_with`); negative
/// is none (R7). A non-zero interval where CONNECT declared zero is a
/// Protocol Error, refused before sending with `-WEIDA_MQTT_ECONFIGURATION`.
///
/// # Safety
///
/// As `weida_mqtt_client_disconnect`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_client_disconnect_with(
    c: *const weida_mqtt_client,
    reason_code: c_int,
    session_expiry_ms: i64,
    out: *mut *mut weida_mqtt_client_disconnect_op,
) -> c_int {
    let expiry = optional(session_expiry_ms).map(ms);
    // SAFETY: forwarded from this function's contract.
    unsafe { start_disconnect(c, reason_code, expiry, true, out) }
}

/// # Safety
///
/// As `weida_mqtt_client_disconnect`.
unsafe fn start_disconnect(
    c: *const weida_mqtt_client,
    reason_code: c_int,
    expiry: Option<std::time::Duration>,
    with: bool,
    out: *mut *mut weida_mqtt_client_disconnect_op,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let c = unsafe { borrow(c) }?;
        let reason = disconnect_reason(reason_code)?;
        let reactor = c.reactor.clone();
        let op = Op::start(reactor.exec(), async move {
            if with {
                c.client.disconnect_with(reason, expiry).await
            } else {
                c.client.disconnect(reason).await
            }
        });
        // SAFETY: `out` passed `out_ptr`.
        unsafe {
            write_out(
                out,
                into_handle(weida_mqtt_client_disconnect_op {
                    op,
                    _reactor: reactor,
                }),
            );
        }
        Ok(0)
    })
}

/// The readiness descriptor of a disconnect op.
///
/// # Safety
///
/// `op` is NULL or a live disconnect op; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_client_disconnect_op_fd(
    op: *const weida_mqtt_client_disconnect_op,
    out: *mut i64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_fd(op, out) }
}

/// Waits up to `timeout_ms` (R4) for the DISCONNECT to be sent.
/// `-WEIDA_MQTT_ENOT_CONNECTED` when the connection had ended already.
///
/// # Safety
///
/// `op` is NULL or a live disconnect op.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_client_disconnect_op_wait(
    op: *const weida_mqtt_client_disconnect_op,
    timeout_ms: i64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    guard(|| unsafe { weida_c_core::op_wait(op, timeout_ms) }.map(|()| 0))
}

/// Releases a disconnect op, aborting an unfinished one. NULL does nothing.
///
/// # Safety
///
/// `op` is NULL or a live disconnect op, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_client_disconnect_op_drop(
    op: *mut weida_mqtt_client_disconnect_op,
) {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_drop(op) }
}

/// The pending `Client::reauthenticate`.
pub struct weida_mqtt_client_reauthenticate_op {
    op: Arc<Op<()>>,
    _reactor: Reactor,
}

impl AsOp for weida_mqtt_client_reauthenticate_op {
    type Output = ();
    type Lib = Mqtt;
    fn op(&self) -> &Op<()> {
        &self.op
    }
}

/// Starts a re-authentication on the live connection
/// (`Client::reauthenticate`) with the method the connection was opened
/// with; other traffic continues during the exchange. The authentication
/// queue the connect was given must be served while it runs. Fails with
/// `-WEIDA_MQTT_ECONFIGURATION` when the connect named no method. Release
/// the op with `weida_mqtt_client_reauthenticate_op_drop`.
///
/// # Safety
///
/// `c` is NULL or a live client; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_client_reauthenticate(
    c: *const weida_mqtt_client,
    out: *mut *mut weida_mqtt_client_reauthenticate_op,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let c = unsafe { borrow(c) }?;
        let reactor = c.reactor.clone();
        let op = Op::start(
            reactor.exec(),
            async move { c.client.reauthenticate().await },
        );
        // SAFETY: `out` passed `out_ptr`.
        unsafe {
            write_out(
                out,
                into_handle(weida_mqtt_client_reauthenticate_op {
                    op,
                    _reactor: reactor,
                }),
            );
        }
        Ok(0)
    })
}

/// The readiness descriptor of a reauthenticate op.
///
/// # Safety
///
/// `op` is NULL or a live reauthenticate op; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_client_reauthenticate_op_fd(
    op: *const weida_mqtt_client_reauthenticate_op,
    out: *mut i64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_fd(op, out) }
}

/// Waits up to `timeout_ms` (R4) for the server to accept or refuse. A
/// refusal closes the connection ([MQTT-4.12.1-2]): it fails here with
/// `-WEIDA_MQTT_EAUTHENTICATION_FAILED` and arrives as an event.
///
/// # Safety
///
/// `op` is NULL or a live reauthenticate op.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_client_reauthenticate_op_wait(
    op: *const weida_mqtt_client_reauthenticate_op,
    timeout_ms: i64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    guard(|| unsafe { weida_c_core::op_wait(op, timeout_ms) }.map(|()| 0))
}

/// Releases a reauthenticate op, aborting an unfinished one. NULL does
/// nothing.
///
/// # Safety
///
/// `op` is NULL or a live reauthenticate op, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_client_reauthenticate_op_drop(
    op: *mut weida_mqtt_client_reauthenticate_op,
) {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_drop(op) }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::machinery::WEIDA_MQTT_EINVAL;
    use std::ptr::{null, null_mut};

    /// Every export that takes a handle refuses NULL without touching memory
    /// and records `-EINVAL`; nothing here needs a connection.
    #[test]
    fn a_null_handle_is_refused_by_every_start_function() {
        let mut connect = null_mut();
        let mut publish = null_mut();
        let mut subscribe = null_mut();
        let mut unsubscribe = null_mut();
        let mut ping = null_mut();
        let mut disconnect = null_mut();
        let mut reauth = null_mut();
        // SAFETY: NULL handles on purpose and writable out-parameters.
        unsafe {
            assert_eq!(
                weida_mqtt_client_connect(null(), c"h:1".as_ptr(), null(), &mut connect),
                -WEIDA_MQTT_EINVAL
            );
            assert_eq!(
                weida_mqtt_client_publish(null(), null(), &mut publish),
                -WEIDA_MQTT_EINVAL
            );
            assert_eq!(
                weida_mqtt_client_subscribe(null(), null(), 0, &mut subscribe),
                -WEIDA_MQTT_EINVAL
            );
            assert_eq!(
                weida_mqtt_client_unsubscribe(null(), null(), 0, &mut unsubscribe),
                -WEIDA_MQTT_EINVAL
            );
            assert_eq!(
                weida_mqtt_client_ping(null(), &mut ping),
                -WEIDA_MQTT_EINVAL
            );
            assert_eq!(
                weida_mqtt_client_disconnect(null(), 0, &mut disconnect),
                -WEIDA_MQTT_EINVAL
            );
            assert_eq!(
                weida_mqtt_client_reauthenticate(null(), &mut reauth),
                -WEIDA_MQTT_EINVAL
            );
        }
        for out in [
            connect.cast::<()>(),
            publish.cast(),
            subscribe.cast(),
            unsubscribe.cast(),
            ping.cast(),
            disconnect.cast(),
            reauth.cast(),
        ] {
            assert!(out.is_null(), "a refused call writes no handle");
        }
    }

    #[test]
    fn the_getters_of_no_client_say_nothing() {
        let mut len = 0usize;
        // SAFETY: NULL handles on purpose.
        unsafe {
            assert_eq!(weida_mqtt_client_session_present(null()), 0);
            assert_eq!(weida_mqtt_client_is_encrypted(null()), 0);
            assert_eq!(weida_mqtt_client_resumption(null()), -1);
            assert!(weida_mqtt_client_client_id(null(), &mut len).is_null());
            assert!(weida_mqtt_client_response_information(null(), &mut len).is_null());
            weida_mqtt_client_drop(null_mut());
            assert_eq!(weida_mqtt_completion_is_error(-1), 0);
            assert_eq!(weida_mqtt_completion_is_error(0x10), 0);
            assert_eq!(weida_mqtt_completion_is_error(0x87), 1);
        }
    }
}
