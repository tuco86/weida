//! The connection: the connect ops, the accessors, and one op per operation
//! (docs/c/nats.md, "Connecting" and "Operations"; R3b).

use std::ffi::{c_char, c_int};

use std::sync::Arc;

use weida_c_core::value::{count, ms, value_or_default};
use weida_c_core::{
    AsOp, Reactor, borrow, bytes, cstr, guard, guard_or, into_handle, out_ptr, release, write_out,
};
use weida_nats_rs::{Connection, Message, State};

use crate::context::weida_nats_context;
use crate::error::{Nats, configuration};
use crate::info::{weida_nats_info, weida_nats_state};
use crate::message::{headers_in, weida_nats_headers, weida_nats_message, weida_nats_replies};
use crate::nonce::weida_nats_nonce_queue;
use crate::op::{Op, op_drop, op_fd};
use crate::options::{MAX_QUEUE, weida_nats_connection_options};
use crate::refusal::weida_nats_refusals;
use crate::subscription::weida_nats_subscription;
use crate::tls::{build, weida_nats_tls_client};
use weida_c_core::tls::ClientTlsBuilder;
use weida_c_core::value::Builder;

/// The application's end of one connection (`Connection`): every call on it
/// is thread-safe (R5), and an operation is an op (R3b) that holds the
/// connection until it finishes. Releasing the last reference drops the
/// Rust `Connection` as the Rust library does; say goodbye with
/// `weida_nats_connection_close` first.
pub struct weida_nats_connection {
    connection: Connection,
    reactor: Reactor,
}

/// The pending `Connection::connect` or `Connection::connect_tls`.
pub struct weida_nats_connection_connect_op {
    op: Arc<Op<Connection>>,
    reactor: Reactor,
}

impl AsOp for weida_nats_connection_connect_op {
    type Output = Connection;
    type Lib = Nats;
    fn op(&self) -> &Op<Connection> {
        &self.op
    }
}

/// Starts the connect both `weida_nats_connection_connect*` functions are.
///
/// # Safety
///
/// The pointers are as the exports' contracts say; `tls` is read only when
/// `with_tls` is true.
#[allow(clippy::too_many_arguments)]
unsafe fn start_connect(
    ctx: *const weida_nats_context,
    host: *const c_char,
    port: u16,
    options: *const weida_nats_connection_options,
    tls: Option<*const weida_nats_tls_client>,
    nonce: *const weida_nats_nonce_queue,
    out: *mut *mut weida_nats_connection_connect_op,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let (ctx, host, settings) = unsafe {
            (
                borrow(ctx)?,
                cstr(host)?.to_owned(),
                value_or_default(options)?,
            )
        };
        // SAFETY: forwarded from this function's contract.
        let tls: Option<ClientTlsBuilder> = match tls {
            None => None,
            Some(tls) => Some(unsafe { borrow(tls) }?.get()),
        };
        // SAFETY: forwarded from this function's contract.
        let signer = if nonce.is_null() {
            None
        } else {
            Some(unsafe { borrow(nonce) }?.signer())
        };
        let reactor = ctx.reactor.clone();
        let exec = reactor.exec().clone();
        let op = Op::start(reactor.exec(), async move {
            // What the library will judge is judged here, in the op: the
            // start function fails only for what the ABI itself refuses.
            let mut options = settings.into_options(signer)?;
            match tls {
                None => Connection::connect(&exec, &host, port, options).await,
                Some(builder) => {
                    let built = build(&builder)?;
                    if let Some(name) = built.server_name {
                        options.tls_server_name = Some(name.to_str().into_owned());
                    }
                    Connection::connect_tls(&exec, &host, port, options, built.config).await
                }
            }
        });
        // SAFETY: `out` passed `out_ptr`.
        unsafe {
            write_out(
                out,
                into_handle(weida_nats_connection_connect_op { op, reactor }),
            )
        };
        Ok(0)
    })
}

/// Connects to `host:port` over plain TCP (`Connection::connect`) and waits
/// for the server's `INFO`, sends `CONNECT` and waits for the `PONG` that
/// confirms it. `options` is copied now (NULL is the defaults); `nonce` is
/// the queue that answers the server's nonce, which NKey and signed-JWT
/// credentials need and nothing else takes (NULL for none). Never blocks;
/// the connect runs as the op written to `out`. A server whose `INFO` demands
/// TLS fails the op with `-WEIDA_NATS_ETLS_REQUIRED`. Serve `nonce` while the
/// op runs: put `weida_nats_nonce_queue_fd` in the same `weida_nats_poll` set
/// as the op's descriptor, or serve it on another thread. Release the op
/// with `weida_nats_connection_connect_op_drop`.
///
/// # Safety
///
/// `ctx` is NULL or a live context; `host` is NULL or a NUL-terminated
/// string; `options` is NULL or live options; `nonce` is NULL or a live
/// queue; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_connection_connect(
    ctx: *const weida_nats_context,
    host: *const c_char,
    port: u16,
    options: *const weida_nats_connection_options,
    nonce: *const weida_nats_nonce_queue,
    out: *mut *mut weida_nats_connection_connect_op,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { start_connect(ctx, host, port, options, None, nonce, out) }
}

/// As `weida_nats_connection_connect`, completing TLS before any ordinary
/// traffic (`Connection::connect_tls`). **Handing over TLS terms is asking
/// for TLS**: the first `INFO` arrives before TLS and before authentication,
/// so TLS is upgraded whatever it says, and a server whose `INFO` offers none
/// is `-WEIDA_NATS_ETLS` before a `CONNECT` is written. `tls` is copied and
/// built by the op: terms the core's builder refuses (verifying with no
/// trust anchor, say) are `-WEIDA_NATS_ECONFIGURATION` there. `tls` must not
/// be NULL. The name the certificate must carry is the terms' own, else the
/// options' `tls_server_name`, else `host`.
///
/// # Safety
///
/// As `weida_nats_connection_connect`; `tls` is NULL or live terms.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_connection_connect_tls(
    ctx: *const weida_nats_context,
    host: *const c_char,
    port: u16,
    options: *const weida_nats_connection_options,
    tls: *const weida_nats_tls_client,
    nonce: *const weida_nats_nonce_queue,
    out: *mut *mut weida_nats_connection_connect_op,
) -> c_int {
    if tls.is_null() {
        return guard(|| Err(weida_c_core::null_arg()));
    }
    // SAFETY: forwarded from this function's contract.
    unsafe { start_connect(ctx, host, port, options, Some(tls), nonce, out) }
}

/// The readiness descriptor of a connect op: readable once it finished.
///
/// # Safety
///
/// `op` is NULL or a live connect op; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_connection_connect_op_fd(
    op: *const weida_nats_connection_connect_op,
    out: *mut i64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_fd(op, out) }
}

/// Waits up to `timeout_ms` (R4) for the connect and writes the connection
/// to `out`. A refused connect fails here with the library's codes:
/// `-WEIDA_NATS_EIO`, `-WEIDA_NATS_EHANDSHAKE_TIMEOUT`,
/// `-WEIDA_NATS_ESERVER` (the server's sentence is
/// `weida_nats_last_error_condition`), `-WEIDA_NATS_EAUTHENTICATION_REQUIRED`,
/// `-WEIDA_NATS_ETLS_REQUIRED`, `-WEIDA_NATS_ETLS`, `-WEIDA_NATS_ESIGNATURE`,
/// `-WEIDA_NATS_ECONFIGURATION`, ...; `-WEIDA_NATS_EAGAIN`,
/// `-WEIDA_NATS_EINTR`; a second wait is `-WEIDA_NATS_ECLOSED`. Release the
/// result with `weida_nats_connection_drop`.
///
/// # Safety
///
/// `op` is NULL or a live connect op; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_connection_connect_op_wait(
    op: *const weida_nats_connection_connect_op,
    timeout_ms: i64,
    out: *mut *mut weida_nats_connection,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let h = unsafe { borrow(op) }?;
        let connection = h.op.wait(timeout_ms)?;
        let handle = weida_nats_connection {
            connection,
            reactor: h.reactor.clone(),
        };
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, into_handle(handle)) };
        Ok(0)
    })
}

/// Releases a connect op, aborting an unfinished connect. NULL does nothing.
///
/// # Safety
///
/// `op` is NULL or a live connect op, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_connection_connect_op_drop(
    op: *mut weida_nats_connection_connect_op,
) {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_drop(op) }
}

/// `Connection::info`: the latest `INFO`, handshake or asynchronous, as a
/// read-only snapshot. Release it with `weida_nats_info_drop`.
///
/// # Safety
///
/// `c` is NULL or a live connection; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_connection_info(
    c: *const weida_nats_connection,
    out: *mut *mut weida_nats_info,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let c = unsafe { borrow(c) }?;
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, into_handle(weida_nats_info::new(c.connection.info()))) };
        Ok(0)
    })
}

/// `Connection::refusals`: a reader of the refusals the server sends from
/// now on, which is where the application learns that a publish was not
/// accepted (Core NATS has no acknowledgement to return it in). Release it
/// with `weida_nats_refusals_drop`.
///
/// # Safety
///
/// `c` is NULL or a live connection; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_connection_refusals(
    c: *const weida_nats_connection,
    out: *mut *mut weida_nats_refusals,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let c = unsafe { borrow(c) }?;
        let refusals = weida_nats_refusals::new(c.connection.refusals(), c.reactor.clone());
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, into_handle(refusals)) };
        Ok(0)
    })
}

/// `Connection::max_payload`: the server's `max_payload` as the last `INFO`
/// left it, the bound every publish is checked against before anything is
/// written.
///
/// # Safety
///
/// `c` is NULL or a live connection; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_connection_max_payload(
    c: *const weida_nats_connection,
    out: *mut u64,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let c = unsafe { borrow(c) }?;
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, c.connection.max_payload()) };
        Ok(0)
    })
}

/// `Connection::headers_supported`: 1 when `headers` was negotiated, and
/// therefore `HPUB` may be written and a `NATS/1.0 503` can arrive; 0
/// otherwise and for NULL.
///
/// # Safety
///
/// `c` is NULL or a live connection.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_connection_headers_supported(
    c: *const weida_nats_connection,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || {
        unsafe { borrow(c) }.map_or(0, |c| c_int::from(c.connection.headers_supported()))
    })
}

/// `Connection::is_lame_duck`: 1 when the server has announced Lame Duck
/// Mode; 0 otherwise and for NULL.
///
/// # Safety
///
/// `c` is NULL or a live connection.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_connection_is_lame_duck(
    c: *const weida_nats_connection,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || {
        unsafe { borrow(c) }.map_or(0, |c| c_int::from(c.connection.is_lame_duck()))
    })
}

/// `Connection::state`: where the connection is now, as a read-only
/// snapshot. Release it with `weida_nats_state_drop`.
///
/// # Safety
///
/// `c` is NULL or a live connection; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_connection_state(
    c: *const weida_nats_connection,
    out: *mut *mut weida_nats_state,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let c = unsafe { borrow(c) }?;
        let state = weida_nats_state::new(&c.connection.state());
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, into_handle(state)) };
        Ok(0)
    })
}

/// Releases the caller's reference to a connection. Dropping the last one
/// drops the Rust `Connection`; say goodbye with
/// `weida_nats_connection_close` first. NULL does nothing.
///
/// # Safety
///
/// `c` is NULL or a live connection, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_connection_drop(c: *mut weida_nats_connection) {
    // SAFETY: forwarded from this function's contract.
    weida_c_core::guard_void(|| drop(unsafe { release(c) }));
}

/// The pending `Connection::publish` or `Connection::publish_with`.
pub struct weida_nats_connection_publish_op {
    op: Arc<Op<()>>,
    _reactor: Reactor,
}

impl AsOp for weida_nats_connection_publish_op {
    type Output = ();
    type Lib = Nats;
    fn op(&self) -> &Op<()> {
        &self.op
    }
}

/// Starts a publish or a request-less `PUB`; shared by both exports.
///
/// # Safety
///
/// The pointers are as the exports' contracts say.
unsafe fn start_publish(
    c: *const weida_nats_connection,
    subject: *const c_char,
    reply_to: *const c_char,
    headers: *const weida_nats_headers,
    data: *const u8,
    len: usize,
    out: *mut *mut weida_nats_connection_publish_op,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let (c, subject, reply_to, payload) = unsafe {
            (
                borrow(c)?,
                cstr(subject)?.to_owned(),
                weida_c_core::value::optional_str(reply_to)?,
                bytes(data, len)?.to_vec(),
            )
        };
        let headers = headers_in(headers)?;
        let connection = c.connection.clone();
        let reactor = c.reactor.clone();
        let op = Op::start(reactor.exec(), async move {
            connection
                .publish_with(
                    subject,
                    reply_to.as_deref().map(str::as_bytes),
                    headers.as_ref(),
                    payload,
                )
                .await
        });
        // SAFETY: `out` passed `out_ptr`.
        unsafe {
            write_out(
                out,
                into_handle(weida_nats_connection_publish_op {
                    op,
                    _reactor: reactor,
                }),
            );
        }
        Ok(0)
    })
}

/// Publishes `data` on `subject` (`Connection::publish`, `PUB`). Never
/// blocks; the publish runs as the op written to `out`. **Success means the
/// operation was queued for the driver and nothing more**: Core NATS has no
/// publish acknowledgement. A payload above the server's `max_payload` fails
/// the op with `-WEIDA_NATS_EPAYLOAD_TOO_LARGE` before anything is written;
/// a subject the client will not put on the wire, with
/// `-WEIDA_NATS_EINVALID_SUBJECT`. Learn that the server refused it from
/// `weida_nats_connection_refusals`. Release the op with
/// `weida_nats_connection_publish_op_drop`.
///
/// # Safety
///
/// `c` is NULL or a live connection; `subject` is NULL or a NUL-terminated
/// string; `data` is NULL (only with `len == 0`) or `len` readable bytes;
/// `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_connection_publish(
    c: *const weida_nats_connection,
    subject: *const c_char,
    data: *const u8,
    len: usize,
    out: *mut *mut weida_nats_connection_publish_op,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe {
        start_publish(
            c,
            subject,
            std::ptr::null(),
            std::ptr::null(),
            data,
            len,
            out,
        )
    }
}

/// As `weida_nats_connection_publish`, with an optional reply subject
/// (`reply_to`, NULL for none; what makes a publication a request) and an
/// optional header block (`headers`, NULL for none; `HPUB`, copied now). A
/// block needs `weida_nats_connection_headers_supported`: otherwise the op
/// fails with `-WEIDA_NATS_EHEADERS_UNSUPPORTED`. `Connection::publish_with`.
///
/// # Safety
///
/// As `weida_nats_connection_publish`; `reply_to` is NULL or a
/// NUL-terminated string; `headers` is NULL or a live block.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_connection_publish_with(
    c: *const weida_nats_connection,
    subject: *const c_char,
    reply_to: *const c_char,
    headers: *const weida_nats_headers,
    data: *const u8,
    len: usize,
    out: *mut *mut weida_nats_connection_publish_op,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { start_publish(c, subject, reply_to, headers, data, len, out) }
}

/// The readiness descriptor of a publish op.
///
/// # Safety
///
/// `op` is NULL or a live publish op; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_connection_publish_op_fd(
    op: *const weida_nats_connection_publish_op,
    out: *mut i64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_fd(op, out) }
}

/// Waits up to `timeout_ms` (R4) for the publish to be queued. A failure is
/// the library's: `-WEIDA_NATS_EPAYLOAD_TOO_LARGE`,
/// `-WEIDA_NATS_ECONTROL_LINE_TOO_LONG`, `-WEIDA_NATS_EHEADERS_UNSUPPORTED`,
/// `-WEIDA_NATS_EINVALID_SUBJECT`, `-WEIDA_NATS_EENCODE`,
/// `-WEIDA_NATS_ECONNECTION_GONE`, ...
///
/// # Safety
///
/// `op` is NULL or a live publish op.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_connection_publish_op_wait(
    op: *const weida_nats_connection_publish_op,
    timeout_ms: i64,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        unsafe { weida_c_core::op_wait(op, timeout_ms) }?;
        Ok(0)
    })
}

/// Releases a publish op; one unfinished is aborted. NULL does nothing.
///
/// # Safety
///
/// `op` is NULL or a live publish op, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_connection_publish_op_drop(
    op: *mut weida_nats_connection_publish_op,
) {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_drop(op) }
}

/// The pending `Connection::subscribe` or
/// `Connection::subscribe_with_queue_group`.
pub struct weida_nats_connection_subscribe_op {
    op: Arc<Op<weida_nats_rs::Subscription>>,
    reactor: Reactor,
}

impl AsOp for weida_nats_connection_subscribe_op {
    type Output = weida_nats_rs::Subscription;
    type Lib = Nats;
    fn op(&self) -> &Op<weida_nats_rs::Subscription> {
        &self.op
    }
}

/// Starts a subscribe; shared by both exports.
///
/// # Safety
///
/// The pointers are as the exports' contracts say.
unsafe fn start_subscribe(
    c: *const weida_nats_connection,
    subject: *const c_char,
    queue_group: Option<*const c_char>,
    out: *mut *mut weida_nats_connection_subscribe_op,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let (c, subject) = unsafe { (borrow(c)?, cstr(subject)?.to_owned()) };
        // SAFETY: forwarded from this function's contract.
        let group = match queue_group {
            None => None,
            Some(group) => Some(unsafe { cstr(group) }?.to_owned()),
        };
        let connection = c.connection.clone();
        let reactor = c.reactor.clone();
        let op = Op::start(reactor.exec(), async move {
            match group {
                None => connection.subscribe(subject).await,
                Some(group) => connection.subscribe_with_queue_group(subject, group).await,
            }
        });
        // SAFETY: `out` passed `out_ptr`.
        unsafe {
            write_out(
                out,
                into_handle(weida_nats_connection_subscribe_op { op, reactor }),
            );
        }
        Ok(0)
    })
}

/// Subscribes to `subject`, which may hold the wildcards `*` and `>`
/// (`Connection::subscribe`, `SUB`): ordinary interest, one copy per
/// matching publication. Never blocks; the subscribe runs as the op written
/// to `out`. A pattern the client will not send fails the op with
/// `-WEIDA_NATS_EINVALID_SUBJECT`, a full subscription table with
/// `-WEIDA_NATS_ETOO_MANY_SUBSCRIPTIONS`. Release the op with
/// `weida_nats_connection_subscribe_op_drop`.
///
/// # Safety
///
/// `c` is NULL or a live connection; `subject` is NULL or a NUL-terminated
/// string; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_connection_subscribe(
    c: *const weida_nats_connection,
    subject: *const c_char,
    out: *mut *mut weida_nats_connection_subscribe_op,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { start_subscribe(c, subject, None, out) }
}

/// As `weida_nats_connection_subscribe`, joining the queue group
/// `queue_group` (`Connection::subscribe_with_queue_group`,
/// `SUB <subject> <queue group> <sid>`): one copy per publication between
/// all members of the group. A name with whitespace or a control byte, or an
/// empty one, fails the op with `-WEIDA_NATS_EINVALID_SUBJECT`.
///
/// # Safety
///
/// As `weida_nats_connection_subscribe`; `queue_group` is NULL or a
/// NUL-terminated string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_connection_subscribe_with_queue_group(
    c: *const weida_nats_connection,
    subject: *const c_char,
    queue_group: *const c_char,
    out: *mut *mut weida_nats_connection_subscribe_op,
) -> c_int {
    if queue_group.is_null() {
        return guard(|| Err(weida_c_core::null_arg()));
    }
    // SAFETY: forwarded from this function's contract.
    unsafe { start_subscribe(c, subject, Some(queue_group), out) }
}

/// The readiness descriptor of a subscribe op.
///
/// # Safety
///
/// `op` is NULL or a live subscribe op; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_connection_subscribe_op_fd(
    op: *const weida_nats_connection_subscribe_op,
    out: *mut i64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_fd(op, out) }
}

/// Waits up to `timeout_ms` (R4) for the subscribe and writes the
/// subscription to `out`. Release it with `weida_nats_subscription_drop`.
///
/// # Safety
///
/// `op` is NULL or a live subscribe op; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_connection_subscribe_op_wait(
    op: *const weida_nats_connection_subscribe_op,
    timeout_ms: i64,
    out: *mut *mut weida_nats_subscription,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let h = unsafe { borrow(op) }?;
        let subscription = h.op.wait(timeout_ms)?;
        let handle = weida_nats_subscription::new(subscription, h.reactor.clone());
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, into_handle(handle)) };
        Ok(0)
    })
}

/// Releases a subscribe op; one unfinished is aborted. NULL does nothing.
///
/// # Safety
///
/// `op` is NULL or a live subscribe op, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_connection_subscribe_op_drop(
    op: *mut weida_nats_connection_subscribe_op,
) {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_drop(op) }
}

/// The pending `Connection::request`.
pub struct weida_nats_connection_request_op {
    op: Arc<Op<Message>>,
    _reactor: Reactor,
}

impl AsOp for weida_nats_connection_request_op {
    type Output = Message;
    type Lib = Nats;
    fn op(&self) -> &Op<Message> {
        &self.op
    }
}

/// Publishes a request on `subject` and waits for one reply, for at most
/// `window_ms` (`Connection::request`). **The window is not optional**: a
/// request that can hang is the failure the Rust API makes impossible, and it
/// is a different thing from the `timeout_ms` of the op's wait (R4). Three
/// outcomes, three facts: a reply, `-WEIDA_NATS_ENO_RESPONDERS` (nobody was
/// subscribed, in one round trip, where `headers` and `no_responders` were
/// negotiated) and `-WEIDA_NATS_EREQUEST_TIMEOUT` (the window elapsed).
/// Never blocks; the request runs as the op written to `out`. Release the op
/// with `weida_nats_connection_request_op_drop`.
///
/// # Safety
///
/// `c` is NULL or a live connection; `subject` is NULL or a NUL-terminated
/// string; `data` is NULL (only with `len == 0`) or `len` readable bytes;
/// `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_connection_request(
    c: *const weida_nats_connection,
    subject: *const c_char,
    data: *const u8,
    len: usize,
    window_ms: u64,
    out: *mut *mut weida_nats_connection_request_op,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let (c, subject, payload) = unsafe {
            (
                borrow(c)?,
                cstr(subject)?.to_owned(),
                bytes(data, len)?.to_vec(),
            )
        };
        let connection = c.connection.clone();
        let reactor = c.reactor.clone();
        let window = ms(window_ms);
        let op = Op::start(reactor.exec(), async move {
            connection.request(subject, payload, window).await
        });
        // SAFETY: `out` passed `out_ptr`.
        unsafe {
            write_out(
                out,
                into_handle(weida_nats_connection_request_op {
                    op,
                    _reactor: reactor,
                }),
            );
        }
        Ok(0)
    })
}

/// The readiness descriptor of a request op.
///
/// # Safety
///
/// `op` is NULL or a live request op; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_connection_request_op_fd(
    op: *const weida_nats_connection_request_op,
    out: *mut i64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_fd(op, out) }
}

/// Waits up to `timeout_ms` (R4) for the reply and writes it to `out`.
/// Release it with `weida_nats_message_drop`.
///
/// # Safety
///
/// `op` is NULL or a live request op; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_connection_request_op_wait(
    op: *const weida_nats_connection_request_op,
    timeout_ms: i64,
    out: *mut *mut weida_nats_message,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let message = unsafe { weida_c_core::op_wait(op, timeout_ms) }?;
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, into_handle(weida_nats_message::new(message))) };
        Ok(0)
    })
}

/// Releases a request op; one unfinished is aborted. NULL does nothing.
///
/// # Safety
///
/// `op` is NULL or a live request op, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_connection_request_op_drop(
    op: *mut weida_nats_connection_request_op,
) {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_drop(op) }
}

/// The pending `Connection::request_many`.
pub struct weida_nats_connection_request_many_op {
    op: Arc<Op<Vec<Message>>>,
    _reactor: Reactor,
}

impl AsOp for weida_nats_connection_request_many_op {
    type Output = Vec<Message>;
    type Lib = Nats;
    fn op(&self) -> &Op<Vec<Message>> {
        &self.op
    }
}

/// Publishes a request on `subject` and collects every reply that arrives
/// inside `window_ms`, up to `max_responses` (`Connection::request_many`):
/// scatter-gather. The op finishes when the window closes (or the replies
/// are all in) with **what arrived, which may be nothing**: an empty
/// collection is a result. A `NATS/1.0 503` is still
/// `-WEIDA_NATS_ENO_RESPONDERS`. `max_responses` must be at least 1, or the
/// op fails with `-WEIDA_NATS_ECONFIGURATION`.
///
/// # Safety
///
/// As `weida_nats_connection_request`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_connection_request_many(
    c: *const weida_nats_connection,
    subject: *const c_char,
    data: *const u8,
    len: usize,
    window_ms: u64,
    max_responses: u64,
    out: *mut *mut weida_nats_connection_request_many_op,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let (c, subject, payload) = unsafe {
            (
                borrow(c)?,
                cstr(subject)?.to_owned(),
                bytes(data, len)?.to_vec(),
            )
        };
        let connection = c.connection.clone();
        let reactor = c.reactor.clone();
        let (window, max) = (ms(window_ms), count(max_responses));
        let op = Op::start(reactor.exec(), async move {
            if max > MAX_QUEUE {
                return Err(configuration(format!(
                    "max_responses must be at most {MAX_QUEUE}, and is {max}: a collection of that size cannot be built"
                )));
            }
            connection.request_many(subject, payload, window, max).await
        });
        // SAFETY: `out` passed `out_ptr`.
        unsafe {
            write_out(
                out,
                into_handle(weida_nats_connection_request_many_op {
                    op,
                    _reactor: reactor,
                }),
            );
        }
        Ok(0)
    })
}

/// The readiness descriptor of a scatter-gather op.
///
/// # Safety
///
/// `op` is NULL or a live scatter-gather op; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_connection_request_many_op_fd(
    op: *const weida_nats_connection_request_many_op,
    out: *mut i64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_fd(op, out) }
}

/// Waits up to `timeout_ms` (R4) for the collection and writes it to `out`.
/// Release it with `weida_nats_replies_drop`.
///
/// # Safety
///
/// `op` is NULL or a live scatter-gather op; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_connection_request_many_op_wait(
    op: *const weida_nats_connection_request_many_op,
    timeout_ms: i64,
    out: *mut *mut weida_nats_replies,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let messages = unsafe { weida_c_core::op_wait(op, timeout_ms) }?;
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, into_handle(weida_nats_replies::new(messages))) };
        Ok(0)
    })
}

/// Releases a scatter-gather op; one unfinished is aborted. NULL does
/// nothing.
///
/// # Safety
///
/// `op` is NULL or a live scatter-gather op, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_connection_request_many_op_drop(
    op: *mut weida_nats_connection_request_many_op,
) {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_drop(op) }
}

/// The pending `Connection::flush`.
pub struct weida_nats_connection_flush_op {
    op: Arc<Op<()>>,
    _reactor: Reactor,
}

impl AsOp for weida_nats_connection_flush_op {
    type Output = ();
    type Lib = Nats;
    fn op(&self) -> &Op<()> {
        &self.op
    }
}

/// `PING`, answered when the `PONG` comes back (`Connection::flush`): the
/// protocol's only round trip, and so the only way to learn that the server
/// has read everything written before it. **Not a delivery confirmation**:
/// Core NATS has none. Never blocks; the flush runs as the op written to
/// `out`, within the connection's `handshake_timeout`
/// (`-WEIDA_NATS_EHANDSHAKE_TIMEOUT`).
///
/// # Safety
///
/// `c` is NULL or a live connection; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_connection_flush(
    c: *const weida_nats_connection,
    out: *mut *mut weida_nats_connection_flush_op,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let c = unsafe { borrow(c) }?;
        let connection = c.connection.clone();
        let reactor = c.reactor.clone();
        let op = Op::start(reactor.exec(), async move { connection.flush().await });
        // SAFETY: `out` passed `out_ptr`.
        unsafe {
            write_out(
                out,
                into_handle(weida_nats_connection_flush_op {
                    op,
                    _reactor: reactor,
                }),
            );
        }
        Ok(0)
    })
}

/// The readiness descriptor of a flush op.
///
/// # Safety
///
/// `op` is NULL or a live flush op; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_connection_flush_op_fd(
    op: *const weida_nats_connection_flush_op,
    out: *mut i64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_fd(op, out) }
}

/// Waits up to `timeout_ms` (R4) for the `PONG`.
///
/// # Safety
///
/// `op` is NULL or a live flush op.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_connection_flush_op_wait(
    op: *const weida_nats_connection_flush_op,
    timeout_ms: i64,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        unsafe { weida_c_core::op_wait(op, timeout_ms) }?;
        Ok(0)
    })
}

/// Releases a flush op; one unfinished is aborted. NULL does nothing.
///
/// # Safety
///
/// `op` is NULL or a live flush op, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_connection_flush_op_drop(
    op: *mut weida_nats_connection_flush_op,
) {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_drop(op) }
}

/// The pending `Connection::close`.
pub struct weida_nats_connection_close_op {
    op: Arc<Op<()>>,
    _reactor: Reactor,
}

impl AsOp for weida_nats_connection_close_op {
    type Output = ();
    type Lib = Nats;
    fn op(&self) -> &Op<()> {
        &self.op
    }
}

/// Ends the connection (`Connection::close`): there is no `CLOSE` verb, so
/// every operation queued before this call is written first (within
/// `write_timeout`) and the transport is closed. Idempotent: closing a
/// closed connection succeeds. Never blocks; the close runs as the op
/// written to `out`.
///
/// # Safety
///
/// `c` is NULL or a live connection; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_connection_close(
    c: *const weida_nats_connection,
    out: *mut *mut weida_nats_connection_close_op,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let c = unsafe { borrow(c) }?;
        let connection = c.connection.clone();
        let reactor = c.reactor.clone();
        let op = Op::start(reactor.exec(), async move { connection.close().await });
        // SAFETY: `out` passed `out_ptr`.
        unsafe {
            write_out(
                out,
                into_handle(weida_nats_connection_close_op {
                    op,
                    _reactor: reactor,
                }),
            );
        }
        Ok(0)
    })
}

/// The readiness descriptor of a close op.
///
/// # Safety
///
/// `op` is NULL or a live close op; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_connection_close_op_fd(
    op: *const weida_nats_connection_close_op,
    out: *mut i64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_fd(op, out) }
}

/// Waits up to `timeout_ms` (R4) for the close.
///
/// # Safety
///
/// `op` is NULL or a live close op.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_connection_close_op_wait(
    op: *const weida_nats_connection_close_op,
    timeout_ms: i64,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        unsafe { weida_c_core::op_wait(op, timeout_ms) }?;
        Ok(0)
    })
}

/// Releases a close op; one unfinished is aborted. NULL does nothing.
///
/// # Safety
///
/// `op` is NULL or a live close op, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_connection_close_op_drop(
    op: *mut weida_nats_connection_close_op,
) {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_drop(op) }
}

/// The pending `Connection::lame_duck_notice`.
pub struct weida_nats_connection_lame_duck_notice_op {
    op: Arc<Op<bool>>,
    _reactor: Reactor,
}

impl AsOp for weida_nats_connection_lame_duck_notice_op {
    type Output = bool;
    type Lib = Nats;
    fn op(&self) -> &Op<bool> {
        &self.op
    }
}

/// Waits for the server's drain notice (`Connection::lame_duck_notice`): the
/// op finishes with 1 when an `INFO` carried `ldm: true` (the server has
/// stopped accepting new connections and is draining the ones it has, so the
/// caller has this much warning) and 0 when the connection ended first. Never
/// blocks; it runs as the op written to `out`.
///
/// # Safety
///
/// `c` is NULL or a live connection; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_connection_lame_duck_notice(
    c: *const weida_nats_connection,
    out: *mut *mut weida_nats_connection_lame_duck_notice_op,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let c = unsafe { borrow(c) }?;
        let connection = c.connection.clone();
        let reactor = c.reactor.clone();
        let op = Op::start(reactor.exec(), async move {
            Ok(connection.lame_duck_notice().await)
        });
        // SAFETY: `out` passed `out_ptr`.
        unsafe {
            write_out(
                out,
                into_handle(weida_nats_connection_lame_duck_notice_op {
                    op,
                    _reactor: reactor,
                }),
            );
        }
        Ok(0)
    })
}

/// The readiness descriptor of a lame-duck-notice op.
///
/// # Safety
///
/// `op` is NULL or a live lame-duck-notice op; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_connection_lame_duck_notice_op_fd(
    op: *const weida_nats_connection_lame_duck_notice_op,
    out: *mut i64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_fd(op, out) }
}

/// Waits up to `timeout_ms` (R4) for the notice and writes 1 or 0 to `out`.
///
/// # Safety
///
/// `op` is NULL or a live lame-duck-notice op; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_connection_lame_duck_notice_op_wait(
    op: *const weida_nats_connection_lame_duck_notice_op,
    timeout_ms: i64,
    out: *mut c_int,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let notice = unsafe { weida_c_core::op_wait(op, timeout_ms) }?;
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, c_int::from(notice)) };
        Ok(0)
    })
}

/// Releases a lame-duck-notice op; one unfinished is aborted. NULL does
/// nothing.
///
/// # Safety
///
/// `op` is NULL or a live lame-duck-notice op, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_connection_lame_duck_notice_op_drop(
    op: *mut weida_nats_connection_lame_duck_notice_op,
) {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_drop(op) }
}

/// The pending `Connection::closed`.
pub struct weida_nats_connection_closed_op {
    op: Arc<Op<State>>,
    _reactor: Reactor,
}

impl AsOp for weida_nats_connection_closed_op {
    type Output = State;
    type Lib = Nats;
    fn op(&self) -> &Op<State> {
        &self.op
    }
}

/// Waits for the connection to leave `WEIDA_NATS_STATE_CONNECTED`
/// (`Connection::closed`): the op finishes with the state it left to, which
/// says why it ended. Never blocks; it runs as the op written to `out`.
///
/// # Safety
///
/// `c` is NULL or a live connection; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_connection_closed(
    c: *const weida_nats_connection,
    out: *mut *mut weida_nats_connection_closed_op,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let c = unsafe { borrow(c) }?;
        let connection = c.connection.clone();
        let reactor = c.reactor.clone();
        let op = Op::start(reactor.exec(), async move { Ok(connection.closed().await) });
        // SAFETY: `out` passed `out_ptr`.
        unsafe {
            write_out(
                out,
                into_handle(weida_nats_connection_closed_op {
                    op,
                    _reactor: reactor,
                }),
            );
        }
        Ok(0)
    })
}

/// The readiness descriptor of a closed op.
///
/// # Safety
///
/// `op` is NULL or a live closed op; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_connection_closed_op_fd(
    op: *const weida_nats_connection_closed_op,
    out: *mut i64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_fd(op, out) }
}

/// Waits up to `timeout_ms` (R4) for the connection to end and writes its
/// state to `out`. Release it with `weida_nats_state_drop`.
///
/// # Safety
///
/// `op` is NULL or a live closed op; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_connection_closed_op_wait(
    op: *const weida_nats_connection_closed_op,
    timeout_ms: i64,
    out: *mut *mut weida_nats_state,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let state = unsafe { weida_c_core::op_wait(op, timeout_ms) }?;
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, into_handle(weida_nats_state::new(&state))) };
        Ok(0)
    })
}

/// Releases a closed op; one unfinished is aborted. NULL does nothing.
///
/// # Safety
///
/// `op` is NULL or a live closed op, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_connection_closed_op_drop(
    op: *mut weida_nats_connection_closed_op,
) {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_drop(op) }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::context::{weida_nats_context_drop, weida_nats_context_owned};
    use crate::error::WEIDA_NATS_ECONFIGURATION;
    use crate::machinery::{WEIDA_NATS_EAGAIN, WEIDA_NATS_EINVAL};
    use crate::options::{
        weida_nats_connection_options_drop, weida_nats_connection_options_new,
        weida_nats_connection_options_set_credentials_nkey,
        weida_nats_connection_options_set_require_tls,
        weida_nats_connection_options_set_subscription_queue,
    };
    use std::time::Duration;

    const WAIT: Duration = Duration::from_secs(10);

    fn context() -> *mut weida_nats_context {
        let mut ctx = std::ptr::null_mut();
        // SAFETY: a writable out-parameter.
        assert_eq!(unsafe { weida_nats_context_owned(1, &mut ctx) }, 0);
        ctx
    }

    /// Waits for a connect op that fails before it opens a socket, and
    /// returns its failure.
    fn failure_of(op: *mut weida_nats_connection_connect_op) -> c_int {
        let mut connection = std::ptr::null_mut();
        let mut rc = -WEIDA_NATS_EAGAIN;
        weida_testkit::poll_until("the connect fails", WAIT, || {
            // SAFETY: a live op and a writable out-parameter.
            rc = unsafe { weida_nats_connection_connect_op_wait(op, 20, &mut connection) };
            rc != -WEIDA_NATS_EAGAIN
        });
        assert!(connection.is_null());
        // SAFETY: a live op, dropped once.
        unsafe { weida_nats_connection_connect_op_drop(op) };
        rc
    }

    #[test]
    fn a_connect_names_its_missing_arguments_before_it_spawns() {
        let ctx = context();
        let mut op = std::ptr::null_mut();
        // SAFETY: live handles; NULL is the case under test where it appears.
        unsafe {
            assert_eq!(
                weida_nats_connection_connect(
                    ctx,
                    std::ptr::null(),
                    4222,
                    std::ptr::null(),
                    std::ptr::null(),
                    &mut op
                ),
                -WEIDA_NATS_EINVAL
            );
            assert_eq!(
                weida_nats_connection_connect(
                    std::ptr::null(),
                    c"127.0.0.1".as_ptr(),
                    4222,
                    std::ptr::null(),
                    std::ptr::null(),
                    &mut op
                ),
                -WEIDA_NATS_EINVAL
            );
            assert_eq!(
                weida_nats_connection_connect(
                    ctx,
                    c"127.0.0.1".as_ptr(),
                    4222,
                    std::ptr::null(),
                    std::ptr::null(),
                    std::ptr::null_mut()
                ),
                -WEIDA_NATS_EINVAL
            );
            // TLS terms are not optional for `connect_tls`.
            assert_eq!(
                weida_nats_connection_connect_tls(
                    ctx,
                    c"127.0.0.1".as_ptr(),
                    4222,
                    std::ptr::null(),
                    std::ptr::null(),
                    std::ptr::null(),
                    &mut op
                ),
                -WEIDA_NATS_EINVAL
            );
            assert!(op.is_null());
            weida_nats_context_drop(ctx);
        }
    }

    /// Credentials that sign need a queue, and the connect says so in its op
    /// rather than in the start function, before it opens a socket.
    #[test]
    fn an_nkey_without_a_queue_is_a_configuration_failure_of_the_op() {
        let ctx = context();
        let mut options = std::ptr::null_mut();
        let mut op = std::ptr::null_mut();
        // SAFETY: live handles and writable out-parameters.
        unsafe {
            assert_eq!(weida_nats_connection_options_new(&mut options), 0);
            assert_eq!(
                weida_nats_connection_options_set_credentials_nkey(options),
                0
            );
            assert_eq!(
                weida_nats_connection_connect(
                    ctx,
                    c"127.0.0.1".as_ptr(),
                    1,
                    options,
                    std::ptr::null(),
                    &mut op
                ),
                0
            );
        }
        assert_eq!(failure_of(op), -WEIDA_NATS_ECONFIGURATION);
        // SAFETY: live handles, dropped once.
        unsafe {
            weida_nats_connection_options_drop(options);
            weida_nats_context_drop(ctx);
        }
    }

    /// An option the Rust library refuses is the op's failure, not the start
    /// function's, and `require_tls` on a plain connect is one.
    #[test]
    fn options_the_library_refuses_fail_the_op() {
        let ctx = context();
        let mut options = std::ptr::null_mut();
        let mut op = std::ptr::null_mut();
        // SAFETY: live handles and writable out-parameters.
        unsafe {
            assert_eq!(weida_nats_connection_options_new(&mut options), 0);
            assert_eq!(weida_nats_connection_options_set_require_tls(options, 1), 0);
            assert_eq!(
                weida_nats_connection_connect(
                    ctx,
                    c"127.0.0.1".as_ptr(),
                    1,
                    options,
                    std::ptr::null(),
                    &mut op
                ),
                0
            );
        }
        assert_eq!(failure_of(op), -WEIDA_NATS_ECONFIGURATION);
        // SAFETY: live handles, dropped once.
        unsafe {
            weida_nats_connection_options_drop(options);
            weida_nats_context_drop(ctx);
        }
    }

    /// A queue no channel can hold is refused by the op, before a socket.
    #[test]
    fn a_queue_no_channel_can_hold_fails_the_connect_op() {
        let ctx = context();
        let mut options = std::ptr::null_mut();
        let mut op = std::ptr::null_mut();
        // SAFETY: live handles and writable out-parameters.
        unsafe {
            assert_eq!(weida_nats_connection_options_new(&mut options), 0);
            assert_eq!(
                weida_nats_connection_options_set_subscription_queue(options, 1 << 62),
                0
            );
            assert_eq!(
                weida_nats_connection_connect(
                    ctx,
                    c"127.0.0.1".as_ptr(),
                    1,
                    options,
                    std::ptr::null(),
                    &mut op
                ),
                0
            );
        }
        assert_eq!(failure_of(op), -WEIDA_NATS_ECONFIGURATION);
        // SAFETY: live handles, dropped once.
        unsafe {
            weida_nats_connection_options_drop(options);
            weida_nats_context_drop(ctx);
        }
    }

    #[test]
    fn the_getters_of_no_connection_say_nothing() {
        let mut max = 7u64;
        let mut info = std::ptr::null_mut();
        // SAFETY: NULL is the case under test.
        unsafe {
            assert_eq!(weida_nats_connection_headers_supported(std::ptr::null()), 0);
            assert_eq!(weida_nats_connection_is_lame_duck(std::ptr::null()), 0);
            assert_eq!(
                weida_nats_connection_max_payload(std::ptr::null(), &mut max),
                -WEIDA_NATS_EINVAL
            );
            assert_eq!(max, 7);
            assert_eq!(
                weida_nats_connection_info(std::ptr::null(), &mut info),
                -WEIDA_NATS_EINVAL
            );
            weida_nats_connection_drop(std::ptr::null_mut());
            weida_nats_connection_connect_op_drop(std::ptr::null_mut());
        }
    }
}
