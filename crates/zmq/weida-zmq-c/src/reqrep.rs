//! REQ and REP at the ABI: request-reply with its state machine (docs/c/zmq.md, "Sockets").

use std::ffi::{c_char, c_int};
use std::sync::Arc;

use weida_c_core::value::value_or_default;
use weida_c_core::{
    AsOp, Reactor, borrow, cstr, guard, guard_or, guard_void, into_handle, out_ptr, release,
    write_out,
};
use weida_zmq_rs::{
    Closer, Endpoint, MonitorEvents, Multipart, RepSocket, ReqSocket, Result, Sent,
};

use crate::context::weida_zmq_context;
use crate::endpoint::weida_zmq_endpoint;
use crate::error::{Zmq, fail};
use crate::held::{Held, Receives, Reports, Transmits};
use crate::message::weida_zmq_message;
use crate::monitor::weida_zmq_monitor;
use crate::op::{Op, op_drop, op_fd};
use crate::options::weida_zmq_socket_options;
use crate::output::{sent_wire, weida_zmq_discarded};
use crate::peers::weida_zmq_peers;
use crate::values::{WEIDA_ZMQ_SOCKET_TYPE_REP, WEIDA_ZMQ_SOCKET_TYPE_REQ};

impl Receives for ReqSocket {
    type Item = Multipart;

    async fn receive(&mut self, _forwarded: bool) -> Result<Multipart> {
        self.recv().await
    }
}

impl Transmits for ReqSocket {
    async fn transmit(&mut self, message: Multipart) -> Result<()> {
        self.send(message).await
    }

    fn transmit_now(&mut self, message: Multipart) -> Result<()> {
        self.try_send(message)
    }
}

/// A REQ socket (`ReqSocket`): one request out, one reply in, in that order (`-WEIDA_ZMQ_EFSM` otherwise).
/// Usable from any thread (R5): concurrent calls serialise on the socket's lock, and a call that needs the socket while an operation in flight holds it answers `-WEIDA_ZMQ_EAGAIN`, except `_close`, which ends that operation (docs/c/zmq.md, "Sockets and threads").
pub struct weida_zmq_req_socket {
    pub(crate) held: Held<ReqSocket, Multipart>,
    /// Closes the socket without its lock, so that `_close` ends an operation in flight
    /// instead of waiting for it.
    closer: Closer,
}

/// Opens the socket on `ctx`, against its `ZMQ_MAX_SOCKETS` ceiling, with `options` (NULL is the defaults): `ReqSocket::with_options`, and `ReqSocket::new` for NULL. Every option is honoured or refused **here**, where the socket is made: an option that means nothing for this socket type fails with `-WEIDA_ZMQ_EINVALID_VALUE` naming it, a terminated context with `-WEIDA_ZMQ_ETERM` and a full one with `-WEIDA_ZMQ_EMFILE`.
/// # Safety
///
/// `ctx` is NULL or a live context; `options` is NULL or live options; `out` is NULL or writable. Release the result with `weida_zmq_req_socket_drop`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_req_socket_new(
    ctx: *const weida_zmq_context,
    options: *const weida_zmq_socket_options,
    out: *mut *mut weida_zmq_req_socket,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let (ctx, options) = unsafe { (borrow(ctx)?, value_or_default(options)?) };
        let socket = ReqSocket::with_options(&ctx.context, options).map_err(fail)?;
        let made = weida_zmq_req_socket {
            closer: socket.closer(),
            held: Held::new(ctx.reactor.clone(), socket),
        };
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, into_handle(made)) };
        Ok(0)
    })
}

/// Releases the caller's reference to the socket. An operation still running holds the socket until it finishes, and the Rust socket is closed (`zmq_close`) when the last one ends. A wait on the handle returns `-WEIDA_ZMQ_ECLOSED`. NULL does nothing.
/// # Safety
///
/// `s` is NULL or a live socket, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_req_socket_drop(s: *mut weida_zmq_req_socket) {
    guard_void(|| {
        // SAFETY: forwarded from this function's contract.
        if let Some(s) = unsafe { release(s) } {
            s.held.close();
        }
    });
}

/// The pending `ReqSocket::bind`.
pub struct weida_zmq_req_socket_bind_op {
    op: Arc<Op<Endpoint>>,
    _reactor: Reactor,
}

impl AsOp for weida_zmq_req_socket_bind_op {
    type Output = Endpoint;
    type Lib = Zmq;
    fn op(&self) -> &Op<Endpoint> {
        &self.op
    }
}

/// Binds an endpoint (`ReqSocket::bind`); never blocks. The bind runs as the op written to `out`, which yields the endpoint actually bound: `tcp://127.0.0.1:0` comes back with the port the OS chose, the only way to learn a wildcard port (`ZMQ_LAST_ENDPOINT`). Release the op with `weida_zmq_req_socket_bind_op_drop`.
/// # Safety
///
/// `s` is NULL or a live socket; `endpoint` is NULL or a NUL-terminated string; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_req_socket_bind(
    s: *const weida_zmq_req_socket,
    endpoint: *const c_char,
    out: *mut *mut weida_zmq_req_socket_bind_op,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let (s, endpoint) = unsafe { (borrow(s)?, cstr(endpoint)?) };
        let op = s.held.with(|socket| s.held.start(socket.bind(endpoint)))?;
        let made = weida_zmq_req_socket_bind_op {
            op,
            _reactor: s.held.reactor().clone(),
        };
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, into_handle(made)) };
        Ok(0)
    })
}

/// The readiness descriptor of the op (R11).
/// # Safety
///
/// `op` is NULL or a live op; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_req_socket_bind_op_fd(
    op: *const weida_zmq_req_socket_bind_op,
    out: *mut i64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_fd(op, out) }
}

/// Waits up to `timeout_ms` (R4) for the bind and writes the endpoint bound to `out_endpoint`: `-WEIDA_ZMQ_EADDRINUSE`, `-WEIDA_ZMQ_EADDRNOTAVAIL` or `-WEIDA_ZMQ_EINVALID_VALUE` when it failed. Release the endpoint with `weida_zmq_endpoint_drop`.
/// # Safety
///
/// `op` is NULL or a live op; the outs are NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_req_socket_bind_op_wait(
    op: *const weida_zmq_req_socket_bind_op,
    timeout_ms: i64,
    out_endpoint: *mut *mut weida_zmq_endpoint,
) -> c_int {
    guard(|| {
        let out = out_ptr(out_endpoint)?;
        // SAFETY: forwarded from this function's contract.
        let endpoint = unsafe { weida_c_core::op_wait(op, timeout_ms) }?;
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, into_handle(weida_zmq_endpoint::new(endpoint))) };
        Ok(0)
    })
}

/// Releases the op; one unfinished is aborted, which releases the socket it holds. NULL does nothing.
/// # Safety
///
/// `op` is NULL or a live op, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_req_socket_bind_op_drop(op: *mut weida_zmq_req_socket_bind_op) {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_drop(op) }
}

/// Connects an endpoint (`ReqSocket::connect`). Returns as soon as the peer exists, like `zmq_connect`: the queue is there and the dialling happens behind it.
/// # Safety
///
/// `s` is NULL or a live socket; `endpoint` is NULL or a NUL-terminated string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_req_socket_connect(
    s: *const weida_zmq_req_socket,
    endpoint: *const c_char,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let (s, endpoint) = unsafe { (borrow(s)?, cstr(endpoint)?) };
        s.held
            .with(|socket| socket.connect(endpoint))?
            .map_err(fail)?;
        Ok(0)
    })
}

/// Stops accepting on an endpoint (`ReqSocket::unbind`). Peers already accepted there keep their connections. `-WEIDA_ZMQ_ENOENT` for an endpoint that was never bound.
/// # Safety
///
/// `s` is NULL or a live socket; `endpoint` is NULL or a NUL-terminated string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_req_socket_unbind(
    s: *const weida_zmq_req_socket,
    endpoint: *const c_char,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let (s, endpoint) = unsafe { (borrow(s)?, cstr(endpoint)?) };
        s.held
            .with(|socket| socket.unbind(endpoint))?
            .map_err(fail)?;
        Ok(0)
    })
}

/// Disconnects an endpoint (`ReqSocket::disconnect`), destroying its queue, and writes what it held to `out`: the messages queued for the peer and never sent, and the messages received from it and never read. `-WEIDA_ZMQ_ENOENT` for an endpoint that was never connected.
/// # Safety
///
/// `s` is NULL or a live socket; `endpoint` is NULL or a NUL-terminated string; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_req_socket_disconnect(
    s: *const weida_zmq_req_socket,
    endpoint: *const c_char,
    out: *mut weida_zmq_discarded,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let (s, endpoint) = unsafe { (borrow(s)?, cstr(endpoint)?) };
        let discarded = s
            .held
            .with(|socket| socket.disconnect(endpoint))?
            .map_err(fail)?;
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, discarded.into()) };
        Ok(0)
    })
}

/// `ReqSocket::last_endpoint` (`ZMQ_LAST_ENDPOINT`): the last endpoint bound or connected. Returns 1 and writes a new endpoint handle to `out`, or 0 when there has been neither.
/// # Safety
///
/// `s` is NULL or a live socket; `out` is NULL or writable. Release the result with `weida_zmq_endpoint_drop`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_req_socket_last_endpoint(
    s: *const weida_zmq_req_socket,
    out: *mut *mut weida_zmq_endpoint,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let s = unsafe { borrow(s) }?;
        let Some(endpoint) = s.held.with(|socket| socket.last_endpoint())? else {
            return Ok(0);
        };
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, into_handle(weida_zmq_endpoint::new(endpoint))) };
        Ok(1)
    })
}

/// `ReqSocket::peer_count`: peers this socket may send to right now, honouring `ZMQ_IMMEDIATE`.
/// # Safety
///
/// `s` is NULL or a live socket; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_req_socket_peer_count(
    s: *const weida_zmq_req_socket,
    out: *mut u64,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let s = unsafe { borrow(s) }?;
        let count = s.held.with(|socket| socket.peer_count())?;
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, count as u64) };
        Ok(0)
    })
}

/// `ReqSocket::connections`: every connection this socket has, connected or not, as a snapshot: what the peer announced, what a ZAP handler said about it, and what the kernel says about a local one. A snapshot made on request, never on the message path.
/// # Safety
///
/// `s` is NULL or a live socket; `out` is NULL or writable. Release the result with `weida_zmq_peers_drop`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_req_socket_connections(
    s: *const weida_zmq_req_socket,
    out: *mut *mut weida_zmq_peers,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let s = unsafe { borrow(s) }?;
        let peers = s.held.with(|socket| socket.connections())?;
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, into_handle(weida_zmq_peers::new(peers))) };
        Ok(0)
    })
}

/// `ReqSocket::socket_type`: the socket type this socket announces in its ZMTP `READY`, `WEIDA_ZMQ_SOCKET_TYPE_REQ`. -1 for NULL.
/// # Safety
///
/// `s` is NULL or a live socket.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_req_socket_socket_type(s: *const weida_zmq_req_socket) -> c_int {
    // SAFETY: forwarded from this function's contract.
    guard_or(-1, || {
        unsafe { borrow(s) }.map_or(-1, |_| WEIDA_ZMQ_SOCKET_TYPE_REQ)
    })
}

/// `ReqSocket::monitor` (`zmq_socket_monitor`): this socket's connection lifecycle as a typed stream, replacing any monitor installed before. `events` is libzmq's bit mask of `WEIDA_ZMQ_EVENT_*`; `WEIDA_ZMQ_EVENTS_ALL` for every event.
/// # Safety
///
/// `s` is NULL or a live socket; `out` is NULL or writable. Release the result with `weida_zmq_monitor_drop`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_req_socket_monitor(
    s: *const weida_zmq_req_socket,
    events: u16,
    out: *mut *mut weida_zmq_monitor,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let s = unsafe { borrow(s) }?;
        let monitor = s
            .held
            .with(|socket| socket.monitor(MonitorEvents(events)))?;
        let made = weida_zmq_monitor::new(monitor, s.held.reactor().clone());
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, into_handle(made)) };
        Ok(0)
    })
}

/// `ReqSocket::close` (`zmq_close`): stops accepting and dialling and destroys every queue. It never waits for the socket's lock: a receive or a send in flight on the socket ends with `-WEIDA_ZMQ_ENOTSOCK`, as every send and receive after it does. The socket's slot under `ZMQ_MAX_SOCKETS` is returned when the last reference of the Rust socket goes. Closing twice is harmless.
/// # Safety
///
/// `s` is NULL or a live socket.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_req_socket_close(s: *const weida_zmq_req_socket) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let s = unsafe { borrow(s) }?;
        s.closer.close();
        Ok(0)
    })
}

/// The readiness descriptor (R11): readable from a wake until a receive returns `-WEIDA_ZMQ_EAGAIN`. It is raised once when first asked for, so a message that arrived before the first try is not missed: that first try may find nothing, which is the stale wake R11 allows.
/// # Safety
///
/// `s` is NULL or a live socket; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_req_socket_fd(
    s: *const weida_zmq_req_socket,
    out: *mut i64,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let s = unsafe { borrow(s) }?;
        let fd = s.held.fd()?;
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, fd) };
        Ok(0)
    })
}

/// Receives the next message (`ReqSocket::recv`, and `try_recv` at a timeout of 0), whole, within `timeout_ms` (R4) and writes it to `out`. Bounded as well by `ZMQ_RCVTIMEO` when that is set, which reads as `-WEIDA_ZMQ_EAGAIN` too (`weida_zmq_last_error_errno` is non-NULL then). A try that gave up leaves the receive in flight and the next try resumes it, so nothing already received is lost; any other call on the socket cancels it, which is safe. `-WEIDA_ZMQ_EFSM` when no request is outstanding. Release the message with `weida_zmq_message_drop`.
/// # Safety
///
/// `s` is NULL or a live socket; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_req_socket_recv(
    s: *const weida_zmq_req_socket,
    timeout_ms: i64,
    out: *mut *mut weida_zmq_message,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let s = unsafe { borrow(s) }?;
        let message = s.held.recv(timeout_ms, false)?;
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, into_handle(weida_zmq_message::of(message))) };
        Ok(0)
    })
}

/// The pending `ReqSocket::send`.
pub struct weida_zmq_req_socket_send_op {
    op: Arc<Op<()>>,
    _reactor: Reactor,
}

impl AsOp for weida_zmq_req_socket_send_op {
    type Output = ();
    type Lib = Zmq;
    fn op(&self) -> &Op<()> {
        &self.op
    }
}

/// Sends a copy of `message` (`ReqSocket::send`); never blocks. Round-robin over the peers whose queue has room, blocking when none has and when there is no peer at all, bounded by `ZMQ_SNDTIMEO`; the message is never discarded. `-WEIDA_ZMQ_EFSM` when a reply is still owed, unless `ZMQ_REQ_RELAXED` is set. The send runs as the op written to `out`, which holds the socket while it waits for room: dropping the op before it finished cancels the send and the message is not sent. `ReqSocket::send_timeout` has no counterpart: the timeout is the wait's own (R4), and dropping the op is its cancellation. Release the op with `weida_zmq_req_socket_send_op_drop`.
/// # Safety
///
/// `s` is NULL or a live socket; `message` is NULL or a live message; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_req_socket_send(
    s: *const weida_zmq_req_socket,
    message: *const weida_zmq_message,
    out: *mut *mut weida_zmq_req_socket_send_op,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let (s, message) = unsafe { (borrow(s)?, borrow(message)?.multipart()?) };
        let op = s.held.send_op(message)?;
        let made = weida_zmq_req_socket_send_op {
            op,
            _reactor: s.held.reactor().clone(),
        };
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, into_handle(made)) };
        Ok(0)
    })
}

/// The readiness descriptor of the op (R11).
/// # Safety
///
/// `op` is NULL or a live op; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_req_socket_send_op_fd(
    op: *const weida_zmq_req_socket_send_op,
    out: *mut i64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_fd(op, out) }
}

/// Waits up to `timeout_ms` (R4) for the message to be queued. `-WEIDA_ZMQ_EAGAIN` with `weida_zmq_last_error_errno` non-NULL when `ZMQ_SNDTIMEO` expired first (the message is not sent); `-WEIDA_ZMQ_EHOSTUNREACH`, `-WEIDA_ZMQ_EMSGSIZE` and `-WEIDA_ZMQ_ETERM` as the library reports them.
/// # Safety
///
/// `op` is NULL or a live op; the outs are NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_req_socket_send_op_wait(
    op: *const weida_zmq_req_socket_send_op,
    timeout_ms: i64,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        unsafe { weida_c_core::op_wait(op, timeout_ms) }?;
        Ok(0)
    })
}

/// Releases the op; one unfinished is aborted, which releases the socket it holds. NULL does nothing.
/// # Safety
///
/// `op` is NULL or a live op, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_req_socket_send_op_drop(op: *mut weida_zmq_req_socket_send_op) {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_drop(op) }
}

/// `ReqSocket::try_send` (`ZMQ_DONTWAIT`): queues a copy of `message` or fails with `-WEIDA_ZMQ_EAGAIN` when no peer has room, without waiting. `-WEIDA_ZMQ_EAGAIN` also answers a socket an operation in flight holds. `-WEIDA_ZMQ_EFSM` when a reply is still owed, unless `ZMQ_REQ_RELAXED` is set.
/// # Safety
///
/// `s` is NULL or a live socket; `message` is NULL or a live message.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_req_socket_try_send(
    s: *const weida_zmq_req_socket,
    message: *const weida_zmq_message,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let (s, message) = unsafe { (borrow(s)?, borrow(message)?.multipart()?) };
        s.held
            .with(|socket| socket.transmit_now(message))?
            .map_err(fail)?;
        Ok(0)
    })
}

/// `ReqSocket::awaiting_reply`: writes 1 to `out` when a reply is owed right now, 0 otherwise.
/// # Safety
///
/// `s` is NULL or a live socket; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_req_socket_awaiting_reply(
    s: *const weida_zmq_req_socket,
    out: *mut c_int,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let s = unsafe { borrow(s) }?;
        let flag = s.held.with(|socket| socket.awaiting_reply())?;
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, c_int::from(flag)) };
        Ok(0)
    })
}

impl Receives for RepSocket {
    type Item = Multipart;

    async fn receive(&mut self, _forwarded: bool) -> Result<Multipart> {
        self.recv().await
    }
}

impl Reports for RepSocket {
    async fn report(&mut self, message: Multipart) -> Result<Sent> {
        self.send(message).await
    }
}

/// A REP socket (`RepSocket`): one request in, one reply out, with the envelope kept between them.
/// Usable from any thread (R5): concurrent calls serialise on the socket's lock, and a call that needs the socket while an operation in flight holds it answers `-WEIDA_ZMQ_EAGAIN`, except `_close`, which ends that operation (docs/c/zmq.md, "Sockets and threads").
pub struct weida_zmq_rep_socket {
    pub(crate) held: Held<RepSocket, Multipart>,
    /// Closes the socket without its lock, so that `_close` ends an operation in flight
    /// instead of waiting for it.
    closer: Closer,
}

/// Opens the socket on `ctx`, against its `ZMQ_MAX_SOCKETS` ceiling, with `options` (NULL is the defaults): `RepSocket::with_options`, and `RepSocket::new` for NULL. Every option is honoured or refused **here**, where the socket is made: an option that means nothing for this socket type fails with `-WEIDA_ZMQ_EINVALID_VALUE` naming it, a terminated context with `-WEIDA_ZMQ_ETERM` and a full one with `-WEIDA_ZMQ_EMFILE`.
/// # Safety
///
/// `ctx` is NULL or a live context; `options` is NULL or live options; `out` is NULL or writable. Release the result with `weida_zmq_rep_socket_drop`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_rep_socket_new(
    ctx: *const weida_zmq_context,
    options: *const weida_zmq_socket_options,
    out: *mut *mut weida_zmq_rep_socket,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let (ctx, options) = unsafe { (borrow(ctx)?, value_or_default(options)?) };
        let socket = RepSocket::with_options(&ctx.context, options).map_err(fail)?;
        let made = weida_zmq_rep_socket {
            closer: socket.closer(),
            held: Held::new(ctx.reactor.clone(), socket),
        };
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, into_handle(made)) };
        Ok(0)
    })
}

/// Releases the caller's reference to the socket. An operation still running holds the socket until it finishes, and the Rust socket is closed (`zmq_close`) when the last one ends. A wait on the handle returns `-WEIDA_ZMQ_ECLOSED`. NULL does nothing.
/// # Safety
///
/// `s` is NULL or a live socket, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_rep_socket_drop(s: *mut weida_zmq_rep_socket) {
    guard_void(|| {
        // SAFETY: forwarded from this function's contract.
        if let Some(s) = unsafe { release(s) } {
            s.held.close();
        }
    });
}

/// The pending `RepSocket::bind`.
pub struct weida_zmq_rep_socket_bind_op {
    op: Arc<Op<Endpoint>>,
    _reactor: Reactor,
}

impl AsOp for weida_zmq_rep_socket_bind_op {
    type Output = Endpoint;
    type Lib = Zmq;
    fn op(&self) -> &Op<Endpoint> {
        &self.op
    }
}

/// Binds an endpoint (`RepSocket::bind`); never blocks. The bind runs as the op written to `out`, which yields the endpoint actually bound: `tcp://127.0.0.1:0` comes back with the port the OS chose, the only way to learn a wildcard port (`ZMQ_LAST_ENDPOINT`). Release the op with `weida_zmq_rep_socket_bind_op_drop`.
/// # Safety
///
/// `s` is NULL or a live socket; `endpoint` is NULL or a NUL-terminated string; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_rep_socket_bind(
    s: *const weida_zmq_rep_socket,
    endpoint: *const c_char,
    out: *mut *mut weida_zmq_rep_socket_bind_op,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let (s, endpoint) = unsafe { (borrow(s)?, cstr(endpoint)?) };
        let op = s.held.with(|socket| s.held.start(socket.bind(endpoint)))?;
        let made = weida_zmq_rep_socket_bind_op {
            op,
            _reactor: s.held.reactor().clone(),
        };
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, into_handle(made)) };
        Ok(0)
    })
}

/// The readiness descriptor of the op (R11).
/// # Safety
///
/// `op` is NULL or a live op; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_rep_socket_bind_op_fd(
    op: *const weida_zmq_rep_socket_bind_op,
    out: *mut i64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_fd(op, out) }
}

/// Waits up to `timeout_ms` (R4) for the bind and writes the endpoint bound to `out_endpoint`: `-WEIDA_ZMQ_EADDRINUSE`, `-WEIDA_ZMQ_EADDRNOTAVAIL` or `-WEIDA_ZMQ_EINVALID_VALUE` when it failed. Release the endpoint with `weida_zmq_endpoint_drop`.
/// # Safety
///
/// `op` is NULL or a live op; the outs are NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_rep_socket_bind_op_wait(
    op: *const weida_zmq_rep_socket_bind_op,
    timeout_ms: i64,
    out_endpoint: *mut *mut weida_zmq_endpoint,
) -> c_int {
    guard(|| {
        let out = out_ptr(out_endpoint)?;
        // SAFETY: forwarded from this function's contract.
        let endpoint = unsafe { weida_c_core::op_wait(op, timeout_ms) }?;
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, into_handle(weida_zmq_endpoint::new(endpoint))) };
        Ok(0)
    })
}

/// Releases the op; one unfinished is aborted, which releases the socket it holds. NULL does nothing.
/// # Safety
///
/// `op` is NULL or a live op, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_rep_socket_bind_op_drop(op: *mut weida_zmq_rep_socket_bind_op) {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_drop(op) }
}

/// Connects an endpoint (`RepSocket::connect`). Returns as soon as the peer exists, like `zmq_connect`: the queue is there and the dialling happens behind it.
/// # Safety
///
/// `s` is NULL or a live socket; `endpoint` is NULL or a NUL-terminated string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_rep_socket_connect(
    s: *const weida_zmq_rep_socket,
    endpoint: *const c_char,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let (s, endpoint) = unsafe { (borrow(s)?, cstr(endpoint)?) };
        s.held
            .with(|socket| socket.connect(endpoint))?
            .map_err(fail)?;
        Ok(0)
    })
}

/// Stops accepting on an endpoint (`RepSocket::unbind`). Peers already accepted there keep their connections. `-WEIDA_ZMQ_ENOENT` for an endpoint that was never bound.
/// # Safety
///
/// `s` is NULL or a live socket; `endpoint` is NULL or a NUL-terminated string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_rep_socket_unbind(
    s: *const weida_zmq_rep_socket,
    endpoint: *const c_char,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let (s, endpoint) = unsafe { (borrow(s)?, cstr(endpoint)?) };
        s.held
            .with(|socket| socket.unbind(endpoint))?
            .map_err(fail)?;
        Ok(0)
    })
}

/// Disconnects an endpoint (`RepSocket::disconnect`), destroying its queue, and writes what it held to `out`: the messages queued for the peer and never sent, and the messages received from it and never read. `-WEIDA_ZMQ_ENOENT` for an endpoint that was never connected.
/// # Safety
///
/// `s` is NULL or a live socket; `endpoint` is NULL or a NUL-terminated string; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_rep_socket_disconnect(
    s: *const weida_zmq_rep_socket,
    endpoint: *const c_char,
    out: *mut weida_zmq_discarded,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let (s, endpoint) = unsafe { (borrow(s)?, cstr(endpoint)?) };
        let discarded = s
            .held
            .with(|socket| socket.disconnect(endpoint))?
            .map_err(fail)?;
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, discarded.into()) };
        Ok(0)
    })
}

/// `RepSocket::last_endpoint` (`ZMQ_LAST_ENDPOINT`): the last endpoint bound or connected. Returns 1 and writes a new endpoint handle to `out`, or 0 when there has been neither.
/// # Safety
///
/// `s` is NULL or a live socket; `out` is NULL or writable. Release the result with `weida_zmq_endpoint_drop`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_rep_socket_last_endpoint(
    s: *const weida_zmq_rep_socket,
    out: *mut *mut weida_zmq_endpoint,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let s = unsafe { borrow(s) }?;
        let Some(endpoint) = s.held.with(|socket| socket.last_endpoint())? else {
            return Ok(0);
        };
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, into_handle(weida_zmq_endpoint::new(endpoint))) };
        Ok(1)
    })
}

/// `RepSocket::peer_count`: peers this socket may send to right now, honouring `ZMQ_IMMEDIATE`.
/// # Safety
///
/// `s` is NULL or a live socket; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_rep_socket_peer_count(
    s: *const weida_zmq_rep_socket,
    out: *mut u64,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let s = unsafe { borrow(s) }?;
        let count = s.held.with(|socket| socket.peer_count())?;
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, count as u64) };
        Ok(0)
    })
}

/// `RepSocket::connections`: every connection this socket has, connected or not, as a snapshot: what the peer announced, what a ZAP handler said about it, and what the kernel says about a local one. A snapshot made on request, never on the message path.
/// # Safety
///
/// `s` is NULL or a live socket; `out` is NULL or writable. Release the result with `weida_zmq_peers_drop`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_rep_socket_connections(
    s: *const weida_zmq_rep_socket,
    out: *mut *mut weida_zmq_peers,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let s = unsafe { borrow(s) }?;
        let peers = s.held.with(|socket| socket.connections())?;
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, into_handle(weida_zmq_peers::new(peers))) };
        Ok(0)
    })
}

/// `RepSocket::socket_type`: the socket type this socket announces in its ZMTP `READY`, `WEIDA_ZMQ_SOCKET_TYPE_REP`. -1 for NULL.
/// # Safety
///
/// `s` is NULL or a live socket.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_rep_socket_socket_type(s: *const weida_zmq_rep_socket) -> c_int {
    // SAFETY: forwarded from this function's contract.
    guard_or(-1, || {
        unsafe { borrow(s) }.map_or(-1, |_| WEIDA_ZMQ_SOCKET_TYPE_REP)
    })
}

/// `RepSocket::monitor` (`zmq_socket_monitor`): this socket's connection lifecycle as a typed stream, replacing any monitor installed before. `events` is libzmq's bit mask of `WEIDA_ZMQ_EVENT_*`; `WEIDA_ZMQ_EVENTS_ALL` for every event.
/// # Safety
///
/// `s` is NULL or a live socket; `out` is NULL or writable. Release the result with `weida_zmq_monitor_drop`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_rep_socket_monitor(
    s: *const weida_zmq_rep_socket,
    events: u16,
    out: *mut *mut weida_zmq_monitor,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let s = unsafe { borrow(s) }?;
        let monitor = s
            .held
            .with(|socket| socket.monitor(MonitorEvents(events)))?;
        let made = weida_zmq_monitor::new(monitor, s.held.reactor().clone());
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, into_handle(made)) };
        Ok(0)
    })
}

/// `RepSocket::close` (`zmq_close`): stops accepting and dialling and destroys every queue. It never waits for the socket's lock: a receive or a send in flight on the socket ends with `-WEIDA_ZMQ_ENOTSOCK`, as every send and receive after it does. The socket's slot under `ZMQ_MAX_SOCKETS` is returned when the last reference of the Rust socket goes. Closing twice is harmless.
/// # Safety
///
/// `s` is NULL or a live socket.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_rep_socket_close(s: *const weida_zmq_rep_socket) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let s = unsafe { borrow(s) }?;
        s.closer.close();
        Ok(0)
    })
}

/// The readiness descriptor (R11): readable from a wake until a receive returns `-WEIDA_ZMQ_EAGAIN`. It is raised once when first asked for, so a message that arrived before the first try is not missed: that first try may find nothing, which is the stale wake R11 allows.
/// # Safety
///
/// `s` is NULL or a live socket; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_rep_socket_fd(
    s: *const weida_zmq_rep_socket,
    out: *mut i64,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let s = unsafe { borrow(s) }?;
        let fd = s.held.fd()?;
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, fd) };
        Ok(0)
    })
}

/// Receives the next message (`RepSocket::recv`, and `try_recv` at a timeout of 0), whole, within `timeout_ms` (R4) and writes it to `out`. Bounded as well by `ZMQ_RCVTIMEO` when that is set, which reads as `-WEIDA_ZMQ_EAGAIN` too (`weida_zmq_last_error_errno` is non-NULL then). A try that gave up leaves the receive in flight and the next try resumes it, so nothing already received is lost; any other call on the socket cancels it, which is safe. Release the message with `weida_zmq_message_drop`.
/// # Safety
///
/// `s` is NULL or a live socket; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_rep_socket_recv(
    s: *const weida_zmq_rep_socket,
    timeout_ms: i64,
    out: *mut *mut weida_zmq_message,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let s = unsafe { borrow(s) }?;
        let message = s.held.recv(timeout_ms, false)?;
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, into_handle(weida_zmq_message::of(message))) };
        Ok(0)
    })
}

/// The pending `RepSocket::send`.
pub struct weida_zmq_rep_socket_send_op {
    op: Arc<Op<Sent>>,
    _reactor: Reactor,
}

impl AsOp for weida_zmq_rep_socket_send_op {
    type Output = Sent;
    type Lib = Zmq;
    fn op(&self) -> &Op<Sent> {
        &self.op
    }
}

/// Sends a copy of `message` (`RepSocket::send`) and reports what became of it; never blocks. The reply goes to the peer that asked, or is discarded because that peer is gone. `-WEIDA_ZMQ_EFSM` when no request is owed. The send runs as the op written to `out`. Release the op with `weida_zmq_rep_socket_send_op_drop`.
/// # Safety
///
/// `s` is NULL or a live socket; `message` is NULL or a live message; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_rep_socket_send(
    s: *const weida_zmq_rep_socket,
    message: *const weida_zmq_message,
    out: *mut *mut weida_zmq_rep_socket_send_op,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let (s, message) = unsafe { (borrow(s)?, borrow(message)?.multipart()?) };
        let op = s.held.report_op(message)?;
        let made = weida_zmq_rep_socket_send_op {
            op,
            _reactor: s.held.reactor().clone(),
        };
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, into_handle(made)) };
        Ok(0)
    })
}

/// The readiness descriptor of the op (R11).
/// # Safety
///
/// `op` is NULL or a live op; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_rep_socket_send_op_fd(
    op: *const weida_zmq_rep_socket_send_op,
    out: *mut i64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_fd(op, out) }
}

/// Waits up to `timeout_ms` (R4) for the send and writes what became of the message to `out_sent`: `WEIDA_ZMQ_SENT_QUEUED` or `WEIDA_ZMQ_SENT_DROPPED`.
/// # Safety
///
/// `op` is NULL or a live op; the outs are NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_rep_socket_send_op_wait(
    op: *const weida_zmq_rep_socket_send_op,
    timeout_ms: i64,
    out_sent: *mut c_int,
) -> c_int {
    guard(|| {
        let out = out_ptr(out_sent)?;
        // SAFETY: forwarded from this function's contract.
        let sent = unsafe { weida_c_core::op_wait(op, timeout_ms) }?;
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, sent_wire(sent)) };
        Ok(0)
    })
}

/// Releases the op; one unfinished is aborted, which releases the socket it holds. NULL does nothing.
/// # Safety
///
/// `op` is NULL or a live op, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_rep_socket_send_op_drop(op: *mut weida_zmq_rep_socket_send_op) {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_drop(op) }
}

/// `RepSocket::owes_reply`: writes 1 to `out` when a request was received and not yet answered, 0 otherwise.
/// # Safety
///
/// `s` is NULL or a live socket; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_rep_socket_owes_reply(
    s: *const weida_zmq_rep_socket,
    out: *mut c_int,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let s = unsafe { borrow(s) }?;
        let flag = s.held.with(|socket| socket.owes_reply())?;
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, c_int::from(flag)) };
        Ok(0)
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::context::weida_zmq_context_drop;
    use crate::error::{WEIDA_ZMQ_EFSM, WEIDA_ZMQ_EINVALID_VALUE};
    use crate::machinery::{WEIDA_ZMQ_EAGAIN, WEIDA_ZMQ_EINVAL};
    use crate::message::weida_zmq_message_drop;
    use crate::options::{
        weida_zmq_socket_options_drop, weida_zmq_socket_options_set_router_mandatory,
    };
    use crate::testing;
    use std::ptr::{null, null_mut};

    #[test]
    fn req_socket_reports_its_type_and_is_made_from_what_it_can_honour() {
        let ctx = testing::context();
        let o = testing::options();
        // SAFETY: live handles, writable out-parameters, NULL on purpose.
        unsafe {
            let mut s = null_mut();
            assert_eq!(weida_zmq_req_socket_new(ctx, null(), &mut s), 0);
            assert_eq!(
                weida_zmq_req_socket_socket_type(s),
                WEIDA_ZMQ_SOCKET_TYPE_REQ
            );
            assert_eq!(weida_zmq_req_socket_socket_type(null()), -1);
            let rust = weida_zmq_rs::ReqSocket::new(&(*ctx).context).expect("a socket");
            assert_eq!(
                rust.socket_type().as_str(),
                "REQ",
                "the constant names the library's type"
            );
            assert_eq!(weida_zmq_socket_options_set_router_mandatory(o, 1), 0);
            let mut refused = null_mut();
            assert_eq!(
                weida_zmq_req_socket_new(ctx, o, &mut refused),
                -WEIDA_ZMQ_EINVALID_VALUE,
                "an option that means nothing here is refused where the socket is made"
            );
            assert!(refused.is_null());
            assert_eq!(
                weida_zmq_req_socket_new(null(), null(), &mut refused),
                -WEIDA_ZMQ_EINVAL
            );
            assert_eq!(
                weida_zmq_req_socket_new(ctx, null(), null_mut()),
                -WEIDA_ZMQ_EINVAL
            );
            weida_zmq_req_socket_drop(s);
            weida_zmq_req_socket_drop(null_mut());
            weida_zmq_socket_options_drop(o);
            weida_zmq_context_drop(ctx);
        }
    }

    #[test]
    fn req_socket_with_nothing_to_receive_gives_up_at_timeout_zero_and_keeps_the_take() {
        let ctx = testing::context();
        // SAFETY: live handles and writable out-parameters.
        unsafe {
            let mut s = null_mut();
            assert_eq!(weida_zmq_req_socket_new(ctx, null(), &mut s), 0);
            let mut m = null_mut();
            assert_eq!(weida_zmq_req_socket_recv(s, 0, &mut m), -WEIDA_ZMQ_EFSM);
            assert!(m.is_null(), "nothing is written on failure");
            assert_eq!(
                weida_zmq_req_socket_recv(s, 0, &mut m),
                -WEIDA_ZMQ_EFSM,
                "the second try is the same"
            );
            let mut fd = -1;
            assert_eq!(weida_zmq_req_socket_fd(s, &mut fd), 0);
            assert!(fd >= 0);
            // An access between two tries cancels the take that waits and
            // finds the socket free.
            let mut n = 9;
            assert_eq!(weida_zmq_req_socket_peer_count(s, &mut n), 0);
            assert_eq!(n, 0);
            assert_eq!(weida_zmq_req_socket_recv(s, 0, &mut m), -WEIDA_ZMQ_EFSM);
            assert_eq!(
                weida_zmq_req_socket_recv(null(), 0, &mut m),
                -WEIDA_ZMQ_EINVAL
            );
            assert_eq!(
                weida_zmq_req_socket_recv(s, 0, null_mut()),
                -WEIDA_ZMQ_EINVAL
            );
            weida_zmq_req_socket_close(s);
            weida_zmq_req_socket_close(s);
            weida_zmq_req_socket_drop(s);
            weida_zmq_context_drop(ctx);
        }
    }

    #[test]
    fn req_socket_with_no_peer_cannot_send_without_waiting_and_says_it_is_the_librarys_eagain() {
        let ctx = testing::context();
        let m = testing::message(b"hello");
        // SAFETY: live handles and writable out-parameters.
        unsafe {
            let mut s = null_mut();
            assert_eq!(weida_zmq_req_socket_new(ctx, null(), &mut s), 0);
            let rc = weida_zmq_req_socket_try_send(s, m);
            assert_eq!(rc, -WEIDA_ZMQ_EAGAIN);
            assert_eq!(
                testing::errno().as_deref(),
                Some("EAGAIN"),
                "the library's, not a wait that gave up"
            );
            assert_eq!(weida_zmq_req_socket_try_send(s, null()), -WEIDA_ZMQ_EINVAL);
            assert_eq!(
                testing::errno(),
                None,
                "the ABI's own failure has no errno name"
            );
            let mut op = null_mut();
            assert_eq!(weida_zmq_req_socket_send(s, m, &mut op), 0);
            weida_zmq_req_socket_send_op_drop(op);
            weida_zmq_req_socket_send_op_drop(null_mut());
            weida_zmq_message_drop(m);
            weida_zmq_req_socket_drop(s);
            weida_zmq_context_drop(ctx);
        }
    }

    #[test]
    fn rep_socket_reports_its_type_and_is_made_from_what_it_can_honour() {
        let ctx = testing::context();
        let o = testing::options();
        // SAFETY: live handles, writable out-parameters, NULL on purpose.
        unsafe {
            let mut s = null_mut();
            assert_eq!(weida_zmq_rep_socket_new(ctx, null(), &mut s), 0);
            assert_eq!(
                weida_zmq_rep_socket_socket_type(s),
                WEIDA_ZMQ_SOCKET_TYPE_REP
            );
            assert_eq!(weida_zmq_rep_socket_socket_type(null()), -1);
            let rust = weida_zmq_rs::RepSocket::new(&(*ctx).context).expect("a socket");
            assert_eq!(
                rust.socket_type().as_str(),
                "REP",
                "the constant names the library's type"
            );
            assert_eq!(weida_zmq_socket_options_set_router_mandatory(o, 1), 0);
            let mut refused = null_mut();
            assert_eq!(
                weida_zmq_rep_socket_new(ctx, o, &mut refused),
                -WEIDA_ZMQ_EINVALID_VALUE,
                "an option that means nothing here is refused where the socket is made"
            );
            assert!(refused.is_null());
            assert_eq!(
                weida_zmq_rep_socket_new(null(), null(), &mut refused),
                -WEIDA_ZMQ_EINVAL
            );
            assert_eq!(
                weida_zmq_rep_socket_new(ctx, null(), null_mut()),
                -WEIDA_ZMQ_EINVAL
            );
            weida_zmq_rep_socket_drop(s);
            weida_zmq_rep_socket_drop(null_mut());
            weida_zmq_socket_options_drop(o);
            weida_zmq_context_drop(ctx);
        }
    }

    #[test]
    fn rep_socket_with_nothing_to_receive_gives_up_at_timeout_zero_and_keeps_the_take() {
        let ctx = testing::context();
        // SAFETY: live handles and writable out-parameters.
        unsafe {
            let mut s = null_mut();
            assert_eq!(weida_zmq_rep_socket_new(ctx, null(), &mut s), 0);
            let mut m = null_mut();
            assert_eq!(weida_zmq_rep_socket_recv(s, 0, &mut m), -WEIDA_ZMQ_EAGAIN);
            assert!(m.is_null(), "nothing is written on failure");
            assert_eq!(
                weida_zmq_rep_socket_recv(s, 0, &mut m),
                -WEIDA_ZMQ_EAGAIN,
                "the second try is the same"
            );
            let mut fd = -1;
            assert_eq!(weida_zmq_rep_socket_fd(s, &mut fd), 0);
            assert!(fd >= 0);
            // An access between two tries cancels the take that waits and
            // finds the socket free.
            let mut n = 9;
            assert_eq!(weida_zmq_rep_socket_peer_count(s, &mut n), 0);
            assert_eq!(n, 0);
            assert_eq!(weida_zmq_rep_socket_recv(s, 0, &mut m), -WEIDA_ZMQ_EAGAIN);
            assert_eq!(
                weida_zmq_rep_socket_recv(null(), 0, &mut m),
                -WEIDA_ZMQ_EINVAL
            );
            assert_eq!(
                weida_zmq_rep_socket_recv(s, 0, null_mut()),
                -WEIDA_ZMQ_EINVAL
            );
            weida_zmq_rep_socket_close(s);
            weida_zmq_rep_socket_close(s);
            weida_zmq_rep_socket_drop(s);
            weida_zmq_context_drop(ctx);
        }
    }
}
