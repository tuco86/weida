//! DEALER and ROUTER at the ABI: request-reply without the lockstep (docs/c/zmq.md, "Sockets").

use std::ffi::{c_char, c_int};
use std::sync::Arc;

use weida_c_core::value::value_or_default;
use weida_c_core::{
    AsOp, Reactor, borrow, cstr, guard, guard_or, guard_void, into_handle, null_arg, out_ptr,
    release, write_out,
};
use weida_zmq_rs::{
    Closer, DealerSocket, Endpoint, MonitorEvents, Multipart, Result, RouterSocket, Sent,
};

use crate::context::weida_zmq_context;
use crate::endpoint::weida_zmq_endpoint;
use crate::error::{Zmq, fail};
use crate::held::{Held, Receives, Reports, ReportsNow, Transmits};
use crate::identity::weida_zmq_routing_keys;
use crate::message::weida_zmq_message;
use crate::monitor::weida_zmq_monitor;
use crate::op::{Op, op_drop, op_fd};
use crate::options::weida_zmq_socket_options;
use crate::output::{sent_wire, weida_zmq_discarded};
use crate::peers::weida_zmq_peers;
use crate::proxy::weida_zmq_device;
use crate::split::{
    weida_zmq_dealer_recv, weida_zmq_dealer_send, weida_zmq_router_recv, weida_zmq_router_send,
};
use crate::values::{WEIDA_ZMQ_SOCKET_TYPE_DEALER, WEIDA_ZMQ_SOCKET_TYPE_ROUTER};

impl Receives for DealerSocket {
    type Item = Multipart;

    async fn receive(&mut self, _forwarded: bool) -> Result<Multipart> {
        self.recv().await
    }
}

impl Transmits for DealerSocket {
    async fn transmit(&mut self, message: Multipart) -> Result<()> {
        self.send(message).await
    }

    fn transmit_now(&mut self, message: Multipart) -> Result<()> {
        self.try_send(message)
    }
}

/// A DEALER socket (`DealerSocket`): request-reply without the lockstep, round-robin out and fair-queued in.
/// Usable from any thread (R5): concurrent calls serialise on the socket's lock, and a call that needs the socket while an operation in flight holds it answers `-WEIDA_ZMQ_EAGAIN`, except `_close`, which ends that operation (docs/c/zmq.md, "Sockets and threads").
pub struct weida_zmq_dealer_socket {
    pub(crate) held: Held<DealerSocket, Multipart>,
    /// Closes the socket without its lock, so that `_close` ends an operation in flight
    /// instead of waiting for it.
    closer: Closer,
}

/// Opens the socket on `ctx`, against its `ZMQ_MAX_SOCKETS` ceiling, with `options` (NULL is the defaults): `DealerSocket::with_options`, and `DealerSocket::new` for NULL. Every option is honoured or refused **here**, where the socket is made: an option that means nothing for this socket type fails with `-WEIDA_ZMQ_EINVALID_VALUE` naming it, a terminated context with `-WEIDA_ZMQ_ETERM` and a full one with `-WEIDA_ZMQ_EMFILE`.
/// # Safety
///
/// `ctx` is NULL or a live context; `options` is NULL or live options; `out` is NULL or writable. Release the result with `weida_zmq_dealer_socket_drop`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_dealer_socket_new(
    ctx: *const weida_zmq_context,
    options: *const weida_zmq_socket_options,
    out: *mut *mut weida_zmq_dealer_socket,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let (ctx, options) = unsafe { (borrow(ctx)?, value_or_default(options)?) };
        let socket = DealerSocket::with_options(&ctx.context, options).map_err(fail)?;
        let made = weida_zmq_dealer_socket {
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
pub unsafe extern "C" fn weida_zmq_dealer_socket_drop(s: *mut weida_zmq_dealer_socket) {
    guard_void(|| {
        // SAFETY: forwarded from this function's contract.
        if let Some(s) = unsafe { release(s) } {
            s.held.close();
        }
    });
}

/// The pending `DealerSocket::bind`.
pub struct weida_zmq_dealer_socket_bind_op {
    op: Arc<Op<Endpoint>>,
    _reactor: Reactor,
}

impl AsOp for weida_zmq_dealer_socket_bind_op {
    type Output = Endpoint;
    type Lib = Zmq;
    fn op(&self) -> &Op<Endpoint> {
        &self.op
    }
}

/// Binds an endpoint (`DealerSocket::bind`); never blocks. The bind runs as the op written to `out`, which yields the endpoint actually bound: `tcp://127.0.0.1:0` comes back with the port the OS chose, the only way to learn a wildcard port (`ZMQ_LAST_ENDPOINT`). Release the op with `weida_zmq_dealer_socket_bind_op_drop`.
/// # Safety
///
/// `s` is NULL or a live socket; `endpoint` is NULL or a NUL-terminated string; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_dealer_socket_bind(
    s: *const weida_zmq_dealer_socket,
    endpoint: *const c_char,
    out: *mut *mut weida_zmq_dealer_socket_bind_op,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let (s, endpoint) = unsafe { (borrow(s)?, cstr(endpoint)?) };
        let op = s.held.with(|socket| s.held.start(socket.bind(endpoint)))?;
        let made = weida_zmq_dealer_socket_bind_op {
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
pub unsafe extern "C" fn weida_zmq_dealer_socket_bind_op_fd(
    op: *const weida_zmq_dealer_socket_bind_op,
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
pub unsafe extern "C" fn weida_zmq_dealer_socket_bind_op_wait(
    op: *const weida_zmq_dealer_socket_bind_op,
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
pub unsafe extern "C" fn weida_zmq_dealer_socket_bind_op_drop(
    op: *mut weida_zmq_dealer_socket_bind_op,
) {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_drop(op) }
}

/// Connects an endpoint (`DealerSocket::connect`). Returns as soon as the peer exists, like `zmq_connect`: the queue is there and the dialling happens behind it.
/// # Safety
///
/// `s` is NULL or a live socket; `endpoint` is NULL or a NUL-terminated string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_dealer_socket_connect(
    s: *const weida_zmq_dealer_socket,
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

/// Stops accepting on an endpoint (`DealerSocket::unbind`). Peers already accepted there keep their connections. `-WEIDA_ZMQ_ENOENT` for an endpoint that was never bound.
/// # Safety
///
/// `s` is NULL or a live socket; `endpoint` is NULL or a NUL-terminated string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_dealer_socket_unbind(
    s: *const weida_zmq_dealer_socket,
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

/// Disconnects an endpoint (`DealerSocket::disconnect`), destroying its queue, and writes what it held to `out`: the messages queued for the peer and never sent, and the messages received from it and never read. `-WEIDA_ZMQ_ENOENT` for an endpoint that was never connected.
/// # Safety
///
/// `s` is NULL or a live socket; `endpoint` is NULL or a NUL-terminated string; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_dealer_socket_disconnect(
    s: *const weida_zmq_dealer_socket,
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

/// `DealerSocket::last_endpoint` (`ZMQ_LAST_ENDPOINT`): the last endpoint bound or connected. Returns 1 and writes a new endpoint handle to `out`, or 0 when there has been neither.
/// # Safety
///
/// `s` is NULL or a live socket; `out` is NULL or writable. Release the result with `weida_zmq_endpoint_drop`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_dealer_socket_last_endpoint(
    s: *const weida_zmq_dealer_socket,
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

/// `DealerSocket::peer_count`: peers this socket may send to right now, honouring `ZMQ_IMMEDIATE`.
/// # Safety
///
/// `s` is NULL or a live socket; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_dealer_socket_peer_count(
    s: *const weida_zmq_dealer_socket,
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

/// `DealerSocket::connections`: every connection this socket has, connected or not, as a snapshot: what the peer announced, what a ZAP handler said about it, and what the kernel says about a local one. A snapshot made on request, never on the message path.
/// # Safety
///
/// `s` is NULL or a live socket; `out` is NULL or writable. Release the result with `weida_zmq_peers_drop`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_dealer_socket_connections(
    s: *const weida_zmq_dealer_socket,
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

/// `DealerSocket::socket_type`: the socket type this socket announces in its ZMTP `READY`, `WEIDA_ZMQ_SOCKET_TYPE_DEALER`. -1 for NULL.
/// # Safety
///
/// `s` is NULL or a live socket.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_dealer_socket_socket_type(
    s: *const weida_zmq_dealer_socket,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    guard_or(-1, || {
        unsafe { borrow(s) }.map_or(-1, |_| WEIDA_ZMQ_SOCKET_TYPE_DEALER)
    })
}

/// `DealerSocket::monitor` (`zmq_socket_monitor`): this socket's connection lifecycle as a typed stream, replacing any monitor installed before. `events` is libzmq's bit mask of `WEIDA_ZMQ_EVENT_*`; `WEIDA_ZMQ_EVENTS_ALL` for every event.
/// # Safety
///
/// `s` is NULL or a live socket; `out` is NULL or writable. Release the result with `weida_zmq_monitor_drop`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_dealer_socket_monitor(
    s: *const weida_zmq_dealer_socket,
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

/// `DealerSocket::close` (`zmq_close`): stops accepting and dialling and destroys every queue. It never waits for the socket's lock: a receive or a send in flight on the socket ends with `-WEIDA_ZMQ_ENOTSOCK`, as every send and receive after it does. The socket's slot under `ZMQ_MAX_SOCKETS` is returned when the last reference of the Rust socket goes. Closing twice is harmless.
/// # Safety
///
/// `s` is NULL or a live socket.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_dealer_socket_close(s: *const weida_zmq_dealer_socket) -> c_int {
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
pub unsafe extern "C" fn weida_zmq_dealer_socket_fd(
    s: *const weida_zmq_dealer_socket,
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

/// Receives the next message (`DealerSocket::recv`, and `try_recv` at a timeout of 0), whole, within `timeout_ms` (R4) and writes it to `out`. Bounded as well by `ZMQ_RCVTIMEO` when that is set, which reads as `-WEIDA_ZMQ_EAGAIN` too (`weida_zmq_last_error_errno` is non-NULL then). A try that gave up leaves the receive in flight and the next try resumes it, so nothing already received is lost; any other call on the socket cancels it, which is safe. Release the message with `weida_zmq_message_drop`.
/// # Safety
///
/// `s` is NULL or a live socket; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_dealer_socket_recv(
    s: *const weida_zmq_dealer_socket,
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

/// The pending `DealerSocket::send`.
pub struct weida_zmq_dealer_socket_send_op {
    op: Arc<Op<()>>,
    _reactor: Reactor,
}

impl AsOp for weida_zmq_dealer_socket_send_op {
    type Output = ();
    type Lib = Zmq;
    fn op(&self) -> &Op<()> {
        &self.op
    }
}

/// Sends a copy of `message` (`DealerSocket::send`); never blocks. Round-robin over the peers whose queue has room, blocking when none has and when there is no peer at all, bounded by `ZMQ_SNDTIMEO`; the message is never discarded. The send runs as the op written to `out`, which holds the socket while it waits for room: dropping the op before it finished cancels the send and the message is not sent. `DealerSocket::send_timeout` has no counterpart: the timeout is the wait's own (R4), and dropping the op is its cancellation. Release the op with `weida_zmq_dealer_socket_send_op_drop`.
/// # Safety
///
/// `s` is NULL or a live socket; `message` is NULL or a live message; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_dealer_socket_send(
    s: *const weida_zmq_dealer_socket,
    message: *const weida_zmq_message,
    out: *mut *mut weida_zmq_dealer_socket_send_op,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let (s, message) = unsafe { (borrow(s)?, borrow(message)?.multipart()?) };
        let op = s.held.send_op(message)?;
        let made = weida_zmq_dealer_socket_send_op {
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
pub unsafe extern "C" fn weida_zmq_dealer_socket_send_op_fd(
    op: *const weida_zmq_dealer_socket_send_op,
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
pub unsafe extern "C" fn weida_zmq_dealer_socket_send_op_wait(
    op: *const weida_zmq_dealer_socket_send_op,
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
pub unsafe extern "C" fn weida_zmq_dealer_socket_send_op_drop(
    op: *mut weida_zmq_dealer_socket_send_op,
) {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_drop(op) }
}

/// `DealerSocket::try_send` (`ZMQ_DONTWAIT`): queues a copy of `message` or fails with `-WEIDA_ZMQ_EAGAIN` when no peer has room, without waiting. `-WEIDA_ZMQ_EAGAIN` also answers a socket an operation in flight holds.
/// # Safety
///
/// `s` is NULL or a live socket; `message` is NULL or a live message.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_dealer_socket_try_send(
    s: *const weida_zmq_dealer_socket,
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

/// Splits the socket (`DealerSocket::split`, R6: **consumes** `s`) into a sending half `*out_send` and a receiving half `*out_recv`, usable at the same time from two threads: a receive in flight on one does not hold up the other, which one socket cannot offer. The connections stay while either half lives. Waits for an operation in flight on the socket to end first. Release the halves with `weida_zmq_dealer_send_drop` and `weida_zmq_dealer_recv_drop`.
/// # Safety
///
/// `s` is NULL or a live socket, consumed on every return path; the outs are NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_dealer_socket_split(
    s: *mut weida_zmq_dealer_socket,
    out_send: *mut *mut weida_zmq_dealer_send,
    out_recv: *mut *mut weida_zmq_dealer_recv,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    let taken = unsafe { release(s) };
    guard(|| {
        let (out_a, out_b) = (out_ptr(out_send)?, out_ptr(out_recv)?);
        let s = taken.ok_or_else(null_arg)?;
        let reactor = s.held.reactor().clone();
        let (first, second) = s.held.take_out()?.split();
        let first = weida_zmq_dealer_send {
            held: Held::new(reactor.clone(), first),
        };
        let second = weida_zmq_dealer_recv {
            held: Held::new(reactor, second),
        };
        // SAFETY: both passed `out_ptr`.
        unsafe {
            write_out(out_a, into_handle(first));
            write_out(out_b, into_handle(second));
        }
        Ok(0)
    })
}

/// Makes a device end of the socket (`Device` for `DealerSocket`), for `weida_zmq_proxy` and `weida_zmq_proxy_steerable`. The device keeps the socket alive and takes it for the time of a proxy op; the socket is not consumed.
/// # Safety
///
/// `s` is NULL or a live socket; `out` is NULL or writable. Release the result with `weida_zmq_device_drop`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_dealer_socket_as_device(
    s: *const weida_zmq_dealer_socket,
    out: *mut *mut weida_zmq_device,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let s = unsafe { borrow(s) }?;
        let device = weida_zmq_device::of(&s, |s: &weida_zmq_dealer_socket| &s.held);
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, into_handle(device)) };
        Ok(0)
    })
}

impl Receives for RouterSocket {
    type Item = Multipart;

    async fn receive(&mut self, _forwarded: bool) -> Result<Multipart> {
        self.recv().await
    }
}

impl Reports for RouterSocket {
    async fn report(&mut self, message: Multipart) -> Result<Sent> {
        self.send(message).await
    }
}

impl ReportsNow for RouterSocket {
    fn report_now(&mut self, message: Multipart) -> Result<Sent> {
        self.try_send(message)
    }
}

/// A ROUTER socket (`RouterSocket`): every message carries the routing key of the peer as its first frame.
/// Usable from any thread (R5): concurrent calls serialise on the socket's lock, and a call that needs the socket while an operation in flight holds it answers `-WEIDA_ZMQ_EAGAIN`, except `_close`, which ends that operation (docs/c/zmq.md, "Sockets and threads").
pub struct weida_zmq_router_socket {
    pub(crate) held: Held<RouterSocket, Multipart>,
    /// Closes the socket without its lock, so that `_close` ends an operation in flight
    /// instead of waiting for it.
    closer: Closer,
}

/// Opens the socket on `ctx`, against its `ZMQ_MAX_SOCKETS` ceiling, with `options` (NULL is the defaults): `RouterSocket::with_options`, and `RouterSocket::new` for NULL. Every option is honoured or refused **here**, where the socket is made: an option that means nothing for this socket type fails with `-WEIDA_ZMQ_EINVALID_VALUE` naming it, a terminated context with `-WEIDA_ZMQ_ETERM` and a full one with `-WEIDA_ZMQ_EMFILE`.
/// # Safety
///
/// `ctx` is NULL or a live context; `options` is NULL or live options; `out` is NULL or writable. Release the result with `weida_zmq_router_socket_drop`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_router_socket_new(
    ctx: *const weida_zmq_context,
    options: *const weida_zmq_socket_options,
    out: *mut *mut weida_zmq_router_socket,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let (ctx, options) = unsafe { (borrow(ctx)?, value_or_default(options)?) };
        let socket = RouterSocket::with_options(&ctx.context, options).map_err(fail)?;
        let made = weida_zmq_router_socket {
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
pub unsafe extern "C" fn weida_zmq_router_socket_drop(s: *mut weida_zmq_router_socket) {
    guard_void(|| {
        // SAFETY: forwarded from this function's contract.
        if let Some(s) = unsafe { release(s) } {
            s.held.close();
        }
    });
}

/// The pending `RouterSocket::bind`.
pub struct weida_zmq_router_socket_bind_op {
    op: Arc<Op<Endpoint>>,
    _reactor: Reactor,
}

impl AsOp for weida_zmq_router_socket_bind_op {
    type Output = Endpoint;
    type Lib = Zmq;
    fn op(&self) -> &Op<Endpoint> {
        &self.op
    }
}

/// Binds an endpoint (`RouterSocket::bind`); never blocks. The bind runs as the op written to `out`, which yields the endpoint actually bound: `tcp://127.0.0.1:0` comes back with the port the OS chose, the only way to learn a wildcard port (`ZMQ_LAST_ENDPOINT`). Release the op with `weida_zmq_router_socket_bind_op_drop`.
/// # Safety
///
/// `s` is NULL or a live socket; `endpoint` is NULL or a NUL-terminated string; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_router_socket_bind(
    s: *const weida_zmq_router_socket,
    endpoint: *const c_char,
    out: *mut *mut weida_zmq_router_socket_bind_op,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let (s, endpoint) = unsafe { (borrow(s)?, cstr(endpoint)?) };
        let op = s.held.with(|socket| s.held.start(socket.bind(endpoint)))?;
        let made = weida_zmq_router_socket_bind_op {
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
pub unsafe extern "C" fn weida_zmq_router_socket_bind_op_fd(
    op: *const weida_zmq_router_socket_bind_op,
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
pub unsafe extern "C" fn weida_zmq_router_socket_bind_op_wait(
    op: *const weida_zmq_router_socket_bind_op,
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
pub unsafe extern "C" fn weida_zmq_router_socket_bind_op_drop(
    op: *mut weida_zmq_router_socket_bind_op,
) {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_drop(op) }
}

/// Connects an endpoint (`RouterSocket::connect`). Returns as soon as the peer exists, like `zmq_connect`: the queue is there and the dialling happens behind it.
/// # Safety
///
/// `s` is NULL or a live socket; `endpoint` is NULL or a NUL-terminated string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_router_socket_connect(
    s: *const weida_zmq_router_socket,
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

/// Stops accepting on an endpoint (`RouterSocket::unbind`). Peers already accepted there keep their connections. `-WEIDA_ZMQ_ENOENT` for an endpoint that was never bound.
/// # Safety
///
/// `s` is NULL or a live socket; `endpoint` is NULL or a NUL-terminated string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_router_socket_unbind(
    s: *const weida_zmq_router_socket,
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

/// Disconnects an endpoint (`RouterSocket::disconnect`), destroying its queue, and writes what it held to `out`: the messages queued for the peer and never sent, and the messages received from it and never read. `-WEIDA_ZMQ_ENOENT` for an endpoint that was never connected.
/// # Safety
///
/// `s` is NULL or a live socket; `endpoint` is NULL or a NUL-terminated string; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_router_socket_disconnect(
    s: *const weida_zmq_router_socket,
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

/// `RouterSocket::last_endpoint` (`ZMQ_LAST_ENDPOINT`): the last endpoint bound or connected. Returns 1 and writes a new endpoint handle to `out`, or 0 when there has been neither.
/// # Safety
///
/// `s` is NULL or a live socket; `out` is NULL or writable. Release the result with `weida_zmq_endpoint_drop`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_router_socket_last_endpoint(
    s: *const weida_zmq_router_socket,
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

/// `RouterSocket::peer_count`: peers this socket may send to right now, honouring `ZMQ_IMMEDIATE`.
/// # Safety
///
/// `s` is NULL or a live socket; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_router_socket_peer_count(
    s: *const weida_zmq_router_socket,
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

/// `RouterSocket::connections`: every connection this socket has, connected or not, as a snapshot: what the peer announced, what a ZAP handler said about it, and what the kernel says about a local one. A snapshot made on request, never on the message path.
/// # Safety
///
/// `s` is NULL or a live socket; `out` is NULL or writable. Release the result with `weida_zmq_peers_drop`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_router_socket_connections(
    s: *const weida_zmq_router_socket,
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

/// `RouterSocket::socket_type`: the socket type this socket announces in its ZMTP `READY`, `WEIDA_ZMQ_SOCKET_TYPE_ROUTER`. -1 for NULL.
/// # Safety
///
/// `s` is NULL or a live socket.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_router_socket_socket_type(
    s: *const weida_zmq_router_socket,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    guard_or(-1, || {
        unsafe { borrow(s) }.map_or(-1, |_| WEIDA_ZMQ_SOCKET_TYPE_ROUTER)
    })
}

/// `RouterSocket::monitor` (`zmq_socket_monitor`): this socket's connection lifecycle as a typed stream, replacing any monitor installed before. `events` is libzmq's bit mask of `WEIDA_ZMQ_EVENT_*`; `WEIDA_ZMQ_EVENTS_ALL` for every event.
/// # Safety
///
/// `s` is NULL or a live socket; `out` is NULL or writable. Release the result with `weida_zmq_monitor_drop`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_router_socket_monitor(
    s: *const weida_zmq_router_socket,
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

/// `RouterSocket::close` (`zmq_close`): stops accepting and dialling and destroys every queue. It never waits for the socket's lock: a receive or a send in flight on the socket ends with `-WEIDA_ZMQ_ENOTSOCK`, as every send and receive after it does. The socket's slot under `ZMQ_MAX_SOCKETS` is returned when the last reference of the Rust socket goes. Closing twice is harmless.
/// # Safety
///
/// `s` is NULL or a live socket.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_router_socket_close(s: *const weida_zmq_router_socket) -> c_int {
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
pub unsafe extern "C" fn weida_zmq_router_socket_fd(
    s: *const weida_zmq_router_socket,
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

/// Receives the next message (`RouterSocket::recv`, and `try_recv` at a timeout of 0), whole, within `timeout_ms` (R4) and writes it to `out`. Bounded as well by `ZMQ_RCVTIMEO` when that is set, which reads as `-WEIDA_ZMQ_EAGAIN` too (`weida_zmq_last_error_errno` is non-NULL then). A try that gave up leaves the receive in flight and the next try resumes it, so nothing already received is lost; any other call on the socket cancels it, which is safe. Release the message with `weida_zmq_message_drop`.
/// # Safety
///
/// `s` is NULL or a live socket; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_router_socket_recv(
    s: *const weida_zmq_router_socket,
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

/// The pending `RouterSocket::send`.
pub struct weida_zmq_router_socket_send_op {
    op: Arc<Op<Sent>>,
    _reactor: Reactor,
}

impl AsOp for weida_zmq_router_socket_send_op {
    type Output = Sent;
    type Lib = Zmq;
    fn op(&self) -> &Op<Sent> {
        &self.op
    }
}

/// Sends a copy of `message` (`RouterSocket::send`) and reports what became of it; never blocks. This socket type drops rather than blocks: a full queue, or a peer that is not there, is a `WEIDA_ZMQ_SENT_DROPPED` result, not a failure; with `ZMQ_ROUTER_MANDATORY` an unroutable message is `-WEIDA_ZMQ_EHOSTUNREACH` instead. The send runs as the op written to `out`. Release the op with `weida_zmq_router_socket_send_op_drop`.
/// # Safety
///
/// `s` is NULL or a live socket; `message` is NULL or a live message; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_router_socket_send(
    s: *const weida_zmq_router_socket,
    message: *const weida_zmq_message,
    out: *mut *mut weida_zmq_router_socket_send_op,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let (s, message) = unsafe { (borrow(s)?, borrow(message)?.multipart()?) };
        let op = s.held.report_op(message)?;
        let made = weida_zmq_router_socket_send_op {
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
pub unsafe extern "C" fn weida_zmq_router_socket_send_op_fd(
    op: *const weida_zmq_router_socket_send_op,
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
pub unsafe extern "C" fn weida_zmq_router_socket_send_op_wait(
    op: *const weida_zmq_router_socket_send_op,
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
pub unsafe extern "C" fn weida_zmq_router_socket_send_op_drop(
    op: *mut weida_zmq_router_socket_send_op,
) {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_drop(op) }
}

/// `RouterSocket::try_send` (`ZMQ_DONTWAIT`): the same send without waiting, with the same report written to `out_sent`. `-WEIDA_ZMQ_EAGAIN` also answers a socket an operation in flight holds.
/// # Safety
///
/// `s` is NULL or a live socket; `message` is NULL or a live message; `out_sent` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_router_socket_try_send(
    s: *const weida_zmq_router_socket,
    message: *const weida_zmq_message,
    out_sent: *mut c_int,
) -> c_int {
    guard(|| {
        let out = out_ptr(out_sent)?;
        // SAFETY: forwarded from this function's contract.
        let (s, message) = unsafe { (borrow(s)?, borrow(message)?.multipart()?) };
        let sent = s
            .held
            .with(|socket| socket.report_now(message))?
            .map_err(fail)?;
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, sent_wire(sent)) };
        Ok(0)
    })
}

/// `RouterSocket::peers`: the routing keys of the peers this ROUTER can address, as a snapshot.
/// # Safety
///
/// `s` is NULL or a live socket; `out` is NULL or writable. Release the result with `weida_zmq_routing_keys_drop`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_router_socket_peers(
    s: *const weida_zmq_router_socket,
    out: *mut *mut weida_zmq_routing_keys,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let s = unsafe { borrow(s) }?;
        let keys = s.held.with(|socket| socket.peers())?;
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, into_handle(weida_zmq_routing_keys::new(keys))) };
        Ok(0)
    })
}

/// Splits the socket (`RouterSocket::split`, R6: **consumes** `s`) into a sending half `*out_send` and a receiving half `*out_recv`, usable at the same time from two threads: a receive in flight on one does not hold up the other, which one socket cannot offer. The connections stay while either half lives. Waits for an operation in flight on the socket to end first. Release the halves with `weida_zmq_router_send_drop` and `weida_zmq_router_recv_drop`.
/// # Safety
///
/// `s` is NULL or a live socket, consumed on every return path; the outs are NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_router_socket_split(
    s: *mut weida_zmq_router_socket,
    out_send: *mut *mut weida_zmq_router_send,
    out_recv: *mut *mut weida_zmq_router_recv,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    let taken = unsafe { release(s) };
    guard(|| {
        let (out_a, out_b) = (out_ptr(out_send)?, out_ptr(out_recv)?);
        let s = taken.ok_or_else(null_arg)?;
        let reactor = s.held.reactor().clone();
        let (first, second) = s.held.take_out()?.split();
        let first = weida_zmq_router_send {
            held: Held::new(reactor.clone(), first),
        };
        let second = weida_zmq_router_recv {
            held: Held::new(reactor, second),
        };
        // SAFETY: both passed `out_ptr`.
        unsafe {
            write_out(out_a, into_handle(first));
            write_out(out_b, into_handle(second));
        }
        Ok(0)
    })
}

/// Makes a device end of the socket (`Device` for `RouterSocket`), for `weida_zmq_proxy` and `weida_zmq_proxy_steerable`. The device keeps the socket alive and takes it for the time of a proxy op; the socket is not consumed.
/// # Safety
///
/// `s` is NULL or a live socket; `out` is NULL or writable. Release the result with `weida_zmq_device_drop`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_router_socket_as_device(
    s: *const weida_zmq_router_socket,
    out: *mut *mut weida_zmq_device,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let s = unsafe { borrow(s) }?;
        let device = weida_zmq_device::of(&s, |s: &weida_zmq_router_socket| &s.held);
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, into_handle(device)) };
        Ok(0)
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::context::weida_zmq_context_drop;
    use crate::error::WEIDA_ZMQ_EINVALID_VALUE;
    use crate::machinery::{WEIDA_ZMQ_EAGAIN, WEIDA_ZMQ_EINVAL};
    use crate::message::weida_zmq_message_drop;
    use crate::options::{
        weida_zmq_socket_options_drop, weida_zmq_socket_options_set_req_correlate,
        weida_zmq_socket_options_set_router_mandatory,
    };
    use crate::split::*;
    use crate::testing;
    use crate::values::WEIDA_ZMQ_SENT_DROPPED;
    use std::ptr::{null, null_mut};

    #[test]
    fn dealer_socket_reports_its_type_and_is_made_from_what_it_can_honour() {
        let ctx = testing::context();
        let o = testing::options();
        // SAFETY: live handles, writable out-parameters, NULL on purpose.
        unsafe {
            let mut s = null_mut();
            assert_eq!(weida_zmq_dealer_socket_new(ctx, null(), &mut s), 0);
            assert_eq!(
                weida_zmq_dealer_socket_socket_type(s),
                WEIDA_ZMQ_SOCKET_TYPE_DEALER
            );
            assert_eq!(weida_zmq_dealer_socket_socket_type(null()), -1);
            let rust = weida_zmq_rs::DealerSocket::new(&(*ctx).context).expect("a socket");
            assert_eq!(
                rust.socket_type().as_str(),
                "DEALER",
                "the constant names the library's type"
            );
            assert_eq!(weida_zmq_socket_options_set_router_mandatory(o, 1), 0);
            let mut refused = null_mut();
            assert_eq!(
                weida_zmq_dealer_socket_new(ctx, o, &mut refused),
                -WEIDA_ZMQ_EINVALID_VALUE,
                "an option that means nothing here is refused where the socket is made"
            );
            assert!(refused.is_null());
            assert_eq!(
                weida_zmq_dealer_socket_new(null(), null(), &mut refused),
                -WEIDA_ZMQ_EINVAL
            );
            assert_eq!(
                weida_zmq_dealer_socket_new(ctx, null(), null_mut()),
                -WEIDA_ZMQ_EINVAL
            );
            weida_zmq_dealer_socket_drop(s);
            weida_zmq_dealer_socket_drop(null_mut());
            weida_zmq_socket_options_drop(o);
            weida_zmq_context_drop(ctx);
        }
    }

    #[test]
    fn dealer_socket_with_nothing_to_receive_gives_up_at_timeout_zero_and_keeps_the_take() {
        let ctx = testing::context();
        // SAFETY: live handles and writable out-parameters.
        unsafe {
            let mut s = null_mut();
            assert_eq!(weida_zmq_dealer_socket_new(ctx, null(), &mut s), 0);
            let mut m = null_mut();
            assert_eq!(
                weida_zmq_dealer_socket_recv(s, 0, &mut m),
                -WEIDA_ZMQ_EAGAIN
            );
            assert!(m.is_null(), "nothing is written on failure");
            assert_eq!(
                weida_zmq_dealer_socket_recv(s, 0, &mut m),
                -WEIDA_ZMQ_EAGAIN,
                "the second try is the same"
            );
            let mut fd = -1;
            assert_eq!(weida_zmq_dealer_socket_fd(s, &mut fd), 0);
            assert!(fd >= 0);
            // An access between two tries cancels the take that waits and
            // finds the socket free.
            let mut n = 9;
            assert_eq!(weida_zmq_dealer_socket_peer_count(s, &mut n), 0);
            assert_eq!(n, 0);
            assert_eq!(
                weida_zmq_dealer_socket_recv(s, 0, &mut m),
                -WEIDA_ZMQ_EAGAIN
            );
            assert_eq!(
                weida_zmq_dealer_socket_recv(null(), 0, &mut m),
                -WEIDA_ZMQ_EINVAL
            );
            assert_eq!(
                weida_zmq_dealer_socket_recv(s, 0, null_mut()),
                -WEIDA_ZMQ_EINVAL
            );
            weida_zmq_dealer_socket_close(s);
            weida_zmq_dealer_socket_close(s);
            weida_zmq_dealer_socket_drop(s);
            weida_zmq_context_drop(ctx);
        }
    }

    #[test]
    fn dealer_socket_with_no_peer_cannot_send_without_waiting_and_says_it_is_the_librarys_eagain() {
        let ctx = testing::context();
        let m = testing::message(b"hello");
        // SAFETY: live handles and writable out-parameters.
        unsafe {
            let mut s = null_mut();
            assert_eq!(weida_zmq_dealer_socket_new(ctx, null(), &mut s), 0);
            let rc = weida_zmq_dealer_socket_try_send(s, m);
            assert_eq!(rc, -WEIDA_ZMQ_EAGAIN);
            assert_eq!(
                testing::errno().as_deref(),
                Some("EAGAIN"),
                "the library's, not a wait that gave up"
            );
            assert_eq!(
                weida_zmq_dealer_socket_try_send(s, null()),
                -WEIDA_ZMQ_EINVAL
            );
            assert_eq!(
                testing::errno(),
                None,
                "the ABI's own failure has no errno name"
            );
            let mut op = null_mut();
            assert_eq!(weida_zmq_dealer_socket_send(s, m, &mut op), 0);
            weida_zmq_dealer_socket_send_op_drop(op);
            weida_zmq_dealer_socket_send_op_drop(null_mut());
            weida_zmq_message_drop(m);
            weida_zmq_dealer_socket_drop(s);
            weida_zmq_context_drop(ctx);
        }
    }

    #[test]
    fn dealer_socket_splits_into_halves_and_consumes_itself() {
        let ctx = testing::context();
        // SAFETY: live handles and writable out-parameters.
        unsafe {
            let mut s = null_mut();
            assert_eq!(weida_zmq_dealer_socket_new(ctx, null(), &mut s), 0);
            let (mut first, mut second) = (null_mut(), null_mut());
            assert_eq!(weida_zmq_dealer_socket_split(s, &mut first, &mut second), 0);
            let mut m = null_mut();
            assert_eq!(
                weida_zmq_dealer_recv_recv(second, 0, &mut m),
                -WEIDA_ZMQ_EAGAIN,
                "the receiving half waits for a message"
            );
            assert!(m.is_null());
            let message = testing::message(b"x");
            assert_eq!(
                weida_zmq_dealer_send_try_send(first, message),
                -WEIDA_ZMQ_EAGAIN,
                "no peer"
            );
            weida_zmq_message_drop(message);
            weida_zmq_dealer_send_drop(first);
            weida_zmq_dealer_recv_drop(second);
            // Consumed on every path: NULL, and a missing out-parameter.
            assert_eq!(
                weida_zmq_dealer_socket_split(null_mut(), &mut first, &mut second),
                -WEIDA_ZMQ_EINVAL
            );
            let mut s = null_mut();
            assert_eq!(weida_zmq_dealer_socket_new(ctx, null(), &mut s), 0);
            assert_eq!(
                weida_zmq_dealer_socket_split(s, null_mut(), &mut second),
                -WEIDA_ZMQ_EINVAL
            );
            weida_zmq_context_drop(ctx);
        }
    }

    #[test]
    fn router_socket_reports_its_type_and_is_made_from_what_it_can_honour() {
        let ctx = testing::context();
        let o = testing::options();
        // SAFETY: live handles, writable out-parameters, NULL on purpose.
        unsafe {
            let mut s = null_mut();
            assert_eq!(weida_zmq_router_socket_new(ctx, null(), &mut s), 0);
            assert_eq!(
                weida_zmq_router_socket_socket_type(s),
                WEIDA_ZMQ_SOCKET_TYPE_ROUTER
            );
            assert_eq!(weida_zmq_router_socket_socket_type(null()), -1);
            let rust = weida_zmq_rs::RouterSocket::new(&(*ctx).context).expect("a socket");
            assert_eq!(
                rust.socket_type().as_str(),
                "ROUTER",
                "the constant names the library's type"
            );
            assert_eq!(weida_zmq_socket_options_set_req_correlate(o, 1), 0);
            let mut refused = null_mut();
            assert_eq!(
                weida_zmq_router_socket_new(ctx, o, &mut refused),
                -WEIDA_ZMQ_EINVALID_VALUE,
                "an option that means nothing here is refused where the socket is made"
            );
            assert!(refused.is_null());
            assert_eq!(
                weida_zmq_router_socket_new(null(), null(), &mut refused),
                -WEIDA_ZMQ_EINVAL
            );
            assert_eq!(
                weida_zmq_router_socket_new(ctx, null(), null_mut()),
                -WEIDA_ZMQ_EINVAL
            );
            weida_zmq_router_socket_drop(s);
            weida_zmq_router_socket_drop(null_mut());
            weida_zmq_socket_options_drop(o);
            weida_zmq_context_drop(ctx);
        }
    }

    #[test]
    fn router_socket_with_nothing_to_receive_gives_up_at_timeout_zero_and_keeps_the_take() {
        let ctx = testing::context();
        // SAFETY: live handles and writable out-parameters.
        unsafe {
            let mut s = null_mut();
            assert_eq!(weida_zmq_router_socket_new(ctx, null(), &mut s), 0);
            let mut m = null_mut();
            assert_eq!(
                weida_zmq_router_socket_recv(s, 0, &mut m),
                -WEIDA_ZMQ_EAGAIN
            );
            assert!(m.is_null(), "nothing is written on failure");
            assert_eq!(
                weida_zmq_router_socket_recv(s, 0, &mut m),
                -WEIDA_ZMQ_EAGAIN,
                "the second try is the same"
            );
            let mut fd = -1;
            assert_eq!(weida_zmq_router_socket_fd(s, &mut fd), 0);
            assert!(fd >= 0);
            // An access between two tries cancels the take that waits and
            // finds the socket free.
            let mut n = 9;
            assert_eq!(weida_zmq_router_socket_peer_count(s, &mut n), 0);
            assert_eq!(n, 0);
            assert_eq!(
                weida_zmq_router_socket_recv(s, 0, &mut m),
                -WEIDA_ZMQ_EAGAIN
            );
            assert_eq!(
                weida_zmq_router_socket_recv(null(), 0, &mut m),
                -WEIDA_ZMQ_EINVAL
            );
            assert_eq!(
                weida_zmq_router_socket_recv(s, 0, null_mut()),
                -WEIDA_ZMQ_EINVAL
            );
            weida_zmq_router_socket_close(s);
            weida_zmq_router_socket_close(s);
            weida_zmq_router_socket_drop(s);
            weida_zmq_context_drop(ctx);
        }
    }

    #[test]
    fn router_socket_splits_into_halves_and_consumes_itself() {
        let ctx = testing::context();
        // SAFETY: live handles and writable out-parameters.
        unsafe {
            let mut s = null_mut();
            assert_eq!(weida_zmq_router_socket_new(ctx, null(), &mut s), 0);
            let (mut first, mut second) = (null_mut(), null_mut());
            assert_eq!(weida_zmq_router_socket_split(s, &mut first, &mut second), 0);
            let mut m = null_mut();
            assert_eq!(
                weida_zmq_router_recv_recv(second, 0, &mut m),
                -WEIDA_ZMQ_EAGAIN,
                "the receiving half waits for a message"
            );
            assert!(m.is_null());
            let message = testing::message_of(&[b"nobody", b"x"]);
            let mut sent = -1;
            assert_eq!(weida_zmq_router_send_try_send(first, message, &mut sent), 0);
            assert_eq!(
                sent, WEIDA_ZMQ_SENT_DROPPED,
                "a ROUTER drops what it cannot route"
            );
            weida_zmq_message_drop(message);
            weida_zmq_router_send_drop(first);
            weida_zmq_router_recv_drop(second);
            // Consumed on every path: NULL, and a missing out-parameter.
            assert_eq!(
                weida_zmq_router_socket_split(null_mut(), &mut first, &mut second),
                -WEIDA_ZMQ_EINVAL
            );
            let mut s = null_mut();
            assert_eq!(weida_zmq_router_socket_new(ctx, null(), &mut s), 0);
            assert_eq!(
                weida_zmq_router_socket_split(s, null_mut(), &mut second),
                -WEIDA_ZMQ_EINVAL
            );
            weida_zmq_context_drop(ctx);
        }
    }
}
