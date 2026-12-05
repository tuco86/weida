//! XPUB and XSUB at the ABI: the raw pair a pub/sub proxy is built from (docs/c/zmq.md, "Sockets").

use std::ffi::{c_char, c_int};
use std::sync::Arc;

use weida_c_core::value::value_or_default;
use weida_c_core::{
    AsOp, Reactor, borrow, bytes, cstr, guard, guard_or, guard_void, into_handle, null_arg,
    out_ptr, release, write_out,
};
use weida_zmq_rs::{Closer, Endpoint, MonitorEvents, Multipart, Result, XPubSocket, XSubSocket};

use crate::context::weida_zmq_context;
use crate::endpoint::weida_zmq_endpoint;
use crate::error::{Zmq, fail};
use crate::held::{Held, Receives};
use crate::message::weida_zmq_message;
use crate::monitor::weida_zmq_monitor;
use crate::op::{Op, op_drop, op_fd};
use crate::options::weida_zmq_socket_options;
use crate::output::{weida_zmq_byte_list, weida_zmq_discarded, weida_zmq_published};
use crate::peers::weida_zmq_peers;
use crate::proxy::weida_zmq_device;
use crate::split::{
    weida_zmq_xpub_publish, weida_zmq_xpub_recv, weida_zmq_xsub_recv, weida_zmq_xsub_send,
};
use crate::values::{WEIDA_ZMQ_SOCKET_TYPE_XPUB, WEIDA_ZMQ_SOCKET_TYPE_XSUB};

impl Receives for XPubSocket {
    type Item = Multipart;

    async fn receive(&mut self, forwarded: bool) -> Result<Multipart> {
        if forwarded {
            self.recv_forwarded().await
        } else {
            self.recv().await
        }
    }
}

/// An XPUB socket (`XPubSocket`): PUB, with its subscribers' subscriptions delivered to the application.
/// Usable from any thread (R5): concurrent calls serialise on the socket's lock, and a call that needs the socket while an operation in flight holds it answers `-WEIDA_ZMQ_EAGAIN`, except `_close`, which ends that operation (docs/c/zmq.md, "Sockets and threads").
pub struct weida_zmq_xpub_socket {
    pub(crate) held: Held<XPubSocket, Multipart>,
    /// Closes the socket without its lock, so that `_close` ends an operation in flight
    /// instead of waiting for it.
    closer: Closer,
}

/// Opens the socket on `ctx`, against its `ZMQ_MAX_SOCKETS` ceiling, with `options` (NULL is the defaults): `XPubSocket::with_options`, and `XPubSocket::new` for NULL. Every option is honoured or refused **here**, where the socket is made: an option that means nothing for this socket type fails with `-WEIDA_ZMQ_EINVALID_VALUE` naming it, a terminated context with `-WEIDA_ZMQ_ETERM` and a full one with `-WEIDA_ZMQ_EMFILE`.
/// # Safety
///
/// `ctx` is NULL or a live context; `options` is NULL or live options; `out` is NULL or writable. Release the result with `weida_zmq_xpub_socket_drop`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_xpub_socket_new(
    ctx: *const weida_zmq_context,
    options: *const weida_zmq_socket_options,
    out: *mut *mut weida_zmq_xpub_socket,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let (ctx, options) = unsafe { (borrow(ctx)?, value_or_default(options)?) };
        let socket = XPubSocket::with_options(&ctx.context, options).map_err(fail)?;
        let made = weida_zmq_xpub_socket {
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
pub unsafe extern "C" fn weida_zmq_xpub_socket_drop(s: *mut weida_zmq_xpub_socket) {
    guard_void(|| {
        // SAFETY: forwarded from this function's contract.
        if let Some(s) = unsafe { release(s) } {
            s.held.close();
        }
    });
}

/// The pending `XPubSocket::bind`.
pub struct weida_zmq_xpub_socket_bind_op {
    op: Arc<Op<Endpoint>>,
    _reactor: Reactor,
}

impl AsOp for weida_zmq_xpub_socket_bind_op {
    type Output = Endpoint;
    type Lib = Zmq;
    fn op(&self) -> &Op<Endpoint> {
        &self.op
    }
}

/// Binds an endpoint (`XPubSocket::bind`); never blocks. The bind runs as the op written to `out`, which yields the endpoint actually bound: `tcp://127.0.0.1:0` comes back with the port the OS chose, the only way to learn a wildcard port (`ZMQ_LAST_ENDPOINT`). Release the op with `weida_zmq_xpub_socket_bind_op_drop`.
/// # Safety
///
/// `s` is NULL or a live socket; `endpoint` is NULL or a NUL-terminated string; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_xpub_socket_bind(
    s: *const weida_zmq_xpub_socket,
    endpoint: *const c_char,
    out: *mut *mut weida_zmq_xpub_socket_bind_op,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let (s, endpoint) = unsafe { (borrow(s)?, cstr(endpoint)?) };
        let op = s.held.with(|socket| s.held.start(socket.bind(endpoint)))?;
        let made = weida_zmq_xpub_socket_bind_op {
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
pub unsafe extern "C" fn weida_zmq_xpub_socket_bind_op_fd(
    op: *const weida_zmq_xpub_socket_bind_op,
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
pub unsafe extern "C" fn weida_zmq_xpub_socket_bind_op_wait(
    op: *const weida_zmq_xpub_socket_bind_op,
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
pub unsafe extern "C" fn weida_zmq_xpub_socket_bind_op_drop(
    op: *mut weida_zmq_xpub_socket_bind_op,
) {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_drop(op) }
}

/// Connects an endpoint (`XPubSocket::connect`). Returns as soon as the peer exists, like `zmq_connect`: the queue is there and the dialling happens behind it.
/// # Safety
///
/// `s` is NULL or a live socket; `endpoint` is NULL or a NUL-terminated string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_xpub_socket_connect(
    s: *const weida_zmq_xpub_socket,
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

/// Stops accepting on an endpoint (`XPubSocket::unbind`). Peers already accepted there keep their connections. `-WEIDA_ZMQ_ENOENT` for an endpoint that was never bound.
/// # Safety
///
/// `s` is NULL or a live socket; `endpoint` is NULL or a NUL-terminated string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_xpub_socket_unbind(
    s: *const weida_zmq_xpub_socket,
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

/// Disconnects an endpoint (`XPubSocket::disconnect`), destroying its queue, and writes what it held to `out`: the messages queued for the peer and never sent, and the messages received from it and never read. `-WEIDA_ZMQ_ENOENT` for an endpoint that was never connected.
/// # Safety
///
/// `s` is NULL or a live socket; `endpoint` is NULL or a NUL-terminated string; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_xpub_socket_disconnect(
    s: *const weida_zmq_xpub_socket,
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

/// `XPubSocket::last_endpoint` (`ZMQ_LAST_ENDPOINT`): the last endpoint bound or connected. Returns 1 and writes a new endpoint handle to `out`, or 0 when there has been neither.
/// # Safety
///
/// `s` is NULL or a live socket; `out` is NULL or writable. Release the result with `weida_zmq_endpoint_drop`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_xpub_socket_last_endpoint(
    s: *const weida_zmq_xpub_socket,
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

/// `XPubSocket::peer_count`: peers this socket may send to right now, honouring `ZMQ_IMMEDIATE`.
/// # Safety
///
/// `s` is NULL or a live socket; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_xpub_socket_peer_count(
    s: *const weida_zmq_xpub_socket,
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

/// `XPubSocket::connections`: every connection this socket has, connected or not, as a snapshot: what the peer announced, what a ZAP handler said about it, and what the kernel says about a local one. A snapshot made on request, never on the message path.
/// # Safety
///
/// `s` is NULL or a live socket; `out` is NULL or writable. Release the result with `weida_zmq_peers_drop`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_xpub_socket_connections(
    s: *const weida_zmq_xpub_socket,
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

/// `XPubSocket::socket_type`: the socket type this socket announces in its ZMTP `READY`, `WEIDA_ZMQ_SOCKET_TYPE_XPUB`. -1 for NULL.
/// # Safety
///
/// `s` is NULL or a live socket.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_xpub_socket_socket_type(
    s: *const weida_zmq_xpub_socket,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    guard_or(-1, || {
        unsafe { borrow(s) }.map_or(-1, |_| WEIDA_ZMQ_SOCKET_TYPE_XPUB)
    })
}

/// `XPubSocket::monitor` (`zmq_socket_monitor`): this socket's connection lifecycle as a typed stream, replacing any monitor installed before. `events` is libzmq's bit mask of `WEIDA_ZMQ_EVENT_*`; `WEIDA_ZMQ_EVENTS_ALL` for every event.
/// # Safety
///
/// `s` is NULL or a live socket; `out` is NULL or writable. Release the result with `weida_zmq_monitor_drop`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_xpub_socket_monitor(
    s: *const weida_zmq_xpub_socket,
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

/// `XPubSocket::close` (`zmq_close`): stops accepting and dialling and destroys every queue. It never waits for the socket's lock: a receive or a send in flight on the socket ends with `-WEIDA_ZMQ_ENOTSOCK`, as every send and receive after it does. The socket's slot under `ZMQ_MAX_SOCKETS` is returned when the last reference of the Rust socket goes. Closing twice is harmless.
/// # Safety
///
/// `s` is NULL or a live socket.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_xpub_socket_close(s: *const weida_zmq_xpub_socket) -> c_int {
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
pub unsafe extern "C" fn weida_zmq_xpub_socket_fd(
    s: *const weida_zmq_xpub_socket,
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

/// Receives the next message (`XPubSocket::recv`, and `try_recv` at a timeout of 0), whole, within `timeout_ms` (R4) and writes it to `out`. Bounded as well by `ZMQ_RCVTIMEO` when that is set, which reads as `-WEIDA_ZMQ_EAGAIN` too (`weida_zmq_last_error_errno` is non-NULL then). A try that gave up leaves the receive in flight and the next try resumes it, so nothing already received is lost; any other call on the socket cancels it, which is safe. Release the message with `weida_zmq_message_drop`.
/// # Safety
///
/// `s` is NULL or a live socket; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_xpub_socket_recv(
    s: *const weida_zmq_xpub_socket,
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

/// Receives the next message (`XPubSocket::recv_forwarded`: the receive a forwarding device uses, which reports a prefix once however many subscribers hold it and holds each of them to its share of the table behind the proxy), whole, within `timeout_ms` (R4) and writes it to `out`. Bounded as well by `ZMQ_RCVTIMEO` when that is set, which reads as `-WEIDA_ZMQ_EAGAIN` too (`weida_zmq_last_error_errno` is non-NULL then). A try that gave up leaves the receive in flight and the next try resumes it, so nothing already received is lost; any other call on the socket cancels it, which is safe. Release the message with `weida_zmq_message_drop`.
/// # Safety
///
/// `s` is NULL or a live socket; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_xpub_socket_recv_forwarded(
    s: *const weida_zmq_xpub_socket,
    timeout_ms: i64,
    out: *mut *mut weida_zmq_message,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let s = unsafe { borrow(s) }?;
        let message = s.held.recv(timeout_ms, true)?;
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, into_handle(weida_zmq_message::of(message))) };
        Ok(0)
    })
}

/// Publishes a copy of `message` (`XPubSocket::publish`) to every subscriber whose subscription matches its first frame, and writes what it reached to `out`. A publisher never blocks and never fails on a full queue: that is `dropped` in the report. A closed socket is `-WEIDA_ZMQ_ENOTSOCK`.
/// # Safety
///
/// `s` is NULL or a live socket; `message` is NULL or a live message; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_xpub_socket_publish(
    s: *const weida_zmq_xpub_socket,
    message: *const weida_zmq_message,
    out: *mut weida_zmq_published,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let (s, message) = unsafe { (borrow(s)?, borrow(message)?.multipart()?) };
        let published = s
            .held
            .with(|socket| socket.publish(message))?
            .map_err(fail)?;
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, published.into()) };
        Ok(0)
    })
}

/// `XPubSocket::subscriber_count`: subscribers this socket has.
/// # Safety
///
/// `s` is NULL or a live socket; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_xpub_socket_subscriber_count(
    s: *const weida_zmq_xpub_socket,
    out: *mut u64,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let s = unsafe { borrow(s) }?;
        let count = s.held.with(|socket| socket.subscriber_count())?;
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, count as u64) };
        Ok(0)
    })
}

/// `XPubSocket::anybody_wants`: writes 1 to `out` when any subscriber's table would take the topic (the `len` bytes at `data`), 0 otherwise.
/// # Safety
///
/// `s` is NULL or a live socket; `data` is NULL or points to `len` readable bytes; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_xpub_socket_anybody_wants(
    s: *const weida_zmq_xpub_socket,
    data: *const u8,
    len: usize,
    out: *mut c_int,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let (s, topic) = unsafe { (borrow(s)?, bytes(data, len)?) };
        let wanted = s.held.with(|socket| socket.anybody_wants(topic))?;
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, c_int::from(wanted)) };
        Ok(0)
    })
}

/// Applies a subscription on this socket's own authority (`XPubSocket::subscribe`), for `ZMQ_XPUB_MANUAL`. The subscription goes to the subscriber whose subscription was delivered most recently, and `-WEIDA_ZMQ_EINVALID_VALUE` when none has been yet.
/// # Safety
///
/// `s` is NULL or a live socket; `data` is NULL or points to `len` readable bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_xpub_socket_subscribe(
    s: *const weida_zmq_xpub_socket,
    data: *const u8,
    len: usize,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let (s, prefix) = unsafe { (borrow(s)?, bytes(data, len)?) };
        s.held
            .with(|socket| socket.subscribe(prefix))?
            .map_err(fail)?;
        Ok(0)
    })
}

/// Removes a subscription on this socket's own authority (`XPubSocket::unsubscribe`), from the subscriber that spoke last.
/// # Safety
///
/// `s` is NULL or a live socket; `data` is NULL or points to `len` readable bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_xpub_socket_unsubscribe(
    s: *const weida_zmq_xpub_socket,
    data: *const u8,
    len: usize,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let (s, prefix) = unsafe { (borrow(s)?, bytes(data, len)?) };
        s.held
            .with(|socket| socket.unsubscribe(prefix))?
            .map_err(fail)?;
        Ok(0)
    })
}

/// `XPubSocket::refuse`: sends one ZMTP `ERROR` naming `reason` to the subscriber whose subscription arrived last, which says why something was not matched; libzmq has no equivalent. The connection stays. `-WEIDA_ZMQ_EINVALID_VALUE` when no subscription has been delivered yet.
/// # Safety
///
/// `s` is NULL or a live socket; `reason` is NULL or a NUL-terminated string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_xpub_socket_refuse(
    s: *const weida_zmq_xpub_socket,
    reason: *const c_char,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let (s, reason) = unsafe { (borrow(s)?, cstr(reason)?) };
        s.held.with(|socket| socket.refuse(reason))?.map_err(fail)?;
        Ok(0)
    })
}

/// Splits the socket (`XPubSocket::split`, R6: **consumes** `s`) into a sending half `*out_publish` and a receiving half `*out_recv`, usable at the same time from two threads: a receive in flight on one does not hold up the other, which one socket cannot offer. The connections stay while either half lives. Waits for an operation in flight on the socket to end first. Release the halves with `weida_zmq_xpub_publish_drop` and `weida_zmq_xpub_recv_drop`.
/// # Safety
///
/// `s` is NULL or a live socket, consumed on every return path; the outs are NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_xpub_socket_split(
    s: *mut weida_zmq_xpub_socket,
    out_publish: *mut *mut weida_zmq_xpub_publish,
    out_recv: *mut *mut weida_zmq_xpub_recv,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    let taken = unsafe { release(s) };
    guard(|| {
        let (out_a, out_b) = (out_ptr(out_publish)?, out_ptr(out_recv)?);
        let s = taken.ok_or_else(null_arg)?;
        let reactor = s.held.reactor().clone();
        let (first, second) = s.held.take_out()?.split();
        let first = weida_zmq_xpub_publish {
            held: Held::new(reactor.clone(), first),
        };
        let second = weida_zmq_xpub_recv {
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

/// Makes a device end of the socket (`Device` for `XPubSocket`), for `weida_zmq_proxy` and `weida_zmq_proxy_steerable`. The device keeps the socket alive and takes it for the time of a proxy op; the socket is not consumed.
/// # Safety
///
/// `s` is NULL or a live socket; `out` is NULL or writable. Release the result with `weida_zmq_device_drop`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_xpub_socket_as_device(
    s: *const weida_zmq_xpub_socket,
    out: *mut *mut weida_zmq_device,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let s = unsafe { borrow(s) }?;
        let device = weida_zmq_device::of(&s, |s: &weida_zmq_xpub_socket| &s.held);
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, into_handle(device)) };
        Ok(0)
    })
}

impl Receives for XSubSocket {
    type Item = Multipart;

    async fn receive(&mut self, _forwarded: bool) -> Result<Multipart> {
        self.recv().await
    }
}

/// An XSUB socket (`XSubSocket`): SUB, with subscriptions sent upstream as messages.
/// Usable from any thread (R5): concurrent calls serialise on the socket's lock, and a call that needs the socket while an operation in flight holds it answers `-WEIDA_ZMQ_EAGAIN`, except `_close`, which ends that operation (docs/c/zmq.md, "Sockets and threads").
pub struct weida_zmq_xsub_socket {
    pub(crate) held: Held<XSubSocket, Multipart>,
    /// Closes the socket without its lock, so that `_close` ends an operation in flight
    /// instead of waiting for it.
    closer: Closer,
}

/// Opens the socket on `ctx`, against its `ZMQ_MAX_SOCKETS` ceiling, with `options` (NULL is the defaults): `XSubSocket::with_options`, and `XSubSocket::new` for NULL. Every option is honoured or refused **here**, where the socket is made: an option that means nothing for this socket type fails with `-WEIDA_ZMQ_EINVALID_VALUE` naming it, a terminated context with `-WEIDA_ZMQ_ETERM` and a full one with `-WEIDA_ZMQ_EMFILE`.
/// # Safety
///
/// `ctx` is NULL or a live context; `options` is NULL or live options; `out` is NULL or writable. Release the result with `weida_zmq_xsub_socket_drop`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_xsub_socket_new(
    ctx: *const weida_zmq_context,
    options: *const weida_zmq_socket_options,
    out: *mut *mut weida_zmq_xsub_socket,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let (ctx, options) = unsafe { (borrow(ctx)?, value_or_default(options)?) };
        let socket = XSubSocket::with_options(&ctx.context, options).map_err(fail)?;
        let made = weida_zmq_xsub_socket {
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
pub unsafe extern "C" fn weida_zmq_xsub_socket_drop(s: *mut weida_zmq_xsub_socket) {
    guard_void(|| {
        // SAFETY: forwarded from this function's contract.
        if let Some(s) = unsafe { release(s) } {
            s.held.close();
        }
    });
}

/// The pending `XSubSocket::bind`.
pub struct weida_zmq_xsub_socket_bind_op {
    op: Arc<Op<Endpoint>>,
    _reactor: Reactor,
}

impl AsOp for weida_zmq_xsub_socket_bind_op {
    type Output = Endpoint;
    type Lib = Zmq;
    fn op(&self) -> &Op<Endpoint> {
        &self.op
    }
}

/// Binds an endpoint (`XSubSocket::bind`); never blocks. The bind runs as the op written to `out`, which yields the endpoint actually bound: `tcp://127.0.0.1:0` comes back with the port the OS chose, the only way to learn a wildcard port (`ZMQ_LAST_ENDPOINT`). Release the op with `weida_zmq_xsub_socket_bind_op_drop`.
/// # Safety
///
/// `s` is NULL or a live socket; `endpoint` is NULL or a NUL-terminated string; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_xsub_socket_bind(
    s: *const weida_zmq_xsub_socket,
    endpoint: *const c_char,
    out: *mut *mut weida_zmq_xsub_socket_bind_op,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let (s, endpoint) = unsafe { (borrow(s)?, cstr(endpoint)?) };
        let op = s.held.with(|socket| s.held.start(socket.bind(endpoint)))?;
        let made = weida_zmq_xsub_socket_bind_op {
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
pub unsafe extern "C" fn weida_zmq_xsub_socket_bind_op_fd(
    op: *const weida_zmq_xsub_socket_bind_op,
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
pub unsafe extern "C" fn weida_zmq_xsub_socket_bind_op_wait(
    op: *const weida_zmq_xsub_socket_bind_op,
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
pub unsafe extern "C" fn weida_zmq_xsub_socket_bind_op_drop(
    op: *mut weida_zmq_xsub_socket_bind_op,
) {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_drop(op) }
}

/// Connects an endpoint (`XSubSocket::connect`). Returns as soon as the peer exists, like `zmq_connect`: the queue is there and the dialling happens behind it.
/// # Safety
///
/// `s` is NULL or a live socket; `endpoint` is NULL or a NUL-terminated string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_xsub_socket_connect(
    s: *const weida_zmq_xsub_socket,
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

/// Stops accepting on an endpoint (`XSubSocket::unbind`). Peers already accepted there keep their connections. `-WEIDA_ZMQ_ENOENT` for an endpoint that was never bound.
/// # Safety
///
/// `s` is NULL or a live socket; `endpoint` is NULL or a NUL-terminated string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_xsub_socket_unbind(
    s: *const weida_zmq_xsub_socket,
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

/// Disconnects an endpoint (`XSubSocket::disconnect`), destroying its queue, and writes what it held to `out`: the messages queued for the peer and never sent, and the messages received from it and never read. `-WEIDA_ZMQ_ENOENT` for an endpoint that was never connected.
/// # Safety
///
/// `s` is NULL or a live socket; `endpoint` is NULL or a NUL-terminated string; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_xsub_socket_disconnect(
    s: *const weida_zmq_xsub_socket,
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

/// `XSubSocket::last_endpoint` (`ZMQ_LAST_ENDPOINT`): the last endpoint bound or connected. Returns 1 and writes a new endpoint handle to `out`, or 0 when there has been neither.
/// # Safety
///
/// `s` is NULL or a live socket; `out` is NULL or writable. Release the result with `weida_zmq_endpoint_drop`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_xsub_socket_last_endpoint(
    s: *const weida_zmq_xsub_socket,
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

/// `XSubSocket::peer_count`: peers this socket may send to right now, honouring `ZMQ_IMMEDIATE`.
/// # Safety
///
/// `s` is NULL or a live socket; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_xsub_socket_peer_count(
    s: *const weida_zmq_xsub_socket,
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

/// `XSubSocket::connections`: every connection this socket has, connected or not, as a snapshot: what the peer announced, what a ZAP handler said about it, and what the kernel says about a local one. A snapshot made on request, never on the message path.
/// # Safety
///
/// `s` is NULL or a live socket; `out` is NULL or writable. Release the result with `weida_zmq_peers_drop`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_xsub_socket_connections(
    s: *const weida_zmq_xsub_socket,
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

/// `XSubSocket::socket_type`: the socket type this socket announces in its ZMTP `READY`, `WEIDA_ZMQ_SOCKET_TYPE_XSUB`. -1 for NULL.
/// # Safety
///
/// `s` is NULL or a live socket.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_xsub_socket_socket_type(
    s: *const weida_zmq_xsub_socket,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    guard_or(-1, || {
        unsafe { borrow(s) }.map_or(-1, |_| WEIDA_ZMQ_SOCKET_TYPE_XSUB)
    })
}

/// `XSubSocket::monitor` (`zmq_socket_monitor`): this socket's connection lifecycle as a typed stream, replacing any monitor installed before. `events` is libzmq's bit mask of `WEIDA_ZMQ_EVENT_*`; `WEIDA_ZMQ_EVENTS_ALL` for every event.
/// # Safety
///
/// `s` is NULL or a live socket; `out` is NULL or writable. Release the result with `weida_zmq_monitor_drop`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_xsub_socket_monitor(
    s: *const weida_zmq_xsub_socket,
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

/// `XSubSocket::close` (`zmq_close`): stops accepting and dialling and destroys every queue. It never waits for the socket's lock: a receive or a send in flight on the socket ends with `-WEIDA_ZMQ_ENOTSOCK`, as every send and receive after it does. The socket's slot under `ZMQ_MAX_SOCKETS` is returned when the last reference of the Rust socket goes. Closing twice is harmless.
/// # Safety
///
/// `s` is NULL or a live socket.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_xsub_socket_close(s: *const weida_zmq_xsub_socket) -> c_int {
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
pub unsafe extern "C" fn weida_zmq_xsub_socket_fd(
    s: *const weida_zmq_xsub_socket,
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

/// Receives the next message (`XSubSocket::recv`, and `try_recv` at a timeout of 0), whole, within `timeout_ms` (R4) and writes it to `out`. Bounded as well by `ZMQ_RCVTIMEO` when that is set, which reads as `-WEIDA_ZMQ_EAGAIN` too (`weida_zmq_last_error_errno` is non-NULL then). A try that gave up leaves the receive in flight and the next try resumes it, so nothing already received is lost; any other call on the socket cancels it, which is safe. Release the message with `weida_zmq_message_drop`.
/// # Safety
///
/// `s` is NULL or a live socket; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_xsub_socket_recv(
    s: *const weida_zmq_xsub_socket,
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

/// Publishes a copy of `message` (`XSubSocket::send`) to every subscriber whose subscription matches its first frame, and writes what it reached to `out`. A publisher never blocks and never fails on a full queue: that is `dropped` in the report. A closed socket is `-WEIDA_ZMQ_ENOTSOCK`. What an XSUB sends upstream is a subscription as often as a message.
/// # Safety
///
/// `s` is NULL or a live socket; `message` is NULL or a live message; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_xsub_socket_send(
    s: *const weida_zmq_xsub_socket,
    message: *const weida_zmq_message,
    out: *mut weida_zmq_published,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let (s, message) = unsafe { (borrow(s)?, borrow(message)?.multipart()?) };
        let published = s.held.with(|socket| socket.send(message))?.map_err(fail)?;
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, published.into()) };
        Ok(0)
    })
}

/// Subscribes to a prefix (`XSubSocket::subscribe`) and sends it upstream to every publisher. Subscriptions are additive and not idempotent: two subscriptions to one prefix need two cancellations. `-WEIDA_ZMQ_EINVALID_VALUE` at the ceiling of distinct subscriptions.
/// # Safety
///
/// `s` is NULL or a live socket; `data` is NULL or points to `len` readable bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_xsub_socket_subscribe(
    s: *const weida_zmq_xsub_socket,
    data: *const u8,
    len: usize,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let (s, prefix) = unsafe { (borrow(s)?, bytes(data, len)?) };
        s.held
            .with(|socket| socket.subscribe(prefix))?
            .map_err(fail)?;
        Ok(0)
    })
}

/// Cancels one subscription to a prefix (`XSubSocket::unsubscribe`) and tells every publisher. `-WEIDA_ZMQ_EINVALID_VALUE` when there is none.
/// # Safety
///
/// `s` is NULL or a live socket; `data` is NULL or points to `len` readable bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_xsub_socket_unsubscribe(
    s: *const weida_zmq_xsub_socket,
    data: *const u8,
    len: usize,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let (s, prefix) = unsafe { (borrow(s)?, bytes(data, len)?) };
        s.held
            .with(|socket| socket.unsubscribe(prefix))?
            .map_err(fail)?;
        Ok(0)
    })
}

/// `XSubSocket::subscriptions`: the prefixes this socket holds, each once, as a snapshot.
/// # Safety
///
/// `s` is NULL or a live socket; `out` is NULL or writable. Release the result with `weida_zmq_byte_list_drop`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_xsub_socket_subscriptions(
    s: *const weida_zmq_xsub_socket,
    out: *mut *mut weida_zmq_byte_list,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let s = unsafe { borrow(s) }?;
        let prefixes = s.held.with(|socket| socket.subscriptions())?;
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, into_handle(weida_zmq_byte_list::new(prefixes))) };
        Ok(0)
    })
}

/// Splits the socket (`XSubSocket::split`, R6: **consumes** `s`) into a sending half `*out_send` and a receiving half `*out_recv`, usable at the same time from two threads: a receive in flight on one does not hold up the other, which one socket cannot offer. The connections stay while either half lives. Waits for an operation in flight on the socket to end first. Release the halves with `weida_zmq_xsub_send_drop` and `weida_zmq_xsub_recv_drop`.
/// # Safety
///
/// `s` is NULL or a live socket, consumed on every return path; the outs are NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_xsub_socket_split(
    s: *mut weida_zmq_xsub_socket,
    out_send: *mut *mut weida_zmq_xsub_send,
    out_recv: *mut *mut weida_zmq_xsub_recv,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    let taken = unsafe { release(s) };
    guard(|| {
        let (out_a, out_b) = (out_ptr(out_send)?, out_ptr(out_recv)?);
        let s = taken.ok_or_else(null_arg)?;
        let reactor = s.held.reactor().clone();
        let (first, second) = s.held.take_out()?.split();
        let first = weida_zmq_xsub_send {
            held: Held::new(reactor.clone(), first),
        };
        let second = weida_zmq_xsub_recv {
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

/// Makes a device end of the socket (`Device` for `XSubSocket`), for `weida_zmq_proxy` and `weida_zmq_proxy_steerable`. The device keeps the socket alive and takes it for the time of a proxy op; the socket is not consumed.
/// # Safety
///
/// `s` is NULL or a live socket; `out` is NULL or writable. Release the result with `weida_zmq_device_drop`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_xsub_socket_as_device(
    s: *const weida_zmq_xsub_socket,
    out: *mut *mut weida_zmq_device,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let s = unsafe { borrow(s) }?;
        let device = weida_zmq_device::of(&s, |s: &weida_zmq_xsub_socket| &s.held);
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
        weida_zmq_socket_options_drop, weida_zmq_socket_options_set_router_mandatory,
    };
    use crate::output::{weida_zmq_byte_list_drop, weida_zmq_byte_list_len};
    use crate::split::*;
    use crate::testing;
    use std::ptr::{null, null_mut};

    #[test]
    fn xpub_socket_reports_its_type_and_is_made_from_what_it_can_honour() {
        let ctx = testing::context();
        let o = testing::options();
        // SAFETY: live handles, writable out-parameters, NULL on purpose.
        unsafe {
            let mut s = null_mut();
            assert_eq!(weida_zmq_xpub_socket_new(ctx, null(), &mut s), 0);
            assert_eq!(
                weida_zmq_xpub_socket_socket_type(s),
                WEIDA_ZMQ_SOCKET_TYPE_XPUB
            );
            assert_eq!(weida_zmq_xpub_socket_socket_type(null()), -1);
            let rust = weida_zmq_rs::XPubSocket::new(&(*ctx).context).expect("a socket");
            assert_eq!(
                rust.socket_type().as_str(),
                "XPUB",
                "the constant names the library's type"
            );
            assert_eq!(weida_zmq_socket_options_set_router_mandatory(o, 1), 0);
            let mut refused = null_mut();
            assert_eq!(
                weida_zmq_xpub_socket_new(ctx, o, &mut refused),
                -WEIDA_ZMQ_EINVALID_VALUE,
                "an option that means nothing here is refused where the socket is made"
            );
            assert!(refused.is_null());
            assert_eq!(
                weida_zmq_xpub_socket_new(null(), null(), &mut refused),
                -WEIDA_ZMQ_EINVAL
            );
            assert_eq!(
                weida_zmq_xpub_socket_new(ctx, null(), null_mut()),
                -WEIDA_ZMQ_EINVAL
            );
            weida_zmq_xpub_socket_drop(s);
            weida_zmq_xpub_socket_drop(null_mut());
            weida_zmq_socket_options_drop(o);
            weida_zmq_context_drop(ctx);
        }
    }

    #[test]
    fn xpub_socket_with_nothing_to_receive_gives_up_at_timeout_zero_and_keeps_the_take() {
        let ctx = testing::context();
        // SAFETY: live handles and writable out-parameters.
        unsafe {
            let mut s = null_mut();
            assert_eq!(weida_zmq_xpub_socket_new(ctx, null(), &mut s), 0);
            let mut m = null_mut();
            assert_eq!(weida_zmq_xpub_socket_recv(s, 0, &mut m), -WEIDA_ZMQ_EAGAIN);
            assert!(m.is_null(), "nothing is written on failure");
            assert_eq!(
                weida_zmq_xpub_socket_recv(s, 0, &mut m),
                -WEIDA_ZMQ_EAGAIN,
                "the second try is the same"
            );
            let mut fd = -1;
            assert_eq!(weida_zmq_xpub_socket_fd(s, &mut fd), 0);
            assert!(fd >= 0);
            // An access between two tries cancels the take that waits and
            // finds the socket free.
            let mut n = 9;
            assert_eq!(weida_zmq_xpub_socket_peer_count(s, &mut n), 0);
            assert_eq!(n, 0);
            assert_eq!(weida_zmq_xpub_socket_recv(s, 0, &mut m), -WEIDA_ZMQ_EAGAIN);
            assert_eq!(
                weida_zmq_xpub_socket_recv(null(), 0, &mut m),
                -WEIDA_ZMQ_EINVAL
            );
            assert_eq!(
                weida_zmq_xpub_socket_recv(s, 0, null_mut()),
                -WEIDA_ZMQ_EINVAL
            );
            weida_zmq_xpub_socket_close(s);
            weida_zmq_xpub_socket_close(s);
            weida_zmq_xpub_socket_drop(s);
            weida_zmq_context_drop(ctx);
        }
    }

    #[test]
    fn xpub_socket_without_subscribers_publishes_to_nobody() {
        let ctx = testing::context();
        let m = testing::message(b"weather 20C");
        // SAFETY: live handles and writable out-parameters.
        unsafe {
            let mut s = null_mut();
            assert_eq!(weida_zmq_xpub_socket_new(ctx, null(), &mut s), 0);
            let mut published = weida_zmq_published {
                delivered: 9,
                dropped: 9,
                unmatched: 9,
            };
            assert_eq!(weida_zmq_xpub_socket_publish(s, m, &mut published), 0);
            assert_eq!(published, weida_zmq_published::default());
            assert_eq!(
                weida_zmq_xpub_socket_publish(s, null(), &mut published),
                -WEIDA_ZMQ_EINVAL
            );
            let (mut n, mut wants) = (9, 9);
            assert_eq!(weida_zmq_xpub_socket_subscriber_count(s, &mut n), 0);
            assert_eq!(n, 0);
            assert_eq!(
                weida_zmq_xpub_socket_anybody_wants(s, b"weather".as_ptr(), 7, &mut wants),
                0
            );
            assert_eq!(wants, 0);
            weida_zmq_message_drop(m);
            weida_zmq_xpub_socket_drop(s);
            weida_zmq_context_drop(ctx);
        }
    }

    #[test]
    fn xpub_socket_splits_into_halves_and_consumes_itself() {
        let ctx = testing::context();
        // SAFETY: live handles and writable out-parameters.
        unsafe {
            let mut s = null_mut();
            assert_eq!(weida_zmq_xpub_socket_new(ctx, null(), &mut s), 0);
            let (mut first, mut second) = (null_mut(), null_mut());
            assert_eq!(weida_zmq_xpub_socket_split(s, &mut first, &mut second), 0);
            let mut m = null_mut();
            assert_eq!(
                weida_zmq_xpub_recv_recv(second, 0, &mut m),
                -WEIDA_ZMQ_EAGAIN,
                "the receiving half waits for a message"
            );
            assert!(m.is_null());
            let message = testing::message(b"x");
            let mut published = weida_zmq_published::default();
            assert_eq!(
                weida_zmq_xpub_publish_publish(first, message, &mut published),
                0
            );
            weida_zmq_message_drop(message);
            weida_zmq_xpub_publish_drop(first);
            weida_zmq_xpub_recv_drop(second);
            // Consumed on every path: NULL, and a missing out-parameter.
            assert_eq!(
                weida_zmq_xpub_socket_split(null_mut(), &mut first, &mut second),
                -WEIDA_ZMQ_EINVAL
            );
            let mut s = null_mut();
            assert_eq!(weida_zmq_xpub_socket_new(ctx, null(), &mut s), 0);
            assert_eq!(
                weida_zmq_xpub_socket_split(s, null_mut(), &mut second),
                -WEIDA_ZMQ_EINVAL
            );
            weida_zmq_context_drop(ctx);
        }
    }

    #[test]
    fn xsub_socket_reports_its_type_and_is_made_from_what_it_can_honour() {
        let ctx = testing::context();
        let o = testing::options();
        // SAFETY: live handles, writable out-parameters, NULL on purpose.
        unsafe {
            let mut s = null_mut();
            assert_eq!(weida_zmq_xsub_socket_new(ctx, null(), &mut s), 0);
            assert_eq!(
                weida_zmq_xsub_socket_socket_type(s),
                WEIDA_ZMQ_SOCKET_TYPE_XSUB
            );
            assert_eq!(weida_zmq_xsub_socket_socket_type(null()), -1);
            let rust = weida_zmq_rs::XSubSocket::new(&(*ctx).context).expect("a socket");
            assert_eq!(
                rust.socket_type().as_str(),
                "XSUB",
                "the constant names the library's type"
            );
            assert_eq!(weida_zmq_socket_options_set_router_mandatory(o, 1), 0);
            let mut refused = null_mut();
            assert_eq!(
                weida_zmq_xsub_socket_new(ctx, o, &mut refused),
                -WEIDA_ZMQ_EINVALID_VALUE,
                "an option that means nothing here is refused where the socket is made"
            );
            assert!(refused.is_null());
            assert_eq!(
                weida_zmq_xsub_socket_new(null(), null(), &mut refused),
                -WEIDA_ZMQ_EINVAL
            );
            assert_eq!(
                weida_zmq_xsub_socket_new(ctx, null(), null_mut()),
                -WEIDA_ZMQ_EINVAL
            );
            weida_zmq_xsub_socket_drop(s);
            weida_zmq_xsub_socket_drop(null_mut());
            weida_zmq_socket_options_drop(o);
            weida_zmq_context_drop(ctx);
        }
    }

    #[test]
    fn xsub_socket_with_nothing_to_receive_gives_up_at_timeout_zero_and_keeps_the_take() {
        let ctx = testing::context();
        // SAFETY: live handles and writable out-parameters.
        unsafe {
            let mut s = null_mut();
            assert_eq!(weida_zmq_xsub_socket_new(ctx, null(), &mut s), 0);
            let mut m = null_mut();
            assert_eq!(weida_zmq_xsub_socket_recv(s, 0, &mut m), -WEIDA_ZMQ_EAGAIN);
            assert!(m.is_null(), "nothing is written on failure");
            assert_eq!(
                weida_zmq_xsub_socket_recv(s, 0, &mut m),
                -WEIDA_ZMQ_EAGAIN,
                "the second try is the same"
            );
            let mut fd = -1;
            assert_eq!(weida_zmq_xsub_socket_fd(s, &mut fd), 0);
            assert!(fd >= 0);
            // An access between two tries cancels the take that waits and
            // finds the socket free.
            let mut n = 9;
            assert_eq!(weida_zmq_xsub_socket_peer_count(s, &mut n), 0);
            assert_eq!(n, 0);
            assert_eq!(weida_zmq_xsub_socket_recv(s, 0, &mut m), -WEIDA_ZMQ_EAGAIN);
            assert_eq!(
                weida_zmq_xsub_socket_recv(null(), 0, &mut m),
                -WEIDA_ZMQ_EINVAL
            );
            assert_eq!(
                weida_zmq_xsub_socket_recv(s, 0, null_mut()),
                -WEIDA_ZMQ_EINVAL
            );
            weida_zmq_xsub_socket_close(s);
            weida_zmq_xsub_socket_close(s);
            weida_zmq_xsub_socket_drop(s);
            weida_zmq_context_drop(ctx);
        }
    }

    #[test]
    fn xsub_socket_without_subscribers_publishes_to_nobody() {
        let ctx = testing::context();
        let m = testing::message(b"weather 20C");
        // SAFETY: live handles and writable out-parameters.
        unsafe {
            let mut s = null_mut();
            assert_eq!(weida_zmq_xsub_socket_new(ctx, null(), &mut s), 0);
            let mut published = weida_zmq_published {
                delivered: 9,
                dropped: 9,
                unmatched: 9,
            };
            assert_eq!(weida_zmq_xsub_socket_send(s, m, &mut published), 0);
            assert_eq!(published, weida_zmq_published::default());
            assert_eq!(
                weida_zmq_xsub_socket_send(s, null(), &mut published),
                -WEIDA_ZMQ_EINVAL
            );

            weida_zmq_message_drop(m);
            weida_zmq_xsub_socket_drop(s);
            weida_zmq_context_drop(ctx);
        }
    }

    #[test]
    fn xsub_socket_keeps_additive_subscriptions_and_lists_them() {
        let ctx = testing::context();
        // SAFETY: live handles and writable out-parameters.
        unsafe {
            let mut s = null_mut();
            assert_eq!(weida_zmq_xsub_socket_new(ctx, null(), &mut s), 0);
            assert_eq!(
                weida_zmq_xsub_socket_subscribe(s, b"weather".as_ptr(), 7),
                0
            );
            assert_eq!(
                weida_zmq_xsub_socket_subscribe(s, b"weather".as_ptr(), 7),
                0,
                "additive, not idempotent"
            );
            assert_eq!(
                weida_zmq_xsub_socket_subscribe(s, b"".as_ptr(), 0),
                0,
                "the empty prefix"
            );
            let mut list = null_mut();
            assert_eq!(weida_zmq_xsub_socket_subscriptions(s, &mut list), 0);
            assert_eq!(weida_zmq_byte_list_len(list), 2, "each prefix once");
            weida_zmq_byte_list_drop(list);
            assert_eq!(
                weida_zmq_xsub_socket_unsubscribe(s, b"weather".as_ptr(), 7),
                0
            );
            assert_eq!(
                weida_zmq_xsub_socket_unsubscribe(s, b"weather".as_ptr(), 7),
                0
            );
            assert_eq!(
                weida_zmq_xsub_socket_unsubscribe(s, b"weather".as_ptr(), 7),
                -WEIDA_ZMQ_EINVALID_VALUE,
                "two subscriptions are two cancellations and no more"
            );
            assert_eq!(
                weida_zmq_xsub_socket_subscribe(null(), null(), 0),
                -WEIDA_ZMQ_EINVAL
            );
            weida_zmq_xsub_socket_drop(s);
            weida_zmq_context_drop(ctx);
        }
    }

    #[test]
    fn xsub_socket_splits_into_halves_and_consumes_itself() {
        let ctx = testing::context();
        // SAFETY: live handles and writable out-parameters.
        unsafe {
            let mut s = null_mut();
            assert_eq!(weida_zmq_xsub_socket_new(ctx, null(), &mut s), 0);
            let (mut first, mut second) = (null_mut(), null_mut());
            assert_eq!(weida_zmq_xsub_socket_split(s, &mut first, &mut second), 0);
            let mut m = null_mut();
            assert_eq!(
                weida_zmq_xsub_recv_recv(second, 0, &mut m),
                -WEIDA_ZMQ_EAGAIN,
                "the receiving half waits for a message"
            );
            assert!(m.is_null());
            let message = testing::message(b"x");
            let mut published = weida_zmq_published::default();
            assert_eq!(weida_zmq_xsub_send_send(first, message, &mut published), 0);
            weida_zmq_message_drop(message);
            weida_zmq_xsub_send_drop(first);
            weida_zmq_xsub_recv_drop(second);
            // Consumed on every path: NULL, and a missing out-parameter.
            assert_eq!(
                weida_zmq_xsub_socket_split(null_mut(), &mut first, &mut second),
                -WEIDA_ZMQ_EINVAL
            );
            let mut s = null_mut();
            assert_eq!(weida_zmq_xsub_socket_new(ctx, null(), &mut s), 0);
            assert_eq!(
                weida_zmq_xsub_socket_split(s, null_mut(), &mut second),
                -WEIDA_ZMQ_EINVAL
            );
            weida_zmq_context_drop(ctx);
        }
    }
}
