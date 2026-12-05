//! The halves `split` makes of DEALER, ROUTER, PAIR, XPUB and XSUB sockets (docs/c/zmq.md, "Sockets").

use std::ffi::{c_char, c_int};
use std::sync::Arc;

use weida_c_core::{
    AsOp, Reactor, borrow, bytes, cstr, guard, guard_void, into_handle, out_ptr, release, write_out,
};
use weida_zmq_rs::{
    DealerRecv, DealerSend, Multipart, PairRecv, PairSend, Result, RouterRecv, RouterSend, Sent,
    XPubPublish, XPubRecv, XSubRecv, XSubSend,
};

use crate::error::{Zmq, fail};
use crate::held::{Held, Receives, Reports, ReportsNow, Transmits};
use crate::identity::weida_zmq_routing_keys;
use crate::message::weida_zmq_message;
use crate::op::{Op, op_drop, op_fd};
use crate::output::{sent_wire, weida_zmq_byte_list, weida_zmq_published};

impl Transmits for DealerSend {
    async fn transmit(&mut self, message: Multipart) -> Result<()> {
        self.send(message).await
    }

    fn transmit_now(&mut self, message: Multipart) -> Result<()> {
        self.try_send(message)
    }
}

/// The sending half of a split DEALER socket (`DealerSend`): a handle of its own, with a lock of its own.
/// A handle of its own, usable from any thread (R5); a call that needs the socket while an operation in flight holds it answers `-WEIDA_ZMQ_EAGAIN` (docs/c/zmq.md, "Sockets and threads").
pub struct weida_zmq_dealer_send {
    pub(crate) held: Held<DealerSend, ()>,
}

/// Releases the caller's reference to the half. An operation still running holds the half until it finishes, and the Rust half is closed (`zmq_close`) when the last one ends. A wait on the handle returns `-WEIDA_ZMQ_ECLOSED`. NULL does nothing.
/// # Safety
///
/// `s` is NULL or a live half, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_dealer_send_drop(s: *mut weida_zmq_dealer_send) {
    guard_void(|| {
        // SAFETY: forwarded from this function's contract.
        if let Some(s) = unsafe { release(s) } {
            s.held.close();
        }
    });
}

/// The pending `DealerSend::send`.
pub struct weida_zmq_dealer_send_send_op {
    op: Arc<Op<()>>,
    _reactor: Reactor,
}

impl AsOp for weida_zmq_dealer_send_send_op {
    type Output = ();
    type Lib = Zmq;
    fn op(&self) -> &Op<()> {
        &self.op
    }
}

/// Sends a copy of `message` (`DealerSend::send`); never blocks. Round-robin over the peers whose queue has room, blocking when none has and when there is no peer at all, bounded by `ZMQ_SNDTIMEO`; the message is never discarded. The send runs as the op written to `out`, which holds the socket while it waits for room: dropping the op before it finished cancels the send and the message is not sent. `DealerSend::send_timeout` has no counterpart: the timeout is the wait's own (R4), and dropping the op is its cancellation. Release the op with `weida_zmq_dealer_send_send_op_drop`.
/// # Safety
///
/// `s` is NULL or a live half; `message` is NULL or a live message; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_dealer_send_send(
    s: *const weida_zmq_dealer_send,
    message: *const weida_zmq_message,
    out: *mut *mut weida_zmq_dealer_send_send_op,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let (s, message) = unsafe { (borrow(s)?, borrow(message)?.multipart()?) };
        let op = s.held.send_op(message)?;
        let made = weida_zmq_dealer_send_send_op {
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
pub unsafe extern "C" fn weida_zmq_dealer_send_send_op_fd(
    op: *const weida_zmq_dealer_send_send_op,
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
pub unsafe extern "C" fn weida_zmq_dealer_send_send_op_wait(
    op: *const weida_zmq_dealer_send_send_op,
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
pub unsafe extern "C" fn weida_zmq_dealer_send_send_op_drop(
    op: *mut weida_zmq_dealer_send_send_op,
) {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_drop(op) }
}

/// `DealerSend::try_send` (`ZMQ_DONTWAIT`): queues a copy of `message` or fails with `-WEIDA_ZMQ_EAGAIN` when no peer has room, without waiting. `-WEIDA_ZMQ_EAGAIN` also answers a socket an operation in flight holds.
/// # Safety
///
/// `s` is NULL or a live half; `message` is NULL or a live message.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_dealer_send_try_send(
    s: *const weida_zmq_dealer_send,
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

impl Receives for DealerRecv {
    type Item = Multipart;

    async fn receive(&mut self, _forwarded: bool) -> Result<Multipart> {
        self.recv().await
    }
}

/// The receiving half of a split DEALER socket (`DealerRecv`).
/// A handle of its own, usable from any thread (R5); a call that needs the socket while an operation in flight holds it answers `-WEIDA_ZMQ_EAGAIN` (docs/c/zmq.md, "Sockets and threads").
pub struct weida_zmq_dealer_recv {
    pub(crate) held: Held<DealerRecv, Multipart>,
}

/// Releases the caller's reference to the half. An operation still running holds the half until it finishes, and the Rust half is closed (`zmq_close`) when the last one ends. A wait on the handle returns `-WEIDA_ZMQ_ECLOSED`. NULL does nothing.
/// # Safety
///
/// `s` is NULL or a live half, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_dealer_recv_drop(s: *mut weida_zmq_dealer_recv) {
    guard_void(|| {
        // SAFETY: forwarded from this function's contract.
        if let Some(s) = unsafe { release(s) } {
            s.held.close();
        }
    });
}

/// The readiness descriptor (R11): readable from a wake until a receive returns `-WEIDA_ZMQ_EAGAIN`. It is raised once when first asked for, so a message that arrived before the first try is not missed: that first try may find nothing, which is the stale wake R11 allows.
/// # Safety
///
/// `s` is NULL or a live half; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_dealer_recv_fd(
    s: *const weida_zmq_dealer_recv,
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

/// Receives the next message (`DealerRecv::recv`, and `try_recv` at a timeout of 0), whole, within `timeout_ms` (R4) and writes it to `out`. Bounded as well by `ZMQ_RCVTIMEO` when that is set, which reads as `-WEIDA_ZMQ_EAGAIN` too (`weida_zmq_last_error_errno` is non-NULL then). A try that gave up leaves the receive in flight and the next try resumes it, so nothing already received is lost; any other call on the half cancels it, which is safe. Release the message with `weida_zmq_message_drop`.
/// # Safety
///
/// `s` is NULL or a live half; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_dealer_recv_recv(
    s: *const weida_zmq_dealer_recv,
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

impl Reports for RouterSend {
    async fn report(&mut self, message: Multipart) -> Result<Sent> {
        self.send(message).await
    }
}

impl ReportsNow for RouterSend {
    fn report_now(&mut self, message: Multipart) -> Result<Sent> {
        self.try_send(message)
    }
}

/// The sending half of a split ROUTER socket (`RouterSend`): the first frame is the routing key.
/// A handle of its own, usable from any thread (R5); a call that needs the socket while an operation in flight holds it answers `-WEIDA_ZMQ_EAGAIN` (docs/c/zmq.md, "Sockets and threads").
pub struct weida_zmq_router_send {
    pub(crate) held: Held<RouterSend, ()>,
}

/// Releases the caller's reference to the half. An operation still running holds the half until it finishes, and the Rust half is closed (`zmq_close`) when the last one ends. A wait on the handle returns `-WEIDA_ZMQ_ECLOSED`. NULL does nothing.
/// # Safety
///
/// `s` is NULL or a live half, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_router_send_drop(s: *mut weida_zmq_router_send) {
    guard_void(|| {
        // SAFETY: forwarded from this function's contract.
        if let Some(s) = unsafe { release(s) } {
            s.held.close();
        }
    });
}

/// The pending `RouterSend::send`.
pub struct weida_zmq_router_send_send_op {
    op: Arc<Op<Sent>>,
    _reactor: Reactor,
}

impl AsOp for weida_zmq_router_send_send_op {
    type Output = Sent;
    type Lib = Zmq;
    fn op(&self) -> &Op<Sent> {
        &self.op
    }
}

/// Sends a copy of `message` (`RouterSend::send`) and reports what became of it; never blocks. This socket type drops rather than blocks: a full queue, or a peer that is not there, is a `WEIDA_ZMQ_SENT_DROPPED` result, not a failure; with `ZMQ_ROUTER_MANDATORY` an unroutable message is `-WEIDA_ZMQ_EHOSTUNREACH` instead. The send runs as the op written to `out`. Release the op with `weida_zmq_router_send_send_op_drop`.
/// # Safety
///
/// `s` is NULL or a live half; `message` is NULL or a live message; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_router_send_send(
    s: *const weida_zmq_router_send,
    message: *const weida_zmq_message,
    out: *mut *mut weida_zmq_router_send_send_op,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let (s, message) = unsafe { (borrow(s)?, borrow(message)?.multipart()?) };
        let op = s.held.report_op(message)?;
        let made = weida_zmq_router_send_send_op {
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
pub unsafe extern "C" fn weida_zmq_router_send_send_op_fd(
    op: *const weida_zmq_router_send_send_op,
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
pub unsafe extern "C" fn weida_zmq_router_send_send_op_wait(
    op: *const weida_zmq_router_send_send_op,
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
pub unsafe extern "C" fn weida_zmq_router_send_send_op_drop(
    op: *mut weida_zmq_router_send_send_op,
) {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_drop(op) }
}

/// `RouterSend::try_send` (`ZMQ_DONTWAIT`): the same send without waiting, with the same report written to `out_sent`. `-WEIDA_ZMQ_EAGAIN` also answers a socket an operation in flight holds.
/// # Safety
///
/// `s` is NULL or a live half; `message` is NULL or a live message; `out_sent` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_router_send_try_send(
    s: *const weida_zmq_router_send,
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

/// `RouterSend::peers`: the routing keys of the peers this ROUTER can address, as a snapshot.
/// # Safety
///
/// `s` is NULL or a live half; `out` is NULL or writable. Release the result with `weida_zmq_routing_keys_drop`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_router_send_peers(
    s: *const weida_zmq_router_send,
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

impl Receives for RouterRecv {
    type Item = Multipart;

    async fn receive(&mut self, _forwarded: bool) -> Result<Multipart> {
        self.recv().await
    }
}

/// The receiving half of a split ROUTER socket (`RouterRecv`): every message carries the routing key of the peer.
/// A handle of its own, usable from any thread (R5); a call that needs the socket while an operation in flight holds it answers `-WEIDA_ZMQ_EAGAIN` (docs/c/zmq.md, "Sockets and threads").
pub struct weida_zmq_router_recv {
    pub(crate) held: Held<RouterRecv, Multipart>,
}

/// Releases the caller's reference to the half. An operation still running holds the half until it finishes, and the Rust half is closed (`zmq_close`) when the last one ends. A wait on the handle returns `-WEIDA_ZMQ_ECLOSED`. NULL does nothing.
/// # Safety
///
/// `s` is NULL or a live half, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_router_recv_drop(s: *mut weida_zmq_router_recv) {
    guard_void(|| {
        // SAFETY: forwarded from this function's contract.
        if let Some(s) = unsafe { release(s) } {
            s.held.close();
        }
    });
}

/// The readiness descriptor (R11): readable from a wake until a receive returns `-WEIDA_ZMQ_EAGAIN`. It is raised once when first asked for, so a message that arrived before the first try is not missed: that first try may find nothing, which is the stale wake R11 allows.
/// # Safety
///
/// `s` is NULL or a live half; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_router_recv_fd(
    s: *const weida_zmq_router_recv,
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

/// Receives the next message (`RouterRecv::recv`, and `try_recv` at a timeout of 0), whole, within `timeout_ms` (R4) and writes it to `out`. Bounded as well by `ZMQ_RCVTIMEO` when that is set, which reads as `-WEIDA_ZMQ_EAGAIN` too (`weida_zmq_last_error_errno` is non-NULL then). A try that gave up leaves the receive in flight and the next try resumes it, so nothing already received is lost; any other call on the half cancels it, which is safe. Release the message with `weida_zmq_message_drop`.
/// # Safety
///
/// `s` is NULL or a live half; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_router_recv_recv(
    s: *const weida_zmq_router_recv,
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

/// `RouterRecv::peers`: the routing keys of the peers this ROUTER can address, as a snapshot.
/// # Safety
///
/// `s` is NULL or a live half; `out` is NULL or writable. Release the result with `weida_zmq_routing_keys_drop`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_router_recv_peers(
    s: *const weida_zmq_router_recv,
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

impl Transmits for PairSend {
    async fn transmit(&mut self, message: Multipart) -> Result<()> {
        self.send(message).await
    }

    fn transmit_now(&mut self, message: Multipart) -> Result<()> {
        self.try_send(message)
    }
}

/// The sending half of a split PAIR socket (`PairSend`).
/// A handle of its own, usable from any thread (R5); a call that needs the socket while an operation in flight holds it answers `-WEIDA_ZMQ_EAGAIN` (docs/c/zmq.md, "Sockets and threads").
pub struct weida_zmq_pair_send {
    pub(crate) held: Held<PairSend, ()>,
}

/// Releases the caller's reference to the half. An operation still running holds the half until it finishes, and the Rust half is closed (`zmq_close`) when the last one ends. A wait on the handle returns `-WEIDA_ZMQ_ECLOSED`. NULL does nothing.
/// # Safety
///
/// `s` is NULL or a live half, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_pair_send_drop(s: *mut weida_zmq_pair_send) {
    guard_void(|| {
        // SAFETY: forwarded from this function's contract.
        if let Some(s) = unsafe { release(s) } {
            s.held.close();
        }
    });
}

/// The pending `PairSend::send`.
pub struct weida_zmq_pair_send_send_op {
    op: Arc<Op<()>>,
    _reactor: Reactor,
}

impl AsOp for weida_zmq_pair_send_send_op {
    type Output = ();
    type Lib = Zmq;
    fn op(&self) -> &Op<()> {
        &self.op
    }
}

/// Sends a copy of `message` (`PairSend::send`); never blocks. Round-robin over the peers whose queue has room, blocking when none has and when there is no peer at all, bounded by `ZMQ_SNDTIMEO`; the message is never discarded. The send runs as the op written to `out`, which holds the socket while it waits for room: dropping the op before it finished cancels the send and the message is not sent. `PairSend::send_timeout` has no counterpart: the timeout is the wait's own (R4), and dropping the op is its cancellation. Release the op with `weida_zmq_pair_send_send_op_drop`.
/// # Safety
///
/// `s` is NULL or a live half; `message` is NULL or a live message; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_pair_send_send(
    s: *const weida_zmq_pair_send,
    message: *const weida_zmq_message,
    out: *mut *mut weida_zmq_pair_send_send_op,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let (s, message) = unsafe { (borrow(s)?, borrow(message)?.multipart()?) };
        let op = s.held.send_op(message)?;
        let made = weida_zmq_pair_send_send_op {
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
pub unsafe extern "C" fn weida_zmq_pair_send_send_op_fd(
    op: *const weida_zmq_pair_send_send_op,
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
pub unsafe extern "C" fn weida_zmq_pair_send_send_op_wait(
    op: *const weida_zmq_pair_send_send_op,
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
pub unsafe extern "C" fn weida_zmq_pair_send_send_op_drop(op: *mut weida_zmq_pair_send_send_op) {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_drop(op) }
}

/// `PairSend::try_send` (`ZMQ_DONTWAIT`): queues a copy of `message` or fails with `-WEIDA_ZMQ_EAGAIN` when no peer has room, without waiting. `-WEIDA_ZMQ_EAGAIN` also answers a socket an operation in flight holds.
/// # Safety
///
/// `s` is NULL or a live half; `message` is NULL or a live message.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_pair_send_try_send(
    s: *const weida_zmq_pair_send,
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

impl Receives for PairRecv {
    type Item = Multipart;

    async fn receive(&mut self, _forwarded: bool) -> Result<Multipart> {
        self.recv().await
    }
}

/// The receiving half of a split PAIR socket (`PairRecv`).
/// A handle of its own, usable from any thread (R5); a call that needs the socket while an operation in flight holds it answers `-WEIDA_ZMQ_EAGAIN` (docs/c/zmq.md, "Sockets and threads").
pub struct weida_zmq_pair_recv {
    pub(crate) held: Held<PairRecv, Multipart>,
}

/// Releases the caller's reference to the half. An operation still running holds the half until it finishes, and the Rust half is closed (`zmq_close`) when the last one ends. A wait on the handle returns `-WEIDA_ZMQ_ECLOSED`. NULL does nothing.
/// # Safety
///
/// `s` is NULL or a live half, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_pair_recv_drop(s: *mut weida_zmq_pair_recv) {
    guard_void(|| {
        // SAFETY: forwarded from this function's contract.
        if let Some(s) = unsafe { release(s) } {
            s.held.close();
        }
    });
}

/// The readiness descriptor (R11): readable from a wake until a receive returns `-WEIDA_ZMQ_EAGAIN`. It is raised once when first asked for, so a message that arrived before the first try is not missed: that first try may find nothing, which is the stale wake R11 allows.
/// # Safety
///
/// `s` is NULL or a live half; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_pair_recv_fd(
    s: *const weida_zmq_pair_recv,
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

/// Receives the next message (`PairRecv::recv`, and `try_recv` at a timeout of 0), whole, within `timeout_ms` (R4) and writes it to `out`. Bounded as well by `ZMQ_RCVTIMEO` when that is set, which reads as `-WEIDA_ZMQ_EAGAIN` too (`weida_zmq_last_error_errno` is non-NULL then). A try that gave up leaves the receive in flight and the next try resumes it, so nothing already received is lost; any other call on the half cancels it, which is safe. Release the message with `weida_zmq_message_drop`.
/// # Safety
///
/// `s` is NULL or a live half; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_pair_recv_recv(
    s: *const weida_zmq_pair_recv,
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

/// The publishing half of a split XPUB socket (`XPubPublish`).
/// A handle of its own, usable from any thread (R5); a call that needs the socket while an operation in flight holds it answers `-WEIDA_ZMQ_EAGAIN` (docs/c/zmq.md, "Sockets and threads").
pub struct weida_zmq_xpub_publish {
    pub(crate) held: Held<XPubPublish, ()>,
}

/// Releases the caller's reference to the half. An operation still running holds the half until it finishes, and the Rust half is closed (`zmq_close`) when the last one ends. A wait on the handle returns `-WEIDA_ZMQ_ECLOSED`. NULL does nothing.
/// # Safety
///
/// `s` is NULL or a live half, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_xpub_publish_drop(s: *mut weida_zmq_xpub_publish) {
    guard_void(|| {
        // SAFETY: forwarded from this function's contract.
        if let Some(s) = unsafe { release(s) } {
            s.held.close();
        }
    });
}

/// Publishes a copy of `message` (`XPubPublish::publish`) to every subscriber whose subscription matches its first frame, and writes what it reached to `out`. A publisher never blocks and never fails on a full queue: that is `dropped` in the report. A closed socket is `-WEIDA_ZMQ_ENOTSOCK`.
/// # Safety
///
/// `s` is NULL or a live half; `message` is NULL or a live message; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_xpub_publish_publish(
    s: *const weida_zmq_xpub_publish,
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

/// `XPubPublish::subscriber_count`: subscribers this half has.
/// # Safety
///
/// `s` is NULL or a live half; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_xpub_publish_subscriber_count(
    s: *const weida_zmq_xpub_publish,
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

/// `XPubPublish::anybody_wants`: writes 1 to `out` when any subscriber's table would take the topic (the `len` bytes at `data`), 0 otherwise.
/// # Safety
///
/// `s` is NULL or a live half; `data` is NULL or points to `len` readable bytes; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_xpub_publish_anybody_wants(
    s: *const weida_zmq_xpub_publish,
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

impl Receives for XPubRecv {
    type Item = Multipart;

    async fn receive(&mut self, forwarded: bool) -> Result<Multipart> {
        if forwarded {
            self.recv_forwarded().await
        } else {
            self.recv().await
        }
    }
}

/// The receiving half of a split XPUB socket (`XPubRecv`): subscriptions arrive here, and `subscribe`, `unsubscribe` and `refuse` act on the subscriber that spoke last.
/// A handle of its own, usable from any thread (R5); a call that needs the socket while an operation in flight holds it answers `-WEIDA_ZMQ_EAGAIN` (docs/c/zmq.md, "Sockets and threads").
pub struct weida_zmq_xpub_recv {
    pub(crate) held: Held<XPubRecv, Multipart>,
}

/// Releases the caller's reference to the half. An operation still running holds the half until it finishes, and the Rust half is closed (`zmq_close`) when the last one ends. A wait on the handle returns `-WEIDA_ZMQ_ECLOSED`. NULL does nothing.
/// # Safety
///
/// `s` is NULL or a live half, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_xpub_recv_drop(s: *mut weida_zmq_xpub_recv) {
    guard_void(|| {
        // SAFETY: forwarded from this function's contract.
        if let Some(s) = unsafe { release(s) } {
            s.held.close();
        }
    });
}

/// The readiness descriptor (R11): readable from a wake until a receive returns `-WEIDA_ZMQ_EAGAIN`. It is raised once when first asked for, so a message that arrived before the first try is not missed: that first try may find nothing, which is the stale wake R11 allows.
/// # Safety
///
/// `s` is NULL or a live half; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_xpub_recv_fd(
    s: *const weida_zmq_xpub_recv,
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

/// Receives the next message (`XPubRecv::recv`, and `try_recv` at a timeout of 0), whole, within `timeout_ms` (R4) and writes it to `out`. Bounded as well by `ZMQ_RCVTIMEO` when that is set, which reads as `-WEIDA_ZMQ_EAGAIN` too (`weida_zmq_last_error_errno` is non-NULL then). A try that gave up leaves the receive in flight and the next try resumes it, so nothing already received is lost; any other call on the half cancels it, which is safe. Release the message with `weida_zmq_message_drop`.
/// # Safety
///
/// `s` is NULL or a live half; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_xpub_recv_recv(
    s: *const weida_zmq_xpub_recv,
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

/// Receives the next message (`XPubRecv::recv_forwarded`: the receive a forwarding device uses, which reports a prefix once however many subscribers hold it and holds each of them to its share of the table behind the proxy), whole, within `timeout_ms` (R4) and writes it to `out`. Bounded as well by `ZMQ_RCVTIMEO` when that is set, which reads as `-WEIDA_ZMQ_EAGAIN` too (`weida_zmq_last_error_errno` is non-NULL then). A try that gave up leaves the receive in flight and the next try resumes it, so nothing already received is lost; any other call on the half cancels it, which is safe. Release the message with `weida_zmq_message_drop`.
/// # Safety
///
/// `s` is NULL or a live half; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_xpub_recv_recv_forwarded(
    s: *const weida_zmq_xpub_recv,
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

/// Applies a subscription on this half's own authority (`XPubRecv::subscribe`), for `ZMQ_XPUB_MANUAL`. The subscription goes to the subscriber whose subscription was delivered most recently, and `-WEIDA_ZMQ_EINVALID_VALUE` when none has been yet.
/// # Safety
///
/// `s` is NULL or a live half; `data` is NULL or points to `len` readable bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_xpub_recv_subscribe(
    s: *const weida_zmq_xpub_recv,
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

/// Removes a subscription on this half's own authority (`XPubRecv::unsubscribe`), from the subscriber that spoke last.
/// # Safety
///
/// `s` is NULL or a live half; `data` is NULL or points to `len` readable bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_xpub_recv_unsubscribe(
    s: *const weida_zmq_xpub_recv,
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

/// `XPubRecv::refuse`: sends one ZMTP `ERROR` naming `reason` to the subscriber whose subscription arrived last, which says why something was not matched; libzmq has no equivalent. The connection stays. `-WEIDA_ZMQ_EINVALID_VALUE` when no subscription has been delivered yet.
/// # Safety
///
/// `s` is NULL or a live half; `reason` is NULL or a NUL-terminated string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_xpub_recv_refuse(
    s: *const weida_zmq_xpub_recv,
    reason: *const c_char,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let (s, reason) = unsafe { (borrow(s)?, cstr(reason)?) };
        s.held.with(|socket| socket.refuse(reason))?.map_err(fail)?;
        Ok(0)
    })
}

/// The sending half of a split XSUB socket (`XSubSend`): subscriptions and upstream messages.
/// A handle of its own, usable from any thread (R5); a call that needs the socket while an operation in flight holds it answers `-WEIDA_ZMQ_EAGAIN` (docs/c/zmq.md, "Sockets and threads").
pub struct weida_zmq_xsub_send {
    pub(crate) held: Held<XSubSend, ()>,
}

/// Releases the caller's reference to the half. An operation still running holds the half until it finishes, and the Rust half is closed (`zmq_close`) when the last one ends. A wait on the handle returns `-WEIDA_ZMQ_ECLOSED`. NULL does nothing.
/// # Safety
///
/// `s` is NULL or a live half, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_xsub_send_drop(s: *mut weida_zmq_xsub_send) {
    guard_void(|| {
        // SAFETY: forwarded from this function's contract.
        if let Some(s) = unsafe { release(s) } {
            s.held.close();
        }
    });
}

/// Publishes a copy of `message` (`XSubSend::send`) to every subscriber whose subscription matches its first frame, and writes what it reached to `out`. A publisher never blocks and never fails on a full queue: that is `dropped` in the report. A closed socket is `-WEIDA_ZMQ_ENOTSOCK`. What an XSUB sends upstream is a subscription as often as a message.
/// # Safety
///
/// `s` is NULL or a live half; `message` is NULL or a live message; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_xsub_send_send(
    s: *const weida_zmq_xsub_send,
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

/// Subscribes to a prefix (`XSubSend::subscribe`) and sends it upstream to every publisher. Subscriptions are additive and not idempotent: two subscriptions to one prefix need two cancellations. `-WEIDA_ZMQ_EINVALID_VALUE` at the ceiling of distinct subscriptions.
/// # Safety
///
/// `s` is NULL or a live half; `data` is NULL or points to `len` readable bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_xsub_send_subscribe(
    s: *const weida_zmq_xsub_send,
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

/// Cancels one subscription to a prefix (`XSubSend::unsubscribe`) and tells every publisher. `-WEIDA_ZMQ_EINVALID_VALUE` when there is none.
/// # Safety
///
/// `s` is NULL or a live half; `data` is NULL or points to `len` readable bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_xsub_send_unsubscribe(
    s: *const weida_zmq_xsub_send,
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

/// `XSubSend::subscriptions`: the prefixes this half holds, each once, as a snapshot.
/// # Safety
///
/// `s` is NULL or a live half; `out` is NULL or writable. Release the result with `weida_zmq_byte_list_drop`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_xsub_send_subscriptions(
    s: *const weida_zmq_xsub_send,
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

impl Receives for XSubRecv {
    type Item = Multipart;

    async fn receive(&mut self, _forwarded: bool) -> Result<Multipart> {
        self.recv().await
    }
}

/// The receiving half of a split XSUB socket (`XSubRecv`).
/// A handle of its own, usable from any thread (R5); a call that needs the socket while an operation in flight holds it answers `-WEIDA_ZMQ_EAGAIN` (docs/c/zmq.md, "Sockets and threads").
pub struct weida_zmq_xsub_recv {
    pub(crate) held: Held<XSubRecv, Multipart>,
}

/// Releases the caller's reference to the half. An operation still running holds the half until it finishes, and the Rust half is closed (`zmq_close`) when the last one ends. A wait on the handle returns `-WEIDA_ZMQ_ECLOSED`. NULL does nothing.
/// # Safety
///
/// `s` is NULL or a live half, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_xsub_recv_drop(s: *mut weida_zmq_xsub_recv) {
    guard_void(|| {
        // SAFETY: forwarded from this function's contract.
        if let Some(s) = unsafe { release(s) } {
            s.held.close();
        }
    });
}

/// The readiness descriptor (R11): readable from a wake until a receive returns `-WEIDA_ZMQ_EAGAIN`. It is raised once when first asked for, so a message that arrived before the first try is not missed: that first try may find nothing, which is the stale wake R11 allows.
/// # Safety
///
/// `s` is NULL or a live half; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_xsub_recv_fd(
    s: *const weida_zmq_xsub_recv,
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

/// Receives the next message (`XSubRecv::recv`, and `try_recv` at a timeout of 0), whole, within `timeout_ms` (R4) and writes it to `out`. Bounded as well by `ZMQ_RCVTIMEO` when that is set, which reads as `-WEIDA_ZMQ_EAGAIN` too (`weida_zmq_last_error_errno` is non-NULL then). A try that gave up leaves the receive in flight and the next try resumes it, so nothing already received is lost; any other call on the half cancels it, which is safe. Release the message with `weida_zmq_message_drop`.
/// # Safety
///
/// `s` is NULL or a live half; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_xsub_recv_recv(
    s: *const weida_zmq_xsub_recv,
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
