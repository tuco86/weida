//! `zmq_socket_monitor` at the ABI: a typed stream of connection events, and
//! the `inproc://` PAIR form (docs/c/zmq.md, "Monitoring").

use std::ffi::{c_char, c_int};
use std::sync::Arc;

use weida_c_core::{
    AsOp, CText, Reactor, borrow, guard, guard_or, guard_ptr, guard_void, into_handle, out_ptr,
    release, text_out, write_out,
};
use weida_zmq_rs::{Monitor, MonitorEvent, Result, serve_pair};

use crate::error::Zmq;
use crate::held::{Held, Receives, Turn};
use crate::message::weida_zmq_message;
use crate::op::{Op, op_drop, op_fd};
use crate::pair::weida_zmq_pair_socket;

impl Receives for Monitor {
    type Item = MonitorEvent;

    fn receive(&mut self, _forwarded: bool) -> impl Future<Output = Result<MonitorEvent>> + Send {
        self.recv()
    }
}

/// A socket's connection lifecycle as a typed stream (`Monitor`): a try
/// handle (R3a), usable from any thread. A monitor ends when its socket is
/// gone, which a receive reports as `-WEIDA_ZMQ_ENOTSOCK`: that is the end of
/// the stream, not a failure. A monitor that was not read fast enough holds
/// `WEIDA_ZMQ_MONITOR_CAPACITY` events and drops the oldest; the receive that
/// finds it answers `-WEIDA_ZMQ_EAGAIN` **with `weida_zmq_last_error_errno`
/// non-NULL** (a caller's own wait giving up leaves it NULL), and the stream
/// continues after that.
pub struct weida_zmq_monitor {
    pub(crate) held: Held<Monitor, MonitorEvent>,
}

impl weida_zmq_monitor {
    pub(crate) fn new(monitor: Monitor, reactor: Reactor) -> weida_zmq_monitor {
        weida_zmq_monitor {
            held: Held::new(reactor, monitor),
        }
    }
}

/// The readiness descriptor (R11): readable from a wake until a receive
/// returns `-WEIDA_ZMQ_EAGAIN`. It is raised once when first asked for, so an
/// event that arrived before the first try is not missed.
///
/// # Safety
///
/// `m` is NULL or a live monitor; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_monitor_fd(m: *const weida_zmq_monitor, out: *mut i64) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let m = unsafe { borrow(m) }?;
        let fd = m.held.fd()?;
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, fd) };
        Ok(0)
    })
}

/// Takes the next event (`Monitor::recv`, `try_recv` at a timeout of 0, try
/// R3a) within `timeout_ms` (R4) and writes it to `out`.
///
/// # Safety
///
/// `m` is NULL or a live monitor; `out` is NULL or writable. Release the
/// event with `weida_zmq_monitor_event_drop`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_monitor_recv(
    m: *const weida_zmq_monitor,
    timeout_ms: i64,
    out: *mut *mut weida_zmq_monitor_event,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let m = unsafe { borrow(m) }?;
        let event = m.held.recv(timeout_ms, false)?;
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, into_handle(weida_zmq_monitor_event::new(event))) };
        Ok(0)
    })
}

/// `Monitor::resubscribe`: a second receiver of the same stream, which sees
/// the events published from now on.
///
/// # Safety
///
/// `m` is NULL or a live monitor; `out` is NULL or writable. Release the
/// result with `weida_zmq_monitor_drop`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_monitor_resubscribe(
    m: *const weida_zmq_monitor,
    out: *mut *mut weida_zmq_monitor,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let m = unsafe { borrow(m) }?;
        let events = m.held.with(|monitor| monitor.resubscribe())?;
        let made = weida_zmq_monitor::new(events, m.held.reactor().clone());
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, into_handle(made)) };
        Ok(0)
    })
}

/// Releases the monitor: a wait on it returns `-WEIDA_ZMQ_ECLOSED`. NULL does
/// nothing.
///
/// # Safety
///
/// `m` is NULL or a live monitor, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_monitor_drop(m: *mut weida_zmq_monitor) {
    guard_void(|| {
        // SAFETY: forwarded from this function's contract.
        if let Some(m) = unsafe { release(m) } {
            m.held.close();
        }
    });
}

/// The pending `serve_pair`.
pub struct weida_zmq_monitor_serve_pair_op {
    op: Arc<Op<()>>,
    _reactor: Reactor,
}

impl AsOp for weida_zmq_monitor_serve_pair_op {
    type Output = ();
    type Lib = Zmq;
    fn op(&self) -> &Op<()> {
        &self.op
    }
}

/// `serve_pair`: renders the events of `m` onto the PAIR socket `pair` in
/// libzmq's two-frame `inproc://` form, which is what the zguide's Espresso
/// recipe reads. The op runs until the monitored socket is gone and ends
/// then; it holds `pair` for that time, so calls on `pair` answer
/// `-WEIDA_ZMQ_EAGAIN` until the op is dropped or ends. It serves what is
/// published from now on, through a `resubscribe` of `m`, which stays
/// usable (`serve_pair` takes a monitor by value; the C monitor is not
/// consumed).
///
/// # Safety
///
/// `m` is NULL or a live monitor; `pair` is NULL or a live PAIR socket; `out`
/// is NULL or writable. Release the op with
/// `weida_zmq_monitor_serve_pair_op_drop`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_monitor_serve_pair(
    m: *const weida_zmq_monitor,
    pair: *const weida_zmq_pair_socket,
    out: *mut *mut weida_zmq_monitor_serve_pair_op,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let (m, pair) = unsafe { (borrow(m)?, borrow(pair)?) };
        let events = m.held.with(|monitor| monitor.resubscribe())?;
        pair.held.free()?;
        let turn = Turn::take(pair.held.slot());
        let reactor = m.held.reactor().clone();
        let op = Op::start(reactor.exec(), async move {
            let mut guard = turn.socket().await;
            let socket = guard.as_mut().ok_or_else(crate::held::retired)?;
            serve_pair(events, socket).await
        });
        // SAFETY: `out` passed `out_ptr`.
        unsafe {
            write_out(
                out,
                into_handle(weida_zmq_monitor_serve_pair_op {
                    op,
                    _reactor: reactor,
                }),
            );
        }
        Ok(0)
    })
}

/// The readiness descriptor of a `serve_pair` op.
///
/// # Safety
///
/// `op` is NULL or a live op; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_monitor_serve_pair_op_fd(
    op: *const weida_zmq_monitor_serve_pair_op,
    out: *mut i64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_fd(op, out) }
}

/// Waits up to `timeout_ms` (R4) for the op to end, which it does when the
/// monitored socket is gone (0) or when the PAIR socket fails.
///
/// # Safety
///
/// `op` is NULL or a live op.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_monitor_serve_pair_op_wait(
    op: *const weida_zmq_monitor_serve_pair_op,
    timeout_ms: i64,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        unsafe { weida_c_core::op_wait(op, timeout_ms) }?;
        Ok(0)
    })
}

/// Releases a `serve_pair` op; one unfinished is aborted, which frees the
/// PAIR socket. NULL does nothing.
///
/// # Safety
///
/// `op` is NULL or a live op, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_monitor_serve_pair_op_drop(
    op: *mut weida_zmq_monitor_serve_pair_op,
) {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_drop(op) }
}

/// One connection-lifecycle event (`MonitorEvent`), read only.
pub struct weida_zmq_monitor_event {
    event: MonitorEvent,
    endpoint: CText,
    reason: CText,
}

impl weida_zmq_monitor_event {
    pub(crate) fn new(event: MonitorEvent) -> weida_zmq_monitor_event {
        weida_zmq_monitor_event {
            endpoint: CText::new(event.endpoint()),
            reason: CText::new(event.reason()),
            event,
        }
    }
}

/// `MonitorEvent::id`: the `WEIDA_ZMQ_EVENT_*` bit; 0 for NULL.
///
/// # Safety
///
/// `e` is NULL or a live event.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_monitor_event_id(e: *const weida_zmq_monitor_event) -> u16 {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || unsafe { borrow(e) }.map_or(0, |e| e.event.id()))
}

/// `MonitorEvent::endpoint`: the endpoint the event is about, as the
/// application named it; empty for `WEIDA_ZMQ_EVENT_MONITOR_STOPPED`.
///
/// # Safety
///
/// `e` is NULL or a live event; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_monitor_event_endpoint(
    e: *const weida_zmq_monitor_event,
    len_out: *mut usize,
) -> *const c_char {
    guard_ptr(|| {
        // SAFETY: forwarded from this function's contract.
        let Ok(e) = (unsafe { borrow(e) }) else {
            return std::ptr::null();
        };
        // SAFETY: `len_out` is NULL or writable by the contract.
        unsafe { text_out(Some(&e.endpoint), len_out) }
    })
}

/// `MonitorEvent::reason`: why it failed, for the events that are failures;
/// empty otherwise.
///
/// # Safety
///
/// `e` is NULL or a live event; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_monitor_event_reason(
    e: *const weida_zmq_monitor_event,
    len_out: *mut usize,
) -> *const c_char {
    guard_ptr(|| {
        // SAFETY: forwarded from this function's contract.
        let Ok(e) = (unsafe { borrow(e) }) else {
            return std::ptr::null();
        };
        // SAFETY: `len_out` is NULL or writable by the contract.
        unsafe { text_out(Some(&e.reason), len_out) }
    })
}

/// `MonitorEvent::value`: the reconnect interval in milliseconds for
/// `WEIDA_ZMQ_EVENT_CONNECT_RETRIED`, 0 elsewhere.
///
/// # Safety
///
/// `e` is NULL or a live event.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_monitor_event_value(e: *const weida_zmq_monitor_event) -> u32 {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || unsafe { borrow(e) }.map_or(0, |e| e.event.value()))
}

/// `MonitorEvent::encode`: the two-frame wire form `zmq_socket_monitor`
/// writes to its PAIR socket (the event id and the value, then the endpoint).
///
/// # Safety
///
/// `e` is NULL or a live event; `out` is NULL or writable. Release the result
/// with `weida_zmq_message_drop`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_monitor_event_encode(
    e: *const weida_zmq_monitor_event,
    out: *mut *mut weida_zmq_message,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let e = unsafe { borrow(e) }?;
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, into_handle(weida_zmq_message::of(e.event.encode()))) };
        Ok(0)
    })
}

/// `MonitorEvent::decode`: reads the two-frame form a monitor PAIR socket
/// delivers, which is how the zguide's Espresso recipe reads events. A message
/// that is not one is the library's refusal.
///
/// # Safety
///
/// `message` is NULL or a live message; `out` is NULL or writable. Release
/// the result with `weida_zmq_monitor_event_drop`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_monitor_event_decode(
    message: *const weida_zmq_message,
    out: *mut *mut weida_zmq_monitor_event,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let message = unsafe { borrow(message) }?.multipart()?;
        let event = MonitorEvent::decode(&message).map_err(crate::error::fail)?;
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, into_handle(weida_zmq_monitor_event::new(event))) };
        Ok(0)
    })
}

/// Releases an event. NULL does nothing.
///
/// # Safety
///
/// `e` is NULL or a live event, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_monitor_event_drop(e: *mut weida_zmq_monitor_event) {
    // SAFETY: forwarded from this function's contract.
    guard_void(|| drop(unsafe { release(e) }));
}
