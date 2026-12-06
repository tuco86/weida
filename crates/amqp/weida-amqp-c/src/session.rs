//! The session: `begin` and `end`, the two channel numberings, and the
//! windows (docs/c/amqp.md, "Sessions"; R3, R5).
//!
//! `Session::next_event` takes `&mut self`, so the session's handle keeps its
//! value in a `Held` (`src/held.rs`): the event take yields to every other
//! call, and an operation on the session takes the whole value for its
//! turn.

use std::ffi::{c_char, c_int};
use std::sync::Arc;

use weida_amqp_rs::session::{SessionEvent, SessionState};
use weida_amqp_rs::{Error, Session};
use weida_c_core::value::Builder;
use weida_c_core::{
    AsOp, Reactor, borrow, guard, guard_or, guard_void, into_handle, out_ptr, release, share,
    write_out,
};

use crate::condition::{condition_arg, weida_amqp_condition};
use crate::error::Amqp;
use crate::held::{Flight, Held, Holder};
use crate::link::weida_amqp_link;
use crate::op::{Op, op_drop, op_fd};
use crate::options::weida_amqp_link_options;
use crate::window::weida_amqp_windows;

fn start_event(mut holder: Holder<Session>) -> Flight<Option<SessionEvent>> {
    Box::pin(async move { holder.next_event().await })
}

/// An AMQP 1.0 session (`Session`): every call on it is thread-safe (R5). An
/// operation is an op (R3b) that takes the session for its turn; an accessor
/// answers at once, or `-WEIDA_AMQP_EAGAIN` while an operation runs; the
/// event take (`weida_amqp_session_next_event`) yields to both. Releasing the
/// last reference drops the Rust session, which keeps the connection open
/// while a link on it lives; end the session with `weida_amqp_session_end`
/// first.
pub struct weida_amqp_session {
    pub(crate) held: Held<Session, Option<SessionEvent>>,
    pub(crate) reactor: Reactor,
    outgoing_channel: u16,
}

impl weida_amqp_session {
    pub(crate) fn new(session: Session, reactor: Reactor) -> weida_amqp_session {
        weida_amqp_session {
            outgoing_channel: session.outgoing_channel(),
            held: Held::new(session, start_event),
            reactor,
        }
    }
}

/// Where a session is (`SessionState`): read only.
pub struct weida_amqp_session_state {
    value: SessionState,
    condition: Option<Arc<weida_amqp_condition>>,
}

impl weida_amqp_session_state {
    fn new(value: SessionState) -> weida_amqp_session_state {
        let condition = match &value {
            SessionState::Discarding(c) | SessionState::Ended(Some(c)) => {
                Some(Arc::new(weida_amqp_condition::new(c.clone())))
            }
            _ => None,
        };
        weida_amqp_session_state { value, condition }
    }
}

/// The one event a session has (`SessionEvent::Ended`): read only.
pub struct weida_amqp_session_event {
    condition: Option<Arc<weida_amqp_condition>>,
}

/// The pending operation of `weida_amqp_session_attach`.
pub struct weida_amqp_session_attach_op {
    op: Arc<Op<weida_amqp_rs::Link>>,
    #[allow(dead_code, reason = "the reactor lives as long as the op does (R13)")]
    reactor: Reactor,
}

impl AsOp for weida_amqp_session_attach_op {
    type Output = weida_amqp_rs::Link;
    type Lib = Amqp;
    fn op(&self) -> &Op<weida_amqp_rs::Link> {
        &self.op
    }
}

/// Attaches a link on the lowest free handle (`Session::attach`): the op
/// finishes once the answering `attach` has arrived, because until then
/// nothing is known about the terminus the peer created. A link whose name
/// and direction are already attached on the connection **steals** the
/// incumbent (Part 2 §2.6.1). `options` is copied now and validated by the
/// op (`LinkOptions::validate`). The session is the op's for as long as it
/// waits, up to the Rust library's attach timeout. Release the op with
/// `weida_amqp_session_attach_op_drop`.
///
/// # Safety
///
/// `session` is NULL or a live session; `options` is NULL or live link options; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_session_attach(
    session: *const weida_amqp_session,
    options: *const weida_amqp_link_options,

    out: *mut *mut weida_amqp_session_attach_op,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let (session, options) = unsafe { (borrow(session)?, borrow(options)?.get()) };
        let reactor = session.reactor.clone();
        let turn = session.held.turn();
        let op = Op::start(reactor.exec(), async move {
            let lease = session
                .held
                .lease(turn)
                .await
                .ok_or(Error::ConnectionGone)?;
            lease.attach(options).await
        });
        // SAFETY: `out` passed `out_ptr`.
        unsafe {
            write_out(
                out,
                into_handle(weida_amqp_session_attach_op { op, reactor }),
            )
        };
        Ok(0)
    })
}

/// The readiness descriptor of the op: readable once it finished (R11).
///
/// # Safety
///
/// `op` is NULL or a live op; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_session_attach_op_fd(
    op: *const weida_amqp_session_attach_op,
    out: *mut i64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_fd(op, out) }
}

/// Waits up to `timeout_ms` (R4) for the answering `attach` and writes the
/// link to `out_link`. A peer that answers with a null terminus has refused
/// the link: the link is returned and its state says so. Release the result
/// with `weida_amqp_link_drop`.
///
/// # Safety
///
/// `op` is NULL or a live op; the outputs are NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_session_attach_op_wait(
    op: *const weida_amqp_session_attach_op,
    timeout_ms: i64,
    out_link: *mut *mut weida_amqp_link,
) -> c_int {
    guard(|| {
        let out_link = out_ptr(out_link)?;
        // SAFETY: forwarded from this function's contract.
        let h = unsafe { borrow(op) }?;
        let v = h.op.wait(timeout_ms)?;
        // SAFETY: `out_link` passed `out_ptr`.
        unsafe {
            write_out(
                out_link,
                into_handle(weida_amqp_link::new(v, h.reactor.clone())),
            )
        };
        Ok(0)
    })
}

/// Releases the op, aborting an unfinished one. NULL does nothing.
///
/// # Safety
///
/// `op` is NULL or a live op, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_session_attach_op_drop(op: *mut weida_amqp_session_attach_op) {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_drop(op) }
}

/// The pending operation of `weida_amqp_session_flow`.
pub struct weida_amqp_session_flow_op {
    op: Arc<Op<()>>,
    #[allow(dead_code, reason = "the reactor lives as long as the op does (R13)")]
    reactor: Reactor,
}

impl AsOp for weida_amqp_session_flow_op {
    type Output = ();
    type Lib = Amqp;
    fn op(&self) -> &Op<()> {
        &self.op
    }
}

/// Sends a `flow` carrying the session's state, replenishing the incoming
/// window (`Session::flow`). A non-zero `echo` asks the peer for its own
/// state at its earliest convenience. Release the op with
/// `weida_amqp_session_flow_op_drop`.
///
/// # Safety
///
/// `session` is NULL or a live session; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_session_flow(
    session: *const weida_amqp_session,
    echo: c_int,

    out: *mut *mut weida_amqp_session_flow_op,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let session = unsafe { borrow(session) }?;
        let reactor = session.reactor.clone();
        let turn = session.held.turn();
        let op = Op::start(reactor.exec(), async move {
            let lease = session
                .held
                .lease(turn)
                .await
                .ok_or(Error::ConnectionGone)?;
            lease.flow(echo != 0).await
        });
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, into_handle(weida_amqp_session_flow_op { op, reactor })) };
        Ok(0)
    })
}

/// The readiness descriptor of the op: readable once it finished (R11).
///
/// # Safety
///
/// `op` is NULL or a live op; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_session_flow_op_fd(
    op: *const weida_amqp_session_flow_op,
    out: *mut i64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_fd(op, out) }
}

/// Waits up to `timeout_ms` (R4) for the operation: 0 when it succeeded, the
/// library's failure otherwise (`-WEIDA_AMQP_EAGAIN` when it has not finished
/// in time, which leaves the op running).
///
/// # Safety
///
/// `op` is NULL or a live op.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_session_flow_op_wait(
    op: *const weida_amqp_session_flow_op,
    timeout_ms: i64,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let h = unsafe { borrow(op) }?;
        h.op.wait(timeout_ms)?;
        Ok(0)
    })
}

/// Releases the op, aborting an unfinished one. NULL does nothing.
///
/// # Safety
///
/// `op` is NULL or a live op, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_session_flow_op_drop(op: *mut weida_amqp_session_flow_op) {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_drop(op) }
}

/// The pending operation of `weida_amqp_session_end`.
pub struct weida_amqp_session_end_op {
    op: Arc<Op<()>>,
    #[allow(dead_code, reason = "the reactor lives as long as the op does (R13)")]
    reactor: Reactor,
}

impl AsOp for weida_amqp_session_end_op {
    type Output = ();
    type Lib = Amqp;
    fn op(&self) -> &Op<()> {
        &self.op
    }
}

/// Ends the session (`Session::end`, `Session::end_with`): with an error
/// when `condition` is not NULL (its name, and `description` when that is
/// not NULL), without one when it is. After an error the session discards
/// incoming frames until the peer's `end`. Idempotent. Release the op with
/// `weida_amqp_session_end_op_drop`.
///
/// # Safety
///
/// `session` is NULL or a live session; `condition` and `description` are NULL or NUL-terminated strings; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_session_end(
    session: *const weida_amqp_session,
    condition: *const c_char,
    description: *const c_char,

    out: *mut *mut weida_amqp_session_end_op,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let session = unsafe { borrow(session) }?;
        // SAFETY: forwarded from this function's contract.
        let condition = unsafe { condition_arg(condition, description) }?;
        let reactor = session.reactor.clone();
        let turn = session.held.turn();
        let op = Op::start(reactor.exec(), async move {
            let lease = session
                .held
                .lease(turn)
                .await
                .ok_or(Error::ConnectionGone)?;
            lease.end_with(condition).await
        });
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, into_handle(weida_amqp_session_end_op { op, reactor })) };
        Ok(0)
    })
}

/// The readiness descriptor of the op: readable once it finished (R11).
///
/// # Safety
///
/// `op` is NULL or a live op; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_session_end_op_fd(
    op: *const weida_amqp_session_end_op,
    out: *mut i64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_fd(op, out) }
}

/// Waits up to `timeout_ms` (R4) for the operation: 0 when it succeeded, the
/// library's failure otherwise (`-WEIDA_AMQP_EAGAIN` when it has not finished
/// in time, which leaves the op running).
///
/// # Safety
///
/// `op` is NULL or a live op.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_session_end_op_wait(
    op: *const weida_amqp_session_end_op,
    timeout_ms: i64,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let h = unsafe { borrow(op) }?;
        h.op.wait(timeout_ms)?;
        Ok(0)
    })
}

/// Releases the op, aborting an unfinished one. NULL does nothing.
///
/// # Safety
///
/// `op` is NULL or a live op, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_session_end_op_drop(op: *mut weida_amqp_session_end_op) {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_drop(op) }
}

/// `Session::outgoing_channel`: the channel this session writes into the
/// frames it sends.
///
/// # Safety
///
/// `h` is NULL or a live session.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_session_outgoing_channel(h: *const weida_amqp_session) -> u16 {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || unsafe { borrow(h) }.map_or(0, |h| h.outgoing_channel))
}

/// `Session::incoming_channel`: the channel the peer writes into the frames
/// it sends: 1 and `*out` once the answering `begin` has arrived, 0 before;
/// `-WEIDA_AMQP_EAGAIN` while an operation of the session runs.
///
/// # Safety
///
/// `h` is NULL or a live session; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_session_incoming_channel(
    h: *const weida_amqp_session,
    out: *mut u16,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let h = unsafe { borrow(h) }?;
        match h.held.now(Session::incoming_channel)? {
            Some(channel) => {
                // SAFETY: `out` passed `out_ptr`.
                unsafe { write_out(out, channel) };
                Ok(1)
            }
            None => Ok(0),
        }
    })
}

/// Where the session is (`Session::state`) as a new state; `-WEIDA_AMQP_EAGAIN`
/// while an operation of the session runs. Release the result with
/// `weida_amqp_session_state_drop`.
///
/// # Safety
///
/// `h` is NULL or a live session; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_session_get_state(
    h: *const weida_amqp_session,
    out: *mut *mut weida_amqp_session_state,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let h = unsafe { borrow(h) }?;
        let state = h.held.now(Session::state)?;
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, into_handle(weida_amqp_session_state::new(state))) };
        Ok(0)
    })
}

/// A snapshot of the six flow-control variables (`Session::windows`) as a
/// new snapshot; `-WEIDA_AMQP_EAGAIN` while an operation of the session runs.
/// Release the result with `weida_amqp_windows_drop`.
///
/// # Safety
///
/// `h` is NULL or a live session; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_session_windows(
    h: *const weida_amqp_session,
    out: *mut *mut weida_amqp_windows,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let h = unsafe { borrow(h) }?;
        let windows = h.held.now(Session::windows)?;
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, into_handle(weida_amqp_windows::new(windows))) };
        Ok(0)
    })
}

/// Whether one more `transfer` frame may be sent without exceeding the
/// peer's incoming window (`Session::may_send`): 1 or 0;
/// `-WEIDA_AMQP_EAGAIN` while an operation of the session runs.
///
/// # Safety
///
/// `h` is NULL or a live session.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_session_may_send(h: *const weida_amqp_session) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let h = unsafe { borrow(h) }?;
        Ok(c_int::from(h.held.now(Session::may_send)?))
    })
}

/// The readiness descriptor of the session's event take (R11): readable from
/// a wake until a try returns `-WEIDA_AMQP_EAGAIN`. Asking for it starts the
/// take when none is in flight, so an event that arrived before the first
/// try raises it; asking never raises it by itself.
///
/// # Safety
///
/// `h` is NULL or a live session; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_session_events_fd(
    h: *const weida_amqp_session,
    out: *mut i64,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let h = unsafe { borrow(h) }?;
        let fd = h.held.fd()?;
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, fd) };
        Ok(0)
    })
}

/// Takes the next event (`Session::next_event`, try R3a) within `timeout_ms`
/// (R4): 0 and the event, or 0 and NULL once the session has ended and
/// everything queued was taken. `-WEIDA_AMQP_EAGAIN` when none came,
/// `-WEIDA_AMQP_ECLOSED` once the handle was dropped. The take yields to
/// every other call on the session and starts again on the next try;
/// nothing it received is lost. Release an event with
/// `weida_amqp_session_event_drop`.
///
/// # Safety
///
/// `h` is NULL or a live session; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_session_next_event(
    h: *const weida_amqp_session,
    timeout_ms: i64,
    out: *mut *mut weida_amqp_session_event,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let h = unsafe { borrow(h) }?;
        let event = h.held.take(timeout_ms)?;
        let event = event.map_or(std::ptr::null_mut(), |event| {
            let SessionEvent::Ended(condition) = event;
            into_handle(weida_amqp_session_event {
                condition: condition.map(|c| Arc::new(weida_amqp_condition::new(c))),
            })
        });
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, event) };
        Ok(0)
    })
}

/// `Session::is_usable` of the session's state: links may be attached and
/// transfers sent (`WEIDA_AMQP_SESSION_STATE_BEGUN`): 1 or 0.
///
/// # Safety
///
/// `h` is NULL or a live state.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_session_state_is_usable(
    h: *const weida_amqp_session_state,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || {
        unsafe { borrow(h) }.map_or(0, |h| c_int::from(h.value.is_usable()))
    })
}

/// `SessionState::is_discarding`: incoming frames are discarded rather than
/// acted upon (`WEIDA_AMQP_SESSION_STATE_DISCARDING`): 1 or 0.
///
/// # Safety
///
/// `h` is NULL or a live state.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_session_state_is_discarding(
    h: *const weida_amqp_session_state,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || {
        unsafe { borrow(h) }.map_or(0, |h| c_int::from(h.value.is_discarding()))
    })
}

/// The state's kind, a `WEIDA_AMQP_SESSION_STATE_*` constant; -1 for NULL.
///
/// # Safety
///
/// `h` is NULL or a live state.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_session_state_kind(
    h: *const weida_amqp_session_state,
) -> c_int {
    use crate::values::{
        WEIDA_AMQP_SESSION_STATE_BEGINNING, WEIDA_AMQP_SESSION_STATE_BEGUN,
        WEIDA_AMQP_SESSION_STATE_DISCARDING, WEIDA_AMQP_SESSION_STATE_ENDED,
        WEIDA_AMQP_SESSION_STATE_ENDING,
    };
    // SAFETY: forwarded from this function's contract.
    guard_or(-1, || {
        unsafe { borrow(h) }.map_or(-1, |h| match h.value {
            SessionState::Beginning => WEIDA_AMQP_SESSION_STATE_BEGINNING,
            SessionState::Begun => WEIDA_AMQP_SESSION_STATE_BEGUN,
            SessionState::Ending => WEIDA_AMQP_SESSION_STATE_ENDING,
            SessionState::Discarding(_) => WEIDA_AMQP_SESSION_STATE_DISCARDING,
            SessionState::Ended(_) => WEIDA_AMQP_SESSION_STATE_ENDED,
        })
    })
}

/// The condition of a `WEIDA_AMQP_SESSION_STATE_DISCARDING` state, or of an
/// `WEIDA_AMQP_SESSION_STATE_ENDED` one that carries one, as a new condition:
/// 1 and `*out`, 0 when there is none. Release the result with
/// `weida_amqp_condition_drop`.
///
/// # Safety
///
/// `h` is NULL or a live state; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_session_state_condition(
    h: *const weida_amqp_session_state,
    out: *mut *mut weida_amqp_condition,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let h = unsafe { borrow(h) }?;
        match &h.condition {
            Some(condition) => {
                // SAFETY: `out` passed `out_ptr`.
                unsafe { write_out(out, share(Arc::clone(condition))) };
                Ok(1)
            }
            None => Ok(0),
        }
    })
}

/// Releases a session state. NULL does nothing.
///
/// # Safety
///
/// `h` is NULL or a live session state, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_session_state_drop(h: *mut weida_amqp_session_state) {
    // SAFETY: forwarded from this function's contract.
    guard_void(|| drop(unsafe { release(h) }));
}

/// The event's kind, a `WEIDA_AMQP_SESSION_EVENT_*` constant (the only one
/// is `WEIDA_AMQP_SESSION_EVENT_ENDED`); -1 for NULL.
///
/// # Safety
///
/// `h` is NULL or a live event.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_session_event_kind(
    h: *const weida_amqp_session_event,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    guard_or(-1, || {
        unsafe { borrow(h) }.map_or(-1, |_| crate::values::WEIDA_AMQP_SESSION_EVENT_ENDED)
    })
}

/// The condition the session ended with, as a new condition: 1 and `*out`,
/// 0 when it ended without. It is the condition the peer's `end` carried,
/// or, for a session that ended with its connection, the connection's (the
/// closed state's condition; `amqp:connection:forced` with the reason for a
/// failed one). A condition this end gave `weida_amqp_session_end` is not
/// kept: the caller knows it. Release the result with
/// `weida_amqp_condition_drop`.
///
/// # Safety
///
/// `h` is NULL or a live event; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_session_event_condition(
    h: *const weida_amqp_session_event,
    out: *mut *mut weida_amqp_condition,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let h = unsafe { borrow(h) }?;
        match &h.condition {
            Some(condition) => {
                // SAFETY: `out` passed `out_ptr`.
                unsafe { write_out(out, share(Arc::clone(condition))) };
                Ok(1)
            }
            None => Ok(0),
        }
    })
}

/// Releases a session event. NULL does nothing.
///
/// # Safety
///
/// `h` is NULL or a live session event, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_session_event_drop(h: *mut weida_amqp_session_event) {
    // SAFETY: forwarded from this function's contract.
    guard_void(|| drop(unsafe { release(h) }));
}

/// Releases the caller's reference to a session: the event take ends (a wait
/// on it returns `-WEIDA_AMQP_ECLOSED`) and operations in flight go on. The
/// Rust session is dropped with the last reference. NULL does nothing.
///
/// # Safety
///
/// `h` is NULL or a live session, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_session_drop(h: *mut weida_amqp_session) {
    // SAFETY: forwarded from this function's contract.
    guard_void(|| {
        if let Some(h) = unsafe { release(h) } {
            h.held.close();
        }
    });
}

/// `UNMAPPED_CHANNEL_CONDITION`: the condition this client answers a frame
/// on an in-range but unmapped channel with (`amqp:not-allowed`). The string
/// is static.
///
/// # Safety
///
/// Always safe to call.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_unmapped_channel_condition() -> *const c_char {
    c"amqp:not-allowed".as_ptr()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_unmapped_channel_condition_is_the_rust_constant() {
        // SAFETY: always safe to call; the result is a static string.
        let text = unsafe { std::ffi::CStr::from_ptr(weida_amqp_unmapped_channel_condition()) };
        assert_eq!(
            text.to_str().expect("UTF-8"),
            weida_amqp_rs::session::UNMAPPED_CHANNEL_CONDITION
        );
    }
}
