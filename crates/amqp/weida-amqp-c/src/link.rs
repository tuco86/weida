//! The link: `attach` and `detach`, credit, send and receive, settlement
//! (docs/c/amqp.md, "Links"; R3, R5).
//!
//! `Link::next_event` and `Link::settled` take `&mut self`, so the link's
//! handle keeps its value in a `Held` (`src/held.rs`): the event take yields
//! to every other call, and an operation on the link takes the whole value
//! for its turn (a `send` that waits for credit holds the link until it
//! finishes or its op is released).

use std::ffi::{c_char, c_int};
use std::sync::Arc;
use std::time::{Duration, Instant};

use weida_amqp_codec::{ReceiverSettleMode, SenderSettleMode};
use weida_amqp_rs::link::{LinkEvent, LinkState, Negotiated};
use weida_amqp_rs::{Delivery, Error, Link};
use weida_c_core::value::Builder;
use weida_c_core::{
    AsOp, CText, Reactor, borrow, bytes, gave_up, guard, guard_or, guard_ptr, guard_void,
    into_handle, out_ptr, release, share, text_out, write_out,
};

use crate::condition::{condition_arg, weida_amqp_condition};
use crate::credit::weida_amqp_credit;
use crate::error::Amqp;
use crate::held::{Flight, Held, Holder};
use crate::message::{weida_amqp_delivery, weida_amqp_message, weida_amqp_sent};
use crate::op::{Op, op_drop, op_fd};
use crate::settlement::{weida_amqp_outcome, weida_amqp_unsettled};
use crate::terminus::{weida_amqp_source, weida_amqp_target};
use crate::values::{
    WEIDA_AMQP_LINK_EVENT_DELIVERY, WEIDA_AMQP_LINK_EVENT_DETACHED, WEIDA_AMQP_LINK_EVENT_FLOW,
    WEIDA_AMQP_LINK_EVENT_OUTCOME, WEIDA_AMQP_LINK_STATE_ATTACHED, WEIDA_AMQP_LINK_STATE_ATTACHING,
    WEIDA_AMQP_LINK_STATE_DETACHED, WEIDA_AMQP_LINK_STATE_DETACHING, role_wire,
};

fn start_event(mut holder: Holder<Link>) -> Flight<Option<LinkEvent>> {
    Box::pin(async move { holder.next_event().await })
}

/// An AMQP 1.0 link (`Link`): every call on it is thread-safe (R5). An
/// operation is an op (R3b) that takes the link for its turn, in the order the
/// operations were started; an accessor answers at once, or
/// `-WEIDA_AMQP_EAGAIN` while an operation runs; the event take
/// (`weida_amqp_link_next_event`) yields to both and starts again on the
/// next try. Releasing the last reference drops the Rust link, which keeps
/// the connection open while it lives; detach with
/// `weida_amqp_link_detach` first.
pub struct weida_amqp_link {
    pub(crate) held: Held<Link, Option<LinkEvent>>,
    pub(crate) reactor: Reactor,
    name: CText,
    role: weida_amqp_codec::Role,
    output_handle: u32,
}

impl weida_amqp_link {
    pub(crate) fn new(link: Link, reactor: Reactor) -> weida_amqp_link {
        weida_amqp_link {
            name: CText::new(link.name()),
            role: link.role(),
            output_handle: link.output_handle(),
            held: Held::new(link, start_event),
            reactor,
        }
    }
}

/// Where a link is (`LinkState`): read only.
pub struct weida_amqp_link_state {
    value: LinkState,
    condition: Option<Arc<weida_amqp_condition>>,
}

/// What the answering `attach` said (`Negotiated`): the settle modes actually
/// in force and the termini actually created. Read only; the answer is data
/// and not an acknowledgement, so read it rather than assume it.
pub struct weida_amqp_negotiated {
    value: Negotiated,
    texts: crate::texts::Texts,
}

/// What a link tells its reader (`LinkEvent`): read only.
pub struct weida_amqp_link_event {
    kind: c_int,
    delivery: Option<Arc<weida_amqp_delivery>>,
    outcome: Option<(u32, Arc<weida_amqp_outcome>, bool)>,
    credit: Option<Arc<weida_amqp_credit>>,
    condition: Option<Arc<weida_amqp_condition>>,
}

impl weida_amqp_link_event {
    fn new(event: LinkEvent) -> weida_amqp_link_event {
        let mut out = weida_amqp_link_event {
            kind: 0,
            delivery: None,
            outcome: None,
            credit: None,
            condition: None,
        };
        match event {
            LinkEvent::Delivery(delivery) => {
                out.kind = WEIDA_AMQP_LINK_EVENT_DELIVERY;
                out.delivery = Some(Arc::new(weida_amqp_delivery::new(delivery)));
            }
            LinkEvent::Outcome {
                delivery_id,
                outcome,
                settled,
            } => {
                out.kind = WEIDA_AMQP_LINK_EVENT_OUTCOME;
                out.outcome = Some((
                    delivery_id,
                    Arc::new(weida_amqp_outcome::new(outcome)),
                    settled,
                ));
            }
            LinkEvent::Flow(credit) => {
                out.kind = WEIDA_AMQP_LINK_EVENT_FLOW;
                out.credit = Some(Arc::new(weida_amqp_credit::new(credit)));
            }
            LinkEvent::Detached(condition) => {
                out.kind = WEIDA_AMQP_LINK_EVENT_DETACHED;
                out.condition = condition.map(|c| Arc::new(weida_amqp_condition::new(c)));
            }
        }
        out
    }
}

/// The pending operation of `weida_amqp_link_grant_credit`.
pub struct weida_amqp_link_grant_credit_op {
    op: Arc<Op<()>>,
    #[allow(dead_code, reason = "the reactor lives as long as the op does (R13)")]
    reactor: Reactor,
}

impl AsOp for weida_amqp_link_grant_credit_op {
    type Output = ();
    type Lib = Amqp;
    fn op(&self) -> &Op<()> {
        &self.op
    }
}

/// A **receiver**: grants credit for `credit` more messages
/// (`Link::grant_credit`). Sets rather than adds: what goes on the wire is
/// the absolute limit, so granting 10 twice grants 10. A grant the link's
/// unsettled map could not hold is `-WEIDA_AMQP_ECONFIGURATION`, a sender's
/// link is too. Release the op with `weida_amqp_link_grant_credit_op_drop`.
///
/// # Safety
///
/// `link` is NULL or a live link; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_link_grant_credit(
    link: *const weida_amqp_link,
    credit: u32,

    out: *mut *mut weida_amqp_link_grant_credit_op,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let link = unsafe { borrow(link) }?;
        let reactor = link.reactor.clone();
        let turn = link.held.turn();
        let op = Op::start(reactor.exec(), async move {
            let lease = link.held.lease(turn).await.ok_or(Error::ConnectionGone)?;
            lease.grant_credit(credit).await
        });
        // SAFETY: `out` passed `out_ptr`.
        unsafe {
            write_out(
                out,
                into_handle(weida_amqp_link_grant_credit_op { op, reactor }),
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
pub unsafe extern "C" fn weida_amqp_link_grant_credit_op_fd(
    op: *const weida_amqp_link_grant_credit_op,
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
pub unsafe extern "C" fn weida_amqp_link_grant_credit_op_wait(
    op: *const weida_amqp_link_grant_credit_op,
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
pub unsafe extern "C" fn weida_amqp_link_grant_credit_op_drop(
    op: *mut weida_amqp_link_grant_credit_op,
) {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_drop(op) }
}

/// The pending operation of `weida_amqp_link_drain`.
pub struct weida_amqp_link_drain_op {
    op: Arc<Op<()>>,
    #[allow(dead_code, reason = "the reactor lives as long as the op does (R13)")]
    reactor: Reactor,
}

impl AsOp for weida_amqp_link_drain_op {
    type Output = ();
    type Lib = Amqp;
    fn op(&self) -> &Op<()> {
        &self.op
    }
}

/// A **receiver**: asks the sender to drain (`Link::drain`): credit reaching
/// zero with no delivery in between means there was nothing to get, which is
/// what a get-with-timeout is built from. Release the op with
/// `weida_amqp_link_drain_op_drop`.
///
/// # Safety
///
/// `link` is NULL or a live link; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_link_drain(
    link: *const weida_amqp_link,

    out: *mut *mut weida_amqp_link_drain_op,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let link = unsafe { borrow(link) }?;
        let reactor = link.reactor.clone();
        let turn = link.held.turn();
        let op = Op::start(reactor.exec(), async move {
            let lease = link.held.lease(turn).await.ok_or(Error::ConnectionGone)?;
            lease.drain().await
        });
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, into_handle(weida_amqp_link_drain_op { op, reactor })) };
        Ok(0)
    })
}

/// The readiness descriptor of the op: readable once it finished (R11).
///
/// # Safety
///
/// `op` is NULL or a live op; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_link_drain_op_fd(
    op: *const weida_amqp_link_drain_op,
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
pub unsafe extern "C" fn weida_amqp_link_drain_op_wait(
    op: *const weida_amqp_link_drain_op,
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
pub unsafe extern "C" fn weida_amqp_link_drain_op_drop(op: *mut weida_amqp_link_drain_op) {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_drop(op) }
}

/// The pending operation of `weida_amqp_link_stop`.
pub struct weida_amqp_link_stop_op {
    op: Arc<Op<()>>,
    #[allow(dead_code, reason = "the reactor lives as long as the op does (R13)")]
    reactor: Reactor,
}

impl AsOp for weida_amqp_link_stop_op {
    type Output = ();
    type Lib = Amqp;
    fn op(&self) -> &Op<()> {
        &self.op
    }
}

/// A **receiver**: stops the link with `flow(link-credit=0, echo=true)`
/// (`Link::stop`): the echoed `flow` is the marker after which no further
/// transfer comes. Release the op with `weida_amqp_link_stop_op_drop`.
///
/// # Safety
///
/// `link` is NULL or a live link; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_link_stop(
    link: *const weida_amqp_link,

    out: *mut *mut weida_amqp_link_stop_op,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let link = unsafe { borrow(link) }?;
        let reactor = link.reactor.clone();
        let turn = link.held.turn();
        let op = Op::start(reactor.exec(), async move {
            let lease = link.held.lease(turn).await.ok_or(Error::ConnectionGone)?;
            lease.stop().await
        });
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, into_handle(weida_amqp_link_stop_op { op, reactor })) };
        Ok(0)
    })
}

/// The readiness descriptor of the op: readable once it finished (R11).
///
/// # Safety
///
/// `op` is NULL or a live op; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_link_stop_op_fd(
    op: *const weida_amqp_link_stop_op,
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
pub unsafe extern "C" fn weida_amqp_link_stop_op_wait(
    op: *const weida_amqp_link_stop_op,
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
pub unsafe extern "C" fn weida_amqp_link_stop_op_drop(op: *mut weida_amqp_link_stop_op) {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_drop(op) }
}

/// The pending operation of `weida_amqp_link_replenish_session_window`.
pub struct weida_amqp_link_replenish_session_window_op {
    op: Arc<Op<()>>,
    #[allow(dead_code, reason = "the reactor lives as long as the op does (R13)")]
    reactor: Reactor,
}

impl AsOp for weida_amqp_link_replenish_session_window_op {
    type Output = ();
    type Lib = Amqp;
    fn op(&self) -> &Op<()> {
        &self.op
    }
}

/// A **receiver**: restores the session's incoming window and tells the peer
/// (`Link::replenish_session_window`): a receiver that granted link credit
/// but never replenished the window would stall its sender with credit in
/// hand. Release the op with
/// `weida_amqp_link_replenish_session_window_op_drop`.
///
/// # Safety
///
/// `link` is NULL or a live link; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_link_replenish_session_window(
    link: *const weida_amqp_link,

    out: *mut *mut weida_amqp_link_replenish_session_window_op,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let link = unsafe { borrow(link) }?;
        let reactor = link.reactor.clone();
        let turn = link.held.turn();
        let op = Op::start(reactor.exec(), async move {
            let lease = link.held.lease(turn).await.ok_or(Error::ConnectionGone)?;
            lease.replenish_session_window().await
        });
        // SAFETY: `out` passed `out_ptr`.
        unsafe {
            write_out(
                out,
                into_handle(weida_amqp_link_replenish_session_window_op { op, reactor }),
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
pub unsafe extern "C" fn weida_amqp_link_replenish_session_window_op_fd(
    op: *const weida_amqp_link_replenish_session_window_op,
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
pub unsafe extern "C" fn weida_amqp_link_replenish_session_window_op_wait(
    op: *const weida_amqp_link_replenish_session_window_op,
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
pub unsafe extern "C" fn weida_amqp_link_replenish_session_window_op_drop(
    op: *mut weida_amqp_link_replenish_session_window_op,
) {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_drop(op) }
}

/// The pending operation of `weida_amqp_link_accept`.
pub struct weida_amqp_link_accept_op {
    op: Arc<Op<()>>,
    #[allow(dead_code, reason = "the reactor lives as long as the op does (R13)")]
    reactor: Reactor,
}

impl AsOp for weida_amqp_link_accept_op {
    type Output = ();
    type Lib = Amqp;
    fn op(&self) -> &Op<()> {
        &self.op
    }
}

/// A **receiver**: accepts a delivery (`Link::accept`): the message was
/// processed and the sender may retire it. Release the op with
/// `weida_amqp_link_accept_op_drop`.
///
/// # Safety
///
/// `link` is NULL or a live link; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_link_accept(
    link: *const weida_amqp_link,
    delivery_id: u32,

    out: *mut *mut weida_amqp_link_accept_op,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let link = unsafe { borrow(link) }?;
        let reactor = link.reactor.clone();
        let turn = link.held.turn();
        let op = Op::start(reactor.exec(), async move {
            let lease = link.held.lease(turn).await.ok_or(Error::ConnectionGone)?;
            lease.accept(delivery_id).await
        });
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, into_handle(weida_amqp_link_accept_op { op, reactor })) };
        Ok(0)
    })
}

/// The readiness descriptor of the op: readable once it finished (R11).
///
/// # Safety
///
/// `op` is NULL or a live op; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_link_accept_op_fd(
    op: *const weida_amqp_link_accept_op,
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
pub unsafe extern "C" fn weida_amqp_link_accept_op_wait(
    op: *const weida_amqp_link_accept_op,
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
pub unsafe extern "C" fn weida_amqp_link_accept_op_drop(op: *mut weida_amqp_link_accept_op) {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_drop(op) }
}

/// The pending operation of `weida_amqp_link_reject`.
pub struct weida_amqp_link_reject_op {
    op: Arc<Op<()>>,
    #[allow(dead_code, reason = "the reactor lives as long as the op does (R13)")]
    reactor: Reactor,
}

impl AsOp for weida_amqp_link_reject_op {
    type Output = ();
    type Lib = Amqp;
    fn op(&self) -> &Op<()> {
        &self.op
    }
}

/// A **receiver**: rejects a delivery as invalid and unprocessable
/// (`Link::reject`), with an error when `condition` is not NULL (its name,
/// and `description` when that is not NULL). The node will not redeliver it
/// and `delivery-count` goes up. Release the op with
/// `weida_amqp_link_reject_op_drop`.
///
/// # Safety
///
/// `link` is NULL or a live link; `condition` and `description` are NULL or NUL-terminated strings; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_link_reject(
    link: *const weida_amqp_link,
    delivery_id: u32,
    condition: *const c_char,
    description: *const c_char,

    out: *mut *mut weida_amqp_link_reject_op,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let link = unsafe { borrow(link) }?;
        // SAFETY: forwarded from this function's contract.
        let condition = unsafe { condition_arg(condition, description) }?;
        let reactor = link.reactor.clone();
        let turn = link.held.turn();
        let op = Op::start(reactor.exec(), async move {
            let lease = link.held.lease(turn).await.ok_or(Error::ConnectionGone)?;
            lease.reject(delivery_id, condition).await
        });
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, into_handle(weida_amqp_link_reject_op { op, reactor })) };
        Ok(0)
    })
}

/// The readiness descriptor of the op: readable once it finished (R11).
///
/// # Safety
///
/// `op` is NULL or a live op; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_link_reject_op_fd(
    op: *const weida_amqp_link_reject_op,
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
pub unsafe extern "C" fn weida_amqp_link_reject_op_wait(
    op: *const weida_amqp_link_reject_op,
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
pub unsafe extern "C" fn weida_amqp_link_reject_op_drop(op: *mut weida_amqp_link_reject_op) {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_drop(op) }
}

/// The pending operation of `weida_amqp_link_release`.
pub struct weida_amqp_link_release_op {
    op: Arc<Op<()>>,
    #[allow(dead_code, reason = "the reactor lives as long as the op does (R13)")]
    reactor: Reactor,
}

impl AsOp for weida_amqp_link_release_op {
    type Output = ();
    type Lib = Amqp;
    fn op(&self) -> &Op<()> {
        &self.op
    }
}

/// A **receiver**: releases a delivery, unchanged and available again
/// (`Link::release`): `delivery-count` is not incremented. Release the op
/// with `weida_amqp_link_release_op_drop`.
///
/// # Safety
///
/// `link` is NULL or a live link; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_link_release(
    link: *const weida_amqp_link,
    delivery_id: u32,

    out: *mut *mut weida_amqp_link_release_op,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let link = unsafe { borrow(link) }?;
        let reactor = link.reactor.clone();
        let turn = link.held.turn();
        let op = Op::start(reactor.exec(), async move {
            let lease = link.held.lease(turn).await.ok_or(Error::ConnectionGone)?;
            lease.release(delivery_id).await
        });
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, into_handle(weida_amqp_link_release_op { op, reactor })) };
        Ok(0)
    })
}

/// The readiness descriptor of the op: readable once it finished (R11).
///
/// # Safety
///
/// `op` is NULL or a live op; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_link_release_op_fd(
    op: *const weida_amqp_link_release_op,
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
pub unsafe extern "C" fn weida_amqp_link_release_op_wait(
    op: *const weida_amqp_link_release_op,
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
pub unsafe extern "C" fn weida_amqp_link_release_op_drop(op: *mut weida_amqp_link_release_op) {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_drop(op) }
}

/// The pending operation of `weida_amqp_link_modify`.
pub struct weida_amqp_link_modify_op {
    op: Arc<Op<()>>,
    #[allow(dead_code, reason = "the reactor lives as long as the op does (R13)")]
    reactor: Reactor,
}

impl AsOp for weida_amqp_link_modify_op {
    type Output = ();
    type Lib = Amqp;
    fn op(&self) -> &Op<()> {
        &self.op
    }
}

/// A **receiver**: makes a delivery available again, with a note
/// (`Link::modify`). `delivery_failed` and `undeliverable_here` are 1 or 0,
/// or none for a negative value: the specification gives them no defaults.
/// Release the op with `weida_amqp_link_modify_op_drop`.
///
/// # Safety
///
/// `link` is NULL or a live link; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_link_modify(
    link: *const weida_amqp_link,
    delivery_id: u32,
    delivery_failed: c_int,
    undeliverable_here: c_int,

    out: *mut *mut weida_amqp_link_modify_op,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let link = unsafe { borrow(link) }?;
        let flag = |v: c_int| (v >= 0).then_some(v != 0);
        let (delivery_failed, undeliverable_here) =
            (flag(delivery_failed), flag(undeliverable_here));
        let reactor = link.reactor.clone();
        let turn = link.held.turn();
        let op = Op::start(reactor.exec(), async move {
            let lease = link.held.lease(turn).await.ok_or(Error::ConnectionGone)?;
            lease
                .modify(delivery_id, delivery_failed, undeliverable_here)
                .await
        });
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, into_handle(weida_amqp_link_modify_op { op, reactor })) };
        Ok(0)
    })
}

/// The readiness descriptor of the op: readable once it finished (R11).
///
/// # Safety
///
/// `op` is NULL or a live op; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_link_modify_op_fd(
    op: *const weida_amqp_link_modify_op,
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
pub unsafe extern "C" fn weida_amqp_link_modify_op_wait(
    op: *const weida_amqp_link_modify_op,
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
pub unsafe extern "C" fn weida_amqp_link_modify_op_drop(op: *mut weida_amqp_link_modify_op) {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_drop(op) }
}

/// The pending operation of `weida_amqp_link_settle`.
pub struct weida_amqp_link_settle_op {
    op: Arc<Op<()>>,
    #[allow(dead_code, reason = "the reactor lives as long as the op does (R13)")]
    reactor: Reactor,
}

impl AsOp for weida_amqp_link_settle_op {
    type Output = ();
    type Lib = Amqp;
    fn op(&self) -> &Op<()> {
        &self.op
    }
}

/// Settles every delivery this end holds in `first..=last` with one
/// `disposition` carrying `outcome` (`Link::settle`); deliveries in the range
/// that this end no longer holds are simply not there (idempotent). `outcome`
/// is copied now. Release the op with `weida_amqp_link_settle_op_drop`.
///
/// # Safety
///
/// `link` is NULL or a live link; `outcome` is NULL or a live outcome; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_link_settle(
    link: *const weida_amqp_link,
    first: u32,
    last: u32,
    outcome: *const weida_amqp_outcome,

    out: *mut *mut weida_amqp_link_settle_op,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let (link, outcome) = unsafe { (borrow(link)?, borrow(outcome)?.get()) };
        let reactor = link.reactor.clone();
        let turn = link.held.turn();
        let op = Op::start(reactor.exec(), async move {
            let lease = link.held.lease(turn).await.ok_or(Error::ConnectionGone)?;
            lease.settle(first, last, &outcome).await
        });
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, into_handle(weida_amqp_link_settle_op { op, reactor })) };
        Ok(0)
    })
}

/// The readiness descriptor of the op: readable once it finished (R11).
///
/// # Safety
///
/// `op` is NULL or a live op; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_link_settle_op_fd(
    op: *const weida_amqp_link_settle_op,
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
pub unsafe extern "C" fn weida_amqp_link_settle_op_wait(
    op: *const weida_amqp_link_settle_op,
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
pub unsafe extern "C" fn weida_amqp_link_settle_op_drop(op: *mut weida_amqp_link_settle_op) {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_drop(op) }
}

/// The pending operation of `weida_amqp_link_settled`.
pub struct weida_amqp_link_settled_op {
    op: Arc<Op<weida_amqp_rs::Outcome>>,
    #[allow(dead_code, reason = "the reactor lives as long as the op does (R13)")]
    reactor: Reactor,
}

impl AsOp for weida_amqp_link_settled_op {
    type Output = weida_amqp_rs::Outcome;
    type Lib = Amqp;
    fn op(&self) -> &Op<weida_amqp_rs::Outcome> {
        &self.op
    }
}

/// The outcome of one delivery this end sent, waited for
/// (`Link::settled`): the op finishes when the delivery is settled at both
/// ends, which is the only point at which the answer cannot change. Taking
/// it frees the delivery's place in the unsettled map. A delivery that was
/// settled on send, already settled or never sent from here is
/// `-WEIDA_AMQP_ECONFIGURATION`. Release the op with
/// `weida_amqp_link_settled_op_drop`.
///
/// # Safety
///
/// `link` is NULL or a live link; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_link_settled(
    link: *const weida_amqp_link,
    delivery_id: u32,

    out: *mut *mut weida_amqp_link_settled_op,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let link = unsafe { borrow(link) }?;
        let reactor = link.reactor.clone();
        let turn = link.held.turn();
        let op = Op::start(reactor.exec(), async move {
            let mut lease = link.held.lease(turn).await.ok_or(Error::ConnectionGone)?;
            lease.settled(delivery_id).await
        });
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, into_handle(weida_amqp_link_settled_op { op, reactor })) };
        Ok(0)
    })
}

/// The readiness descriptor of the op: readable once it finished (R11).
///
/// # Safety
///
/// `op` is NULL or a live op; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_link_settled_op_fd(
    op: *const weida_amqp_link_settled_op,
    out: *mut i64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_fd(op, out) }
}

/// Waits up to `timeout_ms` (R4) for the outcome and writes it to
/// `out_outcome`. Release it with `weida_amqp_outcome_drop`.
///
/// # Safety
///
/// `op` is NULL or a live op; the outputs are NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_link_settled_op_wait(
    op: *const weida_amqp_link_settled_op,
    timeout_ms: i64,
    out_outcome: *mut *mut weida_amqp_outcome,
) -> c_int {
    guard(|| {
        let out_outcome = out_ptr(out_outcome)?;
        // SAFETY: forwarded from this function's contract.
        let h = unsafe { borrow(op) }?;
        let v = h.op.wait(timeout_ms)?;
        // SAFETY: `out_outcome` passed `out_ptr`.
        unsafe { write_out(out_outcome, into_handle(weida_amqp_outcome::new(v))) };
        Ok(0)
    })
}

/// Releases the op, aborting an unfinished one. NULL does nothing.
///
/// # Safety
///
/// `op` is NULL or a live op, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_link_settled_op_drop(op: *mut weida_amqp_link_settled_op) {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_drop(op) }
}

/// The pending operation of `weida_amqp_link_send`.
pub struct weida_amqp_link_send_op {
    op: Arc<Op<weida_amqp_rs::Sent>>,
    #[allow(dead_code, reason = "the reactor lives as long as the op does (R13)")]
    reactor: Reactor,
}

impl AsOp for weida_amqp_link_send_op {
    type Output = weida_amqp_rs::Sent;
    type Lib = Amqp;
    fn op(&self) -> &Op<weida_amqp_rs::Sent> {
        &self.op
    }
}

/// A **sender**: sends one message (`Link::send`), stalling until link
/// credit and the session window permit it. `message` is copied now. The
/// link is the op's for as long as it waits for credit: release the op to
/// give up, which aborts the send before its first frame leaves. The result
/// says what went out; the delivery's outcome comes through
/// `weida_amqp_link_settled` or the `WEIDA_AMQP_LINK_EVENT_OUTCOME` event.
/// Release the op with `weida_amqp_link_send_op_drop`.
///
/// # Safety
///
/// `link` is NULL or a live link; `message` is NULL or a live message; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_link_send(
    link: *const weida_amqp_link,
    message: *const weida_amqp_message,

    out: *mut *mut weida_amqp_link_send_op,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let (link, message) = unsafe { (borrow(link)?, borrow(message)?.get()) };
        let reactor = link.reactor.clone();
        let turn = link.held.turn();
        let op = Op::start(reactor.exec(), async move {
            let lease = link.held.lease(turn).await.ok_or(Error::ConnectionGone)?;
            lease.send(&message.to_message()).await
        });
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, into_handle(weida_amqp_link_send_op { op, reactor })) };
        Ok(0)
    })
}

/// The readiness descriptor of the op: readable once it finished (R11).
///
/// # Safety
///
/// `op` is NULL or a live op; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_link_send_op_fd(
    op: *const weida_amqp_link_send_op,
    out: *mut i64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_fd(op, out) }
}

/// Waits up to `timeout_ms` (R4) for the send and writes what it learned to
/// `out_sent`. Release it with `weida_amqp_sent_drop`.
///
/// # Safety
///
/// `op` is NULL or a live op; the outputs are NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_link_send_op_wait(
    op: *const weida_amqp_link_send_op,
    timeout_ms: i64,
    out_sent: *mut *mut weida_amqp_sent,
) -> c_int {
    guard(|| {
        let out_sent = out_ptr(out_sent)?;
        // SAFETY: forwarded from this function's contract.
        let h = unsafe { borrow(op) }?;
        let v = h.op.wait(timeout_ms)?;
        // SAFETY: `out_sent` passed `out_ptr`.
        unsafe { write_out(out_sent, into_handle(weida_amqp_sent::new(v))) };
        Ok(0)
    })
}

/// Releases the op, aborting an unfinished one. NULL does nothing.
///
/// # Safety
///
/// `op` is NULL or a live op, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_link_send_op_drop(op: *mut weida_amqp_link_send_op) {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_drop(op) }
}

/// The pending operation of `weida_amqp_link_send_payload`.
pub struct weida_amqp_link_send_payload_op {
    op: Arc<Op<weida_amqp_rs::Sent>>,
    #[allow(dead_code, reason = "the reactor lives as long as the op does (R13)")]
    reactor: Reactor,
}

impl AsOp for weida_amqp_link_send_payload_op {
    type Output = weida_amqp_rs::Sent;
    type Lib = Amqp;
    fn op(&self) -> &Op<weida_amqp_rs::Sent> {
        &self.op
    }
}

/// A **sender**: sends already-encoded message sections
/// (`Link::send_payload`): the octets are not re-parsed, so a forwarder that
/// received them passes them on unchanged. `payload` is copied now. As
/// `weida_amqp_link_send`. Release the op with
/// `weida_amqp_link_send_payload_op_drop`.
///
/// # Safety
///
/// `link` is NULL or a live link; `payload` is NULL (only with `len == 0`) or `len` readable bytes; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_link_send_payload(
    link: *const weida_amqp_link,
    payload: *const u8,
    len: usize,

    out: *mut *mut weida_amqp_link_send_payload_op,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let (link, payload) = unsafe { (borrow(link)?, bytes(payload, len)?.to_vec()) };
        let reactor = link.reactor.clone();
        let turn = link.held.turn();
        let op = Op::start(reactor.exec(), async move {
            let lease = link.held.lease(turn).await.ok_or(Error::ConnectionGone)?;
            lease.send_payload(&payload).await
        });
        // SAFETY: `out` passed `out_ptr`.
        unsafe {
            write_out(
                out,
                into_handle(weida_amqp_link_send_payload_op { op, reactor }),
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
pub unsafe extern "C" fn weida_amqp_link_send_payload_op_fd(
    op: *const weida_amqp_link_send_payload_op,
    out: *mut i64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_fd(op, out) }
}

/// Waits up to `timeout_ms` (R4) for the send and writes what it learned to
/// `out_sent`. Release it with `weida_amqp_sent_drop`.
///
/// # Safety
///
/// `op` is NULL or a live op; the outputs are NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_link_send_payload_op_wait(
    op: *const weida_amqp_link_send_payload_op,
    timeout_ms: i64,
    out_sent: *mut *mut weida_amqp_sent,
) -> c_int {
    guard(|| {
        let out_sent = out_ptr(out_sent)?;
        // SAFETY: forwarded from this function's contract.
        let h = unsafe { borrow(op) }?;
        let v = h.op.wait(timeout_ms)?;
        // SAFETY: `out_sent` passed `out_ptr`.
        unsafe { write_out(out_sent, into_handle(weida_amqp_sent::new(v))) };
        Ok(0)
    })
}

/// Releases the op, aborting an unfinished one. NULL does nothing.
///
/// # Safety
///
/// `op` is NULL or a live op, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_link_send_payload_op_drop(
    op: *mut weida_amqp_link_send_payload_op,
) {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_drop(op) }
}

/// The pending operation of `weida_amqp_link_detach`.
pub struct weida_amqp_link_detach_op {
    op: Arc<Op<()>>,
    #[allow(dead_code, reason = "the reactor lives as long as the op does (R13)")]
    reactor: Reactor,
}

impl AsOp for weida_amqp_link_detach_op {
    type Output = ();
    type Lib = Amqp;
    fn op(&self) -> &Op<()> {
        &self.op
    }
}

/// Detaches the link (`Link::detach` is `closed` non-zero and no condition;
/// `Link::detach_with` the rest), destroying the endpoint at both ends.
/// `condition` (with `description`) detaches with an error: such an endpoint
/// is destroyed and its handle is never reused for the life of the session.
/// A zero `closed` detaches without closing (the link may be resumed in the
/// terms of the protocol, which this library does not do). Idempotent. Release
/// the op with `weida_amqp_link_detach_op_drop`.
///
/// # Safety
///
/// `link` is NULL or a live link; `condition` and `description` are NULL or NUL-terminated strings; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_link_detach(
    link: *const weida_amqp_link,
    closed: c_int,
    condition: *const c_char,
    description: *const c_char,

    out: *mut *mut weida_amqp_link_detach_op,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let link = unsafe { borrow(link) }?;
        // SAFETY: forwarded from this function's contract.
        let condition = unsafe { condition_arg(condition, description) }?;
        let closed = closed != 0;
        let reactor = link.reactor.clone();
        let turn = link.held.turn();
        let op = Op::start(reactor.exec(), async move {
            let lease = link.held.lease(turn).await.ok_or(Error::ConnectionGone)?;
            lease.detach_with(closed, condition).await
        });
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, into_handle(weida_amqp_link_detach_op { op, reactor })) };
        Ok(0)
    })
}

/// The readiness descriptor of the op: readable once it finished (R11).
///
/// # Safety
///
/// `op` is NULL or a live op; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_link_detach_op_fd(
    op: *const weida_amqp_link_detach_op,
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
pub unsafe extern "C" fn weida_amqp_link_detach_op_wait(
    op: *const weida_amqp_link_detach_op,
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
pub unsafe extern "C" fn weida_amqp_link_detach_op_drop(op: *mut weida_amqp_link_detach_op) {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_drop(op) }
}

/// The link's name, its identity between the two containers (`Link::name`;
/// R7 string getter). Valid until the handle is dropped; NULL for NULL.
///
/// # Safety
///
/// `h` is NULL or a live link; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_link_name(
    h: *const weida_amqp_link,
    len_out: *mut usize,
) -> *const c_char {
    guard_ptr(|| {
        // SAFETY: forwarded from this function's contract.
        let Ok(h) = (unsafe { borrow(h) }) else {
            return std::ptr::null();
        };
        // SAFETY: forwarded from this function's contract; the text lives
        // as long as the handle.
        unsafe { text_out(Some(&h.name), len_out) }
    })
}

/// Which end of the link this is (`Link::role`), a `WEIDA_AMQP_ROLE_*`
/// constant; -1 for NULL.
///
/// # Safety
///
/// `h` is NULL or a live link.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_link_role(h: *const weida_amqp_link) -> c_int {
    // SAFETY: forwarded from this function's contract.
    guard_or(-1, || {
        unsafe { borrow(h) }.map_or(-1, |h| role_wire(h.role))
    })
}

/// `Link::output_handle`: the number this end writes into every frame it sends; 0 for NULL.
///
/// # Safety
///
/// `h` is NULL or a live link.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_link_output_handle(h: *const weida_amqp_link) -> u32 {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || unsafe { borrow(h) }.map_or(0, |h| h.output_handle))
}

/// `Link::input_handle`: the number the peer writes into every frame it
/// sends: 1 and `*out` once the answering `attach` has arrived, 0 before;
/// `-WEIDA_AMQP_EAGAIN` while an operation of the link runs.
///
/// # Safety
///
/// `h` is NULL or a live link; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_link_input_handle(
    h: *const weida_amqp_link,
    out: *mut u32,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let h = unsafe { borrow(h) }?;
        match h.held.now(Link::input_handle)? {
            Some(handle) => {
                // SAFETY: `out` passed `out_ptr`.
                unsafe { write_out(out, handle) };
                Ok(1)
            }
            None => Ok(0),
        }
    })
}

/// Where the link is (`Link::state`) as a new state; `-WEIDA_AMQP_EAGAIN`
/// while an operation of the link runs. Release the result with
/// `weida_amqp_link_state_drop`.
///
/// # Safety
///
/// `h` is NULL or a live link; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_link_get_state(
    h: *const weida_amqp_link,
    out: *mut *mut weida_amqp_link_state,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let h = unsafe { borrow(h) }?;
        let value = h.held.now(Link::state)?;
        let condition = match &value {
            LinkState::Detached(Some(c)) => Some(Arc::new(weida_amqp_condition::new(c.clone()))),
            _ => None,
        };
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, into_handle(weida_amqp_link_state { value, condition })) };
        Ok(0)
    })
}

/// What the answering `attach` said (`Link::negotiated`): 1 and `*out` once it
/// arrived, 0 before; `-WEIDA_AMQP_EAGAIN` while an operation of the link
/// runs. Release the result with `weida_amqp_negotiated_drop`.
///
/// # Safety
///
/// `h` is NULL or a live link; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_link_negotiated(
    h: *const weida_amqp_link,
    out: *mut *mut weida_amqp_negotiated,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let h = unsafe { borrow(h) }?;
        match h.held.now(Link::negotiated)? {
            Some(value) => {
                // SAFETY: `out` passed `out_ptr`.
                unsafe {
                    write_out(
                        out,
                        into_handle(weida_amqp_negotiated {
                            value,
                            texts: crate::texts::Texts::default(),
                        }),
                    )
                };
                Ok(1)
            }
            None => Ok(0),
        }
    })
}

/// The source the peer says is in place (`Link::remote_source`) as a new
/// source: 1 and `*out`, or 0 when the answering `attach` has not arrived or
/// the peer refused to provide a terminus (a null source in the answer, after
/// which it detaches); `-WEIDA_AMQP_EAGAIN` while an operation of the link
/// runs. Release the result with `weida_amqp_source_drop`.
///
/// # Safety
///
/// `h` is NULL or a live link; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_link_remote_source(
    h: *const weida_amqp_link,
    out: *mut *mut weida_amqp_source,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let h = unsafe { borrow(h) }?;
        match h.held.now(Link::remote_source)? {
            Some(source) => {
                // SAFETY: `out` passed `out_ptr`.
                unsafe { write_out(out, into_handle(weida_amqp_source::new(source))) };
                Ok(1)
            }
            None => Ok(0),
        }
    })
}

/// The target the peer says is in place (`Link::remote_target`), as
/// `weida_amqp_link_remote_source`. Release the result with
/// `weida_amqp_target_drop`.
///
/// # Safety
///
/// `h` is NULL or a live link; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_link_remote_target(
    h: *const weida_amqp_link,
    out: *mut *mut weida_amqp_target,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let h = unsafe { borrow(h) }?;
        match h.held.now(Link::remote_target)? {
            Some(target) => {
                // SAFETY: `out` passed `out_ptr`.
                unsafe { write_out(out, into_handle(weida_amqp_target::new(target))) };
                Ok(1)
            }
            None => Ok(0),
        }
    })
}

/// This link's credit state (`Link::credit`) as a new snapshot;
/// `-WEIDA_AMQP_EAGAIN` while an operation of the link runs. Release the
/// result with `weida_amqp_credit_drop`.
///
/// # Safety
///
/// `h` is NULL or a live link; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_link_credit(
    h: *const weida_amqp_link,
    out: *mut *mut weida_amqp_credit,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let h = unsafe { borrow(h) }?;
        let credit = h.held.now(Link::credit)?;
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, into_handle(weida_amqp_credit::new(credit))) };
        Ok(0)
    })
}

/// Whether a message could go out right now (`Link::may_send`): the link is
/// attached, it has credit and the session window has room for a frame: 1 or
/// 0; `-WEIDA_AMQP_EAGAIN` while an operation of the link runs.
///
/// # Safety
///
/// `h` is NULL or a live link.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_link_may_send(h: *const weida_amqp_link) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let h = unsafe { borrow(h) }?;
        Ok(c_int::from(h.held.now(Link::may_send)?))
    })
}

/// The deliveries this end still holds state for (`Link::unsettled`), in
/// delivery-id order, as a new list; `-WEIDA_AMQP_EAGAIN` while an operation
/// of the link runs. Empty means nothing is outstanding in either
/// direction. Release the result with `weida_amqp_unsettled_drop`.
///
/// # Safety
///
/// `h` is NULL or a live link; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_link_unsettled(
    h: *const weida_amqp_link,
    out: *mut *mut weida_amqp_unsettled,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let h = unsafe { borrow(h) }?;
        let pending = h.held.now(Link::unsettled)?;
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, into_handle(weida_amqp_unsettled::new(pending))) };
        Ok(0)
    })
}

/// The readiness descriptor of the link's event take (R11): readable from a
/// wake until a try returns `-WEIDA_AMQP_EAGAIN`. Asking for it starts the
/// take when none is in flight, so an event that arrived before the first
/// try raises it; asking never raises it by itself. It serves
/// `weida_amqp_link_next_event` and `weida_amqp_link_next_delivery` alike.
///
/// # Safety
///
/// `h` is NULL or a live link; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_link_events_fd(
    h: *const weida_amqp_link,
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

/// Takes the next event (`Link::next_event`, try R3a) within `timeout_ms`
/// (R4): 0 and the event, or 0 and NULL once the link has detached and
/// everything queued was taken. `-WEIDA_AMQP_EAGAIN` when none came,
/// `-WEIDA_AMQP_ECLOSED` once the handle was dropped. Reading the final
/// outcome of a delivery this end sent is what takes it: its place in the
/// unsettled map is free for the next one. The take yields to every other
/// call on the link and starts again on the next try; nothing it received is
/// lost. Release an event with `weida_amqp_link_event_drop`.
///
/// # Safety
///
/// `h` is NULL or a live link; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_link_next_event(
    h: *const weida_amqp_link,
    timeout_ms: i64,
    out: *mut *mut weida_amqp_link_event,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let h = unsafe { borrow(h) }?;
        let event = h.held.take(timeout_ms)?;
        let event = event.map_or(std::ptr::null_mut(), |e| {
            into_handle(weida_amqp_link_event::new(e))
        });
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, event) };
        Ok(0)
    })
}

/// Takes the next whole message (`Link::next_delivery`, try R3a) within
/// `timeout_ms` (R4), skipping the events that are not one (they are taken
/// and dropped, as the Rust call does): 0 and the delivery, or 0 and NULL
/// once the link detached before another arrived. A caller that needs to tell
/// "nothing to get" from "link gone" reads `weida_amqp_link_next_event`
/// instead. `-WEIDA_AMQP_EAGAIN` when none came, `-WEIDA_AMQP_ECLOSED` once
/// the handle was dropped. Release the delivery with
/// `weida_amqp_delivery_drop`.
///
/// # Safety
///
/// `h` is NULL or a live link; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_link_next_delivery(
    h: *const weida_amqp_link,
    timeout_ms: i64,
    out: *mut *mut weida_amqp_delivery,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let h = unsafe { borrow(h) }?;
        let delivery = next_delivery(&h, timeout_ms)?;
        let delivery = delivery.map_or(std::ptr::null_mut(), |d| {
            into_handle(weida_amqp_delivery::new(d))
        });
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, delivery) };
        Ok(0)
    })
}

/// The loop of `Link::next_delivery` over the event take, within the
/// timeout as a whole.
fn next_delivery(h: &weida_amqp_link, timeout_ms: i64) -> Result<Option<Delivery>, c_int> {
    let deadline = u64::try_from(timeout_ms)
        .ok()
        .filter(|ms| *ms > 0)
        .and_then(|ms| Instant::now().checked_add(Duration::from_millis(ms)));
    loop {
        let left = match (timeout_ms, deadline) {
            (ms, _) if ms <= 0 => ms,
            (_, Some(deadline)) => {
                let left = deadline.saturating_duration_since(Instant::now());
                if left.is_zero() {
                    return Err(gave_up());
                }
                i64::try_from(left.as_millis().max(1)).unwrap_or(i64::MAX)
            }
            (_, None) => -1,
        };
        match h.held.take(left)? {
            Some(LinkEvent::Delivery(delivery)) => return Ok(Some(delivery)),
            Some(LinkEvent::Detached(_)) | None => return Ok(None),
            Some(LinkEvent::Flow(_) | LinkEvent::Outcome { .. }) => {}
        }
    }
}

/// Releases the caller's reference to a link: the event take ends (a wait on
/// it returns `-WEIDA_AMQP_ECLOSED`) and operations in flight go on. The
/// Rust link is dropped with the last reference. NULL does nothing.
///
/// # Safety
///
/// `h` is NULL or a live link, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_link_drop(h: *mut weida_amqp_link) {
    // SAFETY: forwarded from this function's contract.
    guard_void(|| {
        if let Some(h) = unsafe { release(h) } {
            h.held.close();
        }
    });
}

/// The state's kind, a `WEIDA_AMQP_LINK_STATE_*` constant; -1 for NULL.
///
/// # Safety
///
/// `h` is NULL or a live state.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_link_state_kind(h: *const weida_amqp_link_state) -> c_int {
    // SAFETY: forwarded from this function's contract.
    guard_or(-1, || {
        unsafe { borrow(h) }.map_or(-1, |h| match h.value {
            LinkState::Attaching => WEIDA_AMQP_LINK_STATE_ATTACHING,
            LinkState::Attached => WEIDA_AMQP_LINK_STATE_ATTACHED,
            LinkState::Detaching => WEIDA_AMQP_LINK_STATE_DETACHING,
            LinkState::Detached(_) => WEIDA_AMQP_LINK_STATE_DETACHED,
        })
    })
}

/// `LinkState::is_usable`: whether deliveries may flow (1 or 0); 0 for NULL.
///
/// # Safety
///
/// `h` is NULL or a live state.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_link_state_is_usable(h: *const weida_amqp_link_state) -> c_int {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || {
        unsafe { borrow(h) }.map_or(0, |h| c_int::from(h.value.is_usable()))
    })
}

/// The condition either end gave when the link detached, as a new
/// condition: 1 and `*out`, 0 when there is none. Release the result with
/// `weida_amqp_condition_drop`.
///
/// # Safety
///
/// `h` is NULL or a live state; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_link_state_condition(
    h: *const weida_amqp_link_state,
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

/// Releases a link state. NULL does nothing.
///
/// # Safety
///
/// `h` is NULL or a live link state, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_link_state_drop(h: *mut weida_amqp_link_state) {
    // SAFETY: forwarded from this function's contract.
    guard_void(|| drop(unsafe { release(h) }));
}

/// `Negotiated::snd_settle_mode`: how the sender settles, a
/// `WEIDA_AMQP_SND_SETTLE_MODE_*` constant; -1 for NULL.
///
/// # Safety
///
/// `h` is NULL or a live handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_negotiated_snd_settle_mode(
    h: *const weida_amqp_negotiated,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    guard_or(-1, || {
        unsafe { borrow(h) }.map_or(-1, |h| {
            c_int::from(match h.value.snd_settle_mode {
                SenderSettleMode::Unsettled => 0u8,
                SenderSettleMode::Settled => 1,
                SenderSettleMode::Mixed => 2,
            })
        })
    })
}

/// `Negotiated::rcv_settle_mode`: when the receiver settles, a
/// `WEIDA_AMQP_RCV_SETTLE_MODE_*` constant; -1 for NULL. The field worth
/// checking: a peer that cannot honour `second` says `first` here, and a
/// caller that did not read it believes it has a guarantee it does not have.
///
/// # Safety
///
/// `h` is NULL or a live handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_negotiated_rcv_settle_mode(
    h: *const weida_amqp_negotiated,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    guard_or(-1, || {
        unsafe { borrow(h) }.map_or(-1, |h| {
            c_int::from(match h.value.rcv_settle_mode {
                ReceiverSettleMode::First => 0u8,
                ReceiverSettleMode::Second => 1,
            })
        })
    })
}

/// `Negotiated::remote_source`: the source the peer says is in place, as a
/// new source: 1 and `*out`, 0 when the peer refused to provide one.
/// Release the result with `weida_amqp_source_drop`.
///
/// # Safety
///
/// `h` is NULL or a live handle; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_negotiated_remote_source(
    h: *const weida_amqp_negotiated,
    out: *mut *mut weida_amqp_source,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let h = unsafe { borrow(h) }?;
        match &h.value.remote_source {
            Some(source) => {
                // SAFETY: `out` passed `out_ptr`.
                unsafe { write_out(out, into_handle(weida_amqp_source::new(source.clone()))) };
                Ok(1)
            }
            None => Ok(0),
        }
    })
}

/// `Negotiated::remote_target`: the target the peer says is in place, as
/// `weida_amqp_negotiated_remote_source`. Release the result with
/// `weida_amqp_target_drop`.
///
/// # Safety
///
/// `h` is NULL or a live handle; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_negotiated_remote_target(
    h: *const weida_amqp_negotiated,
    out: *mut *mut weida_amqp_target,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let h = unsafe { borrow(h) }?;
        match &h.value.remote_target {
            Some(target) => {
                // SAFETY: `out` passed `out_ptr`.
                unsafe { write_out(out, into_handle(weida_amqp_target::new(target.clone()))) };
                Ok(1)
            }
            None => Ok(0),
        }
    })
}

/// `Negotiated::remote_max_message_size`: the peer's limit; -1 when it is
/// unset or zero (no limit) and for NULL.
///
/// # Safety
///
/// `h` is NULL or a live handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_negotiated_remote_max_message_size(
    h: *const weida_amqp_negotiated,
) -> i64 {
    // SAFETY: forwarded from this function's contract.
    guard_or(-1, || {
        unsafe { borrow(h) }.map_or(-1, |h| match h.value.remote_max_message_size {
            None | Some(0) => -1,
            Some(n) => i64::try_from(n).unwrap_or(i64::MAX),
        })
    })
}

/// How many capabilities the peer offered
/// (`Negotiated::remote_offered_capabilities`); 0 for NULL.
///
/// # Safety
///
/// `h` is NULL or a live handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_negotiated_remote_offered_capability_count(
    h: *const weida_amqp_negotiated,
) -> usize {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || {
        unsafe { borrow(h) }.map_or(0, |h| h.value.remote_offered_capabilities.len())
    })
}

/// The `index`th capability the peer offered, as text (R7 string getter,
/// NUL-terminated); NULL past the end. Valid until the handle is dropped.
///
/// # Safety
///
/// `h` is NULL or a live handle; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_negotiated_remote_offered_capability_at(
    h: *const weida_amqp_negotiated,
    index: usize,
    len_out: *mut usize,
) -> *const c_char {
    guard_ptr(|| {
        // SAFETY: forwarded from this function's contract.
        let Ok(h) = (unsafe { borrow(h) }) else {
            // SAFETY: forwarded from this function's contract.
            return unsafe { crate::texts::Texts::none(len_out) };
        };
        let Some(text) = h.value.remote_offered_capabilities.get(index) else {
            // SAFETY: forwarded from this function's contract.
            return unsafe { crate::texts::Texts::none(len_out) };
        };
        // SAFETY: forwarded from this function's contract.
        unsafe { h.texts.get(text.as_bytes(), len_out) }
    })
}

/// Releases a handle. NULL does nothing.
///
/// # Safety
///
/// `h` is NULL or a live handle, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_negotiated_drop(h: *mut weida_amqp_negotiated) {
    // SAFETY: forwarded from this function's contract.
    guard_void(|| drop(unsafe { release(h) }));
}

/// The event's kind, a `WEIDA_AMQP_LINK_EVENT_*` constant; -1 for NULL.
///
/// # Safety
///
/// `h` is NULL or a live event.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_link_event_kind(h: *const weida_amqp_link_event) -> c_int {
    // SAFETY: forwarded from this function's contract.
    guard_or(-1, || unsafe { borrow(h) }.map_or(-1, |h| h.kind))
}

/// The delivery of a `WEIDA_AMQP_LINK_EVENT_DELIVERY` event as a handle shared
/// with the event: 1 and `*out`, 0 for another kind. Release the result with
/// `weida_amqp_delivery_drop`.
///
/// # Safety
///
/// `h` is NULL or a live event; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_link_event_delivery(
    h: *const weida_amqp_link_event,
    out: *mut *mut weida_amqp_delivery,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let h = unsafe { borrow(h) }?;
        match &h.delivery {
            Some(delivery) => {
                // SAFETY: `out` passed `out_ptr`.
                unsafe { write_out(out, share(Arc::clone(delivery))) };
                Ok(1)
            }
            None => Ok(0),
        }
    })
}

/// The delivery a `WEIDA_AMQP_LINK_EVENT_OUTCOME` event is about: 1 and
/// `*delivery_id_out`, `*outcome_out` (an outcome shared with the event;
/// release it with `weida_amqp_outcome_drop`) and `*settled_out` (1 when the
/// delivery is now settled at both ends, 0 for a provisional answer under
/// `rcv-settle-mode=second`); 0 for another kind.
///
/// # Safety
///
/// `h` is NULL or a live event; the outputs are NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_link_event_outcome(
    h: *const weida_amqp_link_event,
    delivery_id_out: *mut u32,
    outcome_out: *mut *mut weida_amqp_outcome,
    settled_out: *mut c_int,
) -> c_int {
    guard(|| {
        let (delivery_id_out, outcome_out, settled_out) = (
            out_ptr(delivery_id_out)?,
            out_ptr(outcome_out)?,
            out_ptr(settled_out)?,
        );
        // SAFETY: forwarded from this function's contract.
        let h = unsafe { borrow(h) }?;
        match &h.outcome {
            Some((delivery_id, outcome, settled)) => {
                // SAFETY: the outputs passed `out_ptr`.
                unsafe {
                    write_out(delivery_id_out, *delivery_id);
                    write_out(outcome_out, share(Arc::clone(outcome)));
                    write_out(settled_out, c_int::from(*settled));
                }
                Ok(1)
            }
            None => Ok(0),
        }
    })
}

/// The credit a `WEIDA_AMQP_LINK_EVENT_FLOW` event reports, as a snapshot
/// shared with the event: 1 and `*out`, 0 for another kind. Release the
/// result with `weida_amqp_credit_drop`.
///
/// # Safety
///
/// `h` is NULL or a live event; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_link_event_credit(
    h: *const weida_amqp_link_event,
    out: *mut *mut weida_amqp_credit,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let h = unsafe { borrow(h) }?;
        match &h.credit {
            Some(credit) => {
                // SAFETY: `out` passed `out_ptr`.
                unsafe { write_out(out, share(Arc::clone(credit))) };
                Ok(1)
            }
            None => Ok(0),
        }
    })
}

/// The condition of a `WEIDA_AMQP_LINK_EVENT_DETACHED` event, as a condition
/// shared with the event: 1 and `*out` when either end gave one, 0 when it
/// detached without. Release the result with `weida_amqp_condition_drop`.
///
/// # Safety
///
/// `h` is NULL or a live event; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_link_event_condition(
    h: *const weida_amqp_link_event,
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

/// Releases a link event. NULL does nothing.
///
/// # Safety
///
/// `h` is NULL or a live link event, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_link_event_drop(h: *mut weida_amqp_link_event) {
    // SAFETY: forwarded from this function's contract.
    guard_void(|| drop(unsafe { release(h) }));
}
