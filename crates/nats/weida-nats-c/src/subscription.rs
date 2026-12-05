//! A subscription: `Subscription` as a try handle (docs/c/nats.md,
//! "Subscriptions"; R3a, R5, R11).

use std::collections::VecDeque;
use std::ffi::{c_char, c_int};
use std::future::poll_fn;
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll};

use weida_c_core::{
    CText, Lent, Reactor, Tried, borrow, guard, guard_ptr, guard_void, into_handle, out_ptr,
    release, text_out, write_out,
};
use weida_nats_rs::{Message, Refusal, Subscription};

use crate::error::Nats;
use crate::message::weida_nats_message;
use crate::refusal::weida_nats_refusal;

/// What a take of the subscription is: the next message, or an `UNSUB`. Both
/// need the `&mut Subscription` the handle lends to one take at a time.
#[derive(Clone, Copy)]
enum Want {
    Next,
    Unsubscribe(Option<u64>),
}

/// What a finished take brings back.
enum Taken {
    Message(Option<Message>),
    Unsubscribed,
    /// A wait for the next message that an `UNSUB` asked to give the
    /// subscription back.
    Cancelled,
}

/// What `Subscription::dropped` and `Subscription::refusal` said when the
/// subscription was last in hand.
struct Snapshot {
    dropped: u64,
    refusal: Option<Refusal>,
}

impl Snapshot {
    fn of(subscription: &Subscription) -> Snapshot {
        Snapshot {
            dropped: subscription.dropped(),
            refusal: subscription.refusal().cloned(),
        }
    }
}

/// The state behind the handle.
struct State {
    lent: Lent<Subscription, (Taken, Snapshot)>,
    /// Messages a take that was waiting for an `UNSUB` received on the way:
    /// the server had already written them, so they are still readable.
    stash: VecDeque<Message>,
    snapshot: Snapshot,
    /// Set by an `UNSUB` that finds a wait for the next message in flight:
    /// that wait ends and hands the subscription back, so the `UNSUB` is not
    /// stuck behind a message that may never come.
    cancel: Arc<AtomicBool>,
}

impl State {
    /// The subscription's own `dropped` and `refusal`: live while it is
    /// idle, as of the last take that began or finished while one is in
    /// flight (the subscription is the take's).
    fn snapshot(&mut self) -> &Snapshot {
        if let Some(subscription) = self.lent.idle() {
            self.snapshot = Snapshot::of(subscription);
        }
        &self.snapshot
    }

    /// Polls the take `want` to its end. A take of the other kind that was
    /// already in flight finishes first, and its result is kept where it
    /// belongs: a wait for a message is cancelled by an `UNSUB` and a message
    /// it had received goes to the stash, an `UNSUB` in flight is done.
    fn drive(&mut self, cx: &mut Context<'_>, want: Want) -> Poll<Taken> {
        if matches!(want, Want::Next)
            && let Some(message) = self.stash.pop_front()
        {
            return Poll::Ready(Taken::Message(Some(message)));
        }
        if matches!(want, Want::Unsubscribe(_)) {
            self.cancel.store(true, Ordering::Release);
        }
        loop {
            let cancel = Arc::clone(&self.cancel);
            let ready = std::task::ready!(self.lent.poll_take(cx, |subscription| {
                Box::pin(async move {
                    let mut subscription = subscription;
                    let taken = match want {
                        Want::Next => {
                            let mut next = pin!(subscription.next());
                            poll_fn(|cx| {
                                if cancel.load(Ordering::Acquire) {
                                    return Poll::Ready(Taken::Cancelled);
                                }
                                next.as_mut().poll(cx).map(Taken::Message)
                            })
                            .await
                        }
                        Want::Unsubscribe(None) => {
                            subscription.unsubscribe().await;
                            Taken::Unsubscribed
                        }
                        Want::Unsubscribe(Some(max)) => {
                            subscription.unsubscribe_after(max).await;
                            Taken::Unsubscribed
                        }
                    };
                    let snapshot = Snapshot::of(&subscription);
                    (subscription, (taken, snapshot))
                })
            }));
            let (taken, snapshot) = ready;
            self.snapshot = snapshot;
            match (want, taken) {
                (Want::Next, taken @ Taken::Message(_)) => return Poll::Ready(taken),
                (Want::Unsubscribe(_), taken @ Taken::Unsubscribed) => {
                    self.cancel.store(false, Ordering::Release);
                    return Poll::Ready(taken);
                }
                (Want::Unsubscribe(_), Taken::Message(Some(message))) => {
                    self.stash.push_back(message);
                }
                // A take that found the subscription ended: nothing to keep,
                // and the next take of any kind finds it ended too.
                (Want::Unsubscribe(_), Taken::Message(None) | Taken::Cancelled) => {}
                // An `UNSUB` that was in flight finished, or one that gave up
                // left its cancellation behind: either way this wait starts
                // afresh.
                (Want::Next, Taken::Unsubscribed | Taken::Cancelled) => {
                    self.cancel.store(false, Ordering::Release);
                }
            }
        }
    }
}

/// One subscription of a connection (`Subscription`), a try handle (R3a),
/// usable from any thread: concurrent callers serialise on its lock, and a
/// try that gives up leaves the take in flight, so nothing it received is
/// lost. Releasing it unsubscribes, as dropping a Rust `Subscription` does
/// (best effort, and the connection sweeps up after one that is lost).
pub struct weida_nats_subscription {
    tried: Tried<State, Nats>,
    sid: u64,
    subject: CText,
    queue_group: Option<CText>,
    _reactor: Reactor,
}

impl weida_nats_subscription {
    pub(crate) fn new(subscription: Subscription, reactor: Reactor) -> weida_nats_subscription {
        weida_nats_subscription {
            sid: subscription.sid(),
            subject: CText::new(subscription.subject()),
            queue_group: subscription.queue_group().map(CText::new),
            tried: Tried::new(State {
                snapshot: Snapshot::of(&subscription),
                lent: Lent::new(subscription),
                stash: VecDeque::new(),
                cancel: Arc::new(AtomicBool::new(false)),
            }),
            _reactor: reactor,
        }
    }
}

/// The readiness descriptor (R11): readable from a wake until a try returns
/// `-WEIDA_NATS_EAGAIN`. It is raised once when first asked for, so a message
/// that arrived before the first try is not missed: that first try may find
/// nothing (`-WEIDA_NATS_EAGAIN`), which is the stale wake R11 allows.
///
/// # Safety
///
/// `s` is NULL or a live subscription; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_subscription_fd(
    s: *const weida_nats_subscription,
    out: *mut i64,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let s = unsafe { borrow(s) }?;
        let fd = s.tried.fd()?;
        // A take that has not started registers no waker, so a first try is
        // what starts it.
        s.tried.wake();
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, fd) };
        Ok(0)
    })
}

/// Takes the next message (`Subscription::next`, and `try_next` at timeout
/// 0; try R3a) within `timeout_ms` (R4) and writes it to `out`: 0 and the
/// message, or 0 and NULL once the subscription has ended (unsubscribed, its
/// auto-unsubscribe count reached, refused by the server, or the connection
/// gone) and every message was taken. `-WEIDA_NATS_EAGAIN` when none came,
/// `-WEIDA_NATS_ECLOSED` once the handle was dropped. Release a message with
/// `weida_nats_message_drop`.
///
/// # Safety
///
/// `s` is NULL or a live subscription; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_subscription_next(
    s: *const weida_nats_subscription,
    timeout_ms: i64,
    out: *mut *mut weida_nats_message,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let s = unsafe { borrow(s) }?;
        let taken = s
            .tried
            .attempt(timeout_ms, |state, cx| state.drive(cx, Want::Next))?;
        let message = match taken {
            Taken::Message(Some(message)) => into_handle(weida_nats_message::new(message)),
            // Ended: `drive` never hands a wait for a message anything else.
            _ => std::ptr::null_mut(),
        };
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, message) };
        Ok(0)
    })
}

/// `Subscription::unsubscribe` (`UNSUB <sid>`; try R3a) within `timeout_ms`
/// (R4): removes the subscription now. It does not wait behind a
/// `weida_nats_subscription_next` in flight: that wait ends, and a `next`
/// blocked in another thread returns 0 and NULL, the end of the stream.
/// Messages the server had already written stay readable with
/// `weida_nats_subscription_next`, which then ends. Idempotent.
/// `-WEIDA_NATS_EAGAIN` when the connection's command queue had no room
/// within the timeout (the call resumes on the next try).
///
/// # Safety
///
/// `s` is NULL or a live subscription.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_subscription_unsubscribe(
    s: *const weida_nats_subscription,
    timeout_ms: i64,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let s = unsafe { borrow(s) }?;
        s.tried.attempt(timeout_ms, |state, cx| {
            state.drive(cx, Want::Unsubscribe(None))
        })?;
        Ok(0)
    })
}

/// `Subscription::unsubscribe_after` (`UNSUB <sid> <max_msgs>`; try R3a)
/// within `timeout_ms` (R4): removes the subscription once it has received
/// `max_msgs` messages **in total**, as the server counts them (a copy this
/// client had no room for counts too), so one that has had that many ends at
/// once. Otherwise as `weida_nats_subscription_unsubscribe`.
///
/// # Safety
///
/// `s` is NULL or a live subscription.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_subscription_unsubscribe_after(
    s: *const weida_nats_subscription,
    max_msgs: u64,
    timeout_ms: i64,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let s = unsafe { borrow(s) }?;
        s.tried.attempt(timeout_ms, |state, cx| {
            state.drive(cx, Want::Unsubscribe(Some(max_msgs)))
        })?;
        Ok(0)
    })
}

/// `Subscription::sid`: the `sid` this client chose, which every `MSG` of
/// the subscription carries. 0 and `*out` written.
///
/// # Safety
///
/// `s` is NULL or a live subscription; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_subscription_sid(
    s: *const weida_nats_subscription,
    out: *mut u64,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let s = unsafe { borrow(s) }?;
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, s.sid) };
        Ok(0)
    })
}

/// `Subscription::subject`: the subject or pattern this subscription asked
/// for (R7 string getter). NULL for NULL.
///
/// # Safety
///
/// `s` is NULL or a live subscription; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_subscription_subject(
    s: *const weida_nats_subscription,
    len_out: *mut usize,
) -> *const c_char {
    guard_ptr(|| {
        // SAFETY: forwarded from this function's contract.
        let Ok(s) = (unsafe { borrow(s) }) else {
            return std::ptr::null();
        };
        // SAFETY: forwarded from this function's contract; the text lives as
        // long as the handle.
        unsafe { text_out(Some(&s.subject), len_out) }
    })
}

/// `Subscription::queue_group`: the queue group this subscription joined
/// (R7 string getter); NULL when it joined none.
///
/// # Safety
///
/// `s` is NULL or a live subscription; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_subscription_queue_group(
    s: *const weida_nats_subscription,
    len_out: *mut usize,
) -> *const c_char {
    guard_ptr(|| {
        // SAFETY: forwarded from this function's contract.
        let Ok(s) = (unsafe { borrow(s) }) else {
            return std::ptr::null();
        };
        // SAFETY: forwarded from this function's contract; the text lives as
        // long as the handle.
        unsafe { text_out(s.queue_group.as_ref(), len_out) }
    })
}

/// `Subscription::dropped`: how many messages addressed to this subscription
/// were dropped because it could not take them (its queue was full, or the
/// connection already held `max_queued_bytes` of messages nobody had
/// collected). Live while no take is in flight; while one is, the count as
/// of the last take that began or finished, which is when a drop shows up
/// beside a message in practice.
///
/// # Safety
///
/// `s` is NULL or a live subscription; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_subscription_dropped(
    s: *const weida_nats_subscription,
    out: *mut u64,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let s = unsafe { borrow(s) }?;
        let dropped = s.tried.with(|state| state.snapshot().dropped)?;
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, dropped) };
        Ok(0)
    })
}

/// `Subscription::refusal`: the refusal that ended this subscription, where
/// the server refused it: 1 and a `weida_nats_refusal` in `*out`, 0 and NULL
/// for a subscription that was not refused. Live while no take is in flight;
/// while one is, as of the last take that began or finished, and a take of
/// the ended subscription finishes. Release the refusal with
/// `weida_nats_refusal_drop`.
///
/// # Safety
///
/// `s` is NULL or a live subscription; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_subscription_refusal(
    s: *const weida_nats_subscription,
    out: *mut *mut weida_nats_refusal,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let s = unsafe { borrow(s) }?;
        let refusal = s.tried.with(|state| {
            state
                .snapshot()
                .refusal
                .as_ref()
                .map(weida_nats_refusal::new)
        })?;
        let (handle, found) = match refusal {
            Some(refusal) => (into_handle(refusal), 1),
            None => (std::ptr::null_mut(), 0),
        };
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, handle) };
        Ok(found)
    })
}

/// Releases the subscription: it unsubscribes as dropping a Rust
/// `Subscription` does, and a wait on it returns `-WEIDA_NATS_ECLOSED`. NULL
/// does nothing.
///
/// # Safety
///
/// `s` is NULL or a live subscription, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_subscription_drop(s: *mut weida_nats_subscription) {
    guard_void(|| {
        // SAFETY: forwarded from this function's contract.
        if let Some(s) = unsafe { release(s) } {
            drop(s.tried.close());
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::machinery::WEIDA_NATS_EINVAL;

    /// A `Subscription` cannot be made without a connection, so what the
    /// unit tier can say is what a missing handle says; the take, the stash
    /// and the snapshot are `abi::` tests against the loopback server.
    #[test]
    fn the_calls_on_no_subscription_are_invalid_arguments() {
        let (mut m, mut n, mut len, mut fd) = (std::ptr::null_mut(), 0u64, 0usize, 0i64);
        let mut refusal = std::ptr::null_mut();
        // SAFETY: NULL is the case under test; the out-parameters are
        // writable.
        unsafe {
            assert_eq!(
                weida_nats_subscription_next(std::ptr::null(), 0, &mut m),
                -WEIDA_NATS_EINVAL
            );
            assert_eq!(
                weida_nats_subscription_unsubscribe(std::ptr::null(), 0),
                -WEIDA_NATS_EINVAL
            );
            assert_eq!(
                weida_nats_subscription_unsubscribe_after(std::ptr::null(), 1, 0),
                -WEIDA_NATS_EINVAL
            );
            assert_eq!(
                weida_nats_subscription_fd(std::ptr::null(), &mut fd),
                -WEIDA_NATS_EINVAL
            );
            assert_eq!(
                weida_nats_subscription_sid(std::ptr::null(), &mut n),
                -WEIDA_NATS_EINVAL
            );
            assert_eq!(
                weida_nats_subscription_dropped(std::ptr::null(), &mut n),
                -WEIDA_NATS_EINVAL
            );
            assert_eq!(
                weida_nats_subscription_refusal(std::ptr::null(), &mut refusal),
                -WEIDA_NATS_EINVAL
            );
            assert!(weida_nats_subscription_subject(std::ptr::null(), &mut len).is_null());
            assert!(weida_nats_subscription_queue_group(std::ptr::null(), &mut len).is_null());
            weida_nats_subscription_drop(std::ptr::null_mut());
        }
        assert!(m.is_null() && refusal.is_null());
    }
}
