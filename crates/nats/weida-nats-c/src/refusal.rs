//! What the server refuses and keeps the connection after: `Refusal` as a
//! read-only handle and `Refusals` as a try handle (docs/c/nats.md,
//! "Refusals"; R3a, R5, R11).

use std::ffi::{c_char, c_int};

use weida_c_core::{
    CText, Lent, Reactor, Tried, borrow, guard, guard_or, guard_ptr, guard_void, into_handle,
    out_ptr, release, text_out, write_out,
};
use weida_nats_rs::{Refusal, RefusalKind, Refusals};

use crate::error::Nats;
use crate::values::{
    WEIDA_NATS_REFUSAL_INVALID_SUBJECT, WEIDA_NATS_REFUSAL_PERMISSION_VIOLATION,
    WEIDA_NATS_REFUSAL_SUBSCRIPTION_LIMIT, WEIDA_NATS_REFUSAL_UNKNOWN,
};

/// The wire value of a refusal kind; `RefusalKind` is non-exhaustive.
pub(crate) fn kind_wire(kind: RefusalKind) -> c_int {
    match kind {
        RefusalKind::PermissionViolation => WEIDA_NATS_REFUSAL_PERMISSION_VIOLATION,
        RefusalKind::InvalidSubject => WEIDA_NATS_REFUSAL_INVALID_SUBJECT,
        RefusalKind::SubscriptionLimit => WEIDA_NATS_REFUSAL_SUBSCRIPTION_LIMIT,
        _ => WEIDA_NATS_REFUSAL_UNKNOWN,
    }
}

/// An `-ERR` the server sent and kept the connection open after
/// (`Refusal`), read only.
pub struct weida_nats_refusal {
    kind: c_int,
    subject: Option<CText>,
    reason: CText,
}

impl weida_nats_refusal {
    pub(crate) fn new(refusal: &Refusal) -> weida_nats_refusal {
        weida_nats_refusal {
            kind: kind_wire(refusal.kind),
            subject: refusal.subject.as_deref().map(CText::new),
            reason: CText::new(refusal.reason.as_str()),
        }
    }
}

/// `Refusal::kind`, a `WEIDA_NATS_REFUSAL_*` constant (`WEIDA_NATS_REFUSAL_UNKNOWN`
/// for a kind a later version adds); -2 for NULL.
///
/// # Safety
///
/// `r` is NULL or a live refusal.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_refusal_kind(r: *const weida_nats_refusal) -> c_int {
    // SAFETY: forwarded from this function's contract.
    guard_or(-2, || unsafe { borrow(r) }.map_or(-2, |r| r.kind))
}

/// `Refusal::subject`: the subject the server named, where its sentence
/// names one this client can read back (R7 string getter); NULL otherwise.
///
/// # Safety
///
/// `r` is NULL or a live refusal; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_refusal_subject(
    r: *const weida_nats_refusal,
    len_out: *mut usize,
) -> *const c_char {
    guard_ptr(|| {
        // SAFETY: forwarded from this function's contract.
        let Ok(r) = (unsafe { borrow(r) }) else {
            return std::ptr::null();
        };
        // SAFETY: forwarded from this function's contract; the text lives as
        // long as the handle.
        unsafe { text_out(r.subject.as_ref(), len_out) }
    })
}

/// `Refusal::reason`: the server's own sentence, without the quotes that
/// delimit it on the wire (R7 string getter).
///
/// # Safety
///
/// `r` is NULL or a live refusal; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_refusal_reason(
    r: *const weida_nats_refusal,
    len_out: *mut usize,
) -> *const c_char {
    guard_ptr(|| {
        // SAFETY: forwarded from this function's contract.
        let Ok(r) = (unsafe { borrow(r) }) else {
            return std::ptr::null();
        };
        // SAFETY: forwarded from this function's contract; the text lives as
        // long as the handle.
        unsafe { text_out(Some(&r.reason), len_out) }
    })
}

/// Releases a refusal. NULL does nothing.
///
/// # Safety
///
/// `r` is NULL or a live refusal, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_refusal_drop(r: *mut weida_nats_refusal) {
    // SAFETY: forwarded from this function's contract.
    guard_void(|| drop(unsafe { release(r) }));
}

/// The state behind the handle: the reader, idle or lent to a take, and what
/// `Refusals::lost` said when it last could be asked.
struct State {
    lent: Lent<Refusals, (Option<Refusal>, u64)>,
    lost: u64,
}

impl State {
    /// `Refusals::lost`: live while the reader is idle, as of the last take
    /// that finished while one is in flight (the reader is the take's).
    fn lost(&mut self) -> u64 {
        if let Some(refusals) = self.lent.idle() {
            self.lost = refusals.lost();
        }
        self.lost
    }
}

/// The refusals of one connection (`Refusals`), a try handle (R3a), usable
/// from any thread: concurrent callers serialise on its lock, and a try that
/// gives up leaves the take in flight, so nothing it received is lost. What
/// the connection keeps for a reader that falls behind is bounded by
/// `refusal_queue`; `weida_nats_refusals_lost` counts what was let go.
pub struct weida_nats_refusals {
    tried: Tried<State, Nats>,
    _reactor: Reactor,
}

impl weida_nats_refusals {
    pub(crate) fn new(refusals: Refusals, reactor: Reactor) -> weida_nats_refusals {
        weida_nats_refusals {
            tried: Tried::new(State {
                lost: refusals.lost(),
                lent: Lent::new(refusals),
            }),
            _reactor: reactor,
        }
    }
}

/// The readiness descriptor (R11): readable from a wake until a try returns
/// `-WEIDA_NATS_EAGAIN`. It is raised once when first asked for, so a
/// refusal that arrived before the first try is not missed: that first try
/// may find nothing (`-WEIDA_NATS_EAGAIN`), which is the stale wake R11
/// allows.
///
/// # Safety
///
/// `r` is NULL or live refusals; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_refusals_fd(
    r: *const weida_nats_refusals,
    out: *mut i64,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let r = unsafe { borrow(r) }?;
        let fd = r.tried.fd()?;
        // A take that has not started registers no waker, so a first try is
        // what starts it.
        r.tried.wake();
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, fd) };
        Ok(0)
    })
}

/// Takes the next refusal (`Refusals::next`, and `try_next` at timeout 0; try
/// R3a) within `timeout_ms` (R4) and writes it to `out`: 0 and the refusal,
/// or 0 and NULL once the connection has ended and every refusal sent before
/// it was taken. `-WEIDA_NATS_EAGAIN` when none came, `-WEIDA_NATS_ECLOSED`
/// once the handle was dropped. Release a refusal with
/// `weida_nats_refusal_drop`.
///
/// # Safety
///
/// `r` is NULL or live refusals; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_refusals_next(
    r: *const weida_nats_refusals,
    timeout_ms: i64,
    out: *mut *mut weida_nats_refusal,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let r = unsafe { borrow(r) }?;
        let next = r.tried.attempt(timeout_ms, |state, cx| {
            let polled = state.lent.poll_take(cx, |mut refusals| {
                Box::pin(async move {
                    let next = refusals.next().await;
                    let lost = refusals.lost();
                    (refusals, (next, lost))
                })
            });
            polled.map(|(next, lost)| {
                state.lost = lost;
                next
            })
        })?;
        let handle = next.map_or(std::ptr::null_mut(), |refusal| {
            into_handle(weida_nats_refusal::new(&refusal))
        });
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, handle) };
        Ok(0)
    })
}

/// `Refusals::lost`: how many refusals this reader missed because it was too
/// far behind to have them kept for it. Live while no take is in flight; while
/// one is, the count as of the last take that finished.
///
/// # Safety
///
/// `r` is NULL or live refusals; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_refusals_lost(
    r: *const weida_nats_refusals,
    out: *mut u64,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let r = unsafe { borrow(r) }?;
        let lost = r.tried.with(State::lost)?;
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, lost) };
        Ok(0)
    })
}

/// Releases the refusals: a wait on them returns `-WEIDA_NATS_ECLOSED`. NULL
/// does nothing.
///
/// # Safety
///
/// `r` is NULL or live refusals, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_refusals_drop(r: *mut weida_nats_refusals) {
    guard_void(|| {
        // SAFETY: forwarded from this function's contract.
        if let Some(r) = unsafe { release(r) } {
            drop(r.tried.close());
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_kind_has_its_wire_value() {
        assert_eq!(
            kind_wire(RefusalKind::PermissionViolation),
            WEIDA_NATS_REFUSAL_PERMISSION_VIOLATION
        );
        assert_eq!(
            kind_wire(RefusalKind::InvalidSubject),
            WEIDA_NATS_REFUSAL_INVALID_SUBJECT
        );
        assert_eq!(
            kind_wire(RefusalKind::SubscriptionLimit),
            WEIDA_NATS_REFUSAL_SUBSCRIPTION_LIMIT
        );
    }

    #[test]
    fn a_refusal_of_no_handle_says_nothing() {
        let mut len = 0usize;
        // SAFETY: NULL is the case under test.
        unsafe {
            assert_eq!(weida_nats_refusal_kind(std::ptr::null()), -2);
            assert!(weida_nats_refusal_reason(std::ptr::null(), &mut len).is_null());
            assert!(weida_nats_refusal_subject(std::ptr::null(), &mut len).is_null());
        }
    }

    #[test]
    fn a_missing_handle_is_not_a_wait() {
        let mut out = std::ptr::null_mut();
        // SAFETY: NULL is the case under test.
        unsafe {
            assert_eq!(
                weida_nats_refusals_next(std::ptr::null(), 0, &mut out),
                -crate::machinery::WEIDA_NATS_EINVAL
            );
        }
    }
}
