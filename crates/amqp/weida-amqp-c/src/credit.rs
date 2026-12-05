//! `Credit`: one link endpoint's credit state (docs/c/amqp.md, "Credit";
//! R7).

use std::ffi::c_int;

use weida_amqp_rs::Credit;
use weida_c_core::{borrow, guard_or, guard_void, release};

use crate::values::role_wire;

/// One link endpoint's credit state (Part 2 §2.6.7): `delivery-count`,
/// `link-credit`, `available` and `drain`. Read only: a snapshot of
/// `weida_amqp_link_credit`, or the state a `WEIDA_AMQP_LINK_EVENT_FLOW`
/// event reports.
pub struct weida_amqp_credit {
    value: Credit,
}

impl weida_amqp_credit {
    pub(crate) fn new(value: Credit) -> weida_amqp_credit {
        weida_amqp_credit { value }
    }
}

/// `Credit::role`, a `WEIDA_AMQP_ROLE_*` constant; -1 for NULL.
///
/// # Safety
///
/// `h` is NULL or a live credit state.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_credit_role(h: *const weida_amqp_credit) -> c_int {
    // SAFETY: forwarded from this function's contract.
    guard_or(-1, || {
        unsafe { borrow(h) }.map_or(-1, |h| role_wire(h.value.role()))
    })
}

/// `Credit::delivery_count`: where the sequence has reached; 0 for NULL.
///
/// # Safety
///
/// `h` is NULL or a live credit state.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_credit_delivery_count(h: *const weida_amqp_credit) -> u32 {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || {
        unsafe { borrow(h) }.map_or(0, |h| h.value.delivery_count())
    })
}

/// `Credit::link_credit`: how many more messages may be sent; 0 for NULL.
///
/// # Safety
///
/// `h` is NULL or a live credit state.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_credit_link_credit(h: *const weida_amqp_credit) -> u32 {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || {
        unsafe { borrow(h) }.map_or(0, |h| h.value.link_credit())
    })
}

/// `Credit::available`: the sender's backlog; 0 for NULL.
///
/// # Safety
///
/// `h` is NULL or a live credit state.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_credit_available(h: *const weida_amqp_credit) -> u32 {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || {
        unsafe { borrow(h) }.map_or(0, |h| h.value.available())
    })
}

/// `Credit::drain`: whether the receiver has asked the sender to drain (1 or 0); 0 for NULL.
///
/// # Safety
///
/// `h` is NULL or a live credit state.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_credit_drain(h: *const weida_amqp_credit) -> c_int {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || {
        unsafe { borrow(h) }.map_or(0, |h| c_int::from(h.value.drain()))
    })
}

/// `Credit::delivery_limit`: the absolute limit the two ends agree on (`delivery-count + link-credit`, in serial arithmetic); 0 for NULL.
///
/// # Safety
///
/// `h` is NULL or a live credit state.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_credit_delivery_limit(h: *const weida_amqp_credit) -> u32 {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || {
        unsafe { borrow(h) }.map_or(0, |h| h.value.delivery_limit())
    })
}

/// `Credit::may_send`: whether one more message may be sent (1 or 0); the session window has to permit the frame as well; 0 for NULL.
///
/// # Safety
///
/// `h` is NULL or a live credit state.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_credit_may_send(h: *const weida_amqp_credit) -> c_int {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || {
        unsafe { borrow(h) }.map_or(0, |h| c_int::from(h.value.may_send()))
    })
}

/// Releases a credit state. NULL does nothing.
///
/// # Safety
///
/// `h` is NULL or a live credit state, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_credit_drop(h: *mut weida_amqp_credit) {
    // SAFETY: forwarded from this function's contract.
    guard_void(|| drop(unsafe { release(h) }));
}

#[cfg(test)]
mod tests {
    use super::*;
    use weida_c_core::into_handle;

    #[test]
    fn a_credit_snapshot_reads_back_the_rust_values() {
        let sender = into_handle(weida_amqp_credit::new(Credit::sender(7)));
        // SAFETY: a live handle, dropped once.
        unsafe {
            assert_eq!(
                weida_amqp_credit_role(sender),
                crate::values::WEIDA_AMQP_ROLE_SENDER
            );
            assert_eq!(weida_amqp_credit_delivery_count(sender), 7);
            assert_eq!(weida_amqp_credit_link_credit(sender), 0);
            assert_eq!(weida_amqp_credit_may_send(sender), 0, "no credit, no send");
            assert_eq!(weida_amqp_credit_delivery_limit(sender), 7);
            assert_eq!(weida_amqp_credit_drain(sender), 0);
            weida_amqp_credit_drop(sender);
            assert_eq!(weida_amqp_credit_role(std::ptr::null()), -1);
        }
    }
}
