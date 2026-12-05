//! `Windows`: the six flow-control variables of a session (docs/c/amqp.md,
//! "Windows"; R7).

use std::ffi::c_int;

use weida_amqp_rs::Windows;
use weida_c_core::{borrow, guard_or, guard_void, release};

/// A snapshot of a session's six flow-control variables (`Windows`), counted
/// in `transfer` frames. Read only: `weida_amqp_session_windows` makes one.
pub struct weida_amqp_windows {
    value: Windows,
}

impl weida_amqp_windows {
    pub(crate) fn new(value: Windows) -> weida_amqp_windows {
        weida_amqp_windows { value }
    }
}

/// `Windows::next_incoming_id`: the transfer-id expected next from the peer; 0 for NULL.
///
/// # Safety
///
/// `h` is NULL or a live snapshot.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_windows_next_incoming_id(h: *const weida_amqp_windows) -> u32 {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || {
        unsafe { borrow(h) }.map_or(0, |h| h.value.next_incoming_id)
    })
}

/// `Windows::incoming_window`: how many transfer frames can be received now; 0 for NULL.
///
/// # Safety
///
/// `h` is NULL or a live snapshot.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_windows_incoming_window(h: *const weida_amqp_windows) -> u32 {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || {
        unsafe { borrow(h) }.map_or(0, |h| h.value.incoming_window)
    })
}

/// `Windows::next_outgoing_id`: the transfer-id of the next outgoing frame; 0 for NULL.
///
/// # Safety
///
/// `h` is NULL or a live snapshot.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_windows_next_outgoing_id(h: *const weida_amqp_windows) -> u32 {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || {
        unsafe { borrow(h) }.map_or(0, |h| h.value.next_outgoing_id)
    })
}

/// `Windows::outgoing_window`: how many frames this end is willing to send; 0 for NULL.
///
/// # Safety
///
/// `h` is NULL or a live snapshot.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_windows_outgoing_window(h: *const weida_amqp_windows) -> u32 {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || {
        unsafe { borrow(h) }.map_or(0, |h| h.value.outgoing_window)
    })
}

/// `Windows::remote_incoming_window`: how many frames may be sent without exceeding the peer's incoming window; 0 for NULL.
///
/// # Safety
///
/// `h` is NULL or a live snapshot.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_windows_remote_incoming_window(
    h: *const weida_amqp_windows,
) -> u32 {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || {
        unsafe { borrow(h) }.map_or(0, |h| h.value.remote_incoming_window)
    })
}

/// `Windows::remote_outgoing_window`: how many may arrive without exceeding the peer's outgoing window; 0 for NULL.
///
/// # Safety
///
/// `h` is NULL or a live snapshot.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_windows_remote_outgoing_window(
    h: *const weida_amqp_windows,
) -> u32 {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || {
        unsafe { borrow(h) }.map_or(0, |h| h.value.remote_outgoing_window)
    })
}

/// `Windows::seen_remote_begin`: whether the peer's `begin` has been seen (1 or 0); 0 for NULL.
///
/// # Safety
///
/// `h` is NULL or a live snapshot.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_windows_seen_remote_begin(
    h: *const weida_amqp_windows,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || {
        unsafe { borrow(h) }.map_or(0, |h| c_int::from(h.value.seen_remote_begin()))
    })
}

/// `Windows::may_send`: whether one more `transfer` frame may be sent without exceeding the peer's incoming window (1 or 0); 0 for NULL.
///
/// # Safety
///
/// `h` is NULL or a live snapshot.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_windows_may_send(h: *const weida_amqp_windows) -> c_int {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || {
        unsafe { borrow(h) }.map_or(0, |h| c_int::from(h.value.may_send()))
    })
}

/// `Windows::wire_next_incoming_id`: the `next-incoming-id` a `flow` may
/// carry: 1 and `*out` once the peer's `begin` has been seen, 0 before (it
/// MUST NOT go on the wire then).
///
/// # Safety
///
/// `h` is NULL or a live snapshot; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_windows_wire_next_incoming_id(
    h: *const weida_amqp_windows,
    out: *mut u32,
) -> c_int {
    weida_c_core::guard(|| {
        let out = weida_c_core::out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let h = unsafe { borrow(h) }?;
        match h.value.wire_next_incoming_id() {
            Some(id) => {
                // SAFETY: `out` passed `out_ptr`.
                unsafe { weida_c_core::write_out(out, id) };
                Ok(1)
            }
            None => Ok(0),
        }
    })
}

/// Releases a snapshot. NULL does nothing.
///
/// # Safety
///
/// `h` is NULL or a live snapshot, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_windows_drop(h: *mut weida_amqp_windows) {
    // SAFETY: forwarded from this function's contract.
    guard_void(|| drop(unsafe { release(h) }));
}

#[cfg(test)]
mod tests {
    use super::*;
    use weida_c_core::into_handle;

    #[test]
    fn a_fresh_endpoint_may_send_nothing_and_has_no_next_incoming_id_to_say() {
        let fresh = into_handle(weida_amqp_windows::new(Windows::new(10, 400, 300)));
        // SAFETY: a live handle and a writable out-parameter, dropped once.
        unsafe {
            assert_eq!(weida_amqp_windows_next_outgoing_id(fresh), 10);
            assert_eq!(weida_amqp_windows_incoming_window(fresh), 400);
            assert_eq!(weida_amqp_windows_outgoing_window(fresh), 300);
            assert_eq!(weida_amqp_windows_remote_incoming_window(fresh), 0);
            assert_eq!(weida_amqp_windows_may_send(fresh), 0);
            assert_eq!(weida_amqp_windows_seen_remote_begin(fresh), 0);
            let mut id = 0;
            assert_eq!(weida_amqp_windows_wire_next_incoming_id(fresh, &mut id), 0);
            weida_amqp_windows_drop(fresh);
        }
    }
}
