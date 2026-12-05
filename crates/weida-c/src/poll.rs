//! `weida_poll`: waiting on several readiness descriptors at once
//! (docs/c/poll.md).

use std::ffi::c_int;

use crate::error::Weida;

/// The descriptor is readable: the next try or wait on its handle will not
/// block (R11).
pub const WEIDA_POLLIN: i16 = 1;

/// One descriptor `weida_poll` waits on.
#[repr(C)]
pub struct weida_poll_item {
    /// A descriptor from a `_fd` function; a negative one is skipped.
    pub fd: i64,
    /// What to wait for: `WEIDA_POLLIN`.
    pub events: i16,
    /// What happened, written by `weida_poll`: `WEIDA_POLLIN` or 0.
    pub revents: i16,
}

/// Waits until at least one of `n` descriptors in `items` is readable, or
/// `timeout_ms` (R4) passes.
///
/// Returns the number of items whose `revents` is now non-zero, 0 when the
/// timeout passed, `-WEIDA_EINTR` when a signal reached this thread, and
/// `-WEIDA_EINVAL` when `n > 0` and `items` is NULL. An item whose `events`
/// lacks `WEIDA_POLLIN`, or whose `fd` is negative, is never reported.
///
/// # Safety
///
/// `items` is NULL or points to `n` writable items, and every non-negative
/// `fd` among them came from a `_fd` function of a handle that stays alive
/// for the call.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_poll(
    items: *mut weida_poll_item,
    n: usize,
    timeout_ms: i64,
) -> c_int {
    // SAFETY: `weida_poll_item` and the core's `PollItem` are the same
    // `repr(C)` layout, and the contract is this function's own.
    unsafe { weida_c_core::poll::<Weida>(items.cast(), n, timeout_ms) }
}

#[cfg(test)]
mod tests {
    use super::*;
    use weida_c_core::PollItem;

    #[test]
    fn the_item_is_the_cores_item() {
        assert_eq!(WEIDA_POLLIN, weida_c_core::POLLIN);
        assert_eq!(size_of::<weida_poll_item>(), size_of::<PollItem>());
        assert_eq!(align_of::<weida_poll_item>(), align_of::<PollItem>());
        assert_eq!(
            std::mem::offset_of!(weida_poll_item, revents),
            std::mem::offset_of!(PollItem, revents)
        );
    }
}
