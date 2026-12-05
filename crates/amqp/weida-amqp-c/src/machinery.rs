//! The exports every C library has, under this library's prefix: the ABI's
//! own codes, the version, `strerror`, the last-error record and `poll`.
//! Each is one line of delegation to `weida-c-core`; the file is the same in
//! every protocol crate with `amqp` and `AMQP` replaced
//! (docs/c/implementing.md, "`src/machinery.rs`").

use std::ffi::{c_char, c_int};

use weida_c_core as core;

use crate::error::Amqp;

/// The wait gave up: nothing was ready within the timeout (R4).
pub const WEIDA_AMQP_EAGAIN: c_int = 100;
/// A signal reached the waiting thread (R4). Never on Windows.
pub const WEIDA_AMQP_EINTR: c_int = 101;
/// A required pointer was NULL, a string was not UTF-8, or an argument was
/// out of range.
pub const WEIDA_AMQP_EINVAL: c_int = 102;
/// The handle was dropped, spent or consumed.
pub const WEIDA_AMQP_ECLOSED: c_int = 103;
/// A panic was caught at the boundary (R10).
pub const WEIDA_AMQP_EPANIC: c_int = 104;

/// The descriptor is readable: the next try or wait on its handle will not
/// block (R11).
pub const WEIDA_AMQP_POLLIN: i16 = 1;

/// One descriptor `weida_amqp_poll` waits on.
#[repr(C)]
pub struct weida_amqp_poll_item {
    /// A descriptor from a `_fd` function; a negative one is skipped.
    pub fd: i64,
    /// What to wait for: `WEIDA_AMQP_POLLIN`.
    pub events: i16,
    /// What happened, written by `weida_amqp_poll`: `WEIDA_AMQP_POLLIN` or 0.
    pub revents: i16,
}

/// The library's version: the workspace version every library of one build
/// carries, e.g. `"0.1.0-alpha.18-dev"`. The string is static.
///
/// # Safety
///
/// Always safe to call; it is `unsafe` like every export of this library.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_version() -> *const c_char {
    core::version()
}

/// The description of a status code, positive or negative.
///
/// Returns `"unknown error"` for a code this library does not define. The
/// string is static.
///
/// # Safety
///
/// Always safe to call.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_strerror(code: c_int) -> *const c_char {
    core::strerror::<Amqp>(code)
}

/// The `Display` text of the last failure on this thread, or NULL when no
/// call on this thread has failed. Interior NULs are replaced by U+FFFD.
///
/// Valid until the next failing call on this thread.
///
/// # Safety
///
/// Always safe to call; the pointer must not be used after the next failing
/// call on the same thread.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_last_error_message() -> *const c_char {
    core::last_error_message()
}

/// The raw OS error when the last failure on this thread was
/// `WEIDA_AMQP_EIO` and carried one, otherwise 0.
///
/// # Safety
///
/// Always safe to call.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_last_error_os_code() -> c_int {
    core::last_error_os_code()
}

/// The SASL code of the last failure on this thread when it was a
/// `WEIDA_AMQP_ESASL` (a `WEIDA_AMQP_SASL_CODE_*` constant), 0 when it
/// carried none.
///
/// # Safety
///
/// Always safe to call.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_last_error_reason() -> c_int {
    core::last_error_reason()
}

/// What the last failure on this thread names beyond its text: the AMQP
/// error condition (`amqp:not-found`, ...) of a `WEIDA_AMQP_ECONNECTION_CLOSED`
/// or `WEIDA_AMQP_ELOCAL`, the step of a `WEIDA_AMQP_EHANDSHAKE_TIMEOUT`;
/// NULL otherwise. A condition is a symbol the peer chooses: compare it with
/// the ones you expect and treat any other as unknown.
///
/// Valid until the next failing call on this thread.
///
/// # Safety
///
/// Always safe to call; the pointer must not be used after the next failing
/// call on the same thread.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_last_error_condition() -> *const c_char {
    core::last_error_condition()
}

/// Waits until at least one of `n` descriptors in `items` is readable, or
/// `timeout_ms` (R4) passes (docs/c/poll.md).
///
/// Returns the number of items whose `revents` is now non-zero, 0 when the
/// timeout passed, `-WEIDA_AMQP_EINTR` when a signal reached this thread,
/// and `-WEIDA_AMQP_EINVAL` when `n > 0` and `items` is NULL. An item whose
/// `events` lacks `WEIDA_AMQP_POLLIN`, or whose `fd` is negative, is never
/// reported.
///
/// # Safety
///
/// `items` is NULL or points to `n` writable items, and every non-negative
/// `fd` among them came from a `_fd` function of a handle that stays alive
/// for the call.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_poll(
    items: *mut weida_amqp_poll_item,
    n: usize,
    timeout_ms: i64,
) -> c_int {
    // SAFETY: `weida_amqp_poll_item` has the layout of the core's
    // `PollItem`, and the contract is this function's own.
    unsafe { core::poll::<Amqp>(items.cast(), n, timeout_ms) }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::mem::{align_of, offset_of, size_of};
    use weida_c_core::PollItem;

    /// The header needs the literals, so the codes are written out here and
    /// this is what keeps them the core's.
    #[test]
    fn the_abi_codes_are_the_cores() {
        assert_eq!(WEIDA_AMQP_EAGAIN, core::EAGAIN);
        assert_eq!(WEIDA_AMQP_EINTR, core::EINTR);
        assert_eq!(WEIDA_AMQP_EINVAL, core::EINVAL);
        assert_eq!(WEIDA_AMQP_ECLOSED, core::ECLOSED);
        assert_eq!(WEIDA_AMQP_EPANIC, core::EPANIC);
        assert_eq!(WEIDA_AMQP_POLLIN, core::POLLIN);
    }

    #[test]
    fn the_item_is_the_cores_item() {
        assert_eq!(size_of::<weida_amqp_poll_item>(), size_of::<PollItem>());
        assert_eq!(align_of::<weida_amqp_poll_item>(), align_of::<PollItem>());
        assert_eq!(
            offset_of!(weida_amqp_poll_item, fd),
            offset_of!(PollItem, fd)
        );
        assert_eq!(
            offset_of!(weida_amqp_poll_item, events),
            offset_of!(PollItem, events)
        );
        assert_eq!(
            offset_of!(weida_amqp_poll_item, revents),
            offset_of!(PollItem, revents)
        );
    }

    #[test]
    fn the_abi_codes_have_their_descriptions_and_unknown_ones_do_not() {
        for code in [100, 101, 102, 103, 104, 1, 17, -7, -102] {
            // SAFETY: always safe to call; the result is a static string.
            let text = unsafe { std::ffi::CStr::from_ptr(weida_amqp_strerror(code)) };
            assert_ne!(text.to_str().expect("UTF-8"), "unknown error", "{code}");
        }
        // SAFETY: as above.
        let unknown = unsafe { std::ffi::CStr::from_ptr(weida_amqp_strerror(77)) };
        assert_eq!(unknown.to_str().expect("UTF-8"), "unknown error");
    }

    #[test]
    fn poll_refuses_a_null_array_and_times_out_on_none() {
        // SAFETY: NULL with `n > 0` is the case under test; an empty set is
        // allowed to be NULL.
        unsafe {
            assert_eq!(
                weida_amqp_poll(std::ptr::null_mut(), 1, 0),
                -WEIDA_AMQP_EINVAL
            );
            assert_eq!(weida_amqp_poll(std::ptr::null_mut(), 0, 0), 0);
        }
    }

    #[test]
    fn the_version_is_the_workspace_version() {
        // SAFETY: always safe to call; the result is a static string.
        let text = unsafe { std::ffi::CStr::from_ptr(weida_amqp_version()) };
        assert_eq!(text.to_str().expect("UTF-8"), env!("CARGO_PKG_VERSION"));
    }
}
