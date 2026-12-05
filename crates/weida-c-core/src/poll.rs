//! Waiting on several readiness descriptors at once (docs/c/poll.md): the
//! body of every library's `<p>_poll`.

use std::ffi::c_int;

use crate::error::{Abi, EINVAL, fail_abi, guard};

/// The descriptor is readable: the next try or wait on its handle will not
/// block (R11).
pub const POLLIN: i16 = 1;

/// One descriptor `poll` waits on. Every library's `<p>_poll_item` has
/// exactly this layout, which is what lets its export hand the pointer on.
#[repr(C)]
pub struct PollItem {
    /// A descriptor from a `_fd` function; a negative one is skipped.
    pub fd: i64,
    /// What to wait for: `POLLIN`.
    pub events: i16,
    /// What happened, written by `poll`: `POLLIN` or 0.
    pub revents: i16,
}

/// Waits until at least one of `n` descriptors in `items` is readable, or
/// `timeout_ms` (R4) passes.
///
/// Returns the number of items whose `revents` is now non-zero, 0 when the
/// timeout passed, `-EINTR` when a signal reached this thread, and
/// `-EINVAL` when `n > 0` and `items` is NULL. An item whose `events` lacks
/// `POLLIN`, or whose `fd` is negative, is never reported.
///
/// # Safety
///
/// `items` is NULL or points to `n` writable items, and every non-negative
/// `fd` among them came from a `_fd` function of a handle that stays alive
/// for the call.
pub unsafe fn poll<L: Abi>(items: *mut PollItem, n: usize, timeout_ms: i64) -> c_int {
    guard(|| {
        let items: &mut [PollItem] = if n == 0 {
            &mut []
        } else if items.is_null() {
            return Err(fail_abi(EINVAL, c"poll was given items == NULL with n > 0"));
        } else {
            // SAFETY: by this function's contract `items` points to `n`
            // writable items.
            unsafe { std::slice::from_raw_parts_mut(items, n) }
        };
        for item in items.iter_mut() {
            item.revents = 0;
        }
        poll_items::<L>(items, timeout_ms)
    })
}

fn wanted(item: &PollItem) -> bool {
    item.fd >= 0 && item.events & POLLIN != 0
}

#[cfg(unix)]
fn poll_items<L: Abi>(items: &mut [PollItem], timeout_ms: i64) -> Result<c_int, c_int> {
    use crate::error::{EINTR, fail};
    use nix::errno::Errno;
    use nix::poll::{PollFd, PollFlags, PollTimeout, poll};
    use std::os::fd::BorrowedFd;

    let mut at = Vec::with_capacity(items.len());
    let mut fds = Vec::with_capacity(items.len());
    for (i, item) in items.iter().enumerate() {
        if !wanted(item) {
            continue;
        }
        let raw = i32::try_from(item.fd)
            .map_err(|_| fail_abi(EINVAL, c"a poll descriptor is out of range"))?;
        // SAFETY: by `poll`'s contract the descriptor belongs to a handle
        // that stays alive for the call.
        let fd = unsafe { BorrowedFd::borrow_raw(raw) };
        fds.push(PollFd::new(fd, PollFlags::POLLIN));
        at.push(i);
    }
    let timeout = if timeout_ms < 0 {
        PollTimeout::NONE
    } else {
        PollTimeout::try_from(timeout_ms.min(i64::from(i32::MAX))).unwrap_or(PollTimeout::MAX)
    };
    match poll(&mut fds, timeout) {
        Ok(_) => {}
        Err(Errno::EINTR) => return Err(fail_abi(EINTR, c"interrupted by a signal")),
        Err(e) => return Err(fail::<L>(L::io(e.into()))),
    }
    let mut ready = 0;
    for (fd, i) in fds.iter().zip(at) {
        if fd.any().unwrap_or(true) {
            items[i].revents = POLLIN;
            ready += 1;
        }
    }
    Ok(ready)
}

#[cfg(windows)]
fn poll_items<L: Abi>(items: &mut [PollItem], timeout_ms: i64) -> Result<c_int, c_int> {
    use crate::error::fail;
    use windows_sys::Win32::Networking::WinSock::{POLLRDNORM, WSAPOLLFD, WSAPoll};

    let mut at = Vec::with_capacity(items.len());
    let mut fds = Vec::with_capacity(items.len());
    for (i, item) in items.iter().enumerate() {
        if wanted(item) {
            fds.push(WSAPOLLFD {
                fd: item.fd as usize,
                events: POLLRDNORM,
                revents: 0,
            });
            at.push(i);
        }
    }
    let timeout = if timeout_ms < 0 {
        -1
    } else {
        i32::try_from(timeout_ms).unwrap_or(i32::MAX)
    };
    if fds.is_empty() {
        // `WSAPoll` refuses an empty set; nothing can become ready, so this
        // is a sleep for the timeout, as `poll` with no descriptors is.
        if timeout >= 0 {
            std::thread::sleep(std::time::Duration::from_millis(timeout as u64));
            return Ok(0);
        }
        return Err(fail_abi(
            EINVAL,
            c"poll was asked to wait forever on no descriptor",
        ));
    }
    let count = u32::try_from(fds.len()).map_err(|_| fail_abi(EINVAL, c"too many poll items"))?;
    // SAFETY: `fds` is a live array of `count` elements for the call, and
    // each socket belongs to a handle that stays alive by `poll`'s
    // contract.
    let n = unsafe { WSAPoll(fds.as_mut_ptr(), count, timeout) };
    if n < 0 {
        return Err(fail::<L>(L::io(std::io::Error::last_os_error())));
    }
    let mut ready = 0;
    for (fd, i) in fds.iter().zip(at) {
        if fd.revents != 0 {
            items[i].revents = POLLIN;
            ready += 1;
        }
    }
    Ok(ready)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::testing::Test;
    use crate::error::{EINVAL, last_error_message};
    use std::ffi::CStr;

    #[test]
    fn items_must_not_be_null_when_n_is_positive() {
        // SAFETY: NULL with n > 0 is the case under test; nothing is read.
        assert_eq!(unsafe { poll::<Test>(std::ptr::null_mut(), 1, 0) }, -EINVAL);
        // SAFETY: the message getter returns a string valid until the next failure.
        let text = unsafe { CStr::from_ptr(last_error_message()) };
        assert!(text.to_str().expect("UTF-8").contains("items == NULL"));
    }

    #[test]
    fn nothing_to_wait_for_at_timeout_zero_is_a_timeout() {
        // SAFETY: n == 0 reads nothing.
        assert_eq!(unsafe { poll::<Test>(std::ptr::null_mut(), 0, 0) }, 0);
    }

    #[test]
    fn an_item_that_asks_for_nothing_is_never_reported() {
        let mut items = [
            PollItem {
                fd: -1,
                events: POLLIN,
                revents: 9,
            },
            PollItem {
                fd: 0,
                events: 0,
                revents: 9,
            },
        ];
        // SAFETY: `items` is two writable items; neither is waited on.
        assert_eq!(unsafe { poll::<Test>(items.as_mut_ptr(), 2, 0) }, 0);
        assert_eq!([items[0].revents, items[1].revents], [0, 0]);
    }
}
