//! `Subscriptions`, the table of byte prefixes a peer holds, and the two
//! helpers of the one-frame subscription form (docs/c/zmq.md,
//! "Subscriptions").

use std::ffi::c_int;
use std::sync::Arc;

use weida_c_core::value::count;
use weida_c_core::{
    borrow, bytes, guard, guard_or, guard_void, into_handle, out_ptr, release, write_out,
};
use weida_zmq_rs::Subscriptions;
use weida_zmq_rs::subscriptions::{read_message_form, write_message_form};

use crate::message::weida_zmq_message;
use crate::output::weida_zmq_byte_list;

/// A bounded multiset of byte prefixes (`Subscriptions`): one peer's
/// subscriptions, or a table of your own. Shared state: the handle a peer
/// hands out (`weida_zmq_peer_subscriptions`) reads the live table of that
/// connection, so the counts change as the peer sends commands.
pub struct weida_zmq_subscriptions {
    table: Arc<Subscriptions>,
}

impl weida_zmq_subscriptions {
    pub(crate) fn shared(table: Arc<Subscriptions>) -> weida_zmq_subscriptions {
        weida_zmq_subscriptions { table }
    }
}

/// Makes an empty table holding at most `max` distinct prefixes, each at
/// most `max_bytes` long (`Subscriptions::new`).
///
/// # Safety
///
/// `out` is NULL or writable. Release the result with
/// `weida_zmq_subscriptions_drop`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_subscriptions_new(
    max: u64,
    max_bytes: u64,
    out: *mut *mut weida_zmq_subscriptions,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        let table = Subscriptions::new(count(max), count(max_bytes));
        // SAFETY: `out` passed `out_ptr`.
        unsafe {
            write_out(
                out,
                into_handle(weida_zmq_subscriptions::shared(Arc::new(table))),
            )
        };
        Ok(0)
    })
}

/// `Subscriptions::max_bytes`: the longest prefix the table accepts. 0 for
/// NULL.
///
/// # Safety
///
/// `s` is NULL or a live table.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_subscriptions_max_bytes(
    s: *const weida_zmq_subscriptions,
) -> u64 {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || {
        unsafe { borrow(s) }.map_or(0, |s| s.table.max_bytes() as u64)
    })
}

/// `Subscriptions::subscribe`: adds one subscription to the `len` bytes at
/// `data`. Returns 1 and writes to `out_first` whether it is the first
/// subscription to that prefix (1) or a repeat (0), or returns 0 when the
/// table refused it: it is at its count ceiling or the prefix is too long.
///
/// # Safety
///
/// `s` is NULL or a live table; `data` is NULL or points to `len` readable
/// bytes; `out_first` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_subscriptions_subscribe(
    s: *const weida_zmq_subscriptions,
    data: *const u8,
    len: usize,
    out_first: *mut c_int,
) -> c_int {
    guard(|| {
        let out = out_ptr(out_first)?;
        // SAFETY: forwarded from this function's contract.
        let (s, prefix) = unsafe { (borrow(s)?, bytes(data, len)?) };
        let Some(first) = s.table.subscribe(prefix) else {
            return Ok(0);
        };
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, c_int::from(first)) };
        Ok(1)
    })
}

/// `Subscriptions::cancel`: removes one subscription to the prefix. Returns 1
/// and writes to `out_last` whether that was the last one, so the prefix is
/// gone (1) or another remains (0), or returns 0 when there was no such
/// subscription. Two subscriptions need two cancellations.
///
/// # Safety
///
/// `s` is NULL or a live table; `data` is NULL or points to `len` readable
/// bytes; `out_last` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_subscriptions_cancel(
    s: *const weida_zmq_subscriptions,
    data: *const u8,
    len: usize,
    out_last: *mut c_int,
) -> c_int {
    guard(|| {
        let out = out_ptr(out_last)?;
        // SAFETY: forwarded from this function's contract.
        let (s, prefix) = unsafe { (borrow(s)?, bytes(data, len)?) };
        let Some(last) = s.table.cancel(prefix) else {
            return Ok(0);
        };
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, c_int::from(last)) };
        Ok(1)
    })
}

/// `Subscriptions::matches`: 1 when the `len` bytes at `data`, the first
/// frame of a message, start with a held prefix (the empty prefix matches
/// everything), 0 otherwise. `-WEIDA_ZMQ_EINVAL` for NULL with a length.
///
/// # Safety
///
/// `s` is NULL or a live table; `data` is NULL or points to `len` readable
/// bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_subscriptions_matches(
    s: *const weida_zmq_subscriptions,
    data: *const u8,
    len: usize,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let (s, frame) = unsafe { (borrow(s)?, bytes(data, len)?) };
        Ok(c_int::from(s.table.matches(frame)))
    })
}

/// `Subscriptions::len`: distinct prefixes held. 0 for NULL.
///
/// # Safety
///
/// `s` is NULL or a live table.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_subscriptions_len(s: *const weida_zmq_subscriptions) -> u64 {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || {
        unsafe { borrow(s) }.map_or(0, |s| s.table.len() as u64)
    })
}

/// `Subscriptions::is_empty`: 1 when nothing is subscribed (a fresh SUB
/// filters out every message), 0 otherwise. 1 for NULL.
///
/// # Safety
///
/// `s` is NULL or a live table.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_subscriptions_is_empty(
    s: *const weida_zmq_subscriptions,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    guard_or(1, || {
        unsafe { borrow(s) }.map_or(1, |s| c_int::from(s.table.is_empty()))
    })
}

/// `Subscriptions::refused`: how many subscriptions were refused at the
/// ceiling. 0 for NULL.
///
/// # Safety
///
/// `s` is NULL or a live table.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_subscriptions_refused(s: *const weida_zmq_subscriptions) -> u64 {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || unsafe { borrow(s) }.map_or(0, |s| s.table.refused()))
}

/// `Subscriptions::prefixes`: the prefixes held, each once, in no particular
/// order, as a snapshot.
///
/// # Safety
///
/// `s` is NULL or a live table; `out` is NULL or writable. Release the result
/// with `weida_zmq_byte_list_drop`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_subscriptions_prefixes(
    s: *const weida_zmq_subscriptions,
    out: *mut *mut weida_zmq_byte_list,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let s = unsafe { borrow(s) }?;
        // SAFETY: `out` passed `out_ptr`.
        unsafe {
            write_out(
                out,
                into_handle(weida_zmq_byte_list::new(s.table.prefixes())),
            )
        };
        Ok(0)
    })
}

/// Every subscription of a table with its count (`Subscriptions::counted`),
/// a snapshot, read only.
pub struct weida_zmq_subscription_counts {
    items: Vec<(Vec<u8>, usize)>,
}

/// `Subscriptions::counted`: every prefix with how many subscriptions hold it.
///
/// # Safety
///
/// `s` is NULL or a live table; `out` is NULL or writable. Release the result
/// with `weida_zmq_subscription_counts_drop`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_subscriptions_counted(
    s: *const weida_zmq_subscriptions,
    out: *mut *mut weida_zmq_subscription_counts,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let s = unsafe { borrow(s) }?;
        let counts = weida_zmq_subscription_counts {
            items: s.table.counted(),
        };
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, into_handle(counts)) };
        Ok(0)
    })
}

/// How many prefixes the snapshot has; 0 for NULL.
///
/// # Safety
///
/// `c` is NULL or a live snapshot.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_subscription_counts_len(
    c: *const weida_zmq_subscription_counts,
) -> usize {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || unsafe { borrow(c) }.map_or(0, |c| c.items.len()))
}

/// The `index`th prefix, with its length in `len_out` (NULL allowed); NULL
/// past the end. Valid until the snapshot is dropped.
///
/// # Safety
///
/// `c` is NULL or a live snapshot; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_subscription_counts_prefix(
    c: *const weida_zmq_subscription_counts,
    index: usize,
    len_out: *mut usize,
) -> *const u8 {
    weida_c_core::guard_ptr(|| {
        // SAFETY: forwarded from this function's contract.
        let Ok(c) = (unsafe { borrow(c) }) else {
            return std::ptr::null();
        };
        let Some((prefix, _)) = c.items.get(index) else {
            return std::ptr::null();
        };
        if !len_out.is_null() {
            // SAFETY: a non-NULL `len_out` is writable by the contract.
            unsafe { len_out.write(prefix.len()) };
        }
        prefix.as_ptr()
    })
}

/// How many subscriptions hold the `index`th prefix; 0 past the end.
///
/// # Safety
///
/// `c` is NULL or a live snapshot.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_subscription_counts_count(
    c: *const weida_zmq_subscription_counts,
    index: usize,
) -> u64 {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || {
        unsafe { borrow(c) }.map_or(0, |c| c.items.get(index).map_or(0, |(_, n)| *n as u64))
    })
}

/// Releases a snapshot. NULL does nothing.
///
/// # Safety
///
/// `c` is NULL or a live snapshot, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_subscription_counts_drop(c: *mut weida_zmq_subscription_counts) {
    // SAFETY: forwarded from this function's contract.
    guard_void(|| drop(unsafe { release(c) }));
}

/// Releases a table. NULL does nothing.
///
/// # Safety
///
/// `s` is NULL or a live table, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_subscriptions_drop(s: *mut weida_zmq_subscriptions) {
    // SAFETY: forwarded from this function's contract.
    guard_void(|| drop(unsafe { release(s) }));
}

/// `write_message_form`: the one-frame message a subscription (`subscribe`
/// non-zero, `%x01`) or a cancellation (`%x00`) of the prefix is, as a
/// message of one frame.
///
/// # Safety
///
/// `data` is NULL or points to `len` readable bytes; `out` is NULL or
/// writable. Release the result with `weida_zmq_message_drop`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_subscription_write_message_form(
    subscribe: c_int,
    data: *const u8,
    len: usize,
    out: *mut *mut weida_zmq_message,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let prefix = unsafe { bytes(data, len) }?;
        let frame = write_message_form(subscribe != 0, prefix);
        let message = weida_zmq_message::of(weida_zmq_rs::Multipart::single(frame));
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, into_handle(message)) };
        Ok(0)
    })
}

/// `read_message_form`: reads the message form of a subscription from the
/// `len` bytes at `data`, one frame. Returns 1 when it is one, writing
/// whether it subscribes (1) or cancels (0) to `out_subscribe` and the prefix
/// to `out_prefix` and `out_prefix_len`; the prefix points into `data`.
/// Returns 0 for anything else, which "has no effect on subscription status".
///
/// # Safety
///
/// `data` is NULL or points to `len` readable bytes, which stay valid while
/// the prefix is used; the outs are NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_subscription_read_message_form(
    data: *const u8,
    len: usize,
    out_subscribe: *mut c_int,
    out_prefix: *mut *const u8,
    out_prefix_len: *mut usize,
) -> c_int {
    guard(|| {
        let (out_subscribe, out_prefix, out_prefix_len) = (
            out_ptr(out_subscribe)?,
            out_ptr(out_prefix)?,
            out_ptr(out_prefix_len)?,
        );
        // SAFETY: forwarded from this function's contract.
        let frame = unsafe { bytes(data, len) }?;
        let Some((subscribe, prefix)) = read_message_form(frame) else {
            return Ok(0);
        };
        // SAFETY: the three passed `out_ptr`.
        unsafe {
            write_out(out_subscribe, c_int::from(subscribe));
            write_out(out_prefix, prefix.as_ptr());
            write_out(out_prefix_len, prefix.len());
        }
        Ok(1)
    })
}

/// A new reference of the table inside a handle, for a peer that shares it.
pub(crate) fn share_table(table: &Arc<Subscriptions>) -> *mut weida_zmq_subscriptions {
    into_handle(weida_zmq_subscriptions::shared(Arc::clone(table)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::machinery::WEIDA_ZMQ_EINVAL;
    use std::ptr::{null, null_mut};

    fn table(max: u64, max_bytes: u64) -> *mut weida_zmq_subscriptions {
        let mut s = null_mut();
        // SAFETY: a writable out-parameter.
        assert_eq!(
            unsafe { weida_zmq_subscriptions_new(max, max_bytes, &mut s) },
            0
        );
        s
    }

    fn subscribe(s: *const weida_zmq_subscriptions, prefix: &[u8]) -> Option<c_int> {
        let mut first = 9;
        // SAFETY: a live table, readable bytes and a writable out-parameter.
        let rc = unsafe {
            weida_zmq_subscriptions_subscribe(s, prefix.as_ptr(), prefix.len(), &mut first)
        };
        (rc == 1).then_some(first)
    }

    fn cancel(s: *const weida_zmq_subscriptions, prefix: &[u8]) -> Option<c_int> {
        let mut last = 9;
        // SAFETY: as above.
        let rc =
            unsafe { weida_zmq_subscriptions_cancel(s, prefix.as_ptr(), prefix.len(), &mut last) };
        (rc == 1).then_some(last)
    }

    fn matches(s: *const weida_zmq_subscriptions, frame: &[u8]) -> c_int {
        // SAFETY: a live table and readable bytes.
        unsafe { weida_zmq_subscriptions_matches(s, frame.as_ptr(), frame.len()) }
    }

    #[test]
    fn two_subscriptions_need_two_cancellations_and_a_prefix_matches_a_topic() {
        let s = table(8, 16);
        assert_eq!(
            matches(s, b"weather.eu"),
            0,
            "a fresh table matches nothing"
        );
        assert_eq!(subscribe(s, b"weather"), Some(1), "the first");
        assert_eq!(subscribe(s, b"weather"), Some(0), "a repeat");
        assert_eq!(matches(s, b"weather.eu"), 1);
        assert_eq!(matches(s, b"news"), 0);
        assert_eq!(cancel(s, b"weather"), Some(0), "one remains");
        assert_eq!(matches(s, b"weather.eu"), 1);
        assert_eq!(cancel(s, b"weather"), Some(1), "the last");
        assert_eq!(matches(s, b"weather.eu"), 0);
        assert_eq!(cancel(s, b"weather"), None, "no such subscription");
        assert_eq!(subscribe(s, b""), Some(1));
        assert_eq!(
            matches(s, b"anything"),
            1,
            "the empty prefix matches everything"
        );
        // SAFETY: a live table.
        unsafe {
            assert_eq!(weida_zmq_subscriptions_len(s), 1);
            assert_eq!(weida_zmq_subscriptions_is_empty(s), 0);
            weida_zmq_subscriptions_drop(s);
        }
    }

    #[test]
    fn the_ceilings_refuse_and_count_what_they_refuse() {
        let s = table(1, 4);
        assert_eq!(subscribe(s, b"a"), Some(1));
        assert_eq!(subscribe(s, b"a"), Some(0), "a repeat takes no new slot");
        assert_eq!(subscribe(s, b"b"), None, "the count ceiling");
        assert_eq!(subscribe(s, b"toolong"), None, "the length ceiling");
        // SAFETY: a live table and writable out-parameters.
        unsafe {
            assert_eq!(weida_zmq_subscriptions_refused(s), 2);
            assert_eq!(weida_zmq_subscriptions_max_bytes(s), 4);
            let mut prefixes = null_mut();
            assert_eq!(weida_zmq_subscriptions_prefixes(s, &mut prefixes), 0);
            assert_eq!(crate::output::weida_zmq_byte_list_len(prefixes), 1);
            crate::output::weida_zmq_byte_list_drop(prefixes);
            let mut counted = null_mut();
            assert_eq!(weida_zmq_subscriptions_counted(s, &mut counted), 0);
            assert_eq!(weida_zmq_subscription_counts_len(counted), 1);
            assert_eq!(weida_zmq_subscription_counts_count(counted, 0), 2);
            let mut len = 0;
            let prefix = weida_zmq_subscription_counts_prefix(counted, 0, &mut len);
            assert_eq!(std::slice::from_raw_parts(prefix, len), b"a");
            assert!(weida_zmq_subscription_counts_prefix(counted, 1, &mut len).is_null());
            assert_eq!(weida_zmq_subscription_counts_count(counted, 1), 0);
            weida_zmq_subscription_counts_drop(counted);
            weida_zmq_subscriptions_drop(s);
        }
    }

    #[test]
    fn the_message_form_is_written_and_read_back() {
        // SAFETY: live handles, readable bytes, writable out-parameters.
        unsafe {
            let mut message = null_mut();
            assert_eq!(
                weida_zmq_subscription_write_message_form(1, b"topic".as_ptr(), 5, &mut message),
                0
            );
            let mut len = 0;
            let frame = crate::message::weida_zmq_message_frame_data(message, 0, &mut len);
            let frame = std::slice::from_raw_parts(frame, len);
            assert_eq!(frame, b"\x01topic");
            let (mut subscribe, mut prefix, mut prefix_len) = (9, null(), 0);
            assert_eq!(
                weida_zmq_subscription_read_message_form(
                    frame.as_ptr(),
                    frame.len(),
                    &mut subscribe,
                    &mut prefix,
                    &mut prefix_len
                ),
                1
            );
            assert_eq!(subscribe, 1);
            assert_eq!(std::slice::from_raw_parts(prefix, prefix_len), b"topic");
            assert_eq!(
                weida_zmq_subscription_read_message_form(
                    b"plain".as_ptr(),
                    5,
                    &mut subscribe,
                    &mut prefix,
                    &mut prefix_len
                ),
                0,
                "a message without the prefix has no effect on subscriptions"
            );
            assert_eq!(
                weida_zmq_subscription_write_message_form(0, null(), 2, &mut message),
                -WEIDA_ZMQ_EINVAL
            );
            crate::message::weida_zmq_message_drop(message);
        }
    }
}
