//! Small read-only handles and value structs an op or a call hands out: a
//! list of byte strings, and what a disconnect discarded or a publish
//! reached (docs/c/zmq.md, "Results").

use std::ffi::c_int;

use weida_c_core::{borrow, guard_or, guard_ptr, guard_void, release};

/// A list of byte strings, read only: the prefixes a SUB or XSUB holds
/// (`subscriptions`), the prefixes of a table (`Subscriptions::prefixes`)
/// and the credential frames of a ZAP request.
pub struct weida_zmq_byte_list {
    items: Vec<Vec<u8>>,
}

impl weida_zmq_byte_list {
    pub(crate) fn new(items: Vec<Vec<u8>>) -> weida_zmq_byte_list {
        weida_zmq_byte_list { items }
    }
}

/// How many byte strings the list has; 0 for NULL.
///
/// # Safety
///
/// `l` is NULL or a live list.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_byte_list_len(l: *const weida_zmq_byte_list) -> usize {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || unsafe { borrow(l) }.map_or(0, |l| l.items.len()))
}

/// The `index`th byte string, with its length in `len_out` (NULL allowed);
/// NULL past the end. An empty string is a non-NULL pointer and a length of
/// 0. Valid until the list is dropped.
///
/// # Safety
///
/// `l` is NULL or a live list; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_byte_list_at(
    l: *const weida_zmq_byte_list,
    index: usize,
    len_out: *mut usize,
) -> *const u8 {
    guard_ptr(|| {
        // SAFETY: forwarded from this function's contract.
        let Ok(l) = (unsafe { borrow(l) }) else {
            return std::ptr::null();
        };
        let Some(item) = l.items.get(index) else {
            return std::ptr::null();
        };
        if !len_out.is_null() {
            // SAFETY: a non-NULL `len_out` is writable by the contract.
            unsafe { len_out.write(item.len()) };
        }
        item.as_ptr()
    })
}

/// Releases a list. NULL does nothing.
///
/// # Safety
///
/// `l` is NULL or a live list, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_byte_list_drop(l: *mut weida_zmq_byte_list) {
    // SAFETY: forwarded from this function's contract.
    guard_void(|| drop(unsafe { release(l) }));
}

/// What `disconnect` discarded (`Discarded`): the messages queued for the
/// peer and never sent, and the messages received from it and never read.
#[repr(C)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct weida_zmq_discarded {
    /// `Discarded::outgoing`.
    pub outgoing: u64,
    /// `Discarded::incoming`.
    pub incoming: u64,
}

/// What a publish reached (`Published`): a publisher never blocks, so this
/// is the only place the numbers exist.
#[repr(C)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct weida_zmq_published {
    /// `Published::delivered`: subscribers whose queue took a copy.
    pub delivered: u64,
    /// `Published::dropped`: subscribers that matched but whose queue was
    /// full, so their copy was dropped.
    pub dropped: u64,
    /// `Published::unmatched`: subscribers whose subscriptions did not match.
    pub unmatched: u64,
}

pub(crate) fn sent_wire(sent: weida_zmq_rs::Sent) -> c_int {
    match sent {
        weida_zmq_rs::Sent::Queued => crate::values::WEIDA_ZMQ_SENT_QUEUED,
        weida_zmq_rs::Sent::Dropped => crate::values::WEIDA_ZMQ_SENT_DROPPED,
    }
}

impl From<weida_zmq_rs::Published> for weida_zmq_published {
    fn from(p: weida_zmq_rs::Published) -> weida_zmq_published {
        weida_zmq_published {
            delivered: p.delivered as u64,
            dropped: p.dropped as u64,
            unmatched: p.unmatched as u64,
        }
    }
}

impl From<weida_zmq_rs::Discarded> for weida_zmq_discarded {
    fn from(d: weida_zmq_rs::Discarded) -> weida_zmq_discarded {
        weida_zmq_discarded {
            outgoing: d.outgoing as u64,
            incoming: d.incoming as u64,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::ptr::{null, null_mut};
    use weida_c_core::into_handle;

    #[test]
    fn a_list_hands_out_its_strings_and_none_past_the_end() {
        let l = into_handle(weida_zmq_byte_list::new(vec![b"ab".to_vec(), Vec::new()]));
        let mut len = 9;
        // SAFETY: a live list and a writable length.
        unsafe {
            assert_eq!(weida_zmq_byte_list_len(l), 2);
            let first = weida_zmq_byte_list_at(l, 0, &mut len);
            assert_eq!(
                (std::slice::from_raw_parts(first, len), len),
                (&b"ab"[..], 2)
            );
            let second = weida_zmq_byte_list_at(l, 1, &mut len);
            assert!(!second.is_null());
            assert_eq!(len, 0, "an empty string is a pointer and a length of 0");
            assert!(weida_zmq_byte_list_at(l, 2, &mut len).is_null());
            assert_eq!(len, 0, "nothing is written past the end");
            assert!(weida_zmq_byte_list_at(null(), 0, null_mut()).is_null());
            assert_eq!(weida_zmq_byte_list_len(null()), 0);
            weida_zmq_byte_list_drop(l);
            weida_zmq_byte_list_drop(null_mut());
        }
    }

    #[test]
    fn the_reports_carry_every_counter_of_the_rust_values() {
        let published = weida_zmq_published::from(weida_zmq_rs::Published {
            delivered: 1,
            dropped: 2,
            unmatched: 3,
        });
        assert_eq!(
            (published.delivered, published.dropped, published.unmatched),
            (1, 2, 3)
        );
        let discarded = weida_zmq_discarded::from(weida_zmq_rs::Discarded {
            outgoing: 4,
            incoming: 5,
        });
        assert_eq!((discarded.outgoing, discarded.incoming), (4, 5));
        assert_eq!(sent_wire(weida_zmq_rs::Sent::Queued), 0);
        assert_eq!(sent_wire(weida_zmq_rs::Sent::Dropped), 1);
    }
}
