//! `Message`: a protocol header and an application body, as a handle
//! (docs/c/nng.md, "Messages"; R7, R8).

use std::ffi::c_int;
use std::sync::Mutex;

use weida_c_core::value::{Builder, create, try_update, update};
use weida_c_core::{
    borrow, bytes, guard, guard_or, guard_ptr, guard_void, into_handle, out_ptr, release, write_out,
};
use weida_nng_rs::Message;

use crate::error::fail;

/// One SP message (`Message`): the protocol header the protocols write and
/// read, and the application body they do not look at. A value under a
/// mutex: what a receive returns, and what a raw socket sends.
///
/// The byte getters (`weida_nng_message_header`, `_body`) return a pointer
/// into the message that stays valid **until the message is changed by one
/// of the `_header_u32` functions or `_split_header_off_body`, or dropped**;
/// do not change a message while another thread reads it.
pub struct weida_nng_message {
    cell: Mutex<Message>,
}

impl Builder for weida_nng_message {
    type Value = Message;
    fn cell(&self) -> &Mutex<Message> {
        &self.cell
    }
}

impl weida_nng_message {
    pub(crate) fn new(message: Message) -> weida_nng_message {
        weida_nng_message {
            cell: Mutex::new(message),
        }
    }

    pub(crate) fn handle(message: Message) -> *mut weida_nng_message {
        into_handle(weida_nng_message::new(message))
    }
}

/// Creates an empty message: no header, no body (`Message::new`). Release
/// it with `weida_nng_message_drop`.
///
/// # Safety
///
/// `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_message_new(out: *mut *mut weida_nng_message) -> c_int {
    create(out, weida_nng_message::new(Message::new()))
}

/// Creates a message carrying a copy of `data` as its body and no header
/// (`Message::from_body`). `data` may be NULL only when `len` is 0.
///
/// # Safety
///
/// `data` is NULL or `len` readable bytes; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_message_from_body(
    data: *const u8,
    len: usize,
    out: *mut *mut weida_nng_message,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let body = unsafe { bytes(data, len) }?.to_vec();
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, weida_nng_message::handle(Message::from_body(body))) };
        Ok(0)
    })
}

/// Creates a message with both halves given, copied (`Message::from_parts`).
/// Either pointer may be NULL only with its length 0.
///
/// # Safety
///
/// Each pointer is NULL or its length of readable bytes; `out` is NULL or
/// writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_message_from_parts(
    header: *const u8,
    header_len: usize,
    body: *const u8,
    body_len: usize,
    out: *mut *mut weida_nng_message,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let (header, body) = unsafe { (bytes(header, header_len)?, bytes(body, body_len)?) };
        let message = Message::from_parts(header, body.to_vec());
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, weida_nng_message::handle(message)) };
        Ok(0)
    })
}

/// Creates another message with the same header and body; the body is
/// shared, not copied (`Message::clone`).
///
/// # Safety
///
/// `m` is NULL or a live message; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_message_clone(
    m: *const weida_nng_message,
    out: *mut *mut weida_nng_message,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let message = unsafe { borrow(m) }?.get();
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, weida_nng_message::handle(message)) };
        Ok(0)
    })
}

/// The protocol header: the tag stack, the hop count, the pipe id, whatever
/// the protocol puts in front of the body, or nothing (`Message::header`).
/// `*len_out` (NULL allowed) receives the length; the pointer is never NULL
/// for a live message and is valid as the type's documentation says.
///
/// # Safety
///
/// `m` is NULL or a live message; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_message_header(
    m: *const weida_nng_message,
    len_out: *mut usize,
) -> *const u8 {
    // SAFETY: forwarded from this function's contract.
    guard_ptr(|| unsafe { view(m, len_out, |m| m.header()) })
}

/// The application body (`Message::body`), as `weida_nng_message_header`.
///
/// # Safety
///
/// `m` is NULL or a live message; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_message_body(
    m: *const weida_nng_message,
    len_out: *mut usize,
) -> *const u8 {
    // SAFETY: forwarded from this function's contract.
    guard_ptr(|| unsafe { view(m, len_out, |m| m.body()) })
}

/// A pointer into the message and its length; NULL for a NULL handle.
///
/// # Safety
///
/// `m` is NULL or a live message; `len_out` is NULL or writable.
unsafe fn view(
    m: *const weida_nng_message,
    len_out: *mut usize,
    part: impl FnOnce(&Message) -> &[u8],
) -> *const u8 {
    // SAFETY: forwarded from this function's contract.
    let Ok(m) = (unsafe { borrow(m) }) else {
        return std::ptr::null();
    };
    let guard = m.cell.lock().unwrap_or_else(|e| e.into_inner());
    let slice = part(&guard);
    if !len_out.is_null() {
        // SAFETY: by the caller's contract a non-NULL `len_out` is writable.
        unsafe { len_out.write(slice.len()) };
    }
    // The storage is the message's own and stays where it is until the
    // message is changed or dropped, which the type documents.
    slice.as_ptr()
}

/// The body's length in bytes (`Message::len`, `nng_msg_len`); 0 for NULL.
///
/// # Safety
///
/// `m` is NULL or a live message.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_message_len(m: *const weida_nng_message) -> usize {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || unsafe { borrow(m) }.map_or(0, |m| m.get().len()))
}

/// 1 when the body is empty, the header notwithstanding (`Message::is_empty`),
/// 0 when it is not; 1 for NULL.
///
/// # Safety
///
/// `m` is NULL or a live message.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_message_is_empty(m: *const weida_nng_message) -> c_int {
    // SAFETY: forwarded from this function's contract.
    guard_or(1, || {
        unsafe { borrow(m) }.map_or(1, |m| c_int::from(m.get().is_empty()))
    })
}

/// The octets the message occupies on the wire, header and body, the size
/// field excluded (`Message::wire_len`); 0 for NULL.
///
/// # Safety
///
/// `m` is NULL or a live message.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_message_wire_len(m: *const weida_nng_message) -> usize {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || unsafe { borrow(m) }.map_or(0, |m| m.get().wire_len()))
}

/// Appends a 32-bit word, big endian, to the end of the header
/// (`Message::append_header_u32`). Invalidates pointers into the header.
///
/// # Safety
///
/// `m` is NULL or a live message.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_message_append_header_u32(
    m: *const weida_nng_message,
    word: u32,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(m, |m| m.append_header_u32(word)) }
}

/// Inserts a 32-bit word at the front of the header
/// (`Message::insert_header_u32`). Invalidates pointers into the header.
///
/// # Safety
///
/// `m` is NULL or a live message.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_message_insert_header_u32(
    m: *const weida_nng_message,
    word: u32,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(m, |m| m.insert_header_u32(word)) }
}

/// Removes a 32-bit word from the front of the header and writes it to
/// `*out` (`Message::trim_header_u32`): 1 when there was one, 0 when fewer
/// than four octets remained. Invalidates pointers into the header.
///
/// # Safety
///
/// `m` is NULL or a live message; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_message_trim_header_u32(
    m: *const weida_nng_message,
    out: *mut u32,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { take_word(m, out, Message::trim_header_u32) }
}

/// Removes a 32-bit word from the end of the header and writes it to `*out`
/// (`Message::chop_header_u32`): 1 when there was one, 0 when fewer than four
/// octets remained. Invalidates pointers into the header.
///
/// # Safety
///
/// `m` is NULL or a live message; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_message_chop_header_u32(
    m: *const weida_nng_message,
    out: *mut u32,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { take_word(m, out, Message::chop_header_u32) }
}

/// # Safety
///
/// `m` is NULL or a live message; `out` is NULL or writable.
unsafe fn take_word(
    m: *const weida_nng_message,
    out: *mut u32,
    take: fn(&mut Message) -> Option<u32>,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        let mut word = None;
        // SAFETY: forwarded from this function's contract.
        let rc = unsafe { update(m, |m| word = take(m)) };
        if rc < 0 {
            return Err(rc);
        }
        match word {
            Some(word) => {
                // SAFETY: `out` passed `out_ptr`.
                unsafe { write_out(out, word) };
                Ok(1)
            }
            None => Ok(0),
        }
    })
}

/// Moves the first `len` bytes of the body into the header
/// (`Message::split_header_off_body`): what a cooked socket does with an
/// arriving message, and what a raw caller does with the tag stack it
/// received in the body. `-WEIDA_NNG_EPROTO` when the body is shorter than
/// `len`; the message is then unchanged. Invalidates pointers into the
/// message.
///
/// # Safety
///
/// `m` is NULL or a live message.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_message_split_header_off_body(
    m: *const weida_nng_message,
    len: usize,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { try_update(m, |m| m.split_header_off_body(len).map_err(fail)) }
}

/// The length of the message's whole wire form: the 8-octet size field, the
/// header and the body (`Message::encode`); 0 for NULL.
///
/// # Safety
///
/// `m` is NULL or a live message.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_message_encoded_len(m: *const weida_nng_message) -> usize {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || {
        unsafe { borrow(m) }.map_or(0, |m| m.get().encode().len())
    })
}

/// Writes the message's whole wire form (`Message::encode`, `write_to`) to
/// `buf` and its length to `*out_len`. `-WEIDA_NNG_EINVAL` when `cap` is
/// below `weida_nng_message_encoded_len`; nothing is written then.
///
/// # Safety
///
/// `m` is NULL or a live message; `buf` is NULL or `cap` writable bytes;
/// `out_len` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_message_encode(
    m: *const weida_nng_message,
    buf: *mut u8,
    cap: usize,
    out_len: *mut usize,
) -> c_int {
    guard(|| {
        let out_len = out_ptr(out_len)?;
        // SAFETY: forwarded from this function's contract.
        let wire = unsafe { borrow(m) }?.get().encode();
        if wire.len() > cap {
            return Err(weida_c_core::fail_abi(
                weida_c_core::EINVAL,
                c"the buffer is smaller than the encoded message",
            ));
        }
        if !wire.is_empty() {
            let buf = out_ptr(buf)?;
            // SAFETY: `buf` passed `out_ptr` and holds `cap >= wire.len()`
            // writable bytes by the caller's contract.
            unsafe { buf.copy_from_nonoverlapping(wire.as_ptr(), wire.len()) };
        }
        // SAFETY: `out_len` passed `out_ptr`.
        unsafe { write_out(out_len, wire.len()) };
        Ok(0)
    })
}

/// 1 when both messages have the same header and body (`Message`'s `Eq`), 0
/// when they differ; 0 when either is NULL.
///
/// # Safety
///
/// `a` and `b` are NULL or live messages.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_message_equals(
    a: *const weida_nng_message,
    b: *const weida_nng_message,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || unsafe {
        match (borrow(a), borrow(b)) {
            (Ok(a), Ok(b)) => c_int::from(a.get() == b.get()),
            _ => 0,
        }
    })
}

/// Releases a message. NULL does nothing.
///
/// # Safety
///
/// `m` is NULL or a live message, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_message_drop(m: *mut weida_nng_message) {
    // SAFETY: forwarded from this function's contract.
    guard_void(|| drop(unsafe { release(m) }));
}

/// Judges the 8-octet size field of a message against `max_body_bytes`
/// (`declared_len`), before any body is allocated: 0 and `*out` the number
/// of octets that follow, or `-WEIDA_NNG_EMSGSIZE` when the peer declared
/// more. `max_body_bytes` of `WEIDA_NNG_RECV_MAX_SIZE_UNLIMITED` is no
/// limit.
///
/// # Safety
///
/// `size_field` is NULL or 8 readable bytes; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_declared_len(
    size_field: *const u8,
    max_body_bytes: u64,
    out: *mut u64,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let field = unsafe { bytes(size_field, 8) }?;
        if field.len() != 8 {
            return Err(weida_c_core::null_arg());
        }
        let mut octets = [0u8; 8];
        octets.copy_from_slice(field);
        let len = weida_nng_rs::message::declared_len(octets, max_body_bytes).map_err(fail)?;
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, len as u64) };
        Ok(0)
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::WEIDA_NNG_EMSGSIZE;
    use crate::error::WEIDA_NNG_EPROTO;
    use crate::machinery::WEIDA_NNG_EINVAL;
    use std::ptr::{null, null_mut};

    fn parts(header: &[u8], body: &[u8]) -> *mut weida_nng_message {
        let mut m = null_mut();
        // SAFETY: readable slices and a writable out-parameter.
        let rc = unsafe {
            weida_nng_message_from_parts(
                header.as_ptr(),
                header.len(),
                body.as_ptr(),
                body.len(),
                &mut m,
            )
        };
        assert_eq!(rc, 0);
        m
    }

    fn slice(ptr: *const u8, len: usize) -> Vec<u8> {
        assert!(!ptr.is_null());
        // SAFETY: a getter's non-NULL result points to `len` bytes.
        unsafe { std::slice::from_raw_parts(ptr, len) }.to_vec()
    }

    #[test]
    fn the_halves_read_back_and_an_empty_message_still_has_pointers() {
        let m = parts(b"\x00\x00\x00\x01", b"body");
        let (mut hl, mut bl) = (0, 0);
        // SAFETY: a live message and writable lengths.
        unsafe {
            assert_eq!(
                slice(weida_nng_message_header(m, &mut hl), hl),
                b"\x00\x00\x00\x01"
            );
            assert_eq!(slice(weida_nng_message_body(m, &mut bl), bl), b"body");
            assert_eq!(weida_nng_message_len(m), 4);
            assert_eq!(weida_nng_message_wire_len(m), 8);
            assert_eq!(weida_nng_message_is_empty(m), 0);
            weida_nng_message_drop(m);
        }
        let mut empty = null_mut();
        // SAFETY: a writable out-parameter; a live message.
        unsafe {
            assert_eq!(weida_nng_message_new(&mut empty), 0);
            let mut len = 9;
            assert!(!weida_nng_message_body(empty, &mut len).is_null());
            assert_eq!(len, 0);
            assert_eq!(weida_nng_message_is_empty(empty), 1);
            weida_nng_message_drop(empty);
        }
    }

    #[test]
    fn header_words_are_big_endian_and_come_off_either_end() {
        let mut m = null_mut();
        // SAFETY: a writable out-parameter; live message throughout.
        unsafe {
            assert_eq!(weida_nng_message_from_body(b"x".as_ptr(), 1, &mut m), 0);
            assert_eq!(weida_nng_message_append_header_u32(m, 2), 0);
            assert_eq!(weida_nng_message_insert_header_u32(m, 1), 0);
            let mut len = 0;
            assert_eq!(
                slice(weida_nng_message_header(m, &mut len), len),
                [0, 0, 0, 1, 0, 0, 0, 2]
            );
            let mut word = 0;
            assert_eq!(weida_nng_message_trim_header_u32(m, &mut word), 1);
            assert_eq!(word, 1);
            assert_eq!(weida_nng_message_chop_header_u32(m, &mut word), 1);
            assert_eq!(word, 2);
            word = 77;
            assert_eq!(weida_nng_message_trim_header_u32(m, &mut word), 0);
            assert_eq!(word, 77, "an absent word writes nothing");
            assert_eq!(
                weida_nng_message_trim_header_u32(null(), &mut word),
                -WEIDA_NNG_EINVAL
            );
            weida_nng_message_drop(m);
        }
    }

    #[test]
    fn a_split_moves_the_front_of_the_body_or_leaves_the_message_alone() {
        let m = parts(b"", b"\x80\x00\x00\x07payload");
        // SAFETY: a live message throughout.
        unsafe {
            assert_eq!(
                weida_nng_message_split_header_off_body(m, 100),
                -WEIDA_NNG_EPROTO
            );
            assert_eq!(weida_nng_message_len(m), 11);
            assert_eq!(weida_nng_message_split_header_off_body(m, 4), 0);
            let mut len = 0;
            assert_eq!(
                slice(weida_nng_message_header(m, &mut len), len),
                [0x80, 0, 0, 7]
            );
            assert_eq!(slice(weida_nng_message_body(m, &mut len), len), b"payload");
            weida_nng_message_drop(m);
        }
    }

    #[test]
    fn the_wire_form_is_the_size_field_the_header_and_the_body() {
        let m = parts(b"\x01\x02", b"ab");
        let mut wire = [0u8; 32];
        let mut written = 0;
        // SAFETY: a live message, a writable buffer and length.
        unsafe {
            assert_eq!(weida_nng_message_encoded_len(m), 12);
            assert_eq!(
                weida_nng_message_encode(m, wire.as_mut_ptr(), 11, &mut written),
                -WEIDA_NNG_EINVAL
            );
            assert_eq!(
                weida_nng_message_encode(m, wire.as_mut_ptr(), wire.len(), &mut written),
                0
            );
            assert_eq!(written, 12);
            assert_eq!(&wire[..12], b"\0\0\0\0\0\0\0\x04\x01\x02ab");
            weida_nng_message_drop(m);
        }
    }

    #[test]
    fn equality_compares_header_and_body_and_a_clone_is_equal() {
        let (a, b) = (parts(b"h", b"b"), parts(b"h", b"c"));
        let mut c = null_mut();
        // SAFETY: live messages and a writable out-parameter.
        unsafe {
            assert_eq!(weida_nng_message_clone(a, &mut c), 0);
            assert_eq!(weida_nng_message_equals(a, c), 1);
            assert_eq!(weida_nng_message_equals(a, b), 0);
            assert_eq!(weida_nng_message_equals(a, null()), 0);
            for m in [a, b, c] {
                weida_nng_message_drop(m);
            }
        }
    }

    #[test]
    fn a_declared_length_over_the_limit_is_refused_before_any_allocation() {
        let mut out = 0u64;
        let field = 1024u64.to_be_bytes();
        // SAFETY: eight readable bytes and a writable out-parameter.
        unsafe {
            assert_eq!(weida_nng_declared_len(field.as_ptr(), 2048, &mut out), 0);
            assert_eq!(out, 1024);
            assert_eq!(
                weida_nng_declared_len(field.as_ptr(), 512, &mut out),
                -WEIDA_NNG_EMSGSIZE
            );
            assert_eq!(weida_nng_declared_len(field.as_ptr(), 0, &mut out), 0);
            assert_eq!(
                weida_nng_declared_len(null(), 0, &mut out),
                -WEIDA_NNG_EINVAL
            );
        }
    }
}
