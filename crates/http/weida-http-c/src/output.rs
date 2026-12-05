//! Small read-only handles a call hands out: an owned text and a chunk of a
//! body (docs/c/http.md, "Results").

use std::ffi::c_char;

use bytes::Bytes;
use weida_c_core::{CText, borrow, guard_or, guard_ptr, guard_void, release, text_out};

/// An owned text a call hands out (R7): NUL-terminated with its exact byte
/// length, so an interior NUL is representable.
pub struct weida_http_text {
    text: CText,
}

impl weida_http_text {
    pub(crate) fn new(text: &str) -> weida_http_text {
        weida_http_text {
            text: CText::new(text),
        }
    }
}

/// The text (R7 string getter); `len_out` (NULL allowed) receives its byte
/// length. Valid until the handle is dropped; NULL for NULL.
///
/// # Safety
///
/// `t` is NULL or a live text; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_text_data(
    t: *const weida_http_text,
    len_out: *mut usize,
) -> *const c_char {
    guard_ptr(|| {
        // SAFETY: forwarded from this function's contract.
        let Ok(t) = (unsafe { borrow(t) }) else {
            return std::ptr::null();
        };
        // SAFETY: forwarded from this function's contract; the text lives as
        // long as the handle.
        unsafe { text_out(Some(&t.text), len_out) }
    })
}

/// Releases a text. NULL does nothing.
///
/// # Safety
///
/// `t` is NULL or a live text, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_text_drop(t: *mut weida_http_text) {
    // SAFETY: forwarded from this function's contract.
    guard_void(|| drop(unsafe { release(t) }));
}

/// One chunk of a body, read only: the bytes a read off the connection
/// handed over, owned by the handle (no copy was made to hand them out).
pub struct weida_http_chunk {
    data: Bytes,
}

impl weida_http_chunk {
    pub(crate) fn new(data: Bytes) -> weida_http_chunk {
        weida_http_chunk { data }
    }
}

/// The chunk's bytes; `len_out` (NULL allowed) receives their count. Never
/// NULL for a live chunk (a chunk is never empty, but the pointer is valid
/// for 0 bytes too); valid until the handle is dropped; NULL for NULL.
///
/// # Safety
///
/// `c` is NULL or a live chunk; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_chunk_data(
    c: *const weida_http_chunk,
    len_out: *mut usize,
) -> *const u8 {
    guard_ptr(|| {
        // SAFETY: forwarded from this function's contract.
        let Ok(c) = (unsafe { borrow(c) }) else {
            return std::ptr::null();
        };
        if !len_out.is_null() {
            // SAFETY: a non-NULL `len_out` is writable by this function's
            // contract.
            unsafe { len_out.write(c.data.len()) };
        }
        // SAFETY: the bytes live as long as the handle, which the caller
        // keeps for as long as it reads them; the borrow above only counted
        // a reference for this call.
        c.data.as_ptr()
    })
}

/// The chunk's length in bytes; 0 for NULL.
///
/// # Safety
///
/// `c` is NULL or a live chunk.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_chunk_len(c: *const weida_http_chunk) -> usize {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || unsafe { borrow(c) }.map_or(0, |c| c.data.len()))
}

/// Releases a chunk. NULL does nothing.
///
/// # Safety
///
/// `c` is NULL or a live chunk, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_chunk_drop(c: *mut weida_http_chunk) {
    // SAFETY: forwarded from this function's contract.
    guard_void(|| drop(unsafe { release(c) }));
}

#[cfg(test)]
mod tests {
    use super::*;
    use weida_c_core::into_handle;

    #[test]
    fn a_chunk_reads_back_its_bytes_and_length() {
        let c = into_handle(weida_http_chunk::new(Bytes::from_static(b"abc")));
        let mut len = 0;
        // SAFETY: a live chunk and a writable length.
        unsafe {
            let data = weida_http_chunk_data(c, &mut len);
            assert_eq!(std::slice::from_raw_parts(data, len), b"abc");
            assert_eq!(weida_http_chunk_len(c), 3);
            assert!(weida_http_chunk_data(c, std::ptr::null_mut()) == data);
            weida_http_chunk_drop(c);
            assert!(weida_http_chunk_data(std::ptr::null(), &mut len).is_null());
            assert_eq!(weida_http_chunk_len(std::ptr::null()), 0);
        }
    }

    #[test]
    fn a_text_keeps_an_interior_nul_in_its_length() {
        let t = into_handle(weida_http_text::new("a\0b"));
        let mut len = 0;
        // SAFETY: a live text and a writable length.
        unsafe {
            let data = weida_http_text_data(t, &mut len);
            assert_eq!(len, 3);
            assert_eq!(std::slice::from_raw_parts(data.cast::<u8>(), len), b"a\0b");
            weida_http_text_drop(t);
        }
    }
}
