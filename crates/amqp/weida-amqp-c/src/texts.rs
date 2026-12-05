//! The strings and byte runs a handle's getters hand out (R7): NUL-terminated
//! with their exact length, valid until the handle is dropped.
//!
//! A getter of a handle that can still change (a message under construction,
//! a terminus read back from a link) cannot point into the value itself: the
//! next setter would move it. The handle keeps what its getters returned
//! here instead, one copy per distinct content, so a pointer stays valid for
//! the life of the handle however the value changes, and a caller that reads
//! the same field a million times costs one allocation.

use std::collections::HashMap;
use std::ffi::c_char;
use std::sync::Mutex;

use weida_c_core::{CText, text_out};

/// The copies a handle's getters handed out.
#[derive(Default)]
pub(crate) struct Texts {
    kept: Mutex<HashMap<Vec<u8>, CText>>,
}

impl Texts {
    /// `bytes` as a getter returns it: a pointer valid until the handle is
    /// dropped, and the length through `len_out` when that is not NULL.
    ///
    /// # Safety
    ///
    /// `len_out` is NULL or writable.
    pub(crate) unsafe fn get(&self, bytes: &[u8], len_out: *mut usize) -> *const c_char {
        let mut kept = self.kept.lock().unwrap_or_else(|e| e.into_inner());
        let text = kept
            .entry(bytes.to_vec())
            .or_insert_with(|| CText::new(bytes));
        // SAFETY: forwarded from this function's contract. The text is
        // never removed or moved (its bytes are on the heap) until `self`
        // is dropped.
        unsafe { text_out(Some(text), len_out) }
    }

    /// `None` as a getter returns it: NULL, and a length of 0.
    ///
    /// # Safety
    ///
    /// `len_out` is NULL or writable.
    pub(crate) unsafe fn none(len_out: *mut usize) -> *const c_char {
        if !len_out.is_null() {
            // SAFETY: by this function's contract a non-NULL `len_out` is
            // writable.
            unsafe { len_out.write(0) };
        }
        std::ptr::null()
    }

    /// `bytes`, or NULL for `None`.
    ///
    /// # Safety
    ///
    /// `len_out` is NULL or writable.
    pub(crate) unsafe fn opt(&self, bytes: Option<&[u8]>, len_out: *mut usize) -> *const c_char {
        match bytes {
            // SAFETY: forwarded from this function's contract.
            Some(bytes) => unsafe { self.get(bytes, len_out) },
            // SAFETY: as above.
            None => unsafe { Self::none(len_out) },
        }
    }
}
