//! `Condition`: an error condition and the text that came with it
//! (docs/c/amqp.md, "Conditions"; R7).
//!
//! A condition is a symbol the peer (or this library) chooses
//! (`amqp:not-found`, `amqp:link:stolen`, a vendor's own): the 28 the
//! specification names are listed in docs/c/amqp.md, but any string can
//! arrive, so a caller compares the name with the ones it knows and treats
//! another as unknown. A condition is read here; the functions that take one
//! (`weida_amqp_link_reject`, `_detach`, `weida_amqp_connection_close`,
//! `weida_amqp_session_end`) take its name and optional description as two
//! strings.

use std::ffi::{c_char, c_int};

use weida_amqp_rs::Condition;
use weida_c_core::value::optional_str;
use weida_c_core::{
    CText, borrow, cstr, guard, guard_or, guard_ptr, guard_void, into_handle, out_ptr, release,
    text_out, write_out,
};

/// An error condition (`Condition`): read only.
pub struct weida_amqp_condition {
    name: CText,
    description: Option<CText>,
    value: Condition,
}

impl weida_amqp_condition {
    pub(crate) fn new(value: Condition) -> weida_amqp_condition {
        weida_amqp_condition {
            name: CText::new(value.condition.as_str()),
            description: value.description.as_deref().map(CText::new),
            value,
        }
    }
}

/// The condition of the two strings a function takes: `None` for a NULL
/// name (the description is then ignored), the name alone for a NULL
/// description (`Condition::new`), both otherwise (`Condition::described`).
///
/// # Safety
///
/// `name` and `description` are NULL or NUL-terminated strings.
pub(crate) unsafe fn condition_arg(
    name: *const c_char,
    description: *const c_char,
) -> Result<Option<Condition>, c_int> {
    // SAFETY: forwarded from this function's contract.
    let Some(name) = unsafe { optional_str(name) }? else {
        return Ok(None);
    };
    // SAFETY: forwarded from this function's contract.
    Ok(Some(match unsafe { optional_str(description) }? {
        Some(description) => Condition::described(name, description),
        None => Condition::new(name),
    }))
}

/// Creates a condition (`Condition::new` with a NULL `description`,
/// `Condition::described` otherwise). Release the result with
/// `weida_amqp_condition_drop`.
///
/// # Safety
///
/// `name` is NULL or a NUL-terminated string; `description` is NULL or a
/// NUL-terminated string; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_condition_new(
    name: *const c_char,
    description: *const c_char,
    out: *mut *mut weida_amqp_condition,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let name = unsafe { cstr(name) }?;
        // SAFETY: forwarded from this function's contract.
        let value = match unsafe { optional_str(description) }? {
            Some(description) => Condition::described(name, description),
            None => Condition::new(name),
        };
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, into_handle(weida_amqp_condition::new(value))) };
        Ok(0)
    })
}

/// `Condition::condition`: the symbol naming what went wrong (R7 string
/// getter). Valid until the handle is dropped; NULL for NULL.
///
/// # Safety
///
/// `h` is NULL or a live condition; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_condition_name(
    h: *const weida_amqp_condition,
    len_out: *mut usize,
) -> *const c_char {
    guard_ptr(|| {
        // SAFETY: forwarded from this function's contract.
        let Ok(h) = (unsafe { borrow(h) }) else {
            return std::ptr::null();
        };
        // SAFETY: forwarded from this function's contract; the text lives
        // as long as the handle.
        unsafe { text_out(Some(&h.name), len_out) }
    })
}

/// `Condition::description`: loggable text, never a decision (R7 string
/// getter); NULL when there is none. Valid until the handle is dropped.
///
/// # Safety
///
/// `h` is NULL or a live condition; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_condition_description(
    h: *const weida_amqp_condition,
    len_out: *mut usize,
) -> *const c_char {
    guard_ptr(|| {
        // SAFETY: forwarded from this function's contract.
        let Ok(h) = (unsafe { borrow(h) }) else {
            return std::ptr::null();
        };
        // SAFETY: forwarded from this function's contract; the text lives
        // as long as the handle.
        unsafe { text_out(h.description.as_ref(), len_out) }
    })
}

/// Whether the condition has a description: 1 or 0; 0 for NULL.
///
/// # Safety
///
/// `h` is NULL or a live condition.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_condition_has_description(
    h: *const weida_amqp_condition,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || {
        unsafe { borrow(h) }.map_or(0, |h| c_int::from(h.value.description.is_some()))
    })
}

/// Releases a condition. NULL does nothing.
///
/// # Safety
///
/// `h` is NULL or a live condition, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_condition_drop(h: *mut weida_amqp_condition) {
    // SAFETY: forwarded from this function's contract.
    guard_void(|| drop(unsafe { release(h) }));
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_condition_reads_back_its_name_and_description() {
        let mut h = std::ptr::null_mut();
        // SAFETY: NUL-terminated strings and a writable out-parameter.
        unsafe {
            assert_eq!(
                weida_amqp_condition_new(c"amqp:not-found".as_ptr(), c"no node".as_ptr(), &mut h),
                0
            );
            let mut len = 0;
            let name = weida_amqp_condition_name(h, &mut len);
            assert_eq!(
                std::slice::from_raw_parts(name.cast::<u8>(), len),
                b"amqp:not-found"
            );
            assert_eq!(weida_amqp_condition_has_description(h), 1);
            let text = weida_amqp_condition_description(h, std::ptr::null_mut());
            assert_eq!(
                std::ffi::CStr::from_ptr(text).to_str().expect("UTF-8"),
                "no node"
            );
            weida_amqp_condition_drop(h);

            assert_eq!(
                weida_amqp_condition_new(c"x".as_ptr(), std::ptr::null(), &mut h),
                0
            );
            assert_eq!(weida_amqp_condition_has_description(h), 0);
            assert!(weida_amqp_condition_description(h, std::ptr::null_mut()).is_null());
            weida_amqp_condition_drop(h);
        }
    }

    #[test]
    fn two_strings_make_the_condition_a_function_takes() {
        // SAFETY: NULL and NUL-terminated strings.
        unsafe {
            assert_eq!(
                condition_arg(std::ptr::null(), c"ignored".as_ptr()),
                Ok(None)
            );
            assert_eq!(
                condition_arg(c"a".as_ptr(), std::ptr::null()),
                Ok(Some(Condition::new("a")))
            );
            assert_eq!(
                condition_arg(c"a".as_ptr(), c"b".as_ptr()),
                Ok(Some(Condition::described("a", "b")))
            );
        }
    }
}
