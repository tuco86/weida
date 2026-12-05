//! Builder handles and argument readers shared by the configuration modules
//! (docs/c/README.md R7): a configuration value under a mutex, one setter
//! per field, copied by the call that takes it.

use std::ffi::{c_char, c_int};

use weida_c_core::{borrow, bytes, cstr, guard, into_handle, null_arg, out_ptr, write_out};

pub(crate) use weida_c_core::value::{Builder, count, ms, optional, out_of_range, wire};

/// Writes a new handle holding `value` to `out`.
pub(crate) fn create<B>(out: *mut *mut B, value: B) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, into_handle(value)) };
        Ok(0)
    })
}

/// Runs an infallible setter on a live builder.
///
/// # Safety
///
/// `h` is NULL or a live handle of type `B`.
pub(crate) unsafe fn update<B: Builder>(h: *const B, f: impl FnOnce(&mut B::Value)) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let h = unsafe { borrow(h) }?;
        f(&mut h.cell().lock().unwrap_or_else(|e| e.into_inner()));
        Ok(0)
    })
}

/// Runs a setter that converts its argument first and may refuse it: the
/// value is left as it was when `f` fails.
///
/// # Safety
///
/// `h` is NULL or a live handle of type `B`.
pub(crate) unsafe fn try_update<B: Builder>(
    h: *const B,
    f: impl FnOnce(&mut B::Value) -> Result<(), c_int>,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let h = unsafe { borrow(h) }?;
        let mut value = h.cell().lock().unwrap_or_else(|e| e.into_inner());
        let mut next = value.clone();
        f(&mut next)?;
        *value = next;
        Ok(0)
    })
}

/// The value a builder argument stands for: a copy of the builder's, or
/// `T::default()` for NULL (R7, "Default-able parameters").
///
/// # Safety
///
/// `h` is NULL or a live handle of type `B`.
pub(crate) unsafe fn value_or_default<B: Builder>(h: *const B) -> Result<B::Value, c_int>
where
    B::Value: Default,
{
    if h.is_null() {
        return Ok(B::Value::default());
    }
    // SAFETY: forwarded from this function's contract.
    Ok(unsafe { borrow(h) }?.get())
}

/// An optional string in: NULL is `None`.
///
/// # Safety
///
/// `s` is NULL or a NUL-terminated string.
pub(crate) unsafe fn optional_str(s: *const c_char) -> Result<Option<String>, c_int> {
    if s.is_null() {
        return Ok(None);
    }
    // SAFETY: forwarded from this function's contract.
    Ok(Some(unsafe { cstr(s) }?.to_owned()))
}

/// Optional bytes in: NULL with `len == 0` is `None`, NULL with `len > 0`
/// is `-EINVAL`, anything else is the bytes (possibly none of them).
///
/// # Safety
///
/// `data` is NULL or points to `len` readable bytes.
pub(crate) unsafe fn optional_bytes(data: *const u8, len: usize) -> Result<Option<Vec<u8>>, c_int> {
    if data.is_null() {
        return if len == 0 { Ok(None) } else { Err(null_arg()) };
    }
    // SAFETY: forwarded from this function's contract.
    Ok(Some(unsafe { bytes(data, len) }?.to_vec()))
}
