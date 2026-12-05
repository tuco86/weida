//! The value conventions of docs/c/README.md R7: counts, durations,
//! optionals, enumerations, and the builder handle every configuration is.

use std::ffi::{c_char, c_int};
use std::sync::Mutex;
use std::time::Duration;

use crate::error::{EINVAL, fail_abi, guard, null_arg};
use crate::handle::{borrow, bytes, cstr, into_handle, out_ptr, write_out};

/// `-EINVAL` for an enumeration argument outside its constants.
pub fn invalid_enum() -> c_int {
    fail_abi(EINVAL, c"an enumeration argument was out of range")
}

/// `-EINVAL` for a numeric argument outside its range.
pub fn out_of_range() -> c_int {
    fail_abi(EINVAL, c"an argument was out of range")
}

/// An enumeration whose constants are its wire values.
pub fn wire<T>(v: c_int, from: fn(u64) -> Option<T>) -> Result<T, c_int> {
    let v = u64::try_from(v).map_err(|_| invalid_enum())?;
    from(v).ok_or_else(invalid_enum)
}

/// A count in (R7): above `usize::MAX` it becomes `usize::MAX`.
pub fn count(v: u64) -> usize {
    usize::try_from(v).unwrap_or(usize::MAX)
}

/// A duration in (R7), in milliseconds.
pub fn ms(v: u64) -> Duration {
    Duration::from_millis(v)
}

/// An optional value in (R7): negative is `None`.
pub fn optional(v: i64) -> Option<u64> {
    u64::try_from(v).ok()
}

/// A builder handle: a configuration value under a mutex.
pub trait Builder {
    type Value: Clone;
    fn cell(&self) -> &Mutex<Self::Value>;

    /// A copy of the value, taken by the call that hands it on.
    fn get(&self) -> Self::Value {
        self.cell()
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }
}

/// Writes a new handle holding `value` to `out`.
pub fn create<B>(out: *mut *mut B, value: B) -> c_int {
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
pub unsafe fn update<B: Builder>(h: *const B, f: impl FnOnce(&mut B::Value)) -> c_int {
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
pub unsafe fn try_update<B: Builder>(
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
pub unsafe fn value_or_default<B: Builder>(h: *const B) -> Result<B::Value, c_int>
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
pub unsafe fn optional_str(s: *const c_char) -> Result<Option<String>, c_int> {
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
pub unsafe fn optional_bytes(data: *const u8, len: usize) -> Result<Option<Vec<u8>>, c_int> {
    if data.is_null() {
        return if len == 0 { Ok(None) } else { Err(null_arg()) };
    }
    // SAFETY: forwarded from this function's contract.
    Ok(Some(unsafe { bytes(data, len) }?.to_vec()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn counts_saturate_and_optionals_drop_negatives() {
        assert_eq!(count(7), 7);
        assert_eq!(optional(-1), None);
        assert_eq!(optional(0), Some(0));
        assert_eq!(ms(1500), Duration::from_millis(1500));
    }

    #[test]
    fn an_enumeration_takes_its_wire_values_only() {
        let from = |v: u64| (v < 3).then_some(v);
        assert_eq!(wire(2, from), Ok(2));
        assert_eq!(wire(3, from), Err(-EINVAL));
        assert_eq!(wire(-1, from), Err(-EINVAL));
    }

    struct Cell(Mutex<u32>);

    impl Builder for Cell {
        type Value = u32;
        fn cell(&self) -> &Mutex<u32> {
            &self.0
        }
    }

    #[test]
    fn a_builder_hands_on_a_copy() {
        let cell = Cell(Mutex::new(4));
        assert_eq!(cell.get(), 4);
        *cell.0.lock().expect("unpoisoned") = 5;
        assert_eq!(cell.get(), 5);
    }

    fn cell(v: u32) -> *mut Cell {
        into_handle(Cell(Mutex::new(v)))
    }

    #[test]
    fn create_writes_a_handle_and_refuses_a_null_out() {
        let mut out: *mut Cell = std::ptr::null_mut();
        assert_eq!(create(&mut out, Cell(Mutex::new(1))), 0);
        // SAFETY: `out` is a live handle made by `create`.
        assert_eq!(unsafe { borrow(out) }.expect("live").get(), 1);
        assert_eq!(
            create(std::ptr::null_mut::<*mut Cell>(), Cell(Mutex::new(1))),
            -EINVAL
        );
    }

    #[test]
    fn update_and_try_update_change_the_value_and_a_refusal_leaves_it() {
        let h = cell(1);
        // SAFETY: `h` is a live handle; NULL is refused on purpose.
        unsafe {
            assert_eq!(update(h, |v| *v = 2), 0);
            assert_eq!(
                try_update(h, |v| {
                    *v = 3;
                    Ok(())
                }),
                0
            );
            assert_eq!(
                try_update(h, |v| {
                    *v = 9;
                    Err(-EINVAL)
                }),
                -EINVAL
            );
            assert_eq!(borrow(h).expect("live").get(), 3);
            assert_eq!(update(std::ptr::null::<Cell>(), |v| *v = 0), -EINVAL);
        }
    }

    #[test]
    fn null_stands_for_the_default_of_a_builder_argument() {
        let h = cell(7);
        // SAFETY: `h` is a live handle or NULL.
        unsafe {
            assert_eq!(value_or_default(h), Ok(7));
            assert_eq!(value_or_default(std::ptr::null::<Cell>()), Ok(0));
        }
    }

    #[test]
    fn optional_text_and_bytes_are_none_for_null() {
        // SAFETY: NULL, a C string and readable bytes.
        unsafe {
            assert_eq!(optional_str(std::ptr::null()), Ok(None));
            assert_eq!(optional_str(c"a".as_ptr()), Ok(Some("a".to_owned())));
            assert_eq!(optional_bytes(std::ptr::null(), 0), Ok(None));
            assert_eq!(optional_bytes(std::ptr::null(), 2), Err(-EINVAL));
            assert_eq!(optional_bytes(b"".as_ptr(), 0), Ok(Some(Vec::new())));
            assert_eq!(optional_bytes(b"xy".as_ptr(), 2), Ok(Some(b"xy".to_vec())));
        }
    }
}
