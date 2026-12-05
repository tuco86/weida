//! `Fields`: a builder the caller fills, and the read-only list a received
//! message's fields are (docs/c/http.md, "Fields").

use std::ffi::{c_char, c_int};
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use weida_c_core::value::{Builder, create};
use weida_c_core::{
    CText, borrow, bytes as bytes_arg, cstr, guard, guard_or, guard_ptr, guard_void, into_handle,
    out_ptr, release, text_out, write_out,
};
use weida_http_rs::Fields;

use crate::error::fail;

/// A list of fields under construction (`Fields`): names are lowercased on
/// entry, a value is kept as the caller gave it. Passed to a request, a
/// response or a finish with trailers, which copies it, so it may be
/// changed or dropped afterwards and used again. NULL stands for no fields
/// wherever one is taken.
pub struct weida_http_fields {
    value: Mutex<Fields>,
}

impl Builder for weida_http_fields {
    type Value = Fields;
    fn cell(&self) -> &Mutex<Fields> {
        &self.value
    }
}

impl weida_http_fields {
    /// The fields of a handle as they stand, or none for NULL (R7).
    ///
    /// # Safety
    ///
    /// `h` is NULL or a live fields handle.
    pub(crate) unsafe fn or_none(h: *const weida_http_fields) -> Result<Fields, c_int> {
        if h.is_null() {
            return Ok(Fields::new());
        }
        // SAFETY: forwarded from this function's contract.
        Ok(unsafe { borrow(h) }?.get())
    }
}

/// Creates an empty list. Release the result with `weida_http_fields_drop`.
///
/// # Safety
///
/// `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_fields_new(out: *mut *mut weida_http_fields) -> c_int {
    create(
        out,
        weida_http_fields {
            value: Mutex::new(Fields::new()),
        },
    )
}

/// Releases a list. NULL does nothing.
///
/// # Safety
///
/// `h` is NULL or a live list, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_fields_drop(h: *mut weida_http_fields) {
    // SAFETY: forwarded from this function's contract.
    guard_void(|| drop(unsafe { release(h) }));
}

/// Runs a mutation of the Rust `Fields` with a name and a value.
///
/// # Safety
///
/// As the exports': `h` live or NULL, `name` a C string or NULL, `value`
/// `len` readable bytes or NULL.
unsafe fn put(
    h: *const weida_http_fields,
    name: *const c_char,
    value: *const u8,
    len: usize,
    f: impl FnOnce(&mut Fields, &str, Bytes) -> weida_http_rs::Result<()>,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let (h, name, value) = unsafe { (borrow(h)?, cstr(name)?, bytes_arg(value, len)?) };
        f(
            &mut h.cell().lock().unwrap_or_else(|e| e.into_inner()),
            name,
            Bytes::copy_from_slice(value),
        )
        .map_err(fail)?;
        Ok(0)
    })
}

/// Replaces every field named `name` with one holding `value`
/// (`Fields::insert`). `-WEIDA_HTTP_EENCODE` for a name that is not a token
/// or a value that is not a field value (no CR, LF or NUL, no whitespace at
/// either end); the list is unchanged then.
///
/// # Safety
///
/// `h` is NULL or a live list; `name` is NULL or a NUL-terminated string;
/// `value` is NULL or `len` readable bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_fields_insert(
    h: *const weida_http_fields,
    name: *const c_char,
    value: *const u8,
    len: usize,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { put(h, name, value, len, |f, n, v| f.insert(n, v)) }
}

/// Adds a field after the others (`Fields::append`). Errors as
/// `weida_http_fields_insert`.
///
/// # Safety
///
/// As `weida_http_fields_insert`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_fields_append(
    h: *const weida_http_fields,
    name: *const c_char,
    value: *const u8,
    len: usize,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { put(h, name, value, len, |f, n, v| f.append(n, v)) }
}

/// Adds a field that is never indexed by HTTP/2 or HTTP/3 compression and
/// never printed (`Fields::append_sensitive`). Errors as
/// `weida_http_fields_insert`.
///
/// # Safety
///
/// As `weida_http_fields_insert`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_fields_append_sensitive(
    h: *const weida_http_fields,
    name: *const c_char,
    value: *const u8,
    len: usize,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { put(h, name, value, len, |f, n, v| f.append_sensitive(n, v)) }
}

/// Removes every field named `name`, ignoring ASCII case
/// (`Fields::remove`): 1 when there was one, 0 when not.
///
/// # Safety
///
/// `h` is NULL or a live list; `name` is NULL or a NUL-terminated string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_fields_remove(
    h: *const weida_http_fields,
    name: *const c_char,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let (h, name) = unsafe { (borrow(h)?, cstr(name)?) };
        let removed = h
            .cell()
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(name);
        Ok(c_int::from(removed))
    })
}

/// The number of fields (`Fields::len`); 0 for NULL.
///
/// # Safety
///
/// `h` is NULL or a live list.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_fields_len(h: *const weida_http_fields) -> usize {
    guard_or(0, || {
        // SAFETY: forwarded from this function's contract.
        unsafe { borrow(h) }.map_or(0, |h| {
            h.cell().lock().unwrap_or_else(|e| e.into_inner()).len()
        })
    })
}

/// A read-only copy of the list as it stands, to read it back with the
/// `weida_http_field_list_*` getters (`Fields::get`, `get_all`, `iter`).
/// Release the result with `weida_http_field_list_drop`.
///
/// # Safety
///
/// `h` is NULL or a live list; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_fields_snapshot(
    h: *const weida_http_fields,
    out: *mut *mut weida_http_field_list,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let h = unsafe { borrow(h) }?;
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, into_handle(weida_http_field_list::new(h.get()))) };
        Ok(0)
    })
}

/// The fields of a received message (a response, a request, a trailer
/// section), read only and in the order they arrived. Names are lowercased.
/// A getter past the end returns NULL, and every pointer is valid until the
/// handle is dropped.
pub struct weida_http_field_list {
    fields: Fields,
    names: Vec<CText>,
    values: Vec<Bytes>,
}

impl weida_http_field_list {
    pub(crate) fn new(fields: Fields) -> weida_http_field_list {
        let names = fields.iter().map(|(n, _)| CText::new(n)).collect();
        let values = fields.iter().map(|(_, v)| v.clone()).collect();
        weida_http_field_list {
            fields,
            names,
            values,
        }
    }

    /// A shared list: what `Response`, `Exchange` and the body's trailers
    /// hand out.
    pub(crate) fn shared(fields: Fields) -> Arc<weida_http_field_list> {
        Arc::new(weida_http_field_list::new(fields))
    }
}

/// The number of fields; 0 for NULL.
///
/// # Safety
///
/// `l` is NULL or a live list.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_field_list_len(l: *const weida_http_field_list) -> usize {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || unsafe { borrow(l) }.map_or(0, |l| l.names.len()))
}

/// The name of the `index`th field as text with its length in `len_out`
/// (NULL allowed); NULL past the end.
///
/// # Safety
///
/// `l` is NULL or a live list; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_field_list_name_at(
    l: *const weida_http_field_list,
    index: usize,
    len_out: *mut usize,
) -> *const c_char {
    guard_ptr(|| {
        // SAFETY: forwarded from this function's contract.
        let Ok(l) = (unsafe { borrow(l) }) else {
            return std::ptr::null();
        };
        // SAFETY: `len_out` is NULL or writable; the text lives as long as the
        // handle.
        unsafe { text_out(l.names.get(index), len_out) }
    })
}

/// The value of the `index`th field: its bytes, with their count in
/// `len_out` (NULL allowed); NULL past the end. An empty value is a
/// non-NULL pointer with length 0.
///
/// # Safety
///
/// `l` is NULL or a live list; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_field_list_value_at(
    l: *const weida_http_field_list,
    index: usize,
    len_out: *mut usize,
) -> *const u8 {
    guard_ptr(|| {
        // SAFETY: forwarded from this function's contract.
        let Ok(l) = (unsafe { borrow(l) }) else {
            return std::ptr::null();
        };
        // SAFETY: `len_out` is NULL or writable; the bytes live as long as
        // the handle.
        unsafe { value_out(l.values.get(index), len_out) }
    })
}

/// The bytes of a value, and their count in `len_out` when it is writable.
///
/// # Safety
///
/// `len_out` is NULL or writable.
unsafe fn value_out(value: Option<&Bytes>, len_out: *mut usize) -> *const u8 {
    let Some(value) = value else {
        return std::ptr::null();
    };
    if !len_out.is_null() {
        // SAFETY: a non-NULL `len_out` is writable by the caller's contract.
        unsafe { len_out.write(value.len()) };
    }
    value.as_ptr()
}

/// The first value of `name`, ignoring ASCII case (`Fields::get`): its
/// bytes and count, NULL when there is none.
///
/// # Safety
///
/// `l` is NULL or a live list; `name` is NULL or a NUL-terminated string;
/// `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_field_list_get(
    l: *const weida_http_field_list,
    name: *const c_char,
    len_out: *mut usize,
) -> *const u8 {
    guard_ptr(|| {
        // SAFETY: forwarded from this function's contract.
        let (Ok(l), Ok(name)) = (unsafe { (borrow(l), cstr(name)) }) else {
            return std::ptr::null();
        };
        // SAFETY: `len_out` is NULL or writable; the bytes live as long as
        // the handle.
        unsafe { value_out(l.fields.get(name), len_out) }
    })
}

/// How many values `name` has, ignoring ASCII case (`Fields::get_all`);
/// `-WEIDA_HTTP_EINVAL` for NULL.
///
/// # Safety
///
/// `l` is NULL or a live list; `name` is NULL or a NUL-terminated string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_field_list_count(
    l: *const weida_http_field_list,
    name: *const c_char,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let (l, name) = unsafe { (borrow(l)?, cstr(name)?) };
        Ok(c_int::try_from(l.fields.get_all(name).count()).unwrap_or(c_int::MAX))
    })
}

/// The `n`th value of `name` in order (`Fields::get_all`): its bytes and
/// count, NULL past the last.
///
/// # Safety
///
/// `l` is NULL or a live list; `name` is NULL or a NUL-terminated string;
/// `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_field_list_get_nth(
    l: *const weida_http_field_list,
    name: *const c_char,
    n: usize,
    len_out: *mut usize,
) -> *const u8 {
    guard_ptr(|| {
        // SAFETY: forwarded from this function's contract.
        let (Ok(l), Ok(name)) = (unsafe { (borrow(l), cstr(name)) }) else {
            return std::ptr::null();
        };
        // SAFETY: `len_out` is NULL or writable; the bytes live as long as
        // the handle.
        unsafe { value_out(l.fields.get_all(name).nth(n), len_out) }
    })
}

/// Releases a list. NULL does nothing.
///
/// # Safety
///
/// `l` is NULL or a live list, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_field_list_drop(l: *mut weida_http_field_list) {
    // SAFETY: forwarded from this function's contract.
    guard_void(|| drop(unsafe { release(l) }));
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::WEIDA_HTTP_EENCODE;
    use crate::machinery::WEIDA_HTTP_EINVAL;

    fn fields() -> *mut weida_http_fields {
        let mut h = std::ptr::null_mut();
        // SAFETY: a writable out-parameter.
        assert_eq!(unsafe { weida_http_fields_new(&mut h) }, 0);
        h
    }

    fn add(
        f: unsafe extern "C" fn(*const weida_http_fields, *const c_char, *const u8, usize) -> c_int,
        h: *mut weida_http_fields,
        name: &std::ffi::CStr,
        value: &[u8],
    ) -> c_int {
        // SAFETY: a live list, a C string and readable bytes.
        unsafe { f(h, name.as_ptr(), value.as_ptr(), value.len()) }
    }

    fn read(p: *const u8, len: usize) -> Option<Vec<u8>> {
        // SAFETY: a getter's non-NULL result points to `len` bytes.
        (!p.is_null()).then(|| unsafe { std::slice::from_raw_parts(p, len) }.to_vec())
    }

    #[test]
    fn every_mutation_lands_in_order_and_a_name_is_lowercased() {
        let h = fields();
        assert_eq!(add(weida_http_fields_append, h, c"Accept", b"a"), 0);
        assert_eq!(add(weida_http_fields_append, h, c"accept", b"b"), 0);
        assert_eq!(add(weida_http_fields_insert, h, c"X-One", b"1"), 0);
        assert_eq!(
            add(weida_http_fields_append_sensitive, h, c"x-token", b"secret"),
            0
        );
        // SAFETY: a live list.
        let value = unsafe { borrow(h) }.expect("live").get();
        let seen: Vec<_> = value
            .iter()
            .map(|(n, v)| (n.to_owned(), v.to_vec()))
            .collect();
        assert_eq!(
            seen,
            vec![
                ("accept".to_owned(), b"a".to_vec()),
                ("accept".to_owned(), b"b".to_vec()),
                ("x-one".to_owned(), b"1".to_vec()),
                ("x-token".to_owned(), b"secret".to_vec()),
            ]
        );
        assert!(
            format!("{value:?}").contains("<redacted>"),
            "a sensitive field never prints"
        );
        // SAFETY: a live list.
        unsafe {
            assert_eq!(weida_http_fields_len(h), 4);
            assert_eq!(add(weida_http_fields_insert, h, c"ACCEPT", b"only"), 0);
            assert_eq!(weida_http_fields_len(h), 3, "insert replaces every one");
            assert_eq!(weida_http_fields_remove(h, c"x-ONE".as_ptr()), 1);
            assert_eq!(weida_http_fields_remove(h, c"x-one".as_ptr()), 0);
            assert_eq!(weida_http_fields_len(std::ptr::null()), 0);
            weida_http_fields_drop(h);
        }
    }

    #[test]
    fn what_the_wire_cannot_carry_is_an_encode_error_and_leaves_the_list_alone() {
        let h = fields();
        assert_eq!(
            add(weida_http_fields_append, h, c"bad name", b"v"),
            -WEIDA_HTTP_EENCODE
        );
        assert_eq!(
            add(weida_http_fields_append, h, c"x", b"a\r\nb: c"),
            -WEIDA_HTTP_EENCODE
        );
        assert_eq!(
            add(weida_http_fields_append, h, c"x", b" padded"),
            -WEIDA_HTTP_EENCODE
        );
        // SAFETY: a live list, and NULL on purpose.
        unsafe {
            assert_eq!(weida_http_fields_len(h), 0);
            assert_eq!(
                weida_http_fields_append(h, std::ptr::null(), std::ptr::null(), 0),
                -WEIDA_HTTP_EINVAL
            );
            assert_eq!(
                weida_http_fields_append(h, c"x".as_ptr(), std::ptr::null(), 1),
                -WEIDA_HTTP_EINVAL
            );
            weida_http_fields_drop(h);
        }
    }

    #[test]
    fn a_snapshot_reads_back_by_index_by_name_and_by_occurrence() {
        let h = fields();
        assert_eq!(add(weida_http_fields_append, h, c"Set-Cookie", b"a=1"), 0);
        assert_eq!(add(weida_http_fields_append, h, c"content-type", b""), 0);
        assert_eq!(add(weida_http_fields_append, h, c"set-cookie", b"b=2"), 0);
        let mut l = std::ptr::null_mut();
        let mut len = 0;
        // SAFETY: a live list, a writable out-parameter and a writable length.
        unsafe {
            assert_eq!(weida_http_fields_snapshot(h, &mut l), 0);
            assert_eq!(
                weida_http_fields_snapshot(h, std::ptr::null_mut()),
                -WEIDA_HTTP_EINVAL
            );
            assert_eq!(weida_http_field_list_len(l), 3);

            let name = weida_http_field_list_name_at(l, 0, &mut len);
            assert_eq!(
                std::slice::from_raw_parts(name.cast::<u8>(), len),
                b"set-cookie"
            );
            assert_eq!(
                read(weida_http_field_list_value_at(l, 1, &mut len), len),
                Some(vec![])
            );
            assert!(weida_http_field_list_name_at(l, 3, &mut len).is_null());
            assert!(weida_http_field_list_value_at(l, 3, &mut len).is_null());

            assert_eq!(
                read(
                    weida_http_field_list_get(l, c"SET-COOKIE".as_ptr(), &mut len),
                    len
                ),
                Some(b"a=1".to_vec())
            );
            assert_eq!(weida_http_field_list_count(l, c"set-cookie".as_ptr()), 2);
            assert_eq!(weida_http_field_list_count(l, c"nope".as_ptr()), 0);
            assert_eq!(
                read(
                    weida_http_field_list_get_nth(l, c"set-cookie".as_ptr(), 1, &mut len),
                    len
                ),
                Some(b"b=2".to_vec())
            );
            assert!(
                weida_http_field_list_get_nth(l, c"set-cookie".as_ptr(), 2, &mut len).is_null()
            );
            assert!(weida_http_field_list_get(l, c"nope".as_ptr(), &mut len).is_null());
            assert_eq!(
                weida_http_field_list_count(l, std::ptr::null()),
                -WEIDA_HTTP_EINVAL
            );

            // A change of the builder after the snapshot does not reach it.
            assert_eq!(weida_http_fields_remove(h, c"set-cookie".as_ptr()), 1);
            assert_eq!(weida_http_field_list_len(l), 3);
            weida_http_field_list_drop(l);
            weida_http_fields_drop(h);
        }
    }

    #[test]
    fn null_fields_are_no_fields() {
        // SAFETY: NULL is the case under test.
        let none = unsafe { weida_http_fields::or_none(std::ptr::null()) }.expect("no fields");
        assert!(none.is_empty());
    }
}
