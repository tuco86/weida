//! `Url`: an `http` or `https` URL a client requests, parsed (docs/c/http.md,
//! "URLs").

use std::ffi::{c_char, c_int};

use weida_c_core::{
    CText, borrow, cstr, guard, guard_or, guard_ptr, guard_void, into_handle, out_ptr, release,
    text_out, write_out,
};
use weida_http_rs::Url;

use crate::error::fail;
use crate::values::scheme_wire;

/// A parsed URL, read only (`Url`): its parts as getters. A request takes
/// its URL as text (and parses it itself); this is for a caller that wants
/// the parts, or the verdict before the request.
pub struct weida_http_url {
    url: Url,
    host: CText,
    path_and_query: CText,
    authority: CText,
}

/// Parses an absolute `http` or `https` URL (`Url::parse`): userinfo is
/// refused, a fragment dropped, every octet must be visible ASCII.
/// `-WEIDA_HTTP_EINVALID_URL` names the input and the rule it broke. Release
/// the result with `weida_http_url_drop`.
///
/// # Safety
///
/// `input` is NULL or a NUL-terminated string; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_url_parse(
    input: *const c_char,
    out: *mut *mut weida_http_url,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let input = unsafe { cstr(input) }?;
        let url = Url::parse(input).map_err(fail)?;
        let handle = weida_http_url {
            host: CText::new(url.host.as_str()),
            path_and_query: CText::new(url.path_and_query.as_str()),
            authority: CText::new(url.authority()),
            url,
        };
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, into_handle(handle)) };
        Ok(0)
    })
}

/// The scheme, a `WEIDA_HTTP_SCHEME_*` constant; -1 for NULL.
///
/// # Safety
///
/// `u` is NULL or a live URL.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_url_scheme(u: *const weida_http_url) -> c_int {
    // SAFETY: forwarded from this function's contract.
    guard_or(-1, || {
        unsafe { borrow(u) }.map_or(-1, |u| scheme_wire(u.url.scheme))
    })
}

/// The host: a name, or an IP address (IPv6 without brackets). Text with its
/// length in `len_out` (NULL allowed); NULL for NULL.
///
/// # Safety
///
/// `u` is NULL or a live URL; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_url_host(
    u: *const weida_http_url,
    len_out: *mut usize,
) -> *const c_char {
    text(u, len_out, |u| &u.host)
}

/// The port: the URL's, or the scheme's default; -1 for NULL.
///
/// # Safety
///
/// `u` is NULL or a live URL.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_url_port(u: *const weida_http_url) -> c_int {
    // SAFETY: forwarded from this function's contract.
    guard_or(-1, || {
        unsafe { borrow(u) }.map_or(-1, |u| c_int::from(u.url.port))
    })
}

/// The path and query, starting with `/`. Text with its length in `len_out`
/// (NULL allowed); NULL for NULL.
///
/// # Safety
///
/// `u` is NULL or a live URL; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_url_path_and_query(
    u: *const weida_http_url,
    len_out: *mut usize,
) -> *const c_char {
    text(u, len_out, |u| &u.path_and_query)
}

/// The authority as sent in `host` or `:authority` (`Url::authority`): the
/// host and, when it is not the scheme's default, the port. Text with its
/// length in `len_out` (NULL allowed); NULL for NULL.
///
/// # Safety
///
/// `u` is NULL or a live URL; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_url_authority(
    u: *const weida_http_url,
    len_out: *mut usize,
) -> *const c_char {
    text(u, len_out, |u| &u.authority)
}

fn text(
    u: *const weida_http_url,
    len_out: *mut usize,
    part: impl FnOnce(&weida_http_url) -> &CText,
) -> *const c_char {
    guard_ptr(|| {
        // SAFETY: a getter's `u` is NULL or a live URL by its contract.
        let Ok(u) = (unsafe { borrow(u) }) else {
            return std::ptr::null();
        };
        // SAFETY: `len_out` is NULL or writable; the text lives as long as
        // the handle.
        unsafe { text_out(Some(part(&u)), len_out) }
    })
}

/// Releases a URL. NULL does nothing.
///
/// # Safety
///
/// `u` is NULL or a live URL, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_url_drop(u: *mut weida_http_url) {
    // SAFETY: forwarded from this function's contract.
    guard_void(|| drop(unsafe { release(u) }));
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::WEIDA_HTTP_EINVALID_URL;
    use crate::values::{WEIDA_HTTP_SCHEME_HTTP, WEIDA_HTTP_SCHEME_HTTPS};

    fn parse(input: &std::ffi::CStr) -> (c_int, *mut weida_http_url) {
        let mut u = std::ptr::null_mut();
        // SAFETY: a C string and a writable out-parameter.
        let rc = unsafe { weida_http_url_parse(input.as_ptr(), &mut u) };
        (rc, u)
    }

    fn read(p: *const c_char, len: usize) -> String {
        // SAFETY: a getter's non-NULL result points to `len` bytes.
        String::from_utf8(unsafe { std::slice::from_raw_parts(p.cast::<u8>(), len) }.to_vec())
            .expect("UTF-8")
    }

    #[test]
    fn a_url_reads_back_its_parts_with_the_schemes_default_port() {
        let (rc, u) = parse(c"https://Example.org/a/b?q=1#frag");
        assert_eq!(rc, 0);
        let mut len = 0;
        // SAFETY: a live URL and writable lengths.
        unsafe {
            assert_eq!(weida_http_url_scheme(u), WEIDA_HTTP_SCHEME_HTTPS);
            assert_eq!(weida_http_url_port(u), 443);
            let host = weida_http_url_host(u, &mut len);
            assert_eq!(read(host, len).to_ascii_lowercase(), "example.org");
            let path = weida_http_url_path_and_query(u, &mut len);
            assert_eq!(read(path, len), "/a/b?q=1", "the fragment is dropped");
            let authority = weida_http_url_authority(u, &mut len);
            assert_eq!(read(authority, len).to_ascii_lowercase(), "example.org");
            weida_http_url_drop(u);
        }

        let (rc, u) = parse(c"http://127.0.0.1:8080/");
        assert_eq!(rc, 0);
        // SAFETY: a live URL and a writable length.
        unsafe {
            assert_eq!(weida_http_url_scheme(u), WEIDA_HTTP_SCHEME_HTTP);
            assert_eq!(weida_http_url_port(u), 8080);
            let authority = weida_http_url_authority(u, &mut len);
            assert_eq!(read(authority, len), "127.0.0.1:8080");
            weida_http_url_drop(u);
        }
    }

    #[test]
    fn what_cannot_be_requested_is_an_invalid_url_and_null_reads_as_nothing() {
        for bad in [
            c"ftp://example.org/",
            c"http://user@example.org/",
            c"/relative",
            c"",
        ] {
            let (rc, u) = parse(bad);
            assert_eq!(rc, -WEIDA_HTTP_EINVALID_URL, "{bad:?}");
            assert!(u.is_null());
        }
        // SAFETY: NULL is the case under test.
        unsafe {
            assert_eq!(weida_http_url_scheme(std::ptr::null()), -1);
            assert_eq!(weida_http_url_port(std::ptr::null()), -1);
            assert!(weida_http_url_host(std::ptr::null(), std::ptr::null_mut()).is_null());
        }
    }
}
