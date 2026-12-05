//! Enumerations, status codes and the numbers of the Rust crate as constants
//! (docs/c/http.md, "Constants"; R7).

use std::ffi::c_int;

use weida_c_core::value::wire;
use weida_http_rs::{Limits, Protocol, Scheme, Status, Version};

use crate::error::fail;

/// `Protocol::Auto`: HTTP/2 when the server agrees by ALPN on `https`,
/// HTTP/1.1 otherwise. The default.
pub const WEIDA_HTTP_PROTOCOL_AUTO: c_int = 0;
/// `Protocol::Http1`: HTTP/1.1 only.
pub const WEIDA_HTTP_PROTOCOL_HTTP1: c_int = 1;
/// `Protocol::Http2`: HTTP/2 only, over TLS.
pub const WEIDA_HTTP_PROTOCOL_HTTP2: c_int = 2;
/// `Protocol::Http3`: HTTP/3 over QUIC.
pub const WEIDA_HTTP_PROTOCOL_HTTP3: c_int = 3;

/// `Version::Http11`: HTTP/1.1 (or HTTP/1.0 from a peer).
pub const WEIDA_HTTP_VERSION_HTTP11: c_int = 0;
/// `Version::Http2`: HTTP/2.
pub const WEIDA_HTTP_VERSION_HTTP2: c_int = 1;
/// `Version::Http3`: HTTP/3.
pub const WEIDA_HTTP_VERSION_HTTP3: c_int = 2;

/// `Scheme::Http`.
pub const WEIDA_HTTP_SCHEME_HTTP: c_int = 0;
/// `Scheme::Https`.
pub const WEIDA_HTTP_SCHEME_HTTPS: c_int = 1;

/// `Status::OK`.
pub const WEIDA_HTTP_STATUS_OK: u16 = 200;
/// `Status::NO_CONTENT`.
pub const WEIDA_HTTP_STATUS_NO_CONTENT: u16 = 204;
/// `Status::BAD_REQUEST`.
pub const WEIDA_HTTP_STATUS_BAD_REQUEST: u16 = 400;
/// `Status::NOT_FOUND`.
pub const WEIDA_HTTP_STATUS_NOT_FOUND: u16 = 404;
/// `Status::INTERNAL_SERVER_ERROR`.
pub const WEIDA_HTTP_STATUS_INTERNAL_SERVER_ERROR: u16 = 500;
/// `Status::NOT_IMPLEMENTED`.
pub const WEIDA_HTTP_STATUS_NOT_IMPLEMENTED: u16 = 501;

/// `Limits::DEFAULT.max_head_bytes`: 64 KiB.
pub const WEIDA_HTTP_DEFAULT_MAX_HEAD_BYTES: u64 = 65_536;
/// `Limits::DEFAULT.max_fields`.
pub const WEIDA_HTTP_DEFAULT_MAX_FIELDS: u64 = 128;
/// `Limits::DEFAULT.max_chunk_line`: 1 KiB.
pub const WEIDA_HTTP_DEFAULT_MAX_CHUNK_LINE: u64 = 1024;
/// `Limits::DEFAULT.max_frame_size`: the HTTP/2 default and minimum.
pub const WEIDA_HTTP_DEFAULT_MAX_FRAME_SIZE: u32 = 16_384;

const _: () = {
    assert!(WEIDA_HTTP_DEFAULT_MAX_HEAD_BYTES == Limits::DEFAULT.max_head_bytes as u64);
    assert!(WEIDA_HTTP_DEFAULT_MAX_FIELDS == Limits::DEFAULT.max_fields as u64);
    assert!(WEIDA_HTTP_DEFAULT_MAX_CHUNK_LINE == Limits::DEFAULT.max_chunk_line as u64);
    assert!(WEIDA_HTTP_DEFAULT_MAX_FRAME_SIZE == Limits::DEFAULT.max_frame_size);
};

/// A `WEIDA_HTTP_PROTOCOL_*` constant as the Rust value; anything else is
/// `-EINVAL`.
pub(crate) fn protocol(v: c_int) -> Result<Protocol, c_int> {
    wire(v, |v| match v {
        0 => Some(Protocol::Auto),
        1 => Some(Protocol::Http1),
        2 => Some(Protocol::Http2),
        3 => Some(Protocol::Http3),
        _ => None,
    })
}

/// The `WEIDA_HTTP_VERSION_*` constant of a version.
pub(crate) fn version_wire(v: Version) -> c_int {
    match v {
        Version::Http11 => WEIDA_HTTP_VERSION_HTTP11,
        Version::Http2 => WEIDA_HTTP_VERSION_HTTP2,
        Version::Http3 => WEIDA_HTTP_VERSION_HTTP3,
    }
}

/// The `WEIDA_HTTP_SCHEME_*` constant of a scheme.
pub(crate) fn scheme_wire(s: Scheme) -> c_int {
    match s {
        Scheme::Http => WEIDA_HTTP_SCHEME_HTTP,
        Scheme::Https => WEIDA_HTTP_SCHEME_HTTPS,
    }
}

/// Whether `code` is a 1xx status: 1 or 0, `-WEIDA_HTTP_EPROTOCOL` for a
/// code outside 100 to 999 (`Status::new` refuses it).
///
/// # Safety
///
/// Always safe to call.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_status_is_informational(code: u16) -> c_int {
    status(code, Status::is_informational)
}

/// Whether `code` is a 2xx status: 1 or 0, `-WEIDA_HTTP_EPROTOCOL` for a
/// code outside 100 to 999.
///
/// # Safety
///
/// Always safe to call.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_status_is_success(code: u16) -> c_int {
    status(code, Status::is_success)
}

/// Whether `code` is a 3xx status: 1 or 0, `-WEIDA_HTTP_EPROTOCOL` for a
/// code outside 100 to 999.
///
/// # Safety
///
/// Always safe to call.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_status_is_redirection(code: u16) -> c_int {
    status(code, Status::is_redirection)
}

fn status(code: u16, is: fn(Status) -> bool) -> c_int {
    weida_c_core::guard(|| {
        let status = Status::new(code).map_err(fail)?;
        Ok(c_int::from(is(status)))
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::WEIDA_HTTP_EPROTOCOL;
    use crate::machinery::WEIDA_HTTP_EINVAL;

    #[test]
    fn enumerations_take_their_wire_values_only() {
        assert_eq!(protocol(WEIDA_HTTP_PROTOCOL_AUTO), Ok(Protocol::Auto));
        assert_eq!(protocol(WEIDA_HTTP_PROTOCOL_HTTP1), Ok(Protocol::Http1));
        assert_eq!(protocol(WEIDA_HTTP_PROTOCOL_HTTP2), Ok(Protocol::Http2));
        assert_eq!(protocol(WEIDA_HTTP_PROTOCOL_HTTP3), Ok(Protocol::Http3));
        assert_eq!(protocol(4), Err(-WEIDA_HTTP_EINVAL));
        assert_eq!(protocol(-1), Err(-WEIDA_HTTP_EINVAL));
    }

    #[test]
    fn versions_and_schemes_read_back_as_their_constants() {
        assert_eq!(version_wire(Version::Http11), WEIDA_HTTP_VERSION_HTTP11);
        assert_eq!(version_wire(Version::Http2), WEIDA_HTTP_VERSION_HTTP2);
        assert_eq!(version_wire(Version::Http3), WEIDA_HTTP_VERSION_HTTP3);
        assert_eq!(scheme_wire(Scheme::Http), WEIDA_HTTP_SCHEME_HTTP);
        assert_eq!(scheme_wire(Scheme::Https), WEIDA_HTTP_SCHEME_HTTPS);
    }

    #[test]
    fn the_status_constants_are_the_rust_librarys() {
        assert_eq!(WEIDA_HTTP_STATUS_OK, Status::OK.as_u16());
        assert_eq!(WEIDA_HTTP_STATUS_NO_CONTENT, Status::NO_CONTENT.as_u16());
        assert_eq!(WEIDA_HTTP_STATUS_BAD_REQUEST, Status::BAD_REQUEST.as_u16());
        assert_eq!(WEIDA_HTTP_STATUS_NOT_FOUND, Status::NOT_FOUND.as_u16());
        assert_eq!(
            WEIDA_HTTP_STATUS_INTERNAL_SERVER_ERROR,
            Status::INTERNAL_SERVER_ERROR.as_u16()
        );
        assert_eq!(
            WEIDA_HTTP_STATUS_NOT_IMPLEMENTED,
            Status::NOT_IMPLEMENTED.as_u16()
        );
    }

    #[test]
    fn a_status_is_classified_by_its_hundreds_and_refused_outside_its_range() {
        // SAFETY: pure functions of their argument.
        unsafe {
            assert_eq!(weida_http_status_is_informational(100), 1);
            assert_eq!(weida_http_status_is_informational(200), 0);
            assert_eq!(weida_http_status_is_success(204), 1);
            assert_eq!(weida_http_status_is_success(301), 0);
            assert_eq!(weida_http_status_is_redirection(308), 1);
            assert_eq!(weida_http_status_is_redirection(404), 0);
            assert_eq!(weida_http_status_is_success(99), -WEIDA_HTTP_EPROTOCOL);
            assert_eq!(weida_http_status_is_success(1000), -WEIDA_HTTP_EPROTOCOL);
        }
    }
}
