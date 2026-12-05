//! `weida_http_rs::Error` at the ABI: one code per variant, in declaration
//! order, and what a failure records beyond its text (docs/c/http.md,
//! "Errors"; docs/c/README.md R9).

use std::ffi::{CStr, c_int};

use weida_c_core::{Abi, Record};
use weida_http_rs::Error;

/// `Error::Io`: a socket operation failed; see
/// `weida_http_last_error_os_code`.
pub const WEIDA_HTTP_EIO: c_int = 1;
/// `Error::Runtime`: the runtime, the resolver or a task failed, or the
/// context could not be created.
pub const WEIDA_HTTP_ERUNTIME: c_int = 2;
/// `Error::Decode`: the peer sent octets the codec refused.
pub const WEIDA_HTTP_EDECODE: c_int = 3;
/// `Error::Encode`: a value this side was asked to send cannot be encoded (a
/// method that is not a token, a field name or value the wire cannot carry).
pub const WEIDA_HTTP_EENCODE: c_int = 4;
/// `Error::Tls`: the TLS handshake or configuration failed, including TLS
/// material the core's builders refuse.
pub const WEIDA_HTTP_ETLS: c_int = 5;
/// `Error::Timeout`: a step did not finish within its time; the step
/// (`the name lookup`, `the TCP connect`, `the TLS handshake`, `the response
/// head`) is `weida_http_last_error_condition`. Not `WEIDA_HTTP_EAGAIN`,
/// which is a caller's own wait giving up (R4).
pub const WEIDA_HTTP_ETIMEOUT: c_int = 6;
/// `Error::Protocol`: the peer broke HTTP, or this side was asked to send
/// what the protocol forbids (a body past a declared `content-length`, a
/// status outside 100 to 999).
pub const WEIDA_HTTP_EPROTOCOL: c_int = 7;
/// `Error::Reset`: the peer reset the stream; the error code (HTTP/2
/// RST_STREAM or an HTTP/3 stream reset, saturated to `INT_MAX`) is
/// `weida_http_last_error_reason`.
pub const WEIDA_HTTP_ERESET: c_int = 8;
/// `Error::GoingAway`: the request was not processed (GOAWAY or a refused
/// stream): safe to send again.
pub const WEIDA_HTTP_EGOING_AWAY: c_int = 9;
/// `Error::Closed`: the connection or the server is closed, or a body writer
/// or open request was already finished. Not `WEIDA_HTTP_ECLOSED`, which is
/// a dropped handle.
pub const WEIDA_HTTP_ECONNECTION_CLOSED: c_int = 10;
/// `Error::TooLarge`: a body is longer than the caller's cap; the cap is
/// `weida_http_last_error_max`.
pub const WEIDA_HTTP_ETOO_LARGE: c_int = 11;
/// `Error::Unsupported`: a feature this library does not offer (`CONNECT`,
/// HTTP/2 without TLS, trailers on a length-delimited body); its name is
/// `weida_http_last_error_condition`.
pub const WEIDA_HTTP_EUNSUPPORTED: c_int = 12;
/// `Error::Configuration`: a value is unusable, refused where the owning call
/// runs (an option's `validate`, a connection-specific field, `https`
/// without TLS terms).
pub const WEIDA_HTTP_ECONFIGURATION: c_int = 13;
/// `Error::InvalidUrl`: a URL this client cannot request.
pub const WEIDA_HTTP_EINVALID_URL: c_int = 14;

/// The marker the core's generic pieces take (`Tried<S, Http>`,
/// `Op<T, Http>`, `fail::<Http>`). Public only because the handles' `AsOp`
/// impls name it; the module is private.
pub struct Http;

impl Abi for Http {
    type Error = Error;

    /// One exhaustive match: a new variant does not compile without a code.
    fn code(e: &Error) -> c_int {
        match e {
            Error::Io(_) => WEIDA_HTTP_EIO,
            Error::Runtime(_) => WEIDA_HTTP_ERUNTIME,
            Error::Decode(_) => WEIDA_HTTP_EDECODE,
            Error::Encode(_) => WEIDA_HTTP_EENCODE,
            Error::Tls(_) => WEIDA_HTTP_ETLS,
            Error::Timeout { .. } => WEIDA_HTTP_ETIMEOUT,
            Error::Protocol(_) => WEIDA_HTTP_EPROTOCOL,
            Error::Reset { .. } => WEIDA_HTTP_ERESET,
            Error::GoingAway => WEIDA_HTTP_EGOING_AWAY,
            Error::Closed => WEIDA_HTTP_ECONNECTION_CLOSED,
            Error::TooLarge { .. } => WEIDA_HTTP_ETOO_LARGE,
            Error::Unsupported(_) => WEIDA_HTTP_EUNSUPPORTED,
            Error::Configuration(_) => WEIDA_HTTP_ECONFIGURATION,
            Error::InvalidUrl(_) => WEIDA_HTTP_EINVALID_URL,
        }
    }

    fn record(e: &Error, record: &mut Record) {
        match e {
            Error::Io(io) => record.set_os_code(io.raw_os_error().unwrap_or(0)),
            Error::Timeout { step } => record.set_condition(step),
            Error::Unsupported(what) => record.set_condition(what),
            Error::Reset { code } => {
                record.set_reason(c_int::try_from(*code).unwrap_or(c_int::MAX));
            }
            Error::TooLarge { max } => {
                record.set_max(i64::try_from(*max).unwrap_or(i64::MAX));
            }
            _ => {}
        }
    }

    fn describe(code: c_int) -> Option<&'static CStr> {
        Some(match code {
            WEIDA_HTTP_EIO => c"a socket operation failed",
            WEIDA_HTTP_ERUNTIME => c"the runtime or the resolver failed",
            WEIDA_HTTP_EDECODE => c"the peer sent a message the codec refused",
            WEIDA_HTTP_EENCODE => c"a value cannot be encoded",
            WEIDA_HTTP_ETLS => c"the TLS handshake or configuration failed",
            WEIDA_HTTP_ETIMEOUT => c"timed out waiting for the peer",
            WEIDA_HTTP_EPROTOCOL => c"the HTTP protocol was broken",
            WEIDA_HTTP_ERESET => c"the peer reset the stream",
            WEIDA_HTTP_EGOING_AWAY => c"the request was not processed and may be sent again",
            WEIDA_HTTP_ECONNECTION_CLOSED => c"the connection or the server is closed",
            WEIDA_HTTP_ETOO_LARGE => c"a body is longer than the cap",
            WEIDA_HTTP_EUNSUPPORTED => c"a feature this library does not offer",
            WEIDA_HTTP_ECONFIGURATION => c"invalid configuration",
            WEIDA_HTTP_EINVALID_URL => c"the URL cannot be requested",
            _ => return None,
        })
    }

    fn io(e: std::io::Error) -> Error {
        Error::Io(e)
    }

    fn runtime_ended(why: &str) -> Error {
        Error::Runtime(weida_core::Error::Runtime(why.to_owned()))
    }
}

/// Records `e` on this thread and returns its negative code.
pub(crate) fn fail(e: Error) -> c_int {
    weida_c_core::fail::<Http>(e)
}

#[cfg(test)]
mod tests {
    use super::*;
    use weida_c_core::{
        last_error_condition, last_error_max, last_error_os_code, last_error_reason,
    };
    use weida_http_codec::{DecodeError, EncodeError};

    /// One value of every variant. A new variant fails the exhaustive match
    /// of `code` first; this list is what the next tests walk.
    fn every_variant() -> Vec<Error> {
        vec![
            Error::Io(std::io::Error::from_raw_os_error(111)),
            Error::Runtime(weida_core::Error::Runtime("gone".into())),
            Error::Decode(DecodeError::Malformed { what: "a head" }),
            Error::Encode(EncodeError::InvalidName { what: "method" }),
            Error::Tls("bad".into()),
            Error::Timeout {
                step: "the response head",
            },
            Error::Protocol("broke".into()),
            Error::Reset { code: 8 },
            Error::GoingAway,
            Error::Closed,
            Error::TooLarge { max: 10 },
            Error::Unsupported("CONNECT"),
            Error::Configuration("bad".into()),
            Error::InvalidUrl("x".into()),
        ]
    }

    #[test]
    fn every_variant_has_its_own_code_below_the_abi_codes() {
        let mut seen = Vec::new();
        for e in every_variant() {
            let code = Http::code(&e);
            assert!((1..100).contains(&code), "{e}: {code}");
            assert!(!seen.contains(&code), "{e}: {code} is used twice");
            assert!(Http::describe(code).is_some(), "{e}: {code} has no text");
            seen.push(code);
        }
        assert_eq!(seen, (1..=14).collect::<Vec<_>>(), "declaration order");
    }

    #[test]
    fn a_failure_records_its_reason_condition_max_and_os_code() {
        assert_eq!(fail(Error::Reset { code: 8 }), -WEIDA_HTTP_ERESET);
        assert_eq!(last_error_reason(), 8);
        assert_eq!(
            fail(Error::Reset { code: u64::MAX }),
            -WEIDA_HTTP_ERESET,
            "a code past the width saturates"
        );
        assert_eq!(last_error_reason(), c_int::MAX);

        assert_eq!(
            fail(Error::Timeout {
                step: "the TCP connect"
            }),
            -WEIDA_HTTP_ETIMEOUT
        );
        assert_eq!(last_error_reason(), 0);
        assert_eq!(condition(), "the TCP connect");

        assert_eq!(
            fail(Error::Unsupported("CONNECT")),
            -WEIDA_HTTP_EUNSUPPORTED
        );
        assert_eq!(condition(), "CONNECT");

        assert_eq!(fail(Error::TooLarge { max: 4096 }), -WEIDA_HTTP_ETOO_LARGE);
        assert_eq!(last_error_max(), 4096);

        let io = Error::Io(std::io::Error::from_raw_os_error(111));
        assert_eq!(fail(io), -WEIDA_HTTP_EIO);
        assert_eq!(last_error_os_code(), 111);
    }

    fn condition() -> String {
        let text = last_error_condition();
        assert!(!text.is_null());
        // SAFETY: a non-NULL condition is a NUL-terminated string valid until
        // the next failure on this thread.
        unsafe { std::ffi::CStr::from_ptr(text) }
            .to_str()
            .expect("UTF-8")
            .to_owned()
    }
}
