//! `weida_nats_rs::Error` at the ABI: one code per variant, in declaration
//! order, and what a failure records beyond its text (docs/c/nats.md,
//! "Errors"; docs/c/README.md R9).

use std::ffi::{CStr, c_int};

use weida_c_core::{Abi, Record};
use weida_nats_rs::Error;

/// `Error::Io`: the transport failed; see `weida_nats_last_error_os_code`.
pub const WEIDA_NATS_EIO: c_int = 1;
/// `Error::Runtime`: the runtime or the resolver failed, or the context
/// could not be created.
pub const WEIDA_NATS_ERUNTIME: c_int = 2;
/// `Error::Decode`: the server's octets could not be decoded; the
/// connection ended.
pub const WEIDA_NATS_EDECODE: c_int = 3;
/// `Error::Encode`: the client was asked to send what cannot be encoded (a
/// subject or a header with a byte the control line cannot carry).
pub const WEIDA_NATS_EENCODE: c_int = 4;
/// `Error::Protocol`: the server broke the client protocol in a way the
/// codec cannot name.
pub const WEIDA_NATS_EPROTOCOL: c_int = 5;
/// `Error::Server`: an `-ERR` that ended the connection; the server's own
/// sentence is `weida_nats_last_error_condition`.
pub const WEIDA_NATS_ESERVER: c_int = 6;
/// `Error::AuthenticationRequired`: the server's `INFO` says
/// `auth_required` and no credentials are configured.
pub const WEIDA_NATS_EAUTHENTICATION_REQUIRED: c_int = 7;
/// `Error::NonceMissing`: credentials that sign the server's nonce are
/// configured and the `INFO` carried none.
pub const WEIDA_NATS_ENONCE_MISSING: c_int = 8;
/// `Error::Signature`: the application refused or did not answer a nonce
/// request in time (`docs/c/nats.md`, "The nonce queue"), or answered an
/// NKey request without the public key.
pub const WEIDA_NATS_ESIGNATURE: c_int = 9;
/// `Error::TlsRequired`: the server's `INFO` says `tls_required` and the
/// connect carried no TLS terms; connect with `weida_nats_connection_connect_tls`.
pub const WEIDA_NATS_ETLS_REQUIRED: c_int = 10;
/// `Error::TlsUnsupported`: the server requires TLS and this build has no
/// TLS. Never reported by this library, which is built with TLS; kept so
/// that every variant has a code.
pub const WEIDA_NATS_ETLS_UNSUPPORTED: c_int = 11;
/// `Error::Tls`: the TLS handshake failed, the server name is not one TLS
/// can validate, or the server's `INFO` offers no TLS to a connect that
/// asked for it. TLS terms the core's builder refuses are
/// `WEIDA_NATS_ECONFIGURATION`, not this.
pub const WEIDA_NATS_ETLS: c_int = 12;
/// `Error::PayloadTooLarge`: a publish above the server's `max_payload`,
/// refused before anything was written; the bound is
/// `weida_nats_last_error_max`.
pub const WEIDA_NATS_EPAYLOAD_TOO_LARGE: c_int = 13;
/// `Error::ControlLineTooLong`: a control line above `max_control_line`,
/// refused before anything was written; the bound is
/// `weida_nats_last_error_max`.
pub const WEIDA_NATS_ECONTROL_LINE_TOO_LONG: c_int = 14;
/// `Error::HeadersUnsupported`: headers were asked for and the server did
/// not advertise `headers`.
pub const WEIDA_NATS_EHEADERS_UNSUPPORTED: c_int = 15;
/// `Error::NoResponders`: a request reached a subject nobody is subscribed
/// to (`NATS/1.0 503`). Not a timeout.
pub const WEIDA_NATS_ENO_RESPONDERS: c_int = 16;
/// `Error::RequestTimeout`: no reply arrived inside the request's window.
/// Not `WEIDA_NATS_EAGAIN`, which is a caller's own wait giving up (R4).
pub const WEIDA_NATS_EREQUEST_TIMEOUT: c_int = 17;
/// `Error::StaleConnection`: too many of this client's pings went
/// unanswered.
pub const WEIDA_NATS_ESTALE_CONNECTION: c_int = 18;
/// `Error::HandshakeTimeout`: a step of the handshake (or a wait for the
/// driver) did not finish inside its deadline; the step is
/// `weida_nats_last_error_condition`. Not `WEIDA_NATS_EAGAIN`.
pub const WEIDA_NATS_EHANDSHAKE_TIMEOUT: c_int = 19;
/// `Error::WriteTimeout`: the socket accepted no octets for the write
/// timeout while output waited: the peer has stopped reading.
pub const WEIDA_NATS_EWRITE_TIMEOUT: c_int = 20;
/// `Error::ConnectionGone`: the connection is gone; nothing further can be
/// sent on it. Not `WEIDA_NATS_ECLOSED`, which is a dropped handle.
pub const WEIDA_NATS_ECONNECTION_GONE: c_int = 21;
/// `Error::TooManySubscriptions`: the subscription table is full; its size
/// is `weida_nats_last_error_max`.
pub const WEIDA_NATS_ETOO_MANY_SUBSCRIPTIONS: c_int = 22;
/// `Error::TooManyPendingRequests`: the inbox holds as many requests as it
/// will; the bound is `weida_nats_last_error_max`.
pub const WEIDA_NATS_ETOO_MANY_PENDING_REQUESTS: c_int = 23;
/// `Error::InvalidSubject`: a subject, pattern or queue group this client
/// will not put on the wire; the broken rule is
/// `weida_nats_last_error_condition`. A byte that is not UTF-8 is
/// `WEIDA_NATS_EINVAL`, before the library sees it.
pub const WEIDA_NATS_EINVALID_SUBJECT: c_int = 24;
/// `Error::Configuration`: a value is unusable, refused where it was
/// configured (an option's `validate`, TLS terms, a credential form that
/// needs a nonce queue and got none).
pub const WEIDA_NATS_ECONFIGURATION: c_int = 25;

/// The marker the core's generic pieces take (`Tried<S, Nats>`,
/// `Op<T, Nats>`, `fail::<Nats>`). Public only because the handles' `AsOp`
/// impls name it; the module is private.
pub struct Nats;

impl Abi for Nats {
    type Error = Error;

    /// One exhaustive match: a new variant does not compile without a code.
    fn code(e: &Error) -> c_int {
        match e {
            Error::Io(_) => WEIDA_NATS_EIO,
            Error::Runtime(_) => WEIDA_NATS_ERUNTIME,
            Error::Decode(_) => WEIDA_NATS_EDECODE,
            Error::Encode(_) => WEIDA_NATS_EENCODE,
            Error::Protocol(_) => WEIDA_NATS_EPROTOCOL,
            Error::Server(_) => WEIDA_NATS_ESERVER,
            Error::AuthenticationRequired => WEIDA_NATS_EAUTHENTICATION_REQUIRED,
            Error::NonceMissing => WEIDA_NATS_ENONCE_MISSING,
            Error::Signature(_) => WEIDA_NATS_ESIGNATURE,
            Error::TlsRequired => WEIDA_NATS_ETLS_REQUIRED,
            Error::TlsUnsupported => WEIDA_NATS_ETLS_UNSUPPORTED,
            Error::Tls(_) => WEIDA_NATS_ETLS,
            Error::PayloadTooLarge { .. } => WEIDA_NATS_EPAYLOAD_TOO_LARGE,
            Error::ControlLineTooLong { .. } => WEIDA_NATS_ECONTROL_LINE_TOO_LONG,
            Error::HeadersUnsupported => WEIDA_NATS_EHEADERS_UNSUPPORTED,
            Error::NoResponders => WEIDA_NATS_ENO_RESPONDERS,
            Error::RequestTimeout { .. } => WEIDA_NATS_EREQUEST_TIMEOUT,
            Error::StaleConnection { .. } => WEIDA_NATS_ESTALE_CONNECTION,
            Error::HandshakeTimeout { .. } => WEIDA_NATS_EHANDSHAKE_TIMEOUT,
            Error::WriteTimeout { .. } => WEIDA_NATS_EWRITE_TIMEOUT,
            Error::ConnectionGone => WEIDA_NATS_ECONNECTION_GONE,
            Error::TooManySubscriptions { .. } => WEIDA_NATS_ETOO_MANY_SUBSCRIPTIONS,
            Error::TooManyPendingRequests { .. } => WEIDA_NATS_ETOO_MANY_PENDING_REQUESTS,
            Error::InvalidSubject { .. } => WEIDA_NATS_EINVALID_SUBJECT,
            Error::Configuration(_) => WEIDA_NATS_ECONFIGURATION,
        }
    }

    fn record(e: &Error, record: &mut Record) {
        match e {
            Error::Io(io) => record.set_os_code(io.raw_os_error().unwrap_or(0)),
            Error::Server(reason) => record.set_condition(reason),
            Error::HandshakeTimeout { step } => record.set_condition(step),
            Error::InvalidSubject { why, .. } => record.set_condition(why),
            Error::PayloadTooLarge { max, .. } => record.set_max(bound(*max)),
            Error::ControlLineTooLong { max, .. } => {
                record.set_max(bound(u64::try_from(*max).unwrap_or(u64::MAX)));
            }
            Error::TooManySubscriptions { max } | Error::TooManyPendingRequests { max } => {
                record.set_max(bound(u64::try_from(*max).unwrap_or(u64::MAX)));
            }
            _ => {}
        }
    }

    fn describe(code: c_int) -> Option<&'static CStr> {
        Some(match code {
            WEIDA_NATS_EIO => c"the transport failed",
            WEIDA_NATS_ERUNTIME => c"the runtime or the resolver failed",
            WEIDA_NATS_EDECODE => c"the server's octets could not be decoded",
            WEIDA_NATS_EENCODE => c"the operation cannot be encoded",
            WEIDA_NATS_EPROTOCOL => c"the server broke the client protocol",
            WEIDA_NATS_ESERVER => c"the server sent an -ERR and ended the connection",
            WEIDA_NATS_EAUTHENTICATION_REQUIRED => {
                c"the server requires authentication and no credentials are configured"
            }
            WEIDA_NATS_ENONCE_MISSING => c"the credentials sign a nonce and the server sent none",
            WEIDA_NATS_ESIGNATURE => c"the nonce was not signed",
            WEIDA_NATS_ETLS_REQUIRED => c"the server requires TLS and none was configured",
            WEIDA_NATS_ETLS_UNSUPPORTED => c"the server requires TLS and this build has none",
            WEIDA_NATS_ETLS => c"the TLS handshake failed",
            WEIDA_NATS_EPAYLOAD_TOO_LARGE => c"the payload is above the server's max_payload",
            WEIDA_NATS_ECONTROL_LINE_TOO_LONG => c"the control line is above its bound",
            WEIDA_NATS_EHEADERS_UNSUPPORTED => c"the server does not support headers",
            WEIDA_NATS_ENO_RESPONDERS => c"no responder is subscribed to the request's subject",
            WEIDA_NATS_EREQUEST_TIMEOUT => c"no reply arrived within the request's window",
            WEIDA_NATS_ESTALE_CONNECTION => c"too many pings went unanswered",
            WEIDA_NATS_EHANDSHAKE_TIMEOUT => c"a step did not finish in time",
            WEIDA_NATS_EWRITE_TIMEOUT => c"the peer has stopped reading",
            WEIDA_NATS_ECONNECTION_GONE => c"the connection is gone",
            WEIDA_NATS_ETOO_MANY_SUBSCRIPTIONS => c"the subscription table is full",
            WEIDA_NATS_ETOO_MANY_PENDING_REQUESTS => c"the inbox holds too many pending requests",
            WEIDA_NATS_EINVALID_SUBJECT => c"a subject or queue group is not valid",
            WEIDA_NATS_ECONFIGURATION => c"invalid configuration",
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

/// A bound as the record's signed number.
fn bound(max: u64) -> i64 {
    i64::try_from(max).unwrap_or(i64::MAX)
}

/// Records `e` on this thread and returns its negative code.
pub(crate) fn fail(e: Error) -> c_int {
    weida_c_core::fail::<Nats>(e)
}

/// A refusal of this library's own configuration rules.
pub(crate) fn configuration(why: impl Into<String>) -> Error {
    Error::Configuration(why.into())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;
    use weida_c_core::{last_error_condition, last_error_max, last_error_os_code};

    /// One value of every variant. A new variant fails the exhaustive match
    /// of `code` first; this list is what the next tests walk.
    fn every_variant() -> Vec<Error> {
        vec![
            Error::Io(std::io::Error::from_raw_os_error(111)),
            Error::Runtime(weida_core::Error::Runtime("gone".into())),
            Error::Decode(weida_nats_codec::error::DecodeError::UnknownVerb),
            Error::Encode(weida_nats_codec::error::EncodeError::HeaderNameInvalid),
            Error::Protocol("no INFO".into()),
            Error::Server("Authorization Violation".into()),
            Error::AuthenticationRequired,
            Error::NonceMissing,
            Error::Signature("no".into()),
            Error::TlsRequired,
            Error::TlsUnsupported,
            Error::Tls("bad".into()),
            Error::PayloadTooLarge {
                declared: 2_000_000,
                max: 1_048_576,
            },
            Error::ControlLineTooLong {
                len: 5000,
                max: 4096,
            },
            Error::HeadersUnsupported,
            Error::NoResponders,
            Error::RequestTimeout {
                after: Duration::from_millis(250),
            },
            Error::StaleConnection {
                unanswered: 2,
                max: 2,
            },
            Error::HandshakeTimeout { step: "the INFO" },
            Error::WriteTimeout {
                after: Duration::from_secs(10),
            },
            Error::ConnectionGone,
            Error::TooManySubscriptions { max: 4096 },
            Error::TooManyPendingRequests { max: 1024 },
            Error::InvalidSubject {
                subject: "a..b".into(),
                why: "has an empty token",
            },
            Error::Configuration("bad".into()),
        ]
    }

    #[test]
    fn every_variant_has_its_own_code_below_the_abi_codes() {
        let mut seen = Vec::new();
        for e in every_variant() {
            let code = Nats::code(&e);
            assert!((1..100).contains(&code), "{e}: {code}");
            assert!(!seen.contains(&code), "{e}: {code} is used twice");
            assert!(Nats::describe(code).is_some(), "{e}: {code} has no text");
            seen.push(code);
        }
        assert_eq!(seen, (1..=25).collect::<Vec<_>>(), "declaration order");
    }

    #[test]
    fn a_failure_records_its_condition_bound_and_os_code() {
        assert_eq!(
            fail(Error::Server("Authorization Violation".into())),
            -WEIDA_NATS_ESERVER
        );
        assert_eq!(condition(), "Authorization Violation");
        assert_eq!(last_error_max(), -1);

        let too_large = Error::PayloadTooLarge {
            declared: 2_000_000,
            max: 1_048_576,
        };
        assert_eq!(fail(too_large), -WEIDA_NATS_EPAYLOAD_TOO_LARGE);
        assert_eq!(last_error_max(), 1_048_576);

        let subject = Error::InvalidSubject {
            subject: "a..b".into(),
            why: "has an empty token",
        };
        assert_eq!(fail(subject), -WEIDA_NATS_EINVALID_SUBJECT);
        assert_eq!(condition(), "has an empty token");

        let step = Error::HandshakeTimeout { step: "the INFO" };
        assert_eq!(fail(step), -WEIDA_NATS_EHANDSHAKE_TIMEOUT);
        assert_eq!(condition(), "the INFO");

        let io = Error::Io(std::io::Error::from_raw_os_error(111));
        assert_eq!(fail(io), -WEIDA_NATS_EIO);
        assert_eq!(last_error_os_code(), 111);
    }

    /// The names that read like ABI codes mean something else here and keep
    /// their own numbers.
    #[test]
    fn the_names_that_read_like_abi_codes_are_not_them() {
        let request = Error::RequestTimeout {
            after: Duration::ZERO,
        };
        assert_ne!(Nats::code(&request), crate::machinery::WEIDA_NATS_EAGAIN);
        assert_ne!(
            Nats::code(&Error::ConnectionGone),
            crate::machinery::WEIDA_NATS_ECLOSED
        );
        assert_ne!(
            Nats::code(&Error::Configuration(String::new())),
            crate::machinery::WEIDA_NATS_EINVAL
        );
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
