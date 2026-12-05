//! `weida_amqp_rs::Error` at the ABI: one code per variant, in declaration
//! order, and what a failure records beyond its text (docs/c/amqp.md,
//! "Errors"; docs/c/README.md R9).

use std::ffi::{CStr, c_int};

use weida_c_core::{Abi, Record};
use weida_amqp_rs::Error;

/// `Error::Io`: the transport failed; see `weida_amqp_last_error_os_code`.
pub const WEIDA_AMQP_EIO: c_int = 1;
/// `Error::Runtime`: the runtime or the resolver failed, or the context
/// could not be created.
pub const WEIDA_AMQP_ERUNTIME: c_int = 2;
/// `Error::Decode`: the peer's octets could not be decoded.
pub const WEIDA_AMQP_EDECODE: c_int = 3;
/// `Error::Encode`: something to send cannot be encoded: a frame above the
/// negotiated `max-frame-size`, a delivery-tag over 32 octets, a message
/// section that does not fit.
pub const WEIDA_AMQP_EENCODE: c_int = 4;
/// `Error::BadProtocolHeader`: the eight octets the peer answered with were
/// not a protocol header, or named a layer this client does not implement.
pub const WEIDA_AMQP_EBAD_PROTOCOL_HEADER: c_int = 5;
/// `Error::SecurityLayerRequired`: the server answered a protocol-id this
/// client did not ask for (a SASL or TLS layer it demands).
pub const WEIDA_AMQP_ESECURITY_LAYER_REQUIRED: c_int = 6;
/// `Error::VersionMismatch`: the server speaks another AMQP version
/// (`0.9.1` here means an AMQP 0-9-1 server on the shared port).
pub const WEIDA_AMQP_EVERSION_MISMATCH: c_int = 7;
/// `Error::Sasl`: the SASL dialog ended in something other than `ok`; the
/// `WEIDA_AMQP_SASL_CODE_*` constant is `weida_amqp_last_error_reason`.
pub const WEIDA_AMQP_ESASL: c_int = 8;
/// `Error::NoSharedSaslMechanism`: the server offered no mechanism this
/// client speaks.
pub const WEIDA_AMQP_ENO_SHARED_SASL_MECHANISM: c_int = 9;
/// `Error::Tls`: TLS was required and failed or is absent from the build.
pub const WEIDA_AMQP_ETLS: c_int = 10;
/// `Error::Closed`: the peer closed the connection (or an endpoint of it),
/// with the condition it gave in `weida_amqp_last_error_condition`. Not
/// `WEIDA_AMQP_ECLOSED`, which is a dropped handle.
pub const WEIDA_AMQP_ECONNECTION_CLOSED: c_int = 11;
/// `Error::Local`: this client closed the connection because of the
/// condition in `weida_amqp_last_error_condition`.
pub const WEIDA_AMQP_ELOCAL: c_int = 12;
/// `Error::IdleTimeout`: no frame arrived within the local idle threshold.
pub const WEIDA_AMQP_EIDLE_TIMEOUT: c_int = 13;
/// `Error::WriteTimeout`: the socket took no octets for the write timeout:
/// the peer has stopped reading.
pub const WEIDA_AMQP_EWRITE_TIMEOUT: c_int = 14;
/// `Error::HandshakeTimeout`: a step of the handshake did not finish in
/// time; the step is named in the message. Not `WEIDA_AMQP_EAGAIN`, which is
/// a caller's own wait giving up (R4).
pub const WEIDA_AMQP_EHANDSHAKE_TIMEOUT: c_int = 15;
/// `Error::ConnectionGone`: the connection is gone; nothing further can be
/// sent on it.
pub const WEIDA_AMQP_ECONNECTION_GONE: c_int = 16;
/// `Error::Configuration`: a value is unusable, refused at configuration
/// time (an option's `validate`, a TLS value, a message the builder cannot
/// hold).
pub const WEIDA_AMQP_ECONFIGURATION: c_int = 17;

/// The marker the core's generic pieces take (`Tried<S, Amqp>`,
/// `Op<T, Amqp>`, `fail::<Amqp>`). Public only because the handles' `AsOp`
/// impls name it; the module is private.
pub struct Amqp;

impl Abi for Amqp {
    type Error = Error;

    /// One exhaustive match: a new variant does not compile without a code.
    fn code(e: &Error) -> c_int {
        match e {
            Error::Io(_) => WEIDA_AMQP_EIO,
            Error::Runtime(_) => WEIDA_AMQP_ERUNTIME,
            Error::Decode(_) => WEIDA_AMQP_EDECODE,
            Error::Encode(_) => WEIDA_AMQP_EENCODE,
            Error::BadProtocolHeader(_) => WEIDA_AMQP_EBAD_PROTOCOL_HEADER,
            Error::SecurityLayerRequired { .. } => WEIDA_AMQP_ESECURITY_LAYER_REQUIRED,
            Error::VersionMismatch { .. } => WEIDA_AMQP_EVERSION_MISMATCH,
            Error::Sasl { .. } => WEIDA_AMQP_ESASL,
            Error::NoSharedSaslMechanism { .. } => WEIDA_AMQP_ENO_SHARED_SASL_MECHANISM,
            Error::Tls(_) => WEIDA_AMQP_ETLS,
            Error::Closed(_) => WEIDA_AMQP_ECONNECTION_CLOSED,
            Error::Local(_) => WEIDA_AMQP_ELOCAL,
            Error::IdleTimeout { .. } => WEIDA_AMQP_EIDLE_TIMEOUT,
            Error::WriteTimeout { .. } => WEIDA_AMQP_EWRITE_TIMEOUT,
            Error::HandshakeTimeout { .. } => WEIDA_AMQP_EHANDSHAKE_TIMEOUT,
            Error::ConnectionGone => WEIDA_AMQP_ECONNECTION_GONE,
            Error::Configuration(_) => WEIDA_AMQP_ECONFIGURATION,
        }
    }

    fn record(e: &Error, record: &mut Record) {
        match e {
            Error::Io(io) => record.set_os_code(io.raw_os_error().unwrap_or(0)),
            Error::Sasl { code, .. } => record.set_reason(c_int::from(code.octet())),
            Error::Closed(Some(condition)) | Error::Local(condition) => {
                record.set_condition(&condition.condition);
            }
            Error::HandshakeTimeout { step } => record.set_condition(step),
            _ => {}
        }
    }

    fn describe(code: c_int) -> Option<&'static CStr> {
        Some(match code {
            WEIDA_AMQP_EIO => c"the transport failed",
            WEIDA_AMQP_ERUNTIME => c"the runtime or the resolver failed",
            WEIDA_AMQP_EDECODE => c"the peer's octets could not be decoded",
            WEIDA_AMQP_EENCODE => c"something to send cannot be encoded or is too large",
            WEIDA_AMQP_EBAD_PROTOCOL_HEADER => c"the peer answered with a bad protocol header",
            WEIDA_AMQP_ESECURITY_LAYER_REQUIRED => c"the server requires a security layer",
            WEIDA_AMQP_EVERSION_MISMATCH => c"the server speaks another AMQP version",
            WEIDA_AMQP_ESASL => c"the SASL dialog did not end in ok",
            WEIDA_AMQP_ENO_SHARED_SASL_MECHANISM => c"no SASL mechanism in common with the server",
            WEIDA_AMQP_ETLS => c"TLS failed or is not available",
            WEIDA_AMQP_ECONNECTION_CLOSED => c"the peer closed the connection",
            WEIDA_AMQP_ELOCAL => c"this client closed the connection",
            WEIDA_AMQP_EIDLE_TIMEOUT => c"no frame arrived within the idle threshold",
            WEIDA_AMQP_EWRITE_TIMEOUT => c"the peer stopped reading",
            WEIDA_AMQP_EHANDSHAKE_TIMEOUT => c"a handshake step did not finish in time",
            WEIDA_AMQP_ECONNECTION_GONE => c"the connection is gone",
            WEIDA_AMQP_ECONFIGURATION => c"invalid configuration",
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
    weida_c_core::fail::<Amqp>(e)
}

#[cfg(test)]
mod tests {
    use super::*;
    use weida_amqp_codec::{DecodeError, EncodeError, ProtocolId, SaslCode};
    use weida_amqp_codec::protocol_header::Version;
    use weida_amqp_rs::Condition;
    use weida_c_core::{last_error_condition, last_error_os_code, last_error_reason};

    /// One value of every variant. A new variant fails the exhaustive match
    /// of `code` first; this list is what the next tests walk.
    fn every_variant() -> Vec<Error> {
        vec![
            Error::Io(std::io::Error::from_raw_os_error(111)),
            Error::Runtime(weida_core::Error::Runtime("gone".into())),
            Error::Decode(DecodeError::UnknownFrameType(9)),
            Error::Encode(EncodeError::FrameTooLarge { size: 9, max: 8 }),
            Error::BadProtocolHeader(DecodeError::UnknownFrameType(9)),
            Error::SecurityLayerRequired {
                requested: ProtocolId::Amqp,
                offered: ProtocolId::Sasl,
            },
            Error::VersionMismatch {
                offered: Version {
                    major: 0,
                    minor: 9,
                    revision: 1,
                },
            },
            Error::Sasl {
                code: SaslCode::Auth,
                mechanism: "PLAIN".into(),
            },
            Error::NoSharedSaslMechanism {
                offered: vec!["GSSAPI".into()],
            },
            Error::Tls("no".into()),
            Error::Closed(Some(Condition::described("amqp:not-found", "no such node"))),
            Error::Local(Condition::new("amqp:decode-error")),
            Error::IdleTimeout { after_ms: 100 },
            Error::WriteTimeout {
                after: std::time::Duration::from_secs(1),
            },
            Error::HandshakeTimeout {
                step: "the answering begin",
            },
            Error::ConnectionGone,
            Error::Configuration("bad".into()),
        ]
    }

    #[test]
    fn every_variant_has_its_own_code_below_the_abi_codes() {
        let mut seen = Vec::new();
        for e in every_variant() {
            let code = Amqp::code(&e);
            assert!((1..100).contains(&code), "{e}: {code}");
            assert!(!seen.contains(&code), "{e}: {code} is used twice");
            assert!(Amqp::describe(code).is_some(), "{e}: {code} has no text");
            seen.push(code);
        }
        assert_eq!(seen, (1..=17).collect::<Vec<_>>(), "declaration order");
        assert!(Amqp::describe(18).is_none());
    }

    #[test]
    fn a_failure_records_its_reason_condition_and_os_code() {
        assert_eq!(
            fail(Error::Sasl {
                code: SaslCode::SysTemp,
                mechanism: "PLAIN".into()
            }),
            -WEIDA_AMQP_ESASL
        );
        assert_eq!(last_error_reason(), 4);

        let closed = Error::Closed(Some(Condition::described(
            "amqp:resource-limit-exceeded",
            "too many",
        )));
        assert_eq!(fail(closed), -WEIDA_AMQP_ECONNECTION_CLOSED);
        assert_eq!(condition(), "amqp:resource-limit-exceeded");

        assert_eq!(
            fail(Error::Local(Condition::new("amqp:connection:forced"))),
            -WEIDA_AMQP_ELOCAL
        );
        assert_eq!(condition(), "amqp:connection:forced");

        let step = Error::HandshakeTimeout {
            step: "the answering begin",
        };
        assert_eq!(fail(step), -WEIDA_AMQP_EHANDSHAKE_TIMEOUT);
        assert_eq!(condition(), "the answering begin");

        let io = Error::Io(std::io::Error::from_raw_os_error(111));
        assert_eq!(fail(io), -WEIDA_AMQP_EIO);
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
