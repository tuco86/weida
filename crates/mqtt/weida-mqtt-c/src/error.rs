//! `weida_mqtt_rs::Error` at the ABI: one code per variant, in declaration
//! order, and what a failure records beyond its text (docs/c/mqtt.md,
//! "Errors"; docs/c/README.md R9).

use std::ffi::{CStr, c_int};

use weida_c_core::{Abi, Record};
use weida_mqtt_rs::Error;

/// `Error::ConnectionRefused`: the server refused the CONNECT; the reason
/// code is `weida_mqtt_last_error_reason` (`WEIDA_MQTT_CONNECT_*`).
pub const WEIDA_MQTT_ECONNECTION_REFUSED: c_int = 1;
/// `Error::ServerDisconnected`: the server sent DISCONNECT; the reason code
/// is `weida_mqtt_last_error_reason` (`WEIDA_MQTT_DISCONNECT_*`).
pub const WEIDA_MQTT_ESERVER_DISCONNECTED: c_int = 2;
/// `Error::ConnectionClosed`: the peer closed the transport with no
/// DISCONNECT. Not `WEIDA_MQTT_ECLOSED`, which is a dropped handle.
pub const WEIDA_MQTT_ECONNECTION_CLOSED: c_int = 3;
/// `Error::Unavailable`: a feature the server declared unavailable was
/// used, refused before the packet was sent; the reason code the server
/// would have sent is `weida_mqtt_last_error_reason`, the feature's name
/// `weida_mqtt_last_error_condition`.
pub const WEIDA_MQTT_EUNAVAILABLE: c_int = 4;
/// `Error::UnexpectedPacket`: the server sent a packet the protocol does not
/// permit at that point.
pub const WEIDA_MQTT_EUNEXPECTED_PACKET: c_int = 5;
/// `Error::AuthenticationMethodMismatch`: an AUTH or CONNACK named another
/// authentication method than the CONNECT did.
pub const WEIDA_MQTT_EAUTHENTICATION_METHOD_MISMATCH: c_int = 6;
/// `Error::AuthenticationFailed`: enhanced authentication did not establish
/// who the server is, or the application refused or did not answer an AUTH
/// request in time (`docs/c/mqtt.md`, "The authentication queue").
pub const WEIDA_MQTT_EAUTHENTICATION_FAILED: c_int = 7;
/// `Error::SessionPresentWithoutState`: the CONNACK resumed a session this
/// client holds no state for, so the connection was closed.
pub const WEIDA_MQTT_ESESSION_PRESENT_WITHOUT_STATE: c_int = 8;
/// `Error::QuotaExhausted`: the send quota and the queue behind it are full.
pub const WEIDA_MQTT_EQUOTA_EXHAUSTED: c_int = 9;
/// `Error::ReceiveMaximumExceeded`: the server had more QoS 1 or 2 messages
/// in flight toward this client than the `Receive Maximum` it was told.
pub const WEIDA_MQTT_ERECEIVE_MAXIMUM_EXCEEDED: c_int = 10;
/// `Error::InvalidTopic`: a Topic Name or Filter broke the grammar; the rule
/// is `weida_mqtt_last_error_condition`.
pub const WEIDA_MQTT_EINVALID_TOPIC: c_int = 11;
/// `Error::AcknowledgementLengthMismatch`: a SUBACK or UNSUBACK carried a
/// different number of reason codes than the request carried filters.
pub const WEIDA_MQTT_EACKNOWLEDGEMENT_LENGTH_MISMATCH: c_int = 12;
/// `Error::Protocol`: the server broke the protocol; the reason code, where
/// the violation has one, is `weida_mqtt_last_error_reason`.
pub const WEIDA_MQTT_EPROTOCOL: c_int = 13;
/// `Error::Encode`: the client was asked to send what cannot be encoded, or
/// what exceeds the server's `Maximum Packet Size`.
pub const WEIDA_MQTT_EENCODE: c_int = 14;
/// `Error::Configuration`: a value is unusable, refused at configuration
/// time (an option's `validate`, a TLS value, a Subscription Identifier).
pub const WEIDA_MQTT_ECONFIGURATION: c_int = 15;
/// `Error::Timeout`: nothing happened within a bound the client set; the
/// wait's name (`CONNACK`, `PINGRESP`, `write`, ...) is
/// `weida_mqtt_last_error_condition`. Not `WEIDA_MQTT_EAGAIN`, which is a
/// caller's own wait giving up (R4).
pub const WEIDA_MQTT_ETIMEOUT: c_int = 16;
/// `Error::NotConnected`: the connection is gone.
pub const WEIDA_MQTT_ENOT_CONNECTED: c_int = 17;
/// `Error::Io`: the transport failed; see `weida_mqtt_last_error_os_code`.
pub const WEIDA_MQTT_EIO: c_int = 18;
/// `Error::Runtime`: the runtime or the resolver failed, or the context
/// could not be created.
pub const WEIDA_MQTT_ERUNTIME: c_int = 19;

/// The marker the core's generic pieces take (`Tried<S, Mqtt>`,
/// `Op<T, Mqtt>`, `fail::<Mqtt>`). Public only because the handles' `AsOp`
/// impls name it; the module is private.
pub struct Mqtt;

impl Abi for Mqtt {
    type Error = Error;

    /// One exhaustive match: a new variant does not compile without a code.
    fn code(e: &Error) -> c_int {
        match e {
            Error::ConnectionRefused(_) => WEIDA_MQTT_ECONNECTION_REFUSED,
            Error::ServerDisconnected(_) => WEIDA_MQTT_ESERVER_DISCONNECTED,
            Error::ConnectionClosed => WEIDA_MQTT_ECONNECTION_CLOSED,
            Error::Unavailable { .. } => WEIDA_MQTT_EUNAVAILABLE,
            Error::UnexpectedPacket { .. } => WEIDA_MQTT_EUNEXPECTED_PACKET,
            Error::AuthenticationMethodMismatch => WEIDA_MQTT_EAUTHENTICATION_METHOD_MISMATCH,
            Error::AuthenticationFailed(_) => WEIDA_MQTT_EAUTHENTICATION_FAILED,
            Error::SessionPresentWithoutState => WEIDA_MQTT_ESESSION_PRESENT_WITHOUT_STATE,
            Error::QuotaExhausted { .. } => WEIDA_MQTT_EQUOTA_EXHAUSTED,
            Error::ReceiveMaximumExceeded { .. } => WEIDA_MQTT_ERECEIVE_MAXIMUM_EXCEEDED,
            Error::InvalidTopic { .. } => WEIDA_MQTT_EINVALID_TOPIC,
            Error::AcknowledgementLengthMismatch { .. } => {
                WEIDA_MQTT_EACKNOWLEDGEMENT_LENGTH_MISMATCH
            }
            Error::Protocol(_) => WEIDA_MQTT_EPROTOCOL,
            Error::Encode(_) => WEIDA_MQTT_EENCODE,
            Error::Configuration(_) => WEIDA_MQTT_ECONFIGURATION,
            Error::Timeout(_) => WEIDA_MQTT_ETIMEOUT,
            Error::NotConnected => WEIDA_MQTT_ENOT_CONNECTED,
            Error::Io(_) => WEIDA_MQTT_EIO,
            Error::Runtime(_) => WEIDA_MQTT_ERUNTIME,
        }
    }

    fn record(e: &Error, record: &mut Record) {
        if let Some(code) = e.reason_code() {
            record.set_reason(c_int::from(code));
        }
        match e {
            Error::Io(io) => record.set_os_code(io.raw_os_error().unwrap_or(0)),
            Error::Timeout(wait) => record.set_condition(wait),
            Error::Unavailable { feature, .. } => record.set_condition(feature.name()),
            Error::InvalidTopic { reason, .. } => record.set_condition(reason),
            _ => {}
        }
    }

    fn describe(code: c_int) -> Option<&'static CStr> {
        Some(match code {
            WEIDA_MQTT_ECONNECTION_REFUSED => c"the server refused the connection",
            WEIDA_MQTT_ESERVER_DISCONNECTED => c"the server disconnected",
            WEIDA_MQTT_ECONNECTION_CLOSED => c"the peer closed the connection without a DISCONNECT",
            WEIDA_MQTT_EUNAVAILABLE => c"the server does not offer a feature that was used",
            WEIDA_MQTT_EUNEXPECTED_PACKET => c"the server sent a packet that is not permitted here",
            WEIDA_MQTT_EAUTHENTICATION_METHOD_MISMATCH => {
                c"the server named another authentication method than the CONNECT did"
            }
            WEIDA_MQTT_EAUTHENTICATION_FAILED => c"authentication failed",
            WEIDA_MQTT_ESESSION_PRESENT_WITHOUT_STATE => {
                c"the server resumed a session this client has no state for"
            }
            WEIDA_MQTT_EQUOTA_EXHAUSTED => c"the send quota is exhausted",
            WEIDA_MQTT_ERECEIVE_MAXIMUM_EXCEEDED => {
                c"the server exceeded the Receive Maximum this client declared"
            }
            WEIDA_MQTT_EINVALID_TOPIC => c"a topic name or filter is not valid",
            WEIDA_MQTT_EACKNOWLEDGEMENT_LENGTH_MISMATCH => {
                c"an acknowledgement carried the wrong number of reason codes"
            }
            WEIDA_MQTT_EPROTOCOL => c"the server broke the protocol",
            WEIDA_MQTT_EENCODE => c"the packet cannot be encoded or is too large",
            WEIDA_MQTT_ECONFIGURATION => c"invalid configuration",
            WEIDA_MQTT_ETIMEOUT => c"timed out waiting for the peer",
            WEIDA_MQTT_ENOT_CONNECTED => c"not connected",
            WEIDA_MQTT_EIO => c"the transport failed",
            WEIDA_MQTT_ERUNTIME => c"the runtime or the resolver failed",
            _ => return None,
        })
    }

    fn io(e: std::io::Error) -> Error {
        Error::Io(e)
    }

    fn runtime_ended(why: &str) -> Error {
        Error::Runtime(why.to_owned())
    }
}

/// Records `e` on this thread and returns its negative code.
pub(crate) fn fail(e: Error) -> c_int {
    weida_c_core::fail::<Mqtt>(e)
}

#[cfg(test)]
mod tests {
    use super::*;
    use weida_c_core::{last_error_condition, last_error_os_code, last_error_reason};
    use weida_mqtt_rs::{ConnectReasonCode, DisconnectReasonCode, Feature, QoS};

    /// One value of every variant. A new variant fails the exhaustive match
    /// of `code` first; this list is what the next tests walk.
    fn every_variant() -> Vec<Error> {
        vec![
            Error::ConnectionRefused(ConnectReasonCode::NotAuthorized),
            Error::ServerDisconnected(DisconnectReasonCode::SessionTakenOver),
            Error::ConnectionClosed,
            Error::Unavailable {
                feature: Feature::Retain,
                reason_code: 0x9A,
            },
            Error::UnexpectedPacket {
                packet_type: weida_mqtt_rs::PacketType::Auth,
            },
            Error::AuthenticationMethodMismatch,
            Error::AuthenticationFailed("no".into()),
            Error::SessionPresentWithoutState,
            Error::QuotaExhausted { quota: 1 },
            Error::ReceiveMaximumExceeded { quota: 1 },
            Error::InvalidTopic {
                topic: "a/#/b".into(),
                reason: "# must be last",
            },
            Error::AcknowledgementLengthMismatch {
                packet_type: weida_mqtt_rs::PacketType::Suback,
                sent: 2,
                received: 1,
            },
            Error::Protocol(weida_mqtt_codec::DecodeError::InvalidQos { qos: 3 }),
            Error::Encode(weida_mqtt_codec::EncodeError::FieldTooLong { len: 70_000 }),
            Error::Configuration("bad".into()),
            Error::Timeout("CONNACK"),
            Error::NotConnected,
            Error::Io(std::io::Error::from_raw_os_error(111)),
            Error::Runtime("gone".into()),
        ]
    }

    #[test]
    fn every_variant_has_its_own_code_below_the_abi_codes() {
        let mut seen = Vec::new();
        for e in every_variant() {
            let code = Mqtt::code(&e);
            assert!((1..100).contains(&code), "{e}: {code}");
            assert!(!seen.contains(&code), "{e}: {code} is used twice");
            assert!(Mqtt::describe(code).is_some(), "{e}: {code} has no text");
            seen.push(code);
        }
        assert_eq!(seen, (1..=19).collect::<Vec<_>>(), "declaration order");
    }

    #[test]
    fn a_failure_records_its_reason_condition_and_os_code() {
        let refused = Error::ConnectionRefused(ConnectReasonCode::BadUserNameOrPassword);
        assert_eq!(fail(refused), -WEIDA_MQTT_ECONNECTION_REFUSED);
        assert_eq!(last_error_reason(), 0x86);

        let unavailable = Error::Unavailable {
            feature: Feature::Qos(QoS::ExactlyOnce),
            reason_code: 0x9B,
        };
        assert_eq!(fail(unavailable), -WEIDA_MQTT_EUNAVAILABLE);
        assert_eq!(last_error_reason(), 0x9B);
        assert_eq!(condition(), "Maximum QoS");

        assert_eq!(fail(Error::Timeout("PINGRESP")), -WEIDA_MQTT_ETIMEOUT);
        assert_eq!(last_error_reason(), 0);
        assert_eq!(condition(), "PINGRESP");

        let io = Error::Io(std::io::Error::from_raw_os_error(111));
        assert_eq!(fail(io), -WEIDA_MQTT_EIO);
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
