//! The enumerations of the codec that cross the ABI as constants (R7) and
//! the reason codes (docs/c/mqtt.md, "Constants"): their wire values are
//! the specification's, so a reason code read back is the byte itself.

use std::ffi::c_int;

use weida_c_core::value::wire;
use weida_mqtt_rs::{
    Completion, DisconnectReasonCode, Feature, PayloadFormat, QoS, Resumption, RetainHandling,
};

/// `QoS::AtMostOnce`.
pub const WEIDA_MQTT_QOS_AT_MOST_ONCE: c_int = 0;
/// `QoS::AtLeastOnce`.
pub const WEIDA_MQTT_QOS_AT_LEAST_ONCE: c_int = 1;
/// `QoS::ExactlyOnce`.
pub const WEIDA_MQTT_QOS_EXACTLY_ONCE: c_int = 2;

/// `RetainHandling::SendAtSubscribe`: send the retained messages when the
/// subscription is made.
pub const WEIDA_MQTT_RETAIN_HANDLING_SEND_AT_SUBSCRIBE: c_int = 0;
/// `RetainHandling::SendIfNew`: send them only if the subscription did not
/// exist.
pub const WEIDA_MQTT_RETAIN_HANDLING_SEND_IF_NEW: c_int = 1;
/// `RetainHandling::DoNotSend`: do not send retained messages.
pub const WEIDA_MQTT_RETAIN_HANDLING_DO_NOT_SEND: c_int = 2;

/// `PayloadFormat::Unspecified`: unspecified bytes.
pub const WEIDA_MQTT_PAYLOAD_FORMAT_UNSPECIFIED: c_int = 0;
/// `PayloadFormat::Utf8`: UTF-8 encoded character data.
pub const WEIDA_MQTT_PAYLOAD_FORMAT_UTF8: c_int = 1;

/// `Completion::Sent`: QoS 0, the bytes were handed to the transport.
pub const WEIDA_MQTT_COMPLETION_SENT: c_int = 0;
/// `Completion::Acknowledged`: QoS 1, the PUBACK's reason code came back.
pub const WEIDA_MQTT_COMPLETION_ACKNOWLEDGED: c_int = 1;
/// `Completion::Refused`: QoS 2 ended by a PUBREC of 0x80 or above.
pub const WEIDA_MQTT_COMPLETION_REFUSED: c_int = 2;
/// `Completion::Complete`: QoS 2, the PUBCOMP's reason code came back.
pub const WEIDA_MQTT_COMPLETION_COMPLETE: c_int = 3;

/// `Resumption::Resumed`: the server resumed the session and the exchanges
/// of the session went back on the wire.
pub const WEIDA_MQTT_RESUMPTION_RESUMED: c_int = 0;
/// `Resumption::Fresh`: neither side had anything.
pub const WEIDA_MQTT_RESUMPTION_FRESH: c_int = 1;
/// `Resumption::Discarded`: the server had no session and the client's
/// state was discarded.
pub const WEIDA_MQTT_RESUMPTION_DISCARDED: c_int = 2;

/// `Feature::Retain`: `Retain Available` (3.2.2.3.5).
pub const WEIDA_MQTT_FEATURE_RETAIN: c_int = 0;
/// `Feature::Qos(AtMostOnce)`: always available.
pub const WEIDA_MQTT_FEATURE_QOS_0: c_int = 1;
/// `Feature::Qos(AtLeastOnce)`: within `Maximum QoS` (3.2.2.3.4).
pub const WEIDA_MQTT_FEATURE_QOS_1: c_int = 2;
/// `Feature::Qos(ExactlyOnce)`: within `Maximum QoS` (3.2.2.3.4).
pub const WEIDA_MQTT_FEATURE_QOS_2: c_int = 3;
/// `Feature::WildcardSubscription` (3.2.2.3.11).
pub const WEIDA_MQTT_FEATURE_WILDCARD_SUBSCRIPTION: c_int = 4;
/// `Feature::SubscriptionIdentifier` (3.2.2.3.12).
pub const WEIDA_MQTT_FEATURE_SUBSCRIPTION_IDENTIFIER: c_int = 5;
/// `Feature::SharedSubscription` (3.2.2.3.13).
pub const WEIDA_MQTT_FEATURE_SHARED_SUBSCRIPTION: c_int = 6;
/// `Feature::TopicAlias`: `Topic Alias Maximum` (3.2.2.3.8).
pub const WEIDA_MQTT_FEATURE_TOPIC_ALIAS: c_int = 7;

// CONNACK reason codes (`ConnectReasonCode`, 3.2.2.2).

/// CONNACK 0x00: the connection is accepted.
pub const WEIDA_MQTT_CONNECT_SUCCESS: c_int = 0x00;
/// CONNACK 0x80: unspecified error.
pub const WEIDA_MQTT_CONNECT_UNSPECIFIED_ERROR: c_int = 0x80;
/// CONNACK 0x81: malformed packet.
pub const WEIDA_MQTT_CONNECT_MALFORMED_PACKET: c_int = 0x81;
/// CONNACK 0x82: protocol error.
pub const WEIDA_MQTT_CONNECT_PROTOCOL_ERROR: c_int = 0x82;
/// CONNACK 0x83: implementation specific error.
pub const WEIDA_MQTT_CONNECT_IMPLEMENTATION_SPECIFIC_ERROR: c_int = 0x83;
/// CONNACK 0x84: unsupported protocol version.
pub const WEIDA_MQTT_CONNECT_UNSUPPORTED_PROTOCOL_VERSION: c_int = 0x84;
/// CONNACK 0x85: client identifier not valid.
pub const WEIDA_MQTT_CONNECT_CLIENT_IDENTIFIER_NOT_VALID: c_int = 0x85;
/// CONNACK 0x86: bad user name or password.
pub const WEIDA_MQTT_CONNECT_BAD_USER_NAME_OR_PASSWORD: c_int = 0x86;
/// CONNACK 0x87: not authorized.
pub const WEIDA_MQTT_CONNECT_NOT_AUTHORIZED: c_int = 0x87;
/// CONNACK 0x88: server unavailable.
pub const WEIDA_MQTT_CONNECT_SERVER_UNAVAILABLE: c_int = 0x88;
/// CONNACK 0x89: server busy.
pub const WEIDA_MQTT_CONNECT_SERVER_BUSY: c_int = 0x89;
/// CONNACK 0x8A: banned.
pub const WEIDA_MQTT_CONNECT_BANNED: c_int = 0x8A;
/// CONNACK 0x8C: bad authentication method.
pub const WEIDA_MQTT_CONNECT_BAD_AUTHENTICATION_METHOD: c_int = 0x8C;
/// CONNACK 0x90: topic name invalid.
pub const WEIDA_MQTT_CONNECT_TOPIC_NAME_INVALID: c_int = 0x90;
/// CONNACK 0x95: packet too large.
pub const WEIDA_MQTT_CONNECT_PACKET_TOO_LARGE: c_int = 0x95;
/// CONNACK 0x97: quota exceeded.
pub const WEIDA_MQTT_CONNECT_QUOTA_EXCEEDED: c_int = 0x97;
/// CONNACK 0x99: payload format invalid.
pub const WEIDA_MQTT_CONNECT_PAYLOAD_FORMAT_INVALID: c_int = 0x99;
/// CONNACK 0x9A: retain not supported.
pub const WEIDA_MQTT_CONNECT_RETAIN_NOT_SUPPORTED: c_int = 0x9A;
/// CONNACK 0x9B: QoS not supported.
pub const WEIDA_MQTT_CONNECT_QOS_NOT_SUPPORTED: c_int = 0x9B;
/// CONNACK 0x9C: use another server.
pub const WEIDA_MQTT_CONNECT_USE_ANOTHER_SERVER: c_int = 0x9C;
/// CONNACK 0x9D: server moved.
pub const WEIDA_MQTT_CONNECT_SERVER_MOVED: c_int = 0x9D;
/// CONNACK 0x9F: connection rate exceeded.
pub const WEIDA_MQTT_CONNECT_CONNECTION_RATE_EXCEEDED: c_int = 0x9F;

// PUBACK reason codes (`PubackReasonCode`, 3.4.2.1); PUBREC's are the same
// (`PubrecReasonCode`).

/// PUBACK or PUBREC 0x00: accepted.
pub const WEIDA_MQTT_PUBACK_SUCCESS: c_int = 0x00;
/// PUBACK or PUBREC 0x10: no matching subscribers. A success.
pub const WEIDA_MQTT_PUBACK_NO_MATCHING_SUBSCRIBERS: c_int = 0x10;
/// PUBACK or PUBREC 0x80: unspecified error.
pub const WEIDA_MQTT_PUBACK_UNSPECIFIED_ERROR: c_int = 0x80;
/// PUBACK or PUBREC 0x83: implementation specific error.
pub const WEIDA_MQTT_PUBACK_IMPLEMENTATION_SPECIFIC_ERROR: c_int = 0x83;
/// PUBACK or PUBREC 0x87: not authorized.
pub const WEIDA_MQTT_PUBACK_NOT_AUTHORIZED: c_int = 0x87;
/// PUBACK or PUBREC 0x90: topic name invalid.
pub const WEIDA_MQTT_PUBACK_TOPIC_NAME_INVALID: c_int = 0x90;
/// PUBACK or PUBREC 0x91: packet identifier in use.
pub const WEIDA_MQTT_PUBACK_PACKET_IDENTIFIER_IN_USE: c_int = 0x91;
/// PUBACK or PUBREC 0x97: quota exceeded.
pub const WEIDA_MQTT_PUBACK_QUOTA_EXCEEDED: c_int = 0x97;
/// PUBACK or PUBREC 0x99: payload format invalid.
pub const WEIDA_MQTT_PUBACK_PAYLOAD_FORMAT_INVALID: c_int = 0x99;

// PUBREL reason codes (`PubrelReasonCode`, 3.6.2.1); PUBCOMP's are the
// same (`PubcompReasonCode`).

/// PUBREL or PUBCOMP 0x00: released, or publication complete.
pub const WEIDA_MQTT_PUBREL_SUCCESS: c_int = 0x00;
/// PUBREL or PUBCOMP 0x92: packet identifier not found.
pub const WEIDA_MQTT_PUBREL_PACKET_IDENTIFIER_NOT_FOUND: c_int = 0x92;

// SUBACK reason codes (`SubackReasonCode`, 3.9.3).

/// SUBACK 0x00: granted QoS 0.
pub const WEIDA_MQTT_SUBACK_GRANTED_QOS_0: c_int = 0x00;
/// SUBACK 0x01: granted QoS 1.
pub const WEIDA_MQTT_SUBACK_GRANTED_QOS_1: c_int = 0x01;
/// SUBACK 0x02: granted QoS 2.
pub const WEIDA_MQTT_SUBACK_GRANTED_QOS_2: c_int = 0x02;
/// SUBACK 0x80: unspecified error.
pub const WEIDA_MQTT_SUBACK_UNSPECIFIED_ERROR: c_int = 0x80;
/// SUBACK 0x83: implementation specific error.
pub const WEIDA_MQTT_SUBACK_IMPLEMENTATION_SPECIFIC_ERROR: c_int = 0x83;
/// SUBACK 0x87: not authorized.
pub const WEIDA_MQTT_SUBACK_NOT_AUTHORIZED: c_int = 0x87;
/// SUBACK 0x8F: topic filter invalid.
pub const WEIDA_MQTT_SUBACK_TOPIC_FILTER_INVALID: c_int = 0x8F;
/// SUBACK 0x91: packet identifier in use.
pub const WEIDA_MQTT_SUBACK_PACKET_IDENTIFIER_IN_USE: c_int = 0x91;
/// SUBACK 0x97: quota exceeded.
pub const WEIDA_MQTT_SUBACK_QUOTA_EXCEEDED: c_int = 0x97;
/// SUBACK 0x9E: shared subscriptions not supported.
pub const WEIDA_MQTT_SUBACK_SHARED_SUBSCRIPTIONS_NOT_SUPPORTED: c_int = 0x9E;
/// SUBACK 0xA1: subscription identifiers not supported.
pub const WEIDA_MQTT_SUBACK_SUBSCRIPTION_IDENTIFIERS_NOT_SUPPORTED: c_int = 0xA1;
/// SUBACK 0xA2: wildcard subscriptions not supported.
pub const WEIDA_MQTT_SUBACK_WILDCARD_SUBSCRIPTIONS_NOT_SUPPORTED: c_int = 0xA2;

// UNSUBACK reason codes (`UnsubackReasonCode`, 3.11.3).

/// UNSUBACK 0x00: the subscription is deleted.
pub const WEIDA_MQTT_UNSUBACK_SUCCESS: c_int = 0x00;
/// UNSUBACK 0x11: no subscription existed. A success.
pub const WEIDA_MQTT_UNSUBACK_NO_SUBSCRIPTION_EXISTED: c_int = 0x11;
/// UNSUBACK 0x80: unspecified error.
pub const WEIDA_MQTT_UNSUBACK_UNSPECIFIED_ERROR: c_int = 0x80;
/// UNSUBACK 0x83: implementation specific error.
pub const WEIDA_MQTT_UNSUBACK_IMPLEMENTATION_SPECIFIC_ERROR: c_int = 0x83;
/// UNSUBACK 0x87: not authorized.
pub const WEIDA_MQTT_UNSUBACK_NOT_AUTHORIZED: c_int = 0x87;
/// UNSUBACK 0x8F: topic filter invalid.
pub const WEIDA_MQTT_UNSUBACK_TOPIC_FILTER_INVALID: c_int = 0x8F;
/// UNSUBACK 0x91: packet identifier in use.
pub const WEIDA_MQTT_UNSUBACK_PACKET_IDENTIFIER_IN_USE: c_int = 0x91;

// DISCONNECT reason codes (`DisconnectReasonCode`, 3.14.2.1): what
// `weida_mqtt_client_disconnect` sends, and what a server's DISCONNECT
// carries (`weida_mqtt_last_error_reason`, `weida_mqtt_event_error_reason`).

/// DISCONNECT 0x00: normal disconnection; the server discards the Will.
pub const WEIDA_MQTT_DISCONNECT_NORMAL_DISCONNECTION: c_int = 0x00;
/// DISCONNECT 0x04: disconnect and publish the Will. Client to server only.
pub const WEIDA_MQTT_DISCONNECT_DISCONNECT_WITH_WILL_MESSAGE: c_int = 0x04;
/// DISCONNECT 0x80: unspecified error.
pub const WEIDA_MQTT_DISCONNECT_UNSPECIFIED_ERROR: c_int = 0x80;
/// DISCONNECT 0x81: malformed packet.
pub const WEIDA_MQTT_DISCONNECT_MALFORMED_PACKET: c_int = 0x81;
/// DISCONNECT 0x82: protocol error.
pub const WEIDA_MQTT_DISCONNECT_PROTOCOL_ERROR: c_int = 0x82;
/// DISCONNECT 0x83: implementation specific error.
pub const WEIDA_MQTT_DISCONNECT_IMPLEMENTATION_SPECIFIC_ERROR: c_int = 0x83;
/// DISCONNECT 0x87: not authorized.
pub const WEIDA_MQTT_DISCONNECT_NOT_AUTHORIZED: c_int = 0x87;
/// DISCONNECT 0x89: server busy.
pub const WEIDA_MQTT_DISCONNECT_SERVER_BUSY: c_int = 0x89;
/// DISCONNECT 0x8B: server shutting down.
pub const WEIDA_MQTT_DISCONNECT_SERVER_SHUTTING_DOWN: c_int = 0x8B;
/// DISCONNECT 0x8D: keep alive timeout.
pub const WEIDA_MQTT_DISCONNECT_KEEP_ALIVE_TIMEOUT: c_int = 0x8D;
/// DISCONNECT 0x8E: session taken over.
pub const WEIDA_MQTT_DISCONNECT_SESSION_TAKEN_OVER: c_int = 0x8E;
/// DISCONNECT 0x8F: topic filter invalid.
pub const WEIDA_MQTT_DISCONNECT_TOPIC_FILTER_INVALID: c_int = 0x8F;
/// DISCONNECT 0x90: topic name invalid.
pub const WEIDA_MQTT_DISCONNECT_TOPIC_NAME_INVALID: c_int = 0x90;
/// DISCONNECT 0x93: receive maximum exceeded.
pub const WEIDA_MQTT_DISCONNECT_RECEIVE_MAXIMUM_EXCEEDED: c_int = 0x93;
/// DISCONNECT 0x94: topic alias invalid.
pub const WEIDA_MQTT_DISCONNECT_TOPIC_ALIAS_INVALID: c_int = 0x94;
/// DISCONNECT 0x95: packet too large.
pub const WEIDA_MQTT_DISCONNECT_PACKET_TOO_LARGE: c_int = 0x95;
/// DISCONNECT 0x96: message rate too high.
pub const WEIDA_MQTT_DISCONNECT_MESSAGE_RATE_TOO_HIGH: c_int = 0x96;
/// DISCONNECT 0x97: quota exceeded.
pub const WEIDA_MQTT_DISCONNECT_QUOTA_EXCEEDED: c_int = 0x97;
/// DISCONNECT 0x98: administrative action.
pub const WEIDA_MQTT_DISCONNECT_ADMINISTRATIVE_ACTION: c_int = 0x98;
/// DISCONNECT 0x99: payload format invalid.
pub const WEIDA_MQTT_DISCONNECT_PAYLOAD_FORMAT_INVALID: c_int = 0x99;
/// DISCONNECT 0x9A: retain not supported.
pub const WEIDA_MQTT_DISCONNECT_RETAIN_NOT_SUPPORTED: c_int = 0x9A;
/// DISCONNECT 0x9B: QoS not supported.
pub const WEIDA_MQTT_DISCONNECT_QOS_NOT_SUPPORTED: c_int = 0x9B;
/// DISCONNECT 0x9C: use another server.
pub const WEIDA_MQTT_DISCONNECT_USE_ANOTHER_SERVER: c_int = 0x9C;
/// DISCONNECT 0x9D: server moved.
pub const WEIDA_MQTT_DISCONNECT_SERVER_MOVED: c_int = 0x9D;
/// DISCONNECT 0x9E: shared subscriptions not supported.
pub const WEIDA_MQTT_DISCONNECT_SHARED_SUBSCRIPTIONS_NOT_SUPPORTED: c_int = 0x9E;
/// DISCONNECT 0x9F: connection rate exceeded.
pub const WEIDA_MQTT_DISCONNECT_CONNECTION_RATE_EXCEEDED: c_int = 0x9F;
/// DISCONNECT 0xA0: maximum connect time.
pub const WEIDA_MQTT_DISCONNECT_MAXIMUM_CONNECT_TIME: c_int = 0xA0;
/// DISCONNECT 0xA1: subscription identifiers not supported.
pub const WEIDA_MQTT_DISCONNECT_SUBSCRIPTION_IDENTIFIERS_NOT_SUPPORTED: c_int = 0xA1;
/// DISCONNECT 0xA2: wildcard subscriptions not supported.
pub const WEIDA_MQTT_DISCONNECT_WILDCARD_SUBSCRIPTIONS_NOT_SUPPORTED: c_int = 0xA2;

pub(crate) fn qos(v: c_int) -> Result<QoS, c_int> {
    wire(v, |v| {
        u8::try_from(v).ok().and_then(|b| QoS::from_bits(b).ok())
    })
}

pub(crate) fn qos_wire(qos: QoS) -> c_int {
    c_int::from(qos.as_bits())
}

pub(crate) fn retain_handling(v: c_int) -> Result<RetainHandling, c_int> {
    wire(v, |v| {
        u8::try_from(v)
            .ok()
            .and_then(|b| RetainHandling::from_bits(b).ok())
    })
}

pub(crate) fn retain_handling_wire(handling: RetainHandling) -> c_int {
    c_int::from(handling.as_bits())
}

pub(crate) fn payload_format(v: c_int) -> Result<PayloadFormat, c_int> {
    wire(v, |v| match v {
        0 => Some(PayloadFormat::Unspecified),
        1 => Some(PayloadFormat::Utf8),
        _ => None,
    })
}

pub(crate) fn payload_format_wire(format: PayloadFormat) -> c_int {
    match format {
        PayloadFormat::Unspecified => WEIDA_MQTT_PAYLOAD_FORMAT_UNSPECIFIED,
        PayloadFormat::Utf8 => WEIDA_MQTT_PAYLOAD_FORMAT_UTF8,
    }
}

pub(crate) fn disconnect_reason(v: c_int) -> Result<DisconnectReasonCode, c_int> {
    wire(v, |v| {
        u8::try_from(v)
            .ok()
            .and_then(|b| DisconnectReasonCode::from_byte(b).ok())
    })
}

pub(crate) fn feature(v: c_int) -> Result<Feature, c_int> {
    wire(v, |v| {
        Some(match v {
            0 => Feature::Retain,
            1 => Feature::Qos(QoS::AtMostOnce),
            2 => Feature::Qos(QoS::AtLeastOnce),
            3 => Feature::Qos(QoS::ExactlyOnce),
            4 => Feature::WildcardSubscription,
            5 => Feature::SubscriptionIdentifier,
            6 => Feature::SharedSubscription,
            7 => Feature::TopicAlias,
            _ => return None,
        })
    })
}

pub(crate) fn resumption_wire(resumption: Resumption) -> c_int {
    match resumption {
        Resumption::Resumed => WEIDA_MQTT_RESUMPTION_RESUMED,
        Resumption::Fresh => WEIDA_MQTT_RESUMPTION_FRESH,
        Resumption::Discarded => WEIDA_MQTT_RESUMPTION_DISCARDED,
    }
}

/// A completion as the pair its op writes: the kind, and the reason code of
/// the hop (`-1` for QoS 0, which has none).
pub(crate) fn completion_wire(completion: Completion) -> (c_int, c_int) {
    let kind = match completion {
        Completion::Sent => WEIDA_MQTT_COMPLETION_SENT,
        Completion::Acknowledged(_) => WEIDA_MQTT_COMPLETION_ACKNOWLEDGED,
        Completion::Refused(_) => WEIDA_MQTT_COMPLETION_REFUSED,
        Completion::Complete(_) => WEIDA_MQTT_COMPLETION_COMPLETE,
    };
    (kind, completion.reason_code().map_or(-1, c_int::from))
}

#[cfg(test)]
mod tests {
    use super::*;
    use weida_mqtt_codec::reason::{
        CONNECT_REASON_CODES, DISCONNECT_REASON_CODES, PUBACK_REASON_CODES, PUBREL_REASON_CODES,
        SUBACK_REASON_CODES, UNSUBACK_REASON_CODES,
    };
    use weida_mqtt_codec::{PubackReasonCode, PubrelReasonCode};
    use weida_mqtt_rs::{ConnectReasonCode, SubackReasonCode, UnsubackReasonCode};

    /// Every constant of a family carries the byte of the variant it names,
    /// and the family names every variant the codec lists: a code the codec
    /// adds fails the count, a wrong byte fails the pair.
    macro_rules! family {
        ($all:expr, $kind:ty, $( $constant:expr => $variant:expr ),+ $(,)?) => {{
            let named: &[(c_int, $kind)] = &[ $( ($constant, $variant) ),+ ];
            for (constant, variant) in named {
                assert_eq!(*constant, c_int::from(variant.as_byte()), "{variant:?}");
            }
            assert_eq!(named.len(), $all.len(), "{}", stringify!($kind));
            for variant in $all {
                assert!(named.iter().any(|(_, v)| v == variant), "{variant:?} has no constant");
            }
        }};
    }

    #[test]
    fn connect_reason_constants_are_the_codes_bytes() {
        use ConnectReasonCode as C;
        family!(CONNECT_REASON_CODES, C,
            WEIDA_MQTT_CONNECT_SUCCESS => C::Success,
            WEIDA_MQTT_CONNECT_UNSPECIFIED_ERROR => C::UnspecifiedError,
            WEIDA_MQTT_CONNECT_MALFORMED_PACKET => C::MalformedPacket,
            WEIDA_MQTT_CONNECT_PROTOCOL_ERROR => C::ProtocolError,
            WEIDA_MQTT_CONNECT_IMPLEMENTATION_SPECIFIC_ERROR => C::ImplementationSpecificError,
            WEIDA_MQTT_CONNECT_UNSUPPORTED_PROTOCOL_VERSION => C::UnsupportedProtocolVersion,
            WEIDA_MQTT_CONNECT_CLIENT_IDENTIFIER_NOT_VALID => C::ClientIdentifierNotValid,
            WEIDA_MQTT_CONNECT_BAD_USER_NAME_OR_PASSWORD => C::BadUserNameOrPassword,
            WEIDA_MQTT_CONNECT_NOT_AUTHORIZED => C::NotAuthorized,
            WEIDA_MQTT_CONNECT_SERVER_UNAVAILABLE => C::ServerUnavailable,
            WEIDA_MQTT_CONNECT_SERVER_BUSY => C::ServerBusy,
            WEIDA_MQTT_CONNECT_BANNED => C::Banned,
            WEIDA_MQTT_CONNECT_BAD_AUTHENTICATION_METHOD => C::BadAuthenticationMethod,
            WEIDA_MQTT_CONNECT_TOPIC_NAME_INVALID => C::TopicNameInvalid,
            WEIDA_MQTT_CONNECT_PACKET_TOO_LARGE => C::PacketTooLarge,
            WEIDA_MQTT_CONNECT_QUOTA_EXCEEDED => C::QuotaExceeded,
            WEIDA_MQTT_CONNECT_PAYLOAD_FORMAT_INVALID => C::PayloadFormatInvalid,
            WEIDA_MQTT_CONNECT_RETAIN_NOT_SUPPORTED => C::RetainNotSupported,
            WEIDA_MQTT_CONNECT_QOS_NOT_SUPPORTED => C::QosNotSupported,
            WEIDA_MQTT_CONNECT_USE_ANOTHER_SERVER => C::UseAnotherServer,
            WEIDA_MQTT_CONNECT_SERVER_MOVED => C::ServerMoved,
            WEIDA_MQTT_CONNECT_CONNECTION_RATE_EXCEEDED => C::ConnectionRateExceeded,
        );
    }

    #[test]
    fn publish_and_ack_reason_constants_are_the_codes_bytes() {
        use PubackReasonCode as P;
        family!(PUBACK_REASON_CODES, P,
            WEIDA_MQTT_PUBACK_SUCCESS => P::Success,
            WEIDA_MQTT_PUBACK_NO_MATCHING_SUBSCRIBERS => P::NoMatchingSubscribers,
            WEIDA_MQTT_PUBACK_UNSPECIFIED_ERROR => P::UnspecifiedError,
            WEIDA_MQTT_PUBACK_IMPLEMENTATION_SPECIFIC_ERROR => P::ImplementationSpecificError,
            WEIDA_MQTT_PUBACK_NOT_AUTHORIZED => P::NotAuthorized,
            WEIDA_MQTT_PUBACK_TOPIC_NAME_INVALID => P::TopicNameInvalid,
            WEIDA_MQTT_PUBACK_PACKET_IDENTIFIER_IN_USE => P::PacketIdentifierInUse,
            WEIDA_MQTT_PUBACK_QUOTA_EXCEEDED => P::QuotaExceeded,
            WEIDA_MQTT_PUBACK_PAYLOAD_FORMAT_INVALID => P::PayloadFormatInvalid,
        );
        use PubrelReasonCode as R;
        family!(PUBREL_REASON_CODES, R,
            WEIDA_MQTT_PUBREL_SUCCESS => R::Success,
            WEIDA_MQTT_PUBREL_PACKET_IDENTIFIER_NOT_FOUND => R::PacketIdentifierNotFound,
        );
    }

    #[test]
    fn subscription_reason_constants_are_the_codes_bytes() {
        use SubackReasonCode as S;
        family!(SUBACK_REASON_CODES, S,
            WEIDA_MQTT_SUBACK_GRANTED_QOS_0 => S::GrantedQos0,
            WEIDA_MQTT_SUBACK_GRANTED_QOS_1 => S::GrantedQos1,
            WEIDA_MQTT_SUBACK_GRANTED_QOS_2 => S::GrantedQos2,
            WEIDA_MQTT_SUBACK_UNSPECIFIED_ERROR => S::UnspecifiedError,
            WEIDA_MQTT_SUBACK_IMPLEMENTATION_SPECIFIC_ERROR => S::ImplementationSpecificError,
            WEIDA_MQTT_SUBACK_NOT_AUTHORIZED => S::NotAuthorized,
            WEIDA_MQTT_SUBACK_TOPIC_FILTER_INVALID => S::TopicFilterInvalid,
            WEIDA_MQTT_SUBACK_PACKET_IDENTIFIER_IN_USE => S::PacketIdentifierInUse,
            WEIDA_MQTT_SUBACK_QUOTA_EXCEEDED => S::QuotaExceeded,
            WEIDA_MQTT_SUBACK_SHARED_SUBSCRIPTIONS_NOT_SUPPORTED => S::SharedSubscriptionsNotSupported,
            WEIDA_MQTT_SUBACK_SUBSCRIPTION_IDENTIFIERS_NOT_SUPPORTED => S::SubscriptionIdentifiersNotSupported,
            WEIDA_MQTT_SUBACK_WILDCARD_SUBSCRIPTIONS_NOT_SUPPORTED => S::WildcardSubscriptionsNotSupported,
        );
        use UnsubackReasonCode as U;
        family!(UNSUBACK_REASON_CODES, U,
            WEIDA_MQTT_UNSUBACK_SUCCESS => U::Success,
            WEIDA_MQTT_UNSUBACK_NO_SUBSCRIPTION_EXISTED => U::NoSubscriptionExisted,
            WEIDA_MQTT_UNSUBACK_UNSPECIFIED_ERROR => U::UnspecifiedError,
            WEIDA_MQTT_UNSUBACK_IMPLEMENTATION_SPECIFIC_ERROR => U::ImplementationSpecificError,
            WEIDA_MQTT_UNSUBACK_NOT_AUTHORIZED => U::NotAuthorized,
            WEIDA_MQTT_UNSUBACK_TOPIC_FILTER_INVALID => U::TopicFilterInvalid,
            WEIDA_MQTT_UNSUBACK_PACKET_IDENTIFIER_IN_USE => U::PacketIdentifierInUse,
        );
    }

    #[test]
    fn disconnect_reason_constants_are_the_codes_bytes() {
        use DisconnectReasonCode as D;
        family!(DISCONNECT_REASON_CODES, D,
            WEIDA_MQTT_DISCONNECT_NORMAL_DISCONNECTION => D::NormalDisconnection,
            WEIDA_MQTT_DISCONNECT_DISCONNECT_WITH_WILL_MESSAGE => D::DisconnectWithWillMessage,
            WEIDA_MQTT_DISCONNECT_UNSPECIFIED_ERROR => D::UnspecifiedError,
            WEIDA_MQTT_DISCONNECT_MALFORMED_PACKET => D::MalformedPacket,
            WEIDA_MQTT_DISCONNECT_PROTOCOL_ERROR => D::ProtocolError,
            WEIDA_MQTT_DISCONNECT_IMPLEMENTATION_SPECIFIC_ERROR => D::ImplementationSpecificError,
            WEIDA_MQTT_DISCONNECT_NOT_AUTHORIZED => D::NotAuthorized,
            WEIDA_MQTT_DISCONNECT_SERVER_BUSY => D::ServerBusy,
            WEIDA_MQTT_DISCONNECT_SERVER_SHUTTING_DOWN => D::ServerShuttingDown,
            WEIDA_MQTT_DISCONNECT_KEEP_ALIVE_TIMEOUT => D::KeepAliveTimeout,
            WEIDA_MQTT_DISCONNECT_SESSION_TAKEN_OVER => D::SessionTakenOver,
            WEIDA_MQTT_DISCONNECT_TOPIC_FILTER_INVALID => D::TopicFilterInvalid,
            WEIDA_MQTT_DISCONNECT_TOPIC_NAME_INVALID => D::TopicNameInvalid,
            WEIDA_MQTT_DISCONNECT_RECEIVE_MAXIMUM_EXCEEDED => D::ReceiveMaximumExceeded,
            WEIDA_MQTT_DISCONNECT_TOPIC_ALIAS_INVALID => D::TopicAliasInvalid,
            WEIDA_MQTT_DISCONNECT_PACKET_TOO_LARGE => D::PacketTooLarge,
            WEIDA_MQTT_DISCONNECT_MESSAGE_RATE_TOO_HIGH => D::MessageRateTooHigh,
            WEIDA_MQTT_DISCONNECT_QUOTA_EXCEEDED => D::QuotaExceeded,
            WEIDA_MQTT_DISCONNECT_ADMINISTRATIVE_ACTION => D::AdministrativeAction,
            WEIDA_MQTT_DISCONNECT_PAYLOAD_FORMAT_INVALID => D::PayloadFormatInvalid,
            WEIDA_MQTT_DISCONNECT_RETAIN_NOT_SUPPORTED => D::RetainNotSupported,
            WEIDA_MQTT_DISCONNECT_QOS_NOT_SUPPORTED => D::QosNotSupported,
            WEIDA_MQTT_DISCONNECT_USE_ANOTHER_SERVER => D::UseAnotherServer,
            WEIDA_MQTT_DISCONNECT_SERVER_MOVED => D::ServerMoved,
            WEIDA_MQTT_DISCONNECT_SHARED_SUBSCRIPTIONS_NOT_SUPPORTED => D::SharedSubscriptionsNotSupported,
            WEIDA_MQTT_DISCONNECT_CONNECTION_RATE_EXCEEDED => D::ConnectionRateExceeded,
            WEIDA_MQTT_DISCONNECT_MAXIMUM_CONNECT_TIME => D::MaximumConnectTime,
            WEIDA_MQTT_DISCONNECT_SUBSCRIPTION_IDENTIFIERS_NOT_SUPPORTED => D::SubscriptionIdentifiersNotSupported,
            WEIDA_MQTT_DISCONNECT_WILDCARD_SUBSCRIPTIONS_NOT_SUPPORTED => D::WildcardSubscriptionsNotSupported,
        );
    }

    #[test]
    fn enumerations_take_their_wire_values_only() {
        assert_eq!(qos(WEIDA_MQTT_QOS_EXACTLY_ONCE), Ok(QoS::ExactlyOnce));
        assert!(qos(3).is_err() && qos(-1).is_err());
        assert_eq!(
            retain_handling(WEIDA_MQTT_RETAIN_HANDLING_DO_NOT_SEND),
            Ok(RetainHandling::DoNotSend)
        );
        assert!(retain_handling(3).is_err());
        assert_eq!(payload_format(1), Ok(PayloadFormat::Utf8));
        assert!(payload_format(2).is_err());
        assert_eq!(
            disconnect_reason(WEIDA_MQTT_DISCONNECT_DISCONNECT_WITH_WILL_MESSAGE),
            Ok(DisconnectReasonCode::DisconnectWithWillMessage)
        );
        // 0x01 is no DISCONNECT code, and 0x1_0000 fits no byte.
        assert!(disconnect_reason(0x01).is_err() && disconnect_reason(0x1_0000).is_err());
        assert_eq!(
            feature(WEIDA_MQTT_FEATURE_TOPIC_ALIAS),
            Ok(Feature::TopicAlias)
        );
        assert!(feature(8).is_err());
    }

    #[test]
    fn a_completion_is_its_kind_and_the_hops_code() {
        use weida_mqtt_codec::PubcompReasonCode;
        assert_eq!(
            completion_wire(Completion::Sent),
            (WEIDA_MQTT_COMPLETION_SENT, -1)
        );
        assert_eq!(
            completion_wire(Completion::Acknowledged(
                PubackReasonCode::NoMatchingSubscribers
            )),
            (WEIDA_MQTT_COMPLETION_ACKNOWLEDGED, 0x10)
        );
        assert_eq!(
            completion_wire(Completion::Refused(PubackReasonCode::NotAuthorized)),
            (WEIDA_MQTT_COMPLETION_REFUSED, 0x87)
        );
        assert_eq!(
            completion_wire(Completion::Complete(PubcompReasonCode::Success)),
            (WEIDA_MQTT_COMPLETION_COMPLETE, 0)
        );
    }
}
