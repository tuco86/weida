//! The enumerations and bounds of the library that cross the ABI as constants
//! (R7) (docs/c/amqp.md, "Constants"): wire values where the protocol gives
//! one, the Rust declaration order where it names its variants with symbols.

use std::ffi::c_int;

use weida_amqp_codec::{ReceiverSettleMode, Role, SenderSettleMode};
use weida_amqp_rs::{DistributionMode, TerminusDurability, TerminusExpiryPolicy, TlsMode};
use weida_c_core::value::wire;

// How TLS is reached (`TlsMode`).

/// `TlsMode::None`: no TLS. The default.
pub const WEIDA_AMQP_TLS_MODE_NONE: c_int = 0;
/// `TlsMode::Layered`: in-band, `AMQP %d2 1.0.0`, the handshake, then
/// `AMQP %d0 1.0.0` inside it.
pub const WEIDA_AMQP_TLS_MODE_LAYERED: c_int = 1;
/// `TlsMode::Direct`: out-of-band, a pure TLS listener (`amqps`, port 5671).
pub const WEIDA_AMQP_TLS_MODE_DIRECT: c_int = 2;

// The end of a link (`Role`): the wire `boolean` of `attach.role`.

/// `Role::Sender`: sends `transfer`, holds `delivery-count`.
pub const WEIDA_AMQP_ROLE_SENDER: c_int = 0;
/// `Role::Receiver`: grants credit, settles.
pub const WEIDA_AMQP_ROLE_RECEIVER: c_int = 1;

// `SenderSettleMode`: the `ubyte` on the wire.

/// `SenderSettleMode::Unsettled`: every delivery is sent unsettled.
pub const WEIDA_AMQP_SND_SETTLE_MODE_UNSETTLED: c_int = 0;
/// `SenderSettleMode::Settled`: every delivery is settled as it is sent.
pub const WEIDA_AMQP_SND_SETTLE_MODE_SETTLED: c_int = 1;
/// `SenderSettleMode::Mixed`: the sender chooses per delivery. The default.
pub const WEIDA_AMQP_SND_SETTLE_MODE_MIXED: c_int = 2;

// `ReceiverSettleMode`: the `ubyte` on the wire.

/// `ReceiverSettleMode::First`: the receiver settles as it reports. The
/// default.
pub const WEIDA_AMQP_RCV_SETTLE_MODE_FIRST: c_int = 0;
/// `ReceiverSettleMode::Second`: the receiver settles after the sender
/// has.
pub const WEIDA_AMQP_RCV_SETTLE_MODE_SECOND: c_int = 1;

// `TerminusDurability`: the `uint` on the wire.

/// `TerminusDurability::None`: no terminus state is retained.
pub const WEIDA_AMQP_DURABILITY_NONE: c_int = 0;
/// `TerminusDurability::Configuration`: the existence and configuration of
/// the terminus are retained.
pub const WEIDA_AMQP_DURABILITY_CONFIGURATION: c_int = 1;
/// `TerminusDurability::UnsettledState`: those, plus the unsettled state for
/// durable messages.
pub const WEIDA_AMQP_DURABILITY_UNSETTLED_STATE: c_int = 2;

// `TerminusExpiryPolicy`: a `symbol` on the wire, so the declaration order.

/// `TerminusExpiryPolicy::LinkDetach` (`link-detach`).
pub const WEIDA_AMQP_EXPIRY_POLICY_LINK_DETACH: c_int = 0;
/// `TerminusExpiryPolicy::SessionEnd` (`session-end`). The default.
pub const WEIDA_AMQP_EXPIRY_POLICY_SESSION_END: c_int = 1;
/// `TerminusExpiryPolicy::ConnectionClose` (`connection-close`).
pub const WEIDA_AMQP_EXPIRY_POLICY_CONNECTION_CLOSE: c_int = 2;
/// `TerminusExpiryPolicy::Never` (`never`).
pub const WEIDA_AMQP_EXPIRY_POLICY_NEVER: c_int = 3;

// `DistributionMode`: a `symbol` on the wire, so the declaration order.

/// `DistributionMode::Move` (`move`): competing consumers.
pub const WEIDA_AMQP_DISTRIBUTION_MODE_MOVE: c_int = 0;
/// `DistributionMode::Copy` (`copy`): the message stays for other links.
pub const WEIDA_AMQP_DISTRIBUTION_MODE_COPY: c_int = 1;

// `SaslCode`: the `ubyte` of `sasl-outcome.code`.

/// `SaslCode::Ok`: authentication succeeded.
pub const WEIDA_AMQP_SASL_CODE_OK: c_int = 0;
/// `SaslCode::Auth`: the credentials were not valid.
pub const WEIDA_AMQP_SASL_CODE_AUTH: c_int = 1;
/// `SaslCode::Sys`: a system error; the outcome is undefined.
pub const WEIDA_AMQP_SASL_CODE_SYS: c_int = 2;
/// `SaslCode::SysPerm`: a permanent system error.
pub const WEIDA_AMQP_SASL_CODE_SYS_PERM: c_int = 3;
/// `SaslCode::SysTemp`: a transient system error.
pub const WEIDA_AMQP_SASL_CODE_SYS_TEMP: c_int = 4;

// `Outcome`: the descriptor byte of the delivery state (Part 3 §3.4).

/// `Outcome::Accepted` (descriptor `0x24`).
pub const WEIDA_AMQP_OUTCOME_ACCEPTED: c_int = 0x24;
/// `Outcome::Rejected` (descriptor `0x25`).
pub const WEIDA_AMQP_OUTCOME_REJECTED: c_int = 0x25;
/// `Outcome::Released` (descriptor `0x26`).
pub const WEIDA_AMQP_OUTCOME_RELEASED: c_int = 0x26;
/// `Outcome::Modified` (descriptor `0x27`).
pub const WEIDA_AMQP_OUTCOME_MODIFIED: c_int = 0x27;

// `Settlement`: what a peer's `disposition` amounts to for one delivery.

/// `Settlement::Nothing`: no such delivery here.
pub const WEIDA_AMQP_SETTLEMENT_NOTHING: c_int = 0;
/// `Settlement::Settled`: the peer published an outcome and settled.
pub const WEIDA_AMQP_SETTLEMENT_SETTLED: c_int = 1;
/// `Settlement::Provisional`: the peer published an outcome and did not
/// settle (`rcv-settle-mode=second`).
pub const WEIDA_AMQP_SETTLEMENT_PROVISIONAL: c_int = 2;
/// `Settlement::Progress`: a non-terminal `received` state.
pub const WEIDA_AMQP_SETTLEMENT_PROGRESS: c_int = 3;

// `State`: where a connection is.

/// `State::Open`: both `open` frames have been exchanged.
pub const WEIDA_AMQP_CONNECTION_STATE_OPEN: c_int = 0;
/// `State::Closing`: `close` was sent, the peer's is awaited.
pub const WEIDA_AMQP_CONNECTION_STATE_CLOSING: c_int = 1;
/// `State::Closed`: done; the condition the peer closed with, or the one
/// this end refused the peer with, is in the state.
pub const WEIDA_AMQP_CONNECTION_STATE_CLOSED: c_int = 2;
/// `State::Failed`: the connection failed; the error text is in the state.
pub const WEIDA_AMQP_CONNECTION_STATE_FAILED: c_int = 3;

// `SessionState`: where a session is.

/// `SessionState::Beginning`: `begin` sent, the answer not seen.
pub const WEIDA_AMQP_SESSION_STATE_BEGINNING: c_int = 0;
/// `SessionState::Begun`: both `begin` frames exchanged.
pub const WEIDA_AMQP_SESSION_STATE_BEGUN: c_int = 1;
/// `SessionState::Ending`: `end` sent without an error.
pub const WEIDA_AMQP_SESSION_STATE_ENDING: c_int = 2;
/// `SessionState::Discarding`: `end(error)` sent or received; input is
/// discarded until the partner's `end`.
pub const WEIDA_AMQP_SESSION_STATE_DISCARDING: c_int = 3;
/// `SessionState::Ended`: done.
pub const WEIDA_AMQP_SESSION_STATE_ENDED: c_int = 4;

// `LinkState`: where a link is.

/// `LinkState::Attaching`: `attach` sent, the answer not seen.
pub const WEIDA_AMQP_LINK_STATE_ATTACHING: c_int = 0;
/// `LinkState::Attached`: both `attach` frames exchanged.
pub const WEIDA_AMQP_LINK_STATE_ATTACHED: c_int = 1;
/// `LinkState::Detaching`: `detach` sent, the partner's not seen.
pub const WEIDA_AMQP_LINK_STATE_DETACHING: c_int = 2;
/// `LinkState::Detached`: done.
pub const WEIDA_AMQP_LINK_STATE_DETACHED: c_int = 3;

// `LinkEvent` and `SessionEvent`.

/// `LinkEvent::Delivery`: a whole message arrived.
pub const WEIDA_AMQP_LINK_EVENT_DELIVERY: c_int = 0;
/// `LinkEvent::Outcome`: a delivery's state changed.
pub const WEIDA_AMQP_LINK_EVENT_OUTCOME: c_int = 1;
/// `LinkEvent::Flow`: the peer's `flow` changed the link's credit.
pub const WEIDA_AMQP_LINK_EVENT_FLOW: c_int = 2;
/// `LinkEvent::Detached`: the link detached; always the last event.
pub const WEIDA_AMQP_LINK_EVENT_DETACHED: c_int = 3;
/// `SessionEvent::Ended`: the session ended; always the only event.
pub const WEIDA_AMQP_SESSION_EVENT_ENDED: c_int = 0;

// The kinds of a message's values (`Value`): the declaration order.

/// `Value::Null`.
pub const WEIDA_AMQP_VALUE_NULL: c_int = 0;
/// `Value::Boolean`.
pub const WEIDA_AMQP_VALUE_BOOLEAN: c_int = 1;
/// `Value::Ubyte`.
pub const WEIDA_AMQP_VALUE_UBYTE: c_int = 2;
/// `Value::Ushort`.
pub const WEIDA_AMQP_VALUE_USHORT: c_int = 3;
/// `Value::Uint`.
pub const WEIDA_AMQP_VALUE_UINT: c_int = 4;
/// `Value::Ulong`.
pub const WEIDA_AMQP_VALUE_ULONG: c_int = 5;
/// `Value::Byte`.
pub const WEIDA_AMQP_VALUE_BYTE: c_int = 6;
/// `Value::Short`.
pub const WEIDA_AMQP_VALUE_SHORT: c_int = 7;
/// `Value::Int`.
pub const WEIDA_AMQP_VALUE_INT: c_int = 8;
/// `Value::Long`.
pub const WEIDA_AMQP_VALUE_LONG: c_int = 9;
/// `Value::Float`.
pub const WEIDA_AMQP_VALUE_FLOAT: c_int = 10;
/// `Value::Double`.
pub const WEIDA_AMQP_VALUE_DOUBLE: c_int = 11;
/// `Value::Decimal32`.
pub const WEIDA_AMQP_VALUE_DECIMAL32: c_int = 12;
/// `Value::Decimal64`.
pub const WEIDA_AMQP_VALUE_DECIMAL64: c_int = 13;
/// `Value::Decimal128`.
pub const WEIDA_AMQP_VALUE_DECIMAL128: c_int = 14;
/// `Value::Char`.
pub const WEIDA_AMQP_VALUE_CHAR: c_int = 15;
/// `Value::Timestamp`.
pub const WEIDA_AMQP_VALUE_TIMESTAMP: c_int = 16;
/// `Value::Uuid`.
pub const WEIDA_AMQP_VALUE_UUID: c_int = 17;
/// `Value::Binary`.
pub const WEIDA_AMQP_VALUE_BINARY: c_int = 18;
/// `Value::String`.
pub const WEIDA_AMQP_VALUE_STRING: c_int = 19;
/// `Value::Symbol`.
pub const WEIDA_AMQP_VALUE_SYMBOL: c_int = 20;
/// `Value::List`.
pub const WEIDA_AMQP_VALUE_LIST: c_int = 21;
/// `Value::Map`.
pub const WEIDA_AMQP_VALUE_MAP: c_int = 22;
/// `Value::Array`.
pub const WEIDA_AMQP_VALUE_ARRAY: c_int = 23;
/// `Value::Described`.
pub const WEIDA_AMQP_VALUE_DESCRIBED: c_int = 24;

// The kinds of a message's identifier (`MessageId`): the declaration order.

/// `MessageId::Ulong`.
pub const WEIDA_AMQP_MESSAGE_ID_ULONG: c_int = 0;
/// `MessageId::Uuid`.
pub const WEIDA_AMQP_MESSAGE_ID_UUID: c_int = 1;
/// `MessageId::Binary`.
pub const WEIDA_AMQP_MESSAGE_ID_BINARY: c_int = 2;
/// `MessageId::String`.
pub const WEIDA_AMQP_MESSAGE_ID_STRING: c_int = 3;

// The kinds of a message's body (`Body`): the declaration order.

/// `Body::Empty`: no body section (not conformant, as the Rust type says).
pub const WEIDA_AMQP_BODY_EMPTY: c_int = 0;
/// `Body::Data`: one or more `data` sections.
pub const WEIDA_AMQP_BODY_DATA: c_int = 1;
/// `Body::Sequence`: one or more `amqp-sequence` sections.
pub const WEIDA_AMQP_BODY_SEQUENCE: c_int = 2;
/// `Body::Value`: a single `amqp-value` section.
pub const WEIDA_AMQP_BODY_VALUE: c_int = 3;

// The bounds and defaults of the library, each equal to its Rust constant.
// Each is a literal, not an expression: cffi's parser takes only numbers in
// a `#define`, and a unit test compares each to its Rust constant.
/// `ConnectionOptions::new`'s `max_frame_size` (`DEFAULT_MAX_FRAME_SIZE`).
pub const WEIDA_AMQP_DEFAULT_MAX_FRAME_SIZE: u32 = 131_072;
/// `ConnectionOptions::new`'s `idle_time_out` in milliseconds
/// (`DEFAULT_IDLE_TIME_OUT`).
pub const WEIDA_AMQP_DEFAULT_IDLE_TIME_OUT_MS: i64 = 60_000;
/// `ConnectionOptions::new`'s `channel_max` (`DEFAULT_CHANNEL_MAX`).
pub const WEIDA_AMQP_DEFAULT_CHANNEL_MAX: u16 = 255;
/// `ConnectionOptions::new`'s `handshake_timeout` in milliseconds
/// (`DEFAULT_HANDSHAKE_TIMEOUT`).
pub const WEIDA_AMQP_DEFAULT_HANDSHAKE_TIMEOUT_MS: u64 = 15_000;
/// `ConnectionOptions::new`'s `close_budget` in milliseconds
/// (`DEFAULT_CLOSE_BUDGET`).
pub const WEIDA_AMQP_DEFAULT_CLOSE_BUDGET_MS: u64 = 5_000;
/// `ConnectionOptions::new`'s `write_timeout` in milliseconds
/// (`DEFAULT_WRITE_TIMEOUT`).
pub const WEIDA_AMQP_DEFAULT_WRITE_TIMEOUT_MS: u64 = 10_000;
/// `ConnectionOptions::new`'s `max_resolved_addresses`
/// (`DEFAULT_MAX_RESOLVED_ADDRESSES`).
pub const WEIDA_AMQP_DEFAULT_MAX_RESOLVED_ADDRESSES: u64 = 8;
/// The longest any deadline may be set to, in milliseconds (`MAX_TIMEOUT`).
pub const WEIDA_AMQP_MAX_TIMEOUT_MS: u64 = 31_536_000_000;
/// The IANA port for AMQP (`PORT`).
pub const WEIDA_AMQP_PORT: u16 = 5672;
/// The IANA port for TLS-first AMQP (`SECURE_PORT`).
pub const WEIDA_AMQP_SECURE_PORT: u16 = 5671;
/// `SessionOptions::default`'s `handle_max` (`DEFAULT_HANDLE_MAX`).
pub const WEIDA_AMQP_DEFAULT_HANDLE_MAX: u32 = 255;
/// `SessionOptions::default`'s two windows, in `transfer` frames
/// (`DEFAULT_WINDOW`).
pub const WEIDA_AMQP_DEFAULT_WINDOW: u32 = 400;
/// `LinkOptions`' `max_message_size` for both constructors
/// (`DEFAULT_MAX_MESSAGE_SIZE`): 16 MiB.
pub const WEIDA_AMQP_DEFAULT_MAX_MESSAGE_SIZE: u64 = 16_777_216;
/// How many reports a link keeps for a reader that has not come
/// (`MAX_QUEUED_REPORTS`).
pub const WEIDA_AMQP_MAX_QUEUED_REPORTS: u64 = 1024;
/// The deliveries a link keeps state for (`DEFAULT_MAX_UNSETTLED`).
pub const WEIDA_AMQP_DEFAULT_MAX_UNSETTLED: u64 = 2048;
/// Frames queued for the driver before a sender waits (`OUTGOING_QUEUE`).
pub const WEIDA_AMQP_OUTGOING_QUEUE: u64 = 64;
/// The least keep-alive period in milliseconds (`MIN_KEEPALIVE`).
pub const WEIDA_AMQP_MIN_KEEPALIVE_MS: u64 = 50;
/// The rounds of a SASL challenge/response loop (`sasl::MAX_ROUNDS`).
pub const WEIDA_AMQP_SASL_MAX_ROUNDS: u64 = 16;

pub(crate) fn tls_mode(v: c_int) -> Result<TlsMode, c_int> {
    wire(v, |v| match v {
        0 => Some(TlsMode::None),
        1 => Some(TlsMode::Layered),
        2 => Some(TlsMode::Direct),
        _ => None,
    })
}

pub(crate) fn tls_mode_wire(mode: TlsMode) -> c_int {
    match mode {
        TlsMode::None => WEIDA_AMQP_TLS_MODE_NONE,
        TlsMode::Layered => WEIDA_AMQP_TLS_MODE_LAYERED,
        TlsMode::Direct => WEIDA_AMQP_TLS_MODE_DIRECT,
    }
}

pub(crate) fn role(v: c_int) -> Result<Role, c_int> {
    wire(v, |v| match v {
        0 => Some(Role::Sender),
        1 => Some(Role::Receiver),
        _ => None,
    })
}

pub(crate) fn role_wire(role: Role) -> c_int {
    if role.is_receiver() {
        WEIDA_AMQP_ROLE_RECEIVER
    } else {
        WEIDA_AMQP_ROLE_SENDER
    }
}

pub(crate) fn snd_settle_mode(v: c_int) -> Result<SenderSettleMode, c_int> {
    wire(v, |v| {
        u8::try_from(v)
            .ok()
            .and_then(|octet| SenderSettleMode::from_octet(octet).ok())
    })
}

pub(crate) fn snd_settle_mode_wire(mode: SenderSettleMode) -> c_int {
    c_int::from(mode.octet())
}

pub(crate) fn rcv_settle_mode_wire(mode: ReceiverSettleMode) -> c_int {
    c_int::from(mode.octet())
}

pub(crate) fn durability_wire(durability: TerminusDurability) -> c_int {
    c_int::try_from(durability.code()).expect("a code of 0 to 2")
}

pub(crate) fn rcv_settle_mode(v: c_int) -> Result<ReceiverSettleMode, c_int> {
    wire(v, |v| {
        u8::try_from(v)
            .ok()
            .and_then(|octet| ReceiverSettleMode::from_octet(octet).ok())
    })
}

pub(crate) fn durability(v: c_int) -> Result<TerminusDurability, c_int> {
    wire(v, |v| {
        u32::try_from(v)
            .ok()
            .and_then(|code| TerminusDurability::from_code(code).ok())
    })
}

pub(crate) fn expiry_policy(v: c_int) -> Result<TerminusExpiryPolicy, c_int> {
    wire(v, |v| match v {
        0 => Some(TerminusExpiryPolicy::LinkDetach),
        1 => Some(TerminusExpiryPolicy::SessionEnd),
        2 => Some(TerminusExpiryPolicy::ConnectionClose),
        3 => Some(TerminusExpiryPolicy::Never),
        _ => None,
    })
}

pub(crate) fn expiry_policy_wire(policy: TerminusExpiryPolicy) -> c_int {
    match policy {
        TerminusExpiryPolicy::LinkDetach => WEIDA_AMQP_EXPIRY_POLICY_LINK_DETACH,
        TerminusExpiryPolicy::SessionEnd => WEIDA_AMQP_EXPIRY_POLICY_SESSION_END,
        TerminusExpiryPolicy::ConnectionClose => WEIDA_AMQP_EXPIRY_POLICY_CONNECTION_CLOSE,
        TerminusExpiryPolicy::Never => WEIDA_AMQP_EXPIRY_POLICY_NEVER,
    }
}

/// A distribution mode in: negative is none (R7).
pub(crate) fn distribution_mode(v: c_int) -> Result<Option<DistributionMode>, c_int> {
    if v < 0 {
        return Ok(None);
    }
    wire(v, |v| match v {
        0 => Some(Some(DistributionMode::Move)),
        1 => Some(Some(DistributionMode::Copy)),
        _ => None,
    })
}

pub(crate) fn distribution_mode_wire(mode: Option<DistributionMode>) -> c_int {
    match mode {
        None => -1,
        Some(DistributionMode::Move) => WEIDA_AMQP_DISTRIBUTION_MODE_MOVE,
        Some(DistributionMode::Copy) => WEIDA_AMQP_DISTRIBUTION_MODE_COPY,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use weida_amqp_codec::message::{Body, MessageId};
    use weida_amqp_codec::{SaslCode, Value};
    use weida_amqp_rs::{Outcome, Settlement};

    #[test]
    fn codec_constants_are_the_wire_values() {
        assert_eq!(WEIDA_AMQP_SASL_CODE_OK, c_int::from(SaslCode::Ok.octet()));
        assert_eq!(
            WEIDA_AMQP_SASL_CODE_AUTH,
            c_int::from(SaslCode::Auth.octet())
        );
        assert_eq!(WEIDA_AMQP_SASL_CODE_SYS, c_int::from(SaslCode::Sys.octet()));
        assert_eq!(
            WEIDA_AMQP_SASL_CODE_SYS_PERM,
            c_int::from(SaslCode::SysPerm.octet())
        );
        assert_eq!(
            WEIDA_AMQP_SASL_CODE_SYS_TEMP,
            c_int::from(SaslCode::SysTemp.octet())
        );
        assert!(SaslCode::from_octet(5).is_err(), "five codes, no more");

        for (constant, mode) in [
            (
                WEIDA_AMQP_SND_SETTLE_MODE_UNSETTLED,
                SenderSettleMode::Unsettled,
            ),
            (
                WEIDA_AMQP_SND_SETTLE_MODE_SETTLED,
                SenderSettleMode::Settled,
            ),
            (WEIDA_AMQP_SND_SETTLE_MODE_MIXED, SenderSettleMode::Mixed),
        ] {
            assert_eq!(snd_settle_mode(constant), Ok(mode));
            assert_eq!(c_int::from(mode.octet()), constant);
        }
        assert!(snd_settle_mode(3).is_err() && snd_settle_mode(-1).is_err());
        for (constant, mode) in [
            (WEIDA_AMQP_RCV_SETTLE_MODE_FIRST, ReceiverSettleMode::First),
            (
                WEIDA_AMQP_RCV_SETTLE_MODE_SECOND,
                ReceiverSettleMode::Second,
            ),
        ] {
            assert_eq!(rcv_settle_mode(constant), Ok(mode));
            assert_eq!(c_int::from(mode.octet()), constant);
        }
        assert!(rcv_settle_mode(2).is_err());
        assert_eq!(role(WEIDA_AMQP_ROLE_SENDER), Ok(Role::Sender));
        assert_eq!(role(WEIDA_AMQP_ROLE_RECEIVER), Ok(Role::Receiver));
        assert!(role(2).is_err());
        assert_eq!(role_wire(Role::Receiver), WEIDA_AMQP_ROLE_RECEIVER);
    }

    #[test]
    fn terminus_constants_are_their_wire_values_or_declaration_order() {
        for (constant, durability) in [
            (WEIDA_AMQP_DURABILITY_NONE, TerminusDurability::None),
            (
                WEIDA_AMQP_DURABILITY_CONFIGURATION,
                TerminusDurability::Configuration,
            ),
            (
                WEIDA_AMQP_DURABILITY_UNSETTLED_STATE,
                TerminusDurability::UnsettledState,
            ),
        ] {
            assert_eq!(self::durability(constant), Ok(durability));
            assert_eq!(c_int::try_from(durability.code()), Ok(constant));
        }
        assert!(durability(3).is_err());

        let policies = [
            TerminusExpiryPolicy::LinkDetach,
            TerminusExpiryPolicy::SessionEnd,
            TerminusExpiryPolicy::ConnectionClose,
            TerminusExpiryPolicy::Never,
        ];
        for (index, policy) in policies.into_iter().enumerate() {
            let constant = c_int::try_from(index).expect("small");
            assert_eq!(expiry_policy(constant), Ok(policy));
            assert_eq!(expiry_policy_wire(policy), constant);
        }
        assert!(expiry_policy(4).is_err());

        assert_eq!(distribution_mode(-1), Ok(None));
        assert_eq!(
            distribution_mode(WEIDA_AMQP_DISTRIBUTION_MODE_COPY),
            Ok(Some(DistributionMode::Copy))
        );
        assert_eq!(
            distribution_mode_wire(Some(DistributionMode::Move)),
            WEIDA_AMQP_DISTRIBUTION_MODE_MOVE
        );
        assert!(distribution_mode(2).is_err());
        assert_eq!(tls_mode(WEIDA_AMQP_TLS_MODE_DIRECT), Ok(TlsMode::Direct));
        assert!(tls_mode(3).is_err());
    }

    #[test]
    fn outcome_constants_are_the_descriptor_bytes() {
        let names = [
            (WEIDA_AMQP_OUTCOME_ACCEPTED, Outcome::Accepted),
            (
                WEIDA_AMQP_OUTCOME_REJECTED,
                Outcome::Rejected { error: None },
            ),
            (WEIDA_AMQP_OUTCOME_RELEASED, Outcome::Released),
            (
                WEIDA_AMQP_OUTCOME_MODIFIED,
                Outcome::Modified {
                    delivery_failed: None,
                    undeliverable_here: None,
                    message_annotations: None,
                },
            ),
        ];
        for (constant, outcome) in names {
            let mut bytes = Vec::new();
            weida_amqp_codec::encode::value(&outcome.to_state().to_value(), &mut bytes)
                .expect("encodes");
            // Described type constructor, then the smallulong descriptor.
            assert_eq!(
                bytes[..3],
                [0x00, 0x53, u8::try_from(constant).expect("a byte")]
            );
        }
    }

    #[test]
    fn the_counts_of_the_families_are_pinned() {
        // One value of every variant, so that a new one fails here and
        // gets a constant.
        let kinds = [
            Value::Null,
            Value::Boolean(true),
            Value::Ubyte(0),
            Value::Ushort(0),
            Value::Uint(0),
            Value::Ulong(0),
            Value::Byte(0),
            Value::Short(0),
            Value::Int(0),
            Value::Long(0),
            Value::Float(0.0),
            Value::Double(0.0),
            Value::Decimal32([0; 4]),
            Value::Decimal64([0; 8]),
            Value::Decimal128([0; 16]),
            Value::Char('a'),
            Value::Timestamp(0),
            Value::Uuid([0; 16]),
            Value::Binary(&[]),
            Value::String(""),
            Value::Symbol(""),
            Value::List(vec![]),
            Value::Map(vec![]),
            Value::Array(weida_amqp_codec::Array::new(
                weida_amqp_codec::ElementKind::Primitive(weida_amqp_codec::codes::UBYTE),
                vec![],
            )),
            Value::Described(Box::new(weida_amqp_codec::Described {
                descriptor: weida_amqp_codec::Descriptor::Code(1),
                value: Value::Null,
            })),
        ];
        for (index, value) in kinds.iter().enumerate() {
            assert_eq!(
                crate::message::value_kind(value),
                c_int::try_from(index).expect("small")
            );
        }
        assert_eq!(kinds.len(), 25);
        assert_eq!(WEIDA_AMQP_VALUE_DESCRIBED, 24);
        let ids = [
            MessageId::Ulong(0),
            MessageId::Uuid([0; 16]),
            MessageId::Binary(&[]),
            MessageId::String(""),
        ];
        assert_eq!(ids.len(), 4);
        for (index, id) in ids.iter().enumerate() {
            assert_eq!(
                crate::message::message_id_kind(id),
                c_int::try_from(index).expect("small")
            );
        }
        let bodies = [
            Body::Empty,
            Body::Data(vec![]),
            Body::Sequence(vec![]),
            Body::Value(Value::Null),
        ];
        assert_eq!(bodies.len(), 4);
        assert_eq!(
            [
                WEIDA_AMQP_BODY_EMPTY,
                WEIDA_AMQP_BODY_DATA,
                WEIDA_AMQP_BODY_SEQUENCE,
                WEIDA_AMQP_BODY_VALUE
            ],
            [0, 1, 2, 3]
        );
        let settlements = [
            Settlement::Nothing,
            Settlement::Settled(Outcome::Accepted),
            Settlement::Provisional(Outcome::Accepted),
            Settlement::Progress,
        ];
        assert_eq!(settlements.len(), 4);
    }

    #[test]
    fn the_bounds_are_the_rust_constants() {
        use weida_amqp_rs::{link, options, session, settlement};
        assert_eq!(
            WEIDA_AMQP_DEFAULT_MAX_FRAME_SIZE,
            options::DEFAULT_MAX_FRAME_SIZE
        );
        assert_eq!(
            WEIDA_AMQP_DEFAULT_IDLE_TIME_OUT_MS,
            i64::try_from(options::DEFAULT_IDLE_TIME_OUT.as_millis()).expect("small")
        );
        assert_eq!(WEIDA_AMQP_DEFAULT_CHANNEL_MAX, options::DEFAULT_CHANNEL_MAX);
        let ms = |d: std::time::Duration| u64::try_from(d.as_millis()).expect("small");
        assert_eq!(
            WEIDA_AMQP_DEFAULT_HANDSHAKE_TIMEOUT_MS,
            ms(options::DEFAULT_HANDSHAKE_TIMEOUT)
        );
        assert_eq!(
            WEIDA_AMQP_DEFAULT_CLOSE_BUDGET_MS,
            ms(options::DEFAULT_CLOSE_BUDGET)
        );
        assert_eq!(
            WEIDA_AMQP_DEFAULT_WRITE_TIMEOUT_MS,
            ms(options::DEFAULT_WRITE_TIMEOUT)
        );
        assert_eq!(
            WEIDA_AMQP_DEFAULT_MAX_RESOLVED_ADDRESSES,
            options::DEFAULT_MAX_RESOLVED_ADDRESSES as u64
        );
        assert_eq!(WEIDA_AMQP_MAX_TIMEOUT_MS, ms(options::MAX_TIMEOUT));
        assert_eq!(WEIDA_AMQP_PORT, options::PORT);
        assert_eq!(WEIDA_AMQP_SECURE_PORT, options::SECURE_PORT);
        assert_eq!(WEIDA_AMQP_DEFAULT_HANDLE_MAX, session::DEFAULT_HANDLE_MAX);
        assert_eq!(
            WEIDA_AMQP_DEFAULT_WINDOW,
            weida_amqp_rs::window::DEFAULT_WINDOW
        );
        assert_eq!(
            WEIDA_AMQP_DEFAULT_MAX_MESSAGE_SIZE,
            link::DEFAULT_MAX_MESSAGE_SIZE
        );
        assert_eq!(
            WEIDA_AMQP_MAX_QUEUED_REPORTS,
            link::MAX_QUEUED_REPORTS as u64
        );
        assert_eq!(
            WEIDA_AMQP_DEFAULT_MAX_UNSETTLED,
            settlement::DEFAULT_MAX_UNSETTLED as u64
        );
        assert_eq!(
            WEIDA_AMQP_OUTGOING_QUEUE,
            weida_amqp_rs::connection::OUTGOING_QUEUE as u64
        );
        assert_eq!(
            WEIDA_AMQP_MIN_KEEPALIVE_MS,
            ms(weida_amqp_rs::connection::MIN_KEEPALIVE)
        );
        assert_eq!(
            WEIDA_AMQP_SASL_MAX_ROUNDS,
            weida_amqp_rs::sasl::MAX_ROUNDS as u64
        );
    }
}
