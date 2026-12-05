//! The constants of the library: the numbers of the Rust crate, the
//! enumerations as `int` values (docs/c/nats.md, "Constants"; R7).

use std::ffi::c_int;

use weida_nats_rs::NO_RESPONDERS;
use weida_nats_rs::options::{
    DEFAULT_HANDSHAKE_TIMEOUT, DEFAULT_MAX_CONNECT_URLS, DEFAULT_MAX_HEADER_ENTRIES,
    DEFAULT_MAX_INBOUND_CONTROL_LINE, DEFAULT_MAX_INBOUND_PAYLOAD, DEFAULT_MAX_INFO_LINE,
    DEFAULT_MAX_PENDING_REQUESTS, DEFAULT_MAX_PINGS_OUT, DEFAULT_MAX_QUEUED_BYTES,
    DEFAULT_MAX_RESOLVED_ADDRESSES, DEFAULT_MAX_SUBSCRIPTIONS, DEFAULT_OUTGOING_QUEUE,
    DEFAULT_PING_INTERVAL, DEFAULT_REFUSAL_QUEUE, DEFAULT_SUBSCRIPTION_QUEUE,
    DEFAULT_WRITE_TIMEOUT, MAX_REFUSAL_QUEUE, PORT,
};

/// `options::PORT`: the IANA port of the NATS client protocol. TLS upgrades
/// the connection in place on the same port.
pub const WEIDA_NATS_PORT: u16 = 4222;
/// `NO_RESPONDERS`: the `NATS/1.0` status of the fast no-responder answer.
pub const WEIDA_NATS_NO_RESPONDERS_STATUS: u16 = 503;
/// `options::DEFAULT_PING_INTERVAL`, in milliseconds.
pub const WEIDA_NATS_DEFAULT_PING_INTERVAL_MS: u64 = 120_000;
/// `options::DEFAULT_MAX_PINGS_OUT`.
pub const WEIDA_NATS_DEFAULT_MAX_PINGS_OUT: u32 = 2;
/// `options::DEFAULT_MAX_SUBSCRIPTIONS`.
pub const WEIDA_NATS_DEFAULT_MAX_SUBSCRIPTIONS: u64 = 4096;
/// `options::DEFAULT_MAX_PENDING_REQUESTS`.
pub const WEIDA_NATS_DEFAULT_MAX_PENDING_REQUESTS: u64 = 1024;
/// `options::DEFAULT_SUBSCRIPTION_QUEUE`.
pub const WEIDA_NATS_DEFAULT_SUBSCRIPTION_QUEUE: u64 = 512;
/// `options::DEFAULT_MAX_QUEUED_BYTES`.
pub const WEIDA_NATS_DEFAULT_MAX_QUEUED_BYTES: u64 = 67_108_864;
/// `options::DEFAULT_OUTGOING_QUEUE`.
pub const WEIDA_NATS_DEFAULT_OUTGOING_QUEUE: u64 = 256;
/// `options::DEFAULT_REFUSAL_QUEUE`.
pub const WEIDA_NATS_DEFAULT_REFUSAL_QUEUE: u64 = 16;
/// `options::MAX_REFUSAL_QUEUE`: the most `refusal_queue` may be set to.
pub const WEIDA_NATS_MAX_REFUSAL_QUEUE: u64 = 65_536;
/// `options::DEFAULT_HANDSHAKE_TIMEOUT`, in milliseconds.
pub const WEIDA_NATS_DEFAULT_HANDSHAKE_TIMEOUT_MS: u64 = 15_000;
/// `options::DEFAULT_WRITE_TIMEOUT`, in milliseconds.
pub const WEIDA_NATS_DEFAULT_WRITE_TIMEOUT_MS: u64 = 10_000;
/// `options::DEFAULT_MAX_RESOLVED_ADDRESSES`.
pub const WEIDA_NATS_DEFAULT_MAX_RESOLVED_ADDRESSES: u64 = 8;
/// `options::DEFAULT_MAX_CONNECT_URLS`.
pub const WEIDA_NATS_DEFAULT_MAX_CONNECT_URLS: u32 = 256;
/// `options::DEFAULT_MAX_HEADER_ENTRIES`.
pub const WEIDA_NATS_DEFAULT_MAX_HEADER_ENTRIES: u32 = 128;
/// `options::DEFAULT_MAX_INBOUND_PAYLOAD`, in octets.
pub const WEIDA_NATS_DEFAULT_MAX_INBOUND_PAYLOAD: u64 = 8_388_608;
/// `options::DEFAULT_MAX_INFO_LINE`, in octets.
pub const WEIDA_NATS_DEFAULT_MAX_INFO_LINE: u64 = 65_536;
/// `options::DEFAULT_MAX_INBOUND_CONTROL_LINE`, in octets.
pub const WEIDA_NATS_DEFAULT_MAX_INBOUND_CONTROL_LINE: u64 = 4_160;
/// The codec's default `max_control_line`, the one `ConnectionOptions::new`
/// starts `max_control_line` at, in octets.
pub const WEIDA_NATS_DEFAULT_MAX_CONTROL_LINE: u64 = 4_096;

const _: () = {
    assert!(WEIDA_NATS_PORT == PORT);
    assert!(WEIDA_NATS_NO_RESPONDERS_STATUS == NO_RESPONDERS);
    assert!(WEIDA_NATS_DEFAULT_PING_INTERVAL_MS as u128 == DEFAULT_PING_INTERVAL.as_millis());
    assert!(WEIDA_NATS_DEFAULT_MAX_PINGS_OUT == DEFAULT_MAX_PINGS_OUT);
    assert!(WEIDA_NATS_DEFAULT_MAX_SUBSCRIPTIONS == DEFAULT_MAX_SUBSCRIPTIONS as u64);
    assert!(WEIDA_NATS_DEFAULT_MAX_PENDING_REQUESTS == DEFAULT_MAX_PENDING_REQUESTS as u64);
    assert!(WEIDA_NATS_DEFAULT_SUBSCRIPTION_QUEUE == DEFAULT_SUBSCRIPTION_QUEUE as u64);
    assert!(WEIDA_NATS_DEFAULT_MAX_QUEUED_BYTES == DEFAULT_MAX_QUEUED_BYTES as u64);
    assert!(WEIDA_NATS_DEFAULT_OUTGOING_QUEUE == DEFAULT_OUTGOING_QUEUE as u64);
    assert!(WEIDA_NATS_DEFAULT_REFUSAL_QUEUE == DEFAULT_REFUSAL_QUEUE as u64);
    assert!(WEIDA_NATS_MAX_REFUSAL_QUEUE == MAX_REFUSAL_QUEUE as u64);
    assert!(
        WEIDA_NATS_DEFAULT_HANDSHAKE_TIMEOUT_MS as u128 == DEFAULT_HANDSHAKE_TIMEOUT.as_millis()
    );
    assert!(WEIDA_NATS_DEFAULT_WRITE_TIMEOUT_MS as u128 == DEFAULT_WRITE_TIMEOUT.as_millis());
    assert!(WEIDA_NATS_DEFAULT_MAX_RESOLVED_ADDRESSES == DEFAULT_MAX_RESOLVED_ADDRESSES as u64);
    assert!(WEIDA_NATS_DEFAULT_MAX_CONNECT_URLS == DEFAULT_MAX_CONNECT_URLS);
    assert!(WEIDA_NATS_DEFAULT_MAX_HEADER_ENTRIES == DEFAULT_MAX_HEADER_ENTRIES);
    assert!(WEIDA_NATS_DEFAULT_MAX_INBOUND_PAYLOAD == DEFAULT_MAX_INBOUND_PAYLOAD);
    assert!(WEIDA_NATS_DEFAULT_MAX_INFO_LINE == DEFAULT_MAX_INFO_LINE as u64);
    assert!(WEIDA_NATS_DEFAULT_MAX_INBOUND_CONTROL_LINE == DEFAULT_MAX_INBOUND_CONTROL_LINE as u64);
    assert!(
        WEIDA_NATS_DEFAULT_MAX_CONTROL_LINE
            == weida_nats_codec::limits::DEFAULT_MAX_CONTROL_LINE as u64
    );
};

/// `State::Connected`: the handshake finished and the connection is usable.
pub const WEIDA_NATS_STATE_CONNECTED: c_int = 0;
/// `State::Closed`: the transport was closed on purpose.
pub const WEIDA_NATS_STATE_CLOSED: c_int = 1;
/// `State::Failed`: the connection failed; the text is
/// `weida_nats_state_message`.
pub const WEIDA_NATS_STATE_FAILED: c_int = 2;

/// `RefusalKind::PermissionViolation`: the user may not publish to or
/// subscribe to a subject.
pub const WEIDA_NATS_REFUSAL_PERMISSION_VIOLATION: c_int = 0;
/// `RefusalKind::InvalidSubject`: the server found a subject malformed.
pub const WEIDA_NATS_REFUSAL_INVALID_SUBJECT: c_int = 1;
/// `RefusalKind::SubscriptionLimit`: the server's subscription limit.
pub const WEIDA_NATS_REFUSAL_SUBSCRIPTION_LIMIT: c_int = 2;
/// A refusal kind this library version does not know (`RefusalKind` is
/// non-exhaustive).
pub const WEIDA_NATS_REFUSAL_UNKNOWN: c_int = -1;

/// `Credentials::None`: no credentials.
pub const WEIDA_NATS_CREDENTIALS_NONE: c_int = 0;
/// `Credentials::Token`: `CONNECT.auth_token`.
pub const WEIDA_NATS_CREDENTIALS_TOKEN: c_int = 1;
/// `Credentials::UserPassword`: `CONNECT.user` and `CONNECT.pass`.
pub const WEIDA_NATS_CREDENTIALS_USER_PASSWORD: c_int = 2;
/// `Credentials::Jwt`: `CONNECT.jwt`, with or without a signature over the
/// nonce.
pub const WEIDA_NATS_CREDENTIALS_JWT: c_int = 3;
/// `Credentials::Nkey`: `CONNECT.nkey` and the signature over the nonce.
pub const WEIDA_NATS_CREDENTIALS_NKEY: c_int = 4;

#[cfg(test)]
mod tests {
    use super::*;
    use weida_nats_rs::options::ConnectionOptions;

    #[test]
    fn the_default_numbers_are_the_ones_the_options_start_at() {
        let o = ConnectionOptions::new();
        assert_eq!(
            o.max_control_line as u64,
            WEIDA_NATS_DEFAULT_MAX_CONTROL_LINE
        );
        assert_eq!(
            o.max_inbound_control_line as u64,
            WEIDA_NATS_DEFAULT_MAX_INBOUND_CONTROL_LINE
        );
        assert_eq!(
            o.subscription_queue as u64,
            WEIDA_NATS_DEFAULT_SUBSCRIPTION_QUEUE
        );
        assert_eq!(o.max_connect_urls, WEIDA_NATS_DEFAULT_MAX_CONNECT_URLS);
    }

    /// The families: a new variant of the Rust enumerations is a new
    /// constant here, and these lists fail until it is.
    #[test]
    fn the_enumerations_are_dense_from_zero() {
        assert_eq!(
            [
                WEIDA_NATS_STATE_CONNECTED,
                WEIDA_NATS_STATE_CLOSED,
                WEIDA_NATS_STATE_FAILED
            ],
            [0, 1, 2]
        );
        assert_eq!(
            [
                WEIDA_NATS_REFUSAL_PERMISSION_VIOLATION,
                WEIDA_NATS_REFUSAL_INVALID_SUBJECT,
                WEIDA_NATS_REFUSAL_SUBSCRIPTION_LIMIT
            ],
            [0, 1, 2]
        );
        assert_eq!(
            [
                WEIDA_NATS_CREDENTIALS_NONE,
                WEIDA_NATS_CREDENTIALS_TOKEN,
                WEIDA_NATS_CREDENTIALS_USER_PASSWORD,
                WEIDA_NATS_CREDENTIALS_JWT,
                WEIDA_NATS_CREDENTIALS_NKEY
            ],
            [0, 1, 2, 3, 4]
        );
    }
}
