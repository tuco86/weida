//! The constants of the Rust library's enumerations and defaults, as C
//! constants (R7, docs/c/zmq.md, "Constants"). Enumerations take their wire
//! value where they have one (libzmq's own socket type numbers, ZAP's status
//! codes), otherwise their declaration order from 0; a default is the Rust
//! constant's value, in milliseconds where it is a duration.

use std::ffi::c_int;

/// `Sent::Queued`: the message is in a peer's queue.
pub const WEIDA_ZMQ_SENT_QUEUED: c_int = 0;
/// `Sent::Dropped`: the queue was full and this socket type drops rather
/// than blocks; the message is gone.
pub const WEIDA_ZMQ_SENT_DROPPED: c_int = 1;

/// `SocketType::Pair`, under libzmq's own number (`ZMQ_PAIR`).
pub const WEIDA_ZMQ_SOCKET_TYPE_PAIR: c_int = 0;
/// `SocketType::Pub` (`ZMQ_PUB`).
pub const WEIDA_ZMQ_SOCKET_TYPE_PUB: c_int = 1;
/// `SocketType::Sub` (`ZMQ_SUB`).
pub const WEIDA_ZMQ_SOCKET_TYPE_SUB: c_int = 2;
/// `SocketType::Req` (`ZMQ_REQ`).
pub const WEIDA_ZMQ_SOCKET_TYPE_REQ: c_int = 3;
/// `SocketType::Rep` (`ZMQ_REP`).
pub const WEIDA_ZMQ_SOCKET_TYPE_REP: c_int = 4;
/// `SocketType::Dealer` (`ZMQ_DEALER`).
pub const WEIDA_ZMQ_SOCKET_TYPE_DEALER: c_int = 5;
/// `SocketType::Router` (`ZMQ_ROUTER`).
pub const WEIDA_ZMQ_SOCKET_TYPE_ROUTER: c_int = 6;
/// `SocketType::Pull` (`ZMQ_PULL`).
pub const WEIDA_ZMQ_SOCKET_TYPE_PULL: c_int = 7;
/// `SocketType::Push` (`ZMQ_PUSH`).
pub const WEIDA_ZMQ_SOCKET_TYPE_PUSH: c_int = 8;
/// `SocketType::XPub` (`ZMQ_XPUB`).
pub const WEIDA_ZMQ_SOCKET_TYPE_XPUB: c_int = 9;
/// `SocketType::XSub` (`ZMQ_XSUB`).
pub const WEIDA_ZMQ_SOCKET_TYPE_XSUB: c_int = 10;

/// `SubscriptionForm::Commands`: the ZMTP 3.x `SUBSCRIBE` and `CANCEL`
/// commands. The default.
pub const WEIDA_ZMQ_SUBSCRIPTION_FORM_COMMANDS: c_int = 0;
/// `SubscriptionForm::LegacyMessage`: ZMTP 2.0's one-frame message, which a
/// 3.0 peer reads.
pub const WEIDA_ZMQ_SUBSCRIPTION_FORM_LEGACY_MESSAGE: c_int = 1;

/// `ZapStatus::Allowed`: `200`, the peer is authorized.
pub const WEIDA_ZMQ_ZAP_STATUS_ALLOWED: c_int = 200;
/// `ZapStatus::TemporaryError`: `300`, the handler could not decide now.
pub const WEIDA_ZMQ_ZAP_STATUS_TEMPORARY_ERROR: c_int = 300;
/// `ZapStatus::AuthenticationFailure`: `400`, the credentials were rejected.
pub const WEIDA_ZMQ_ZAP_STATUS_AUTHENTICATION_FAILURE: c_int = 400;
/// `ZapStatus::InternalError`: `500`, the handler broke.
pub const WEIDA_ZMQ_ZAP_STATUS_INTERNAL_ERROR: c_int = 500;

/// `Scope::Socket`: an option `zmq_setsockopt` takes.
pub const WEIDA_ZMQ_SCOPE_SOCKET: c_int = 0;
/// `Scope::Context`: an option `zmq_ctx_set` takes.
pub const WEIDA_ZMQ_SCOPE_CONTEXT: c_int = 1;

/// `Refusal::NoTransport`: the transport the option configures is absent.
pub const WEIDA_ZMQ_REFUSAL_NO_TRANSPORT: c_int = 0;
/// `Refusal::DraftOnly`: a libzmq DRAFT option.
pub const WEIDA_ZMQ_REFUSAL_DRAFT_ONLY: c_int = 1;
/// `Refusal::ZapInstead`: deprecated by libzmq in favour of ZAP.
pub const WEIDA_ZMQ_REFUSAL_ZAP_INSTEAD: c_int = 2;
/// `Refusal::RuntimeInstead`: replaced by a `weida-runtime` construct.
pub const WEIDA_ZMQ_REFUSAL_RUNTIME_INSTEAD: c_int = 3;
/// `Refusal::Absent`: absent, with what is missing named.
pub const WEIDA_ZMQ_REFUSAL_ABSENT: c_int = 4;

/// `EVENT_CONNECTED`: an outbound connection was established.
pub const WEIDA_ZMQ_EVENT_CONNECTED: u16 = 0x0001;
/// `EVENT_CONNECT_DELAYED`: a connect could not complete at once.
pub const WEIDA_ZMQ_EVENT_CONNECT_DELAYED: u16 = 0x0002;
/// `EVENT_CONNECT_RETRIED`: a connect attempt failed; the value is the next
/// interval in milliseconds.
pub const WEIDA_ZMQ_EVENT_CONNECT_RETRIED: u16 = 0x0004;
/// `EVENT_LISTENING`: an endpoint was bound.
pub const WEIDA_ZMQ_EVENT_LISTENING: u16 = 0x0008;
/// `EVENT_BIND_FAILED`: a bind was refused.
pub const WEIDA_ZMQ_EVENT_BIND_FAILED: u16 = 0x0010;
/// `EVENT_ACCEPTED`: an inbound connection was accepted.
pub const WEIDA_ZMQ_EVENT_ACCEPTED: u16 = 0x0020;
/// `EVENT_ACCEPT_FAILED`: an accept was refused.
pub const WEIDA_ZMQ_EVENT_ACCEPT_FAILED: u16 = 0x0040;
/// `EVENT_CLOSED`: a connection was closed by this side.
pub const WEIDA_ZMQ_EVENT_CLOSED: u16 = 0x0080;
/// `EVENT_CLOSE_FAILED`: libzmq's event for a failed close; this library
/// never publishes it.
pub const WEIDA_ZMQ_EVENT_CLOSE_FAILED: u16 = 0x0100;
/// `EVENT_DISCONNECTED`: an established connection ended.
pub const WEIDA_ZMQ_EVENT_DISCONNECTED: u16 = 0x0200;
/// `EVENT_MONITOR_STOPPED`: no further events will arrive.
pub const WEIDA_ZMQ_EVENT_MONITOR_STOPPED: u16 = 0x0400;
/// `EVENT_HANDSHAKE_FAILED_NO_DETAIL`: the handshake failed for a reason that
/// is neither the protocol nor authentication.
pub const WEIDA_ZMQ_EVENT_HANDSHAKE_FAILED_NO_DETAIL: u16 = 0x0800;
/// `EVENT_HANDSHAKE_SUCCEEDED`: messages may flow.
pub const WEIDA_ZMQ_EVENT_HANDSHAKE_SUCCEEDED: u16 = 0x1000;
/// `EVENT_HANDSHAKE_FAILED_PROTOCOL`: the peer violated ZMTP.
pub const WEIDA_ZMQ_EVENT_HANDSHAKE_FAILED_PROTOCOL: u16 = 0x2000;
/// `EVENT_HANDSHAKE_FAILED_AUTH`: a ZAP handler or a mechanism refused the
/// connection.
pub const WEIDA_ZMQ_EVENT_HANDSHAKE_FAILED_AUTH: u16 = 0x4000;
/// `MonitorEvents::ALL`: `ZMQ_EVENT_ALL`.
pub const WEIDA_ZMQ_EVENTS_ALL: u16 = 0xFFFF;
/// `MONITOR_CAPACITY`: events a monitor holds before it drops the oldest.
pub const WEIDA_ZMQ_MONITOR_CAPACITY: u64 = 1024;

/// `DEFAULT_MAX_SOCKETS`: `ZMQ_MAX_SOCKETS`'s default.
pub const WEIDA_ZMQ_DEFAULT_MAX_SOCKETS: u64 = 1023;
/// `DEFAULT_CLOSE_BUDGET`, in milliseconds: how long a context's shutdown
/// waits for its sockets, by default. Finite, unlike libzmq's `ZMQ_LINGER`.
pub const WEIDA_ZMQ_DEFAULT_CLOSE_BUDGET_MS: u64 = 1000;
/// `DEFAULT_RECONNECT_IVL`, in milliseconds.
pub const WEIDA_ZMQ_DEFAULT_RECONNECT_IVL_MS: u64 = 100;
/// `DEFAULT_HANDSHAKE_IVL`, in milliseconds.
pub const WEIDA_ZMQ_DEFAULT_HANDSHAKE_IVL_MS: u64 = 30_000;
/// `DEFAULT_BACKLOG`: pending connections the OS may hold on a bound
/// endpoint.
pub const WEIDA_ZMQ_DEFAULT_BACKLOG: u32 = 100;
/// `DEFAULT_MAX_RESOLVED_ADDRESSES`: addresses one hostname may resolve to
/// before the rest are ignored.
pub const WEIDA_ZMQ_DEFAULT_MAX_RESOLVED_ADDRESSES: u64 = 8;
/// `DEFAULT_MAX_PEERS`: peers one socket admits from accepted connections.
pub const WEIDA_ZMQ_DEFAULT_MAX_PEERS: u64 = 1024;
/// `MAX_HEARTBEAT_TTL`, in milliseconds: the largest `ZMQ_HEARTBEAT_TTL` the
/// wire can carry.
pub const WEIDA_ZMQ_MAX_HEARTBEAT_TTL_MS: u64 = 6_553_500;
/// `MAX_TCP_KEEPALIVE_SECS`: the largest `ZMQ_TCP_KEEPALIVE_IDLE` and
/// `_INTVL`, in seconds.
pub const WEIDA_ZMQ_MAX_TCP_KEEPALIVE_SECS: u64 = 32_767;
/// `MAX_TCP_KEEPALIVE_CNT`: the largest `ZMQ_TCP_KEEPALIVE_CNT`.
pub const WEIDA_ZMQ_MAX_TCP_KEEPALIVE_CNT: u32 = 127;
/// `MAX_ZAP_DOMAIN_BYTES`: the longest `ZMQ_ZAP_DOMAIN`.
pub const WEIDA_ZMQ_MAX_ZAP_DOMAIN_BYTES: u64 = 256;
/// `MAX_ROUTING_ID_BYTES`: the longest routing id.
pub const WEIDA_ZMQ_MAX_ROUTING_ID_BYTES: u64 = 255;
/// `MAX_INPROC_NAME_BYTES`: the longest `inproc://` name.
pub const WEIDA_ZMQ_MAX_INPROC_NAME_BYTES: u64 = 256;
/// `MAX_IPC_ENDPOINT_BYTES`: libzmq's published `ipc://` length budget.
pub const WEIDA_ZMQ_MAX_IPC_ENDPOINT_BYTES: u64 = 113;
/// `DEFAULT_MAX_MESSAGE_SIZE`: `ZMQ_MAXMSGSIZE`'s default, in bytes. Finite,
/// unlike libzmq's.
pub const WEIDA_ZMQ_DEFAULT_MAX_MESSAGE_SIZE: u64 = 1024 * 1024;
/// `DEFAULT_MAX_MESSAGE_FRAMES`: frames one inbound message may have.
pub const WEIDA_ZMQ_DEFAULT_MAX_MESSAGE_FRAMES: u64 = 1024;
/// `DEFAULT_SNDHWM`: `ZMQ_SNDHWM`'s default, in messages.
pub const WEIDA_ZMQ_DEFAULT_SNDHWM: u64 = 1000;
/// `DEFAULT_RCVHWM`: `ZMQ_RCVHWM`'s default, in messages.
pub const WEIDA_ZMQ_DEFAULT_RCVHWM: u64 = 1000;
/// `DEFAULT_QUEUE_BYTES`: the byte ceiling of one direction of a peer's
/// queue, by default.
pub const WEIDA_ZMQ_DEFAULT_QUEUE_BYTES: u64 = 8 * 1024 * 1024;
/// `DEFAULT_MAX_SUBSCRIPTIONS`: distinct prefixes one peer may hold.
pub const WEIDA_ZMQ_DEFAULT_MAX_SUBSCRIPTIONS: u64 = 1024;
/// `DEFAULT_MAX_SUBSCRIPTION_BYTES`: the longest subscription prefix.
pub const WEIDA_ZMQ_DEFAULT_MAX_SUBSCRIPTION_BYTES: u64 = 256;
/// `UPSTREAM_SHARE_DIVISOR`: the fraction of a table one subscriber may have
/// forwarded upstream.
pub const WEIDA_ZMQ_UPSTREAM_SHARE_DIVISOR: u64 = 8;
/// `UPSTREAM_SHARE_FLOOR`: the least share one subscriber is given.
pub const WEIDA_ZMQ_UPSTREAM_SHARE_FLOOR: u64 = 8;
/// `COOKIE_LIFETIME`, in milliseconds: how long a CURVE cookie lives.
pub const WEIDA_ZMQ_COOKIE_LIFETIME_MS: u64 = 60_000;
/// `KEY_LEN`: the octets of a CURVE key.
pub const WEIDA_ZMQ_CURVE_KEY_LEN: u64 = 32;
/// `KEY_TEXT_LEN`: the characters of a CURVE key in Z85.
pub const WEIDA_ZMQ_CURVE_KEY_TEXT_LEN: u64 = 40;
/// `SUBSCRIBE_PREFIX`: the first octet of a subscription in the message
/// form.
pub const WEIDA_ZMQ_SUBSCRIBE_PREFIX: u8 = 1;
/// `CANCEL_PREFIX`: the first octet of a cancellation in the message form.
pub const WEIDA_ZMQ_CANCEL_PREFIX: u8 = 0;

#[cfg(test)]
mod tests {
    use super::*;
    use weida_zmq_rs as rs;
    use weida_zmq_rs::monitor as m;

    #[test]
    fn the_constants_are_the_rust_librarys() {
        let ms = |d: std::time::Duration| u64::try_from(d.as_millis()).expect("fits");
        assert_eq!(
            WEIDA_ZMQ_DEFAULT_MAX_SOCKETS,
            rs::DEFAULT_MAX_SOCKETS as u64
        );
        assert_eq!(
            WEIDA_ZMQ_DEFAULT_CLOSE_BUDGET_MS,
            ms(rs::DEFAULT_CLOSE_BUDGET)
        );
        assert_eq!(
            WEIDA_ZMQ_DEFAULT_RECONNECT_IVL_MS,
            ms(rs::DEFAULT_RECONNECT_IVL)
        );
        assert_eq!(
            WEIDA_ZMQ_DEFAULT_HANDSHAKE_IVL_MS,
            ms(rs::DEFAULT_HANDSHAKE_IVL)
        );
        assert_eq!(WEIDA_ZMQ_DEFAULT_BACKLOG, rs::DEFAULT_BACKLOG);
        assert_eq!(
            WEIDA_ZMQ_DEFAULT_MAX_RESOLVED_ADDRESSES,
            rs::DEFAULT_MAX_RESOLVED_ADDRESSES as u64
        );
        assert_eq!(
            WEIDA_ZMQ_DEFAULT_MAX_PEERS,
            rs::options::DEFAULT_MAX_PEERS as u64
        );
        assert_eq!(
            WEIDA_ZMQ_MAX_HEARTBEAT_TTL_MS,
            ms(rs::options::MAX_HEARTBEAT_TTL)
        );
        assert_eq!(WEIDA_ZMQ_MAX_TCP_KEEPALIVE_SECS, rs::MAX_TCP_KEEPALIVE_SECS);
        assert_eq!(WEIDA_ZMQ_MAX_TCP_KEEPALIVE_CNT, rs::MAX_TCP_KEEPALIVE_CNT);
        assert_eq!(
            WEIDA_ZMQ_MAX_ZAP_DOMAIN_BYTES,
            rs::MAX_ZAP_DOMAIN_BYTES as u64
        );
        assert_eq!(
            WEIDA_ZMQ_MAX_ROUTING_ID_BYTES,
            rs::MAX_ROUTING_ID_BYTES as u64
        );
        assert_eq!(
            WEIDA_ZMQ_MAX_INPROC_NAME_BYTES,
            rs::MAX_INPROC_NAME_BYTES as u64
        );
        assert_eq!(
            WEIDA_ZMQ_MAX_IPC_ENDPOINT_BYTES,
            rs::MAX_IPC_ENDPOINT_BYTES as u64
        );
        assert_eq!(
            WEIDA_ZMQ_DEFAULT_MAX_MESSAGE_SIZE,
            rs::DEFAULT_MAX_MESSAGE_SIZE
        );
        assert_eq!(
            WEIDA_ZMQ_DEFAULT_MAX_MESSAGE_FRAMES,
            rs::DEFAULT_MAX_MESSAGE_FRAMES as u64
        );
        assert_eq!(WEIDA_ZMQ_DEFAULT_SNDHWM, rs::DEFAULT_SNDHWM as u64);
        assert_eq!(WEIDA_ZMQ_DEFAULT_RCVHWM, rs::DEFAULT_RCVHWM as u64);
        assert_eq!(WEIDA_ZMQ_DEFAULT_QUEUE_BYTES, rs::DEFAULT_QUEUE_BYTES);
        assert_eq!(
            WEIDA_ZMQ_DEFAULT_MAX_SUBSCRIPTIONS,
            rs::DEFAULT_MAX_SUBSCRIPTIONS as u64
        );
        assert_eq!(
            WEIDA_ZMQ_DEFAULT_MAX_SUBSCRIPTION_BYTES,
            rs::DEFAULT_MAX_SUBSCRIPTION_BYTES as u64
        );
        assert_eq!(
            WEIDA_ZMQ_UPSTREAM_SHARE_DIVISOR,
            rs::UPSTREAM_SHARE_DIVISOR as u64
        );
        assert_eq!(
            WEIDA_ZMQ_UPSTREAM_SHARE_FLOOR,
            rs::UPSTREAM_SHARE_FLOOR as u64
        );
        assert_eq!(WEIDA_ZMQ_COOKIE_LIFETIME_MS, ms(rs::COOKIE_LIFETIME));
        assert_eq!(WEIDA_ZMQ_CURVE_KEY_LEN, rs::curve::KEY_LEN as u64);
        assert_eq!(WEIDA_ZMQ_CURVE_KEY_TEXT_LEN, rs::curve::KEY_TEXT_LEN as u64);
        assert_eq!(
            WEIDA_ZMQ_SUBSCRIBE_PREFIX,
            rs::subscriptions::SUBSCRIBE_PREFIX
        );
        assert_eq!(WEIDA_ZMQ_CANCEL_PREFIX, rs::subscriptions::CANCEL_PREFIX);
        assert_eq!(WEIDA_ZMQ_MONITOR_CAPACITY, m::MONITOR_CAPACITY as u64);
    }

    #[test]
    fn the_event_ids_are_the_monitors_and_all_is_the_mask() {
        assert_eq!(WEIDA_ZMQ_EVENT_CONNECTED, m::EVENT_CONNECTED);
        assert_eq!(WEIDA_ZMQ_EVENT_CONNECT_DELAYED, m::EVENT_CONNECT_DELAYED);
        assert_eq!(WEIDA_ZMQ_EVENT_CONNECT_RETRIED, m::EVENT_CONNECT_RETRIED);
        assert_eq!(WEIDA_ZMQ_EVENT_LISTENING, m::EVENT_LISTENING);
        assert_eq!(WEIDA_ZMQ_EVENT_BIND_FAILED, m::EVENT_BIND_FAILED);
        assert_eq!(WEIDA_ZMQ_EVENT_ACCEPTED, m::EVENT_ACCEPTED);
        assert_eq!(WEIDA_ZMQ_EVENT_ACCEPT_FAILED, m::EVENT_ACCEPT_FAILED);
        assert_eq!(WEIDA_ZMQ_EVENT_CLOSED, m::EVENT_CLOSED);
        assert_eq!(WEIDA_ZMQ_EVENT_CLOSE_FAILED, m::EVENT_CLOSE_FAILED);
        assert_eq!(WEIDA_ZMQ_EVENT_DISCONNECTED, m::EVENT_DISCONNECTED);
        assert_eq!(WEIDA_ZMQ_EVENT_MONITOR_STOPPED, m::EVENT_MONITOR_STOPPED);
        assert_eq!(
            WEIDA_ZMQ_EVENT_HANDSHAKE_FAILED_NO_DETAIL,
            m::EVENT_HANDSHAKE_FAILED_NO_DETAIL
        );
        assert_eq!(
            WEIDA_ZMQ_EVENT_HANDSHAKE_SUCCEEDED,
            m::EVENT_HANDSHAKE_SUCCEEDED
        );
        assert_eq!(
            WEIDA_ZMQ_EVENT_HANDSHAKE_FAILED_PROTOCOL,
            m::EVENT_HANDSHAKE_FAILED_PROTOCOL
        );
        assert_eq!(
            WEIDA_ZMQ_EVENT_HANDSHAKE_FAILED_AUTH,
            m::EVENT_HANDSHAKE_FAILED_AUTH
        );
        assert_eq!(WEIDA_ZMQ_EVENTS_ALL, m::MonitorEvents::ALL.0);
    }

    #[test]
    fn the_enumerations_follow_their_variants() {
        assert_eq!(WEIDA_ZMQ_SENT_QUEUED, 0);
        assert_eq!(WEIDA_ZMQ_SENT_DROPPED, 1);
        // libzmq's own numbers, in the order of its header.
        let types = [
            (WEIDA_ZMQ_SOCKET_TYPE_PAIR, 0),
            (WEIDA_ZMQ_SOCKET_TYPE_PUB, 1),
            (WEIDA_ZMQ_SOCKET_TYPE_SUB, 2),
            (WEIDA_ZMQ_SOCKET_TYPE_REQ, 3),
            (WEIDA_ZMQ_SOCKET_TYPE_REP, 4),
            (WEIDA_ZMQ_SOCKET_TYPE_DEALER, 5),
            (WEIDA_ZMQ_SOCKET_TYPE_ROUTER, 6),
            (WEIDA_ZMQ_SOCKET_TYPE_PULL, 7),
            (WEIDA_ZMQ_SOCKET_TYPE_PUSH, 8),
            (WEIDA_ZMQ_SOCKET_TYPE_XPUB, 9),
            (WEIDA_ZMQ_SOCKET_TYPE_XSUB, 10),
        ];
        for (ours, theirs) in types {
            assert_eq!(ours, theirs);
        }
        use rs::ZapStatus;
        for (constant, status) in [
            (WEIDA_ZMQ_ZAP_STATUS_ALLOWED, ZapStatus::Allowed),
            (
                WEIDA_ZMQ_ZAP_STATUS_TEMPORARY_ERROR,
                ZapStatus::TemporaryError,
            ),
            (
                WEIDA_ZMQ_ZAP_STATUS_AUTHENTICATION_FAILURE,
                ZapStatus::AuthenticationFailure,
            ),
            (
                WEIDA_ZMQ_ZAP_STATUS_INTERNAL_ERROR,
                ZapStatus::InternalError,
            ),
        ] {
            assert_eq!(status.code(), constant.to_string(), "the wire value");
        }
    }
}
