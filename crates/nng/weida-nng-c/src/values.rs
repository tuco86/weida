//! The enumerations and numbers of the Rust crate, as constants
//! (docs/c/nng.md, "Constants"; R7).
//!
//! An enumeration is an `int` taking a `WEIDA_NNG_<TYPE>_<VARIANT>`
//! constant: the wire value where the Rust type has one (a protocol's type
//! field), NNG's own constant where NNG numbers it (`NNG_PIPE_EV_*`,
//! `NNG_TLS_AUTH_MODE_*`), otherwise the declaration order from 0.

use std::ffi::c_int;

use weida_c_core::value::wire;
use weida_nng_rs::{AuthMode, Disposition, FullAction, PipeEvent, Refusal, Role, Scope, TcpHost};
use weida_sp::EndpointType;

/// `EndpointType::PairV0`, `0x10`: one peer, no protocol header.
pub const WEIDA_NNG_PROTOCOL_PAIR0: c_int = 0x10;
/// `EndpointType::PairV1`, `0x11`: one peer, a hop count in front of every
/// body.
pub const WEIDA_NNG_PROTOCOL_PAIR1: c_int = 0x11;
/// `EndpointType::Pub`, `0x20`: send only, to every subscriber.
pub const WEIDA_NNG_PROTOCOL_PUB: c_int = 0x20;
/// `EndpointType::Sub`, `0x21`: receive only, filtered by prefix.
pub const WEIDA_NNG_PROTOCOL_SUB: c_int = 0x21;
/// `EndpointType::Req`, `0x30`.
pub const WEIDA_NNG_PROTOCOL_REQ: c_int = 0x30;
/// `EndpointType::Rep`, `0x31`.
pub const WEIDA_NNG_PROTOCOL_REP: c_int = 0x31;
/// `EndpointType::Push`, `0x50`.
pub const WEIDA_NNG_PROTOCOL_PUSH: c_int = 0x50;
/// `EndpointType::Pull`, `0x51`.
pub const WEIDA_NNG_PROTOCOL_PULL: c_int = 0x51;
/// `EndpointType::Surveyor`, `0x62`.
pub const WEIDA_NNG_PROTOCOL_SURVEYOR: c_int = 0x62;
/// `EndpointType::Respondent`, `0x63`.
pub const WEIDA_NNG_PROTOCOL_RESPONDENT: c_int = 0x63;
/// `EndpointType::Bus`, `0x70`.
pub const WEIDA_NNG_PROTOCOL_BUS: c_int = 0x70;

/// `AuthMode::None`, `NNG_TLS_AUTH_MODE_NONE`: the peer's certificate is not
/// validated; the connection is encrypted and nothing is authenticated.
pub const WEIDA_NNG_TLS_AUTH_MODE_NONE: c_int = 0;
/// `AuthMode::Optional`, `NNG_TLS_AUTH_MODE_OPTIONAL`: a certificate is
/// validated if the peer offers one.
pub const WEIDA_NNG_TLS_AUTH_MODE_OPTIONAL: c_int = 1;
/// `AuthMode::Required`, `NNG_TLS_AUTH_MODE_REQUIRED`, the default: the peer
/// must present a certificate that validates against the configured CA.
pub const WEIDA_NNG_TLS_AUTH_MODE_REQUIRED: c_int = 2;

/// `Role::Dial`: this side dialled the peer.
pub const WEIDA_NNG_ROLE_DIAL: c_int = 0;
/// `Role::Listen`: this side accepted the peer.
pub const WEIDA_NNG_ROLE_LISTEN: c_int = 1;

/// `PipeEvent::AddPre`, `NNG_PIPE_EV_ADD_PRE`: the connection handshook and
/// the pipe is about to enter the socket. The one event whose answer
/// matters.
pub const WEIDA_NNG_PIPE_EV_ADD_PRE: c_int = 0;
/// `PipeEvent::AddPost`, `NNG_PIPE_EV_ADD_POST`: the pipe is in the socket.
pub const WEIDA_NNG_PIPE_EV_ADD_POST: c_int = 1;
/// `PipeEvent::RemPost`, `NNG_PIPE_EV_REM_POST`: the pipe is gone.
pub const WEIDA_NNG_PIPE_EV_REM_POST: c_int = 2;

/// `FullAction::Block`: wait for room.
pub const WEIDA_NNG_FULL_BLOCK: c_int = 0;
/// `FullAction::Drop`: discard the message being sent, keep what is queued.
pub const WEIDA_NNG_FULL_DROP: c_int = 1;
/// `FullAction::DropOldest`: discard the oldest queued message.
pub const WEIDA_NNG_FULL_DROP_OLDEST: c_int = 2;
/// `FullAction::RejectNewest`: refuse the new message.
pub const WEIDA_NNG_FULL_REJECT_NEWEST: c_int = 3;

/// `Endpoint::Tcp`: `tcp://host:port`.
pub const WEIDA_NNG_TRANSPORT_TCP: c_int = 0;
/// `Endpoint::TlsTcp`: `tls+tcp://host:port`.
pub const WEIDA_NNG_TRANSPORT_TLS_TCP: c_int = 1;
/// `Endpoint::Ipc`: `ipc://path`.
pub const WEIDA_NNG_TRANSPORT_IPC: c_int = 2;
/// `Endpoint::Inproc`: `inproc://name`.
pub const WEIDA_NNG_TRANSPORT_INPROC: c_int = 3;

/// `TcpHost::Any`: `*`, every interface.
pub const WEIDA_NNG_HOST_ANY: c_int = 0;
/// `TcpHost::Ip`: an IPv4 or IPv6 literal.
pub const WEIDA_NNG_HOST_IP: c_int = 1;
/// `TcpHost::Name`: a hostname, resolved where it is used.
pub const WEIDA_NNG_HOST_NAME: c_int = 2;

/// `Scope::Socket`: a socket option.
pub const WEIDA_NNG_SCOPE_SOCKET: c_int = 0;
/// `Scope::Dialer`: a dialer option.
pub const WEIDA_NNG_SCOPE_DIALER: c_int = 1;
/// `Scope::Listener`: a listener option.
pub const WEIDA_NNG_SCOPE_LISTENER: c_int = 2;
/// `Scope::Pipe`: a pipe option, read rather than set.
pub const WEIDA_NNG_SCOPE_PIPE: c_int = 3;
/// `Scope::Transport`: a transport option.
pub const WEIDA_NNG_SCOPE_TRANSPORT: c_int = 4;

/// `Refusal::NoSuchTransport`: the transport it belongs to is not
/// implemented.
pub const WEIDA_NNG_REFUSAL_NO_SUCH_TRANSPORT: c_int = 0;
/// `Refusal::NotThisProtocol`: the protocol does not support it.
pub const WEIDA_NNG_REFUSAL_NOT_THIS_PROTOCOL: c_int = 1;
/// `Refusal::ExperimentalUpstream`: experimental in NNG itself.
pub const WEIDA_NNG_REFUSAL_EXPERIMENTAL_UPSTREAM: c_int = 2;
/// `Refusal::ReplacedByRuntime`: replaced by a construct of the runtime.
pub const WEIDA_NNG_REFUSAL_REPLACED_BY_RUNTIME: c_int = 3;
/// `Refusal::Absent`: not implemented.
pub const WEIDA_NNG_REFUSAL_ABSENT: c_int = 4;

/// `NNG_MAXADDRLEN`: the longest endpoint URL in bytes.
pub const WEIDA_NNG_MAXADDRLEN: usize = 128;
/// `MAX_LEGACY_IPC_PATH_BYTES`: the legacy IPC path budget.
pub const WEIDA_NNG_MAX_LEGACY_IPC_PATH_BYTES: usize = 121;
/// `MAX_INPROC_NAME_BYTES`: the longest `inproc://` name.
pub const WEIDA_NNG_MAX_INPROC_NAME_BYTES: usize = 119;
/// `INPROC_BUFFER_BYTES`: the buffer of an `inproc://` connection.
pub const WEIDA_NNG_INPROC_BUFFER_BYTES: usize = 65_536;
/// `DEFAULT_RECV_MAX_SIZE`: the default `recv_max_size`, 1 MiB.
pub const WEIDA_NNG_DEFAULT_RECV_MAX_SIZE: u64 = 1_048_576;
/// `RECV_MAX_SIZE_UNLIMITED`: a `recv_max_size` of no limit.
pub const WEIDA_NNG_RECV_MAX_SIZE_UNLIMITED: u64 = 0;
/// `DEFAULT_RECONNECT_MIN`, in milliseconds.
pub const WEIDA_NNG_DEFAULT_RECONNECT_MIN_MS: u64 = 100;
/// `DEFAULT_RECONNECT_MAX`, in milliseconds: 0, no exponential backoff.
pub const WEIDA_NNG_DEFAULT_RECONNECT_MAX_MS: u64 = 0;
/// `DEFAULT_MAX_PIPES`: pipes one socket admits.
pub const WEIDA_NNG_DEFAULT_MAX_PIPES: usize = 1024;
/// `DEFAULT_HANDSHAKE_TIMEOUT`, in milliseconds.
pub const WEIDA_NNG_DEFAULT_HANDSHAKE_TIMEOUT_MS: u64 = 10_000;
/// `DEFAULT_MAX_ADDRESSES`: addresses one hostname may resolve to.
pub const WEIDA_NNG_DEFAULT_MAX_ADDRESSES: usize = 8;
/// `DEFAULT_MAX_PIPES_PER_PEER`: pipes one remote host may hold.
pub const WEIDA_NNG_DEFAULT_MAX_PIPES_PER_PEER: usize = 256;
/// `DEFAULT_MAX_TLS_HANDSHAKES`: handshakes one listener runs at once.
pub const WEIDA_NNG_DEFAULT_MAX_TLS_HANDSHAKES: usize = 64;
/// `DEFAULT_RESEND_TIME`, in milliseconds.
pub const WEIDA_NNG_DEFAULT_RESEND_TIME_MS: u64 = 60_000;
/// `DEFAULT_MAX_TTL`: the default hop ceiling.
pub const WEIDA_NNG_DEFAULT_MAX_TTL: usize = 8;
/// `SPEC_MAX_TTL`: the largest hop ceiling the manual documents.
pub const WEIDA_NNG_SPEC_MAX_TTL: usize = 255;
/// `NNG_MAX_TTL`: the largest hop ceiling NNG's own source accepts.
pub const WEIDA_NNG_NNG_MAX_TTL: usize = 15;
/// `DEFAULT_SURVEY_TIME`, in milliseconds.
pub const WEIDA_NNG_DEFAULT_SURVEY_TIME_MS: u64 = 1000;
/// `RESEND_GRANULARITY`, in milliseconds: how often a REQ context looks at
/// its resend triggers.
pub const WEIDA_NNG_RESEND_GRANULARITY_MS: u64 = 1000;
/// `MAX_QUEUE_DEPTH`: the largest `send_depth` or `recv_depth`.
pub const WEIDA_NNG_MAX_QUEUE_DEPTH: usize = 8192;
/// `DEFAULT_SEND_DEPTH`: a rendezvous.
pub const WEIDA_NNG_DEFAULT_SEND_DEPTH: usize = 0;
/// `DEFAULT_RECV_DEPTH`.
pub const WEIDA_NNG_DEFAULT_RECV_DEPTH: usize = 128;
/// `DEFAULT_BROADCAST_SEND_DEPTH`: the send depth of the protocols that
/// discard at a full queue.
pub const WEIDA_NNG_DEFAULT_BROADCAST_SEND_DEPTH: usize = 128;
/// `DEFAULT_QUEUE_BYTES`: the octet ceiling of one direction of one pipe.
pub const WEIDA_NNG_DEFAULT_QUEUE_BYTES: u64 = 8_388_608;
/// `DEFAULT_MAX_SOCKETS`: sockets one context holds.
pub const WEIDA_NNG_DEFAULT_MAX_SOCKETS: usize = 1023;
/// `DEFAULT_CLOSE_BUDGET`, in milliseconds.
pub const WEIDA_NNG_DEFAULT_CLOSE_BUDGET_MS: u64 = 1000;
/// `TCP_KEEPALIVE_IDLE`, in seconds.
pub const WEIDA_NNG_TCP_KEEPALIVE_IDLE_S: u64 = 60;
/// `TCP_KEEPALIVE_INTERVAL`, in seconds.
pub const WEIDA_NNG_TCP_KEEPALIVE_INTERVAL_S: u64 = 15;

const _: () = {
    use weida_nng_rs as rs;
    assert!(WEIDA_NNG_MAXADDRLEN == rs::NNG_MAXADDRLEN);
    assert!(WEIDA_NNG_MAX_LEGACY_IPC_PATH_BYTES == rs::MAX_LEGACY_IPC_PATH_BYTES);
    assert!(WEIDA_NNG_MAX_INPROC_NAME_BYTES == rs::MAX_INPROC_NAME_BYTES);
    assert!(WEIDA_NNG_INPROC_BUFFER_BYTES == rs::INPROC_BUFFER_BYTES);
    assert!(WEIDA_NNG_DEFAULT_RECV_MAX_SIZE == rs::DEFAULT_RECV_MAX_SIZE);
    assert!(WEIDA_NNG_RECV_MAX_SIZE_UNLIMITED == rs::RECV_MAX_SIZE_UNLIMITED);
    assert!(WEIDA_NNG_DEFAULT_RECONNECT_MIN_MS == rs::DEFAULT_RECONNECT_MIN.as_millis() as u64);
    assert!(WEIDA_NNG_DEFAULT_RECONNECT_MAX_MS == rs::DEFAULT_RECONNECT_MAX.as_millis() as u64);
    assert!(WEIDA_NNG_DEFAULT_MAX_PIPES == rs::DEFAULT_MAX_PIPES);
    assert!(
        WEIDA_NNG_DEFAULT_HANDSHAKE_TIMEOUT_MS == rs::DEFAULT_HANDSHAKE_TIMEOUT.as_millis() as u64
    );
    assert!(WEIDA_NNG_DEFAULT_MAX_ADDRESSES == rs::DEFAULT_MAX_ADDRESSES);
    assert!(WEIDA_NNG_DEFAULT_MAX_PIPES_PER_PEER == rs::DEFAULT_MAX_PIPES_PER_PEER);
    assert!(WEIDA_NNG_DEFAULT_MAX_TLS_HANDSHAKES == rs::DEFAULT_MAX_TLS_HANDSHAKES);
    assert!(WEIDA_NNG_DEFAULT_RESEND_TIME_MS == rs::DEFAULT_RESEND_TIME.as_millis() as u64);
    assert!(WEIDA_NNG_DEFAULT_MAX_TTL == rs::DEFAULT_MAX_TTL);
    assert!(WEIDA_NNG_SPEC_MAX_TTL == rs::SPEC_MAX_TTL);
    assert!(WEIDA_NNG_NNG_MAX_TTL == rs::NNG_MAX_TTL);
    assert!(WEIDA_NNG_DEFAULT_SURVEY_TIME_MS == rs::DEFAULT_SURVEY_TIME.as_millis() as u64);
    assert!(WEIDA_NNG_RESEND_GRANULARITY_MS == rs::reqrep::RESEND_GRANULARITY.as_millis() as u64);
    assert!(WEIDA_NNG_MAX_QUEUE_DEPTH == rs::MAX_QUEUE_DEPTH);
    assert!(WEIDA_NNG_DEFAULT_SEND_DEPTH == rs::DEFAULT_SEND_DEPTH);
    assert!(WEIDA_NNG_DEFAULT_RECV_DEPTH == rs::DEFAULT_RECV_DEPTH);
    assert!(WEIDA_NNG_DEFAULT_BROADCAST_SEND_DEPTH == rs::pipe::DEFAULT_BROADCAST_SEND_DEPTH);
    assert!(WEIDA_NNG_DEFAULT_QUEUE_BYTES == rs::DEFAULT_QUEUE_BYTES);
    assert!(WEIDA_NNG_DEFAULT_MAX_SOCKETS == rs::DEFAULT_MAX_SOCKETS);
    assert!(WEIDA_NNG_DEFAULT_CLOSE_BUDGET_MS == rs::DEFAULT_CLOSE_BUDGET.as_millis() as u64);
    assert!(WEIDA_NNG_TCP_KEEPALIVE_IDLE_S == rs::TCP_KEEPALIVE_IDLE.as_secs());
    assert!(WEIDA_NNG_TCP_KEEPALIVE_INTERVAL_S == rs::TCP_KEEPALIVE_INTERVAL.as_secs());
};

/// An `EndpointType` from its constant (R7).
pub(crate) fn protocol_from(v: c_int) -> Result<EndpointType, c_int> {
    wire(v, |id| {
        u16::try_from(id).ok().and_then(EndpointType::from_id)
    })
}

/// The constant of an `EndpointType`.
pub(crate) const fn protocol_to(endpoint: EndpointType) -> c_int {
    endpoint.id() as c_int
}

/// An `AuthMode` from its constant (R7).
pub(crate) fn auth_mode_from(v: c_int) -> Result<AuthMode, c_int> {
    wire(v, |v| match v {
        0 => Some(AuthMode::None),
        1 => Some(AuthMode::Optional),
        2 => Some(AuthMode::Required),
        _ => None,
    })
}

pub(crate) const fn auth_mode_to(mode: AuthMode) -> c_int {
    match mode {
        AuthMode::None => WEIDA_NNG_TLS_AUTH_MODE_NONE,
        AuthMode::Optional => WEIDA_NNG_TLS_AUTH_MODE_OPTIONAL,
        AuthMode::Required => WEIDA_NNG_TLS_AUTH_MODE_REQUIRED,
    }
}

pub(crate) const fn role_to(role: Role) -> c_int {
    match role {
        Role::Dial => WEIDA_NNG_ROLE_DIAL,
        Role::Listen => WEIDA_NNG_ROLE_LISTEN,
    }
}

pub(crate) const fn pipe_event_to(event: PipeEvent) -> c_int {
    match event {
        PipeEvent::AddPre => WEIDA_NNG_PIPE_EV_ADD_PRE,
        PipeEvent::AddPost => WEIDA_NNG_PIPE_EV_ADD_POST,
        PipeEvent::RemPost => WEIDA_NNG_PIPE_EV_REM_POST,
    }
}

pub(crate) const fn full_action_to(action: FullAction) -> c_int {
    match action {
        FullAction::Block => WEIDA_NNG_FULL_BLOCK,
        FullAction::Drop => WEIDA_NNG_FULL_DROP,
        FullAction::DropOldest => WEIDA_NNG_FULL_DROP_OLDEST,
        FullAction::RejectNewest => WEIDA_NNG_FULL_REJECT_NEWEST,
    }
}

pub(crate) const fn host_to(host: &TcpHost) -> c_int {
    match host {
        TcpHost::Any => WEIDA_NNG_HOST_ANY,
        TcpHost::Ip(_) => WEIDA_NNG_HOST_IP,
        TcpHost::Name(_) => WEIDA_NNG_HOST_NAME,
    }
}

pub(crate) const fn scope_to(scope: Scope) -> c_int {
    match scope {
        Scope::Socket => WEIDA_NNG_SCOPE_SOCKET,
        Scope::Dialer => WEIDA_NNG_SCOPE_DIALER,
        Scope::Listener => WEIDA_NNG_SCOPE_LISTENER,
        Scope::Pipe => WEIDA_NNG_SCOPE_PIPE,
        Scope::Transport => WEIDA_NNG_SCOPE_TRANSPORT,
    }
}

pub(crate) const fn refusal_to(refusal: Refusal) -> c_int {
    match refusal {
        Refusal::NoSuchTransport => WEIDA_NNG_REFUSAL_NO_SUCH_TRANSPORT,
        Refusal::NotThisProtocol => WEIDA_NNG_REFUSAL_NOT_THIS_PROTOCOL,
        Refusal::ExperimentalUpstream => WEIDA_NNG_REFUSAL_EXPERIMENTAL_UPSTREAM,
        Refusal::ReplacedByRuntime => WEIDA_NNG_REFUSAL_REPLACED_BY_RUNTIME,
        Refusal::Absent => WEIDA_NNG_REFUSAL_ABSENT,
    }
}

/// The disposition of an option as `(honoured, refusal)`: the refusal is
/// -1 for an honoured option.
pub(crate) const fn disposition_to(disposition: Disposition) -> (bool, c_int) {
    match disposition {
        Disposition::Honoured(_) => (true, -1),
        Disposition::Refused(refusal) => (false, refusal_to(refusal)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use weida_nng_rs::{PROTOCOLS, protocol::protocol};

    /// The protocol constants are the wire's type fields, one per row of the
    /// Rust crate's table, so a protocol the codec adds fails this test.
    #[test]
    fn the_protocol_constants_are_the_wire_ids_of_every_protocol() {
        let constants = [
            (WEIDA_NNG_PROTOCOL_PAIR0, EndpointType::PairV0),
            (WEIDA_NNG_PROTOCOL_PAIR1, EndpointType::PairV1),
            (WEIDA_NNG_PROTOCOL_PUB, EndpointType::Pub),
            (WEIDA_NNG_PROTOCOL_SUB, EndpointType::Sub),
            (WEIDA_NNG_PROTOCOL_REQ, EndpointType::Req),
            (WEIDA_NNG_PROTOCOL_REP, EndpointType::Rep),
            (WEIDA_NNG_PROTOCOL_PUSH, EndpointType::Push),
            (WEIDA_NNG_PROTOCOL_PULL, EndpointType::Pull),
            (WEIDA_NNG_PROTOCOL_SURVEYOR, EndpointType::Surveyor),
            (WEIDA_NNG_PROTOCOL_RESPONDENT, EndpointType::Respondent),
            (WEIDA_NNG_PROTOCOL_BUS, EndpointType::Bus),
        ];
        assert_eq!(constants.len(), PROTOCOLS.len(), "a protocol is missing");
        for (constant, endpoint) in constants {
            assert_eq!(i32::from(endpoint.id()), constant, "{endpoint:?}");
            assert_eq!(protocol_from(constant), Ok(endpoint));
            assert_eq!(protocol_to(endpoint), constant);
            assert!(PROTOCOLS.iter().any(|row| row.endpoint == endpoint));
            assert_eq!(protocol(endpoint).wire_id() as c_int, constant);
        }
        for bad in [-1, 0, 0x12, 0x100, 0x1_0010] {
            assert!(protocol_from(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn the_enumerations_round_trip_and_follow_their_rust_order() {
        for (constant, mode) in [
            (WEIDA_NNG_TLS_AUTH_MODE_NONE, AuthMode::None),
            (WEIDA_NNG_TLS_AUTH_MODE_OPTIONAL, AuthMode::Optional),
            (WEIDA_NNG_TLS_AUTH_MODE_REQUIRED, AuthMode::Required),
        ] {
            assert_eq!(auth_mode_from(constant), Ok(mode));
            assert_eq!(auth_mode_to(mode), constant);
        }
        assert!(auth_mode_from(3).is_err());
        assert!(auth_mode_from(-1).is_err());
        assert_eq!(role_to(Role::Dial), 0);
        assert_eq!(role_to(Role::Listen), 1);
        assert_eq!(pipe_event_to(PipeEvent::AddPre), 0);
        assert_eq!(pipe_event_to(PipeEvent::AddPost), 1);
        assert_eq!(pipe_event_to(PipeEvent::RemPost), 2);
        assert_eq!(full_action_to(FullAction::Block), 0);
        assert_eq!(full_action_to(FullAction::Drop), 1);
        assert_eq!(full_action_to(FullAction::DropOldest), 2);
        assert_eq!(full_action_to(FullAction::RejectNewest), 3);
        assert_eq!(scope_to(Scope::Socket), 0);
        assert_eq!(scope_to(Scope::Transport), 4);
        assert_eq!(refusal_to(Refusal::NoSuchTransport), 0);
        assert_eq!(refusal_to(Refusal::Absent), 4);
        assert_eq!(disposition_to(Disposition::Honoured("x")), (true, -1));
        assert_eq!(
            disposition_to(Disposition::Refused(Refusal::NotThisProtocol)),
            (false, WEIDA_NNG_REFUSAL_NOT_THIS_PROTOCOL)
        );
    }
}
