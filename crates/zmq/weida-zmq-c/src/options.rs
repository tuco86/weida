//! `SocketOptions` at the ABI: a builder with one setter per field, and the
//! option table as rows read by index (docs/c/zmq.md, "Options").

use std::ffi::{c_char, c_int};
use std::sync::Mutex;

use weida_c_core::value::{
    Builder, count, create, ms, optional, optional_bytes, optional_str, update, wire,
};
use weida_c_core::{
    borrow, cstr, guard, guard_or, guard_ptr, guard_void, out_ptr, release, write_out,
};
use weida_zmq_rs::optiontable::{OPTIONS, Refusal, Scope, Verdict, option};
use weida_zmq_rs::{
    CurvePublicKey, CurveSecretKey, RoutingId, Security, SocketOptions, SubscriptionForm,
};
use weida_zmtp::SocketType;

use crate::error::fail;
use crate::values::{
    WEIDA_ZMQ_REFUSAL_ABSENT, WEIDA_ZMQ_REFUSAL_DRAFT_ONLY, WEIDA_ZMQ_REFUSAL_NO_TRANSPORT,
    WEIDA_ZMQ_REFUSAL_RUNTIME_INSTEAD, WEIDA_ZMQ_REFUSAL_ZAP_INSTEAD, WEIDA_ZMQ_SCOPE_CONTEXT,
    WEIDA_ZMQ_SCOPE_SOCKET,
};

/// `Security::Null`: no authentication and no confidentiality.
pub const WEIDA_ZMQ_SECURITY_NULL: c_int = 0;
/// `Security::PlainServer`: PLAIN, as the server.
pub const WEIDA_ZMQ_SECURITY_PLAIN_SERVER: c_int = 1;
/// `Security::PlainClient`: PLAIN, as the client.
pub const WEIDA_ZMQ_SECURITY_PLAIN_CLIENT: c_int = 2;
/// `Security::CurveServer`: CURVE, as the server.
pub const WEIDA_ZMQ_SECURITY_CURVE_SERVER: c_int = 3;
/// `Security::CurveClient`: CURVE, as the client.
pub const WEIDA_ZMQ_SECURITY_CURVE_CLIENT: c_int = 4;

/// What a socket's connection engine is configured with (`SocketOptions`): a
/// value under a mutex with one setter per field (R7). Creating a socket
/// takes a copy, so the builder may be changed or dropped afterwards and
/// used again; NULL stands for the defaults, which are libzmq's except for
/// the two this library deliberately changes (a finite close budget and a
/// finite `ZMQ_MAXMSGSIZE`). A value the library refuses is refused where the
/// socket is made (`SocketOptions::validate` and `validate_for`), or earlier
/// by `weida_zmq_socket_options_validate`.
///
/// Options libzmq has and this library does not are rows of the option table
/// (`weida_zmq_option_*`), refused with their reason; nothing is silently
/// ignored.
pub struct weida_zmq_socket_options {
    cell: Mutex<SocketOptions>,
}

impl Builder for weida_zmq_socket_options {
    type Value = SocketOptions;
    fn cell(&self) -> &Mutex<SocketOptions> {
        &self.cell
    }
}

/// Makes the default options.
///
/// # Safety
///
/// `out` is NULL or writable. Release the result with
/// `weida_zmq_socket_options_drop`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_socket_options_new(
    out: *mut *mut weida_zmq_socket_options,
) -> c_int {
    create(
        out,
        weida_zmq_socket_options {
            cell: Mutex::new(SocketOptions::default()),
        },
    )
}

/// Releases options. NULL does nothing.
///
/// # Safety
///
/// `o` is NULL or live options, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_socket_options_drop(o: *mut weida_zmq_socket_options) {
    // SAFETY: forwarded from this function's contract.
    guard_void(|| drop(unsafe { release(o) }));
}

/// `ZMQ_RECONNECT_IVL`: how long to wait before reconnecting a dropped or refused outgoing connection, in milliseconds. Negative is libzmq's -1: do not reconnect at all.
///
/// # Safety
///
/// `o` is NULL or live options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_socket_options_set_reconnect_ivl_ms(
    o: *const weida_zmq_socket_options,
    reconnect_ivl_ms: i64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(o, |v| v.reconnect_ivl = optional(reconnect_ivl_ms).map(ms)) }
}

/// `ZMQ_RECONNECT_IVL_MAX`: the ceiling the interval doubles towards, in milliseconds. Negative is libzmq's 0: no backoff.
///
/// # Safety
///
/// `o` is NULL or live options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_socket_options_set_reconnect_ivl_max_ms(
    o: *const weida_zmq_socket_options,
    reconnect_ivl_max_ms: i64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe {
        update(o, |v| {
            v.reconnect_ivl_max = optional(reconnect_ivl_max_ms).map(ms)
        })
    }
}

/// `ZMQ_HANDSHAKE_IVL`: how long a connection has to complete its handshake, in milliseconds. Negative is libzmq's 0: no limit.
///
/// # Safety
///
/// `o` is NULL or live options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_socket_options_set_handshake_ivl_ms(
    o: *const weida_zmq_socket_options,
    handshake_ivl_ms: i64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(o, |v| v.handshake_ivl = optional(handshake_ivl_ms).map(ms)) }
}

/// `ZMQ_CONNECT_TIMEOUT`: how long one connect attempt may take, in milliseconds. Negative is libzmq's 0: the OS decides.
///
/// # Safety
///
/// `o` is NULL or live options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_socket_options_set_connect_timeout_ms(
    o: *const weida_zmq_socket_options,
    connect_timeout_ms: i64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe {
        update(o, |v| {
            v.connect_timeout = optional(connect_timeout_ms).map(ms)
        })
    }
}

/// `ZMQ_HEARTBEAT_IVL`: how often to send a `PING`, in milliseconds. Negative is libzmq's 0: no heartbeat.
///
/// # Safety
///
/// `o` is NULL or live options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_socket_options_set_heartbeat_ivl_ms(
    o: *const weida_zmq_socket_options,
    heartbeat_ivl_ms: i64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(o, |v| v.heartbeat_ivl = optional(heartbeat_ivl_ms).map(ms)) }
}

/// `ZMQ_HEARTBEAT_TIMEOUT`: how long a peer may be silent before it is declared dead, in milliseconds. Negative is libzmq's 0: the heartbeat interval.
///
/// # Safety
///
/// `o` is NULL or live options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_socket_options_set_heartbeat_timeout_ms(
    o: *const weida_zmq_socket_options,
    heartbeat_timeout_ms: i64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe {
        update(o, |v| {
            v.heartbeat_timeout = optional(heartbeat_timeout_ms).map(ms)
        })
    }
}

/// `ZMQ_HEARTBEAT_TTL`: the hint carried in our `PING`, in milliseconds (the wire has deciseconds in a `u16`). Negative is libzmq's 0: no hint.
///
/// # Safety
///
/// `o` is NULL or live options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_socket_options_set_heartbeat_ttl_ms(
    o: *const weida_zmq_socket_options,
    heartbeat_ttl_ms: i64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(o, |v| v.heartbeat_ttl = optional(heartbeat_ttl_ms).map(ms)) }
}

/// `ZMQ_TCP_KEEPALIVE_IDLE`: how long a connection may carry nothing before the first probe, in whole seconds' worth of milliseconds. Negative is libzmq's -1: the OS's own. Needs `tcp_keepalive` on.
///
/// # Safety
///
/// `o` is NULL or live options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_socket_options_set_tcp_keepalive_idle_ms(
    o: *const weida_zmq_socket_options,
    tcp_keepalive_idle_ms: i64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe {
        update(o, |v| {
            v.tcp_keepalive_idle = optional(tcp_keepalive_idle_ms).map(ms)
        })
    }
}

/// `ZMQ_TCP_KEEPALIVE_INTVL`: the gap between probes, in whole seconds' worth of milliseconds. Negative is libzmq's -1: the OS's own. Needs `tcp_keepalive` on.
///
/// # Safety
///
/// `o` is NULL or live options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_socket_options_set_tcp_keepalive_intvl_ms(
    o: *const weida_zmq_socket_options,
    tcp_keepalive_intvl_ms: i64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe {
        update(o, |v| {
            v.tcp_keepalive_intvl = optional(tcp_keepalive_intvl_ms).map(ms)
        })
    }
}

/// `ZMQ_SNDTIMEO`: how long a blocking send waits before it reports `EAGAIN`, in milliseconds. Negative is libzmq's -1: wait forever.
///
/// # Safety
///
/// `o` is NULL or live options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_socket_options_set_send_timeout_ms(
    o: *const weida_zmq_socket_options,
    send_timeout_ms: i64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(o, |v| v.send_timeout = optional(send_timeout_ms).map(ms)) }
}

/// `ZMQ_RCVTIMEO`: the same bound on a blocking receive, in milliseconds. Negative is libzmq's -1: wait forever.
///
/// # Safety
///
/// `o` is NULL or live options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_socket_options_set_recv_timeout_ms(
    o: *const weida_zmq_socket_options,
    recv_timeout_ms: i64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(o, |v| v.recv_timeout = optional(recv_timeout_ms).map(ms)) }
}

/// `ZMQ_TCP_KEEPALIVE`: whether the kernel probes a quiet TCP connection. Negative is libzmq's -1 (leave it to the OS), 0 is off, anything else on.
///
/// # Safety
///
/// `o` is NULL or live options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_socket_options_set_tcp_keepalive(
    o: *const weida_zmq_socket_options,
    tcp_keepalive: c_int,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe {
        update(o, |v| {
            v.tcp_keepalive = (tcp_keepalive >= 0).then_some(tcp_keepalive != 0);
        })
    }
}

/// `ZMQ_TCP_KEEPALIVE_CNT`: how many unanswered probes end the connection. Negative is libzmq's -1: the OS's own. Above `u32::MAX` is `-WEIDA_ZMQ_EINVAL`.
///
/// # Safety
///
/// `o` is NULL or live options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_socket_options_set_tcp_keepalive_cnt(
    o: *const weida_zmq_socket_options,
    tcp_keepalive_cnt: i64,
) -> c_int {
    let cnt = if tcp_keepalive_cnt < 0 {
        None
    } else {
        match u32::try_from(tcp_keepalive_cnt) {
            Ok(cnt) => Some(cnt),
            Err(_) => return weida_c_core::value::out_of_range(),
        }
    };
    // SAFETY: forwarded from this function's contract.
    unsafe { update(o, |v| v.tcp_keepalive_cnt = cnt) }
}

/// `ZMQ_IMMEDIATE`: queue only to completed connections.
///
/// # Safety
///
/// `o` is NULL or live options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_socket_options_set_immediate(
    o: *const weida_zmq_socket_options,
    immediate: c_int,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(o, |v| v.immediate = immediate != 0) }
}

/// `ZMQ_BACKLOG`: pending connections the OS may hold on a bound endpoint.
///
/// # Safety
///
/// `o` is NULL or live options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_socket_options_set_backlog(
    o: *const weida_zmq_socket_options,
    backlog: u32,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(o, |v| v.backlog = backlog) }
}

/// `ZMQ_MAXMSGSIZE` for inbound messages, in bytes. Finite by default, unlike libzmq's.
///
/// # Safety
///
/// `o` is NULL or live options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_socket_options_set_max_message_size(
    o: *const weida_zmq_socket_options,
    max_message_size: u64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(o, |v| v.max_message_size = max_message_size) }
}

/// `ZMQ_REQ_CORRELATE`: prefix every REQ request with a request-id frame and discard replies that do not start with it.
///
/// # Safety
///
/// `o` is NULL or live options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_socket_options_set_req_correlate(
    o: *const weida_zmq_socket_options,
    req_correlate: c_int,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(o, |v| v.req_correlate = req_correlate != 0) }
}

/// `ZMQ_REQ_RELAXED`: let a REQ socket send a new request without having received the previous reply. Needs `req_correlate`; the pair is refused where the socket is made.
///
/// # Safety
///
/// `o` is NULL or live options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_socket_options_set_req_relaxed(
    o: *const weida_zmq_socket_options,
    req_relaxed: c_int,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(o, |v| v.req_relaxed = req_relaxed != 0) }
}

/// `ZMQ_ROUTER_MANDATORY`: report an unroutable message (`EHOSTUNREACH`) instead of dropping it.
///
/// # Safety
///
/// `o` is NULL or live options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_socket_options_set_router_mandatory(
    o: *const weida_zmq_socket_options,
    router_mandatory: c_int,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(o, |v| v.router_mandatory = router_mandatory != 0) }
}

/// `ZMQ_ROUTER_HANDOVER`: let a newcomer claim an identity an existing peer holds, disconnecting the incumbent.
///
/// # Safety
///
/// `o` is NULL or live options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_socket_options_set_router_handover(
    o: *const weida_zmq_socket_options,
    router_handover: c_int,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(o, |v| v.router_handover = router_handover != 0) }
}

/// Bind a ROUTER's routing ids to the user the ZAP handler authenticated. Not a libzmq option.
///
/// # Safety
///
/// `o` is NULL or live options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_socket_options_set_router_bind_identity_to_user(
    o: *const weida_zmq_socket_options,
    router_bind_identity_to_user: c_int,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe {
        update(o, |v| {
            v.router_bind_identity_to_user = router_bind_identity_to_user != 0
        })
    }
}

/// `ZMQ_PROBE_ROUTER`: send an empty message on every new connection. REQ, DEALER and ROUTER only.
///
/// # Safety
///
/// `o` is NULL or live options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_socket_options_set_probe_router(
    o: *const weida_zmq_socket_options,
    probe_router: c_int,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(o, |v| v.probe_router = probe_router != 0) }
}

/// Frames one inbound message may have. Not a libzmq option.
///
/// # Safety
///
/// `o` is NULL or live options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_socket_options_set_max_message_frames(
    o: *const weida_zmq_socket_options,
    max_message_frames: u64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(o, |v| v.max_message_frames = count(max_message_frames)) }
}

/// Distinct subscription prefixes one peer may hold on this socket. Not a libzmq option.
///
/// # Safety
///
/// `o` is NULL or live options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_socket_options_set_max_subscriptions(
    o: *const weida_zmq_socket_options,
    max_subscriptions: u64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(o, |v| v.max_subscriptions = count(max_subscriptions)) }
}

/// Longest subscription prefix one peer may send this socket. Not a libzmq option.
///
/// # Safety
///
/// `o` is NULL or live options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_socket_options_set_max_subscription_bytes(
    o: *const weida_zmq_socket_options,
    max_subscription_bytes: u64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe {
        update(o, |v| {
            v.max_subscription_bytes = count(max_subscription_bytes)
        })
    }
}

/// Which wire form this socket sends subscriptions in, a `WEIDA_ZMQ_SUBSCRIPTION_FORM_*` constant; both are accepted on receive.
///
/// # Safety
///
/// `o` is NULL or live options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_socket_options_set_subscription_form(
    o: *const weida_zmq_socket_options,
    subscription_form: c_int,
) -> c_int {
    let form = match wire(subscription_form, |v| match v {
        0 => Some(SubscriptionForm::Commands),
        1 => Some(SubscriptionForm::LegacyMessage),
        _ => None,
    }) {
        Ok(form) => form,
        Err(code) => return code,
    };
    // SAFETY: forwarded from this function's contract.
    unsafe { update(o, |v| v.subscription_form = form) }
}

/// `ZMQ_XPUB_VERBOSE`: deliver every subscription to the application, not only the first for a prefix.
///
/// # Safety
///
/// `o` is NULL or live options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_socket_options_set_xpub_verbose(
    o: *const weida_zmq_socket_options,
    xpub_verbose: c_int,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(o, |v| v.xpub_verbose = xpub_verbose != 0) }
}

/// `ZMQ_XPUB_VERBOSER`: deliver every subscription and every unsubscription.
///
/// # Safety
///
/// `o` is NULL or live options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_socket_options_set_xpub_verboser(
    o: *const weida_zmq_socket_options,
    xpub_verboser: c_int,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(o, |v| v.xpub_verboser = xpub_verboser != 0) }
}

/// `ZMQ_XPUB_MANUAL`: deliver subscriptions without applying them.
///
/// # Safety
///
/// `o` is NULL or live options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_socket_options_set_xpub_manual(
    o: *const weida_zmq_socket_options,
    xpub_manual: c_int,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(o, |v| v.xpub_manual = xpub_manual != 0) }
}

/// `ZMQ_XPUB_WELCOME_MSG`: a message sent to every subscriber as soon as it connects. NULL with a length of 0 is none.
///
/// # Safety
///
/// `o` is NULL or live options; `data` is NULL or points to `len` readable bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_socket_options_set_xpub_welcome_msg(
    o: *const weida_zmq_socket_options,
    data: *const u8,
    len: usize,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    let welcome = match unsafe { optional_bytes(data, len) } {
        Ok(welcome) => welcome,
        Err(code) => return code,
    };
    // SAFETY: forwarded from this function's contract.
    unsafe { update(o, |v| v.xpub_welcome_msg = welcome) }
}

/// Peers this socket admits from accepted connections. Not a libzmq option.
///
/// # Safety
///
/// `o` is NULL or live options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_socket_options_set_max_peers(
    o: *const weida_zmq_socket_options,
    max_peers: u64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(o, |v| v.max_peers = count(max_peers)) }
}

/// Addresses one hostname may resolve to before the rest are ignored. Not a libzmq option.
///
/// # Safety
///
/// `o` is NULL or live options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_socket_options_set_max_resolved_addresses(
    o: *const weida_zmq_socket_options,
    max_resolved_addresses: u64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe {
        update(o, |v| {
            v.max_resolved_addresses = count(max_resolved_addresses)
        })
    }
}

/// `ZMQ_PLAIN_SERVER`: this socket is the PLAIN server.
///
/// # Safety
///
/// `o` is NULL or live options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_socket_options_set_plain_server(
    o: *const weida_zmq_socket_options,
    plain_server: c_int,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(o, |v| v.plain_server = plain_server != 0) }
}

/// `ZMQ_PLAIN_USERNAME`: this socket is a PLAIN client and sends this username. NULL is none.
///
/// # Safety
///
/// `o` is NULL or live options; `plain_username` is NULL or a NUL-terminated string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_socket_options_set_plain_username(
    o: *const weida_zmq_socket_options,
    plain_username: *const c_char,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    let plain_username = match unsafe { optional_str(plain_username) } {
        Ok(text) => text,
        Err(code) => return code,
    };
    // SAFETY: forwarded from this function's contract.
    unsafe { update(o, |v| v.plain_username = plain_username) }
}

/// `ZMQ_PLAIN_PASSWORD`: the password sent with the username, in clear text. NULL is none.
///
/// # Safety
///
/// `o` is NULL or live options; `plain_password` is NULL or a NUL-terminated string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_socket_options_set_plain_password(
    o: *const weida_zmq_socket_options,
    plain_password: *const c_char,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    let plain_password = match unsafe { optional_str(plain_password) } {
        Ok(text) => text,
        Err(code) => return code,
    };
    // SAFETY: forwarded from this function's contract.
    unsafe { update(o, |v| v.plain_password = plain_password) }
}

/// `ZMQ_CURVE_SERVER`: this socket is the CURVE server.
///
/// # Safety
///
/// `o` is NULL or live options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_socket_options_set_curve_server(
    o: *const weida_zmq_socket_options,
    curve_server: c_int,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(o, |v| v.curve_server = curve_server != 0) }
}

/// `ZMQ_ZAP_DOMAIN`: the authorization domain, and the switch that turns authorization on. The empty string is none.
///
/// # Safety
///
/// `o` is NULL or live options; `zap_domain` is a NUL-terminated string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_socket_options_set_zap_domain(
    o: *const weida_zmq_socket_options,
    zap_domain: *const c_char,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    let zap_domain = match unsafe { cstr(zap_domain) } {
        Ok(text) => text.to_owned(),
        Err(code) => return code,
    };
    // SAFETY: forwarded from this function's contract.
    unsafe { update(o, |v| v.zap_domain = zap_domain) }
}

/// `ZMQ_ZAP_ENFORCE_DOMAIN`: refuse to authenticate without a domain.
///
/// # Safety
///
/// `o` is NULL or live options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_socket_options_set_zap_enforce_domain(
    o: *const weida_zmq_socket_options,
    zap_enforce_domain: c_int,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(o, |v| v.zap_enforce_domain = zap_enforce_domain != 0) }
}

/// `ZMQ_SNDHWM`: the per-peer outgoing queue's bound, in messages (`PipeConfig::outgoing.hwm`). 0 means no limit.
///
/// # Safety
///
/// `o` is NULL or live options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_socket_options_set_sndhwm(
    o: *const weida_zmq_socket_options,
    sndhwm: u64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(o, |v| v.pipe.outgoing.hwm = count(sndhwm)) }
}

/// `ZMQ_RCVHWM`: the per-peer incoming queue's bound, in messages (`PipeConfig::incoming.hwm`). 0 means no limit.
///
/// # Safety
///
/// `o` is NULL or live options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_socket_options_set_rcvhwm(
    o: *const weida_zmq_socket_options,
    rcvhwm: u64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(o, |v| v.pipe.incoming.hwm = count(rcvhwm)) }
}

/// The outgoing queue's ceiling in bytes (`PipeConfig::outgoing.max_bytes`). 0 means no ceiling.
///
/// # Safety
///
/// `o` is NULL or live options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_socket_options_set_outgoing_max_bytes(
    o: *const weida_zmq_socket_options,
    outgoing_max_bytes: u64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(o, |v| v.pipe.outgoing.max_bytes = outgoing_max_bytes) }
}

/// The incoming queue's ceiling in bytes (`PipeConfig::incoming.max_bytes`). 0 means no ceiling.
///
/// # Safety
///
/// `o` is NULL or live options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_socket_options_set_incoming_max_bytes(
    o: *const weida_zmq_socket_options,
    incoming_max_bytes: u64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(o, |v| v.pipe.incoming.max_bytes = incoming_max_bytes) }
}

/// `ZMQ_ROUTING_ID`: the identity this socket announces in its `READY`, 1 to 255 bytes with a nonzero first byte (`RoutingId::new`). NULL with a length of 0 is none; anything else the library refuses is `-WEIDA_ZMQ_EINVALID_VALUE`.
///
/// # Safety
///
/// `o` is NULL or live options; `data` is NULL or points to `len` readable bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_socket_options_set_routing_id(
    o: *const weida_zmq_socket_options,
    data: *const u8,
    len: usize,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    let id = match unsafe { optional_bytes(data, len) } {
        Ok(None) => None,
        Ok(Some(bytes)) => match RoutingId::new(bytes) {
            Ok(id) => Some(id),
            Err(e) => return fail(e),
        },
        Err(code) => return code,
    };
    // SAFETY: forwarded from this function's contract.
    unsafe { update(o, |v| v.routing_id = id) }
}

/// `ZMQ_CURVE_PUBLICKEY`: this socket's own long-term public key, 32 octets or 40 characters of Z85. NULL with a length of 0 is none. A key of another length is `-WEIDA_ZMQ_EINVALID_VALUE`.
///
/// # Safety
///
/// `o` is NULL or live options; `data` is NULL or points to `len` readable bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_socket_options_set_curve_publickey(
    o: *const weida_zmq_socket_options,
    data: *const u8,
    len: usize,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    let key = match unsafe { optional_bytes(data, len) } {
        Ok(None) => None,
        Ok(Some(bytes)) => match CurvePublicKey::parse(&bytes) {
            Ok(key) => Some(key),
            Err(e) => return fail(e),
        },
        Err(code) => return code,
    };
    // SAFETY: forwarded from this function's contract.
    unsafe { update(o, |v| v.curve_publickey = key) }
}

/// `ZMQ_CURVE_SECRETKEY`: this socket's own long-term secret key, 32 octets or 40 characters of Z85. NULL with a length of 0 is none. The key is held in memory the library wipes.
///
/// # Safety
///
/// `o` is NULL or live options; `data` is NULL or points to `len` readable bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_socket_options_set_curve_secretkey(
    o: *const weida_zmq_socket_options,
    data: *const u8,
    len: usize,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    let key = match unsafe { optional_bytes(data, len) } {
        Ok(None) => None,
        Ok(Some(bytes)) => match CurveSecretKey::parse(&bytes) {
            Ok(key) => Some(key),
            Err(e) => return fail(e),
        },
        Err(code) => return code,
    };
    // SAFETY: forwarded from this function's contract.
    unsafe { update(o, |v| v.curve_secretkey = key) }
}

/// `ZMQ_CURVE_SERVERKEY`: the server's long-term public key, which makes this socket a CURVE client. NULL with a length of 0 is none.
///
/// # Safety
///
/// `o` is NULL or live options; `data` is NULL or points to `len` readable bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_socket_options_set_curve_serverkey(
    o: *const weida_zmq_socket_options,
    data: *const u8,
    len: usize,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    let key = match unsafe { optional_bytes(data, len) } {
        Ok(None) => None,
        Ok(Some(bytes)) => match CurvePublicKey::parse(&bytes) {
            Ok(key) => Some(key),
            Err(e) => return fail(e),
        },
        Err(code) => return code,
    };
    // SAFETY: forwarded from this function's contract.
    unsafe { update(o, |v| v.curve_serverkey = key) }
}

/// `SocketOptions::validate`: refuses a configuration that cannot be
/// delivered with `-WEIDA_ZMQ_EINVALID_VALUE` and a message naming the value.
/// Creating a socket runs it, so this is for a caller that wants to know
/// sooner.
///
/// # Safety
///
/// `o` is NULL or live options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_socket_options_validate(
    o: *const weida_zmq_socket_options,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let o = unsafe { borrow(o) }?;
        o.get().validate().map_err(fail)?;
        Ok(0)
    })
}

/// `SocketOptions::validate_for`: refuses an option the socket type
/// `socket_type` (a `WEIDA_ZMQ_SOCKET_TYPE_*` constant) cannot honour, which
/// `weida_zmq_socket_options_validate` cannot see.
///
/// # Safety
///
/// `o` is NULL or live options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_socket_options_validate_for(
    o: *const weida_zmq_socket_options,
    socket_type: c_int,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let o = unsafe { borrow(o) }?;
        let socket_type = wire(socket_type, |v| socket_type_of(v as i64))?;
        o.get().validate_for(socket_type).map_err(fail)?;
        Ok(0)
    })
}

fn socket_type_of(v: i64) -> Option<SocketType> {
    Some(match v {
        0 => SocketType::Pair,
        1 => SocketType::Pub,
        2 => SocketType::Sub,
        3 => SocketType::Req,
        4 => SocketType::Rep,
        5 => SocketType::Dealer,
        6 => SocketType::Router,
        7 => SocketType::Pull,
        8 => SocketType::Push,
        9 => SocketType::XPub,
        10 => SocketType::XSub,
        _ => return None,
    })
}

/// `SocketOptions::subscription_limits`: the two ceilings one peer's
/// subscription table lives under, the distinct prefixes and the bytes of one
/// prefix.
///
/// # Safety
///
/// `o` is NULL or live options; both outs are NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_socket_options_subscription_limits(
    o: *const weida_zmq_socket_options,
    out_max: *mut u64,
    out_max_bytes: *mut u64,
) -> c_int {
    guard(|| {
        let (out_max, out_max_bytes) = (out_ptr(out_max)?, out_ptr(out_max_bytes)?);
        // SAFETY: forwarded from this function's contract.
        let (max, max_bytes) = unsafe { borrow(o) }?.get().subscription_limits();
        // SAFETY: both passed `out_ptr`.
        unsafe {
            write_out(out_max, max as u64);
            write_out(out_max_bytes, max_bytes as u64);
        }
        Ok(0)
    })
}

/// `SocketOptions::security`: the mechanism these options select and which
/// side of it this socket is, a `WEIDA_ZMQ_SECURITY_*` constant. -1 for
/// NULL.
///
/// # Safety
///
/// `o` is NULL or live options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_socket_options_security(
    o: *const weida_zmq_socket_options,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    guard_or(-1, || {
        unsafe { borrow(o) }.map_or(-1, |o| security_wire(o.get().security()))
    })
}

fn security_wire(security: Security) -> c_int {
    match security {
        Security::Null => WEIDA_ZMQ_SECURITY_NULL,
        Security::PlainServer => WEIDA_ZMQ_SECURITY_PLAIN_SERVER,
        Security::PlainClient => WEIDA_ZMQ_SECURITY_PLAIN_CLIENT,
        Security::CurveServer => WEIDA_ZMQ_SECURITY_CURVE_SERVER,
        Security::CurveClient => WEIDA_ZMQ_SECURITY_CURVE_CLIENT,
    }
}

fn security_of(v: c_int) -> Option<Security> {
    Some(match v {
        WEIDA_ZMQ_SECURITY_NULL => Security::Null,
        WEIDA_ZMQ_SECURITY_PLAIN_SERVER => Security::PlainServer,
        WEIDA_ZMQ_SECURITY_PLAIN_CLIENT => Security::PlainClient,
        WEIDA_ZMQ_SECURITY_CURVE_SERVER => Security::CurveServer,
        WEIDA_ZMQ_SECURITY_CURVE_CLIENT => Security::CurveClient,
        _ => return None,
    })
}

/// `SocketOptions::authorizes`: 1 when these options alone send a connection
/// the socket accepted to a ZAP handler (a PLAIN server, or a domain is set),
/// 0 otherwise and for NULL. Whether a handler is bound is a fact about the
/// context, not the options.
///
/// # Safety
///
/// `o` is NULL or live options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_socket_options_authorizes(
    o: *const weida_zmq_socket_options,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || {
        unsafe { borrow(o) }.map_or(0, |o| c_int::from(o.get().authorizes()))
    })
}

/// `SocketOptions::message_limits`: what bounds one inbound message,
/// `ZMQ_MAXMSGSIZE` in bytes and the frame ceiling.
///
/// # Safety
///
/// `o` is NULL or live options; both outs are NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_socket_options_message_limits(
    o: *const weida_zmq_socket_options,
    out_max_bytes: *mut u64,
    out_max_frames: *mut u64,
) -> c_int {
    guard(|| {
        let (out_bytes, out_frames) = (out_ptr(out_max_bytes)?, out_ptr(out_max_frames)?);
        // SAFETY: forwarded from this function's contract.
        let limits = unsafe { borrow(o) }?.get().message_limits();
        // SAFETY: both passed `out_ptr`.
        unsafe {
            write_out(out_bytes, limits.max_bytes);
            write_out(out_frames, limits.max_frames as u64);
        }
        Ok(0)
    })
}

/// `SocketOptions::next_reconnect_ivl`: the next reconnect interval after
/// `previous_ms` (negative for the first attempt), doubling towards
/// `ZMQ_RECONNECT_IVL_MAX`, in milliseconds (saturating). Writes it to `out`
/// and returns 1, or returns 0 when reconnection is disabled.
///
/// # Safety
///
/// `o` is NULL or live options; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_socket_options_next_reconnect_ivl_ms(
    o: *const weida_zmq_socket_options,
    previous_ms: i64,
    out: *mut u64,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let o = unsafe { borrow(o) }?;
        let previous = optional(previous_ms).map(ms);
        let Some(next) = o.get().next_reconnect_ivl(previous) else {
            return Ok(0);
        };
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, u64::try_from(next.as_millis()).unwrap_or(u64::MAX)) };
        Ok(1)
    })
}

/// `Security::as_server`: 1 when the `WEIDA_ZMQ_SECURITY_*` constant is the
/// server side of PLAIN or CURVE, 0 for the others; `-WEIDA_ZMQ_EINVAL` for
/// a value that is none of them.
#[unsafe(no_mangle)]
pub extern "C" fn weida_zmq_security_as_server(security: c_int) -> c_int {
    security_of(security).map_or(-weida_c_core::EINVAL, |s| c_int::from(s.as_server()))
}

/// `Security::encrypts`: 1 when the mechanism encrypts what follows the
/// handshake (CURVE), 0 otherwise; `-WEIDA_ZMQ_EINVAL` for a value that is
/// none of the constants.
#[unsafe(no_mangle)]
pub extern "C" fn weida_zmq_security_encrypts(security: c_int) -> c_int {
    security_of(security).map_or(-weida_c_core::EINVAL, |s| c_int::from(s.encrypts()))
}

/// `Security::mechanism`: the name the greeting announces, `"NULL"`,
/// `"PLAIN"` or `"CURVE"`; NULL for a value that is none of the constants.
/// The string is static.
#[unsafe(no_mangle)]
pub extern "C" fn weida_zmq_security_mechanism(security: c_int) -> *const c_char {
    guard_ptr(|| match security_of(security) {
        Some(Security::Null) => c"NULL".as_ptr(),
        Some(Security::PlainServer | Security::PlainClient) => c"PLAIN".as_ptr(),
        Some(Security::CurveServer | Security::CurveClient) => c"CURVE".as_ptr(),
        None => std::ptr::null(),
    })
}

/// One row of the option table, resolved once: libzmq's name, the scope, and
/// what the library does with it.
struct Row {
    name: weida_c_core::CText,
    scope: c_int,
    binding: Option<weida_c_core::CText>,
    refusal_kind: c_int,
    refusal: Option<weida_c_core::CText>,
}

fn rows() -> &'static [Row] {
    static ROWS: std::sync::OnceLock<Vec<Row>> = std::sync::OnceLock::new();
    ROWS.get_or_init(|| {
        OPTIONS
            .iter()
            .map(|row| {
                let (binding, refusal_kind, refusal) = match row.verdict {
                    Verdict::Honoured(binding) => {
                        (Some(weida_c_core::CText::new(binding)), -1, None)
                    }
                    Verdict::Refused(refusal) => (
                        None,
                        match refusal {
                            Refusal::NoTransport(_) => WEIDA_ZMQ_REFUSAL_NO_TRANSPORT,
                            Refusal::DraftOnly => WEIDA_ZMQ_REFUSAL_DRAFT_ONLY,
                            Refusal::ZapInstead => WEIDA_ZMQ_REFUSAL_ZAP_INSTEAD,
                            Refusal::RuntimeInstead(_) => WEIDA_ZMQ_REFUSAL_RUNTIME_INSTEAD,
                            Refusal::Absent(_) => WEIDA_ZMQ_REFUSAL_ABSENT,
                        },
                        Some(weida_c_core::CText::new(refusal.to_string())),
                    ),
                };
                Row {
                    name: weida_c_core::CText::new(row.name),
                    scope: match row.scope {
                        Scope::Socket => WEIDA_ZMQ_SCOPE_SOCKET,
                        Scope::Context => WEIDA_ZMQ_SCOPE_CONTEXT,
                    },
                    binding,
                    refusal_kind,
                    refusal,
                }
            })
            .collect()
    })
}

/// How many rows the option table has (`OPTIONS.len()`): every
/// `zmq_setsockopt` and `zmq_ctx_set` option libzmq 4.3.5 accepts, honoured
/// or refused, in the library's own order. Rows are read by index with the
/// `weida_zmq_option_*` getters.
#[unsafe(no_mangle)]
pub extern "C" fn weida_zmq_option_count() -> usize {
    guard_or(0, || rows().len())
}

/// `option(name)`: the index of the row of libzmq's option `name`
/// (`"ZMQ_SNDHWM"`), written to `out_index`, and 1; 0 when the table has no
/// such name, which includes libzmq's read-only options.
///
/// # Safety
///
/// `name` is NULL or a NUL-terminated string; `out_index` is NULL or
/// writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_option_find(
    name: *const c_char,
    out_index: *mut usize,
) -> c_int {
    guard(|| {
        let out = out_ptr(out_index)?;
        // SAFETY: forwarded from this function's contract.
        let name = unsafe { cstr(name) }?;
        let Some(row) = option(name) else {
            return Ok(0);
        };
        let index = OPTIONS
            .iter()
            .position(|candidate| candidate.name == row.name)
            .expect("a row of the table is in the table");
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, index) };
        Ok(1)
    })
}

/// `ZmqOption::name`: libzmq's own name of row `index`, NUL-terminated with
/// its length in `len_out` (NULL allowed); NULL past the end. Static.
///
/// # Safety
///
/// `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_option_name(index: usize, len_out: *mut usize) -> *const c_char {
    // SAFETY: forwarded from this function's contract; the rows live for the
    // whole process.
    guard_ptr(|| unsafe { weida_c_core::text_out(rows().get(index).map(|r| &r.name), len_out) })
}

/// `ZmqOption::scope` of row `index`: `WEIDA_ZMQ_SCOPE_SOCKET` or
/// `WEIDA_ZMQ_SCOPE_CONTEXT`; -1 past the end.
#[unsafe(no_mangle)]
pub extern "C" fn weida_zmq_option_scope(index: usize) -> c_int {
    guard_or(-1, || rows().get(index).map_or(-1, |r| r.scope))
}

/// Whether the library honours row `index`: 1 when it does, 0 when it
/// refuses it (`ZmqOption::verdict`); -1 past the end.
#[unsafe(no_mangle)]
pub extern "C" fn weida_zmq_option_honoured(index: usize) -> c_int {
    guard_or(-1, || {
        rows()
            .get(index)
            .map_or(-1, |r| c_int::from(r.refusal_kind < 0))
    })
}

/// What an honoured row is bound to (`Verdict::Honoured`): the Rust field
/// that takes it, in the library's words. NULL for a refused row and past the
/// end. Static.
///
/// # Safety
///
/// `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_option_binding(
    index: usize,
    len_out: *mut usize,
) -> *const c_char {
    // SAFETY: forwarded from this function's contract.
    guard_ptr(|| unsafe {
        weida_c_core::text_out(rows().get(index).and_then(|r| r.binding.as_ref()), len_out)
    })
}

/// Why row `index` is refused (`Refusal`), a `WEIDA_ZMQ_REFUSAL_*`
/// constant; -1 for an honoured row and past the end.
#[unsafe(no_mangle)]
pub extern "C" fn weida_zmq_option_refusal_kind(index: usize) -> c_int {
    guard_or(-1, || rows().get(index).map_or(-1, |r| r.refusal_kind))
}

/// The whole refusal of row `index` in words (`Refusal`'s `Display`), which
/// is what setting the option would answer; NULL for an honoured row and past
/// the end. Static.
///
/// # Safety
///
/// `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_option_refusal(
    index: usize,
    len_out: *mut usize,
) -> *const c_char {
    // SAFETY: forwarded from this function's contract.
    guard_ptr(|| unsafe {
        weida_c_core::text_out(rows().get(index).and_then(|r| r.refusal.as_ref()), len_out)
    })
}

/// `optiontable::honoured`: what the library binds the option `name` to,
/// written to `out_binding` (static, NUL-terminated) with its length in
/// `len_out` (NULL allowed), or the refusal: `-WEIDA_ZMQ_EINVALID_VALUE`
/// naming the reason for a refused option, and for a name that is not in the
/// table at all.
///
/// # Safety
///
/// `name` is NULL or a NUL-terminated string; `out_binding` is NULL or
/// writable; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_option_honoured_binding(
    name: *const c_char,
    out_binding: *mut *const c_char,
    len_out: *mut usize,
) -> c_int {
    guard(|| {
        let out = out_ptr(out_binding)?;
        // SAFETY: forwarded from this function's contract.
        let name = unsafe { cstr(name) }?;
        weida_zmq_rs::optiontable::honoured(name).map_err(fail)?;
        // `honoured` succeeded, so the row exists and is honoured.
        let index = OPTIONS
            .iter()
            .position(|row| row.name == name)
            .expect("an honoured name is in the table");
        let binding = rows()[index].binding.as_ref();
        // SAFETY: `out` passed `out_ptr`; `len_out` is NULL or writable by
        // the contract; the row lives for the whole process.
        unsafe { write_out(out, weida_c_core::text_out(binding, len_out)) };
        Ok(0)
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::WEIDA_ZMQ_EINVALID_VALUE;
    use crate::machinery::WEIDA_ZMQ_EINVAL;
    use std::ffi::{CStr, CString};
    use std::ptr::{null, null_mut};
    use std::time::Duration;

    fn options() -> *mut weida_zmq_socket_options {
        let mut o = null_mut();
        // SAFETY: a writable out-parameter.
        assert_eq!(unsafe { weida_zmq_socket_options_new(&mut o) }, 0);
        o
    }

    fn value(o: *const weida_zmq_socket_options) -> SocketOptions {
        // SAFETY: a live handle.
        unsafe { borrow(o) }.expect("live").get()
    }

    #[test]
    fn every_setter_lands_on_its_field_and_the_second_value_replaces_the_first() {
        let o = options();
        // SAFETY: a live handle and plain values.
        unsafe {
            assert_eq!(weida_zmq_socket_options_set_reconnect_ivl_ms(o, -1), 0);
            let v = value(o);
            assert!(v.reconnect_ivl.is_none(), "set_reconnect_ivl_ms(-1)");
            assert_eq!(weida_zmq_socket_options_set_reconnect_ivl_ms(o, 250), 0);
            let v = value(o);
            assert!(
                v.reconnect_ivl == Some(Duration::from_millis(250)),
                "set_reconnect_ivl_ms(250)"
            );
            assert_eq!(weida_zmq_socket_options_set_reconnect_ivl_max_ms(o, -1), 0);
            let v = value(o);
            assert!(
                v.reconnect_ivl_max.is_none(),
                "set_reconnect_ivl_max_ms(-1)"
            );
            assert_eq!(weida_zmq_socket_options_set_reconnect_ivl_max_ms(o, 250), 0);
            let v = value(o);
            assert!(
                v.reconnect_ivl_max == Some(Duration::from_millis(250)),
                "set_reconnect_ivl_max_ms(250)"
            );
            assert_eq!(weida_zmq_socket_options_set_handshake_ivl_ms(o, -1), 0);
            let v = value(o);
            assert!(v.handshake_ivl.is_none(), "set_handshake_ivl_ms(-1)");
            assert_eq!(weida_zmq_socket_options_set_handshake_ivl_ms(o, 250), 0);
            let v = value(o);
            assert!(
                v.handshake_ivl == Some(Duration::from_millis(250)),
                "set_handshake_ivl_ms(250)"
            );
            assert_eq!(weida_zmq_socket_options_set_connect_timeout_ms(o, -1), 0);
            let v = value(o);
            assert!(v.connect_timeout.is_none(), "set_connect_timeout_ms(-1)");
            assert_eq!(weida_zmq_socket_options_set_connect_timeout_ms(o, 250), 0);
            let v = value(o);
            assert!(
                v.connect_timeout == Some(Duration::from_millis(250)),
                "set_connect_timeout_ms(250)"
            );
            assert_eq!(weida_zmq_socket_options_set_heartbeat_ivl_ms(o, -1), 0);
            let v = value(o);
            assert!(v.heartbeat_ivl.is_none(), "set_heartbeat_ivl_ms(-1)");
            assert_eq!(weida_zmq_socket_options_set_heartbeat_ivl_ms(o, 250), 0);
            let v = value(o);
            assert!(
                v.heartbeat_ivl == Some(Duration::from_millis(250)),
                "set_heartbeat_ivl_ms(250)"
            );
            assert_eq!(weida_zmq_socket_options_set_heartbeat_timeout_ms(o, -1), 0);
            let v = value(o);
            assert!(
                v.heartbeat_timeout.is_none(),
                "set_heartbeat_timeout_ms(-1)"
            );
            assert_eq!(weida_zmq_socket_options_set_heartbeat_timeout_ms(o, 250), 0);
            let v = value(o);
            assert!(
                v.heartbeat_timeout == Some(Duration::from_millis(250)),
                "set_heartbeat_timeout_ms(250)"
            );
            assert_eq!(weida_zmq_socket_options_set_heartbeat_ttl_ms(o, -1), 0);
            let v = value(o);
            assert!(v.heartbeat_ttl.is_none(), "set_heartbeat_ttl_ms(-1)");
            assert_eq!(weida_zmq_socket_options_set_heartbeat_ttl_ms(o, 250), 0);
            let v = value(o);
            assert!(
                v.heartbeat_ttl == Some(Duration::from_millis(250)),
                "set_heartbeat_ttl_ms(250)"
            );
            assert_eq!(weida_zmq_socket_options_set_tcp_keepalive_idle_ms(o, -1), 0);
            let v = value(o);
            assert!(
                v.tcp_keepalive_idle.is_none(),
                "set_tcp_keepalive_idle_ms(-1)"
            );
            assert_eq!(
                weida_zmq_socket_options_set_tcp_keepalive_idle_ms(o, 250),
                0
            );
            let v = value(o);
            assert!(
                v.tcp_keepalive_idle == Some(Duration::from_millis(250)),
                "set_tcp_keepalive_idle_ms(250)"
            );
            assert_eq!(
                weida_zmq_socket_options_set_tcp_keepalive_intvl_ms(o, -1),
                0
            );
            let v = value(o);
            assert!(
                v.tcp_keepalive_intvl.is_none(),
                "set_tcp_keepalive_intvl_ms(-1)"
            );
            assert_eq!(
                weida_zmq_socket_options_set_tcp_keepalive_intvl_ms(o, 250),
                0
            );
            let v = value(o);
            assert!(
                v.tcp_keepalive_intvl == Some(Duration::from_millis(250)),
                "set_tcp_keepalive_intvl_ms(250)"
            );
            assert_eq!(weida_zmq_socket_options_set_send_timeout_ms(o, -1), 0);
            let v = value(o);
            assert!(v.send_timeout.is_none(), "set_send_timeout_ms(-1)");
            assert_eq!(weida_zmq_socket_options_set_send_timeout_ms(o, 250), 0);
            let v = value(o);
            assert!(
                v.send_timeout == Some(Duration::from_millis(250)),
                "set_send_timeout_ms(250)"
            );
            assert_eq!(weida_zmq_socket_options_set_recv_timeout_ms(o, -1), 0);
            let v = value(o);
            assert!(v.recv_timeout.is_none(), "set_recv_timeout_ms(-1)");
            assert_eq!(weida_zmq_socket_options_set_recv_timeout_ms(o, 250), 0);
            let v = value(o);
            assert!(
                v.recv_timeout == Some(Duration::from_millis(250)),
                "set_recv_timeout_ms(250)"
            );
            assert_eq!(weida_zmq_socket_options_set_tcp_keepalive(o, -1), 0);
            let v = value(o);
            assert!(v.tcp_keepalive.is_none(), "set_tcp_keepalive(-1)");
            assert_eq!(weida_zmq_socket_options_set_tcp_keepalive(o, 1), 0);
            let v = value(o);
            assert!(v.tcp_keepalive == Some(true), "set_tcp_keepalive(1)");
            assert_eq!(weida_zmq_socket_options_set_tcp_keepalive_cnt(o, -1), 0);
            let v = value(o);
            assert!(v.tcp_keepalive_cnt.is_none(), "set_tcp_keepalive_cnt(-1)");
            assert_eq!(weida_zmq_socket_options_set_tcp_keepalive_cnt(o, 9), 0);
            let v = value(o);
            assert!(v.tcp_keepalive_cnt == Some(9), "set_tcp_keepalive_cnt(9)");
            assert_eq!(weida_zmq_socket_options_set_immediate(o, 0), 0);
            let v = value(o);
            assert!(!v.immediate, "set_immediate(0)");
            assert_eq!(weida_zmq_socket_options_set_immediate(o, 1), 0);
            let v = value(o);
            assert!(v.immediate, "set_immediate(1)");
            assert_eq!(weida_zmq_socket_options_set_backlog(o, 100), 0);
            let v = value(o);
            assert!(v.backlog == 100, "set_backlog(100)");
            assert_eq!(weida_zmq_socket_options_set_backlog(o, 7), 0);
            let v = value(o);
            assert!(v.backlog == 7, "set_backlog(7)");
            assert_eq!(weida_zmq_socket_options_set_max_message_size(o, 1), 0);
            let v = value(o);
            assert!(v.max_message_size == 1, "set_max_message_size(1)");
            assert_eq!(weida_zmq_socket_options_set_max_message_size(o, 4242), 0);
            let v = value(o);
            assert!(v.max_message_size == 4242, "set_max_message_size(4242)");
            assert_eq!(weida_zmq_socket_options_set_req_correlate(o, 0), 0);
            let v = value(o);
            assert!(!v.req_correlate, "set_req_correlate(0)");
            assert_eq!(weida_zmq_socket_options_set_req_correlate(o, 1), 0);
            let v = value(o);
            assert!(v.req_correlate, "set_req_correlate(1)");
            assert_eq!(weida_zmq_socket_options_set_req_relaxed(o, 0), 0);
            let v = value(o);
            assert!(!v.req_relaxed, "set_req_relaxed(0)");
            assert_eq!(weida_zmq_socket_options_set_req_relaxed(o, 1), 0);
            let v = value(o);
            assert!(v.req_relaxed, "set_req_relaxed(1)");
            assert_eq!(weida_zmq_socket_options_set_router_mandatory(o, 0), 0);
            let v = value(o);
            assert!(!v.router_mandatory, "set_router_mandatory(0)");
            assert_eq!(weida_zmq_socket_options_set_router_mandatory(o, 1), 0);
            let v = value(o);
            assert!(v.router_mandatory, "set_router_mandatory(1)");
            assert_eq!(weida_zmq_socket_options_set_router_handover(o, 0), 0);
            let v = value(o);
            assert!(!v.router_handover, "set_router_handover(0)");
            assert_eq!(weida_zmq_socket_options_set_router_handover(o, 1), 0);
            let v = value(o);
            assert!(v.router_handover, "set_router_handover(1)");
            assert_eq!(
                weida_zmq_socket_options_set_router_bind_identity_to_user(o, 0),
                0
            );
            let v = value(o);
            assert!(
                !v.router_bind_identity_to_user,
                "set_router_bind_identity_to_user(0)"
            );
            assert_eq!(
                weida_zmq_socket_options_set_router_bind_identity_to_user(o, 1),
                0
            );
            let v = value(o);
            assert!(
                v.router_bind_identity_to_user,
                "set_router_bind_identity_to_user(1)"
            );
            assert_eq!(weida_zmq_socket_options_set_probe_router(o, 0), 0);
            let v = value(o);
            assert!(!v.probe_router, "set_probe_router(0)");
            assert_eq!(weida_zmq_socket_options_set_probe_router(o, 1), 0);
            let v = value(o);
            assert!(v.probe_router, "set_probe_router(1)");
            assert_eq!(weida_zmq_socket_options_set_max_message_frames(o, 1), 0);
            let v = value(o);
            assert!(v.max_message_frames == 1, "set_max_message_frames(1)");
            assert_eq!(weida_zmq_socket_options_set_max_message_frames(o, 4243), 0);
            let v = value(o);
            assert!(v.max_message_frames == 4243, "set_max_message_frames(4243)");
            assert_eq!(weida_zmq_socket_options_set_max_subscriptions(o, 1), 0);
            let v = value(o);
            assert!(v.max_subscriptions == 1, "set_max_subscriptions(1)");
            assert_eq!(weida_zmq_socket_options_set_max_subscriptions(o, 4243), 0);
            let v = value(o);
            assert!(v.max_subscriptions == 4243, "set_max_subscriptions(4243)");
            assert_eq!(weida_zmq_socket_options_set_max_subscription_bytes(o, 1), 0);
            let v = value(o);
            assert!(
                v.max_subscription_bytes == 1,
                "set_max_subscription_bytes(1)"
            );
            assert_eq!(
                weida_zmq_socket_options_set_max_subscription_bytes(o, 4243),
                0
            );
            let v = value(o);
            assert!(
                v.max_subscription_bytes == 4243,
                "set_max_subscription_bytes(4243)"
            );
            assert_eq!(weida_zmq_socket_options_set_subscription_form(o, 0), 0);
            let v = value(o);
            assert!(
                v.subscription_form == SubscriptionForm::Commands,
                "set_subscription_form(0)"
            );
            assert_eq!(weida_zmq_socket_options_set_subscription_form(o, 1), 0);
            let v = value(o);
            assert!(
                v.subscription_form == SubscriptionForm::LegacyMessage,
                "set_subscription_form(1)"
            );
            assert_eq!(weida_zmq_socket_options_set_xpub_verbose(o, 0), 0);
            let v = value(o);
            assert!(!v.xpub_verbose, "set_xpub_verbose(0)");
            assert_eq!(weida_zmq_socket_options_set_xpub_verbose(o, 1), 0);
            let v = value(o);
            assert!(v.xpub_verbose, "set_xpub_verbose(1)");
            assert_eq!(weida_zmq_socket_options_set_xpub_verboser(o, 0), 0);
            let v = value(o);
            assert!(!v.xpub_verboser, "set_xpub_verboser(0)");
            assert_eq!(weida_zmq_socket_options_set_xpub_verboser(o, 1), 0);
            let v = value(o);
            assert!(v.xpub_verboser, "set_xpub_verboser(1)");
            assert_eq!(weida_zmq_socket_options_set_xpub_manual(o, 0), 0);
            let v = value(o);
            assert!(!v.xpub_manual, "set_xpub_manual(0)");
            assert_eq!(weida_zmq_socket_options_set_xpub_manual(o, 1), 0);
            let v = value(o);
            assert!(v.xpub_manual, "set_xpub_manual(1)");
            assert_eq!(weida_zmq_socket_options_set_max_peers(o, 1), 0);
            let v = value(o);
            assert!(v.max_peers == 1, "set_max_peers(1)");
            assert_eq!(weida_zmq_socket_options_set_max_peers(o, 4243), 0);
            let v = value(o);
            assert!(v.max_peers == 4243, "set_max_peers(4243)");
            assert_eq!(weida_zmq_socket_options_set_max_resolved_addresses(o, 1), 0);
            let v = value(o);
            assert!(
                v.max_resolved_addresses == 1,
                "set_max_resolved_addresses(1)"
            );
            assert_eq!(
                weida_zmq_socket_options_set_max_resolved_addresses(o, 4243),
                0
            );
            let v = value(o);
            assert!(
                v.max_resolved_addresses == 4243,
                "set_max_resolved_addresses(4243)"
            );
            assert_eq!(weida_zmq_socket_options_set_plain_server(o, 0), 0);
            let v = value(o);
            assert!(!v.plain_server, "set_plain_server(0)");
            assert_eq!(weida_zmq_socket_options_set_plain_server(o, 1), 0);
            let v = value(o);
            assert!(v.plain_server, "set_plain_server(1)");
            assert_eq!(weida_zmq_socket_options_set_curve_server(o, 0), 0);
            let v = value(o);
            assert!(!v.curve_server, "set_curve_server(0)");
            assert_eq!(weida_zmq_socket_options_set_curve_server(o, 1), 0);
            let v = value(o);
            assert!(v.curve_server, "set_curve_server(1)");
            assert_eq!(weida_zmq_socket_options_set_zap_enforce_domain(o, 0), 0);
            let v = value(o);
            assert!(!v.zap_enforce_domain, "set_zap_enforce_domain(0)");
            assert_eq!(weida_zmq_socket_options_set_zap_enforce_domain(o, 1), 0);
            let v = value(o);
            assert!(v.zap_enforce_domain, "set_zap_enforce_domain(1)");
            assert_eq!(weida_zmq_socket_options_set_sndhwm(o, 1), 0);
            let v = value(o);
            assert!(v.pipe.outgoing.hwm == 1, "set_sndhwm(1)");
            assert_eq!(weida_zmq_socket_options_set_sndhwm(o, 4243), 0);
            let v = value(o);
            assert!(v.pipe.outgoing.hwm == 4243, "set_sndhwm(4243)");
            assert_eq!(weida_zmq_socket_options_set_rcvhwm(o, 1), 0);
            let v = value(o);
            assert!(v.pipe.incoming.hwm == 1, "set_rcvhwm(1)");
            assert_eq!(weida_zmq_socket_options_set_rcvhwm(o, 4243), 0);
            let v = value(o);
            assert!(v.pipe.incoming.hwm == 4243, "set_rcvhwm(4243)");
            assert_eq!(weida_zmq_socket_options_set_outgoing_max_bytes(o, 1), 0);
            let v = value(o);
            assert!(v.pipe.outgoing.max_bytes == 1, "set_outgoing_max_bytes(1)");
            assert_eq!(weida_zmq_socket_options_set_outgoing_max_bytes(o, 4242), 0);
            let v = value(o);
            assert!(
                v.pipe.outgoing.max_bytes == 4242,
                "set_outgoing_max_bytes(4242)"
            );
            assert_eq!(weida_zmq_socket_options_set_incoming_max_bytes(o, 1), 0);
            let v = value(o);
            assert!(v.pipe.incoming.max_bytes == 1, "set_incoming_max_bytes(1)");
            assert_eq!(weida_zmq_socket_options_set_incoming_max_bytes(o, 4242), 0);
            let v = value(o);
            assert!(
                v.pipe.incoming.max_bytes == 4242,
                "set_incoming_max_bytes(4242)"
            );
        }
    }

    #[test]
    fn text_bytes_and_keys_land_and_a_bad_one_changes_nothing() {
        let o = options();
        // SAFETY: a live handle, C strings, readable bytes.
        unsafe {
            assert_eq!(
                weida_zmq_socket_options_set_plain_username(o, c"admin".as_ptr()),
                0
            );
            assert_eq!(
                weida_zmq_socket_options_set_plain_password(o, c"secret".as_ptr()),
                0
            );
            assert_eq!(value(o).plain_username.as_deref(), Some("admin"));
            assert_eq!(value(o).plain_password.as_deref(), Some("secret"));
            assert_eq!(weida_zmq_socket_options_set_plain_username(o, null()), 0);
            assert_eq!(value(o).plain_username, None);
            assert_eq!(
                weida_zmq_socket_options_set_zap_domain(o, c"global".as_ptr()),
                0
            );
            assert_eq!(value(o).zap_domain, "global");
            assert_eq!(
                weida_zmq_socket_options_set_zap_domain(o, null()),
                -WEIDA_ZMQ_EINVAL
            );
            assert_eq!(
                weida_zmq_socket_options_set_xpub_welcome_msg(o, b"hi".as_ptr(), 2),
                0
            );
            assert_eq!(value(o).xpub_welcome_msg.as_deref(), Some(&b"hi"[..]));
            assert_eq!(
                weida_zmq_socket_options_set_xpub_welcome_msg(o, null(), 0),
                0
            );
            assert_eq!(value(o).xpub_welcome_msg, None);

            assert_eq!(
                weida_zmq_socket_options_set_routing_id(o, b"worker-3".as_ptr(), 8),
                0
            );
            assert_eq!(value(o).routing_id.expect("set").as_bytes(), b"worker-3");
            assert_eq!(
                weida_zmq_socket_options_set_routing_id(o, b"\0nope".as_ptr(), 5),
                -WEIDA_ZMQ_EINVALID_VALUE,
                "a routing id may not start with a zero octet"
            );
            assert_eq!(
                value(o).routing_id.expect("unchanged").as_bytes(),
                b"worker-3",
                "a refused value leaves the old one"
            );
            assert_eq!(weida_zmq_socket_options_set_routing_id(o, null(), 0), 0);
            assert_eq!(value(o).routing_id, None);

            let (public, secret) = weida_zmq_rs::curve::keypair();
            assert_eq!(
                weida_zmq_socket_options_set_curve_publickey(o, public.as_bytes().as_ptr(), 32),
                0
            );
            assert_eq!(value(o).curve_publickey, Some(public));
            let z85 = public.to_z85();
            assert_eq!(
                weida_zmq_socket_options_set_curve_serverkey(o, z85.as_ptr(), z85.len()),
                0,
                "40 characters of Z85 are a key too"
            );
            assert_eq!(value(o).curve_serverkey, Some(public));
            assert_eq!(
                weida_zmq_socket_options_set_curve_publickey(o, b"short".as_ptr(), 5),
                -WEIDA_ZMQ_EINVALID_VALUE
            );
            let z85_secret = secret.to_z85();
            assert_eq!(
                weida_zmq_socket_options_set_curve_secretkey(o, z85_secret.as_ptr(), 40),
                0
            );
            assert_eq!(value(o).curve_secretkey, Some(secret));
            assert_eq!(
                weida_zmq_socket_options_set_curve_secretkey(o, null(), 0),
                0
            );
            assert_eq!(value(o).curve_secretkey, None);
            weida_zmq_socket_options_drop(o);
        }
    }

    #[test]
    fn out_of_range_arguments_are_the_abis_and_null_handles_are_refused() {
        let o = options();
        // SAFETY: a live handle, NULL on purpose.
        unsafe {
            assert_eq!(
                weida_zmq_socket_options_set_tcp_keepalive_cnt(o, i64::from(u32::MAX) + 1),
                -WEIDA_ZMQ_EINVAL
            );
            assert_eq!(
                weida_zmq_socket_options_set_subscription_form(o, 2),
                -WEIDA_ZMQ_EINVAL
            );
            assert_eq!(
                weida_zmq_socket_options_set_immediate(null(), 1),
                -WEIDA_ZMQ_EINVAL
            );
            assert_eq!(weida_zmq_socket_options_new(null_mut()), -WEIDA_ZMQ_EINVAL);
            assert_eq!(weida_zmq_socket_options_validate(null()), -WEIDA_ZMQ_EINVAL);
            weida_zmq_socket_options_drop(o);
            weida_zmq_socket_options_drop(null_mut());
        }
    }

    #[test]
    fn validation_is_the_librarys_own_and_names_the_option() {
        let o = options();
        // SAFETY: a live handle and plain values.
        unsafe {
            assert_eq!(weida_zmq_socket_options_validate(o), 0);
            assert_eq!(weida_zmq_socket_options_set_req_relaxed(o, 1), 0);
            assert_eq!(
                weida_zmq_socket_options_validate(o),
                -WEIDA_ZMQ_EINVALID_VALUE,
                "relaxed without correlate"
            );
            assert_eq!(weida_zmq_socket_options_set_req_correlate(o, 1), 0);
            assert_eq!(weida_zmq_socket_options_validate(o), 0);
            assert_eq!(weida_zmq_socket_options_validate_for(o, 3), 0, "REQ");
            assert_eq!(
                weida_zmq_socket_options_validate_for(o, 5),
                -WEIDA_ZMQ_EINVALID_VALUE,
                "a DEALER cannot honour the REQ options"
            );
            assert_eq!(
                weida_zmq_socket_options_validate_for(o, 99),
                -WEIDA_ZMQ_EINVAL
            );
            weida_zmq_socket_options_drop(o);
        }
    }

    #[test]
    fn the_computed_getters_follow_the_options() {
        let o = options();
        // SAFETY: a live handle, writable outs and plain values.
        unsafe {
            assert_eq!(
                weida_zmq_socket_options_security(o),
                WEIDA_ZMQ_SECURITY_NULL
            );
            assert_eq!(weida_zmq_socket_options_authorizes(o), 0);
            assert_eq!(weida_zmq_socket_options_set_plain_server(o, 1), 0);
            assert_eq!(
                weida_zmq_socket_options_security(o),
                WEIDA_ZMQ_SECURITY_PLAIN_SERVER
            );
            assert_eq!(weida_zmq_socket_options_authorizes(o), 1);
            assert_eq!(weida_zmq_socket_options_security(null()), -1);

            let (mut max, mut bytes) = (0, 0);
            assert_eq!(
                weida_zmq_socket_options_subscription_limits(o, &mut max, &mut bytes),
                0
            );
            assert_eq!((max, bytes), (1024, 256));
            let (mut size, mut frames) = (0, 0);
            assert_eq!(
                weida_zmq_socket_options_message_limits(o, &mut size, &mut frames),
                0
            );
            assert_eq!((size, frames), (1024 * 1024, 1024));

            let mut next = 0;
            assert_eq!(weida_zmq_socket_options_set_reconnect_ivl_max_ms(o, 450), 0);
            assert_eq!(
                weida_zmq_socket_options_next_reconnect_ivl_ms(o, -1, &mut next),
                1
            );
            assert_eq!(next, 100);
            assert_eq!(
                weida_zmq_socket_options_next_reconnect_ivl_ms(o, 100, &mut next),
                1
            );
            assert_eq!(next, 200);
            assert_eq!(
                weida_zmq_socket_options_next_reconnect_ivl_ms(o, 300, &mut next),
                1
            );
            assert_eq!(next, 450, "doubling stops at the ceiling");
            assert_eq!(weida_zmq_socket_options_set_reconnect_ivl_ms(o, -1), 0);
            assert_eq!(
                weida_zmq_socket_options_next_reconnect_ivl_ms(o, -1, &mut next),
                0,
                "reconnection is disabled"
            );
            weida_zmq_socket_options_drop(o);
        }
    }

    #[test]
    fn the_security_values_are_the_mechanisms() {
        for (value, server, encrypts, name) in [
            (WEIDA_ZMQ_SECURITY_NULL, 0, 0, "NULL"),
            (WEIDA_ZMQ_SECURITY_PLAIN_SERVER, 1, 0, "PLAIN"),
            (WEIDA_ZMQ_SECURITY_PLAIN_CLIENT, 0, 0, "PLAIN"),
            (WEIDA_ZMQ_SECURITY_CURVE_SERVER, 1, 1, "CURVE"),
            (WEIDA_ZMQ_SECURITY_CURVE_CLIENT, 0, 1, "CURVE"),
        ] {
            let security = security_of(value).expect("a constant");
            assert_eq!(security_wire(security), value);
            assert_eq!(weida_zmq_security_as_server(value), server);
            assert_eq!(weida_zmq_security_encrypts(value), encrypts);
            let mechanism = weida_zmq_security_mechanism(value);
            // SAFETY: a static string.
            assert_eq!(
                unsafe { CStr::from_ptr(mechanism) }
                    .to_str()
                    .expect("UTF-8"),
                name
            );
            assert_eq!(
                security.mechanism(),
                match name {
                    "NULL" => weida_zmtp::Mechanism::NULL,
                    "PLAIN" => weida_zmtp::Mechanism::PLAIN,
                    _ => weida_zmtp::Mechanism::CURVE,
                }
            );
        }
        assert_eq!(weida_zmq_security_as_server(9), -WEIDA_ZMQ_EINVAL);
        assert!(weida_zmq_security_mechanism(9).is_null());
    }

    #[test]
    fn the_table_is_readable_by_index_and_by_name() {
        assert_eq!(weida_zmq_option_count(), OPTIONS.len());
        let mut honoured = 0;
        let mut refused = 0;
        for (index, row) in OPTIONS.iter().enumerate() {
            let mut len = 0;
            // SAFETY: a writable length; the strings are static.
            let name = unsafe { weida_zmq_option_name(index, &mut len) };
            let name = unsafe { CStr::from_ptr(name) }.to_str().expect("UTF-8");
            assert_eq!(name, row.name);
            assert_eq!(len, name.len());
            let mut found = usize::MAX;
            // SAFETY: a C string and a writable out-parameter.
            assert_eq!(
                unsafe {
                    weida_zmq_option_find(CString::new(name).expect("no NUL").as_ptr(), &mut found)
                },
                1
            );
            assert_eq!(found, index);
            if weida_zmq_option_honoured(index) == 1 {
                honoured += 1;
                assert_eq!(weida_zmq_option_refusal_kind(index), -1);
                // SAFETY: static strings.
                assert!(!unsafe { weida_zmq_option_binding(index, null_mut()) }.is_null());
                assert!(unsafe { weida_zmq_option_refusal(index, null_mut()) }.is_null());
            } else {
                refused += 1;
                assert!(weida_zmq_option_refusal_kind(index) >= 0);
                // SAFETY: static strings.
                assert!(unsafe { weida_zmq_option_binding(index, null_mut()) }.is_null());
                assert!(!unsafe { weida_zmq_option_refusal(index, null_mut()) }.is_null());
            }
        }
        assert_eq!(honoured + refused, OPTIONS.len());
        assert!(
            honoured > 0 && refused > 0,
            "{honoured} honoured, {refused} refused"
        );
        assert_eq!(weida_zmq_option_honoured(OPTIONS.len()), -1);
        assert_eq!(weida_zmq_option_scope(OPTIONS.len()), -1);
        // SAFETY: a C string and a writable out-parameter.
        unsafe {
            let mut index = 0;
            assert_eq!(
                weida_zmq_option_find(c"ZMQ_NO_SUCH".as_ptr(), &mut index),
                0
            );
            assert_eq!(weida_zmq_option_find(c"ZMQ_SNDHWM".as_ptr(), &mut index), 1);
            assert_eq!(weida_zmq_option_scope(index), WEIDA_ZMQ_SCOPE_SOCKET);
            assert_eq!(
                weida_zmq_option_find(c"ZMQ_MAX_SOCKETS".as_ptr(), &mut index),
                1
            );
            assert_eq!(weida_zmq_option_scope(index), WEIDA_ZMQ_SCOPE_CONTEXT);
        }
    }

    #[test]
    fn a_refused_option_answers_with_its_reason_and_an_honoured_one_with_its_binding() {
        // SAFETY: C strings and writable out-parameters.
        unsafe {
            let mut binding = null();
            let mut len = 0;
            assert_eq!(
                weida_zmq_option_honoured_binding(c"ZMQ_SNDHWM".as_ptr(), &mut binding, &mut len),
                0
            );
            assert!(!binding.is_null() && len > 0);
            assert_eq!(
                weida_zmq_option_honoured_binding(
                    c"ZMQ_IO_THREADS".as_ptr(),
                    &mut binding,
                    null_mut()
                ),
                -WEIDA_ZMQ_EINVALID_VALUE,
                "refused: replaced by a runtime construct"
            );
            let message = CStr::from_ptr(weida_c_core::last_error_message())
                .to_str()
                .expect("UTF-8");
            assert!(message.contains("ZMQ_IO_THREADS"), "{message}");
            assert_eq!(
                weida_zmq_option_honoured_binding(
                    c"ZMQ_NO_SUCH".as_ptr(),
                    &mut binding,
                    null_mut()
                ),
                -WEIDA_ZMQ_EINVALID_VALUE
            );
        }
    }
}
