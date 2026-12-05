//! `Peer`, a snapshot of one connection of a socket, and the list
//! `connections` hands out (docs/c/zmq.md, "Peers").

use std::ffi::{c_char, c_int};
use std::sync::Arc;

use weida_c_core::{
    CText, borrow, guard, guard_or, guard_ptr, guard_void, into_handle, out_ptr, release, share,
    text_out, write_out,
};
use weida_zmq_rs::Peer;

use crate::endpoint::weida_zmq_endpoint;
use crate::subscriptions::{share_table, weida_zmq_subscriptions};

/// A snapshot of one peer of a socket (`Peer`), read only: whether a
/// connection is up, how often it was tried, what the peer announced, what a
/// ZAP handler said about it and what the kernel says about a local one. A
/// snapshot: it does not change as the connection does, except the table
/// `weida_zmq_peer_subscriptions` shares.
pub struct weida_zmq_peer {
    peer: Peer,
    user_id: Option<CText>,
}

impl weida_zmq_peer {
    pub(crate) fn new(peer: Peer) -> weida_zmq_peer {
        weida_zmq_peer {
            user_id: peer.user_id.as_ref().map(|id| CText::new(id.as_str())),
            peer,
        }
    }
}

/// `Peer::id`: which peer of this socket, a number that is never reused by
/// the socket. 0 for NULL.
///
/// # Safety
///
/// `p` is NULL or a live peer.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_peer_id(p: *const weida_zmq_peer) -> u64 {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || unsafe { borrow(p) }.map_or(0, |p| p.peer.id.get()))
}

/// `Peer::connected`: 1 when a connection was up when the snapshot was
/// taken, 0 otherwise and for NULL.
///
/// # Safety
///
/// `p` is NULL or a live peer.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_peer_connected(p: *const weida_zmq_peer) -> c_int {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || {
        unsafe { borrow(p) }.map_or(0, |p| c_int::from(p.peer.connected))
    })
}

/// `Peer::attempts`: connect attempts made for this peer, which is how a
/// reconnect loop shows without a monitor. 0 for NULL.
///
/// # Safety
///
/// `p` is NULL or a live peer.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_peer_attempts(p: *const weida_zmq_peer) -> u64 {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || unsafe { borrow(p) }.map_or(0, |p| p.peer.attempts))
}

/// `Peer::announced`: 1 when the peer completed its handshake, which is when
/// `weida_zmq_peer_identity` means anything; 0 otherwise and for NULL.
///
/// # Safety
///
/// `p` is NULL or a live peer.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_peer_announced(p: *const weida_zmq_peer) -> c_int {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || {
        unsafe { borrow(p) }.map_or(0, |p| c_int::from(p.peer.announced))
    })
}

/// `Peer::endpoint`: the endpoint this socket dialled for the peer. Returns 1
/// and writes a new endpoint handle to `out`, or returns 0 for a peer that
/// arrived on a bound endpoint, which has no address of its own that means
/// anything to a dialler.
///
/// # Safety
///
/// `p` is NULL or a live peer; `out` is NULL or writable. Release the result
/// with `weida_zmq_endpoint_drop`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_peer_endpoint(
    p: *const weida_zmq_peer,
    out: *mut *mut weida_zmq_endpoint,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let p = unsafe { borrow(p) }?;
        let Some(endpoint) = p.peer.endpoint.clone() else {
            return Ok(0);
        };
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, into_handle(weida_zmq_endpoint::new(endpoint))) };
        Ok(1)
    })
}

/// `Peer::identity`: the routing id the peer announced in its `READY`, with
/// its length in `len_out` (NULL allowed); NULL when it announced none. Valid
/// until the peer is dropped.
///
/// # Safety
///
/// `p` is NULL or a live peer; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_peer_identity(
    p: *const weida_zmq_peer,
    len_out: *mut usize,
) -> *const u8 {
    guard_ptr(|| {
        // SAFETY: forwarded from this function's contract.
        let Ok(p) = (unsafe { borrow(p) }) else {
            return std::ptr::null();
        };
        let Some(identity) = &p.peer.identity else {
            return std::ptr::null();
        };
        if !len_out.is_null() {
            // SAFETY: a non-NULL `len_out` is writable by the contract.
            unsafe { len_out.write(identity.len()) };
        }
        identity.as_bytes().as_ptr()
    })
}

/// `Peer::user_id`: the user id a ZAP handler returned for this connection,
/// as text with its length in `len_out` (NULL allowed); NULL when no handler
/// named one. A string a handler chose and nothing more: it is no weida
/// identity. Valid until the peer is dropped.
///
/// # Safety
///
/// `p` is NULL or a live peer; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_peer_user_id(
    p: *const weida_zmq_peer,
    len_out: *mut usize,
) -> *const c_char {
    guard_ptr(|| {
        // SAFETY: forwarded from this function's contract.
        let Ok(p) = (unsafe { borrow(p) }) else {
            return std::ptr::null();
        };
        // SAFETY: `len_out` is NULL or writable by the contract; the text
        // lives as long as the peer.
        unsafe { text_out(p.user_id.as_ref(), len_out) }
    })
}

/// `Peer::credentials`: what the kernel attributes to a local (`ipc://`)
/// peer, captured when the connection was made. Returns 1 and writes the
/// user id, the group id and the process id (-1 where the platform reports
/// none, as macOS does; a PID is an observation only, never to authorize on),
/// or returns 0 for a peer with no kernel credentials (TCP, inproc).
///
/// # Safety
///
/// `p` is NULL or a live peer; the outs are NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_peer_credentials(
    p: *const weida_zmq_peer,
    out_uid: *mut u32,
    out_gid: *mut u32,
    out_pid: *mut i64,
) -> c_int {
    guard(|| {
        let (out_uid, out_gid, out_pid) = (out_ptr(out_uid)?, out_ptr(out_gid)?, out_ptr(out_pid)?);
        // SAFETY: forwarded from this function's contract.
        let p = unsafe { borrow(p) }?;
        let Some(principal) = p.peer.credentials else {
            return Ok(0);
        };
        // SAFETY: the three passed `out_ptr`.
        unsafe {
            write_out(out_uid, principal.uid);
            write_out(out_gid, principal.gid);
            write_out(out_pid, principal.pid.map_or(-1, i64::from));
        }
        Ok(1)
    })
}

/// `Peer::subscriptions`: the peer's subscription table, which a publisher
/// matches messages against. The handle shares the live table of the
/// connection.
///
/// # Safety
///
/// `p` is NULL or a live peer; `out` is NULL or writable. Release the result
/// with `weida_zmq_subscriptions_drop`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_peer_subscriptions(
    p: *const weida_zmq_peer,
    out: *mut *mut weida_zmq_subscriptions,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let p = unsafe { borrow(p) }?;
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, share_table(&p.peer.subscriptions)) };
        Ok(0)
    })
}

/// Releases a peer. NULL does nothing.
///
/// # Safety
///
/// `p` is NULL or a live peer, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_peer_drop(p: *mut weida_zmq_peer) {
    // SAFETY: forwarded from this function's contract.
    guard_void(|| drop(unsafe { release(p) }));
}

/// Every connection a socket has, connected or not, as a snapshot
/// (`connections`), read only.
pub struct weida_zmq_peers {
    peers: Vec<Arc<weida_zmq_peer>>,
}

impl weida_zmq_peers {
    pub(crate) fn new(peers: Vec<Peer>) -> weida_zmq_peers {
        weida_zmq_peers {
            peers: peers
                .into_iter()
                .map(|peer| Arc::new(weida_zmq_peer::new(peer)))
                .collect(),
        }
    }
}

/// How many peers the list has; 0 for NULL.
///
/// # Safety
///
/// `l` is NULL or a live list.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_peers_len(l: *const weida_zmq_peers) -> usize {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || unsafe { borrow(l) }.map_or(0, |l| l.peers.len()))
}

/// The `index`th peer as a handle of its own, which outlives the list
/// (`-WEIDA_ZMQ_EINVAL` past the end).
///
/// # Safety
///
/// `l` is NULL or a live list; `out` is NULL or writable. Release the result
/// with `weida_zmq_peer_drop`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_peers_at(
    l: *const weida_zmq_peers,
    index: usize,
    out: *mut *mut weida_zmq_peer,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let l = unsafe { borrow(l) }?;
        let peer = l
            .peers
            .get(index)
            .ok_or_else(weida_c_core::value::out_of_range)?;
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, share(Arc::clone(peer))) };
        Ok(0)
    })
}

/// Releases a list. NULL does nothing.
///
/// # Safety
///
/// `l` is NULL or a live list, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_peers_drop(l: *mut weida_zmq_peers) {
    // SAFETY: forwarded from this function's contract.
    guard_void(|| drop(unsafe { release(l) }));
}
