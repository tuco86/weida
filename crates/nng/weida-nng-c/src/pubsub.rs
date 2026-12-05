//! PUB and SUB: broadcast with the filter at the receiver
//! (docs/c/nng.md, "Publish and subscribe").

use std::ffi::{c_char, c_int};
use std::sync::Arc;

use crate::context::weida_nng_context;
use crate::endpoint::{weida_nng_dialer, weida_nng_listener};
use crate::error::{Nng, fail};
use crate::message::weida_nng_message;
use crate::op::{Op, op_drop, op_fd};
use crate::options::{weida_nng_endpoint_options, weida_nng_socket_options};
use crate::pipe::{weida_nng_pipe_infos, weida_nng_pipe_queue};
use crate::socket::{self, Handle, OpHandle, Receiver};
use weida_c_core::{
    AsOp, Reactor, borrow, bytes, guard, guard_or, guard_ptr, guard_void, into_handle, out_ptr,
    release, write_out,
};
use weida_nng_rs::{Dialer, Listener, Message, PubSocket, SubSocket};

/// A PUB socket (`PubSocket`): send only, to every connected subscriber, best effort. Usable from any thread (R5).
pub struct weida_nng_pub_socket {
    socket: PubSocket,
    reactor: Reactor,
}

impl Handle for weida_nng_pub_socket {
    type Inner = PubSocket;
    fn inner(&self) -> &PubSocket {
        &self.socket
    }
    fn reactor(&self) -> &Reactor {
        &self.reactor
    }
}

/// Creates a PUB socket on `ctx` (`PubSocket::new`, `PubSocket::with_options`).
/// `options` NULL is the defaults; they are validated here, for this protocol,
/// by the Rust library: `-WEIDA_NNG_EINVALID_VALUE` for a value it refuses and
/// `-WEIDA_NNG_ENOTSUP` for an option that means nothing for PUB
/// (docs/c/nng.md, "Options"). `-WEIDA_NNG_ENOFILES` when the context already
/// holds its ceiling of sockets, `-WEIDA_NNG_EOBJECT_CLOSED` once it is shut
/// down. Release the socket with `weida_nng_pub_socket_drop`.
///
/// # Safety
///
/// `ctx` is NULL or a live context; `options` is NULL or live options; `out`
/// is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_pub_socket_new(
    ctx: *const weida_nng_context,
    options: *const weida_nng_socket_options,
    out: *mut *mut weida_nng_pub_socket,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe {
        socket::open(
            ctx,
            options,
            out,
            PubSocket::with_options,
            |reactor, socket| weida_nng_pub_socket { reactor, socket },
        )
    }
}

/// The pending `PubSocket::dial` or `PubSocket::dial_with`.
pub struct weida_nng_pub_socket_dial_op {
    op: Arc<Op<Dialer>>,
    _reactor: Reactor,
}

impl AsOp for weida_nng_pub_socket_dial_op {
    type Output = Dialer;
    type Lib = Nng;
    fn op(&self) -> &Op<Dialer> {
        &self.op
    }
}

impl OpHandle<Dialer> for weida_nng_pub_socket_dial_op {
    fn started(op: Arc<Op<Dialer>>, reactor: Reactor) -> Self {
        weida_nng_pub_socket_dial_op {
            op,
            _reactor: reactor,
        }
    }
}

/// Dials `url` (`PubSocket::dial`, `nng_dial`): the dial runs as the op written to
/// `out` and finishes once the peer's protocol header has arrived. A refused
/// first connection is the op's failure and no retry starts; once a pipe has
/// existed the dialler redials it whenever it closes. Release the op with
/// `weida_nng_pub_socket_dial_op_drop`.
///
/// # Safety
///
/// `h` is NULL or a live socket; `url` is NULL or a NUL-terminated string;
/// `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_pub_socket_dial(
    h: *const weida_nng_pub_socket,
    url: *const c_char,
    out: *mut *mut weida_nng_pub_socket_dial_op,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { socket::dial(h, url, std::ptr::null(), out) }
}

/// Dials `url` under this endpoint's own options (`PubSocket::dial_with`); NULL
/// `options` is `weida_nng_pub_socket_dial`.
///
/// # Safety
///
/// `h` is NULL or a live socket; `url` is NULL or a NUL-terminated string;
/// `options` is NULL or live endpoint options; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_pub_socket_dial_with(
    h: *const weida_nng_pub_socket,
    url: *const c_char,
    options: *const weida_nng_endpoint_options,
    out: *mut *mut weida_nng_pub_socket_dial_op,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { socket::dial(h, url, options, out) }
}

/// The readiness descriptor of a dial op.
///
/// # Safety
///
/// `op` is NULL or a live dial op; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_pub_socket_dial_op_fd(
    op: *const weida_nng_pub_socket_dial_op,
    out: *mut i64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_fd(op, out) }
}

/// Waits up to `timeout_ms` (R4) for the dial and writes the dialler to
/// `out`; release it with `weida_nng_dialer_drop`. The dial fails with
/// `-WEIDA_NNG_ECONNREFUSED` when nothing listens, `-WEIDA_NNG_EADDRINVAL`
/// or `-WEIDA_NNG_ENOTSUP` for a URL the library refuses,
/// `-WEIDA_NNG_EPROTO` for a peer whose protocol may not pair with this
/// socket's, `-WEIDA_NNG_EPEERAUTH` for a TLS peer that failed verification,
/// `-WEIDA_NNG_ETIMEDOUT` past the handshake timeout.
///
/// # Safety
///
/// `op` is NULL or a live dial op; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_pub_socket_dial_op_wait(
    op: *const weida_nng_pub_socket_dial_op,
    timeout_ms: i64,
    out: *mut *mut weida_nng_dialer,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { socket::dialer_wait(op, timeout_ms, out) }
}

/// Releases a dial op; one unfinished is aborted. NULL does nothing.
///
/// # Safety
///
/// `op` is NULL or a live dial op, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_pub_socket_dial_op_drop(op: *mut weida_nng_pub_socket_dial_op) {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_drop(op) }
}

/// The pending `PubSocket::listen` or `PubSocket::listen_with`.
pub struct weida_nng_pub_socket_listen_op {
    op: Arc<Op<Listener>>,
    _reactor: Reactor,
}

impl AsOp for weida_nng_pub_socket_listen_op {
    type Output = Listener;
    type Lib = Nng;
    fn op(&self) -> &Op<Listener> {
        &self.op
    }
}

impl OpHandle<Listener> for weida_nng_pub_socket_listen_op {
    fn started(op: Arc<Op<Listener>>, reactor: Reactor) -> Self {
        weida_nng_pub_socket_listen_op {
            op,
            _reactor: reactor,
        }
    }
}

/// Listens on `url` and accepts automatically (`PubSocket::listen`, `nng_listen`):
/// the bind runs as the op written to `out`. Release the op with
/// `weida_nng_pub_socket_listen_op_drop`.
///
/// # Safety
///
/// `h` is NULL or a live socket; `url` is NULL or a NUL-terminated string;
/// `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_pub_socket_listen(
    h: *const weida_nng_pub_socket,
    url: *const c_char,
    out: *mut *mut weida_nng_pub_socket_listen_op,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { socket::listen(h, url, std::ptr::null(), out) }
}

/// Listens on `url` under this endpoint's own options (`PubSocket::listen_with`),
/// which is where a per-listener `recv_max_size` goes; NULL `options` is
/// `weida_nng_pub_socket_listen`.
///
/// # Safety
///
/// `h` is NULL or a live socket; `url` is NULL or a NUL-terminated string;
/// `options` is NULL or live endpoint options; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_pub_socket_listen_with(
    h: *const weida_nng_pub_socket,
    url: *const c_char,
    options: *const weida_nng_endpoint_options,
    out: *mut *mut weida_nng_pub_socket_listen_op,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { socket::listen(h, url, options, out) }
}

/// The readiness descriptor of a listen op.
///
/// # Safety
///
/// `op` is NULL or a live listen op; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_pub_socket_listen_op_fd(
    op: *const weida_nng_pub_socket_listen_op,
    out: *mut i64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_fd(op, out) }
}

/// Waits up to `timeout_ms` (R4) for the listen and writes the listener to
/// `out`; release it with `weida_nng_listener_drop`. Its URL is the endpoint
/// actually bound, the only way to learn the port behind a wildcard. Fails
/// with `-WEIDA_NNG_EADDRINUSE` for an address already bound,
/// `-WEIDA_NNG_EADDRINVAL` or `-WEIDA_NNG_ENOTSUP` for a URL the library
/// refuses, `-WEIDA_NNG_EINVALID_VALUE` for a TLS listener whose
/// configuration the library refuses.
///
/// # Safety
///
/// `op` is NULL or a live listen op; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_pub_socket_listen_op_wait(
    op: *const weida_nng_pub_socket_listen_op,
    timeout_ms: i64,
    out: *mut *mut weida_nng_listener,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { socket::listener_wait(op, timeout_ms, out) }
}

/// Releases a listen op; one unfinished is aborted. NULL does nothing.
///
/// # Safety
///
/// `op` is NULL or a live listen op, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_pub_socket_listen_op_drop(
    op: *mut weida_nng_pub_socket_listen_op,
) {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_drop(op) }
}

/// Dials `url` without waiting (`PubSocket::dial_nonblocking`,
/// `NNG_FLAG_NONBLOCK`): the dialler exists at once and the pipe appears
/// whenever the peer does, retrying with the reconnect backoff. Release the
/// dialler with `weida_nng_dialer_drop`.
///
/// # Safety
///
/// `h` is NULL or a live socket; `url` is NULL or a NUL-terminated string;
/// `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_pub_socket_dial_nonblocking(
    h: *const weida_nng_pub_socket,
    url: *const c_char,
    out: *mut *mut weida_nng_dialer,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { socket::dial_nonblocking(h, url, out) }
}

/// Installs the queue the socket's pipe events arrive in (`PubSocket::notify`,
/// `nng_pipe_notify`), replacing any installed before; NULL removes the
/// gate and accepts every pipe. See `weida_nng_pipe_queue`: an `AddPre`
/// event waits for its answer.
///
/// # Safety
///
/// `h` is NULL or a live socket; `queue` is NULL or a live queue.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_pub_socket_notify(
    h: *const weida_nng_pub_socket,
    queue: *const weida_nng_pipe_queue,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { socket::notify(h, queue) }
}

/// The pipes the socket holds right now (`PubSocket::pipe_count`); 0 for NULL.
///
/// # Safety
///
/// `h` is NULL or a live socket.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_pub_socket_pipe_count(h: *const weida_nng_pub_socket) -> usize {
    // SAFETY: forwarded from this function's contract.
    unsafe { socket::pipe_count(h) }
}

/// What the socket knows about each of its pipes (`PubSocket::pipe_infos`), as a
/// read-only snapshot in id order. Release it with
/// `weida_nng_pipe_infos_drop`.
///
/// # Safety
///
/// `h` is NULL or a live socket; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_pub_socket_pipe_infos(
    h: *const weida_nng_pub_socket,
    out: *mut *mut weida_nng_pipe_infos,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { socket::pipe_infos(h, out) }
}

/// What the socket speaks (`PubSocket::protocol`): `WEIDA_NNG_PROTOCOL_PUB`; -1 for
/// NULL.
///
/// # Safety
///
/// `h` is NULL or a live socket.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_pub_socket_protocol(h: *const weida_nng_pub_socket) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { socket::protocol(h) }
}

/// A copy of the options the socket runs under (`PubSocket::options`); release
/// it with `weida_nng_socket_options_drop`.
///
/// # Safety
///
/// `h` is NULL or a live socket; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_pub_socket_options(
    h: *const weida_nng_pub_socket,
    out: *mut *mut weida_nng_socket_options,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { socket::options(h, out) }
}

/// Stops dialling and accepting and destroys every pipe, discarding what is
/// queued (`PubSocket::close`, `nng_close`). The handle stays valid until it is
/// dropped; every wait on the socket then ends with
/// `-WEIDA_NNG_EOBJECT_CLOSED`.
///
/// # Safety
///
/// `h` is NULL or a live socket.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_pub_socket_close(h: *const weida_nng_pub_socket) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { socket::close(h) }
}

/// Releases the caller's reference to the socket. Like `PubSocket` itself, the
/// socket closes once the last reference is gone, **after** the messages
/// already queued for each peer have been written; `_close` discards them
/// instead. A wait on the handle returns `-WEIDA_NNG_ECLOSED`. NULL does
/// nothing.
///
/// # Safety
///
/// `h` is NULL or a live socket, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_pub_socket_drop(h: *mut weida_nng_pub_socket) {
    // SAFETY: forwarded from this function's contract.
    guard_void(|| {
        if let Some(h) = unsafe { release(h) } {
            drop(h);
        }
    });
}

/// Offers `data` to every connected subscriber (`PubSocket::send`). Never
/// waits and never fails for a subscriber that cannot take its copy: PUB
/// broadcasts best effort and a lost copy is the subscriber's loss. The data
/// is copied. `*out_queued` receives how many copies were queued and
/// `*out_dropped` how many were dropped, the only trace a dropped copy
/// leaves. `-WEIDA_NNG_EOBJECT_CLOSED` once the socket is closed.
///
/// # Safety
///
/// `h` is NULL or a live socket; `data` is NULL or `len` readable bytes;
/// `out_queued` and `out_dropped` are NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_pub_socket_send(
    h: *const weida_nng_pub_socket,
    data: *const u8,
    len: usize,
    out_queued: *mut usize,
    out_dropped: *mut usize,
) -> c_int {
    guard(|| {
        let (out_queued, out_dropped) = (out_ptr(out_queued)?, out_ptr(out_dropped)?);
        // SAFETY: forwarded from this function's contract.
        let (h, body) = unsafe { (borrow(h)?, bytes(data, len)?.to_vec()) };
        let broadcast = h.socket.send(body).map_err(fail)?;
        // SAFETY: both passed `out_ptr`.
        unsafe { socket::write_broadcast(out_queued, out_dropped, broadcast) };
        Ok(0)
    })
}

/// A SUB socket (`SubSocket`): receive only, filtered locally by byte prefix. Nothing is delivered until a prefix is added. Usable from any thread (R5).
pub struct weida_nng_sub_socket {
    socket: SubSocket,
    recv: Receiver<SubSocket, Message>,
    reactor: Reactor,
}

impl Handle for weida_nng_sub_socket {
    type Inner = SubSocket;
    fn inner(&self) -> &SubSocket {
        &self.socket
    }
    fn reactor(&self) -> &Reactor {
        &self.reactor
    }
}

/// Creates a SUB socket on `ctx` (`SubSocket::new`, `SubSocket::with_options`).
/// `options` NULL is the defaults; they are validated here, for this protocol,
/// by the Rust library: `-WEIDA_NNG_EINVALID_VALUE` for a value it refuses and
/// `-WEIDA_NNG_ENOTSUP` for an option that means nothing for SUB
/// (docs/c/nng.md, "Options"). `-WEIDA_NNG_ENOFILES` when the context already
/// holds its ceiling of sockets, `-WEIDA_NNG_EOBJECT_CLOSED` once it is shut
/// down. Release the socket with `weida_nng_sub_socket_drop`.
///
/// # Safety
///
/// `ctx` is NULL or a live context; `options` is NULL or live options; `out`
/// is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_sub_socket_new(
    ctx: *const weida_nng_context,
    options: *const weida_nng_socket_options,
    out: *mut *mut weida_nng_sub_socket,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe {
        socket::open(
            ctx,
            options,
            out,
            SubSocket::with_options,
            |reactor, socket| weida_nng_sub_socket {
                recv: socket::receiver(socket.clone()),
                reactor,
                socket,
            },
        )
    }
}

/// The pending `SubSocket::dial` or `SubSocket::dial_with`.
pub struct weida_nng_sub_socket_dial_op {
    op: Arc<Op<Dialer>>,
    _reactor: Reactor,
}

impl AsOp for weida_nng_sub_socket_dial_op {
    type Output = Dialer;
    type Lib = Nng;
    fn op(&self) -> &Op<Dialer> {
        &self.op
    }
}

impl OpHandle<Dialer> for weida_nng_sub_socket_dial_op {
    fn started(op: Arc<Op<Dialer>>, reactor: Reactor) -> Self {
        weida_nng_sub_socket_dial_op {
            op,
            _reactor: reactor,
        }
    }
}

/// Dials `url` (`SubSocket::dial`, `nng_dial`): the dial runs as the op written to
/// `out` and finishes once the peer's protocol header has arrived. A refused
/// first connection is the op's failure and no retry starts; once a pipe has
/// existed the dialler redials it whenever it closes. Release the op with
/// `weida_nng_sub_socket_dial_op_drop`.
///
/// # Safety
///
/// `h` is NULL or a live socket; `url` is NULL or a NUL-terminated string;
/// `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_sub_socket_dial(
    h: *const weida_nng_sub_socket,
    url: *const c_char,
    out: *mut *mut weida_nng_sub_socket_dial_op,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { socket::dial(h, url, std::ptr::null(), out) }
}

/// Dials `url` under this endpoint's own options (`SubSocket::dial_with`); NULL
/// `options` is `weida_nng_sub_socket_dial`.
///
/// # Safety
///
/// `h` is NULL or a live socket; `url` is NULL or a NUL-terminated string;
/// `options` is NULL or live endpoint options; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_sub_socket_dial_with(
    h: *const weida_nng_sub_socket,
    url: *const c_char,
    options: *const weida_nng_endpoint_options,
    out: *mut *mut weida_nng_sub_socket_dial_op,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { socket::dial(h, url, options, out) }
}

/// The readiness descriptor of a dial op.
///
/// # Safety
///
/// `op` is NULL or a live dial op; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_sub_socket_dial_op_fd(
    op: *const weida_nng_sub_socket_dial_op,
    out: *mut i64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_fd(op, out) }
}

/// Waits up to `timeout_ms` (R4) for the dial and writes the dialler to
/// `out`; release it with `weida_nng_dialer_drop`. The dial fails with
/// `-WEIDA_NNG_ECONNREFUSED` when nothing listens, `-WEIDA_NNG_EADDRINVAL`
/// or `-WEIDA_NNG_ENOTSUP` for a URL the library refuses,
/// `-WEIDA_NNG_EPROTO` for a peer whose protocol may not pair with this
/// socket's, `-WEIDA_NNG_EPEERAUTH` for a TLS peer that failed verification,
/// `-WEIDA_NNG_ETIMEDOUT` past the handshake timeout.
///
/// # Safety
///
/// `op` is NULL or a live dial op; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_sub_socket_dial_op_wait(
    op: *const weida_nng_sub_socket_dial_op,
    timeout_ms: i64,
    out: *mut *mut weida_nng_dialer,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { socket::dialer_wait(op, timeout_ms, out) }
}

/// Releases a dial op; one unfinished is aborted. NULL does nothing.
///
/// # Safety
///
/// `op` is NULL or a live dial op, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_sub_socket_dial_op_drop(op: *mut weida_nng_sub_socket_dial_op) {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_drop(op) }
}

/// The pending `SubSocket::listen` or `SubSocket::listen_with`.
pub struct weida_nng_sub_socket_listen_op {
    op: Arc<Op<Listener>>,
    _reactor: Reactor,
}

impl AsOp for weida_nng_sub_socket_listen_op {
    type Output = Listener;
    type Lib = Nng;
    fn op(&self) -> &Op<Listener> {
        &self.op
    }
}

impl OpHandle<Listener> for weida_nng_sub_socket_listen_op {
    fn started(op: Arc<Op<Listener>>, reactor: Reactor) -> Self {
        weida_nng_sub_socket_listen_op {
            op,
            _reactor: reactor,
        }
    }
}

/// Listens on `url` and accepts automatically (`SubSocket::listen`, `nng_listen`):
/// the bind runs as the op written to `out`. Release the op with
/// `weida_nng_sub_socket_listen_op_drop`.
///
/// # Safety
///
/// `h` is NULL or a live socket; `url` is NULL or a NUL-terminated string;
/// `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_sub_socket_listen(
    h: *const weida_nng_sub_socket,
    url: *const c_char,
    out: *mut *mut weida_nng_sub_socket_listen_op,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { socket::listen(h, url, std::ptr::null(), out) }
}

/// Listens on `url` under this endpoint's own options (`SubSocket::listen_with`),
/// which is where a per-listener `recv_max_size` goes; NULL `options` is
/// `weida_nng_sub_socket_listen`.
///
/// # Safety
///
/// `h` is NULL or a live socket; `url` is NULL or a NUL-terminated string;
/// `options` is NULL or live endpoint options; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_sub_socket_listen_with(
    h: *const weida_nng_sub_socket,
    url: *const c_char,
    options: *const weida_nng_endpoint_options,
    out: *mut *mut weida_nng_sub_socket_listen_op,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { socket::listen(h, url, options, out) }
}

/// The readiness descriptor of a listen op.
///
/// # Safety
///
/// `op` is NULL or a live listen op; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_sub_socket_listen_op_fd(
    op: *const weida_nng_sub_socket_listen_op,
    out: *mut i64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_fd(op, out) }
}

/// Waits up to `timeout_ms` (R4) for the listen and writes the listener to
/// `out`; release it with `weida_nng_listener_drop`. Its URL is the endpoint
/// actually bound, the only way to learn the port behind a wildcard. Fails
/// with `-WEIDA_NNG_EADDRINUSE` for an address already bound,
/// `-WEIDA_NNG_EADDRINVAL` or `-WEIDA_NNG_ENOTSUP` for a URL the library
/// refuses, `-WEIDA_NNG_EINVALID_VALUE` for a TLS listener whose
/// configuration the library refuses.
///
/// # Safety
///
/// `op` is NULL or a live listen op; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_sub_socket_listen_op_wait(
    op: *const weida_nng_sub_socket_listen_op,
    timeout_ms: i64,
    out: *mut *mut weida_nng_listener,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { socket::listener_wait(op, timeout_ms, out) }
}

/// Releases a listen op; one unfinished is aborted. NULL does nothing.
///
/// # Safety
///
/// `op` is NULL or a live listen op, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_sub_socket_listen_op_drop(
    op: *mut weida_nng_sub_socket_listen_op,
) {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_drop(op) }
}

/// Dials `url` without waiting (`SubSocket::dial_nonblocking`,
/// `NNG_FLAG_NONBLOCK`): the dialler exists at once and the pipe appears
/// whenever the peer does, retrying with the reconnect backoff. Release the
/// dialler with `weida_nng_dialer_drop`.
///
/// # Safety
///
/// `h` is NULL or a live socket; `url` is NULL or a NUL-terminated string;
/// `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_sub_socket_dial_nonblocking(
    h: *const weida_nng_sub_socket,
    url: *const c_char,
    out: *mut *mut weida_nng_dialer,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { socket::dial_nonblocking(h, url, out) }
}

/// Installs the queue the socket's pipe events arrive in (`SubSocket::notify`,
/// `nng_pipe_notify`), replacing any installed before; NULL removes the
/// gate and accepts every pipe. See `weida_nng_pipe_queue`: an `AddPre`
/// event waits for its answer.
///
/// # Safety
///
/// `h` is NULL or a live socket; `queue` is NULL or a live queue.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_sub_socket_notify(
    h: *const weida_nng_sub_socket,
    queue: *const weida_nng_pipe_queue,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { socket::notify(h, queue) }
}

/// The pipes the socket holds right now (`SubSocket::pipe_count`); 0 for NULL.
///
/// # Safety
///
/// `h` is NULL or a live socket.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_sub_socket_pipe_count(h: *const weida_nng_sub_socket) -> usize {
    // SAFETY: forwarded from this function's contract.
    unsafe { socket::pipe_count(h) }
}

/// What the socket knows about each of its pipes (`SubSocket::pipe_infos`), as a
/// read-only snapshot in id order. Release it with
/// `weida_nng_pipe_infos_drop`.
///
/// # Safety
///
/// `h` is NULL or a live socket; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_sub_socket_pipe_infos(
    h: *const weida_nng_sub_socket,
    out: *mut *mut weida_nng_pipe_infos,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { socket::pipe_infos(h, out) }
}

/// What the socket speaks (`SubSocket::protocol`): `WEIDA_NNG_PROTOCOL_SUB`; -1 for
/// NULL.
///
/// # Safety
///
/// `h` is NULL or a live socket.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_sub_socket_protocol(h: *const weida_nng_sub_socket) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { socket::protocol(h) }
}

/// A copy of the options the socket runs under (`SubSocket::options`); release
/// it with `weida_nng_socket_options_drop`.
///
/// # Safety
///
/// `h` is NULL or a live socket; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_sub_socket_options(
    h: *const weida_nng_sub_socket,
    out: *mut *mut weida_nng_socket_options,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { socket::options(h, out) }
}

/// Stops dialling and accepting and destroys every pipe, discarding what is
/// queued (`SubSocket::close`, `nng_close`). The handle stays valid until it is
/// dropped; every wait on the socket then ends with
/// `-WEIDA_NNG_EOBJECT_CLOSED`.
///
/// # Safety
///
/// `h` is NULL or a live socket.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_sub_socket_close(h: *const weida_nng_sub_socket) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { socket::close(h) }
}

/// Releases the caller's reference to the socket. Like `SubSocket` itself, the
/// socket closes once the last reference is gone, **after** the messages
/// already queued for each peer have been written; `_close` discards them
/// instead. A wait on the handle returns `-WEIDA_NNG_ECLOSED`. NULL does
/// nothing.
///
/// # Safety
///
/// `h` is NULL or a live socket, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_sub_socket_drop(h: *mut weida_nng_sub_socket) {
    // SAFETY: forwarded from this function's contract.
    guard_void(|| {
        if let Some(h) = unsafe { release(h) } {
            drop(h.recv.close());
        }
    });
}

/// Takes the next message (try, R3a; `SubSocket::recv`) within `timeout_ms` (R4) and
/// writes it to `out`. A take that gives up (`-WEIDA_NNG_EAGAIN`)
/// or is interrupted stays in flight: the next call resumes it and nothing it
/// received is lost. `-WEIDA_NNG_ETIMEDOUT` when `recv_timeout` ran out,
/// `-WEIDA_NNG_EOBJECT_CLOSED` once the socket was closed,
/// `-WEIDA_NNG_ECLOSED` once the handle was dropped. Concurrent callers
/// serialise on the handle (R5). Release the message with
/// `weida_nng_message_drop`.
///
/// # Safety
///
/// `h` is NULL or a live socket; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_sub_socket_recv(
    h: *const weida_nng_sub_socket,
    timeout_ms: i64,
    out: *mut *mut weida_nng_message,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let h = unsafe { borrow(h) }?;
        let taken = socket::take(&h.recv, timeout_ms, |socket| {
            Box::pin(async move {
                let taken = socket.recv().await;
                (socket, taken)
            })
        })?;
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, weida_nng_message::handle(taken)) };
        Ok(0)
    })
}

/// The readiness descriptor of `weida_nng_sub_socket_recv` (R11): readable
/// from a wake until a try returns `-WEIDA_NNG_EAGAIN`. It is raised once
/// when first asked for, so a message that arrived before the first try is
/// not missed: that first try may find nothing, which R11 allows.
///
/// # Safety
///
/// `h` is NULL or a live socket; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_sub_socket_recv_fd(
    h: *const weida_nng_sub_socket,
    out: *mut i64,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let h = unsafe { borrow(h) }?;
        // SAFETY: forwarded from this function's contract.
        unsafe { socket::receiver_fd(&h.recv, out) }
    })
}

/// `NNG_OPT_SUB_SUBSCRIBE` (`SubSocket::subscribe`): admits every publication
/// whose body begins with the `len` bytes at `prefix`; NULL with `len == 0`
/// and an empty prefix admit everything. A prefix already held changes
/// nothing and is not an error: SP has no subscription on the wire to count.
///
/// # Safety
///
/// `h` is NULL or a live socket; `prefix` is NULL or `len` readable bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_sub_socket_subscribe(
    h: *const weida_nng_sub_socket,
    prefix: *const u8,
    len: usize,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let (h, prefix) = unsafe { (borrow(h)?, bytes(prefix, len)?.to_vec()) };
        h.socket.subscribe(prefix);
        Ok(0)
    })
}

/// `NNG_OPT_SUB_UNSUBSCRIBE` (`SubSocket::unsubscribe`): stops admitting
/// `prefix`. `-WEIDA_NNG_ENOENT` for a prefix the socket does not hold.
///
/// # Safety
///
/// `h` is NULL or a live socket; `prefix` is NULL or `len` readable bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_sub_socket_unsubscribe(
    h: *const weida_nng_sub_socket,
    prefix: *const u8,
    len: usize,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let (h, prefix) = unsafe { (borrow(h)?, bytes(prefix, len)?) };
        h.socket.unsubscribe(prefix).map_err(fail)?;
        Ok(0)
    })
}

/// The prefixes the socket currently admits (`SubSocket::subscriptions`), as
/// a read-only snapshot in the order they were added. Release it with
/// `weida_nng_subscriptions_drop`.
///
/// # Safety
///
/// `h` is NULL or a live socket; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_sub_socket_subscriptions(
    h: *const weida_nng_sub_socket,
    out: *mut *mut weida_nng_subscriptions,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let prefixes = unsafe { borrow(h) }?.socket.subscriptions();
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, into_handle(weida_nng_subscriptions { prefixes })) };
        Ok(0)
    })
}

/// Publications the socket was sent and threw away because no subscription
/// matched (`SubSocket::discarded`): the cost of receiver-side filtering. 0
/// for NULL.
///
/// # Safety
///
/// `h` is NULL or a live socket.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_sub_socket_discarded(h: *const weida_nng_sub_socket) -> u64 {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || {
        unsafe { borrow(h) }.map_or(0, |h| h.socket.discarded())
    })
}

/// The prefixes of a SUB socket at one moment (`SubSocket::subscriptions`),
/// read only.
pub struct weida_nng_subscriptions {
    prefixes: Vec<Vec<u8>>,
}

/// How many prefixes the snapshot holds; 0 for NULL.
///
/// # Safety
///
/// `l` is NULL or a live snapshot.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_subscriptions_len(l: *const weida_nng_subscriptions) -> usize {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || unsafe { borrow(l) }.map_or(0, |l| l.prefixes.len()))
}

/// The `i`th prefix: the bytes, `*len_out` (NULL allowed) of them, valid until
/// the snapshot is dropped. An empty prefix is a non-NULL pointer with length
/// 0; NULL past the end.
///
/// # Safety
///
/// `l` is NULL or a live snapshot; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_subscriptions_at(
    l: *const weida_nng_subscriptions,
    i: usize,
    len_out: *mut usize,
) -> *const u8 {
    guard_ptr(|| {
        // SAFETY: forwarded from this function's contract.
        let Ok(l) = (unsafe { borrow(l) }) else {
            return std::ptr::null();
        };
        let Some(prefix) = l.prefixes.get(i) else {
            return std::ptr::null();
        };
        if !len_out.is_null() {
            // SAFETY: by this function's contract a non-NULL `len_out` is
            // writable.
            unsafe { len_out.write(prefix.len()) };
        }
        // The prefix lives in the snapshot, which outlives this call as long
        // as the caller's reference does.
        prefix.as_ptr()
    })
}

/// Releases a snapshot. NULL does nothing.
///
/// # Safety
///
/// `l` is NULL or a live snapshot, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_subscriptions_drop(l: *mut weida_nng_subscriptions) {
    // SAFETY: forwarded from this function's contract.
    guard_void(|| drop(unsafe { release(l) }));
}

#[cfg(test)]
mod pub_tests {
    use super::*;
    use crate::context::{weida_nng_context_drop, weida_nng_context_socket_count};
    use crate::error::{
        WEIDA_NNG_EADDRINUSE, WEIDA_NNG_EADDRINVAL, WEIDA_NNG_EINVALID_VALUE, WEIDA_NNG_ENOTSUP,
        WEIDA_NNG_EOBJECT_CLOSED,
    };
    use crate::machinery::{WEIDA_NNG_EAGAIN, WEIDA_NNG_EINVAL};
    use crate::options::{
        weida_nng_socket_options_drop, weida_nng_socket_options_new,
        weida_nng_socket_options_recv_max_size, weida_nng_socket_options_set_max_pipes,
        weida_nng_socket_options_set_recv_depth,
    };
    use crate::pipe::{weida_nng_pipe_infos_drop, weida_nng_pipe_infos_len};
    use crate::testing::{context, ok, settle};
    use crate::values::WEIDA_NNG_PROTOCOL_PUB;
    use std::ptr::{null, null_mut};

    #[test]
    fn a_socket_is_made_on_a_context_and_reports_what_it_speaks() {
        let ctx = context();
        let (mut h, mut infos, mut options) = (null_mut(), null_mut(), null_mut());
        // SAFETY: live handles and writable out-parameters throughout.
        unsafe {
            ok(weida_nng_pub_socket_new(ctx, null(), &mut h));
            assert_eq!(weida_nng_context_socket_count(ctx), 1);
            assert_eq!(weida_nng_pub_socket_protocol(h), WEIDA_NNG_PROTOCOL_PUB);
            assert_eq!(weida_nng_pub_socket_pipe_count(h), 0);
            ok(weida_nng_pub_socket_pipe_infos(h, &mut infos));
            assert_eq!(weida_nng_pipe_infos_len(infos), 0);
            weida_nng_pipe_infos_drop(infos);
            ok(weida_nng_pub_socket_options(h, &mut options));
            assert_eq!(weida_nng_socket_options_recv_max_size(options), 1 << 20);
            weida_nng_socket_options_drop(options);
            ok(weida_nng_pub_socket_close(h));
            weida_nng_pub_socket_drop(h);
            assert_eq!(
                weida_nng_pub_socket_new(null(), null(), &mut h),
                -WEIDA_NNG_EINVAL
            );
            assert_eq!(weida_nng_pub_socket_protocol(null()), -1);
            assert_eq!(weida_nng_pub_socket_pipe_count(null()), 0);
            weida_nng_pub_socket_drop(null_mut());
            weida_nng_context_drop(ctx);
        }
    }

    #[test]
    fn options_the_library_refuses_are_refused_where_the_socket_is_made() {
        let ctx = context();
        let (mut h, mut o) = (null_mut(), null_mut());
        // SAFETY: live handles and writable out-parameters throughout.
        unsafe {
            ok(weida_nng_socket_options_new(&mut o));
            ok(weida_nng_socket_options_set_max_pipes(o, 0));
            assert_eq!(
                weida_nng_pub_socket_new(ctx, o, &mut h),
                -WEIDA_NNG_EINVALID_VALUE
            );
            assert!(h.is_null());
            ok(weida_nng_socket_options_set_max_pipes(o, 1));
            ok(weida_nng_socket_options_set_recv_depth(o, 1));
            assert_eq!(weida_nng_pub_socket_new(ctx, o, &mut h), -WEIDA_NNG_ENOTSUP);
            assert!(h.is_null());
            assert_eq!(weida_nng_context_socket_count(ctx), 0, "no slot was taken");
            weida_nng_socket_options_drop(o);
            weida_nng_context_drop(ctx);
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_nonblocking_dial_makes_a_dialler_and_a_bad_url_is_refused() {
        let ctx = context();
        let (mut h, mut d, mut e) = (null_mut(), null_mut(), null_mut());
        // SAFETY: live handles and writable out-parameters throughout.
        unsafe {
            ok(weida_nng_pub_socket_new(ctx, null(), &mut h));
            assert_eq!(
                weida_nng_pub_socket_dial_nonblocking(h, c"orders".as_ptr(), &mut d),
                -WEIDA_NNG_EADDRINVAL
            );
            ok(weida_nng_pub_socket_dial_nonblocking(
                h,
                c"inproc://weida-nng-c-unit-nonblocking-pub".as_ptr(),
                &mut d,
            ));
            assert_ne!(crate::endpoint::weida_nng_dialer_id(d), 0);
            let mut len = 0;
            let url = crate::endpoint::weida_nng_dialer_url(d, &mut len);
            assert_eq!(
                std::slice::from_raw_parts(url.cast::<u8>(), len),
                b"inproc://weida-nng-c-unit-nonblocking-pub"
            );
            ok(crate::endpoint::weida_nng_dialer_endpoint(d, &mut e));
            assert_eq!(
                crate::endpoint::weida_nng_endpoint_transport(e),
                crate::values::WEIDA_NNG_TRANSPORT_INPROC
            );
            crate::endpoint::weida_nng_endpoint_drop(e);
            ok(crate::endpoint::weida_nng_dialer_close(d));
            crate::endpoint::weida_nng_dialer_drop(d);
            weida_nng_pub_socket_drop(h);
            weida_nng_context_drop(ctx);
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_dial_with_nobody_bound_waits_for_the_bind_and_a_name_binds_once() {
        let ctx = context();
        let (mut h, mut dial, mut listen, mut again) =
            (null_mut(), null_mut(), null_mut(), null_mut());
        let (mut dialer, mut listener, mut second) = (null_mut(), null_mut(), null_mut());
        // SAFETY: live handles and writable out-parameters throughout.
        unsafe {
            ok(weida_nng_pub_socket_new(ctx, null(), &mut h));
            ok(weida_nng_pub_socket_dial(
                h,
                c"inproc://weida-nng-c-unit-nobody-pub".as_ptr(),
                &mut dial,
            ));
            // NNG's inproc dialler retries rather than failing: a dial to a
            // name nobody holds waits for the bind, and dropping it ends the wait.
            assert_eq!(
                weida_nng_pub_socket_dial_op_wait(dial, 0, &mut dialer),
                -WEIDA_NNG_EAGAIN
            );
            weida_nng_pub_socket_dial_op_drop(dial);

            ok(weida_nng_pub_socket_listen(
                h,
                c"inproc://weida-nng-c-unit-bound-pub".as_ptr(),
                &mut listen,
            ));
            ok(settle("the listen", || {
                weida_nng_pub_socket_listen_op_wait(listen, 0, &mut listener)
            })
            .await);
            assert_ne!(crate::endpoint::weida_nng_listener_id(listener), 0);
            ok(weida_nng_pub_socket_listen_with(
                h,
                c"inproc://weida-nng-c-unit-bound-pub".as_ptr(),
                null(),
                &mut again,
            ));
            assert_eq!(
                settle("the second listen", || weida_nng_pub_socket_listen_op_wait(
                    again,
                    0,
                    &mut second
                ))
                .await,
                -WEIDA_NNG_EADDRINUSE
            );
            ok(crate::endpoint::weida_nng_listener_close(listener));
            crate::endpoint::weida_nng_listener_drop(listener);
            weida_nng_pub_socket_listen_op_drop(listen);
            weida_nng_pub_socket_listen_op_drop(again);
            weida_nng_pub_socket_drop(h);
            weida_nng_context_drop(ctx);
        }
    }

    #[test]
    fn a_publication_with_no_subscriber_is_queued_for_nobody() {
        let ctx = context();
        let mut h = null_mut();
        let (mut queued, mut dropped) = (9usize, 9usize);
        // SAFETY: live handles and writable out-parameters throughout.
        unsafe {
            ok(weida_nng_pub_socket_new(ctx, null(), &mut h));
            ok(weida_nng_pub_socket_send(
                h,
                b"x".as_ptr(),
                1,
                &mut queued,
                &mut dropped,
            ));
            assert_eq!((queued, dropped), (0, 0));
            assert_eq!(
                weida_nng_pub_socket_send(h, null(), 1, &mut queued, &mut dropped),
                -WEIDA_NNG_EINVAL
            );
            assert_eq!(
                weida_nng_pub_socket_send(h, b"x".as_ptr(), 1, null_mut(), &mut dropped),
                -WEIDA_NNG_EINVAL
            );
            ok(weida_nng_pub_socket_close(h));
            assert_eq!(
                weida_nng_pub_socket_send(h, b"x".as_ptr(), 1, &mut queued, &mut dropped),
                -WEIDA_NNG_EOBJECT_CLOSED
            );
            weida_nng_pub_socket_drop(h);
            weida_nng_context_drop(ctx);
        }
    }
}

#[cfg(test)]
mod sub_tests {
    use super::*;
    use crate::context::{weida_nng_context_drop, weida_nng_context_socket_count};
    use crate::error::{
        WEIDA_NNG_EADDRINUSE, WEIDA_NNG_EADDRINVAL, WEIDA_NNG_EINVALID_VALUE, WEIDA_NNG_ENOENT,
        WEIDA_NNG_ENOTSUP,
    };
    use crate::machinery::{WEIDA_NNG_EAGAIN, WEIDA_NNG_EINVAL};
    use crate::options::{
        weida_nng_socket_options_drop, weida_nng_socket_options_new,
        weida_nng_socket_options_recv_max_size, weida_nng_socket_options_set_max_pipes,
        weida_nng_socket_options_set_send_depth,
    };
    use crate::pipe::{weida_nng_pipe_infos_drop, weida_nng_pipe_infos_len};
    use crate::testing::{context, ok, settle};
    use crate::values::WEIDA_NNG_PROTOCOL_SUB;
    use std::ptr::{null, null_mut};

    #[test]
    fn a_socket_is_made_on_a_context_and_reports_what_it_speaks() {
        let ctx = context();
        let (mut h, mut infos, mut options) = (null_mut(), null_mut(), null_mut());
        // SAFETY: live handles and writable out-parameters throughout.
        unsafe {
            ok(weida_nng_sub_socket_new(ctx, null(), &mut h));
            assert_eq!(weida_nng_context_socket_count(ctx), 1);
            assert_eq!(weida_nng_sub_socket_protocol(h), WEIDA_NNG_PROTOCOL_SUB);
            assert_eq!(weida_nng_sub_socket_pipe_count(h), 0);
            ok(weida_nng_sub_socket_pipe_infos(h, &mut infos));
            assert_eq!(weida_nng_pipe_infos_len(infos), 0);
            weida_nng_pipe_infos_drop(infos);
            ok(weida_nng_sub_socket_options(h, &mut options));
            assert_eq!(weida_nng_socket_options_recv_max_size(options), 1 << 20);
            weida_nng_socket_options_drop(options);
            let mut m = null_mut();
            assert_eq!(weida_nng_sub_socket_recv(h, 0, &mut m), -WEIDA_NNG_EAGAIN);
            assert!(m.is_null());
            let mut fd = -1;
            ok(weida_nng_sub_socket_recv_fd(h, &mut fd));
            assert!(fd >= 0);
            ok(weida_nng_sub_socket_close(h));
            ok(weida_nng_sub_socket_close(h));
            weida_nng_sub_socket_drop(h);
            assert_eq!(
                weida_nng_sub_socket_new(null(), null(), &mut h),
                -WEIDA_NNG_EINVAL
            );
            assert_eq!(weida_nng_sub_socket_protocol(null()), -1);
            assert_eq!(weida_nng_sub_socket_pipe_count(null()), 0);
            weida_nng_sub_socket_drop(null_mut());
            weida_nng_context_drop(ctx);
        }
    }

    #[test]
    fn options_the_library_refuses_are_refused_where_the_socket_is_made() {
        let ctx = context();
        let (mut h, mut o) = (null_mut(), null_mut());
        // SAFETY: live handles and writable out-parameters throughout.
        unsafe {
            ok(weida_nng_socket_options_new(&mut o));
            ok(weida_nng_socket_options_set_max_pipes(o, 0));
            assert_eq!(
                weida_nng_sub_socket_new(ctx, o, &mut h),
                -WEIDA_NNG_EINVALID_VALUE
            );
            assert!(h.is_null());
            ok(weida_nng_socket_options_set_max_pipes(o, 1));
            ok(weida_nng_socket_options_set_send_depth(o, 1));
            assert_eq!(weida_nng_sub_socket_new(ctx, o, &mut h), -WEIDA_NNG_ENOTSUP);
            assert!(h.is_null());
            assert_eq!(weida_nng_context_socket_count(ctx), 0, "no slot was taken");
            weida_nng_socket_options_drop(o);
            weida_nng_context_drop(ctx);
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_nonblocking_dial_makes_a_dialler_and_a_bad_url_is_refused() {
        let ctx = context();
        let (mut h, mut d, mut e) = (null_mut(), null_mut(), null_mut());
        // SAFETY: live handles and writable out-parameters throughout.
        unsafe {
            ok(weida_nng_sub_socket_new(ctx, null(), &mut h));
            assert_eq!(
                weida_nng_sub_socket_dial_nonblocking(h, c"orders".as_ptr(), &mut d),
                -WEIDA_NNG_EADDRINVAL
            );
            ok(weida_nng_sub_socket_dial_nonblocking(
                h,
                c"inproc://weida-nng-c-unit-nonblocking-sub".as_ptr(),
                &mut d,
            ));
            assert_ne!(crate::endpoint::weida_nng_dialer_id(d), 0);
            let mut len = 0;
            let url = crate::endpoint::weida_nng_dialer_url(d, &mut len);
            assert_eq!(
                std::slice::from_raw_parts(url.cast::<u8>(), len),
                b"inproc://weida-nng-c-unit-nonblocking-sub"
            );
            ok(crate::endpoint::weida_nng_dialer_endpoint(d, &mut e));
            assert_eq!(
                crate::endpoint::weida_nng_endpoint_transport(e),
                crate::values::WEIDA_NNG_TRANSPORT_INPROC
            );
            crate::endpoint::weida_nng_endpoint_drop(e);
            ok(crate::endpoint::weida_nng_dialer_close(d));
            crate::endpoint::weida_nng_dialer_drop(d);
            weida_nng_sub_socket_drop(h);
            weida_nng_context_drop(ctx);
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_dial_with_nobody_bound_waits_for_the_bind_and_a_name_binds_once() {
        let ctx = context();
        let (mut h, mut dial, mut listen, mut again) =
            (null_mut(), null_mut(), null_mut(), null_mut());
        let (mut dialer, mut listener, mut second) = (null_mut(), null_mut(), null_mut());
        // SAFETY: live handles and writable out-parameters throughout.
        unsafe {
            ok(weida_nng_sub_socket_new(ctx, null(), &mut h));
            ok(weida_nng_sub_socket_dial(
                h,
                c"inproc://weida-nng-c-unit-nobody-sub".as_ptr(),
                &mut dial,
            ));
            // NNG's inproc dialler retries rather than failing: a dial to a
            // name nobody holds waits for the bind, and dropping it ends the wait.
            assert_eq!(
                weida_nng_sub_socket_dial_op_wait(dial, 0, &mut dialer),
                -WEIDA_NNG_EAGAIN
            );
            weida_nng_sub_socket_dial_op_drop(dial);

            ok(weida_nng_sub_socket_listen(
                h,
                c"inproc://weida-nng-c-unit-bound-sub".as_ptr(),
                &mut listen,
            ));
            ok(settle("the listen", || {
                weida_nng_sub_socket_listen_op_wait(listen, 0, &mut listener)
            })
            .await);
            assert_ne!(crate::endpoint::weida_nng_listener_id(listener), 0);
            ok(weida_nng_sub_socket_listen_with(
                h,
                c"inproc://weida-nng-c-unit-bound-sub".as_ptr(),
                null(),
                &mut again,
            ));
            assert_eq!(
                settle("the second listen", || weida_nng_sub_socket_listen_op_wait(
                    again,
                    0,
                    &mut second
                ))
                .await,
                -WEIDA_NNG_EADDRINUSE
            );
            ok(crate::endpoint::weida_nng_listener_close(listener));
            crate::endpoint::weida_nng_listener_drop(listener);
            weida_nng_sub_socket_listen_op_drop(listen);
            weida_nng_sub_socket_listen_op_drop(again);
            weida_nng_sub_socket_drop(h);
            weida_nng_context_drop(ctx);
        }
    }

    #[test]
    fn subscriptions_are_held_locally_and_unsubscribing_what_is_not_held_is_refused() {
        let ctx = context();
        let (mut h, mut list) = (null_mut(), null_mut());
        // SAFETY: live handles and writable out-parameters throughout.
        unsafe {
            ok(weida_nng_sub_socket_new(ctx, null(), &mut h));
            ok(weida_nng_sub_socket_subscribe(h, b"news.".as_ptr(), 5));
            ok(weida_nng_sub_socket_subscribe(h, b"news.".as_ptr(), 5));
            ok(weida_nng_sub_socket_subscribe(h, null(), 0));
            ok(weida_nng_sub_socket_subscriptions(h, &mut list));
            assert_eq!(
                weida_nng_subscriptions_len(list),
                2,
                "a prefix held twice is held once"
            );
            let mut len = 99;
            let first = weida_nng_subscriptions_at(list, 0, &mut len);
            assert_eq!(std::slice::from_raw_parts(first, len), b"news.");
            let empty = weida_nng_subscriptions_at(list, 1, &mut len);
            assert!(!empty.is_null());
            assert_eq!(len, 0, "an empty prefix admits everything");
            assert!(weida_nng_subscriptions_at(list, 2, &mut len).is_null());
            weida_nng_subscriptions_drop(list);
            ok(weida_nng_sub_socket_unsubscribe(h, b"news.".as_ptr(), 5));
            assert_eq!(
                weida_nng_sub_socket_unsubscribe(h, b"news.".as_ptr(), 5),
                -WEIDA_NNG_ENOENT
            );
            assert_eq!(weida_nng_sub_socket_discarded(h), 0);
            assert_eq!(
                weida_nng_sub_socket_subscribe(h, null(), 3),
                -WEIDA_NNG_EINVAL
            );
            weida_nng_sub_socket_drop(h);
            weida_nng_context_drop(ctx);
        }
    }
}
