//! PAIR v0 and v1: the exclusive pair (docs/c/nng.md, "Pair").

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
    AsOp, Reactor, borrow, bytes, guard, guard_or, guard_void, out_ptr, release, write_out,
};
use weida_nng_rs::{Dialer, Listener, Message, Pair0Socket, Pair1Socket};

/// A PAIR v0 socket (`Pair0Socket`): one peer at a time, no protocol header, the legacy form libnanomsg and mangos speak. Usable from any thread (R5).
pub struct weida_nng_pair0_socket {
    socket: Pair0Socket,
    recv: Receiver<Pair0Socket, Message>,
    reactor: Reactor,
}

impl Handle for weida_nng_pair0_socket {
    type Inner = Pair0Socket;
    fn inner(&self) -> &Pair0Socket {
        &self.socket
    }
    fn reactor(&self) -> &Reactor {
        &self.reactor
    }
}

/// Creates a PAIR v0 socket on `ctx` (`Pair0Socket::new`, `Pair0Socket::with_options`).
/// `options` NULL is the defaults; they are validated here, for this protocol,
/// by the Rust library: `-WEIDA_NNG_EINVALID_VALUE` for a value it refuses and
/// `-WEIDA_NNG_ENOTSUP` for an option that means nothing for PAIR v0
/// (docs/c/nng.md, "Options"). `-WEIDA_NNG_ENOFILES` when the context already
/// holds its ceiling of sockets, `-WEIDA_NNG_EOBJECT_CLOSED` once it is shut
/// down. Release the socket with `weida_nng_pair0_socket_drop`.
///
/// # Safety
///
/// `ctx` is NULL or a live context; `options` is NULL or live options; `out`
/// is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_pair0_socket_new(
    ctx: *const weida_nng_context,
    options: *const weida_nng_socket_options,
    out: *mut *mut weida_nng_pair0_socket,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe {
        socket::open(
            ctx,
            options,
            out,
            Pair0Socket::with_options,
            |reactor, socket| weida_nng_pair0_socket {
                recv: socket::receiver(socket.clone()),
                reactor,
                socket,
            },
        )
    }
}

/// The pending `Pair0Socket::dial` or `Pair0Socket::dial_with`.
pub struct weida_nng_pair0_socket_dial_op {
    op: Arc<Op<Dialer>>,
    _reactor: Reactor,
}

impl AsOp for weida_nng_pair0_socket_dial_op {
    type Output = Dialer;
    type Lib = Nng;
    fn op(&self) -> &Op<Dialer> {
        &self.op
    }
}

impl OpHandle<Dialer> for weida_nng_pair0_socket_dial_op {
    fn started(op: Arc<Op<Dialer>>, reactor: Reactor) -> Self {
        weida_nng_pair0_socket_dial_op {
            op,
            _reactor: reactor,
        }
    }
}

/// Dials `url` (`Pair0Socket::dial`, `nng_dial`): the dial runs as the op written to
/// `out` and finishes once the peer's protocol header has arrived. A refused
/// first connection is the op's failure and no retry starts; once a pipe has
/// existed the dialler redials it whenever it closes. Release the op with
/// `weida_nng_pair0_socket_dial_op_drop`.
///
/// # Safety
///
/// `h` is NULL or a live socket; `url` is NULL or a NUL-terminated string;
/// `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_pair0_socket_dial(
    h: *const weida_nng_pair0_socket,
    url: *const c_char,
    out: *mut *mut weida_nng_pair0_socket_dial_op,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { socket::dial(h, url, std::ptr::null(), out) }
}

/// Dials `url` under this endpoint's own options (`Pair0Socket::dial_with`); NULL
/// `options` is `weida_nng_pair0_socket_dial`.
///
/// # Safety
///
/// `h` is NULL or a live socket; `url` is NULL or a NUL-terminated string;
/// `options` is NULL or live endpoint options; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_pair0_socket_dial_with(
    h: *const weida_nng_pair0_socket,
    url: *const c_char,
    options: *const weida_nng_endpoint_options,
    out: *mut *mut weida_nng_pair0_socket_dial_op,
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
pub unsafe extern "C" fn weida_nng_pair0_socket_dial_op_fd(
    op: *const weida_nng_pair0_socket_dial_op,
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
pub unsafe extern "C" fn weida_nng_pair0_socket_dial_op_wait(
    op: *const weida_nng_pair0_socket_dial_op,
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
pub unsafe extern "C" fn weida_nng_pair0_socket_dial_op_drop(
    op: *mut weida_nng_pair0_socket_dial_op,
) {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_drop(op) }
}

/// The pending `Pair0Socket::listen` or `Pair0Socket::listen_with`.
pub struct weida_nng_pair0_socket_listen_op {
    op: Arc<Op<Listener>>,
    _reactor: Reactor,
}

impl AsOp for weida_nng_pair0_socket_listen_op {
    type Output = Listener;
    type Lib = Nng;
    fn op(&self) -> &Op<Listener> {
        &self.op
    }
}

impl OpHandle<Listener> for weida_nng_pair0_socket_listen_op {
    fn started(op: Arc<Op<Listener>>, reactor: Reactor) -> Self {
        weida_nng_pair0_socket_listen_op {
            op,
            _reactor: reactor,
        }
    }
}

/// Listens on `url` and accepts automatically (`Pair0Socket::listen`, `nng_listen`):
/// the bind runs as the op written to `out`. Release the op with
/// `weida_nng_pair0_socket_listen_op_drop`.
///
/// # Safety
///
/// `h` is NULL or a live socket; `url` is NULL or a NUL-terminated string;
/// `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_pair0_socket_listen(
    h: *const weida_nng_pair0_socket,
    url: *const c_char,
    out: *mut *mut weida_nng_pair0_socket_listen_op,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { socket::listen(h, url, std::ptr::null(), out) }
}

/// Listens on `url` under this endpoint's own options (`Pair0Socket::listen_with`),
/// which is where a per-listener `recv_max_size` goes; NULL `options` is
/// `weida_nng_pair0_socket_listen`.
///
/// # Safety
///
/// `h` is NULL or a live socket; `url` is NULL or a NUL-terminated string;
/// `options` is NULL or live endpoint options; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_pair0_socket_listen_with(
    h: *const weida_nng_pair0_socket,
    url: *const c_char,
    options: *const weida_nng_endpoint_options,
    out: *mut *mut weida_nng_pair0_socket_listen_op,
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
pub unsafe extern "C" fn weida_nng_pair0_socket_listen_op_fd(
    op: *const weida_nng_pair0_socket_listen_op,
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
pub unsafe extern "C" fn weida_nng_pair0_socket_listen_op_wait(
    op: *const weida_nng_pair0_socket_listen_op,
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
pub unsafe extern "C" fn weida_nng_pair0_socket_listen_op_drop(
    op: *mut weida_nng_pair0_socket_listen_op,
) {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_drop(op) }
}

/// Dials `url` without waiting (`Pair0Socket::dial_nonblocking`,
/// `NNG_FLAG_NONBLOCK`): the dialler exists at once and the pipe appears
/// whenever the peer does, retrying with the reconnect backoff. Release the
/// dialler with `weida_nng_dialer_drop`.
///
/// # Safety
///
/// `h` is NULL or a live socket; `url` is NULL or a NUL-terminated string;
/// `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_pair0_socket_dial_nonblocking(
    h: *const weida_nng_pair0_socket,
    url: *const c_char,
    out: *mut *mut weida_nng_dialer,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { socket::dial_nonblocking(h, url, out) }
}

/// Installs the queue the socket's pipe events arrive in (`Pair0Socket::notify`,
/// `nng_pipe_notify`), replacing any installed before; NULL removes the
/// gate and accepts every pipe. See `weida_nng_pipe_queue`: an `AddPre`
/// event waits for its answer.
///
/// # Safety
///
/// `h` is NULL or a live socket; `queue` is NULL or a live queue.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_pair0_socket_notify(
    h: *const weida_nng_pair0_socket,
    queue: *const weida_nng_pipe_queue,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { socket::notify(h, queue) }
}

/// The pipes the socket holds right now (`Pair0Socket::pipe_count`); 0 for NULL.
///
/// # Safety
///
/// `h` is NULL or a live socket.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_pair0_socket_pipe_count(
    h: *const weida_nng_pair0_socket,
) -> usize {
    // SAFETY: forwarded from this function's contract.
    unsafe { socket::pipe_count(h) }
}

/// What the socket knows about each of its pipes (`Pair0Socket::pipe_infos`), as a
/// read-only snapshot in id order. Release it with
/// `weida_nng_pipe_infos_drop`.
///
/// # Safety
///
/// `h` is NULL or a live socket; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_pair0_socket_pipe_infos(
    h: *const weida_nng_pair0_socket,
    out: *mut *mut weida_nng_pipe_infos,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { socket::pipe_infos(h, out) }
}

/// What the socket speaks (`Pair0Socket::protocol`): `WEIDA_NNG_PROTOCOL_PAIR0`; -1 for
/// NULL.
///
/// # Safety
///
/// `h` is NULL or a live socket.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_pair0_socket_protocol(
    h: *const weida_nng_pair0_socket,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { socket::protocol(h) }
}

/// A copy of the options the socket runs under (`Pair0Socket::options`); release
/// it with `weida_nng_socket_options_drop`.
///
/// # Safety
///
/// `h` is NULL or a live socket; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_pair0_socket_options(
    h: *const weida_nng_pair0_socket,
    out: *mut *mut weida_nng_socket_options,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { socket::options(h, out) }
}

/// Stops dialling and accepting and destroys every pipe, discarding what is
/// queued (`Pair0Socket::close`, `nng_close`). The handle stays valid until it is
/// dropped; every wait on the socket then ends with
/// `-WEIDA_NNG_EOBJECT_CLOSED`.
///
/// # Safety
///
/// `h` is NULL or a live socket.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_pair0_socket_close(h: *const weida_nng_pair0_socket) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { socket::close(h) }
}

/// Releases the caller's reference to the socket. Like `Pair0Socket` itself, the
/// socket closes once the last reference is gone, **after** the messages
/// already queued for each peer have been written; `_close` discards them
/// instead. A wait on the handle returns `-WEIDA_NNG_ECLOSED`. NULL does
/// nothing.
///
/// # Safety
///
/// `h` is NULL or a live socket, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_pair0_socket_drop(h: *mut weida_nng_pair0_socket) {
    // SAFETY: forwarded from this function's contract.
    guard_void(|| {
        if let Some(h) = unsafe { release(h) } {
            drop(h.recv.close());
        }
    });
}

/// Takes the next message (try, R3a; `Pair0Socket::recv`) within `timeout_ms` (R4) and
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
pub unsafe extern "C" fn weida_nng_pair0_socket_recv(
    h: *const weida_nng_pair0_socket,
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

/// The readiness descriptor of `weida_nng_pair0_socket_recv` (R11): readable
/// from a wake until a try returns `-WEIDA_NNG_EAGAIN`. It is raised once
/// when first asked for, so a message that arrived before the first try is
/// not missed: that first try may find nothing, which R11 allows.
///
/// # Safety
///
/// `h` is NULL or a live socket; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_pair0_socket_recv_fd(
    h: *const weida_nng_pair0_socket,
    out: *mut i64,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let h = unsafe { borrow(h) }?;
        // SAFETY: forwarded from this function's contract.
        unsafe { socket::receiver_fd(&h.recv, out) }
    })
}

/// The pending `Pair0Socket::send`.
pub struct weida_nng_pair0_socket_send_op {
    op: Arc<Op<()>>,
    _reactor: Reactor,
}

impl AsOp for weida_nng_pair0_socket_send_op {
    type Output = ();
    type Lib = Nng;
    fn op(&self) -> &Op<()> {
        &self.op
    }
}

impl OpHandle<()> for weida_nng_pair0_socket_send_op {
    fn started(op: Arc<Op<()>>, reactor: Reactor) -> Self {
        weida_nng_pair0_socket_send_op {
            op,
            _reactor: reactor,
        }
    }
}

/// Sends `data` to the paired peer (`Pair0Socket::send`). The body is copied before the call returns; the
/// send runs as the op written to `out`, and waits there for room under
/// `send_timeout`. Release the op with `weida_nng_pair0_socket_send_op_drop`.
/// Waits when the peer cannot receive and when there is no peer at all, bounded by `send_timeout`.
///
/// # Safety
///
/// `h` is NULL or a live socket; `data` is NULL or `len` readable bytes;
/// `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_pair0_socket_send(
    h: *const weida_nng_pair0_socket,
    data: *const u8,
    len: usize,
    out: *mut *mut weida_nng_pair0_socket_send_op,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe {
        socket::send_start(h, data, len, out, |socket, body| {
            Box::pin(async move { socket.send(body).await })
        })
    }
}

/// The readiness descriptor of a send op.
///
/// # Safety
///
/// `op` is NULL or a live send op; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_pair0_socket_send_op_fd(
    op: *const weida_nng_pair0_socket_send_op,
    out: *mut i64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_fd(op, out) }
}

/// Waits up to `timeout_ms` (R4) for the send. `0` once the message is queued; `-WEIDA_NNG_ETIMEDOUT` when no peer took it within `send_timeout`, `-WEIDA_NNG_EOBJECT_CLOSED` once the socket is closed.
///
/// # Safety
///
/// `op` is NULL or a live send op.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_pair0_socket_send_op_wait(
    op: *const weida_nng_pair0_socket_send_op,
    timeout_ms: i64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { socket::unit_wait(op, timeout_ms) }
}

/// Releases a send op; one unfinished is aborted, and a message not yet
/// queued is withdrawn. NULL does nothing.
///
/// # Safety
///
/// `op` is NULL or a live send op, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_pair0_socket_send_op_drop(
    op: *mut weida_nng_pair0_socket_send_op,
) {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_drop(op) }
}

/// Sends without waiting (`Pair0Socket::try_send`): `-WEIDA_NNG_ETIMEDOUT` when no
/// peer can accept a message at this instant, which is NNG's answer for a
/// send with nowhere to go. The body is copied.
///
/// # Safety
///
/// `h` is NULL or a live socket; `data` is NULL or `len` readable bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_pair0_socket_try_send(
    h: *const weida_nng_pair0_socket,
    data: *const u8,
    len: usize,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let (h, body) = unsafe { (borrow(h)?, bytes(data, len)?.to_vec()) };
        h.socket.try_send(body).map_err(fail)?;
        Ok(0)
    })
}

/// A PAIR v1 socket (`Pair1Socket`): one peer at a time, a hop count in front of every body. Usable from any thread (R5).
pub struct weida_nng_pair1_socket {
    socket: Pair1Socket,
    recv: Receiver<Pair1Socket, Message>,
    reactor: Reactor,
}

impl Handle for weida_nng_pair1_socket {
    type Inner = Pair1Socket;
    fn inner(&self) -> &Pair1Socket {
        &self.socket
    }
    fn reactor(&self) -> &Reactor {
        &self.reactor
    }
}

/// Creates a PAIR v1 socket on `ctx` (`Pair1Socket::new`, `Pair1Socket::with_options`).
/// `options` NULL is the defaults; they are validated here, for this protocol,
/// by the Rust library: `-WEIDA_NNG_EINVALID_VALUE` for a value it refuses and
/// `-WEIDA_NNG_ENOTSUP` for an option that means nothing for PAIR v1
/// (docs/c/nng.md, "Options"). `-WEIDA_NNG_ENOFILES` when the context already
/// holds its ceiling of sockets, `-WEIDA_NNG_EOBJECT_CLOSED` once it is shut
/// down. Release the socket with `weida_nng_pair1_socket_drop`.
///
/// # Safety
///
/// `ctx` is NULL or a live context; `options` is NULL or live options; `out`
/// is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_pair1_socket_new(
    ctx: *const weida_nng_context,
    options: *const weida_nng_socket_options,
    out: *mut *mut weida_nng_pair1_socket,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe {
        socket::open(
            ctx,
            options,
            out,
            Pair1Socket::with_options,
            |reactor, socket| weida_nng_pair1_socket {
                recv: socket::receiver(socket.clone()),
                reactor,
                socket,
            },
        )
    }
}

/// The pending `Pair1Socket::dial` or `Pair1Socket::dial_with`.
pub struct weida_nng_pair1_socket_dial_op {
    op: Arc<Op<Dialer>>,
    _reactor: Reactor,
}

impl AsOp for weida_nng_pair1_socket_dial_op {
    type Output = Dialer;
    type Lib = Nng;
    fn op(&self) -> &Op<Dialer> {
        &self.op
    }
}

impl OpHandle<Dialer> for weida_nng_pair1_socket_dial_op {
    fn started(op: Arc<Op<Dialer>>, reactor: Reactor) -> Self {
        weida_nng_pair1_socket_dial_op {
            op,
            _reactor: reactor,
        }
    }
}

/// Dials `url` (`Pair1Socket::dial`, `nng_dial`): the dial runs as the op written to
/// `out` and finishes once the peer's protocol header has arrived. A refused
/// first connection is the op's failure and no retry starts; once a pipe has
/// existed the dialler redials it whenever it closes. Release the op with
/// `weida_nng_pair1_socket_dial_op_drop`.
///
/// # Safety
///
/// `h` is NULL or a live socket; `url` is NULL or a NUL-terminated string;
/// `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_pair1_socket_dial(
    h: *const weida_nng_pair1_socket,
    url: *const c_char,
    out: *mut *mut weida_nng_pair1_socket_dial_op,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { socket::dial(h, url, std::ptr::null(), out) }
}

/// Dials `url` under this endpoint's own options (`Pair1Socket::dial_with`); NULL
/// `options` is `weida_nng_pair1_socket_dial`.
///
/// # Safety
///
/// `h` is NULL or a live socket; `url` is NULL or a NUL-terminated string;
/// `options` is NULL or live endpoint options; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_pair1_socket_dial_with(
    h: *const weida_nng_pair1_socket,
    url: *const c_char,
    options: *const weida_nng_endpoint_options,
    out: *mut *mut weida_nng_pair1_socket_dial_op,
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
pub unsafe extern "C" fn weida_nng_pair1_socket_dial_op_fd(
    op: *const weida_nng_pair1_socket_dial_op,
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
pub unsafe extern "C" fn weida_nng_pair1_socket_dial_op_wait(
    op: *const weida_nng_pair1_socket_dial_op,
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
pub unsafe extern "C" fn weida_nng_pair1_socket_dial_op_drop(
    op: *mut weida_nng_pair1_socket_dial_op,
) {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_drop(op) }
}

/// The pending `Pair1Socket::listen` or `Pair1Socket::listen_with`.
pub struct weida_nng_pair1_socket_listen_op {
    op: Arc<Op<Listener>>,
    _reactor: Reactor,
}

impl AsOp for weida_nng_pair1_socket_listen_op {
    type Output = Listener;
    type Lib = Nng;
    fn op(&self) -> &Op<Listener> {
        &self.op
    }
}

impl OpHandle<Listener> for weida_nng_pair1_socket_listen_op {
    fn started(op: Arc<Op<Listener>>, reactor: Reactor) -> Self {
        weida_nng_pair1_socket_listen_op {
            op,
            _reactor: reactor,
        }
    }
}

/// Listens on `url` and accepts automatically (`Pair1Socket::listen`, `nng_listen`):
/// the bind runs as the op written to `out`. Release the op with
/// `weida_nng_pair1_socket_listen_op_drop`.
///
/// # Safety
///
/// `h` is NULL or a live socket; `url` is NULL or a NUL-terminated string;
/// `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_pair1_socket_listen(
    h: *const weida_nng_pair1_socket,
    url: *const c_char,
    out: *mut *mut weida_nng_pair1_socket_listen_op,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { socket::listen(h, url, std::ptr::null(), out) }
}

/// Listens on `url` under this endpoint's own options (`Pair1Socket::listen_with`),
/// which is where a per-listener `recv_max_size` goes; NULL `options` is
/// `weida_nng_pair1_socket_listen`.
///
/// # Safety
///
/// `h` is NULL or a live socket; `url` is NULL or a NUL-terminated string;
/// `options` is NULL or live endpoint options; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_pair1_socket_listen_with(
    h: *const weida_nng_pair1_socket,
    url: *const c_char,
    options: *const weida_nng_endpoint_options,
    out: *mut *mut weida_nng_pair1_socket_listen_op,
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
pub unsafe extern "C" fn weida_nng_pair1_socket_listen_op_fd(
    op: *const weida_nng_pair1_socket_listen_op,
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
pub unsafe extern "C" fn weida_nng_pair1_socket_listen_op_wait(
    op: *const weida_nng_pair1_socket_listen_op,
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
pub unsafe extern "C" fn weida_nng_pair1_socket_listen_op_drop(
    op: *mut weida_nng_pair1_socket_listen_op,
) {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_drop(op) }
}

/// Dials `url` without waiting (`Pair1Socket::dial_nonblocking`,
/// `NNG_FLAG_NONBLOCK`): the dialler exists at once and the pipe appears
/// whenever the peer does, retrying with the reconnect backoff. Release the
/// dialler with `weida_nng_dialer_drop`.
///
/// # Safety
///
/// `h` is NULL or a live socket; `url` is NULL or a NUL-terminated string;
/// `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_pair1_socket_dial_nonblocking(
    h: *const weida_nng_pair1_socket,
    url: *const c_char,
    out: *mut *mut weida_nng_dialer,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { socket::dial_nonblocking(h, url, out) }
}

/// Installs the queue the socket's pipe events arrive in (`Pair1Socket::notify`,
/// `nng_pipe_notify`), replacing any installed before; NULL removes the
/// gate and accepts every pipe. See `weida_nng_pipe_queue`: an `AddPre`
/// event waits for its answer.
///
/// # Safety
///
/// `h` is NULL or a live socket; `queue` is NULL or a live queue.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_pair1_socket_notify(
    h: *const weida_nng_pair1_socket,
    queue: *const weida_nng_pipe_queue,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { socket::notify(h, queue) }
}

/// The pipes the socket holds right now (`Pair1Socket::pipe_count`); 0 for NULL.
///
/// # Safety
///
/// `h` is NULL or a live socket.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_pair1_socket_pipe_count(
    h: *const weida_nng_pair1_socket,
) -> usize {
    // SAFETY: forwarded from this function's contract.
    unsafe { socket::pipe_count(h) }
}

/// What the socket knows about each of its pipes (`Pair1Socket::pipe_infos`), as a
/// read-only snapshot in id order. Release it with
/// `weida_nng_pipe_infos_drop`.
///
/// # Safety
///
/// `h` is NULL or a live socket; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_pair1_socket_pipe_infos(
    h: *const weida_nng_pair1_socket,
    out: *mut *mut weida_nng_pipe_infos,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { socket::pipe_infos(h, out) }
}

/// What the socket speaks (`Pair1Socket::protocol`): `WEIDA_NNG_PROTOCOL_PAIR1`; -1 for
/// NULL.
///
/// # Safety
///
/// `h` is NULL or a live socket.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_pair1_socket_protocol(
    h: *const weida_nng_pair1_socket,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { socket::protocol(h) }
}

/// A copy of the options the socket runs under (`Pair1Socket::options`); release
/// it with `weida_nng_socket_options_drop`.
///
/// # Safety
///
/// `h` is NULL or a live socket; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_pair1_socket_options(
    h: *const weida_nng_pair1_socket,
    out: *mut *mut weida_nng_socket_options,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { socket::options(h, out) }
}

/// Stops dialling and accepting and destroys every pipe, discarding what is
/// queued (`Pair1Socket::close`, `nng_close`). The handle stays valid until it is
/// dropped; every wait on the socket then ends with
/// `-WEIDA_NNG_EOBJECT_CLOSED`.
///
/// # Safety
///
/// `h` is NULL or a live socket.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_pair1_socket_close(h: *const weida_nng_pair1_socket) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { socket::close(h) }
}

/// Releases the caller's reference to the socket. Like `Pair1Socket` itself, the
/// socket closes once the last reference is gone, **after** the messages
/// already queued for each peer have been written; `_close` discards them
/// instead. A wait on the handle returns `-WEIDA_NNG_ECLOSED`. NULL does
/// nothing.
///
/// # Safety
///
/// `h` is NULL or a live socket, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_pair1_socket_drop(h: *mut weida_nng_pair1_socket) {
    // SAFETY: forwarded from this function's contract.
    guard_void(|| {
        if let Some(h) = unsafe { release(h) } {
            drop(h.recv.close());
        }
    });
}

/// Takes the next message (try, R3a; `Pair1Socket::recv`) within `timeout_ms` (R4) and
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
pub unsafe extern "C" fn weida_nng_pair1_socket_recv(
    h: *const weida_nng_pair1_socket,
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

/// The readiness descriptor of `weida_nng_pair1_socket_recv` (R11): readable
/// from a wake until a try returns `-WEIDA_NNG_EAGAIN`. It is raised once
/// when first asked for, so a message that arrived before the first try is
/// not missed: that first try may find nothing, which R11 allows.
///
/// # Safety
///
/// `h` is NULL or a live socket; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_pair1_socket_recv_fd(
    h: *const weida_nng_pair1_socket,
    out: *mut i64,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let h = unsafe { borrow(h) }?;
        // SAFETY: forwarded from this function's contract.
        unsafe { socket::receiver_fd(&h.recv, out) }
    })
}

/// The pending `Pair1Socket::send`.
pub struct weida_nng_pair1_socket_send_op {
    op: Arc<Op<()>>,
    _reactor: Reactor,
}

impl AsOp for weida_nng_pair1_socket_send_op {
    type Output = ();
    type Lib = Nng;
    fn op(&self) -> &Op<()> {
        &self.op
    }
}

impl OpHandle<()> for weida_nng_pair1_socket_send_op {
    fn started(op: Arc<Op<()>>, reactor: Reactor) -> Self {
        weida_nng_pair1_socket_send_op {
            op,
            _reactor: reactor,
        }
    }
}

/// Sends `data` to the paired peer with a fresh hop count (`Pair1Socket::send`). The body is copied before the call returns; the
/// send runs as the op written to `out`, and waits there for room under
/// `send_timeout`. Release the op with `weida_nng_pair1_socket_send_op_drop`.
/// Waits when the peer cannot receive and when there is no peer at all, bounded by `send_timeout`.
///
/// # Safety
///
/// `h` is NULL or a live socket; `data` is NULL or `len` readable bytes;
/// `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_pair1_socket_send(
    h: *const weida_nng_pair1_socket,
    data: *const u8,
    len: usize,
    out: *mut *mut weida_nng_pair1_socket_send_op,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe {
        socket::send_start(h, data, len, out, |socket, body| {
            Box::pin(async move { socket.send(body).await })
        })
    }
}

/// The readiness descriptor of a send op.
///
/// # Safety
///
/// `op` is NULL or a live send op; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_pair1_socket_send_op_fd(
    op: *const weida_nng_pair1_socket_send_op,
    out: *mut i64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_fd(op, out) }
}

/// Waits up to `timeout_ms` (R4) for the send. `0` once the message is queued; `-WEIDA_NNG_ETIMEDOUT` when no peer took it within `send_timeout`, `-WEIDA_NNG_EOBJECT_CLOSED` once the socket is closed.
///
/// # Safety
///
/// `op` is NULL or a live send op.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_pair1_socket_send_op_wait(
    op: *const weida_nng_pair1_socket_send_op,
    timeout_ms: i64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { socket::unit_wait(op, timeout_ms) }
}

/// Releases a send op; one unfinished is aborted, and a message not yet
/// queued is withdrawn. NULL does nothing.
///
/// # Safety
///
/// `op` is NULL or a live send op, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_pair1_socket_send_op_drop(
    op: *mut weida_nng_pair1_socket_send_op,
) {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_drop(op) }
}

/// Sends without waiting (`Pair1Socket::try_send`): `-WEIDA_NNG_ETIMEDOUT` when no
/// peer can accept a message at this instant, which is NNG's answer for a
/// send with nowhere to go. The body is copied.
///
/// # Safety
///
/// `h` is NULL or a live socket; `data` is NULL or `len` readable bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_pair1_socket_try_send(
    h: *const weida_nng_pair1_socket,
    data: *const u8,
    len: usize,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let (h, body) = unsafe { (borrow(h)?, bytes(data, len)?.to_vec()) };
        h.socket.try_send(body).map_err(fail)?;
        Ok(0)
    })
}

/// Messages dropped because their hop count was past the socket's `max_ttl`,
/// or because their PAIR v1 header was malformed (`Pair1Socket::dropped_over_ttl`).
/// The only trace such a drop leaves: the sender is told nothing and the pipe
/// stays up. 0 for NULL.
///
/// # Safety
///
/// `h` is NULL or a live socket.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_pair1_socket_dropped_over_ttl(
    h: *const weida_nng_pair1_socket,
) -> u64 {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || {
        unsafe { borrow(h) }.map_or(0, |h| h.socket.dropped_over_ttl())
    })
}

/// `NNG_OPT_MAXTTL` for this socket (`Pair1Socket::max_ttl`); 0 for NULL.
///
/// # Safety
///
/// `h` is NULL or a live socket.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_pair1_socket_max_ttl(h: *const weida_nng_pair1_socket) -> usize {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || unsafe { borrow(h) }.map_or(0, |h| h.socket.max_ttl()))
}

#[cfg(test)]
mod pair0_tests {
    use super::*;
    use crate::context::{weida_nng_context_drop, weida_nng_context_socket_count};
    use crate::error::{
        WEIDA_NNG_EADDRINUSE, WEIDA_NNG_EADDRINVAL, WEIDA_NNG_EINVALID_VALUE,
        WEIDA_NNG_EOBJECT_CLOSED, WEIDA_NNG_ETIMEDOUT,
    };
    use crate::machinery::{WEIDA_NNG_EAGAIN, WEIDA_NNG_EINVAL};
    use crate::options::{
        weida_nng_socket_options_drop, weida_nng_socket_options_new,
        weida_nng_socket_options_recv_max_size, weida_nng_socket_options_set_max_pipes,
    };
    use crate::pipe::{weida_nng_pipe_infos_drop, weida_nng_pipe_infos_len};
    use crate::testing::{context, ok, settle};
    use crate::values::WEIDA_NNG_PROTOCOL_PAIR0;
    use std::ptr::{null, null_mut};

    #[test]
    fn a_socket_is_made_on_a_context_and_reports_what_it_speaks() {
        let ctx = context();
        let (mut h, mut infos, mut options) = (null_mut(), null_mut(), null_mut());
        // SAFETY: live handles and writable out-parameters throughout.
        unsafe {
            ok(weida_nng_pair0_socket_new(ctx, null(), &mut h));
            assert_eq!(weida_nng_context_socket_count(ctx), 1);
            assert_eq!(weida_nng_pair0_socket_protocol(h), WEIDA_NNG_PROTOCOL_PAIR0);
            assert_eq!(weida_nng_pair0_socket_pipe_count(h), 0);
            ok(weida_nng_pair0_socket_pipe_infos(h, &mut infos));
            assert_eq!(weida_nng_pipe_infos_len(infos), 0);
            weida_nng_pipe_infos_drop(infos);
            ok(weida_nng_pair0_socket_options(h, &mut options));
            assert_eq!(weida_nng_socket_options_recv_max_size(options), 1 << 20);
            weida_nng_socket_options_drop(options);
            let mut m = null_mut();
            assert_eq!(weida_nng_pair0_socket_recv(h, 0, &mut m), -WEIDA_NNG_EAGAIN);
            assert!(m.is_null());
            let mut fd = -1;
            ok(weida_nng_pair0_socket_recv_fd(h, &mut fd));
            assert!(fd >= 0);
            ok(weida_nng_pair0_socket_close(h));
            assert_eq!(
                weida_nng_pair0_socket_recv(h, 0, &mut m),
                -WEIDA_NNG_EOBJECT_CLOSED
            );
            ok(weida_nng_pair0_socket_close(h));
            weida_nng_pair0_socket_drop(h);
            assert_eq!(
                weida_nng_pair0_socket_new(null(), null(), &mut h),
                -WEIDA_NNG_EINVAL
            );
            assert_eq!(weida_nng_pair0_socket_protocol(null()), -1);
            assert_eq!(weida_nng_pair0_socket_pipe_count(null()), 0);
            weida_nng_pair0_socket_drop(null_mut());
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
                weida_nng_pair0_socket_new(ctx, o, &mut h),
                -WEIDA_NNG_EINVALID_VALUE
            );
            assert!(h.is_null());
            ok(weida_nng_socket_options_set_max_pipes(o, 1));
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
            ok(weida_nng_pair0_socket_new(ctx, null(), &mut h));
            assert_eq!(
                weida_nng_pair0_socket_dial_nonblocking(h, c"orders".as_ptr(), &mut d),
                -WEIDA_NNG_EADDRINVAL
            );
            ok(weida_nng_pair0_socket_dial_nonblocking(
                h,
                c"inproc://weida-nng-c-unit-nonblocking-pair0".as_ptr(),
                &mut d,
            ));
            assert_ne!(crate::endpoint::weida_nng_dialer_id(d), 0);
            let mut len = 0;
            let url = crate::endpoint::weida_nng_dialer_url(d, &mut len);
            assert_eq!(
                std::slice::from_raw_parts(url.cast::<u8>(), len),
                b"inproc://weida-nng-c-unit-nonblocking-pair0"
            );
            ok(crate::endpoint::weida_nng_dialer_endpoint(d, &mut e));
            assert_eq!(
                crate::endpoint::weida_nng_endpoint_transport(e),
                crate::values::WEIDA_NNG_TRANSPORT_INPROC
            );
            crate::endpoint::weida_nng_endpoint_drop(e);
            ok(crate::endpoint::weida_nng_dialer_close(d));
            crate::endpoint::weida_nng_dialer_drop(d);
            weida_nng_pair0_socket_drop(h);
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
            ok(weida_nng_pair0_socket_new(ctx, null(), &mut h));
            ok(weida_nng_pair0_socket_dial(
                h,
                c"inproc://weida-nng-c-unit-nobody-pair0".as_ptr(),
                &mut dial,
            ));
            // NNG's inproc dialler retries rather than failing: a dial to a
            // name nobody holds waits for the bind, and dropping it ends the wait.
            assert_eq!(
                weida_nng_pair0_socket_dial_op_wait(dial, 0, &mut dialer),
                -WEIDA_NNG_EAGAIN
            );
            weida_nng_pair0_socket_dial_op_drop(dial);

            ok(weida_nng_pair0_socket_listen(
                h,
                c"inproc://weida-nng-c-unit-bound-pair0".as_ptr(),
                &mut listen,
            ));
            ok(settle("the listen", || {
                weida_nng_pair0_socket_listen_op_wait(listen, 0, &mut listener)
            })
            .await);
            assert_ne!(crate::endpoint::weida_nng_listener_id(listener), 0);
            ok(weida_nng_pair0_socket_listen_with(
                h,
                c"inproc://weida-nng-c-unit-bound-pair0".as_ptr(),
                null(),
                &mut again,
            ));
            assert_eq!(
                settle("the second listen", || {
                    weida_nng_pair0_socket_listen_op_wait(again, 0, &mut second)
                })
                .await,
                -WEIDA_NNG_EADDRINUSE
            );
            ok(crate::endpoint::weida_nng_listener_close(listener));
            crate::endpoint::weida_nng_listener_drop(listener);
            weida_nng_pair0_socket_listen_op_drop(listen);
            weida_nng_pair0_socket_listen_op_drop(again);
            weida_nng_pair0_socket_drop(h);
            weida_nng_context_drop(ctx);
        }
    }

    #[test]
    fn a_send_with_no_peer_is_refused_by_try_send() {
        let ctx = context();
        let mut h = null_mut();
        // SAFETY: live handles and writable out-parameters throughout.
        unsafe {
            ok(weida_nng_pair0_socket_new(ctx, null(), &mut h));
            assert_eq!(
                weida_nng_pair0_socket_try_send(h, b"x".as_ptr(), 1),
                -WEIDA_NNG_ETIMEDOUT
            );
            weida_nng_pair0_socket_drop(h);
            weida_nng_context_drop(ctx);
        }
    }
}

#[cfg(test)]
mod pair1_tests {
    use super::*;
    use crate::context::{weida_nng_context_drop, weida_nng_context_socket_count};
    use crate::error::{
        WEIDA_NNG_EADDRINUSE, WEIDA_NNG_EADDRINVAL, WEIDA_NNG_EINVALID_VALUE,
        WEIDA_NNG_EOBJECT_CLOSED, WEIDA_NNG_ETIMEDOUT,
    };
    use crate::machinery::{WEIDA_NNG_EAGAIN, WEIDA_NNG_EINVAL};
    use crate::options::{
        weida_nng_socket_options_drop, weida_nng_socket_options_new,
        weida_nng_socket_options_recv_max_size, weida_nng_socket_options_set_max_pipes,
    };
    use crate::pipe::{weida_nng_pipe_infos_drop, weida_nng_pipe_infos_len};
    use crate::testing::{context, ok, settle};
    use crate::values::WEIDA_NNG_PROTOCOL_PAIR1;
    use std::ptr::{null, null_mut};

    #[test]
    fn a_socket_is_made_on_a_context_and_reports_what_it_speaks() {
        let ctx = context();
        let (mut h, mut infos, mut options) = (null_mut(), null_mut(), null_mut());
        // SAFETY: live handles and writable out-parameters throughout.
        unsafe {
            ok(weida_nng_pair1_socket_new(ctx, null(), &mut h));
            assert_eq!(weida_nng_context_socket_count(ctx), 1);
            assert_eq!(weida_nng_pair1_socket_protocol(h), WEIDA_NNG_PROTOCOL_PAIR1);
            assert_eq!(weida_nng_pair1_socket_pipe_count(h), 0);
            ok(weida_nng_pair1_socket_pipe_infos(h, &mut infos));
            assert_eq!(weida_nng_pipe_infos_len(infos), 0);
            weida_nng_pipe_infos_drop(infos);
            ok(weida_nng_pair1_socket_options(h, &mut options));
            assert_eq!(weida_nng_socket_options_recv_max_size(options), 1 << 20);
            weida_nng_socket_options_drop(options);
            let mut m = null_mut();
            assert_eq!(weida_nng_pair1_socket_recv(h, 0, &mut m), -WEIDA_NNG_EAGAIN);
            assert!(m.is_null());
            let mut fd = -1;
            ok(weida_nng_pair1_socket_recv_fd(h, &mut fd));
            assert!(fd >= 0);
            ok(weida_nng_pair1_socket_close(h));
            assert_eq!(
                weida_nng_pair1_socket_recv(h, 0, &mut m),
                -WEIDA_NNG_EOBJECT_CLOSED
            );
            ok(weida_nng_pair1_socket_close(h));
            weida_nng_pair1_socket_drop(h);
            assert_eq!(
                weida_nng_pair1_socket_new(null(), null(), &mut h),
                -WEIDA_NNG_EINVAL
            );
            assert_eq!(weida_nng_pair1_socket_protocol(null()), -1);
            assert_eq!(weida_nng_pair1_socket_pipe_count(null()), 0);
            weida_nng_pair1_socket_drop(null_mut());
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
                weida_nng_pair1_socket_new(ctx, o, &mut h),
                -WEIDA_NNG_EINVALID_VALUE
            );
            assert!(h.is_null());
            ok(weida_nng_socket_options_set_max_pipes(o, 1));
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
            ok(weida_nng_pair1_socket_new(ctx, null(), &mut h));
            assert_eq!(
                weida_nng_pair1_socket_dial_nonblocking(h, c"orders".as_ptr(), &mut d),
                -WEIDA_NNG_EADDRINVAL
            );
            ok(weida_nng_pair1_socket_dial_nonblocking(
                h,
                c"inproc://weida-nng-c-unit-nonblocking-pair1".as_ptr(),
                &mut d,
            ));
            assert_ne!(crate::endpoint::weida_nng_dialer_id(d), 0);
            let mut len = 0;
            let url = crate::endpoint::weida_nng_dialer_url(d, &mut len);
            assert_eq!(
                std::slice::from_raw_parts(url.cast::<u8>(), len),
                b"inproc://weida-nng-c-unit-nonblocking-pair1"
            );
            ok(crate::endpoint::weida_nng_dialer_endpoint(d, &mut e));
            assert_eq!(
                crate::endpoint::weida_nng_endpoint_transport(e),
                crate::values::WEIDA_NNG_TRANSPORT_INPROC
            );
            crate::endpoint::weida_nng_endpoint_drop(e);
            ok(crate::endpoint::weida_nng_dialer_close(d));
            crate::endpoint::weida_nng_dialer_drop(d);
            weida_nng_pair1_socket_drop(h);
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
            ok(weida_nng_pair1_socket_new(ctx, null(), &mut h));
            ok(weida_nng_pair1_socket_dial(
                h,
                c"inproc://weida-nng-c-unit-nobody-pair1".as_ptr(),
                &mut dial,
            ));
            // NNG's inproc dialler retries rather than failing: a dial to a
            // name nobody holds waits for the bind, and dropping it ends the wait.
            assert_eq!(
                weida_nng_pair1_socket_dial_op_wait(dial, 0, &mut dialer),
                -WEIDA_NNG_EAGAIN
            );
            weida_nng_pair1_socket_dial_op_drop(dial);

            ok(weida_nng_pair1_socket_listen(
                h,
                c"inproc://weida-nng-c-unit-bound-pair1".as_ptr(),
                &mut listen,
            ));
            ok(settle("the listen", || {
                weida_nng_pair1_socket_listen_op_wait(listen, 0, &mut listener)
            })
            .await);
            assert_ne!(crate::endpoint::weida_nng_listener_id(listener), 0);
            ok(weida_nng_pair1_socket_listen_with(
                h,
                c"inproc://weida-nng-c-unit-bound-pair1".as_ptr(),
                null(),
                &mut again,
            ));
            assert_eq!(
                settle("the second listen", || {
                    weida_nng_pair1_socket_listen_op_wait(again, 0, &mut second)
                })
                .await,
                -WEIDA_NNG_EADDRINUSE
            );
            ok(crate::endpoint::weida_nng_listener_close(listener));
            crate::endpoint::weida_nng_listener_drop(listener);
            weida_nng_pair1_socket_listen_op_drop(listen);
            weida_nng_pair1_socket_listen_op_drop(again);
            weida_nng_pair1_socket_drop(h);
            weida_nng_context_drop(ctx);
        }
    }

    #[test]
    fn a_send_with_no_peer_is_refused_by_try_send() {
        let ctx = context();
        let mut h = null_mut();
        // SAFETY: live handles and writable out-parameters throughout.
        unsafe {
            ok(weida_nng_pair1_socket_new(ctx, null(), &mut h));
            assert_eq!(
                weida_nng_pair1_socket_try_send(h, b"x".as_ptr(), 1),
                -WEIDA_NNG_ETIMEDOUT
            );
            weida_nng_pair1_socket_drop(h);
            weida_nng_context_drop(ctx);
        }
    }

    #[test]
    fn the_hop_ceiling_and_the_drop_count_read_back() {
        let ctx = context();
        let mut h = null_mut();
        // SAFETY: live handles and writable out-parameters throughout.
        unsafe {
            ok(weida_nng_pair1_socket_new(ctx, null(), &mut h));
            assert_eq!(weida_nng_pair1_socket_max_ttl(h), 8);
            assert_eq!(weida_nng_pair1_socket_dropped_over_ttl(h), 0);
            assert_eq!(weida_nng_pair1_socket_max_ttl(null()), 0);
            weida_nng_pair1_socket_drop(h);
            weida_nng_context_drop(ctx);
        }
    }
}
