//! The raw socket and the device: the wire, with the pattern taken out
//! (docs/c/nng.md, "Raw sockets and the device").

use std::ffi::{c_char, c_int};
use std::sync::Arc;

use crate::context::weida_nng_context;
use crate::endpoint::{weida_nng_dialer, weida_nng_listener};
use crate::error::Nng;
use crate::message::weida_nng_message;
use crate::op::{Op, op_drop, op_fd};
use crate::options::{weida_nng_endpoint_options, weida_nng_socket_options};
use crate::pipe::{weida_nng_pipe_infos, weida_nng_pipe_queue};
use crate::socket::{self, Handle, OpHandle, Receiver};
use crate::values::protocol_from;
use weida_c_core::value::Builder;
use weida_c_core::{
    AsOp, Reactor, borrow, guard, guard_void, into_handle, out_ptr, release, write_out,
};
use weida_nng_rs::{Dialer, Forwarded, Listener, Message, PipeId, RawSocket, device};

/// A raw socket of any SP protocol (`RawSocket`): the wire with the pattern's state machine absent. It keeps the handshake, the pairing rule, the framing, the pipes and every bound; it gives up the state machine, the retry, the matching and the header manipulation. Usable from any thread (R5). It has no contexts.
pub struct weida_nng_raw_socket {
    socket: RawSocket,
    recv: Receiver<RawSocket, (PipeId, Message)>,
    reactor: Reactor,
}

impl Handle for weida_nng_raw_socket {
    type Inner = RawSocket;
    fn inner(&self) -> &RawSocket {
        &self.socket
    }
    fn reactor(&self) -> &Reactor {
        &self.reactor
    }
}

/// Opens a raw socket speaking `protocol` on `ctx` (`RawSocket::open`,
/// `RawSocket::with_options`, `nng_<protocol>_open_raw`): any of the eleven
/// `WEIDA_NNG_PROTOCOL_*` constants, otherwise `-WEIDA_NNG_EINVAL`. `options`
/// NULL is the defaults; they are validated here, for the protocol, as for a
/// cooked socket. Release the socket with `weida_nng_raw_socket_drop`.
///
/// # Safety
///
/// `ctx` is NULL or a live context; `options` is NULL or live options; `out`
/// is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_raw_socket_open(
    ctx: *const weida_nng_context,
    protocol: c_int,
    options: *const weida_nng_socket_options,
    out: *mut *mut weida_nng_raw_socket,
) -> c_int {
    guard(|| {
        let protocol = protocol_from(protocol)?;
        // SAFETY: forwarded from this function's contract.
        let rc = unsafe {
            socket::open(
                ctx,
                options,
                out,
                |context, options| RawSocket::with_options(context, protocol, options),
                |reactor, socket| weida_nng_raw_socket {
                    recv: socket::receiver(socket.clone()),
                    reactor,
                    socket,
                },
            )
        };
        if rc < 0 { Err(rc) } else { Ok(rc) }
    })
}

/// The pending `RawSocket::dial` or `RawSocket::dial_with`.
pub struct weida_nng_raw_socket_dial_op {
    op: Arc<Op<Dialer>>,
    _reactor: Reactor,
}

impl AsOp for weida_nng_raw_socket_dial_op {
    type Output = Dialer;
    type Lib = Nng;
    fn op(&self) -> &Op<Dialer> {
        &self.op
    }
}

impl OpHandle<Dialer> for weida_nng_raw_socket_dial_op {
    fn started(op: Arc<Op<Dialer>>, reactor: Reactor) -> Self {
        weida_nng_raw_socket_dial_op {
            op,
            _reactor: reactor,
        }
    }
}

/// Dials `url` (`RawSocket::dial`, `nng_dial`): the dial runs as the op written to
/// `out` and finishes once the peer's protocol header has arrived. A refused
/// first connection is the op's failure and no retry starts; once a pipe has
/// existed the dialler redials it whenever it closes. Release the op with
/// `weida_nng_raw_socket_dial_op_drop`.
///
/// # Safety
///
/// `h` is NULL or a live socket; `url` is NULL or a NUL-terminated string;
/// `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_raw_socket_dial(
    h: *const weida_nng_raw_socket,
    url: *const c_char,
    out: *mut *mut weida_nng_raw_socket_dial_op,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { socket::dial(h, url, std::ptr::null(), out) }
}

/// Dials `url` under this endpoint's own options (`RawSocket::dial_with`); NULL
/// `options` is `weida_nng_raw_socket_dial`.
///
/// # Safety
///
/// `h` is NULL or a live socket; `url` is NULL or a NUL-terminated string;
/// `options` is NULL or live endpoint options; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_raw_socket_dial_with(
    h: *const weida_nng_raw_socket,
    url: *const c_char,
    options: *const weida_nng_endpoint_options,
    out: *mut *mut weida_nng_raw_socket_dial_op,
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
pub unsafe extern "C" fn weida_nng_raw_socket_dial_op_fd(
    op: *const weida_nng_raw_socket_dial_op,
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
pub unsafe extern "C" fn weida_nng_raw_socket_dial_op_wait(
    op: *const weida_nng_raw_socket_dial_op,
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
pub unsafe extern "C" fn weida_nng_raw_socket_dial_op_drop(op: *mut weida_nng_raw_socket_dial_op) {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_drop(op) }
}

/// The pending `RawSocket::listen` or `RawSocket::listen_with`.
pub struct weida_nng_raw_socket_listen_op {
    op: Arc<Op<Listener>>,
    _reactor: Reactor,
}

impl AsOp for weida_nng_raw_socket_listen_op {
    type Output = Listener;
    type Lib = Nng;
    fn op(&self) -> &Op<Listener> {
        &self.op
    }
}

impl OpHandle<Listener> for weida_nng_raw_socket_listen_op {
    fn started(op: Arc<Op<Listener>>, reactor: Reactor) -> Self {
        weida_nng_raw_socket_listen_op {
            op,
            _reactor: reactor,
        }
    }
}

/// Listens on `url` and accepts automatically (`RawSocket::listen`, `nng_listen`):
/// the bind runs as the op written to `out`. Release the op with
/// `weida_nng_raw_socket_listen_op_drop`.
///
/// # Safety
///
/// `h` is NULL or a live socket; `url` is NULL or a NUL-terminated string;
/// `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_raw_socket_listen(
    h: *const weida_nng_raw_socket,
    url: *const c_char,
    out: *mut *mut weida_nng_raw_socket_listen_op,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { socket::listen(h, url, std::ptr::null(), out) }
}

/// Listens on `url` under this endpoint's own options (`RawSocket::listen_with`),
/// which is where a per-listener `recv_max_size` goes; NULL `options` is
/// `weida_nng_raw_socket_listen`.
///
/// # Safety
///
/// `h` is NULL or a live socket; `url` is NULL or a NUL-terminated string;
/// `options` is NULL or live endpoint options; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_raw_socket_listen_with(
    h: *const weida_nng_raw_socket,
    url: *const c_char,
    options: *const weida_nng_endpoint_options,
    out: *mut *mut weida_nng_raw_socket_listen_op,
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
pub unsafe extern "C" fn weida_nng_raw_socket_listen_op_fd(
    op: *const weida_nng_raw_socket_listen_op,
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
pub unsafe extern "C" fn weida_nng_raw_socket_listen_op_wait(
    op: *const weida_nng_raw_socket_listen_op,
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
pub unsafe extern "C" fn weida_nng_raw_socket_listen_op_drop(
    op: *mut weida_nng_raw_socket_listen_op,
) {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_drop(op) }
}

/// Dials `url` without waiting (`RawSocket::dial_nonblocking`,
/// `NNG_FLAG_NONBLOCK`): the dialler exists at once and the pipe appears
/// whenever the peer does, retrying with the reconnect backoff. Release the
/// dialler with `weida_nng_dialer_drop`.
///
/// # Safety
///
/// `h` is NULL or a live socket; `url` is NULL or a NUL-terminated string;
/// `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_raw_socket_dial_nonblocking(
    h: *const weida_nng_raw_socket,
    url: *const c_char,
    out: *mut *mut weida_nng_dialer,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { socket::dial_nonblocking(h, url, out) }
}

/// Installs the queue the socket's pipe events arrive in (`RawSocket::notify`,
/// `nng_pipe_notify`), replacing any installed before; NULL removes the
/// gate and accepts every pipe. See `weida_nng_pipe_queue`: an `AddPre`
/// event waits for its answer.
///
/// # Safety
///
/// `h` is NULL or a live socket; `queue` is NULL or a live queue.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_raw_socket_notify(
    h: *const weida_nng_raw_socket,
    queue: *const weida_nng_pipe_queue,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { socket::notify(h, queue) }
}

/// The pipes the socket holds right now (`RawSocket::pipe_count`); 0 for NULL.
///
/// # Safety
///
/// `h` is NULL or a live socket.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_raw_socket_pipe_count(h: *const weida_nng_raw_socket) -> usize {
    // SAFETY: forwarded from this function's contract.
    unsafe { socket::pipe_count(h) }
}

/// What the socket knows about each of its pipes (`RawSocket::pipe_infos`), as a
/// read-only snapshot in id order. Release it with
/// `weida_nng_pipe_infos_drop`.
///
/// # Safety
///
/// `h` is NULL or a live socket; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_raw_socket_pipe_infos(
    h: *const weida_nng_raw_socket,
    out: *mut *mut weida_nng_pipe_infos,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { socket::pipe_infos(h, out) }
}

/// What the socket speaks (`RawSocket::protocol`): the protocol the socket was opened with; -1 for
/// NULL.
///
/// # Safety
///
/// `h` is NULL or a live socket.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_raw_socket_protocol(h: *const weida_nng_raw_socket) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { socket::protocol(h) }
}

/// A copy of the options the socket runs under (`RawSocket::options`); release
/// it with `weida_nng_socket_options_drop`.
///
/// # Safety
///
/// `h` is NULL or a live socket; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_raw_socket_options(
    h: *const weida_nng_raw_socket,
    out: *mut *mut weida_nng_socket_options,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { socket::options(h, out) }
}

/// Stops dialling and accepting and destroys every pipe, discarding what is
/// queued (`RawSocket::close`, `nng_close`). The handle stays valid until it is
/// dropped; every wait on the socket then ends with
/// `-WEIDA_NNG_EOBJECT_CLOSED`.
///
/// # Safety
///
/// `h` is NULL or a live socket.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_raw_socket_close(h: *const weida_nng_raw_socket) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { socket::close(h) }
}

/// Releases the caller's reference to the socket. Like `RawSocket` itself, the
/// socket closes once the last reference is gone, **after** the messages
/// already queued for each peer have been written; `_close` discards them
/// instead. A wait on the handle returns `-WEIDA_NNG_ECLOSED`. NULL does
/// nothing.
///
/// # Safety
///
/// `h` is NULL or a live socket, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_raw_socket_drop(h: *mut weida_nng_raw_socket) {
    // SAFETY: forwarded from this function's contract.
    guard_void(|| {
        if let Some(h) = unsafe { release(h) } {
            drop(h.recv.close());
        }
    });
}

/// Takes the next message and the pipe it arrived on (try, R3a; `RawSocket::recv`) within `timeout_ms` (R4) and
/// writes it to `out and `out_pipe``. The message's body is exactly the octets that followed the length field, tag stack, hop count and all: raw mode hands back what the application decides on. A take that gives up (`-WEIDA_NNG_EAGAIN`)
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
pub unsafe extern "C" fn weida_nng_raw_socket_recv(
    h: *const weida_nng_raw_socket,
    timeout_ms: i64,
    out_pipe: *mut u32,
    out: *mut *mut weida_nng_message,
) -> c_int {
    guard(|| {
        let (out_pipe, out) = (out_ptr(out_pipe)?, out_ptr(out)?);
        // SAFETY: forwarded from this function's contract.
        let h = unsafe { borrow(h) }?;
        let taken = socket::take(&h.recv, timeout_ms, |socket| {
            Box::pin(async move {
                let taken = socket.recv().await;
                (socket, taken)
            })
        })?;
        let (pipe, message) = taken;
        // SAFETY: both passed `out_ptr`.
        unsafe {
            write_out(out_pipe, pipe.get());
            write_out(out, weida_nng_message::handle(message));
        }
        Ok(0)
    })
}

/// The readiness descriptor of `weida_nng_raw_socket_recv` (R11): readable
/// from a wake until a try returns `-WEIDA_NNG_EAGAIN`. It is raised once
/// when first asked for, so a message that arrived before the first try is
/// not missed: that first try may find nothing, which R11 allows.
///
/// # Safety
///
/// `h` is NULL or a live socket; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_raw_socket_recv_fd(
    h: *const weida_nng_raw_socket,
    out: *mut i64,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let h = unsafe { borrow(h) }?;
        // SAFETY: forwarded from this function's contract.
        unsafe { socket::receiver_fd(&h.recv, out) }
    })
}

/// The pending `RawSocket::send`.
pub struct weida_nng_raw_socket_send_op {
    op: Arc<Op<PipeId>>,
    _reactor: Reactor,
}

impl AsOp for weida_nng_raw_socket_send_op {
    type Output = PipeId;
    type Lib = Nng;
    fn op(&self) -> &Op<PipeId> {
        &self.op
    }
}

/// Sends `m` exactly as given, header then body with nothing added and nothing
/// checked, to the next pipe that can accept it (`RawSocket::send`). The
/// message is copied before the call returns; the send runs as the op
/// written to `out`, and waits there for room under `send_timeout`. Release
/// the op with `weida_nng_raw_socket_send_op_drop`.
///
/// # Safety
///
/// `h` is NULL or a live socket; `m` is NULL or a live message; `out` is NULL
/// or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_raw_socket_send(
    h: *const weida_nng_raw_socket,
    m: *const weida_nng_message,
    out: *mut *mut weida_nng_raw_socket_send_op,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let (h, message) = unsafe { (borrow(h)?, borrow(m)?.get()) };
        let socket = h.socket.clone();
        let reactor = h.reactor.clone();
        let op = Op::start(reactor.exec(), async move { socket.send(message).await });
        // SAFETY: `out` passed `out_ptr`.
        unsafe {
            write_out(
                out,
                into_handle(weida_nng_raw_socket_send_op {
                    op,
                    _reactor: reactor,
                }),
            );
        }
        Ok(0)
    })
}

/// The readiness descriptor of a send op.
///
/// # Safety
///
/// `op` is NULL or a live send op; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_raw_socket_send_op_fd(
    op: *const weida_nng_raw_socket_send_op,
    out: *mut i64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_fd(op, out) }
}

/// Waits up to `timeout_ms` (R4) for the send and writes the id of the pipe
/// the message went to to `out_pipe`. `-WEIDA_NNG_ETIMEDOUT` when no pipe took
/// it within `send_timeout`, `-WEIDA_NNG_EOBJECT_CLOSED` once the socket is
/// closed.
///
/// # Safety
///
/// `op` is NULL or a live send op; `out_pipe` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_raw_socket_send_op_wait(
    op: *const weida_nng_raw_socket_send_op,
    timeout_ms: i64,
    out_pipe: *mut u32,
) -> c_int {
    guard(|| {
        let out = out_ptr(out_pipe)?;
        // SAFETY: forwarded from this function's contract.
        let pipe = unsafe { weida_c_core::op_wait(op, timeout_ms) }?;
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, pipe.get()) };
        Ok(0)
    })
}

/// Releases a send op; one unfinished is aborted. NULL does nothing.
///
/// # Safety
///
/// `op` is NULL or a live send op, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_raw_socket_send_op_drop(op: *mut weida_nng_raw_socket_send_op) {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_drop(op) }
}

/// The pending `RawSocket::send_to`.
pub struct weida_nng_raw_socket_send_to_op {
    op: Arc<Op<()>>,
    _reactor: Reactor,
}

impl AsOp for weida_nng_raw_socket_send_to_op {
    type Output = ();
    type Lib = Nng;
    fn op(&self) -> &Op<()> {
        &self.op
    }
}

/// Sends `m` to one named pipe (`RawSocket::send_to`), which is how a reverse
/// route is followed. The message is copied before the call returns. Release
/// the op with `weida_nng_raw_socket_send_to_op_drop`.
///
/// # Safety
///
/// `h` is NULL or a live socket; `m` is NULL or a live message; `out` is NULL
/// or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_raw_socket_send_to(
    h: *const weida_nng_raw_socket,
    pipe: u32,
    m: *const weida_nng_message,
    out: *mut *mut weida_nng_raw_socket_send_to_op,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let (h, message) = unsafe { (borrow(h)?, borrow(m)?.get()) };
        let socket = h.socket.clone();
        let reactor = h.reactor.clone();
        let op = Op::start(reactor.exec(), async move {
            socket.send_to(PipeId::new(pipe), message).await
        });
        // SAFETY: `out` passed `out_ptr`.
        unsafe {
            write_out(
                out,
                into_handle(weida_nng_raw_socket_send_to_op {
                    op,
                    _reactor: reactor,
                }),
            );
        }
        Ok(0)
    })
}

/// The readiness descriptor of a send_to op.
///
/// # Safety
///
/// `op` is NULL or a live send_to op; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_raw_socket_send_to_op_fd(
    op: *const weida_nng_raw_socket_send_to_op,
    out: *mut i64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_fd(op, out) }
}

/// Waits up to `timeout_ms` (R4) for the send. `-WEIDA_NNG_EOBJECT_CLOSED`
/// when the pipe is gone or the socket closed; a message the pipe cannot take
/// is discarded for the protocols that drop at a full queue.
///
/// # Safety
///
/// `op` is NULL or a live send_to op.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_raw_socket_send_to_op_wait(
    op: *const weida_nng_raw_socket_send_to_op,
    timeout_ms: i64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { socket::unit_wait(op, timeout_ms) }
}

/// Releases a send_to op; one unfinished is aborted. NULL does nothing.
///
/// # Safety
///
/// `op` is NULL or a live send_to op, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_raw_socket_send_to_op_drop(
    op: *mut weida_nng_raw_socket_send_to_op,
) {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_drop(op) }
}

/// Offers `m` to every pipe (`RawSocket::send_to_all`), which is what a raw
/// PUB, BUS or SURVEYOR send is. Never waits. `*out_queued` and `*out_dropped`
/// receive how many copies were queued and dropped.
///
/// # Safety
///
/// `h` is NULL or a live socket; `m` is NULL or a live message; `out_queued`
/// and `out_dropped` are NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_raw_socket_send_to_all(
    h: *const weida_nng_raw_socket,
    m: *const weida_nng_message,
    out_queued: *mut usize,
    out_dropped: *mut usize,
) -> c_int {
    guard(|| {
        let (out_queued, out_dropped) = (out_ptr(out_queued)?, out_ptr(out_dropped)?);
        // SAFETY: forwarded from this function's contract.
        let (h, message) = unsafe { (borrow(h)?, borrow(m)?.get()) };
        let broadcast = h.socket.send_to_all(&message);
        // SAFETY: both passed `out_ptr`.
        unsafe { socket::write_broadcast(out_queued, out_dropped, broadcast) };
        Ok(0)
    })
}

/// Offers `m` to every pipe except `pipe` (`RawSocket::send_to_all_excluding`):
/// a raw BUS re-broadcast, which excludes the incoming pipe so that it does
/// not reflect in a one-socket device.
///
/// # Safety
///
/// As for `weida_nng_raw_socket_send_to_all`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_raw_socket_send_to_all_excluding(
    h: *const weida_nng_raw_socket,
    pipe: u32,
    m: *const weida_nng_message,
    out_queued: *mut usize,
    out_dropped: *mut usize,
) -> c_int {
    guard(|| {
        let (out_queued, out_dropped) = (out_ptr(out_queued)?, out_ptr(out_dropped)?);
        // SAFETY: forwarded from this function's contract.
        let (h, message) = unsafe { (borrow(h)?, borrow(m)?.get()) };
        let broadcast = h.socket.send_to_all_excluding(PipeId::new(pipe), &message);
        // SAFETY: both passed `out_ptr`.
        unsafe { socket::write_broadcast(out_queued, out_dropped, broadcast) };
        Ok(0)
    })
}

/// The pending `device`.
pub struct weida_nng_device_op {
    op: Arc<Op<Forwarded>>,
    _reactor: Reactor,
}

impl AsOp for weida_nng_device_op {
    type Output = Forwarded;
    type Lib = Nng;
    fn op(&self) -> &Op<Forwarded> {
        &self.op
    }
}

/// Forwards messages between two raw sockets, in both directions, until
/// either is closed (`device`, `nng_device`), as the op written to `out`. The
/// two sockets must speak protocols that pair, otherwise the op fails with
/// `-WEIDA_NNG_ENOTSUP`. The device adds no processing and no retry: it does
/// the header bookkeeping the topology needs, pushing and popping the tag
/// stack, bounding the PAIR v1 hop count, excluding the ingress pipe of a BUS.
/// Closing either socket ends it. Dropping the op aborts it. Release it with
/// `weida_nng_device_op_drop`.
///
/// # Safety
///
/// `first` and `second` are NULL or live raw sockets; `out` is NULL or
/// writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_device(
    first: *const weida_nng_raw_socket,
    second: *const weida_nng_raw_socket,
    out: *mut *mut weida_nng_device_op,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let (first, second) = unsafe { (borrow(first)?, borrow(second)?) };
        let (a, b) = (first.socket.clone(), second.socket.clone());
        let reactor = first.reactor.clone();
        let op = Op::start(reactor.exec(), async move { device(&a, &b).await });
        // SAFETY: `out` passed `out_ptr`.
        unsafe {
            write_out(
                out,
                into_handle(weida_nng_device_op {
                    op,
                    _reactor: reactor,
                }),
            );
        }
        Ok(0)
    })
}

/// The readiness descriptor of a device op.
///
/// # Safety
///
/// `op` is NULL or a live device op; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_device_op_fd(
    op: *const weida_nng_device_op,
    out: *mut i64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_fd(op, out) }
}

/// Waits up to `timeout_ms` (R4) for the device to end and writes what it did
/// (`Forwarded`): `*out_forwarded` messages handed to the other socket,
/// `*out_dropped` dropped (a hop count past the ceiling, a malformed tag stack,
/// a reverse route whose pipe has gone, a peer that could not take the copy;
/// every one silent on the wire).
///
/// # Safety
///
/// `op` is NULL or a live device op; `out_forwarded` and `out_dropped` are
/// NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_device_op_wait(
    op: *const weida_nng_device_op,
    timeout_ms: i64,
    out_forwarded: *mut u64,
    out_dropped: *mut u64,
) -> c_int {
    guard(|| {
        let (out_forwarded, out_dropped) = (out_ptr(out_forwarded)?, out_ptr(out_dropped)?);
        // SAFETY: forwarded from this function's contract.
        let forwarded = unsafe { weida_c_core::op_wait(op, timeout_ms) }?;
        // SAFETY: both passed `out_ptr`.
        unsafe {
            write_out(out_forwarded, forwarded.forwarded);
            write_out(out_dropped, forwarded.dropped);
        }
        Ok(0)
    })
}

/// Releases a device op; one unfinished is aborted, which ends the forwarding.
/// NULL does nothing.
///
/// # Safety
///
/// `op` is NULL or a live device op, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_device_op_drop(op: *mut weida_nng_device_op) {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_drop(op) }
}

#[cfg(test)]
mod raw_tests {
    use super::*;
    use crate::context::{weida_nng_context_drop, weida_nng_context_socket_count};
    use crate::error::{WEIDA_NNG_EADDRINUSE, WEIDA_NNG_EADDRINVAL, WEIDA_NNG_EINVALID_VALUE};
    use crate::machinery::{WEIDA_NNG_EAGAIN, WEIDA_NNG_EINVAL};
    use crate::options::{
        weida_nng_socket_options_drop, weida_nng_socket_options_new,
        weida_nng_socket_options_recv_max_size, weida_nng_socket_options_set_max_pipes,
    };
    use crate::pipe::{weida_nng_pipe_infos_drop, weida_nng_pipe_infos_len};
    use crate::testing::{context, ok, settle};
    use crate::values::WEIDA_NNG_PROTOCOL_REP;
    use std::ptr::{null, null_mut};

    #[test]
    fn a_socket_is_made_on_a_context_and_reports_what_it_speaks() {
        let ctx = context();
        let (mut h, mut infos, mut options) = (null_mut(), null_mut(), null_mut());
        // SAFETY: live handles and writable out-parameters throughout.
        unsafe {
            ok(weida_nng_raw_socket_open(
                ctx,
                crate::values::WEIDA_NNG_PROTOCOL_REP,
                null(),
                &mut h,
            ));
            assert_eq!(weida_nng_context_socket_count(ctx), 1);
            assert_eq!(weida_nng_raw_socket_protocol(h), WEIDA_NNG_PROTOCOL_REP);
            assert_eq!(weida_nng_raw_socket_pipe_count(h), 0);
            ok(weida_nng_raw_socket_pipe_infos(h, &mut infos));
            assert_eq!(weida_nng_pipe_infos_len(infos), 0);
            weida_nng_pipe_infos_drop(infos);
            ok(weida_nng_raw_socket_options(h, &mut options));
            assert_eq!(weida_nng_socket_options_recv_max_size(options), 1 << 20);
            weida_nng_socket_options_drop(options);
            ok(weida_nng_raw_socket_close(h));
            weida_nng_raw_socket_drop(h);
            assert_eq!(
                weida_nng_raw_socket_open(
                    null(),
                    crate::values::WEIDA_NNG_PROTOCOL_REP,
                    null(),
                    &mut h
                ),
                -WEIDA_NNG_EINVAL
            );
            assert_eq!(weida_nng_raw_socket_protocol(null()), -1);
            assert_eq!(weida_nng_raw_socket_pipe_count(null()), 0);
            weida_nng_raw_socket_drop(null_mut());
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
                weida_nng_raw_socket_open(ctx, crate::values::WEIDA_NNG_PROTOCOL_REP, o, &mut h),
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
            ok(weida_nng_raw_socket_open(
                ctx,
                crate::values::WEIDA_NNG_PROTOCOL_REP,
                null(),
                &mut h,
            ));
            assert_eq!(
                weida_nng_raw_socket_dial_nonblocking(h, c"orders".as_ptr(), &mut d),
                -WEIDA_NNG_EADDRINVAL
            );
            ok(weida_nng_raw_socket_dial_nonblocking(
                h,
                c"inproc://weida-nng-c-unit-nonblocking-raw".as_ptr(),
                &mut d,
            ));
            assert_ne!(crate::endpoint::weida_nng_dialer_id(d), 0);
            let mut len = 0;
            let url = crate::endpoint::weida_nng_dialer_url(d, &mut len);
            assert_eq!(
                std::slice::from_raw_parts(url.cast::<u8>(), len),
                b"inproc://weida-nng-c-unit-nonblocking-raw"
            );
            ok(crate::endpoint::weida_nng_dialer_endpoint(d, &mut e));
            assert_eq!(
                crate::endpoint::weida_nng_endpoint_transport(e),
                crate::values::WEIDA_NNG_TRANSPORT_INPROC
            );
            crate::endpoint::weida_nng_endpoint_drop(e);
            ok(crate::endpoint::weida_nng_dialer_close(d));
            crate::endpoint::weida_nng_dialer_drop(d);
            weida_nng_raw_socket_drop(h);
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
            ok(weida_nng_raw_socket_open(
                ctx,
                crate::values::WEIDA_NNG_PROTOCOL_REP,
                null(),
                &mut h,
            ));
            ok(weida_nng_raw_socket_dial(
                h,
                c"inproc://weida-nng-c-unit-nobody-raw".as_ptr(),
                &mut dial,
            ));
            // NNG's inproc dialler retries rather than failing: a dial to a
            // name nobody holds waits for the bind, and dropping it ends the wait.
            assert_eq!(
                weida_nng_raw_socket_dial_op_wait(dial, 0, &mut dialer),
                -WEIDA_NNG_EAGAIN
            );
            weida_nng_raw_socket_dial_op_drop(dial);

            ok(weida_nng_raw_socket_listen(
                h,
                c"inproc://weida-nng-c-unit-bound-raw".as_ptr(),
                &mut listen,
            ));
            ok(settle("the listen", || {
                weida_nng_raw_socket_listen_op_wait(listen, 0, &mut listener)
            })
            .await);
            assert_ne!(crate::endpoint::weida_nng_listener_id(listener), 0);
            ok(weida_nng_raw_socket_listen_with(
                h,
                c"inproc://weida-nng-c-unit-bound-raw".as_ptr(),
                null(),
                &mut again,
            ));
            assert_eq!(
                settle("the second listen", || weida_nng_raw_socket_listen_op_wait(
                    again,
                    0,
                    &mut second
                ))
                .await,
                -WEIDA_NNG_EADDRINUSE
            );
            ok(crate::endpoint::weida_nng_listener_close(listener));
            crate::endpoint::weida_nng_listener_drop(listener);
            weida_nng_raw_socket_listen_op_drop(listen);
            weida_nng_raw_socket_listen_op_drop(again);
            weida_nng_raw_socket_drop(h);
            weida_nng_context_drop(ctx);
        }
    }

    #[test]
    fn a_raw_socket_has_no_state_machine_and_every_protocol_opens() {
        let ctx = context();
        let (mut h, mut m, mut sent) = (null_mut(), null_mut(), null_mut());
        let (mut queued, mut dropped) = (9usize, 9usize);
        // SAFETY: live handles and writable out-parameters throughout.
        unsafe {
            for protocol in [
                crate::values::WEIDA_NNG_PROTOCOL_PAIR0,
                crate::values::WEIDA_NNG_PROTOCOL_PAIR1,
                crate::values::WEIDA_NNG_PROTOCOL_PUB,
                crate::values::WEIDA_NNG_PROTOCOL_SUB,
                crate::values::WEIDA_NNG_PROTOCOL_REQ,
                crate::values::WEIDA_NNG_PROTOCOL_REP,
                crate::values::WEIDA_NNG_PROTOCOL_PUSH,
                crate::values::WEIDA_NNG_PROTOCOL_PULL,
                crate::values::WEIDA_NNG_PROTOCOL_SURVEYOR,
                crate::values::WEIDA_NNG_PROTOCOL_RESPONDENT,
                crate::values::WEIDA_NNG_PROTOCOL_BUS,
            ] {
                ok(weida_nng_raw_socket_open(ctx, protocol, null(), &mut h));
                assert_eq!(weida_nng_raw_socket_protocol(h), protocol);
                weida_nng_raw_socket_drop(h);
            }
            assert_eq!(
                weida_nng_raw_socket_open(ctx, 3, null(), &mut h),
                -WEIDA_NNG_EINVAL
            );

            ok(weida_nng_raw_socket_open(
                ctx,
                crate::values::WEIDA_NNG_PROTOCOL_BUS,
                null(),
                &mut h,
            ));
            ok(crate::message::weida_nng_message_from_body(
                b"x".as_ptr(),
                1,
                &mut m,
            ));
            ok(weida_nng_raw_socket_send_to_all(
                h,
                m,
                &mut queued,
                &mut dropped,
            ));
            assert_eq!((queued, dropped), (0, 0));
            ok(weida_nng_raw_socket_send_to_all_excluding(
                h,
                4,
                m,
                &mut queued,
                &mut dropped,
            ));
            assert_eq!((queued, dropped), (0, 0));
            ok(weida_nng_raw_socket_send(h, m, &mut sent));
            assert_eq!(
                weida_nng_raw_socket_send_op_wait(sent, 0, &mut 0u32),
                -WEIDA_NNG_EAGAIN
            );
            weida_nng_raw_socket_send_op_drop(sent);
            let mut pipe = 0u32;
            let mut got = null_mut();
            assert_eq!(
                weida_nng_raw_socket_recv(h, 0, &mut pipe, &mut got),
                -WEIDA_NNG_EAGAIN
            );
            crate::message::weida_nng_message_drop(m);
            weida_nng_raw_socket_drop(h);
            weida_nng_context_drop(ctx);
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_device_between_protocols_that_do_not_pair_is_refused() {
        let ctx = context();
        let (mut a, mut b, mut op) = (null_mut(), null_mut(), null_mut());
        let (mut forwarded, mut dropped) = (0u64, 0u64);
        // SAFETY: live handles and writable out-parameters throughout.
        unsafe {
            ok(weida_nng_raw_socket_open(
                ctx,
                crate::values::WEIDA_NNG_PROTOCOL_REP,
                null(),
                &mut a,
            ));
            ok(weida_nng_raw_socket_open(
                ctx,
                crate::values::WEIDA_NNG_PROTOCOL_PULL,
                null(),
                &mut b,
            ));
            ok(weida_nng_device(a, b, &mut op));
            assert_eq!(
                settle("the refused device", || weida_nng_device_op_wait(
                    op,
                    0,
                    &mut forwarded,
                    &mut dropped
                ))
                .await,
                -crate::error::WEIDA_NNG_ENOTSUP
            );
            weida_nng_device_op_drop(op);
            assert_eq!(weida_nng_device(null(), b, &mut op), -WEIDA_NNG_EINVAL);
            weida_nng_raw_socket_drop(a);
            weida_nng_raw_socket_drop(b);
            weida_nng_context_drop(ctx);
        }
    }
}
