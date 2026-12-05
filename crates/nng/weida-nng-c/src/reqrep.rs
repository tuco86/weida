//! REQ and REP: request and reply, and the contexts each has
//! (docs/c/nng.md, "Request and reply").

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
use weida_c_core::{
    AsOp, Reactor, borrow, guard, guard_or, guard_void, into_handle, out_ptr, release, write_out,
};
use weida_nng_rs::{Dialer, Listener, Message, RepCtx, RepSocket, ReqCtx, ReqSocket};

/// A REQ socket (`ReqSocket`): one outstanding request per context, resent until answered. Usable from any thread (R5). Its own `_send` and `_recv` use the socket's implicit context; `_context` opens more, each with its own request and resend deadline.
pub struct weida_nng_req_socket {
    socket: ReqSocket,
    recv: Receiver<ReqSocket, Message>,
    reactor: Reactor,
}

impl Handle for weida_nng_req_socket {
    type Inner = ReqSocket;
    fn inner(&self) -> &ReqSocket {
        &self.socket
    }
    fn reactor(&self) -> &Reactor {
        &self.reactor
    }
}

/// Creates a REQ socket on `ctx` (`ReqSocket::new`, `ReqSocket::with_options`).
/// `options` NULL is the defaults; they are validated here, for this protocol,
/// by the Rust library: `-WEIDA_NNG_EINVALID_VALUE` for a value it refuses and
/// `-WEIDA_NNG_ENOTSUP` for an option that means nothing for REQ
/// (docs/c/nng.md, "Options"). `-WEIDA_NNG_ENOFILES` when the context already
/// holds its ceiling of sockets, `-WEIDA_NNG_EOBJECT_CLOSED` once it is shut
/// down. Release the socket with `weida_nng_req_socket_drop`.
///
/// # Safety
///
/// `ctx` is NULL or a live context; `options` is NULL or live options; `out`
/// is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_req_socket_new(
    ctx: *const weida_nng_context,
    options: *const weida_nng_socket_options,
    out: *mut *mut weida_nng_req_socket,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe {
        socket::open(
            ctx,
            options,
            out,
            ReqSocket::with_options,
            |reactor, socket| weida_nng_req_socket {
                recv: socket::receiver(socket.clone()),
                reactor,
                socket,
            },
        )
    }
}

/// The pending `ReqSocket::dial` or `ReqSocket::dial_with`.
pub struct weida_nng_req_socket_dial_op {
    op: Arc<Op<Dialer>>,
    _reactor: Reactor,
}

impl AsOp for weida_nng_req_socket_dial_op {
    type Output = Dialer;
    type Lib = Nng;
    fn op(&self) -> &Op<Dialer> {
        &self.op
    }
}

impl OpHandle<Dialer> for weida_nng_req_socket_dial_op {
    fn started(op: Arc<Op<Dialer>>, reactor: Reactor) -> Self {
        weida_nng_req_socket_dial_op {
            op,
            _reactor: reactor,
        }
    }
}

/// Dials `url` (`ReqSocket::dial`, `nng_dial`): the dial runs as the op written to
/// `out` and finishes once the peer's protocol header has arrived. A refused
/// first connection is the op's failure and no retry starts; once a pipe has
/// existed the dialler redials it whenever it closes. Release the op with
/// `weida_nng_req_socket_dial_op_drop`.
///
/// # Safety
///
/// `h` is NULL or a live socket; `url` is NULL or a NUL-terminated string;
/// `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_req_socket_dial(
    h: *const weida_nng_req_socket,
    url: *const c_char,
    out: *mut *mut weida_nng_req_socket_dial_op,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { socket::dial(h, url, std::ptr::null(), out) }
}

/// Dials `url` under this endpoint's own options (`ReqSocket::dial_with`); NULL
/// `options` is `weida_nng_req_socket_dial`.
///
/// # Safety
///
/// `h` is NULL or a live socket; `url` is NULL or a NUL-terminated string;
/// `options` is NULL or live endpoint options; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_req_socket_dial_with(
    h: *const weida_nng_req_socket,
    url: *const c_char,
    options: *const weida_nng_endpoint_options,
    out: *mut *mut weida_nng_req_socket_dial_op,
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
pub unsafe extern "C" fn weida_nng_req_socket_dial_op_fd(
    op: *const weida_nng_req_socket_dial_op,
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
pub unsafe extern "C" fn weida_nng_req_socket_dial_op_wait(
    op: *const weida_nng_req_socket_dial_op,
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
pub unsafe extern "C" fn weida_nng_req_socket_dial_op_drop(op: *mut weida_nng_req_socket_dial_op) {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_drop(op) }
}

/// The pending `ReqSocket::listen` or `ReqSocket::listen_with`.
pub struct weida_nng_req_socket_listen_op {
    op: Arc<Op<Listener>>,
    _reactor: Reactor,
}

impl AsOp for weida_nng_req_socket_listen_op {
    type Output = Listener;
    type Lib = Nng;
    fn op(&self) -> &Op<Listener> {
        &self.op
    }
}

impl OpHandle<Listener> for weida_nng_req_socket_listen_op {
    fn started(op: Arc<Op<Listener>>, reactor: Reactor) -> Self {
        weida_nng_req_socket_listen_op {
            op,
            _reactor: reactor,
        }
    }
}

/// Listens on `url` and accepts automatically (`ReqSocket::listen`, `nng_listen`):
/// the bind runs as the op written to `out`. Release the op with
/// `weida_nng_req_socket_listen_op_drop`.
///
/// # Safety
///
/// `h` is NULL or a live socket; `url` is NULL or a NUL-terminated string;
/// `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_req_socket_listen(
    h: *const weida_nng_req_socket,
    url: *const c_char,
    out: *mut *mut weida_nng_req_socket_listen_op,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { socket::listen(h, url, std::ptr::null(), out) }
}

/// Listens on `url` under this endpoint's own options (`ReqSocket::listen_with`),
/// which is where a per-listener `recv_max_size` goes; NULL `options` is
/// `weida_nng_req_socket_listen`.
///
/// # Safety
///
/// `h` is NULL or a live socket; `url` is NULL or a NUL-terminated string;
/// `options` is NULL or live endpoint options; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_req_socket_listen_with(
    h: *const weida_nng_req_socket,
    url: *const c_char,
    options: *const weida_nng_endpoint_options,
    out: *mut *mut weida_nng_req_socket_listen_op,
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
pub unsafe extern "C" fn weida_nng_req_socket_listen_op_fd(
    op: *const weida_nng_req_socket_listen_op,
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
pub unsafe extern "C" fn weida_nng_req_socket_listen_op_wait(
    op: *const weida_nng_req_socket_listen_op,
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
pub unsafe extern "C" fn weida_nng_req_socket_listen_op_drop(
    op: *mut weida_nng_req_socket_listen_op,
) {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_drop(op) }
}

/// Dials `url` without waiting (`ReqSocket::dial_nonblocking`,
/// `NNG_FLAG_NONBLOCK`): the dialler exists at once and the pipe appears
/// whenever the peer does, retrying with the reconnect backoff. Release the
/// dialler with `weida_nng_dialer_drop`.
///
/// # Safety
///
/// `h` is NULL or a live socket; `url` is NULL or a NUL-terminated string;
/// `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_req_socket_dial_nonblocking(
    h: *const weida_nng_req_socket,
    url: *const c_char,
    out: *mut *mut weida_nng_dialer,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { socket::dial_nonblocking(h, url, out) }
}

/// Installs the queue the socket's pipe events arrive in (`ReqSocket::notify`,
/// `nng_pipe_notify`), replacing any installed before; NULL removes the
/// gate and accepts every pipe. See `weida_nng_pipe_queue`: an `AddPre`
/// event waits for its answer.
///
/// # Safety
///
/// `h` is NULL or a live socket; `queue` is NULL or a live queue.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_req_socket_notify(
    h: *const weida_nng_req_socket,
    queue: *const weida_nng_pipe_queue,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { socket::notify(h, queue) }
}

/// The pipes the socket holds right now (`ReqSocket::pipe_count`); 0 for NULL.
///
/// # Safety
///
/// `h` is NULL or a live socket.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_req_socket_pipe_count(h: *const weida_nng_req_socket) -> usize {
    // SAFETY: forwarded from this function's contract.
    unsafe { socket::pipe_count(h) }
}

/// What the socket knows about each of its pipes (`ReqSocket::pipe_infos`), as a
/// read-only snapshot in id order. Release it with
/// `weida_nng_pipe_infos_drop`.
///
/// # Safety
///
/// `h` is NULL or a live socket; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_req_socket_pipe_infos(
    h: *const weida_nng_req_socket,
    out: *mut *mut weida_nng_pipe_infos,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { socket::pipe_infos(h, out) }
}

/// What the socket speaks (`ReqSocket::protocol`): `WEIDA_NNG_PROTOCOL_REQ`; -1 for
/// NULL.
///
/// # Safety
///
/// `h` is NULL or a live socket.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_req_socket_protocol(h: *const weida_nng_req_socket) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { socket::protocol(h) }
}

/// A copy of the options the socket runs under (`ReqSocket::options`); release
/// it with `weida_nng_socket_options_drop`.
///
/// # Safety
///
/// `h` is NULL or a live socket; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_req_socket_options(
    h: *const weida_nng_req_socket,
    out: *mut *mut weida_nng_socket_options,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { socket::options(h, out) }
}

/// Stops dialling and accepting and destroys every pipe, discarding what is
/// queued (`ReqSocket::close`, `nng_close`). The handle stays valid until it is
/// dropped; every wait on the socket then ends with
/// `-WEIDA_NNG_EOBJECT_CLOSED`.
///
/// # Safety
///
/// `h` is NULL or a live socket.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_req_socket_close(h: *const weida_nng_req_socket) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { socket::close(h) }
}

/// Releases the caller's reference to the socket. Like `ReqSocket` itself, the
/// socket closes once the last reference is gone, **after** the messages
/// already queued for each peer have been written; `_close` discards them
/// instead. A wait on the handle returns `-WEIDA_NNG_ECLOSED`. NULL does
/// nothing.
///
/// # Safety
///
/// `h` is NULL or a live socket, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_req_socket_drop(h: *mut weida_nng_req_socket) {
    // SAFETY: forwarded from this function's contract.
    guard_void(|| {
        if let Some(h) = unsafe { release(h) } {
            drop(h.recv.close());
        }
    });
}

/// Takes the next message (try, R3a; `ReqSocket::recv`) within `timeout_ms` (R4) and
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
pub unsafe extern "C" fn weida_nng_req_socket_recv(
    h: *const weida_nng_req_socket,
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

/// The readiness descriptor of `weida_nng_req_socket_recv` (R11): readable
/// from a wake until a try returns `-WEIDA_NNG_EAGAIN`. It is raised once
/// when first asked for, so a message that arrived before the first try is
/// not missed: that first try may find nothing, which R11 allows.
///
/// # Safety
///
/// `h` is NULL or a live socket; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_req_socket_recv_fd(
    h: *const weida_nng_req_socket,
    out: *mut i64,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let h = unsafe { borrow(h) }?;
        // SAFETY: forwarded from this function's contract.
        unsafe { socket::receiver_fd(&h.recv, out) }
    })
}

/// The pending `ReqSocket::send`.
pub struct weida_nng_req_socket_send_op {
    op: Arc<Op<()>>,
    _reactor: Reactor,
}

impl AsOp for weida_nng_req_socket_send_op {
    type Output = ();
    type Lib = Nng;
    fn op(&self) -> &Op<()> {
        &self.op
    }
}

impl OpHandle<()> for weida_nng_req_socket_send_op {
    fn started(op: Arc<Op<()>>, reactor: Reactor) -> Self {
        weida_nng_req_socket_send_op {
            op,
            _reactor: reactor,
        }
    }
}

/// Sends `data` as a request on the socket's own context, to one of the available repliers. The request ID goes out with its terminal bit set; a second send cancels interest in the first reply and a late old reply is discarded (`ReqSocket::send`). The body is copied before the call returns; the
/// send runs as the op written to `out`, and waits there for room under
/// `send_timeout`. Release the op with `weida_nng_req_socket_send_op_drop`.
/// The wait ends once the request is queued; the reply is `weida_nng_req_socket_recv`.
///
/// # Safety
///
/// `h` is NULL or a live socket; `data` is NULL or `len` readable bytes;
/// `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_req_socket_send(
    h: *const weida_nng_req_socket,
    data: *const u8,
    len: usize,
    out: *mut *mut weida_nng_req_socket_send_op,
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
pub unsafe extern "C" fn weida_nng_req_socket_send_op_fd(
    op: *const weida_nng_req_socket_send_op,
    out: *mut i64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_fd(op, out) }
}

/// Waits up to `timeout_ms` (R4) for the send. `0` once the request is queued; `-WEIDA_NNG_ETIMEDOUT` when no peer took it within `send_timeout`, `-WEIDA_NNG_EOBJECT_CLOSED` once the socket is closed.
///
/// # Safety
///
/// `op` is NULL or a live send op.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_req_socket_send_op_wait(
    op: *const weida_nng_req_socket_send_op,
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
pub unsafe extern "C" fn weida_nng_req_socket_send_op_drop(op: *mut weida_nng_req_socket_send_op) {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_drop(op) }
}

/// Opens a REQ context (`ReqSocket::context`, `nng_ctx_open`): a context with its own request ID, its own resend deadline and its own outstanding request, over this socket's pipes. Release it with
/// `weida_nng_req_ctx_drop`.
///
/// # Safety
///
/// `h` is NULL or a live socket; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_req_socket_context(
    h: *const weida_nng_req_socket,
    out: *mut *mut weida_nng_req_ctx,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let h = unsafe { borrow(h) }?;
        let ctx = h.socket.context();
        // SAFETY: `out` passed `out_ptr`.
        unsafe {
            write_out(
                out,
                into_handle(weida_nng_req_ctx::new(h.reactor.clone(), ctx)),
            )
        };
        Ok(0)
    })
}

/// Opens the socket's own REQ context (`ReqSocket::implicit_context`, `nng_ctx_open`): the context the socket's own `_send` and `_recv` use, as a handle of its own (it shares the transaction). Release it with
/// `weida_nng_req_ctx_drop`.
///
/// # Safety
///
/// `h` is NULL or a live socket; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_req_socket_implicit_context(
    h: *const weida_nng_req_socket,
    out: *mut *mut weida_nng_req_ctx,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let h = unsafe { borrow(h) }?;
        let ctx = h.socket.implicit_context();
        // SAFETY: `out` passed `out_ptr`.
        unsafe {
            write_out(
                out,
                into_handle(weida_nng_req_ctx::new(h.reactor.clone(), ctx)),
            )
        };
        Ok(0)
    })
}

/// `NNG_OPT_REQ_RESENDTIME` in microseconds (`ReqSocket::resend_time`, R7): how
/// long a context waits for its reply before sending the request again; 0 for
/// NULL.
///
/// # Safety
///
/// `h` is NULL or a live socket.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_req_socket_resend_time_us(
    h: *const weida_nng_req_socket,
) -> u64 {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || {
        unsafe { borrow(h) }.map_or(0, |h| {
            u64::try_from(h.socket.resend_time().as_micros()).unwrap_or(u64::MAX)
        })
    })
}

/// One REQ transaction (`ReqCtx`, `nng_ctx`): its own state over the socket's
/// pipes. Usable from any thread (R5); a send or receive on it is as on the
/// socket.
pub struct weida_nng_req_ctx {
    ctx: ReqCtx,
    recv: Receiver<ReqCtx, Message>,
    reactor: Reactor,
}

impl weida_nng_req_ctx {
    fn new(reactor: Reactor, ctx: ReqCtx) -> weida_nng_req_ctx {
        weida_nng_req_ctx {
            recv: socket::receiver(ctx.clone()),
            reactor,
            ctx,
        }
    }
}

impl Handle for weida_nng_req_ctx {
    type Inner = ReqCtx;
    fn inner(&self) -> &ReqCtx {
        &self.ctx
    }
    fn reactor(&self) -> &Reactor {
        &self.reactor
    }
}

/// This context's id (`ReqCtx::id`, `nng_ctx_id`); 0 for NULL.
///
/// # Safety
///
/// `c` is NULL or a live context.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_req_ctx_id(c: *const weida_nng_req_ctx) -> u64 {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || unsafe { borrow(c) }.map_or(0, |c| c.ctx.id().get()))
}

/// The pending `ReqCtx::send`.
pub struct weida_nng_req_ctx_send_op {
    op: Arc<Op<()>>,
    _reactor: Reactor,
}

impl AsOp for weida_nng_req_ctx_send_op {
    type Output = ();
    type Lib = Nng;
    fn op(&self) -> &Op<()> {
        &self.op
    }
}

impl OpHandle<()> for weida_nng_req_ctx_send_op {
    fn started(op: Arc<Op<()>>, reactor: Reactor) -> Self {
        weida_nng_req_ctx_send_op {
            op,
            _reactor: reactor,
        }
    }
}

/// Sends `data` as a request on this context, to one of the available repliers. A second send cancels interest in the first reply (`ReqCtx::send`). The body is copied before the call returns;
/// the send runs as the op written to `out`. Release the op with
/// `weida_nng_req_ctx_send_op_drop`.
///
/// # Safety
///
/// `c` is NULL or a live context; `data` is NULL or `len` readable bytes;
/// `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_req_ctx_send(
    c: *const weida_nng_req_ctx,
    data: *const u8,
    len: usize,
    out: *mut *mut weida_nng_req_ctx_send_op,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe {
        socket::send_start(c, data, len, out, |ctx, body| {
            Box::pin(async move { ctx.send(body).await })
        })
    }
}

/// The readiness descriptor of a send op.
///
/// # Safety
///
/// `op` is NULL or a live send op; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_req_ctx_send_op_fd(
    op: *const weida_nng_req_ctx_send_op,
    out: *mut i64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_fd(op, out) }
}

/// Waits up to `timeout_ms` (R4) for the send. `0` once the request is queued; `-WEIDA_NNG_ETIMEDOUT` when no peer took it within `send_timeout`.
///
/// # Safety
///
/// `op` is NULL or a live send op.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_req_ctx_send_op_wait(
    op: *const weida_nng_req_ctx_send_op,
    timeout_ms: i64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { socket::unit_wait(op, timeout_ms) }
}

/// Releases a send op; one unfinished is aborted. NULL does nothing.
///
/// # Safety
///
/// `op` is NULL or a live send op, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_req_ctx_send_op_drop(op: *mut weida_nng_req_ctx_send_op) {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_drop(op) }
}

/// Takes the reply to this context's outstanding request (try, R3a; `ReqCtx::recv`) within `timeout_ms` (R4), written to
/// `out`. `-WEIDA_NNG_ESTATE` when there is no outstanding request. A take that gives up (`-WEIDA_NNG_EAGAIN`) stays in flight:
/// the next call resumes it. A second concurrent receive on one context is
/// `-WEIDA_NNG_ESTATE` in Rust; here concurrent callers serialise on the
/// handle (R5). Release the message with `weida_nng_message_drop`.
///
/// # Safety
///
/// `c` is NULL or a live context; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_req_ctx_recv(
    c: *const weida_nng_req_ctx,
    timeout_ms: i64,
    out: *mut *mut weida_nng_message,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let c = unsafe { borrow(c) }?;
        let message = socket::take(&c.recv, timeout_ms, |ctx| {
            Box::pin(async move {
                let taken = ctx.recv().await;
                (ctx, taken)
            })
        })?;
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, weida_nng_message::handle(message)) };
        Ok(0)
    })
}

/// The readiness descriptor of `weida_nng_req_ctx_recv` (R11), raised once
/// when first asked for.
///
/// # Safety
///
/// `c` is NULL or a live context; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_req_ctx_recv_fd(
    c: *const weida_nng_req_ctx,
    out: *mut i64,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let c = unsafe { borrow(c) }?;
        // SAFETY: forwarded from this function's contract.
        unsafe { socket::receiver_fd(&c.recv, out) }
    })
}

/// Releases a context: the transaction in it is forgotten, as in Rust when the
/// last clone goes, and a wait on the handle returns `-WEIDA_NNG_ECLOSED`.
/// NULL does nothing.
///
/// # Safety
///
/// `c` is NULL or a live context, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_req_ctx_drop(c: *mut weida_nng_req_ctx) {
    // SAFETY: forwarded from this function's contract.
    guard_void(|| {
        if let Some(c) = unsafe { release(c) } {
            drop(c.recv.close());
        }
    });
}

/// A REP socket (`RepSocket`): receives requests and answers each. Usable from any thread (R5). Its own `_recv` and `_send` use the socket's implicit context; `_context` opens more, so several requests are processed in parallel over one socket.
pub struct weida_nng_rep_socket {
    socket: RepSocket,
    recv: Receiver<RepSocket, Message>,
    reactor: Reactor,
}

impl Handle for weida_nng_rep_socket {
    type Inner = RepSocket;
    fn inner(&self) -> &RepSocket {
        &self.socket
    }
    fn reactor(&self) -> &Reactor {
        &self.reactor
    }
}

/// Creates a REP socket on `ctx` (`RepSocket::new`, `RepSocket::with_options`).
/// `options` NULL is the defaults; they are validated here, for this protocol,
/// by the Rust library: `-WEIDA_NNG_EINVALID_VALUE` for a value it refuses and
/// `-WEIDA_NNG_ENOTSUP` for an option that means nothing for REP
/// (docs/c/nng.md, "Options"). `-WEIDA_NNG_ENOFILES` when the context already
/// holds its ceiling of sockets, `-WEIDA_NNG_EOBJECT_CLOSED` once it is shut
/// down. Release the socket with `weida_nng_rep_socket_drop`.
///
/// # Safety
///
/// `ctx` is NULL or a live context; `options` is NULL or live options; `out`
/// is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_rep_socket_new(
    ctx: *const weida_nng_context,
    options: *const weida_nng_socket_options,
    out: *mut *mut weida_nng_rep_socket,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe {
        socket::open(
            ctx,
            options,
            out,
            RepSocket::with_options,
            |reactor, socket| weida_nng_rep_socket {
                recv: socket::receiver(socket.clone()),
                reactor,
                socket,
            },
        )
    }
}

/// The pending `RepSocket::dial` or `RepSocket::dial_with`.
pub struct weida_nng_rep_socket_dial_op {
    op: Arc<Op<Dialer>>,
    _reactor: Reactor,
}

impl AsOp for weida_nng_rep_socket_dial_op {
    type Output = Dialer;
    type Lib = Nng;
    fn op(&self) -> &Op<Dialer> {
        &self.op
    }
}

impl OpHandle<Dialer> for weida_nng_rep_socket_dial_op {
    fn started(op: Arc<Op<Dialer>>, reactor: Reactor) -> Self {
        weida_nng_rep_socket_dial_op {
            op,
            _reactor: reactor,
        }
    }
}

/// Dials `url` (`RepSocket::dial`, `nng_dial`): the dial runs as the op written to
/// `out` and finishes once the peer's protocol header has arrived. A refused
/// first connection is the op's failure and no retry starts; once a pipe has
/// existed the dialler redials it whenever it closes. Release the op with
/// `weida_nng_rep_socket_dial_op_drop`.
///
/// # Safety
///
/// `h` is NULL or a live socket; `url` is NULL or a NUL-terminated string;
/// `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_rep_socket_dial(
    h: *const weida_nng_rep_socket,
    url: *const c_char,
    out: *mut *mut weida_nng_rep_socket_dial_op,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { socket::dial(h, url, std::ptr::null(), out) }
}

/// Dials `url` under this endpoint's own options (`RepSocket::dial_with`); NULL
/// `options` is `weida_nng_rep_socket_dial`.
///
/// # Safety
///
/// `h` is NULL or a live socket; `url` is NULL or a NUL-terminated string;
/// `options` is NULL or live endpoint options; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_rep_socket_dial_with(
    h: *const weida_nng_rep_socket,
    url: *const c_char,
    options: *const weida_nng_endpoint_options,
    out: *mut *mut weida_nng_rep_socket_dial_op,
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
pub unsafe extern "C" fn weida_nng_rep_socket_dial_op_fd(
    op: *const weida_nng_rep_socket_dial_op,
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
pub unsafe extern "C" fn weida_nng_rep_socket_dial_op_wait(
    op: *const weida_nng_rep_socket_dial_op,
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
pub unsafe extern "C" fn weida_nng_rep_socket_dial_op_drop(op: *mut weida_nng_rep_socket_dial_op) {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_drop(op) }
}

/// The pending `RepSocket::listen` or `RepSocket::listen_with`.
pub struct weida_nng_rep_socket_listen_op {
    op: Arc<Op<Listener>>,
    _reactor: Reactor,
}

impl AsOp for weida_nng_rep_socket_listen_op {
    type Output = Listener;
    type Lib = Nng;
    fn op(&self) -> &Op<Listener> {
        &self.op
    }
}

impl OpHandle<Listener> for weida_nng_rep_socket_listen_op {
    fn started(op: Arc<Op<Listener>>, reactor: Reactor) -> Self {
        weida_nng_rep_socket_listen_op {
            op,
            _reactor: reactor,
        }
    }
}

/// Listens on `url` and accepts automatically (`RepSocket::listen`, `nng_listen`):
/// the bind runs as the op written to `out`. Release the op with
/// `weida_nng_rep_socket_listen_op_drop`.
///
/// # Safety
///
/// `h` is NULL or a live socket; `url` is NULL or a NUL-terminated string;
/// `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_rep_socket_listen(
    h: *const weida_nng_rep_socket,
    url: *const c_char,
    out: *mut *mut weida_nng_rep_socket_listen_op,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { socket::listen(h, url, std::ptr::null(), out) }
}

/// Listens on `url` under this endpoint's own options (`RepSocket::listen_with`),
/// which is where a per-listener `recv_max_size` goes; NULL `options` is
/// `weida_nng_rep_socket_listen`.
///
/// # Safety
///
/// `h` is NULL or a live socket; `url` is NULL or a NUL-terminated string;
/// `options` is NULL or live endpoint options; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_rep_socket_listen_with(
    h: *const weida_nng_rep_socket,
    url: *const c_char,
    options: *const weida_nng_endpoint_options,
    out: *mut *mut weida_nng_rep_socket_listen_op,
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
pub unsafe extern "C" fn weida_nng_rep_socket_listen_op_fd(
    op: *const weida_nng_rep_socket_listen_op,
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
pub unsafe extern "C" fn weida_nng_rep_socket_listen_op_wait(
    op: *const weida_nng_rep_socket_listen_op,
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
pub unsafe extern "C" fn weida_nng_rep_socket_listen_op_drop(
    op: *mut weida_nng_rep_socket_listen_op,
) {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_drop(op) }
}

/// Dials `url` without waiting (`RepSocket::dial_nonblocking`,
/// `NNG_FLAG_NONBLOCK`): the dialler exists at once and the pipe appears
/// whenever the peer does, retrying with the reconnect backoff. Release the
/// dialler with `weida_nng_dialer_drop`.
///
/// # Safety
///
/// `h` is NULL or a live socket; `url` is NULL or a NUL-terminated string;
/// `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_rep_socket_dial_nonblocking(
    h: *const weida_nng_rep_socket,
    url: *const c_char,
    out: *mut *mut weida_nng_dialer,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { socket::dial_nonblocking(h, url, out) }
}

/// Installs the queue the socket's pipe events arrive in (`RepSocket::notify`,
/// `nng_pipe_notify`), replacing any installed before; NULL removes the
/// gate and accepts every pipe. See `weida_nng_pipe_queue`: an `AddPre`
/// event waits for its answer.
///
/// # Safety
///
/// `h` is NULL or a live socket; `queue` is NULL or a live queue.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_rep_socket_notify(
    h: *const weida_nng_rep_socket,
    queue: *const weida_nng_pipe_queue,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { socket::notify(h, queue) }
}

/// The pipes the socket holds right now (`RepSocket::pipe_count`); 0 for NULL.
///
/// # Safety
///
/// `h` is NULL or a live socket.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_rep_socket_pipe_count(h: *const weida_nng_rep_socket) -> usize {
    // SAFETY: forwarded from this function's contract.
    unsafe { socket::pipe_count(h) }
}

/// What the socket knows about each of its pipes (`RepSocket::pipe_infos`), as a
/// read-only snapshot in id order. Release it with
/// `weida_nng_pipe_infos_drop`.
///
/// # Safety
///
/// `h` is NULL or a live socket; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_rep_socket_pipe_infos(
    h: *const weida_nng_rep_socket,
    out: *mut *mut weida_nng_pipe_infos,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { socket::pipe_infos(h, out) }
}

/// What the socket speaks (`RepSocket::protocol`): `WEIDA_NNG_PROTOCOL_REP`; -1 for
/// NULL.
///
/// # Safety
///
/// `h` is NULL or a live socket.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_rep_socket_protocol(h: *const weida_nng_rep_socket) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { socket::protocol(h) }
}

/// A copy of the options the socket runs under (`RepSocket::options`); release
/// it with `weida_nng_socket_options_drop`.
///
/// # Safety
///
/// `h` is NULL or a live socket; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_rep_socket_options(
    h: *const weida_nng_rep_socket,
    out: *mut *mut weida_nng_socket_options,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { socket::options(h, out) }
}

/// Stops dialling and accepting and destroys every pipe, discarding what is
/// queued (`RepSocket::close`, `nng_close`). The handle stays valid until it is
/// dropped; every wait on the socket then ends with
/// `-WEIDA_NNG_EOBJECT_CLOSED`.
///
/// # Safety
///
/// `h` is NULL or a live socket.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_rep_socket_close(h: *const weida_nng_rep_socket) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { socket::close(h) }
}

/// Releases the caller's reference to the socket. Like `RepSocket` itself, the
/// socket closes once the last reference is gone, **after** the messages
/// already queued for each peer have been written; `_close` discards them
/// instead. A wait on the handle returns `-WEIDA_NNG_ECLOSED`. NULL does
/// nothing.
///
/// # Safety
///
/// `h` is NULL or a live socket, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_rep_socket_drop(h: *mut weida_nng_rep_socket) {
    // SAFETY: forwarded from this function's contract.
    guard_void(|| {
        if let Some(h) = unsafe { release(h) } {
            drop(h.recv.close());
        }
    });
}

/// Takes the next message (try, R3a; `RepSocket::recv`) within `timeout_ms` (R4) and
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
pub unsafe extern "C" fn weida_nng_rep_socket_recv(
    h: *const weida_nng_rep_socket,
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

/// The readiness descriptor of `weida_nng_rep_socket_recv` (R11): readable
/// from a wake until a try returns `-WEIDA_NNG_EAGAIN`. It is raised once
/// when first asked for, so a message that arrived before the first try is
/// not missed: that first try may find nothing, which R11 allows.
///
/// # Safety
///
/// `h` is NULL or a live socket; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_rep_socket_recv_fd(
    h: *const weida_nng_rep_socket,
    out: *mut i64,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let h = unsafe { borrow(h) }?;
        // SAFETY: forwarded from this function's contract.
        unsafe { socket::receiver_fd(&h.recv, out) }
    })
}

/// The pending `RepSocket::send`.
pub struct weida_nng_rep_socket_send_op {
    op: Arc<Op<()>>,
    _reactor: Reactor,
}

impl AsOp for weida_nng_rep_socket_send_op {
    type Output = ();
    type Lib = Nng;
    fn op(&self) -> &Op<()> {
        &self.op
    }
}

impl OpHandle<()> for weida_nng_rep_socket_send_op {
    fn started(op: Arc<Op<()>>, reactor: Reactor) -> Self {
        weida_nng_rep_socket_send_op {
            op,
            _reactor: reactor,
        }
    }
}

/// Replies to the request the socket's own context received (`RepSocket::send`). The body is copied before the call returns; the
/// send runs as the op written to `out`, and waits there for room under
/// `send_timeout`. Release the op with `weida_nng_rep_socket_send_op_drop`.
/// A reply whose requester has gone is discarded, not reported: SP has no way to tell anybody.
///
/// # Safety
///
/// `h` is NULL or a live socket; `data` is NULL or `len` readable bytes;
/// `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_rep_socket_send(
    h: *const weida_nng_rep_socket,
    data: *const u8,
    len: usize,
    out: *mut *mut weida_nng_rep_socket_send_op,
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
pub unsafe extern "C" fn weida_nng_rep_socket_send_op_fd(
    op: *const weida_nng_rep_socket_send_op,
    out: *mut i64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_fd(op, out) }
}

/// Waits up to `timeout_ms` (R4) for the send. `0` once the reply is queued or discarded; `-WEIDA_NNG_ESTATE` when nothing was received to answer.
///
/// # Safety
///
/// `op` is NULL or a live send op.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_rep_socket_send_op_wait(
    op: *const weida_nng_rep_socket_send_op,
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
pub unsafe extern "C" fn weida_nng_rep_socket_send_op_drop(op: *mut weida_nng_rep_socket_send_op) {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_drop(op) }
}

/// Opens a REP context (`RepSocket::context`, `nng_ctx_open`): a context that processes one request independently of the others. Release it with
/// `weida_nng_rep_ctx_drop`.
///
/// # Safety
///
/// `h` is NULL or a live socket; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_rep_socket_context(
    h: *const weida_nng_rep_socket,
    out: *mut *mut weida_nng_rep_ctx,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let h = unsafe { borrow(h) }?;
        let ctx = h.socket.context();
        // SAFETY: `out` passed `out_ptr`.
        unsafe {
            write_out(
                out,
                into_handle(weida_nng_rep_ctx::new(h.reactor.clone(), ctx)),
            )
        };
        Ok(0)
    })
}

/// Opens the socket's own REP context (`RepSocket::implicit_context`, `nng_ctx_open`): the context the socket's own `_recv` and `_send` use, as a handle of its own. Release it with
/// `weida_nng_rep_ctx_drop`.
///
/// # Safety
///
/// `h` is NULL or a live socket; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_rep_socket_implicit_context(
    h: *const weida_nng_rep_socket,
    out: *mut *mut weida_nng_rep_ctx,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let h = unsafe { borrow(h) }?;
        let ctx = h.socket.implicit_context();
        // SAFETY: `out` passed `out_ptr`.
        unsafe {
            write_out(
                out,
                into_handle(weida_nng_rep_ctx::new(h.reactor.clone(), ctx)),
            )
        };
        Ok(0)
    })
}

/// Requests dropped with their pipe kept (`RepSocket::dropped`): a tag stack
/// deeper than the socket's `max_ttl`, or a payload over `recv_max_size` once
/// the stack is taken off. The sender is told nothing; this count is the only
/// trace. 0 for NULL.
///
/// # Safety
///
/// `h` is NULL or a live socket.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_rep_socket_dropped(h: *const weida_nng_rep_socket) -> u64 {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || unsafe { borrow(h) }.map_or(0, |h| h.socket.dropped()))
}

/// One REP transaction (`RepCtx`, `nng_ctx`): its own state over the socket's
/// pipes. Usable from any thread (R5); a send or receive on it is as on the
/// socket.
pub struct weida_nng_rep_ctx {
    ctx: RepCtx,
    recv: Receiver<RepCtx, Message>,
    reactor: Reactor,
}

impl weida_nng_rep_ctx {
    fn new(reactor: Reactor, ctx: RepCtx) -> weida_nng_rep_ctx {
        weida_nng_rep_ctx {
            recv: socket::receiver(ctx.clone()),
            reactor,
            ctx,
        }
    }
}

impl Handle for weida_nng_rep_ctx {
    type Inner = RepCtx;
    fn inner(&self) -> &RepCtx {
        &self.ctx
    }
    fn reactor(&self) -> &Reactor {
        &self.reactor
    }
}

/// This context's id (`RepCtx::id`, `nng_ctx_id`); 0 for NULL.
///
/// # Safety
///
/// `c` is NULL or a live context.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_rep_ctx_id(c: *const weida_nng_rep_ctx) -> u64 {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || unsafe { borrow(c) }.map_or(0, |c| c.ctx.id().get()))
}

/// The pending `RepCtx::send`.
pub struct weida_nng_rep_ctx_send_op {
    op: Arc<Op<()>>,
    _reactor: Reactor,
}

impl AsOp for weida_nng_rep_ctx_send_op {
    type Output = ();
    type Lib = Nng;
    fn op(&self) -> &Op<()> {
        &self.op
    }
}

impl OpHandle<()> for weida_nng_rep_ctx_send_op {
    fn started(op: Arc<Op<()>>, reactor: Reactor) -> Self {
        weida_nng_rep_ctx_send_op {
            op,
            _reactor: reactor,
        }
    }
}

/// Replies to the request this context received. A reply whose requester has gone is discarded (`RepCtx::send`). The body is copied before the call returns;
/// the send runs as the op written to `out`. Release the op with
/// `weida_nng_rep_ctx_send_op_drop`.
///
/// # Safety
///
/// `c` is NULL or a live context; `data` is NULL or `len` readable bytes;
/// `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_rep_ctx_send(
    c: *const weida_nng_rep_ctx,
    data: *const u8,
    len: usize,
    out: *mut *mut weida_nng_rep_ctx_send_op,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe {
        socket::send_start(c, data, len, out, |ctx, body| {
            Box::pin(async move { ctx.send(body).await })
        })
    }
}

/// The readiness descriptor of a send op.
///
/// # Safety
///
/// `op` is NULL or a live send op; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_rep_ctx_send_op_fd(
    op: *const weida_nng_rep_ctx_send_op,
    out: *mut i64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_fd(op, out) }
}

/// Waits up to `timeout_ms` (R4) for the send. `0` once the reply is queued or discarded; `-WEIDA_NNG_ESTATE` when nothing was received to answer.
///
/// # Safety
///
/// `op` is NULL or a live send op.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_rep_ctx_send_op_wait(
    op: *const weida_nng_rep_ctx_send_op,
    timeout_ms: i64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { socket::unit_wait(op, timeout_ms) }
}

/// Releases a send op; one unfinished is aborted. NULL does nothing.
///
/// # Safety
///
/// `op` is NULL or a live send op, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_rep_ctx_send_op_drop(op: *mut weida_nng_rep_ctx_send_op) {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_drop(op) }
}

/// Receives one request on this context, remembering how to answer it (try, R3a; `RepCtx::recv`) within `timeout_ms` (R4), written to
/// `out`. A take that gives up (`-WEIDA_NNG_EAGAIN`) stays in flight:
/// the next call resumes it. A second concurrent receive on one context is
/// `-WEIDA_NNG_ESTATE` in Rust; here concurrent callers serialise on the
/// handle (R5). Release the message with `weida_nng_message_drop`.
///
/// # Safety
///
/// `c` is NULL or a live context; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_rep_ctx_recv(
    c: *const weida_nng_rep_ctx,
    timeout_ms: i64,
    out: *mut *mut weida_nng_message,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let c = unsafe { borrow(c) }?;
        let message = socket::take(&c.recv, timeout_ms, |ctx| {
            Box::pin(async move {
                let taken = ctx.recv().await;
                (ctx, taken)
            })
        })?;
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, weida_nng_message::handle(message)) };
        Ok(0)
    })
}

/// The readiness descriptor of `weida_nng_rep_ctx_recv` (R11), raised once
/// when first asked for.
///
/// # Safety
///
/// `c` is NULL or a live context; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_rep_ctx_recv_fd(
    c: *const weida_nng_rep_ctx,
    out: *mut i64,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let c = unsafe { borrow(c) }?;
        // SAFETY: forwarded from this function's contract.
        unsafe { socket::receiver_fd(&c.recv, out) }
    })
}

/// Releases a context: the transaction in it is forgotten, as in Rust when the
/// last clone goes, and a wait on the handle returns `-WEIDA_NNG_ECLOSED`.
/// NULL does nothing.
///
/// # Safety
///
/// `c` is NULL or a live context, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_rep_ctx_drop(c: *mut weida_nng_rep_ctx) {
    // SAFETY: forwarded from this function's contract.
    guard_void(|| {
        if let Some(c) = unsafe { release(c) } {
            drop(c.recv.close());
        }
    });
}

#[cfg(test)]
mod req_tests {
    use super::*;
    use crate::context::{weida_nng_context_drop, weida_nng_context_socket_count};
    use crate::error::{
        WEIDA_NNG_EADDRINUSE, WEIDA_NNG_EADDRINVAL, WEIDA_NNG_EINVALID_VALUE, WEIDA_NNG_ENOTSUP,
        WEIDA_NNG_ESTATE,
    };
    use crate::machinery::{WEIDA_NNG_EAGAIN, WEIDA_NNG_EINVAL};
    use crate::options::{
        weida_nng_socket_options_drop, weida_nng_socket_options_new,
        weida_nng_socket_options_recv_max_size, weida_nng_socket_options_set_max_pipes,
        weida_nng_socket_options_set_send_depth,
    };
    use crate::pipe::{weida_nng_pipe_infos_drop, weida_nng_pipe_infos_len};
    use crate::testing::{context, ok, settle};
    use crate::values::WEIDA_NNG_PROTOCOL_REQ;
    use std::ptr::{null, null_mut};

    #[test]
    fn a_socket_is_made_on_a_context_and_reports_what_it_speaks() {
        let ctx = context();
        let (mut h, mut infos, mut options) = (null_mut(), null_mut(), null_mut());
        // SAFETY: live handles and writable out-parameters throughout.
        unsafe {
            ok(weida_nng_req_socket_new(ctx, null(), &mut h));
            assert_eq!(weida_nng_context_socket_count(ctx), 1);
            assert_eq!(weida_nng_req_socket_protocol(h), WEIDA_NNG_PROTOCOL_REQ);
            assert_eq!(weida_nng_req_socket_pipe_count(h), 0);
            ok(weida_nng_req_socket_pipe_infos(h, &mut infos));
            assert_eq!(weida_nng_pipe_infos_len(infos), 0);
            weida_nng_pipe_infos_drop(infos);
            ok(weida_nng_req_socket_options(h, &mut options));
            assert_eq!(weida_nng_socket_options_recv_max_size(options), 1 << 20);
            weida_nng_socket_options_drop(options);
            let mut m = null_mut();
            assert_eq!(weida_nng_req_socket_recv(h, 0, &mut m), -WEIDA_NNG_ESTATE);
            assert!(m.is_null());
            let mut fd = -1;
            ok(weida_nng_req_socket_recv_fd(h, &mut fd));
            assert!(fd >= 0);
            ok(weida_nng_req_socket_close(h));
            ok(weida_nng_req_socket_close(h));
            weida_nng_req_socket_drop(h);
            assert_eq!(
                weida_nng_req_socket_new(null(), null(), &mut h),
                -WEIDA_NNG_EINVAL
            );
            assert_eq!(weida_nng_req_socket_protocol(null()), -1);
            assert_eq!(weida_nng_req_socket_pipe_count(null()), 0);
            weida_nng_req_socket_drop(null_mut());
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
                weida_nng_req_socket_new(ctx, o, &mut h),
                -WEIDA_NNG_EINVALID_VALUE
            );
            assert!(h.is_null());
            ok(weida_nng_socket_options_set_max_pipes(o, 1));
            ok(weida_nng_socket_options_set_send_depth(o, 1));
            assert_eq!(weida_nng_req_socket_new(ctx, o, &mut h), -WEIDA_NNG_ENOTSUP);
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
            ok(weida_nng_req_socket_new(ctx, null(), &mut h));
            assert_eq!(
                weida_nng_req_socket_dial_nonblocking(h, c"orders".as_ptr(), &mut d),
                -WEIDA_NNG_EADDRINVAL
            );
            ok(weida_nng_req_socket_dial_nonblocking(
                h,
                c"inproc://weida-nng-c-unit-nonblocking-req".as_ptr(),
                &mut d,
            ));
            assert_ne!(crate::endpoint::weida_nng_dialer_id(d), 0);
            let mut len = 0;
            let url = crate::endpoint::weida_nng_dialer_url(d, &mut len);
            assert_eq!(
                std::slice::from_raw_parts(url.cast::<u8>(), len),
                b"inproc://weida-nng-c-unit-nonblocking-req"
            );
            ok(crate::endpoint::weida_nng_dialer_endpoint(d, &mut e));
            assert_eq!(
                crate::endpoint::weida_nng_endpoint_transport(e),
                crate::values::WEIDA_NNG_TRANSPORT_INPROC
            );
            crate::endpoint::weida_nng_endpoint_drop(e);
            ok(crate::endpoint::weida_nng_dialer_close(d));
            crate::endpoint::weida_nng_dialer_drop(d);
            weida_nng_req_socket_drop(h);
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
            ok(weida_nng_req_socket_new(ctx, null(), &mut h));
            ok(weida_nng_req_socket_dial(
                h,
                c"inproc://weida-nng-c-unit-nobody-req".as_ptr(),
                &mut dial,
            ));
            // NNG's inproc dialler retries rather than failing: a dial to a
            // name nobody holds waits for the bind, and dropping it ends the wait.
            assert_eq!(
                weida_nng_req_socket_dial_op_wait(dial, 0, &mut dialer),
                -WEIDA_NNG_EAGAIN
            );
            weida_nng_req_socket_dial_op_drop(dial);

            ok(weida_nng_req_socket_listen(
                h,
                c"inproc://weida-nng-c-unit-bound-req".as_ptr(),
                &mut listen,
            ));
            ok(settle("the listen", || {
                weida_nng_req_socket_listen_op_wait(listen, 0, &mut listener)
            })
            .await);
            assert_ne!(crate::endpoint::weida_nng_listener_id(listener), 0);
            ok(weida_nng_req_socket_listen_with(
                h,
                c"inproc://weida-nng-c-unit-bound-req".as_ptr(),
                null(),
                &mut again,
            ));
            assert_eq!(
                settle("the second listen", || weida_nng_req_socket_listen_op_wait(
                    again,
                    0,
                    &mut second
                ))
                .await,
                -WEIDA_NNG_EADDRINUSE
            );
            ok(crate::endpoint::weida_nng_listener_close(listener));
            crate::endpoint::weida_nng_listener_drop(listener);
            weida_nng_req_socket_listen_op_drop(listen);
            weida_nng_req_socket_listen_op_drop(again);
            weida_nng_req_socket_drop(h);
            weida_nng_context_drop(ctx);
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_context_has_its_own_id_and_receives_only_after_a_request() {
        let ctx = context();
        let (mut h, mut own, mut implicit, mut m) =
            (null_mut(), null_mut(), null_mut(), null_mut());
        // SAFETY: live handles and writable out-parameters throughout.
        unsafe {
            ok(weida_nng_req_socket_new(ctx, null(), &mut h));
            ok(weida_nng_req_socket_context(h, &mut own));
            ok(weida_nng_req_socket_implicit_context(h, &mut implicit));
            assert_ne!(weida_nng_req_ctx_id(own), weida_nng_req_ctx_id(implicit));
            assert_eq!(weida_nng_req_ctx_recv(own, 0, &mut m), -WEIDA_NNG_ESTATE);
            assert_eq!(weida_nng_req_socket_resend_time_us(h), 60_000_000);
            assert_eq!(weida_nng_req_socket_resend_time_us(null()), 0);
            weida_nng_req_ctx_drop(own);
            weida_nng_req_ctx_drop(implicit);
            weida_nng_req_socket_drop(h);
            weida_nng_context_drop(ctx);
        }
    }
}

#[cfg(test)]
mod rep_tests {
    use super::*;
    use crate::context::{weida_nng_context_drop, weida_nng_context_socket_count};
    use crate::error::{
        WEIDA_NNG_EADDRINUSE, WEIDA_NNG_EADDRINVAL, WEIDA_NNG_EINVALID_VALUE,
        WEIDA_NNG_EOBJECT_CLOSED, WEIDA_NNG_ESTATE,
    };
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
            ok(weida_nng_rep_socket_new(ctx, null(), &mut h));
            assert_eq!(weida_nng_context_socket_count(ctx), 1);
            assert_eq!(weida_nng_rep_socket_protocol(h), WEIDA_NNG_PROTOCOL_REP);
            assert_eq!(weida_nng_rep_socket_pipe_count(h), 0);
            ok(weida_nng_rep_socket_pipe_infos(h, &mut infos));
            assert_eq!(weida_nng_pipe_infos_len(infos), 0);
            weida_nng_pipe_infos_drop(infos);
            ok(weida_nng_rep_socket_options(h, &mut options));
            assert_eq!(weida_nng_socket_options_recv_max_size(options), 1 << 20);
            weida_nng_socket_options_drop(options);
            let mut m = null_mut();
            assert_eq!(weida_nng_rep_socket_recv(h, 0, &mut m), -WEIDA_NNG_EAGAIN);
            assert!(m.is_null());
            let mut fd = -1;
            ok(weida_nng_rep_socket_recv_fd(h, &mut fd));
            assert!(fd >= 0);
            ok(weida_nng_rep_socket_close(h));
            assert_eq!(
                weida_nng_rep_socket_recv(h, 0, &mut m),
                -WEIDA_NNG_EOBJECT_CLOSED
            );
            ok(weida_nng_rep_socket_close(h));
            weida_nng_rep_socket_drop(h);
            assert_eq!(
                weida_nng_rep_socket_new(null(), null(), &mut h),
                -WEIDA_NNG_EINVAL
            );
            assert_eq!(weida_nng_rep_socket_protocol(null()), -1);
            assert_eq!(weida_nng_rep_socket_pipe_count(null()), 0);
            weida_nng_rep_socket_drop(null_mut());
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
                weida_nng_rep_socket_new(ctx, o, &mut h),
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
            ok(weida_nng_rep_socket_new(ctx, null(), &mut h));
            assert_eq!(
                weida_nng_rep_socket_dial_nonblocking(h, c"orders".as_ptr(), &mut d),
                -WEIDA_NNG_EADDRINVAL
            );
            ok(weida_nng_rep_socket_dial_nonblocking(
                h,
                c"inproc://weida-nng-c-unit-nonblocking-rep".as_ptr(),
                &mut d,
            ));
            assert_ne!(crate::endpoint::weida_nng_dialer_id(d), 0);
            let mut len = 0;
            let url = crate::endpoint::weida_nng_dialer_url(d, &mut len);
            assert_eq!(
                std::slice::from_raw_parts(url.cast::<u8>(), len),
                b"inproc://weida-nng-c-unit-nonblocking-rep"
            );
            ok(crate::endpoint::weida_nng_dialer_endpoint(d, &mut e));
            assert_eq!(
                crate::endpoint::weida_nng_endpoint_transport(e),
                crate::values::WEIDA_NNG_TRANSPORT_INPROC
            );
            crate::endpoint::weida_nng_endpoint_drop(e);
            ok(crate::endpoint::weida_nng_dialer_close(d));
            crate::endpoint::weida_nng_dialer_drop(d);
            weida_nng_rep_socket_drop(h);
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
            ok(weida_nng_rep_socket_new(ctx, null(), &mut h));
            ok(weida_nng_rep_socket_dial(
                h,
                c"inproc://weida-nng-c-unit-nobody-rep".as_ptr(),
                &mut dial,
            ));
            // NNG's inproc dialler retries rather than failing: a dial to a
            // name nobody holds waits for the bind, and dropping it ends the wait.
            assert_eq!(
                weida_nng_rep_socket_dial_op_wait(dial, 0, &mut dialer),
                -WEIDA_NNG_EAGAIN
            );
            weida_nng_rep_socket_dial_op_drop(dial);

            ok(weida_nng_rep_socket_listen(
                h,
                c"inproc://weida-nng-c-unit-bound-rep".as_ptr(),
                &mut listen,
            ));
            ok(settle("the listen", || {
                weida_nng_rep_socket_listen_op_wait(listen, 0, &mut listener)
            })
            .await);
            assert_ne!(crate::endpoint::weida_nng_listener_id(listener), 0);
            ok(weida_nng_rep_socket_listen_with(
                h,
                c"inproc://weida-nng-c-unit-bound-rep".as_ptr(),
                null(),
                &mut again,
            ));
            assert_eq!(
                settle("the second listen", || weida_nng_rep_socket_listen_op_wait(
                    again,
                    0,
                    &mut second
                ))
                .await,
                -WEIDA_NNG_EADDRINUSE
            );
            ok(crate::endpoint::weida_nng_listener_close(listener));
            crate::endpoint::weida_nng_listener_drop(listener);
            weida_nng_rep_socket_listen_op_drop(listen);
            weida_nng_rep_socket_listen_op_drop(again);
            weida_nng_rep_socket_drop(h);
            weida_nng_context_drop(ctx);
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_context_has_its_own_id_and_a_reply_needs_a_request() {
        let ctx = context();
        let (mut h, mut own, mut implicit, mut m) =
            (null_mut(), null_mut(), null_mut(), null_mut());
        let mut send = null_mut();
        // SAFETY: live handles and writable out-parameters throughout.
        unsafe {
            ok(weida_nng_rep_socket_new(ctx, null(), &mut h));
            ok(weida_nng_rep_socket_context(h, &mut own));
            ok(weida_nng_rep_socket_implicit_context(h, &mut implicit));
            assert_ne!(weida_nng_rep_ctx_id(own), weida_nng_rep_ctx_id(implicit));
            assert_eq!(weida_nng_rep_ctx_recv(own, 0, &mut m), -WEIDA_NNG_EAGAIN);
            ok(weida_nng_rep_ctx_send(own, b"x".as_ptr(), 1, &mut send));
            assert_eq!(
                settle("the reply with no request", || {
                    weida_nng_rep_ctx_send_op_wait(send, 0)
                })
                .await,
                -WEIDA_NNG_ESTATE
            );
            weida_nng_rep_ctx_send_op_drop(send);
            assert_eq!(weida_nng_rep_socket_dropped(h), 0);
            weida_nng_rep_ctx_drop(own);
            weida_nng_rep_ctx_drop(implicit);
            weida_nng_rep_socket_drop(h);
            weida_nng_context_drop(ctx);
        }
    }
}
