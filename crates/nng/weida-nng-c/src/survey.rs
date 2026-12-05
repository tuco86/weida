//! SURVEYOR and RESPONDENT: a broadcast with a deadline
//! (docs/c/nng.md, "Survey").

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
use weida_nng_rs::{
    Dialer, Listener, Message, RespondentCtx, RespondentSocket, SurveyorCtx, SurveyorSocket,
};

/// A SURVEYOR socket (`SurveyorSocket`): broadcasts a survey, then collects responses until the deadline. Usable from any thread (R5). Its own `_send` and `_recv` use the socket's implicit context; `_context` opens more, so surveys can overlap with individual deadlines.
pub struct weida_nng_surveyor_socket {
    socket: SurveyorSocket,
    recv: Receiver<SurveyorSocket, Message>,
    reactor: Reactor,
}

impl Handle for weida_nng_surveyor_socket {
    type Inner = SurveyorSocket;
    fn inner(&self) -> &SurveyorSocket {
        &self.socket
    }
    fn reactor(&self) -> &Reactor {
        &self.reactor
    }
}

/// Creates a SURVEYOR socket on `ctx` (`SurveyorSocket::new`, `SurveyorSocket::with_options`).
/// `options` NULL is the defaults; they are validated here, for this protocol,
/// by the Rust library: `-WEIDA_NNG_EINVALID_VALUE` for a value it refuses and
/// `-WEIDA_NNG_ENOTSUP` for an option that means nothing for SURVEYOR
/// (docs/c/nng.md, "Options"). `-WEIDA_NNG_ENOFILES` when the context already
/// holds its ceiling of sockets, `-WEIDA_NNG_EOBJECT_CLOSED` once it is shut
/// down. Release the socket with `weida_nng_surveyor_socket_drop`.
///
/// # Safety
///
/// `ctx` is NULL or a live context; `options` is NULL or live options; `out`
/// is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_surveyor_socket_new(
    ctx: *const weida_nng_context,
    options: *const weida_nng_socket_options,
    out: *mut *mut weida_nng_surveyor_socket,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe {
        socket::open(
            ctx,
            options,
            out,
            SurveyorSocket::with_options,
            |reactor, socket| weida_nng_surveyor_socket {
                recv: socket::receiver(socket.clone()),
                reactor,
                socket,
            },
        )
    }
}

/// The pending `SurveyorSocket::dial` or `SurveyorSocket::dial_with`.
pub struct weida_nng_surveyor_socket_dial_op {
    op: Arc<Op<Dialer>>,
    _reactor: Reactor,
}

impl AsOp for weida_nng_surveyor_socket_dial_op {
    type Output = Dialer;
    type Lib = Nng;
    fn op(&self) -> &Op<Dialer> {
        &self.op
    }
}

impl OpHandle<Dialer> for weida_nng_surveyor_socket_dial_op {
    fn started(op: Arc<Op<Dialer>>, reactor: Reactor) -> Self {
        weida_nng_surveyor_socket_dial_op {
            op,
            _reactor: reactor,
        }
    }
}

/// Dials `url` (`SurveyorSocket::dial`, `nng_dial`): the dial runs as the op written to
/// `out` and finishes once the peer's protocol header has arrived. A refused
/// first connection is the op's failure and no retry starts; once a pipe has
/// existed the dialler redials it whenever it closes. Release the op with
/// `weida_nng_surveyor_socket_dial_op_drop`.
///
/// # Safety
///
/// `h` is NULL or a live socket; `url` is NULL or a NUL-terminated string;
/// `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_surveyor_socket_dial(
    h: *const weida_nng_surveyor_socket,
    url: *const c_char,
    out: *mut *mut weida_nng_surveyor_socket_dial_op,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { socket::dial(h, url, std::ptr::null(), out) }
}

/// Dials `url` under this endpoint's own options (`SurveyorSocket::dial_with`); NULL
/// `options` is `weida_nng_surveyor_socket_dial`.
///
/// # Safety
///
/// `h` is NULL or a live socket; `url` is NULL or a NUL-terminated string;
/// `options` is NULL or live endpoint options; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_surveyor_socket_dial_with(
    h: *const weida_nng_surveyor_socket,
    url: *const c_char,
    options: *const weida_nng_endpoint_options,
    out: *mut *mut weida_nng_surveyor_socket_dial_op,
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
pub unsafe extern "C" fn weida_nng_surveyor_socket_dial_op_fd(
    op: *const weida_nng_surveyor_socket_dial_op,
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
pub unsafe extern "C" fn weida_nng_surveyor_socket_dial_op_wait(
    op: *const weida_nng_surveyor_socket_dial_op,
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
pub unsafe extern "C" fn weida_nng_surveyor_socket_dial_op_drop(
    op: *mut weida_nng_surveyor_socket_dial_op,
) {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_drop(op) }
}

/// The pending `SurveyorSocket::listen` or `SurveyorSocket::listen_with`.
pub struct weida_nng_surveyor_socket_listen_op {
    op: Arc<Op<Listener>>,
    _reactor: Reactor,
}

impl AsOp for weida_nng_surveyor_socket_listen_op {
    type Output = Listener;
    type Lib = Nng;
    fn op(&self) -> &Op<Listener> {
        &self.op
    }
}

impl OpHandle<Listener> for weida_nng_surveyor_socket_listen_op {
    fn started(op: Arc<Op<Listener>>, reactor: Reactor) -> Self {
        weida_nng_surveyor_socket_listen_op {
            op,
            _reactor: reactor,
        }
    }
}

/// Listens on `url` and accepts automatically (`SurveyorSocket::listen`, `nng_listen`):
/// the bind runs as the op written to `out`. Release the op with
/// `weida_nng_surveyor_socket_listen_op_drop`.
///
/// # Safety
///
/// `h` is NULL or a live socket; `url` is NULL or a NUL-terminated string;
/// `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_surveyor_socket_listen(
    h: *const weida_nng_surveyor_socket,
    url: *const c_char,
    out: *mut *mut weida_nng_surveyor_socket_listen_op,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { socket::listen(h, url, std::ptr::null(), out) }
}

/// Listens on `url` under this endpoint's own options (`SurveyorSocket::listen_with`),
/// which is where a per-listener `recv_max_size` goes; NULL `options` is
/// `weida_nng_surveyor_socket_listen`.
///
/// # Safety
///
/// `h` is NULL or a live socket; `url` is NULL or a NUL-terminated string;
/// `options` is NULL or live endpoint options; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_surveyor_socket_listen_with(
    h: *const weida_nng_surveyor_socket,
    url: *const c_char,
    options: *const weida_nng_endpoint_options,
    out: *mut *mut weida_nng_surveyor_socket_listen_op,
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
pub unsafe extern "C" fn weida_nng_surveyor_socket_listen_op_fd(
    op: *const weida_nng_surveyor_socket_listen_op,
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
pub unsafe extern "C" fn weida_nng_surveyor_socket_listen_op_wait(
    op: *const weida_nng_surveyor_socket_listen_op,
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
pub unsafe extern "C" fn weida_nng_surveyor_socket_listen_op_drop(
    op: *mut weida_nng_surveyor_socket_listen_op,
) {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_drop(op) }
}

/// Dials `url` without waiting (`SurveyorSocket::dial_nonblocking`,
/// `NNG_FLAG_NONBLOCK`): the dialler exists at once and the pipe appears
/// whenever the peer does, retrying with the reconnect backoff. Release the
/// dialler with `weida_nng_dialer_drop`.
///
/// # Safety
///
/// `h` is NULL or a live socket; `url` is NULL or a NUL-terminated string;
/// `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_surveyor_socket_dial_nonblocking(
    h: *const weida_nng_surveyor_socket,
    url: *const c_char,
    out: *mut *mut weida_nng_dialer,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { socket::dial_nonblocking(h, url, out) }
}

/// Installs the queue the socket's pipe events arrive in (`SurveyorSocket::notify`,
/// `nng_pipe_notify`), replacing any installed before; NULL removes the
/// gate and accepts every pipe. See `weida_nng_pipe_queue`: an `AddPre`
/// event waits for its answer.
///
/// # Safety
///
/// `h` is NULL or a live socket; `queue` is NULL or a live queue.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_surveyor_socket_notify(
    h: *const weida_nng_surveyor_socket,
    queue: *const weida_nng_pipe_queue,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { socket::notify(h, queue) }
}

/// The pipes the socket holds right now (`SurveyorSocket::pipe_count`); 0 for NULL.
///
/// # Safety
///
/// `h` is NULL or a live socket.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_surveyor_socket_pipe_count(
    h: *const weida_nng_surveyor_socket,
) -> usize {
    // SAFETY: forwarded from this function's contract.
    unsafe { socket::pipe_count(h) }
}

/// What the socket knows about each of its pipes (`SurveyorSocket::pipe_infos`), as a
/// read-only snapshot in id order. Release it with
/// `weida_nng_pipe_infos_drop`.
///
/// # Safety
///
/// `h` is NULL or a live socket; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_surveyor_socket_pipe_infos(
    h: *const weida_nng_surveyor_socket,
    out: *mut *mut weida_nng_pipe_infos,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { socket::pipe_infos(h, out) }
}

/// What the socket speaks (`SurveyorSocket::protocol`): `WEIDA_NNG_PROTOCOL_SURVEYOR`; -1 for
/// NULL.
///
/// # Safety
///
/// `h` is NULL or a live socket.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_surveyor_socket_protocol(
    h: *const weida_nng_surveyor_socket,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { socket::protocol(h) }
}

/// A copy of the options the socket runs under (`SurveyorSocket::options`); release
/// it with `weida_nng_socket_options_drop`.
///
/// # Safety
///
/// `h` is NULL or a live socket; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_surveyor_socket_options(
    h: *const weida_nng_surveyor_socket,
    out: *mut *mut weida_nng_socket_options,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { socket::options(h, out) }
}

/// Stops dialling and accepting and destroys every pipe, discarding what is
/// queued (`SurveyorSocket::close`, `nng_close`). The handle stays valid until it is
/// dropped; every wait on the socket then ends with
/// `-WEIDA_NNG_EOBJECT_CLOSED`.
///
/// # Safety
///
/// `h` is NULL or a live socket.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_surveyor_socket_close(
    h: *const weida_nng_surveyor_socket,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { socket::close(h) }
}

/// Releases the caller's reference to the socket. Like `SurveyorSocket` itself, the
/// socket closes once the last reference is gone, **after** the messages
/// already queued for each peer have been written; `_close` discards them
/// instead. A wait on the handle returns `-WEIDA_NNG_ECLOSED`. NULL does
/// nothing.
///
/// # Safety
///
/// `h` is NULL or a live socket, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_surveyor_socket_drop(h: *mut weida_nng_surveyor_socket) {
    // SAFETY: forwarded from this function's contract.
    guard_void(|| {
        if let Some(h) = unsafe { release(h) } {
            drop(h.recv.close());
        }
    });
}

/// Takes the next message (try, R3a; `SurveyorSocket::recv`) within `timeout_ms` (R4) and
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
pub unsafe extern "C" fn weida_nng_surveyor_socket_recv(
    h: *const weida_nng_surveyor_socket,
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

/// The readiness descriptor of `weida_nng_surveyor_socket_recv` (R11): readable
/// from a wake until a try returns `-WEIDA_NNG_EAGAIN`. It is raised once
/// when first asked for, so a message that arrived before the first try is
/// not missed: that first try may find nothing, which R11 allows.
///
/// # Safety
///
/// `h` is NULL or a live socket; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_surveyor_socket_recv_fd(
    h: *const weida_nng_surveyor_socket,
    out: *mut i64,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let h = unsafe { borrow(h) }?;
        // SAFETY: forwarded from this function's contract.
        unsafe { socket::receiver_fd(&h.recv, out) }
    })
}

/// The pending `SurveyorSocket::send`.
pub struct weida_nng_surveyor_socket_send_op {
    op: Arc<Op<()>>,
    _reactor: Reactor,
}

impl AsOp for weida_nng_surveyor_socket_send_op {
    type Output = ();
    type Lib = Nng;
    fn op(&self) -> &Op<()> {
        &self.op
    }
}

impl OpHandle<()> for weida_nng_surveyor_socket_send_op {
    fn started(op: Arc<Op<()>>, reactor: Reactor) -> Self {
        weida_nng_surveyor_socket_send_op {
            op,
            _reactor: reactor,
        }
    }
}

/// Broadcasts `data` as a survey to every connected respondent on the socket's own context and starts the deadline, `survey_time` from the send. Starting another survey cancels the previous one, whose late answers are then discarded (`SurveyorSocket::send`). The body is copied before the call returns; the
/// send runs as the op written to `out`, and waits there for room under
/// `send_timeout`. Release the op with `weida_nng_surveyor_socket_send_op_drop`.
/// Best effort, like every SP broadcast: a respondent whose queue cannot take the survey loses it and is then indistinguishable from one that chose not to answer.
///
/// # Safety
///
/// `h` is NULL or a live socket; `data` is NULL or `len` readable bytes;
/// `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_surveyor_socket_send(
    h: *const weida_nng_surveyor_socket,
    data: *const u8,
    len: usize,
    out: *mut *mut weida_nng_surveyor_socket_send_op,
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
pub unsafe extern "C" fn weida_nng_surveyor_socket_send_op_fd(
    op: *const weida_nng_surveyor_socket_send_op,
    out: *mut i64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_fd(op, out) }
}

/// Waits up to `timeout_ms` (R4) for the send. `0` once the survey is sent.
///
/// # Safety
///
/// `op` is NULL or a live send op.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_surveyor_socket_send_op_wait(
    op: *const weida_nng_surveyor_socket_send_op,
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
pub unsafe extern "C" fn weida_nng_surveyor_socket_send_op_drop(
    op: *mut weida_nng_surveyor_socket_send_op,
) {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_drop(op) }
}

/// Opens a SURVEYOR context (`SurveyorSocket::context`, `nng_ctx_open`): a context with its own survey and its own deadline. Release it with
/// `weida_nng_surveyor_ctx_drop`.
///
/// # Safety
///
/// `h` is NULL or a live socket; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_surveyor_socket_context(
    h: *const weida_nng_surveyor_socket,
    out: *mut *mut weida_nng_surveyor_ctx,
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
                into_handle(weida_nng_surveyor_ctx::new(h.reactor.clone(), ctx)),
            )
        };
        Ok(0)
    })
}

/// Opens the socket's own SURVEYOR context (`SurveyorSocket::implicit_context`, `nng_ctx_open`): the context the socket's own `_send` and `_recv` use, as a handle of its own. Release it with
/// `weida_nng_surveyor_ctx_drop`.
///
/// # Safety
///
/// `h` is NULL or a live socket; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_surveyor_socket_implicit_context(
    h: *const weida_nng_surveyor_socket,
    out: *mut *mut weida_nng_surveyor_ctx,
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
                into_handle(weida_nng_surveyor_ctx::new(h.reactor.clone(), ctx)),
            )
        };
        Ok(0)
    })
}

/// `NNG_OPT_SURVEYOR_SURVEYTIME` in microseconds (`SurveyorSocket::survey_time`,
/// R7); 0 for NULL.
///
/// # Safety
///
/// `h` is NULL or a live socket.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_surveyor_socket_survey_time_us(
    h: *const weida_nng_surveyor_socket,
) -> u64 {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || {
        unsafe { borrow(h) }.map_or(0, |h| {
            u64::try_from(h.socket.survey_time().as_micros()).unwrap_or(u64::MAX)
        })
    })
}

/// Responses thrown away because their survey had expired or was replaced,
/// because the respondent had already answered, or because the survey already
/// held as many answers as it may (`SurveyorSocket::discarded_late`). Drains
/// the pipes first, so a late answer that arrived after the last receive gave
/// up is counted. 0 for NULL.
///
/// # Safety
///
/// `h` is NULL or a live socket.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_surveyor_socket_discarded_late(
    h: *const weida_nng_surveyor_socket,
) -> u64 {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || {
        unsafe { borrow(h) }.map_or(0, |h| h.socket.discarded_late())
    })
}

/// One SURVEYOR transaction (`SurveyorCtx`, `nng_ctx`): its own state over the socket's
/// pipes. Usable from any thread (R5); a send or receive on it is as on the
/// socket.
pub struct weida_nng_surveyor_ctx {
    ctx: SurveyorCtx,
    recv: Receiver<SurveyorCtx, Message>,
    reactor: Reactor,
}

impl weida_nng_surveyor_ctx {
    fn new(reactor: Reactor, ctx: SurveyorCtx) -> weida_nng_surveyor_ctx {
        weida_nng_surveyor_ctx {
            recv: socket::receiver(ctx.clone()),
            reactor,
            ctx,
        }
    }
}

impl Handle for weida_nng_surveyor_ctx {
    type Inner = SurveyorCtx;
    fn inner(&self) -> &SurveyorCtx {
        &self.ctx
    }
    fn reactor(&self) -> &Reactor {
        &self.reactor
    }
}

/// This context's id (`SurveyorCtx::id`, `nng_ctx_id`); 0 for NULL.
///
/// # Safety
///
/// `c` is NULL or a live context.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_surveyor_ctx_id(c: *const weida_nng_surveyor_ctx) -> u64 {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || unsafe { borrow(c) }.map_or(0, |c| c.ctx.id().get()))
}

/// The pending `SurveyorCtx::send`.
pub struct weida_nng_surveyor_ctx_send_op {
    op: Arc<Op<()>>,
    _reactor: Reactor,
}

impl AsOp for weida_nng_surveyor_ctx_send_op {
    type Output = ();
    type Lib = Nng;
    fn op(&self) -> &Op<()> {
        &self.op
    }
}

impl OpHandle<()> for weida_nng_surveyor_ctx_send_op {
    fn started(op: Arc<Op<()>>, reactor: Reactor) -> Self {
        weida_nng_surveyor_ctx_send_op {
            op,
            _reactor: reactor,
        }
    }
}

/// Broadcasts `data` as a survey on this context and starts its deadline. Starting another survey cancels this context's previous one (`SurveyorCtx::send`). The body is copied before the call returns;
/// the send runs as the op written to `out`. Release the op with
/// `weida_nng_surveyor_ctx_send_op_drop`.
///
/// # Safety
///
/// `c` is NULL or a live context; `data` is NULL or `len` readable bytes;
/// `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_surveyor_ctx_send(
    c: *const weida_nng_surveyor_ctx,
    data: *const u8,
    len: usize,
    out: *mut *mut weida_nng_surveyor_ctx_send_op,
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
pub unsafe extern "C" fn weida_nng_surveyor_ctx_send_op_fd(
    op: *const weida_nng_surveyor_ctx_send_op,
    out: *mut i64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_fd(op, out) }
}

/// Waits up to `timeout_ms` (R4) for the send. `0` once the survey is sent.
///
/// # Safety
///
/// `op` is NULL or a live send op.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_surveyor_ctx_send_op_wait(
    op: *const weida_nng_surveyor_ctx_send_op,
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
pub unsafe extern "C" fn weida_nng_surveyor_ctx_send_op_drop(
    op: *mut weida_nng_surveyor_ctx_send_op,
) {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_drop(op) }
}

/// Collects the next response to this context's survey (try, R3a; `SurveyorCtx::recv`) within `timeout_ms` (R4), written to
/// `out`. `-WEIDA_NNG_ESTATE` with no active survey, `-WEIDA_NNG_ETIMEDOUT` once the deadline passes with nothing more collected, and `-WEIDA_NNG_ESTATE` again after that, because the survey is over. A take that gives up (`-WEIDA_NNG_EAGAIN`) stays in flight:
/// the next call resumes it. A second concurrent receive on one context is
/// `-WEIDA_NNG_ESTATE` in Rust; here concurrent callers serialise on the
/// handle (R5). Release the message with `weida_nng_message_drop`.
///
/// # Safety
///
/// `c` is NULL or a live context; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_surveyor_ctx_recv(
    c: *const weida_nng_surveyor_ctx,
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

/// The readiness descriptor of `weida_nng_surveyor_ctx_recv` (R11), raised once
/// when first asked for.
///
/// # Safety
///
/// `c` is NULL or a live context; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_surveyor_ctx_recv_fd(
    c: *const weida_nng_surveyor_ctx,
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
pub unsafe extern "C" fn weida_nng_surveyor_ctx_drop(c: *mut weida_nng_surveyor_ctx) {
    // SAFETY: forwarded from this function's contract.
    guard_void(|| {
        if let Some(c) = unsafe { release(c) } {
            drop(c.recv.close());
        }
    });
}

/// A RESPONDENT socket (`RespondentSocket`): receives a survey, then answers it or does not. Usable from any thread (R5). Its own `_recv` and `_send` use the socket's implicit context; `_context` opens more.
pub struct weida_nng_respondent_socket {
    socket: RespondentSocket,
    recv: Receiver<RespondentSocket, Message>,
    reactor: Reactor,
}

impl Handle for weida_nng_respondent_socket {
    type Inner = RespondentSocket;
    fn inner(&self) -> &RespondentSocket {
        &self.socket
    }
    fn reactor(&self) -> &Reactor {
        &self.reactor
    }
}

/// Creates a RESPONDENT socket on `ctx` (`RespondentSocket::new`, `RespondentSocket::with_options`).
/// `options` NULL is the defaults; they are validated here, for this protocol,
/// by the Rust library: `-WEIDA_NNG_EINVALID_VALUE` for a value it refuses and
/// `-WEIDA_NNG_ENOTSUP` for an option that means nothing for RESPONDENT
/// (docs/c/nng.md, "Options"). `-WEIDA_NNG_ENOFILES` when the context already
/// holds its ceiling of sockets, `-WEIDA_NNG_EOBJECT_CLOSED` once it is shut
/// down. Release the socket with `weida_nng_respondent_socket_drop`.
///
/// # Safety
///
/// `ctx` is NULL or a live context; `options` is NULL or live options; `out`
/// is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_respondent_socket_new(
    ctx: *const weida_nng_context,
    options: *const weida_nng_socket_options,
    out: *mut *mut weida_nng_respondent_socket,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe {
        socket::open(
            ctx,
            options,
            out,
            RespondentSocket::with_options,
            |reactor, socket| weida_nng_respondent_socket {
                recv: socket::receiver(socket.clone()),
                reactor,
                socket,
            },
        )
    }
}

/// The pending `RespondentSocket::dial` or `RespondentSocket::dial_with`.
pub struct weida_nng_respondent_socket_dial_op {
    op: Arc<Op<Dialer>>,
    _reactor: Reactor,
}

impl AsOp for weida_nng_respondent_socket_dial_op {
    type Output = Dialer;
    type Lib = Nng;
    fn op(&self) -> &Op<Dialer> {
        &self.op
    }
}

impl OpHandle<Dialer> for weida_nng_respondent_socket_dial_op {
    fn started(op: Arc<Op<Dialer>>, reactor: Reactor) -> Self {
        weida_nng_respondent_socket_dial_op {
            op,
            _reactor: reactor,
        }
    }
}

/// Dials `url` (`RespondentSocket::dial`, `nng_dial`): the dial runs as the op written to
/// `out` and finishes once the peer's protocol header has arrived. A refused
/// first connection is the op's failure and no retry starts; once a pipe has
/// existed the dialler redials it whenever it closes. Release the op with
/// `weida_nng_respondent_socket_dial_op_drop`.
///
/// # Safety
///
/// `h` is NULL or a live socket; `url` is NULL or a NUL-terminated string;
/// `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_respondent_socket_dial(
    h: *const weida_nng_respondent_socket,
    url: *const c_char,
    out: *mut *mut weida_nng_respondent_socket_dial_op,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { socket::dial(h, url, std::ptr::null(), out) }
}

/// Dials `url` under this endpoint's own options (`RespondentSocket::dial_with`); NULL
/// `options` is `weida_nng_respondent_socket_dial`.
///
/// # Safety
///
/// `h` is NULL or a live socket; `url` is NULL or a NUL-terminated string;
/// `options` is NULL or live endpoint options; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_respondent_socket_dial_with(
    h: *const weida_nng_respondent_socket,
    url: *const c_char,
    options: *const weida_nng_endpoint_options,
    out: *mut *mut weida_nng_respondent_socket_dial_op,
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
pub unsafe extern "C" fn weida_nng_respondent_socket_dial_op_fd(
    op: *const weida_nng_respondent_socket_dial_op,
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
pub unsafe extern "C" fn weida_nng_respondent_socket_dial_op_wait(
    op: *const weida_nng_respondent_socket_dial_op,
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
pub unsafe extern "C" fn weida_nng_respondent_socket_dial_op_drop(
    op: *mut weida_nng_respondent_socket_dial_op,
) {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_drop(op) }
}

/// The pending `RespondentSocket::listen` or `RespondentSocket::listen_with`.
pub struct weida_nng_respondent_socket_listen_op {
    op: Arc<Op<Listener>>,
    _reactor: Reactor,
}

impl AsOp for weida_nng_respondent_socket_listen_op {
    type Output = Listener;
    type Lib = Nng;
    fn op(&self) -> &Op<Listener> {
        &self.op
    }
}

impl OpHandle<Listener> for weida_nng_respondent_socket_listen_op {
    fn started(op: Arc<Op<Listener>>, reactor: Reactor) -> Self {
        weida_nng_respondent_socket_listen_op {
            op,
            _reactor: reactor,
        }
    }
}

/// Listens on `url` and accepts automatically (`RespondentSocket::listen`, `nng_listen`):
/// the bind runs as the op written to `out`. Release the op with
/// `weida_nng_respondent_socket_listen_op_drop`.
///
/// # Safety
///
/// `h` is NULL or a live socket; `url` is NULL or a NUL-terminated string;
/// `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_respondent_socket_listen(
    h: *const weida_nng_respondent_socket,
    url: *const c_char,
    out: *mut *mut weida_nng_respondent_socket_listen_op,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { socket::listen(h, url, std::ptr::null(), out) }
}

/// Listens on `url` under this endpoint's own options (`RespondentSocket::listen_with`),
/// which is where a per-listener `recv_max_size` goes; NULL `options` is
/// `weida_nng_respondent_socket_listen`.
///
/// # Safety
///
/// `h` is NULL or a live socket; `url` is NULL or a NUL-terminated string;
/// `options` is NULL or live endpoint options; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_respondent_socket_listen_with(
    h: *const weida_nng_respondent_socket,
    url: *const c_char,
    options: *const weida_nng_endpoint_options,
    out: *mut *mut weida_nng_respondent_socket_listen_op,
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
pub unsafe extern "C" fn weida_nng_respondent_socket_listen_op_fd(
    op: *const weida_nng_respondent_socket_listen_op,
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
pub unsafe extern "C" fn weida_nng_respondent_socket_listen_op_wait(
    op: *const weida_nng_respondent_socket_listen_op,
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
pub unsafe extern "C" fn weida_nng_respondent_socket_listen_op_drop(
    op: *mut weida_nng_respondent_socket_listen_op,
) {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_drop(op) }
}

/// Dials `url` without waiting (`RespondentSocket::dial_nonblocking`,
/// `NNG_FLAG_NONBLOCK`): the dialler exists at once and the pipe appears
/// whenever the peer does, retrying with the reconnect backoff. Release the
/// dialler with `weida_nng_dialer_drop`.
///
/// # Safety
///
/// `h` is NULL or a live socket; `url` is NULL or a NUL-terminated string;
/// `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_respondent_socket_dial_nonblocking(
    h: *const weida_nng_respondent_socket,
    url: *const c_char,
    out: *mut *mut weida_nng_dialer,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { socket::dial_nonblocking(h, url, out) }
}

/// Installs the queue the socket's pipe events arrive in (`RespondentSocket::notify`,
/// `nng_pipe_notify`), replacing any installed before; NULL removes the
/// gate and accepts every pipe. See `weida_nng_pipe_queue`: an `AddPre`
/// event waits for its answer.
///
/// # Safety
///
/// `h` is NULL or a live socket; `queue` is NULL or a live queue.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_respondent_socket_notify(
    h: *const weida_nng_respondent_socket,
    queue: *const weida_nng_pipe_queue,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { socket::notify(h, queue) }
}

/// The pipes the socket holds right now (`RespondentSocket::pipe_count`); 0 for NULL.
///
/// # Safety
///
/// `h` is NULL or a live socket.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_respondent_socket_pipe_count(
    h: *const weida_nng_respondent_socket,
) -> usize {
    // SAFETY: forwarded from this function's contract.
    unsafe { socket::pipe_count(h) }
}

/// What the socket knows about each of its pipes (`RespondentSocket::pipe_infos`), as a
/// read-only snapshot in id order. Release it with
/// `weida_nng_pipe_infos_drop`.
///
/// # Safety
///
/// `h` is NULL or a live socket; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_respondent_socket_pipe_infos(
    h: *const weida_nng_respondent_socket,
    out: *mut *mut weida_nng_pipe_infos,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { socket::pipe_infos(h, out) }
}

/// What the socket speaks (`RespondentSocket::protocol`): `WEIDA_NNG_PROTOCOL_RESPONDENT`; -1 for
/// NULL.
///
/// # Safety
///
/// `h` is NULL or a live socket.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_respondent_socket_protocol(
    h: *const weida_nng_respondent_socket,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { socket::protocol(h) }
}

/// A copy of the options the socket runs under (`RespondentSocket::options`); release
/// it with `weida_nng_socket_options_drop`.
///
/// # Safety
///
/// `h` is NULL or a live socket; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_respondent_socket_options(
    h: *const weida_nng_respondent_socket,
    out: *mut *mut weida_nng_socket_options,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { socket::options(h, out) }
}

/// Stops dialling and accepting and destroys every pipe, discarding what is
/// queued (`RespondentSocket::close`, `nng_close`). The handle stays valid until it is
/// dropped; every wait on the socket then ends with
/// `-WEIDA_NNG_EOBJECT_CLOSED`.
///
/// # Safety
///
/// `h` is NULL or a live socket.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_respondent_socket_close(
    h: *const weida_nng_respondent_socket,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { socket::close(h) }
}

/// Releases the caller's reference to the socket. Like `RespondentSocket` itself, the
/// socket closes once the last reference is gone, **after** the messages
/// already queued for each peer have been written; `_close` discards them
/// instead. A wait on the handle returns `-WEIDA_NNG_ECLOSED`. NULL does
/// nothing.
///
/// # Safety
///
/// `h` is NULL or a live socket, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_respondent_socket_drop(h: *mut weida_nng_respondent_socket) {
    // SAFETY: forwarded from this function's contract.
    guard_void(|| {
        if let Some(h) = unsafe { release(h) } {
            drop(h.recv.close());
        }
    });
}

/// Takes the next message (try, R3a; `RespondentSocket::recv`) within `timeout_ms` (R4) and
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
pub unsafe extern "C" fn weida_nng_respondent_socket_recv(
    h: *const weida_nng_respondent_socket,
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

/// The readiness descriptor of `weida_nng_respondent_socket_recv` (R11): readable
/// from a wake until a try returns `-WEIDA_NNG_EAGAIN`. It is raised once
/// when first asked for, so a message that arrived before the first try is
/// not missed: that first try may find nothing, which R11 allows.
///
/// # Safety
///
/// `h` is NULL or a live socket; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_respondent_socket_recv_fd(
    h: *const weida_nng_respondent_socket,
    out: *mut i64,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let h = unsafe { borrow(h) }?;
        // SAFETY: forwarded from this function's contract.
        unsafe { socket::receiver_fd(&h.recv, out) }
    })
}

/// The pending `RespondentSocket::send`.
pub struct weida_nng_respondent_socket_send_op {
    op: Arc<Op<()>>,
    _reactor: Reactor,
}

impl AsOp for weida_nng_respondent_socket_send_op {
    type Output = ();
    type Lib = Nng;
    fn op(&self) -> &Op<()> {
        &self.op
    }
}

impl OpHandle<()> for weida_nng_respondent_socket_send_op {
    fn started(op: Arc<Op<()>>, reactor: Reactor) -> Self {
        weida_nng_respondent_socket_send_op {
            op,
            _reactor: reactor,
        }
    }
}

/// Answers the survey the socket's own context received (`RespondentSocket::send`). The body is copied before the call returns; the
/// send runs as the op written to `out`, and waits there for room under
/// `send_timeout`. Release the op with `weida_nng_respondent_socket_send_op_drop`.
/// An answer whose surveyor has gone is discarded, not reported.
///
/// # Safety
///
/// `h` is NULL or a live socket; `data` is NULL or `len` readable bytes;
/// `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_respondent_socket_send(
    h: *const weida_nng_respondent_socket,
    data: *const u8,
    len: usize,
    out: *mut *mut weida_nng_respondent_socket_send_op,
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
pub unsafe extern "C" fn weida_nng_respondent_socket_send_op_fd(
    op: *const weida_nng_respondent_socket_send_op,
    out: *mut i64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_fd(op, out) }
}

/// Waits up to `timeout_ms` (R4) for the send. `0` once the response is queued or discarded; `-WEIDA_NNG_ESTATE` when nothing was received to answer.
///
/// # Safety
///
/// `op` is NULL or a live send op.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_respondent_socket_send_op_wait(
    op: *const weida_nng_respondent_socket_send_op,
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
pub unsafe extern "C" fn weida_nng_respondent_socket_send_op_drop(
    op: *mut weida_nng_respondent_socket_send_op,
) {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_drop(op) }
}

/// Opens a RESPONDENT context (`RespondentSocket::context`, `nng_ctx_open`): a context that answers one survey independently of the others. Release it with
/// `weida_nng_respondent_ctx_drop`.
///
/// # Safety
///
/// `h` is NULL or a live socket; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_respondent_socket_context(
    h: *const weida_nng_respondent_socket,
    out: *mut *mut weida_nng_respondent_ctx,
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
                into_handle(weida_nng_respondent_ctx::new(h.reactor.clone(), ctx)),
            )
        };
        Ok(0)
    })
}

/// Opens the socket's own RESPONDENT context (`RespondentSocket::implicit_context`, `nng_ctx_open`): the context the socket's own `_recv` and `_send` use, as a handle of its own. Release it with
/// `weida_nng_respondent_ctx_drop`.
///
/// # Safety
///
/// `h` is NULL or a live socket; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_respondent_socket_implicit_context(
    h: *const weida_nng_respondent_socket,
    out: *mut *mut weida_nng_respondent_ctx,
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
                into_handle(weida_nng_respondent_ctx::new(h.reactor.clone(), ctx)),
            )
        };
        Ok(0)
    })
}

/// Surveys dropped with their pipe kept (`RespondentSocket::dropped`): a tag
/// stack deeper than the socket's `max_ttl`, or a payload over
/// `recv_max_size` once the stack is taken off. The surveyor is told nothing.
/// 0 for NULL.
///
/// # Safety
///
/// `h` is NULL or a live socket.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_respondent_socket_dropped(
    h: *const weida_nng_respondent_socket,
) -> u64 {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || unsafe { borrow(h) }.map_or(0, |h| h.socket.dropped()))
}

/// One RESPONDENT transaction (`RespondentCtx`, `nng_ctx`): its own state over the socket's
/// pipes. Usable from any thread (R5); a send or receive on it is as on the
/// socket.
pub struct weida_nng_respondent_ctx {
    ctx: RespondentCtx,
    recv: Receiver<RespondentCtx, Message>,
    reactor: Reactor,
}

impl weida_nng_respondent_ctx {
    fn new(reactor: Reactor, ctx: RespondentCtx) -> weida_nng_respondent_ctx {
        weida_nng_respondent_ctx {
            recv: socket::receiver(ctx.clone()),
            reactor,
            ctx,
        }
    }
}

impl Handle for weida_nng_respondent_ctx {
    type Inner = RespondentCtx;
    fn inner(&self) -> &RespondentCtx {
        &self.ctx
    }
    fn reactor(&self) -> &Reactor {
        &self.reactor
    }
}

/// This context's id (`RespondentCtx::id`, `nng_ctx_id`); 0 for NULL.
///
/// # Safety
///
/// `c` is NULL or a live context.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_respondent_ctx_id(c: *const weida_nng_respondent_ctx) -> u64 {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || unsafe { borrow(c) }.map_or(0, |c| c.ctx.id().get()))
}

/// The pending `RespondentCtx::send`.
pub struct weida_nng_respondent_ctx_send_op {
    op: Arc<Op<()>>,
    _reactor: Reactor,
}

impl AsOp for weida_nng_respondent_ctx_send_op {
    type Output = ();
    type Lib = Nng;
    fn op(&self) -> &Op<()> {
        &self.op
    }
}

impl OpHandle<()> for weida_nng_respondent_ctx_send_op {
    fn started(op: Arc<Op<()>>, reactor: Reactor) -> Self {
        weida_nng_respondent_ctx_send_op {
            op,
            _reactor: reactor,
        }
    }
}

/// Answers the survey this context received. An answer whose surveyor has gone is discarded (`RespondentCtx::send`). The body is copied before the call returns;
/// the send runs as the op written to `out`. Release the op with
/// `weida_nng_respondent_ctx_send_op_drop`.
///
/// # Safety
///
/// `c` is NULL or a live context; `data` is NULL or `len` readable bytes;
/// `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_respondent_ctx_send(
    c: *const weida_nng_respondent_ctx,
    data: *const u8,
    len: usize,
    out: *mut *mut weida_nng_respondent_ctx_send_op,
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
pub unsafe extern "C" fn weida_nng_respondent_ctx_send_op_fd(
    op: *const weida_nng_respondent_ctx_send_op,
    out: *mut i64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_fd(op, out) }
}

/// Waits up to `timeout_ms` (R4) for the send. `0` once the response is queued or discarded; `-WEIDA_NNG_ESTATE` when nothing was received to answer.
///
/// # Safety
///
/// `op` is NULL or a live send op.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_respondent_ctx_send_op_wait(
    op: *const weida_nng_respondent_ctx_send_op,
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
pub unsafe extern "C" fn weida_nng_respondent_ctx_send_op_drop(
    op: *mut weida_nng_respondent_ctx_send_op,
) {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_drop(op) }
}

/// Receives one survey on this context, remembering how to answer it (try, R3a; `RespondentCtx::recv`) within `timeout_ms` (R4), written to
/// `out`. A take that gives up (`-WEIDA_NNG_EAGAIN`) stays in flight:
/// the next call resumes it. A second concurrent receive on one context is
/// `-WEIDA_NNG_ESTATE` in Rust; here concurrent callers serialise on the
/// handle (R5). Release the message with `weida_nng_message_drop`.
///
/// # Safety
///
/// `c` is NULL or a live context; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_respondent_ctx_recv(
    c: *const weida_nng_respondent_ctx,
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

/// The readiness descriptor of `weida_nng_respondent_ctx_recv` (R11), raised once
/// when first asked for.
///
/// # Safety
///
/// `c` is NULL or a live context; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_respondent_ctx_recv_fd(
    c: *const weida_nng_respondent_ctx,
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
pub unsafe extern "C" fn weida_nng_respondent_ctx_drop(c: *mut weida_nng_respondent_ctx) {
    // SAFETY: forwarded from this function's contract.
    guard_void(|| {
        if let Some(c) = unsafe { release(c) } {
            drop(c.recv.close());
        }
    });
}

#[cfg(test)]
mod surveyor_tests {
    use super::*;
    use crate::context::{weida_nng_context_drop, weida_nng_context_socket_count};
    use crate::error::{
        WEIDA_NNG_EADDRINUSE, WEIDA_NNG_EADDRINVAL, WEIDA_NNG_EINVALID_VALUE, WEIDA_NNG_ESTATE,
    };
    use crate::machinery::{WEIDA_NNG_EAGAIN, WEIDA_NNG_EINVAL};
    use crate::options::{
        weida_nng_socket_options_drop, weida_nng_socket_options_new,
        weida_nng_socket_options_recv_max_size, weida_nng_socket_options_set_max_pipes,
    };
    use crate::pipe::{weida_nng_pipe_infos_drop, weida_nng_pipe_infos_len};
    use crate::testing::{context, ok, settle};
    use crate::values::WEIDA_NNG_PROTOCOL_SURVEYOR;
    use std::ptr::{null, null_mut};

    #[test]
    fn a_socket_is_made_on_a_context_and_reports_what_it_speaks() {
        let ctx = context();
        let (mut h, mut infos, mut options) = (null_mut(), null_mut(), null_mut());
        // SAFETY: live handles and writable out-parameters throughout.
        unsafe {
            ok(weida_nng_surveyor_socket_new(ctx, null(), &mut h));
            assert_eq!(weida_nng_context_socket_count(ctx), 1);
            assert_eq!(
                weida_nng_surveyor_socket_protocol(h),
                WEIDA_NNG_PROTOCOL_SURVEYOR
            );
            assert_eq!(weida_nng_surveyor_socket_pipe_count(h), 0);
            ok(weida_nng_surveyor_socket_pipe_infos(h, &mut infos));
            assert_eq!(weida_nng_pipe_infos_len(infos), 0);
            weida_nng_pipe_infos_drop(infos);
            ok(weida_nng_surveyor_socket_options(h, &mut options));
            assert_eq!(weida_nng_socket_options_recv_max_size(options), 1 << 20);
            weida_nng_socket_options_drop(options);
            let mut m = null_mut();
            assert_eq!(
                weida_nng_surveyor_socket_recv(h, 0, &mut m),
                -WEIDA_NNG_ESTATE
            );
            assert!(m.is_null());
            let mut fd = -1;
            ok(weida_nng_surveyor_socket_recv_fd(h, &mut fd));
            assert!(fd >= 0);
            ok(weida_nng_surveyor_socket_close(h));
            ok(weida_nng_surveyor_socket_close(h));
            weida_nng_surveyor_socket_drop(h);
            assert_eq!(
                weida_nng_surveyor_socket_new(null(), null(), &mut h),
                -WEIDA_NNG_EINVAL
            );
            assert_eq!(weida_nng_surveyor_socket_protocol(null()), -1);
            assert_eq!(weida_nng_surveyor_socket_pipe_count(null()), 0);
            weida_nng_surveyor_socket_drop(null_mut());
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
                weida_nng_surveyor_socket_new(ctx, o, &mut h),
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
            ok(weida_nng_surveyor_socket_new(ctx, null(), &mut h));
            assert_eq!(
                weida_nng_surveyor_socket_dial_nonblocking(h, c"orders".as_ptr(), &mut d),
                -WEIDA_NNG_EADDRINVAL
            );
            ok(weida_nng_surveyor_socket_dial_nonblocking(
                h,
                c"inproc://weida-nng-c-unit-nonblocking-surveyor".as_ptr(),
                &mut d,
            ));
            assert_ne!(crate::endpoint::weida_nng_dialer_id(d), 0);
            let mut len = 0;
            let url = crate::endpoint::weida_nng_dialer_url(d, &mut len);
            assert_eq!(
                std::slice::from_raw_parts(url.cast::<u8>(), len),
                b"inproc://weida-nng-c-unit-nonblocking-surveyor"
            );
            ok(crate::endpoint::weida_nng_dialer_endpoint(d, &mut e));
            assert_eq!(
                crate::endpoint::weida_nng_endpoint_transport(e),
                crate::values::WEIDA_NNG_TRANSPORT_INPROC
            );
            crate::endpoint::weida_nng_endpoint_drop(e);
            ok(crate::endpoint::weida_nng_dialer_close(d));
            crate::endpoint::weida_nng_dialer_drop(d);
            weida_nng_surveyor_socket_drop(h);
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
            ok(weida_nng_surveyor_socket_new(ctx, null(), &mut h));
            ok(weida_nng_surveyor_socket_dial(
                h,
                c"inproc://weida-nng-c-unit-nobody-surveyor".as_ptr(),
                &mut dial,
            ));
            // NNG's inproc dialler retries rather than failing: a dial to a
            // name nobody holds waits for the bind, and dropping it ends the wait.
            assert_eq!(
                weida_nng_surveyor_socket_dial_op_wait(dial, 0, &mut dialer),
                -WEIDA_NNG_EAGAIN
            );
            weida_nng_surveyor_socket_dial_op_drop(dial);

            ok(weida_nng_surveyor_socket_listen(
                h,
                c"inproc://weida-nng-c-unit-bound-surveyor".as_ptr(),
                &mut listen,
            ));
            ok(settle("the listen", || {
                weida_nng_surveyor_socket_listen_op_wait(listen, 0, &mut listener)
            })
            .await);
            assert_ne!(crate::endpoint::weida_nng_listener_id(listener), 0);
            ok(weida_nng_surveyor_socket_listen_with(
                h,
                c"inproc://weida-nng-c-unit-bound-surveyor".as_ptr(),
                null(),
                &mut again,
            ));
            assert_eq!(
                settle("the second listen", || {
                    weida_nng_surveyor_socket_listen_op_wait(again, 0, &mut second)
                })
                .await,
                -WEIDA_NNG_EADDRINUSE
            );
            ok(crate::endpoint::weida_nng_listener_close(listener));
            crate::endpoint::weida_nng_listener_drop(listener);
            weida_nng_surveyor_socket_listen_op_drop(listen);
            weida_nng_surveyor_socket_listen_op_drop(again);
            weida_nng_surveyor_socket_drop(h);
            weida_nng_context_drop(ctx);
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_survey_context_collects_nothing_until_a_survey_is_sent() {
        let ctx = context();
        let (mut h, mut own, mut implicit, mut m) =
            (null_mut(), null_mut(), null_mut(), null_mut());
        // SAFETY: live handles and writable out-parameters throughout.
        unsafe {
            ok(weida_nng_surveyor_socket_new(ctx, null(), &mut h));
            ok(weida_nng_surveyor_socket_context(h, &mut own));
            ok(weida_nng_surveyor_socket_implicit_context(h, &mut implicit));
            assert_ne!(
                weida_nng_surveyor_ctx_id(own),
                weida_nng_surveyor_ctx_id(implicit)
            );
            assert_eq!(
                weida_nng_surveyor_ctx_recv(own, 0, &mut m),
                -WEIDA_NNG_ESTATE
            );
            assert_eq!(weida_nng_surveyor_socket_survey_time_us(h), 1_000_000);
            assert_eq!(weida_nng_surveyor_socket_discarded_late(h), 0);
            assert_eq!(weida_nng_surveyor_socket_survey_time_us(null()), 0);
            weida_nng_surveyor_ctx_drop(own);
            weida_nng_surveyor_ctx_drop(implicit);
            weida_nng_surveyor_socket_drop(h);
            weida_nng_context_drop(ctx);
        }
    }
}

#[cfg(test)]
mod respondent_tests {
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
    use crate::values::WEIDA_NNG_PROTOCOL_RESPONDENT;
    use std::ptr::{null, null_mut};

    #[test]
    fn a_socket_is_made_on_a_context_and_reports_what_it_speaks() {
        let ctx = context();
        let (mut h, mut infos, mut options) = (null_mut(), null_mut(), null_mut());
        // SAFETY: live handles and writable out-parameters throughout.
        unsafe {
            ok(weida_nng_respondent_socket_new(ctx, null(), &mut h));
            assert_eq!(weida_nng_context_socket_count(ctx), 1);
            assert_eq!(
                weida_nng_respondent_socket_protocol(h),
                WEIDA_NNG_PROTOCOL_RESPONDENT
            );
            assert_eq!(weida_nng_respondent_socket_pipe_count(h), 0);
            ok(weida_nng_respondent_socket_pipe_infos(h, &mut infos));
            assert_eq!(weida_nng_pipe_infos_len(infos), 0);
            weida_nng_pipe_infos_drop(infos);
            ok(weida_nng_respondent_socket_options(h, &mut options));
            assert_eq!(weida_nng_socket_options_recv_max_size(options), 1 << 20);
            weida_nng_socket_options_drop(options);
            let mut m = null_mut();
            assert_eq!(
                weida_nng_respondent_socket_recv(h, 0, &mut m),
                -WEIDA_NNG_EAGAIN
            );
            assert!(m.is_null());
            let mut fd = -1;
            ok(weida_nng_respondent_socket_recv_fd(h, &mut fd));
            assert!(fd >= 0);
            ok(weida_nng_respondent_socket_close(h));
            assert_eq!(
                weida_nng_respondent_socket_recv(h, 0, &mut m),
                -WEIDA_NNG_EOBJECT_CLOSED
            );
            ok(weida_nng_respondent_socket_close(h));
            weida_nng_respondent_socket_drop(h);
            assert_eq!(
                weida_nng_respondent_socket_new(null(), null(), &mut h),
                -WEIDA_NNG_EINVAL
            );
            assert_eq!(weida_nng_respondent_socket_protocol(null()), -1);
            assert_eq!(weida_nng_respondent_socket_pipe_count(null()), 0);
            weida_nng_respondent_socket_drop(null_mut());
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
                weida_nng_respondent_socket_new(ctx, o, &mut h),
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
            ok(weida_nng_respondent_socket_new(ctx, null(), &mut h));
            assert_eq!(
                weida_nng_respondent_socket_dial_nonblocking(h, c"orders".as_ptr(), &mut d),
                -WEIDA_NNG_EADDRINVAL
            );
            ok(weida_nng_respondent_socket_dial_nonblocking(
                h,
                c"inproc://weida-nng-c-unit-nonblocking-respondent".as_ptr(),
                &mut d,
            ));
            assert_ne!(crate::endpoint::weida_nng_dialer_id(d), 0);
            let mut len = 0;
            let url = crate::endpoint::weida_nng_dialer_url(d, &mut len);
            assert_eq!(
                std::slice::from_raw_parts(url.cast::<u8>(), len),
                b"inproc://weida-nng-c-unit-nonblocking-respondent"
            );
            ok(crate::endpoint::weida_nng_dialer_endpoint(d, &mut e));
            assert_eq!(
                crate::endpoint::weida_nng_endpoint_transport(e),
                crate::values::WEIDA_NNG_TRANSPORT_INPROC
            );
            crate::endpoint::weida_nng_endpoint_drop(e);
            ok(crate::endpoint::weida_nng_dialer_close(d));
            crate::endpoint::weida_nng_dialer_drop(d);
            weida_nng_respondent_socket_drop(h);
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
            ok(weida_nng_respondent_socket_new(ctx, null(), &mut h));
            ok(weida_nng_respondent_socket_dial(
                h,
                c"inproc://weida-nng-c-unit-nobody-respondent".as_ptr(),
                &mut dial,
            ));
            // NNG's inproc dialler retries rather than failing: a dial to a
            // name nobody holds waits for the bind, and dropping it ends the wait.
            assert_eq!(
                weida_nng_respondent_socket_dial_op_wait(dial, 0, &mut dialer),
                -WEIDA_NNG_EAGAIN
            );
            weida_nng_respondent_socket_dial_op_drop(dial);

            ok(weida_nng_respondent_socket_listen(
                h,
                c"inproc://weida-nng-c-unit-bound-respondent".as_ptr(),
                &mut listen,
            ));
            ok(settle("the listen", || {
                weida_nng_respondent_socket_listen_op_wait(listen, 0, &mut listener)
            })
            .await);
            assert_ne!(crate::endpoint::weida_nng_listener_id(listener), 0);
            ok(weida_nng_respondent_socket_listen_with(
                h,
                c"inproc://weida-nng-c-unit-bound-respondent".as_ptr(),
                null(),
                &mut again,
            ));
            assert_eq!(
                settle("the second listen", || {
                    weida_nng_respondent_socket_listen_op_wait(again, 0, &mut second)
                })
                .await,
                -WEIDA_NNG_EADDRINUSE
            );
            ok(crate::endpoint::weida_nng_listener_close(listener));
            crate::endpoint::weida_nng_listener_drop(listener);
            weida_nng_respondent_socket_listen_op_drop(listen);
            weida_nng_respondent_socket_listen_op_drop(again);
            weida_nng_respondent_socket_drop(h);
            weida_nng_context_drop(ctx);
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_response_needs_a_survey() {
        let ctx = context();
        let (mut h, mut own, mut send) = (null_mut(), null_mut(), null_mut());
        // SAFETY: live handles and writable out-parameters throughout.
        unsafe {
            ok(weida_nng_respondent_socket_new(ctx, null(), &mut h));
            ok(weida_nng_respondent_socket_context(h, &mut own));
            ok(weida_nng_respondent_ctx_send(
                own,
                b"x".as_ptr(),
                1,
                &mut send,
            ));
            assert_eq!(
                settle("the response with no survey", || {
                    weida_nng_respondent_ctx_send_op_wait(send, 0)
                })
                .await,
                -WEIDA_NNG_ESTATE
            );
            weida_nng_respondent_ctx_send_op_drop(send);
            assert_eq!(weida_nng_respondent_socket_dropped(h), 0);
            weida_nng_respondent_ctx_drop(own);
            weida_nng_respondent_socket_drop(h);
            weida_nng_context_drop(ctx);
        }
    }
}
