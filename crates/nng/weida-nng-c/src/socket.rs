//! What the eleven socket types and the raw socket share at the ABI: making
//! one on a context, the endpoints, the pipe-event queue, the options it
//! runs under, the take of a receive, and the start of a send
//! (docs/c/nng.md, "Sockets"; R3, R5).
//!
//! The Rust crate generates `dial`, `listen`, `notify`, `pipe_count`,
//! `pipe_infos`, `protocol`, `options` and `close` for every socket type
//! with a macro, and cbindgen does not see macro output, so each socket
//! type's exports are written out in its own module and delegate to the
//! functions here. A private module: the exports are the ABI.

use std::ffi::{c_char, c_int};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use weida_c_core::value::value_or_default;
use weida_c_core::{
    AsOp, Lent, Reactor, Tried, borrow, bytes, cstr, guard, guard_or, into_handle, op_wait,
    out_ptr, write_out,
};
use weida_nng_rs::{
    Admission, Broadcast, Context, Dialer, EndpointOptions, Error, Listener, PipeCallback,
    PipeInfo, SocketOptions,
};
use weida_sp::EndpointType;

use crate::context::weida_nng_context;
use crate::endpoint::{weida_nng_dialer, weida_nng_listener};
use crate::error::{Nng, fail};
use crate::op::Op;
use crate::options::{weida_nng_endpoint_options, weida_nng_socket_options};
use crate::pipe::{weida_nng_pipe_infos, weida_nng_pipe_queue};
use crate::values::protocol_to;

pub(crate) type BoxFuture<T> = Pin<Box<dyn Future<Output = T> + Send>>;

/// The endpoint surface every socket type of the Rust crate has: a clone
/// shares the socket, as `nng_socket` is a value an application copies.
pub(crate) trait Cooked: Clone + Send + Sync + 'static {
    fn dial(&self, url: String, options: EndpointOptions) -> BoxFuture<Result<Dialer, Error>>;
    fn listen(&self, url: String, options: EndpointOptions) -> BoxFuture<Result<Listener, Error>>;
    fn dial_nonblocking(&self, url: &str) -> Result<Dialer, Error>;
    fn notify(&self, callback: PipeCallback);
    fn pipe_count(&self) -> usize;
    fn pipe_infos(&self) -> Vec<PipeInfo>;
    fn protocol(&self) -> EndpointType;
    fn options(&self) -> SocketOptions;
    fn close(&self);
}

macro_rules! cooked {
    ($($socket:ty),+ $(,)?) => {$(
        impl Cooked for $socket {
            fn dial(
                &self,
                url: String,
                options: EndpointOptions,
            ) -> BoxFuture<Result<Dialer, Error>> {
                let socket = self.clone();
                Box::pin(async move { socket.dial_with(&url, options).await })
            }

            fn listen(
                &self,
                url: String,
                options: EndpointOptions,
            ) -> BoxFuture<Result<Listener, Error>> {
                let socket = self.clone();
                Box::pin(async move { socket.listen_with(&url, options).await })
            }

            fn dial_nonblocking(&self, url: &str) -> Result<Dialer, Error> {
                <$socket>::dial_nonblocking(self, url)
            }

            fn notify(&self, callback: PipeCallback) {
                <$socket>::notify(self, callback);
            }

            fn pipe_count(&self) -> usize {
                <$socket>::pipe_count(self)
            }

            fn pipe_infos(&self) -> Vec<PipeInfo> {
                <$socket>::pipe_infos(self)
            }

            fn protocol(&self) -> EndpointType {
                <$socket>::protocol(self)
            }

            fn options(&self) -> SocketOptions {
                <$socket>::options(self).clone()
            }

            fn close(&self) {
                <$socket>::close(self);
            }
        }
    )+};
}

cooked!(
    weida_nng_rs::BusSocket,
    weida_nng_rs::Pair0Socket,
    weida_nng_rs::Pair1Socket,
    weida_nng_rs::PubSocket,
    weida_nng_rs::PullSocket,
    weida_nng_rs::PushSocket,
    weida_nng_rs::RawSocket,
    weida_nng_rs::RepSocket,
    weida_nng_rs::ReqSocket,
    weida_nng_rs::RespondentSocket,
    weida_nng_rs::SubSocket,
    weida_nng_rs::SurveyorSocket,
);

/// A handle that spawns work on its context's reactor and keeps the Rust
/// value it works on: a socket or a context of one.
pub(crate) trait Handle {
    type Inner: Clone + Send + Sync + 'static;
    fn inner(&self) -> &Self::Inner;
    fn reactor(&self) -> &Reactor;
}

/// An op handle that can be made from the op and the reactor it runs on.
pub(crate) trait OpHandle<T> {
    fn started(op: Arc<Op<T>>, reactor: Reactor) -> Self;
}

/// The take of a receive: a try whose in-flight future owns a clone of the
/// Rust value and gives it back with the result (docs/c/implementing.md,
/// "Taking from a `&mut self` receive"; here `&self` receives that are
/// futures stay in flight across tries the same way).
pub(crate) type Receiver<S, T> = Tried<Lent<S, Result<T, Error>>, Nng>;

pub(crate) fn receiver<S, T>(inner: S) -> Receiver<S, T> {
    Tried::new(Lent::new(inner))
}

/// Takes the next item, waiting up to `timeout_ms` (R4). The failure of the
/// take itself (`NNG_ETIMEDOUT` under `recv_timeout`, `NNG_ESTATE`,
/// `NNG_ECLOSED`) is recorded and returned as its code.
pub(crate) fn take<S: Send + 'static, T: Send + 'static>(
    receiver: &Receiver<S, T>,
    timeout_ms: i64,
    start: impl Fn(S) -> BoxFuture<(S, Result<T, Error>)>,
) -> Result<T, c_int> {
    receiver
        .attempt(timeout_ms, |lent, cx| lent.poll_take(cx, &start))?
        .map_err(fail)
}

/// `_recv_fd`: the readiness descriptor of a receive, raised once when first
/// asked for, so an item that arrived before the first try is not missed:
/// a take that has not started registers no waker, so a first try is what
/// starts it, and that first try may find nothing, which R11 allows.
///
/// # Safety
///
/// `out` is NULL or writable.
pub(crate) unsafe fn receiver_fd<S, T>(
    receiver: &Receiver<S, T>,
    out: *mut i64,
) -> Result<c_int, c_int> {
    let out = out_ptr(out)?;
    let fd = receiver.fd()?;
    receiver.wake();
    // SAFETY: `out` passed `out_ptr`.
    unsafe { write_out(out, fd) };
    Ok(0)
}

/// `_new`: opens a socket on the context, with the options (NULL is the
/// defaults), in the reactor's runtime context.
///
/// # Safety
///
/// `ctx` is NULL or a live context; `options` is NULL or live options; `out`
/// is NULL or writable.
pub(crate) unsafe fn open<S, H>(
    ctx: *const weida_nng_context,
    options: *const weida_nng_socket_options,
    out: *mut *mut H,
    open: impl FnOnce(&Context, SocketOptions) -> Result<S, Error>,
    wrap: impl FnOnce(Reactor, S) -> H,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let (ctx, options) = unsafe { (borrow(ctx)?, value_or_default(options)?) };
        let socket = {
            let _entered = ctx.reactor.exec().enter();
            open(&ctx.context, options).map_err(fail)?
        };
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, into_handle(wrap(ctx.reactor.clone(), socket))) };
        Ok(0)
    })
}

/// `_dial`, `_dial_with`: starts the dial as an op. NULL options are the
/// defaults.
///
/// # Safety
///
/// `h` is NULL or a live handle; `url` is NULL or a NUL-terminated string;
/// `options` is NULL or live; `out` is NULL or writable.
pub(crate) unsafe fn dial<H: Handle, O: OpHandle<Dialer>>(
    h: *const H,
    url: *const c_char,
    options: *const weida_nng_endpoint_options,
    out: *mut *mut O,
) -> c_int
where
    H::Inner: Cooked,
{
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let (h, url, options) = unsafe {
            (
                borrow(h)?,
                cstr(url)?.to_owned(),
                value_or_default(options)?,
            )
        };
        let reactor = h.reactor().clone();
        let op = Op::start(reactor.exec(), h.inner().dial(url, options));
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, into_handle(O::started(op, reactor))) };
        Ok(0)
    })
}

/// `_listen`, `_listen_with`: starts the listen as an op. NULL options are
/// the defaults.
///
/// # Safety
///
/// As for `dial`.
pub(crate) unsafe fn listen<H: Handle, O: OpHandle<Listener>>(
    h: *const H,
    url: *const c_char,
    options: *const weida_nng_endpoint_options,
    out: *mut *mut O,
) -> c_int
where
    H::Inner: Cooked,
{
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let (h, url, options) = unsafe {
            (
                borrow(h)?,
                cstr(url)?.to_owned(),
                value_or_default(options)?,
            )
        };
        let reactor = h.reactor().clone();
        let op = Op::start(reactor.exec(), h.inner().listen(url, options));
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, into_handle(O::started(op, reactor))) };
        Ok(0)
    })
}

/// `_dial_nonblocking`.
///
/// # Safety
///
/// `h` is NULL or a live handle; `url` is NULL or a NUL-terminated string;
/// `out` is NULL or writable.
pub(crate) unsafe fn dial_nonblocking<H: Handle>(
    h: *const H,
    url: *const c_char,
    out: *mut *mut weida_nng_dialer,
) -> c_int
where
    H::Inner: Cooked,
{
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let (h, url) = unsafe { (borrow(h)?, cstr(url)?) };
        let _entered = h.reactor().exec().enter();
        let dialer = h.inner().dial_nonblocking(url).map_err(fail)?;
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, into_handle(weida_nng_dialer::new(dialer))) };
        Ok(0)
    })
}

/// `_dialer_op_wait`.
///
/// # Safety
///
/// `op` is NULL or a live op; `out` is NULL or writable.
pub(crate) unsafe fn dialer_wait<O: AsOp<Output = Dialer>>(
    op: *const O,
    timeout_ms: i64,
    out: *mut *mut weida_nng_dialer,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let dialer = unsafe { op_wait(op, timeout_ms) }?;
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, into_handle(weida_nng_dialer::new(dialer))) };
        Ok(0)
    })
}

/// `_listen_op_wait`.
///
/// # Safety
///
/// `op` is NULL or a live op; `out` is NULL or writable.
pub(crate) unsafe fn listener_wait<O: AsOp<Output = Listener>>(
    op: *const O,
    timeout_ms: i64,
    out: *mut *mut weida_nng_listener,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let listener = unsafe { op_wait(op, timeout_ms) }?;
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, into_handle(weida_nng_listener::new(listener))) };
        Ok(0)
    })
}

/// The `_wait` of an op with no result.
///
/// # Safety
///
/// `op` is NULL or a live op.
pub(crate) unsafe fn unit_wait<O: AsOp<Output = ()>>(op: *const O, timeout_ms: i64) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        unsafe { op_wait(op, timeout_ms) }?;
        Ok(0)
    })
}

/// `_send`: copies the body and starts the send as an op.
///
/// # Safety
///
/// `h` is NULL or a live handle; `data` is NULL or `len` readable bytes;
/// `out` is NULL or writable.
pub(crate) unsafe fn send_start<H: Handle, O: OpHandle<()>>(
    h: *const H,
    data: *const u8,
    len: usize,
    out: *mut *mut O,
    send: impl FnOnce(H::Inner, Vec<u8>) -> BoxFuture<Result<(), Error>>,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let (h, body) = unsafe { (borrow(h)?, bytes(data, len)?.to_vec()) };
        let reactor = h.reactor().clone();
        let op = Op::start(reactor.exec(), send(h.inner().clone(), body));
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, into_handle(O::started(op, reactor))) };
        Ok(0)
    })
}

/// `_notify`: installs the queue's callback, or an accepting one for NULL.
///
/// # Safety
///
/// `h` is NULL or a live handle; `queue` is NULL or a live queue.
pub(crate) unsafe fn notify<H: Handle>(h: *const H, queue: *const weida_nng_pipe_queue) -> c_int
where
    H::Inner: Cooked,
{
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let h = unsafe { borrow(h) }?;
        let callback: PipeCallback = if queue.is_null() {
            Arc::new(|_, _| Admission::Accept)
        } else {
            // SAFETY: forwarded from this function's contract.
            unsafe { borrow(queue) }?.callback()
        };
        h.inner().notify(callback);
        Ok(0)
    })
}

/// `_pipe_count`.
///
/// # Safety
///
/// `h` is NULL or a live handle.
pub(crate) unsafe fn pipe_count<H: Handle>(h: *const H) -> usize
where
    H::Inner: Cooked,
{
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || {
        unsafe { borrow(h) }.map_or(0, |h| h.inner().pipe_count())
    })
}

/// `_pipe_infos`.
///
/// # Safety
///
/// `h` is NULL or a live handle; `out` is NULL or writable.
pub(crate) unsafe fn pipe_infos<H: Handle>(
    h: *const H,
    out: *mut *mut weida_nng_pipe_infos,
) -> c_int
where
    H::Inner: Cooked,
{
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let infos = unsafe { borrow(h) }?.inner().pipe_infos();
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, into_handle(weida_nng_pipe_infos::new(&infos))) };
        Ok(0)
    })
}

/// `_protocol`: the `WEIDA_NNG_PROTOCOL_*` constant, -1 for NULL.
///
/// # Safety
///
/// `h` is NULL or a live handle.
pub(crate) unsafe fn protocol<H: Handle>(h: *const H) -> c_int
where
    H::Inner: Cooked,
{
    // SAFETY: forwarded from this function's contract.
    guard_or(-1, || {
        unsafe { borrow(h) }.map_or(-1, |h| protocol_to(h.inner().protocol()))
    })
}

/// `_options`: a copy of the options the socket runs under.
///
/// # Safety
///
/// `h` is NULL or a live handle; `out` is NULL or writable.
pub(crate) unsafe fn options<H: Handle>(
    h: *const H,
    out: *mut *mut weida_nng_socket_options,
) -> c_int
where
    H::Inner: Cooked,
{
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let options = unsafe { borrow(h) }?.inner().options();
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, weida_nng_socket_options::handle(options)) };
        Ok(0)
    })
}

/// `_close`.
///
/// # Safety
///
/// `h` is NULL or a live handle.
pub(crate) unsafe fn close<H: Handle>(h: *const H) -> c_int
where
    H::Inner: Cooked,
{
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        unsafe { borrow(h) }?.inner().close();
        Ok(0)
    })
}

/// Writes what a broadcast did to two out-parameters checked beforehand.
///
/// # Safety
///
/// Both passed `out_ptr`.
pub(crate) unsafe fn write_broadcast(queued: *mut usize, dropped: *mut usize, b: Broadcast) {
    // SAFETY: by the caller's contract both are non-NULL and writable.
    unsafe {
        write_out(queued, b.queued);
        write_out(dropped, b.dropped);
    }
}
