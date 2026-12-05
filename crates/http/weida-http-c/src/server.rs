//! The server: listeners, and exchanges taken one at a time (docs/c/http.md,
//! "The server"; R3a, R3b, R5, R11).

use std::ffi::{c_char, c_int};
use std::net::SocketAddr;
use std::sync::Arc;

use weida_c_core::tls::ServerTlsBuilder;
use weida_c_core::value::{Builder, value_or_default};
use weida_c_core::{
    AsOp, Lent, Reactor, Tried, borrow, cstr, fail_abi, guard, guard_void, into_handle, out_ptr,
    release, write_out,
};
use weida_http_rs::{Exchange, Server};

use crate::context::weida_http_context;
use crate::error::{Http, fail};
use crate::exchange::weida_http_exchange;
use crate::op::{Op, op_drop, op_fd};
use crate::options::weida_http_server_options;
use crate::output::weida_http_text;
use crate::tls::{server_config, weida_http_tls_server};

type Taken = weida_http_rs::Result<Exchange>;

/// An HTTP server (`Server`): bound to listeners, it hands out one exchange
/// per request. `Server::accept` takes `&self`; here it is a try handle
/// (R3a) with a take that stays in flight when a try gives up, so no exchange
/// is lost. Every call on it is thread-safe (R5). Releasing the handle drops
/// this reference: listeners and connections end with the last one, so close
/// first (`weida_http_server_close`) to let exchanges in flight finish.
pub struct weida_http_server {
    server: Arc<Server>,
    accept: Tried<Lent<Arc<Server>, Taken>, Http>,
    reactor: Reactor,
}

/// Creates a server on `ctx`'s reactor (`Server::new`), bound to nothing yet,
/// with a copy of `options` (NULL is `ServerOptions::default()`). Options that
/// cannot work are `-WEIDA_HTTP_ECONFIGURATION`, naming the option. Release
/// the result with `weida_http_server_drop`.
///
/// # Safety
///
/// `ctx` is NULL or a live context; `options` is NULL or live options; `out`
/// is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_server_new(
    ctx: *const weida_http_context,
    options: *const weida_http_server_options,
    out: *mut *mut weida_http_server,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let (ctx, options) = unsafe { (borrow(ctx)?, value_or_default(options)?) };
        let reactor = ctx.reactor.clone();
        let server = {
            let _entered = reactor.exec().enter();
            Arc::new(Server::new(reactor.exec(), options).map_err(fail)?)
        };
        let handle = weida_http_server {
            accept: Tried::new(Lent::new(Arc::clone(&server))),
            server,
            reactor,
        };
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, into_handle(handle)) };
        Ok(0)
    })
}

/// The readiness descriptor (R11): readable from a wake until a try returns
/// `-WEIDA_HTTP_EAGAIN`. It is raised once when first asked for, so an
/// exchange that arrived before the first try is not missed: that first try
/// may find nothing (`-WEIDA_HTTP_EAGAIN`), which R11 allows.
///
/// # Safety
///
/// `s` is NULL or a live server; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_server_fd(s: *const weida_http_server, out: *mut i64) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let s = unsafe { borrow(s) }?;
        let fd = s.accept.fd()?;
        // A take that has not started registers no waker, so a first try is
        // what starts it.
        s.accept.wake();
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, fd) };
        Ok(0)
    })
}

/// Takes the next exchange (`Server::accept`, try R3a) within `timeout_ms`
/// (R4) and writes it to `out`. `-WEIDA_HTTP_EAGAIN` when none came,
/// `-WEIDA_HTTP_ECONNECTION_CLOSED` once `weida_http_server_close` began,
/// `-WEIDA_HTTP_ECLOSED` once the handle was dropped. The exchange's
/// response is its responder's; an exchange dropped without an answer is
/// answered `500 Internal Server Error`. Release an exchange with
/// `weida_http_exchange_drop`.
///
/// # Safety
///
/// `s` is NULL or a live server; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_server_accept(
    s: *const weida_http_server,
    timeout_ms: i64,
    out: *mut *mut weida_http_exchange,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let s = unsafe { borrow(s) }?;
        let taken = s.accept.attempt(timeout_ms, |lent, cx| {
            lent.poll_take(cx, |server| {
                Box::pin(async move {
                    let exchange = server.accept().await;
                    (server, exchange)
                })
            })
        })?;
        let exchange = taken.map_err(fail)?;
        let handle = weida_http_exchange::new(exchange, s.reactor.clone());
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, into_handle(handle)) };
        Ok(0)
    })
}

/// The address text `ip:port` (or `[v6]:port`) a bind call takes.
fn socket_addr(addr: *const c_char) -> Result<SocketAddr, c_int> {
    // SAFETY: the callers pass their own contract's NUL-terminated string or
    // NULL.
    let text = unsafe { cstr(addr) }?;
    text.parse().map_err(|_| {
        fail_abi(
            weida_c_core::EINVAL,
            c"the address is not ip:port or [ipv6]:port",
        )
    })
}

/// What a bind op does: the three listeners `Server` has.
enum Bind {
    Tcp,
    Tls(ServerTlsBuilder),
    Quic(ServerTlsBuilder),
}

fn start_bind(s: &weida_http_server, addr: SocketAddr, kind: Bind) -> Arc<Op<SocketAddr>> {
    let server = Arc::clone(&s.server);
    Op::start(s.reactor.exec(), async move {
        let config = |terms: ServerTlsBuilder| server_config(&terms);
        match kind {
            Bind::Tcp => server.bind_tcp(addr).await,
            Bind::Tls(terms) => server.bind_tls(addr, config(terms)?).await,
            Bind::Quic(terms) => server.bind_quic(addr, config(terms)?).await,
        }
    })
}

/// Writes the address a bind op bound: `out_port` always, `out_address` (the
/// `ip:port` text, with port 0 resolved) when it is not NULL.
fn bound(
    op: &Op<SocketAddr>,
    timeout_ms: i64,
    out_port: *mut u16,
    out_address: *mut *mut weida_http_text,
) -> Result<c_int, c_int> {
    let out_port = out_ptr(out_port)?;
    let addr = op.wait(timeout_ms)?;
    // SAFETY: `out_port` passed `out_ptr`; `out_address` is NULL or writable
    // by the callers' contract.
    unsafe {
        write_out(out_port, addr.port());
        if !out_address.is_null() {
            write_out(
                out_address,
                into_handle(weida_http_text::new(&addr.to_string())),
            );
        }
    }
    Ok(0)
}

/// The pending listener of `weida_http_server_bind_tcp`.
pub struct weida_http_server_bind_tcp_op {
    op: Arc<Op<SocketAddr>>,
}

impl AsOp for weida_http_server_bind_tcp_op {
    type Output = SocketAddr;
    type Lib = Http;
    fn op(&self) -> &Op<SocketAddr> {
        &self.op
    }
}

/// Starts serving plain HTTP/1.1 on `addr` (`Server::bind_tcp`): `ip:port` or
/// `[v6]:port`, port 0 picks one. An address that is not that is
/// `-WEIDA_HTTP_EINVAL`. Never blocks; the bind runs as the op written to
/// `out`. Release the op with `weida_http_server_bind_tcp_op_drop`.
///
/// # Safety
///
/// `s` is NULL or a live server; `addr` is NULL or a NUL-terminated string;
/// `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_server_bind_tcp(
    s: *const weida_http_server,
    addr: *const c_char,
    out: *mut *mut weida_http_server_bind_tcp_op,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let s = unsafe { borrow(s) }?;
        let op = start_bind(&s, socket_addr(addr)?, Bind::Tcp);
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, into_handle(weida_http_server_bind_tcp_op { op })) };
        Ok(0)
    })
}

/// The readiness descriptor of a bind op: readable once it finished.
///
/// # Safety
///
/// `op` is NULL or a live bind op; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_server_bind_tcp_op_fd(
    op: *const weida_http_server_bind_tcp_op,
    out: *mut i64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_fd(op, out) }
}

/// Waits up to `timeout_ms` (R4) for the listener and writes the port it
/// bound to `out_port` and the address text to `out_address` (NULL allowed).
/// `-WEIDA_HTTP_EIO` when the address cannot be bound (the OS code is
/// `weida_http_last_error_os_code`), `-WEIDA_HTTP_ECONNECTION_CLOSED` after
/// `weida_http_server_close`. Release the text with `weida_http_text_drop`.
///
/// # Safety
///
/// `op` is NULL or a live bind op; `out_port` is NULL or writable;
/// `out_address` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_server_bind_tcp_op_wait(
    op: *const weida_http_server_bind_tcp_op,
    timeout_ms: i64,
    out_port: *mut u16,
    out_address: *mut *mut weida_http_text,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let h = unsafe { borrow(op) }?;
        bound(&h.op, timeout_ms, out_port, out_address)
    })
}

/// Releases a bind op, aborting an unfinished one. NULL does nothing.
///
/// # Safety
///
/// `op` is NULL or a live bind op, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_server_bind_tcp_op_drop(
    op: *mut weida_http_server_bind_tcp_op,
) {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_drop(op) }
}

/// The pending listener of `weida_http_server_bind_tls`.
pub struct weida_http_server_bind_tls_op {
    op: Arc<Op<SocketAddr>>,
}

impl AsOp for weida_http_server_bind_tls_op {
    type Output = SocketAddr;
    type Lib = Http;
    fn op(&self) -> &Op<SocketAddr> {
        &self.op
    }
}

/// Starts serving HTTPS on `addr` (`Server::bind_tls`): HTTP/1.1 and HTTP/2
/// by ALPN, with a copy of `tls` taken now and built by the op
/// (`-WEIDA_HTTP_ETLS` for terms with no identity or material rustls
/// refuses). `addr` as `weida_http_server_bind_tcp`. Release the op with
/// `weida_http_server_bind_tls_op_drop`.
///
/// # Safety
///
/// `s` is NULL or a live server; `addr` is NULL or a NUL-terminated string;
/// `tls` is NULL or live terms; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_server_bind_tls(
    s: *const weida_http_server,
    addr: *const c_char,
    tls: *const weida_http_tls_server,
    out: *mut *mut weida_http_server_bind_tls_op,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let (s, tls) = unsafe { (borrow(s)?, borrow(tls)?) };
        let op = start_bind(&s, socket_addr(addr)?, Bind::Tls(tls.get()));
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, into_handle(weida_http_server_bind_tls_op { op })) };
        Ok(0)
    })
}

/// The readiness descriptor of a bind op: readable once it finished.
///
/// # Safety
///
/// `op` is NULL or a live bind op; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_server_bind_tls_op_fd(
    op: *const weida_http_server_bind_tls_op,
    out: *mut i64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_fd(op, out) }
}

/// As `weida_http_server_bind_tcp_op_wait`.
///
/// # Safety
///
/// `op` is NULL or a live bind op; `out_port` is NULL or writable;
/// `out_address` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_server_bind_tls_op_wait(
    op: *const weida_http_server_bind_tls_op,
    timeout_ms: i64,
    out_port: *mut u16,
    out_address: *mut *mut weida_http_text,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let h = unsafe { borrow(op) }?;
        bound(&h.op, timeout_ms, out_port, out_address)
    })
}

/// Releases a bind op, aborting an unfinished one. NULL does nothing.
///
/// # Safety
///
/// `op` is NULL or a live bind op, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_server_bind_tls_op_drop(
    op: *mut weida_http_server_bind_tls_op,
) {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_drop(op) }
}

/// The pending listener of `weida_http_server_bind_quic`.
pub struct weida_http_server_bind_quic_op {
    op: Arc<Op<SocketAddr>>,
}

impl AsOp for weida_http_server_bind_quic_op {
    type Output = SocketAddr;
    type Lib = Http;
    fn op(&self) -> &Op<SocketAddr> {
        &self.op
    }
}

/// Starts serving HTTP/3 on UDP `addr` (`Server::bind_quic`), with a copy of
/// `tls` taken now and built by the op: the identity is served over QUIC
/// (TLS 1.3 only; `-WEIDA_HTTP_ETLS` for terms that cannot drive it). `addr` as
/// `weida_http_server_bind_tcp`. Release the op with
/// `weida_http_server_bind_quic_op_drop`.
///
/// # Safety
///
/// `s` is NULL or a live server; `addr` is NULL or a NUL-terminated string;
/// `tls` is NULL or live terms; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_server_bind_quic(
    s: *const weida_http_server,
    addr: *const c_char,
    tls: *const weida_http_tls_server,
    out: *mut *mut weida_http_server_bind_quic_op,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let (s, tls) = unsafe { (borrow(s)?, borrow(tls)?) };
        let op = start_bind(&s, socket_addr(addr)?, Bind::Quic(tls.get()));
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, into_handle(weida_http_server_bind_quic_op { op })) };
        Ok(0)
    })
}

/// The readiness descriptor of a bind op: readable once it finished.
///
/// # Safety
///
/// `op` is NULL or a live bind op; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_server_bind_quic_op_fd(
    op: *const weida_http_server_bind_quic_op,
    out: *mut i64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_fd(op, out) }
}

/// As `weida_http_server_bind_tcp_op_wait`, for the UDP port of the QUIC
/// endpoint.
///
/// # Safety
///
/// `op` is NULL or a live bind op; `out_port` is NULL or writable;
/// `out_address` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_server_bind_quic_op_wait(
    op: *const weida_http_server_bind_quic_op,
    timeout_ms: i64,
    out_port: *mut u16,
    out_address: *mut *mut weida_http_text,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let h = unsafe { borrow(op) }?;
        bound(&h.op, timeout_ms, out_port, out_address)
    })
}

/// Releases a bind op, aborting an unfinished one. NULL does nothing.
///
/// # Safety
///
/// `op` is NULL or a live bind op, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_server_bind_quic_op_drop(
    op: *mut weida_http_server_bind_quic_op,
) {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_drop(op) }
}

/// The pending close of `weida_http_server_close`.
pub struct weida_http_server_close_op {
    op: Arc<Op<()>>,
}

impl AsOp for weida_http_server_close_op {
    type Output = ();
    type Lib = Http;
    fn op(&self) -> &Op<()> {
        &self.op
    }
}

/// Starts closing the server (`Server::close`): it stops accepting, lets the
/// exchanges in flight finish within `close_timeout`, then drops the rest. A
/// `weida_http_server_accept` after it is `-WEIDA_HTTP_ECONNECTION_CLOSED`.
/// Release the op with `weida_http_server_close_op_drop`.
///
/// # Safety
///
/// `s` is NULL or a live server; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_server_close(
    s: *const weida_http_server,
    out: *mut *mut weida_http_server_close_op,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let s = unsafe { borrow(s) }?;
        let server = Arc::clone(&s.server);
        let op = Op::start(s.reactor.exec(), async move {
            server.close().await;
            Ok(())
        });
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, into_handle(weida_http_server_close_op { op })) };
        Ok(0)
    })
}

/// The readiness descriptor of a close op: readable once it finished.
///
/// # Safety
///
/// `op` is NULL or a live close op; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_server_close_op_fd(
    op: *const weida_http_server_close_op,
    out: *mut i64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_fd(op, out) }
}

/// Waits up to `timeout_ms` (R4) for the close. 0 once the server is
/// closed; a second wait is `-WEIDA_HTTP_ECLOSED`.
///
/// # Safety
///
/// `op` is NULL or a live close op.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_server_close_op_wait(
    op: *const weida_http_server_close_op,
    timeout_ms: i64,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let h = unsafe { borrow(op) }?;
        h.op.wait(timeout_ms)?;
        Ok(0)
    })
}

/// Releases a close op, aborting an unfinished one. NULL does nothing.
///
/// # Safety
///
/// `op` is NULL or a live close op, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_server_close_op_drop(op: *mut weida_http_server_close_op) {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_drop(op) }
}

/// Releases the server: a wait on it returns `-WEIDA_HTTP_ECLOSED`, and this
/// reference is dropped. The listeners end with the last reference (a bind op
/// or a close op in flight holds one). NULL does nothing.
///
/// # Safety
///
/// `s` is NULL or a live server, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_server_drop(s: *mut weida_http_server) {
    guard_void(|| {
        // SAFETY: forwarded from this function's contract.
        if let Some(s) = unsafe { release(s) } {
            drop(s.accept.close());
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::WEIDA_HTTP_ECONFIGURATION;
    use crate::machinery::{WEIDA_HTTP_EAGAIN, WEIDA_HTTP_EINVAL};
    use crate::options::{
        weida_http_server_options_drop, weida_http_server_options_new,
        weida_http_server_options_set_accept_queue,
    };

    fn context() -> *mut weida_http_context {
        let mut ctx = std::ptr::null_mut();
        // SAFETY: a writable out-parameter.
        assert_eq!(
            unsafe { crate::context::weida_http_context_owned(1, &mut ctx) },
            0
        );
        ctx
    }

    #[test]
    fn a_server_refuses_options_that_cannot_work_and_has_nothing_to_accept_yet() {
        let ctx = context();
        let mut options = std::ptr::null_mut();
        let mut server = std::ptr::null_mut();
        let mut exchange = std::ptr::null_mut();
        // SAFETY: live handles and writable out-parameters.
        unsafe {
            assert_eq!(weida_http_server_options_new(&mut options), 0);
            assert_eq!(weida_http_server_options_set_accept_queue(options, 0), 0);
            assert_eq!(
                weida_http_server_new(ctx, options, &mut server),
                -WEIDA_HTTP_ECONFIGURATION
            );
            assert!(server.is_null());
            weida_http_server_options_drop(options);

            assert_eq!(weida_http_server_new(ctx, std::ptr::null(), &mut server), 0);
            assert_eq!(
                weida_http_server_accept(server, 0, &mut exchange),
                -WEIDA_HTTP_EAGAIN
            );
            assert!(exchange.is_null());
            let mut fd = -1;
            assert_eq!(weida_http_server_fd(server, &mut fd), 0);
            assert!(fd >= 0);
            weida_http_server_drop(server);
            assert_eq!(
                weida_http_server_accept(std::ptr::null(), 0, &mut exchange),
                -WEIDA_HTTP_EINVAL
            );
            crate::context::weida_http_context_drop(ctx);
        }
    }

    #[test]
    fn an_address_that_is_not_a_socket_address_is_invalid_before_anything_starts() {
        let ctx = context();
        let mut server = std::ptr::null_mut();
        let mut op = std::ptr::null_mut();
        // SAFETY: live handles, C strings and writable out-parameters.
        unsafe {
            assert_eq!(weida_http_server_new(ctx, std::ptr::null(), &mut server), 0);
            for bad in [c"localhost:80", c"127.0.0.1", c"", c"[::1"] {
                assert_eq!(
                    weida_http_server_bind_tcp(server, bad.as_ptr(), &mut op),
                    -WEIDA_HTTP_EINVAL,
                    "{bad:?}"
                );
                assert!(op.is_null());
            }
            assert_eq!(
                weida_http_server_bind_tcp(server, std::ptr::null(), &mut op),
                -WEIDA_HTTP_EINVAL
            );
            weida_http_server_drop(server);
            crate::context::weida_http_context_drop(ctx);
        }
    }
}
