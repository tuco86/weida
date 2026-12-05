//! `OpenRequest`: a request whose body the caller streams (docs/c/http.md,
//! "Streaming a request"; R3b).

use std::ffi::c_int;
use std::sync::Arc;

use bytes::Bytes;
use tokio::sync::Mutex;
use weida_c_core::{
    AsOp, Reactor, borrow, bytes as bytes_arg, guard, guard_void, into_handle, out_ptr, release,
    write_out,
};
use weida_http_rs::{Error, OpenRequest, Response};

use crate::error::Http;
use crate::fields::weida_http_fields;
use crate::op::{Op, op_drop, op_fd};
use crate::response::weida_http_response;

type Shared = Arc<Mutex<Option<OpenRequest>>>;

/// A request whose body is still being written (`OpenRequest`), made by
/// `weida_http_client_open`. Its operations are ops started in order and run
/// in order. Releasing it unfinished abandons the request, as dropping a Rust
/// `OpenRequest` does; ops already started keep what they hold and run to
/// their end.
pub struct weida_http_open_request {
    state: Shared,
    reactor: Reactor,
}

impl weida_http_open_request {
    pub(crate) fn new(request: OpenRequest, reactor: Reactor) -> weida_http_open_request {
        weida_http_open_request {
            state: Arc::new(Mutex::new(Some(request))),
            reactor,
        }
    }
}

/// The pending write of `weida_http_open_request_write`.
pub struct weida_http_open_request_write_op {
    op: Arc<Op<()>>,
}

impl AsOp for weida_http_open_request_write_op {
    type Output = ();
    type Lib = Http;
    fn op(&self) -> &Op<()> {
        &self.op
    }
}

/// Starts sending `data` as the next part of the request body
/// (`OpenRequest::write`; copied now). Fails with `-WEIDA_HTTP_EPROTOCOL`
/// past a declared `content-length`, with the transport's errors, and with
/// `-WEIDA_HTTP_ECONNECTION_CLOSED` once the request was finished; after an
/// error the request is unusable. Release the op with
/// `weida_http_open_request_write_op_drop`.
///
/// # Safety
///
/// `o` is NULL or a live open request; `data` is NULL or `len` readable
/// bytes; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_open_request_write(
    o: *const weida_http_open_request,
    data: *const u8,
    len: usize,
    out: *mut *mut weida_http_open_request_write_op,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let (o, data) = unsafe { (borrow(o)?, bytes_arg(data, len)?) };
        let data = Bytes::copy_from_slice(data);
        let state = Arc::clone(&o.state);
        let op = Op::start(o.reactor.exec(), async move {
            match state.lock().await.as_mut() {
                Some(request) => request.write(data).await,
                None => Err(Error::Closed),
            }
        });
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, into_handle(weida_http_open_request_write_op { op })) };
        Ok(0)
    })
}

/// The readiness descriptor of a write op: readable once it finished.
///
/// # Safety
///
/// `op` is NULL or a live write op; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_open_request_write_op_fd(
    op: *const weida_http_open_request_write_op,
    out: *mut i64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_fd(op, out) }
}

/// Waits up to `timeout_ms` (R4) for the write. 0 once the part was handed
/// to the connection; a second wait is `-WEIDA_HTTP_ECLOSED`.
///
/// # Safety
///
/// `op` is NULL or a live write op.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_open_request_write_op_wait(
    op: *const weida_http_open_request_write_op,
    timeout_ms: i64,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let h = unsafe { borrow(op) }?;
        h.op.wait(timeout_ms)?;
        Ok(0)
    })
}

/// Releases a write op, aborting an unfinished one. NULL does nothing.
///
/// # Safety
///
/// `op` is NULL or a live write op, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_open_request_write_op_drop(
    op: *mut weida_http_open_request_write_op,
) {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_drop(op) }
}

/// The pending end of a request: `weida_http_open_request_finish` and
/// `weida_http_open_request_finish_with_trailers`.
pub struct weida_http_open_request_finish_op {
    op: Arc<Op<Response>>,
    reactor: Reactor,
}

impl AsOp for weida_http_open_request_finish_op {
    type Output = Response;
    type Lib = Http;
    fn op(&self) -> &Op<Response> {
        &self.op
    }
}

/// Starts ending the request body and waiting for the response head
/// (`OpenRequest::finish`). The request is spent: a later write or finish
/// fails with `-WEIDA_HTTP_ECONNECTION_CLOSED`. `-WEIDA_HTTP_EPROTOCOL` short of
/// a declared `content-length`; the transport's, the decoder's and the
/// protocol's errors otherwise. Release the op with
/// `weida_http_open_request_finish_op_drop`.
///
/// # Safety
///
/// `o` is NULL or a live open request; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_open_request_finish(
    o: *const weida_http_open_request,
    out: *mut *mut weida_http_open_request_finish_op,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { start_finish(o, std::ptr::null(), out) }
}

/// As `weida_http_open_request_finish`, ending the body with trailer fields
/// (`OpenRequest::finish_with_trailers`; copied now). On HTTP/1.1 only a
/// body without a declared length (chunked) can carry trailers
/// (`-WEIDA_HTTP_EUNSUPPORTED`).
///
/// # Safety
///
/// `o` is NULL or a live open request; `trailers` is NULL or a live list;
/// `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_open_request_finish_with_trailers(
    o: *const weida_http_open_request,
    trailers: *const weida_http_fields,
    out: *mut *mut weida_http_open_request_finish_op,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { start_finish(o, trailers, out) }
}

/// # Safety
///
/// As the two exports: `trailers` NULL is `finish`.
unsafe fn start_finish(
    o: *const weida_http_open_request,
    trailers: *const weida_http_fields,
    out: *mut *mut weida_http_open_request_finish_op,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let o = unsafe { borrow(o) }?;
        let trailers = if trailers.is_null() {
            None
        } else {
            // SAFETY: forwarded from this function's contract.
            Some(unsafe { weida_http_fields::or_none(trailers) }?)
        };
        let state = Arc::clone(&o.state);
        let reactor = o.reactor.clone();
        let op = Op::start(reactor.exec(), async move {
            let request = state.lock().await.take().ok_or(Error::Closed)?;
            match trailers {
                Some(trailers) => request.finish_with_trailers(trailers).await,
                None => request.finish().await,
            }
        });
        // SAFETY: `out` passed `out_ptr`.
        unsafe {
            write_out(
                out,
                into_handle(weida_http_open_request_finish_op { op, reactor }),
            )
        };
        Ok(0)
    })
}

/// The readiness descriptor of a finish op: readable once it finished.
///
/// # Safety
///
/// `op` is NULL or a live finish op; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_open_request_finish_op_fd(
    op: *const weida_http_open_request_finish_op,
    out: *mut i64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_fd(op, out) }
}

/// Waits up to `timeout_ms` (R4) for the response head and writes the
/// response to `out`. Release it with `weida_http_response_drop`.
///
/// # Safety
///
/// `op` is NULL or a live finish op; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_open_request_finish_op_wait(
    op: *const weida_http_open_request_finish_op,
    timeout_ms: i64,
    out: *mut *mut weida_http_response,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let h = unsafe { borrow(op) }?;
        let response = h.op.wait(timeout_ms)?;
        let response = weida_http_response::new(response, h.reactor.clone());
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, into_handle(response)) };
        Ok(0)
    })
}

/// Releases a finish op, aborting an unfinished one. NULL does nothing.
///
/// # Safety
///
/// `op` is NULL or a live finish op, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_open_request_finish_op_drop(
    op: *mut weida_http_open_request_finish_op,
) {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_drop(op) }
}

/// Releases the open request. One that was not finished is abandoned; ops
/// already started keep what they hold and run to their end. NULL does
/// nothing.
///
/// # Safety
///
/// `o` is NULL or a live open request, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_open_request_drop(o: *mut weida_http_open_request) {
    // SAFETY: forwarded from this function's contract.
    guard_void(|| drop(unsafe { release(o) }));
}
