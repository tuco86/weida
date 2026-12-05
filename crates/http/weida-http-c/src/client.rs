//! The client: requests to any origin (docs/c/http.md, "The client"; R3b).

use std::ffi::{c_char, c_int};
use std::sync::Arc;

use bytes::Bytes;
use weida_c_core::value::value_or_default;
use weida_c_core::{
    AsOp, Reactor, borrow, bytes as bytes_arg, cstr, guard, guard_void, into_handle, out_ptr,
    release, write_out,
};
use weida_http_rs::{Client, Method, OpenRequest, Response};

use crate::context::weida_http_context;
use crate::error::{Http, fail};
use crate::fields::weida_http_fields;
use crate::op::{Op, op_drop, op_fd};
use crate::options::weida_http_client_options;
use crate::request::weida_http_open_request;
use crate::response::weida_http_response;

/// An HTTP client (`Client`): requests to any origin over pooled
/// connections. Every call on it is thread-safe (R5). It follows no
/// redirects and stores no cookies: a 3xx is returned to the caller. Releasing
/// the handle drops this reference to the pool; requests in flight keep
/// what they hold.
pub struct weida_http_client {
    client: Client,
    reactor: Reactor,
}

/// Creates a client on `ctx`'s reactor (`Client::new`) with a copy of
/// `options` (NULL is `ClientOptions::default()`). Options that cannot work
/// are `-WEIDA_HTTP_ECONFIGURATION`, naming the option. Release the result
/// with `weida_http_client_drop`.
///
/// # Safety
///
/// `ctx` is NULL or a live context; `options` is NULL or live options; `out`
/// is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_client_new(
    ctx: *const weida_http_context,
    options: *const weida_http_client_options,
    out: *mut *mut weida_http_client,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let (ctx, options) = unsafe { (borrow(ctx)?, value_or_default(options)?) };
        let reactor = ctx.reactor.clone();
        let client = {
            let _entered = reactor.exec().enter();
            Client::new(reactor.exec(), options).map_err(fail)?
        };
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, into_handle(weida_http_client { client, reactor })) };
        Ok(0)
    })
}

/// Releases a client. NULL does nothing.
///
/// # Safety
///
/// `c` is NULL or a live client, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_client_drop(c: *mut weida_http_client) {
    // SAFETY: forwarded from this function's contract.
    guard_void(|| drop(unsafe { release(c) }));
}

/// The pending request of `weida_http_client_request`.
pub struct weida_http_client_request_op {
    op: Arc<Op<Response>>,
    reactor: Reactor,
}

impl AsOp for weida_http_client_request_op {
    type Output = Response;
    type Lib = Http;
    fn op(&self) -> &Op<Response> {
        &self.op
    }
}

/// Starts a request with a complete body (`Client::request`): `method` is a
/// token (`GET`, `POST`, ... or any other), `url` an absolute `http` or
/// `https` URL, `fields` the request's fields (NULL is none) and `body` its
/// `len` bytes (NULL with length 0 is empty); all copied now. Never blocks;
/// the request runs as the op written to `out`, and a method that is not a
/// token (`-WEIDA_HTTP_EENCODE`), a URL (`-WEIDA_HTTP_EINVALID_URL`) or
/// fields (`-WEIDA_HTTP_ECONFIGURATION`) the library refuses fail the op,
/// not this call.
///
/// The body goes with a `content-length`: always when it is not empty, and
/// for `POST`, `PUT` and `PATCH` when it is. A request the server refused
/// unprocessed is sent once more on a fresh connection. Release the op with
/// `weida_http_client_request_op_drop`.
///
/// # Safety
///
/// `c` is NULL or a live client; `method` and `url` are NULL or
/// NUL-terminated strings; `fields` is NULL or a live list; `body` is NULL
/// or `len` readable bytes; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_client_request(
    c: *const weida_http_client,
    method: *const c_char,
    url: *const c_char,
    fields: *const weida_http_fields,
    body: *const u8,
    len: usize,
    out: *mut *mut weida_http_client_request_op,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let (c, method, url, fields, body) = unsafe {
            (
                borrow(c)?,
                cstr(method)?.to_owned(),
                cstr(url)?.to_owned(),
                weida_http_fields::or_none(fields)?,
                Bytes::copy_from_slice(bytes_arg(body, len)?),
            )
        };
        let client = c.client.clone();
        let reactor = c.reactor.clone();
        let op = Op::start(reactor.exec(), async move {
            let method = Method::from_bytes(method.as_bytes())?;
            client.request(method, &url, fields, body).await
        });
        // SAFETY: `out` passed `out_ptr`.
        unsafe {
            write_out(
                out,
                into_handle(weida_http_client_request_op { op, reactor }),
            )
        };
        Ok(0)
    })
}

/// The readiness descriptor of a request op: readable once it finished.
///
/// # Safety
///
/// `op` is NULL or a live request op; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_client_request_op_fd(
    op: *const weida_http_client_request_op,
    out: *mut i64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_fd(op, out) }
}

/// Waits up to `timeout_ms` (R4) for the response head and writes the
/// response to `out`. A request that failed is the op's failure: the
/// transport's (`-WEIDA_HTTP_EIO`, `-WEIDA_HTTP_ETIMEOUT` with the step in
/// `weida_http_last_error_condition`, `-WEIDA_HTTP_ETLS`), the peer's
/// (`-WEIDA_HTTP_EDECODE`, `-WEIDA_HTTP_EPROTOCOL`, `-WEIDA_HTTP_ERESET`),
/// and the library's own refusals. Release the response with
/// `weida_http_response_drop`.
///
/// # Safety
///
/// `op` is NULL or a live request op; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_client_request_op_wait(
    op: *const weida_http_client_request_op,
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

/// Releases a request op, aborting an unfinished request. NULL does nothing.
///
/// # Safety
///
/// `op` is NULL or a live request op, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_client_request_op_drop(op: *mut weida_http_client_request_op) {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_drop(op) }
}

/// The pending open of `weida_http_client_open`.
pub struct weida_http_client_open_op {
    op: Arc<Op<OpenRequest>>,
    reactor: Reactor,
}

impl AsOp for weida_http_client_open_op {
    type Output = OpenRequest;
    type Lib = Http;
    fn op(&self) -> &Op<OpenRequest> {
        &self.op
    }
}

/// Starts a request whose body the caller streams (`Client::open`): the
/// arguments are `weida_http_client_request`'s without a body. Without a
/// `content-length` field the body is chunked on HTTP/1.1. Never retried.
/// Release the op with `weida_http_client_open_op_drop`.
///
/// # Safety
///
/// `c` is NULL or a live client; `method` and `url` are NULL or
/// NUL-terminated strings; `fields` is NULL or a live list; `out` is NULL or
/// writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_client_open(
    c: *const weida_http_client,
    method: *const c_char,
    url: *const c_char,
    fields: *const weida_http_fields,
    out: *mut *mut weida_http_client_open_op,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let (c, method, url, fields) = unsafe {
            (
                borrow(c)?,
                cstr(method)?.to_owned(),
                cstr(url)?.to_owned(),
                weida_http_fields::or_none(fields)?,
            )
        };
        let client = c.client.clone();
        let reactor = c.reactor.clone();
        let op = Op::start(reactor.exec(), async move {
            let method = Method::from_bytes(method.as_bytes())?;
            client.open(method, &url, fields).await
        });
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, into_handle(weida_http_client_open_op { op, reactor })) };
        Ok(0)
    })
}

/// The readiness descriptor of an open op: readable once it finished.
///
/// # Safety
///
/// `op` is NULL or a live open op; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_client_open_op_fd(
    op: *const weida_http_client_open_op,
    out: *mut i64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_fd(op, out) }
}

/// Waits up to `timeout_ms` (R4) for the connection and writes the open
/// request to `out`. Release it with `weida_http_open_request_drop`.
///
/// # Safety
///
/// `op` is NULL or a live open op; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_client_open_op_wait(
    op: *const weida_http_client_open_op,
    timeout_ms: i64,
    out: *mut *mut weida_http_open_request,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let h = unsafe { borrow(op) }?;
        let request = h.op.wait(timeout_ms)?;
        let request = weida_http_open_request::new(request, h.reactor.clone());
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, into_handle(request)) };
        Ok(0)
    })
}

/// Releases an open op, aborting an unfinished open. NULL does nothing.
///
/// # Safety
///
/// `op` is NULL or a live open op, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_client_open_op_drop(op: *mut weida_http_client_open_op) {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_drop(op) }
}
