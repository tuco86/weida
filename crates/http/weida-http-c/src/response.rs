//! `Response`: a response head and its streamed body (docs/c/http.md,
//! "Responses").

use std::ffi::c_int;
use std::sync::{Arc, Mutex};

use weida_c_core::{
    Reactor, borrow, closed, guard, guard_or, guard_void, into_handle, out_ptr, release, share,
    write_out,
};
use weida_http_rs::{BodyReader, Response};

use crate::body::weida_http_body_reader;
use crate::fields::weida_http_field_list;
use crate::values::version_wire;

/// What a request yields: the status, the version the exchange used, the
/// fields, and the body, which is taken once as a `weida_http_body_reader`
/// (`Response { head, version, body }`). Read only. Releasing a response whose
/// body was not taken drops the body, which tells the connection the caller
/// is not reading it.
pub struct weida_http_response {
    status: u16,
    version: c_int,
    fields: Arc<weida_http_field_list>,
    body: Mutex<Option<BodyReader>>,
    reactor: Reactor,
}

impl weida_http_response {
    pub(crate) fn new(response: Response, reactor: Reactor) -> weida_http_response {
        weida_http_response {
            status: response.head.status.as_u16(),
            version: version_wire(response.version),
            fields: weida_http_field_list::shared(response.head.fields),
            body: Mutex::new(Some(response.body)),
            reactor,
        }
    }
}

/// The status code, 100 to 999; -1 for NULL.
///
/// # Safety
///
/// `r` is NULL or a live response.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_response_status(r: *const weida_http_response) -> c_int {
    // SAFETY: forwarded from this function's contract.
    guard_or(-1, || {
        unsafe { borrow(r) }.map_or(-1, |r| c_int::from(r.status))
    })
}

/// The version the exchange used, a `WEIDA_HTTP_VERSION_*` constant; -1 for
/// NULL.
///
/// # Safety
///
/// `r` is NULL or a live response.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_response_version(r: *const weida_http_response) -> c_int {
    // SAFETY: forwarded from this function's contract.
    guard_or(-1, || unsafe { borrow(r) }.map_or(-1, |r| r.version))
}

/// The response's fields as a read-only list shared with the response.
/// Release it with `weida_http_field_list_drop`.
///
/// # Safety
///
/// `r` is NULL or a live response; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_response_fields(
    r: *const weida_http_response,
    out: *mut *mut weida_http_field_list,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let r = unsafe { borrow(r) }?;
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, share(Arc::clone(&r.fields))) };
        Ok(0)
    })
}

/// Takes the body, once: a `weida_http_body_reader` that streams it. A second
/// call is `-WEIDA_HTTP_ECLOSED`. Release the reader with
/// `weida_http_body_reader_drop`.
///
/// # Safety
///
/// `r` is NULL or a live response; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_response_take_body(
    r: *const weida_http_response,
    out: *mut *mut weida_http_body_reader,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let r = unsafe { borrow(r) }?;
        let body = r
            .body
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take()
            .ok_or_else(closed)?;
        let reader = weida_http_body_reader::new(body, r.reactor.clone());
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, into_handle(reader)) };
        Ok(0)
    })
}

/// Releases a response. NULL does nothing.
///
/// # Safety
///
/// `r` is NULL or a live response, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_response_drop(r: *mut weida_http_response) {
    // SAFETY: forwarded from this function's contract.
    guard_void(|| drop(unsafe { release(r) }));
}
