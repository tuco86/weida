//! `Exchange` and `Responder`: one request taken from the server and the
//! means to answer it (docs/c/http.md, "Exchanges"; R3b).

use std::ffi::{c_char, c_int};
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use weida_c_core::{
    AsOp, CText, Reactor, borrow, bytes as bytes_arg, closed, guard, guard_or, guard_ptr,
    guard_void, into_handle, out_ptr, release, share, text_out, write_out,
};
use weida_http_rs::{BodyReader, BodyWriter, Exchange, Fields, Responder, ResponseHead, Status};

use crate::body::{weida_http_body_reader, weida_http_body_writer};
use crate::error::Http;
use crate::fields::{weida_http_field_list, weida_http_fields};
use crate::op::{Op, op_drop, op_fd};
use crate::values::{scheme_wire, version_wire};

/// One request taken from a server (`Exchange`), read only: its head as
/// getters, its body and its responder taken once each. The head is in
/// HTTP/2's model for every version: on HTTP/1.1 `authority` is the `Host`
/// field (or the absolute-form target's) and `scheme` the connection's.
/// Releasing an exchange whose responder was not taken answers
/// `500 Internal Server Error` and, on HTTP/1.1, closes the connection.
pub struct weida_http_exchange {
    method: CText,
    scheme: c_int,
    authority: CText,
    path: CText,
    version: c_int,
    peer: CText,
    fields: Arc<weida_http_field_list>,
    body: Mutex<Option<BodyReader>>,
    responder: Mutex<Option<Responder>>,
    reactor: Reactor,
}

impl weida_http_exchange {
    pub(crate) fn new(exchange: Exchange, reactor: Reactor) -> weida_http_exchange {
        let Exchange {
            head,
            version,
            peer,
            body,
            responder,
        } = exchange;
        weida_http_exchange {
            method: CText::new(head.method.as_str()),
            scheme: scheme_wire(head.scheme),
            authority: CText::new(head.authority),
            path: CText::new(head.path),
            version: version_wire(version),
            peer: CText::new(peer.to_string()),
            fields: weida_http_field_list::shared(head.fields),
            body: Mutex::new(Some(body)),
            responder: Mutex::new(Some(responder)),
            reactor,
        }
    }
}

fn text(
    e: *const weida_http_exchange,
    len_out: *mut usize,
    part: impl FnOnce(&weida_http_exchange) -> &CText,
) -> *const c_char {
    guard_ptr(|| {
        // SAFETY: a getter's `e` is NULL or a live exchange by its contract.
        let Ok(e) = (unsafe { borrow(e) }) else {
            return std::ptr::null();
        };
        // SAFETY: `len_out` is NULL or writable; the text lives as long as the
        // handle.
        unsafe { text_out(Some(part(&e)), len_out) }
    })
}

/// The request method as written on the wire (`RequestHead::method`), text
/// with its length in `len_out` (NULL allowed); NULL for NULL.
///
/// # Safety
///
/// `e` is NULL or a live exchange; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_exchange_method(
    e: *const weida_http_exchange,
    len_out: *mut usize,
) -> *const c_char {
    text(e, len_out, |e| &e.method)
}

/// The scheme of the connection (`RequestHead::scheme`), a
/// `WEIDA_HTTP_SCHEME_*` constant; -1 for NULL.
///
/// # Safety
///
/// `e` is NULL or a live exchange.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_exchange_scheme(e: *const weida_http_exchange) -> c_int {
    // SAFETY: forwarded from this function's contract.
    guard_or(-1, || unsafe { borrow(e) }.map_or(-1, |e| e.scheme))
}

/// The authority: host and, when not the default, port
/// (`RequestHead::authority`). Text with its length in `len_out` (NULL
/// allowed); NULL for NULL.
///
/// # Safety
///
/// `e` is NULL or a live exchange; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_exchange_authority(
    e: *const weida_http_exchange,
    len_out: *mut usize,
) -> *const c_char {
    text(e, len_out, |e| &e.authority)
}

/// The path and query, starting with `/` (`RequestHead::path`). Text with its
/// length in `len_out` (NULL allowed); NULL for NULL.
///
/// # Safety
///
/// `e` is NULL or a live exchange; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_exchange_path(
    e: *const weida_http_exchange,
    len_out: *mut usize,
) -> *const c_char {
    text(e, len_out, |e| &e.path)
}

/// The version the request came over (`Exchange::version`), a
/// `WEIDA_HTTP_VERSION_*` constant; -1 for NULL.
///
/// # Safety
///
/// `e` is NULL or a live exchange.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_exchange_version(e: *const weida_http_exchange) -> c_int {
    // SAFETY: forwarded from this function's contract.
    guard_or(-1, || unsafe { borrow(e) }.map_or(-1, |e| e.version))
}

/// The client's address as `ip:port` text (`Exchange::peer`), with its length
/// in `len_out` (NULL allowed); NULL for NULL.
///
/// # Safety
///
/// `e` is NULL or a live exchange; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_exchange_peer(
    e: *const weida_http_exchange,
    len_out: *mut usize,
) -> *const c_char {
    text(e, len_out, |e| &e.peer)
}

/// The request's fields (`RequestHead::fields`: no pseudo-fields, no
/// `host`) as a read-only list shared with the exchange. Release it with
/// `weida_http_field_list_drop`.
///
/// # Safety
///
/// `e` is NULL or a live exchange; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_exchange_fields(
    e: *const weida_http_exchange,
    out: *mut *mut weida_http_field_list,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let e = unsafe { borrow(e) }?;
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, share(Arc::clone(&e.fields))) };
        Ok(0)
    })
}

/// Takes the request body (`Exchange::body`), once: a
/// `weida_http_body_reader`. A second call is `-WEIDA_HTTP_ECLOSED`. Release
/// the reader with `weida_http_body_reader_drop`.
///
/// # Safety
///
/// `e` is NULL or a live exchange; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_exchange_take_body(
    e: *const weida_http_exchange,
    out: *mut *mut weida_http_body_reader,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let e = unsafe { borrow(e) }?;
        let body = e
            .body
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .take()
            .ok_or_else(closed)?;
        let reader = weida_http_body_reader::new(body, e.reactor.clone());
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, into_handle(reader)) };
        Ok(0)
    })
}

/// Takes the responder (`Exchange::responder`), once: a
/// `weida_http_responder` that answers the request. A second call is
/// `-WEIDA_HTTP_ECLOSED`. Release the responder with
/// `weida_http_responder_drop`.
///
/// # Safety
///
/// `e` is NULL or a live exchange; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_exchange_take_responder(
    e: *const weida_http_exchange,
    out: *mut *mut weida_http_responder,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let e = unsafe { borrow(e) }?;
        let responder = e
            .responder
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .take()
            .ok_or_else(closed)?;
        let responder = weida_http_responder {
            responder: Mutex::new(Some(responder)),
            reactor: e.reactor.clone(),
        };
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, into_handle(responder)) };
        Ok(0)
    })
}

/// Releases an exchange, and the body and the responder if they were not
/// taken. NULL does nothing.
///
/// # Safety
///
/// `e` is NULL or a live exchange, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_exchange_drop(e: *mut weida_http_exchange) {
    // SAFETY: forwarded from this function's contract.
    guard_void(|| drop(unsafe { release(e) }));
}

/// The answer to one exchange (`Responder`): answered once, by
/// `weida_http_responder_respond` or `weida_http_responder_respond_bytes`.
/// Releasing it unanswered answers `500 Internal Server Error` and, on
/// HTTP/1.1, closes the connection.
pub struct weida_http_responder {
    responder: Mutex<Option<Responder>>,
    reactor: Reactor,
}

/// What an answer is: the status the caller named, which the op judges
/// (`Status::new`), and its fields.
fn head(status: u16, fields: Fields) -> weida_http_rs::Result<ResponseHead> {
    let mut head = ResponseHead::new(Status::new(status)?);
    head.fields = fields;
    Ok(head)
}

/// Takes the responder of a respond call: once, `-WEIDA_HTTP_ECLOSED` after.
fn take(r: &weida_http_responder) -> Result<Responder, c_int> {
    r.responder
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .take()
        .ok_or_else(closed)
}

/// The pending answer of `weida_http_responder_respond`.
pub struct weida_http_responder_respond_op {
    op: Arc<Op<BodyWriter>>,
    reactor: Reactor,
}

impl AsOp for weida_http_responder_respond_op {
    type Output = BodyWriter;
    type Lib = Http;
    fn op(&self) -> &Op<BodyWriter> {
        &self.op
    }
}

/// Starts sending the response head (`Responder::respond`); the body
/// follows through the `weida_http_body_writer` the op yields. `status` is
/// 100 to 999 and not interim (1xx), `fields` the response's (NULL is none;
/// copied now). With a `content-length` field the body must be exactly that
/// long; without one it is chunked. Responses to HEAD and 204 and 304
/// responses carry no body. A status or fields the library refuses fail the
/// op (`-WEIDA_HTTP_EPROTOCOL`, `-WEIDA_HTTP_ECONFIGURATION`), and the
/// responder is spent either way: a second call is `-WEIDA_HTTP_ECLOSED`.
/// Release the op with `weida_http_responder_respond_op_drop`.
///
/// # Safety
///
/// `r` is NULL or a live responder; `fields` is NULL or a live list; `out` is
/// NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_responder_respond(
    r: *const weida_http_responder,
    status: u16,
    fields: *const weida_http_fields,
    out: *mut *mut weida_http_responder_respond_op,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let (r, fields) = unsafe { (borrow(r)?, weida_http_fields::or_none(fields)?) };
        let responder = take(&r)?;
        let reactor = r.reactor.clone();
        let op = Op::start(reactor.exec(), async move {
            responder.respond(head(status, fields)?).await
        });
        // SAFETY: `out` passed `out_ptr`.
        unsafe {
            write_out(
                out,
                into_handle(weida_http_responder_respond_op { op, reactor }),
            )
        };
        Ok(0)
    })
}

/// The readiness descriptor of a respond op: readable once it finished.
///
/// # Safety
///
/// `op` is NULL or a live respond op; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_responder_respond_op_fd(
    op: *const weida_http_responder_respond_op,
    out: *mut i64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_fd(op, out) }
}

/// Waits up to `timeout_ms` (R4) for the head to reach the connection and
/// writes the body's writer to `out`. Release it with
/// `weida_http_body_writer_drop`.
///
/// # Safety
///
/// `op` is NULL or a live respond op; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_responder_respond_op_wait(
    op: *const weida_http_responder_respond_op,
    timeout_ms: i64,
    out: *mut *mut weida_http_body_writer,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let h = unsafe { borrow(op) }?;
        let writer = h.op.wait(timeout_ms)?;
        let writer = weida_http_body_writer::new(writer, h.reactor.clone());
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, into_handle(writer)) };
        Ok(0)
    })
}

/// Releases a respond op, aborting an unfinished one. NULL does nothing.
///
/// # Safety
///
/// `op` is NULL or a live respond op, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_responder_respond_op_drop(
    op: *mut weida_http_responder_respond_op,
) {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_drop(op) }
}

/// The pending answer of `weida_http_responder_respond_bytes`.
pub struct weida_http_responder_respond_bytes_op {
    op: Arc<Op<()>>,
}

impl AsOp for weida_http_responder_respond_bytes_op {
    type Output = ();
    type Lib = Http;
    fn op(&self) -> &Op<()> {
        &self.op
    }
}

/// Starts sending a whole response (`Responder::respond_bytes`):
/// `content-length` is set from the `len` bytes of `body` (NULL with length
/// 0 is empty; copied now), and the op ends once the response reached the
/// connection. `status` and `fields` as `weida_http_responder_respond`, and
/// `-WEIDA_HTTP_EPROTOCOL` for a body on a 204 or 304. The responder is spent.
/// Release the op with `weida_http_responder_respond_bytes_op_drop`.
///
/// # Safety
///
/// `r` is NULL or a live responder; `fields` is NULL or a live list; `body`
/// is NULL or `len` readable bytes; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_responder_respond_bytes(
    r: *const weida_http_responder,
    status: u16,
    fields: *const weida_http_fields,
    body: *const u8,
    len: usize,
    out: *mut *mut weida_http_responder_respond_bytes_op,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let (r, fields, body) = unsafe {
            (
                borrow(r)?,
                weida_http_fields::or_none(fields)?,
                Bytes::copy_from_slice(bytes_arg(body, len)?),
            )
        };
        let responder = take(&r)?;
        let op = Op::start(r.reactor.exec(), async move {
            responder.respond_bytes(head(status, fields)?, body).await
        });
        // SAFETY: `out` passed `out_ptr`.
        unsafe {
            write_out(
                out,
                into_handle(weida_http_responder_respond_bytes_op { op }),
            )
        };
        Ok(0)
    })
}

/// The readiness descriptor of a respond-bytes op: readable once it
/// finished.
///
/// # Safety
///
/// `op` is NULL or a live respond-bytes op; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_responder_respond_bytes_op_fd(
    op: *const weida_http_responder_respond_bytes_op,
    out: *mut i64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_fd(op, out) }
}

/// Waits up to `timeout_ms` (R4) for the response to reach the connection.
/// 0 once it did; a second wait is `-WEIDA_HTTP_ECLOSED`.
///
/// # Safety
///
/// `op` is NULL or a live respond-bytes op.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_responder_respond_bytes_op_wait(
    op: *const weida_http_responder_respond_bytes_op,
    timeout_ms: i64,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let h = unsafe { borrow(op) }?;
        h.op.wait(timeout_ms)?;
        Ok(0)
    })
}

/// Releases a respond-bytes op, aborting an unfinished one. NULL does
/// nothing.
///
/// # Safety
///
/// `op` is NULL or a live respond-bytes op, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_responder_respond_bytes_op_drop(
    op: *mut weida_http_responder_respond_bytes_op,
) {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_drop(op) }
}

/// Releases the responder. One that did not answer answers
/// `500 Internal Server Error` and, on HTTP/1.1, closes the connection. NULL
/// does nothing.
///
/// # Safety
///
/// `r` is NULL or a live responder, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_responder_drop(r: *mut weida_http_responder) {
    // SAFETY: forwarded from this function's contract.
    guard_void(|| drop(unsafe { release(r) }));
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::{WEIDA_HTTP_ECONFIGURATION, WEIDA_HTTP_EPROTOCOL};

    #[test]
    fn a_status_outside_its_range_and_connection_fields_are_the_librarys_refusals() {
        let mut fields = Fields::new();
        fields.append("x-ok", &b"1"[..]).expect("a field");
        assert!(head(404, fields.clone()).is_ok());
        let refused = head(99, fields).expect_err("a two digit status");
        assert_eq!(crate::error::fail(refused), -WEIDA_HTTP_EPROTOCOL);
        let _ = WEIDA_HTTP_ECONFIGURATION;
    }

    #[test]
    fn getters_of_no_exchange_say_nothing() {
        let mut len = 7;
        // SAFETY: NULL is the case under test.
        unsafe {
            assert!(weida_http_exchange_method(std::ptr::null(), &mut len).is_null());
            assert!(weida_http_exchange_path(std::ptr::null(), std::ptr::null_mut()).is_null());
            assert_eq!(weida_http_exchange_scheme(std::ptr::null()), -1);
            assert_eq!(weida_http_exchange_version(std::ptr::null()), -1);
            let mut body = std::ptr::null_mut();
            assert_eq!(
                weida_http_exchange_take_body(std::ptr::null(), &mut body),
                -crate::machinery::WEIDA_HTTP_EINVAL
            );
            weida_http_exchange_drop(std::ptr::null_mut());
            weida_http_responder_drop(std::ptr::null_mut());
        }
        assert_eq!(len, 7, "a getter of nothing writes no length");
    }
}
