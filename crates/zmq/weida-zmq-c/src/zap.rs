//! The values of 27/ZAP at the ABI: a request a handler decodes, a reply it
//! encodes, and the status codes (docs/c/zmq.md, "ZAP"). ZAP itself needs no
//! callback: the handler is an ordinary REP socket bound to
//! `inproc://zeromq.zap.01` on the context.

use std::ffi::{c_char, c_int};

use weida_c_core::{
    CText, borrow, bytes, cstr, guard, guard_or, guard_ptr, guard_void, into_handle, out_ptr,
    release, text_out, write_out,
};
use weida_zmq_rs::{ZapReply, ZapRequest, ZapStatus};

use crate::error::fail;
use crate::message::weida_zmq_message;
use crate::values::{
    WEIDA_ZMQ_ZAP_STATUS_ALLOWED, WEIDA_ZMQ_ZAP_STATUS_AUTHENTICATION_FAILURE,
    WEIDA_ZMQ_ZAP_STATUS_INTERNAL_ERROR, WEIDA_ZMQ_ZAP_STATUS_TEMPORARY_ERROR,
};

fn status_of(code: c_int) -> Option<ZapStatus> {
    Some(match code {
        WEIDA_ZMQ_ZAP_STATUS_ALLOWED => ZapStatus::Allowed,
        WEIDA_ZMQ_ZAP_STATUS_TEMPORARY_ERROR => ZapStatus::TemporaryError,
        WEIDA_ZMQ_ZAP_STATUS_AUTHENTICATION_FAILURE => ZapStatus::AuthenticationFailure,
        WEIDA_ZMQ_ZAP_STATUS_INTERNAL_ERROR => ZapStatus::InternalError,
        _ => return None,
    })
}

fn status_wire(status: ZapStatus) -> c_int {
    match status {
        ZapStatus::Allowed => WEIDA_ZMQ_ZAP_STATUS_ALLOWED,
        ZapStatus::TemporaryError => WEIDA_ZMQ_ZAP_STATUS_TEMPORARY_ERROR,
        ZapStatus::AuthenticationFailure => WEIDA_ZMQ_ZAP_STATUS_AUTHENTICATION_FAILURE,
        ZapStatus::InternalError => WEIDA_ZMQ_ZAP_STATUS_INTERNAL_ERROR,
    }
}

/// `ZAP_ENDPOINT`: where a ZAP handler binds its REP socket, on the context
/// of the sockets it serves: `"inproc://zeromq.zap.01"`. Static.
#[unsafe(no_mangle)]
pub extern "C" fn weida_zmq_zap_endpoint() -> *const c_char {
    c"inproc://zeromq.zap.01".as_ptr()
}

/// `ZAP_NAME`: the `inproc` name of the same endpoint, `"zeromq.zap.01"`.
/// Static.
#[unsafe(no_mangle)]
pub extern "C" fn weida_zmq_zap_name() -> *const c_char {
    c"zeromq.zap.01".as_ptr()
}

/// `ZAP_VERSION`: the only ZAP version, `"1.0"`, sent in every request and
/// expected in every reply. Static.
#[unsafe(no_mangle)]
pub extern "C" fn weida_zmq_zap_version() -> *const c_char {
    c"1.0".as_ptr()
}

/// `ZapStatus::parse`: reads a status frame, `"200"`, `"300"`, `"400"` or
/// `"500"`, and returns its `WEIDA_ZMQ_ZAP_STATUS_*` constant; -1 for anything
/// 27/ZAP does not define. Pure; `data` may be NULL only when `len` is 0.
///
/// # Safety
///
/// `data` is NULL or points to `len` readable bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_zap_status_parse(data: *const u8, len: usize) -> c_int {
    // SAFETY: forwarded from this function's contract.
    guard_or(-1, || {
        unsafe { bytes(data, len) }
            .ok()
            .and_then(ZapStatus::parse)
            .map_or(-1, status_wire)
    })
}

/// `ZapStatus::code`: the three octets a status is on the wire (`"200"`),
/// NUL-terminated and static; NULL for a value that is none of the
/// `WEIDA_ZMQ_ZAP_STATUS_*` constants.
#[unsafe(no_mangle)]
pub extern "C" fn weida_zmq_zap_status_code(status: c_int) -> *const c_char {
    guard_ptr(|| match status_of(status) {
        Some(ZapStatus::Allowed) => c"200".as_ptr(),
        Some(ZapStatus::TemporaryError) => c"300".as_ptr(),
        Some(ZapStatus::AuthenticationFailure) => c"400".as_ptr(),
        Some(ZapStatus::InternalError) => c"500".as_ptr(),
        None => std::ptr::null(),
    })
}

/// `ZapStatus::is_allowed`: 1 for `WEIDA_ZMQ_ZAP_STATUS_ALLOWED`, 0 for the
/// other three; `-WEIDA_ZMQ_EINVAL` for a value that is none of them.
#[unsafe(no_mangle)]
pub extern "C" fn weida_zmq_zap_status_is_allowed(status: c_int) -> c_int {
    status_of(status).map_or(-weida_c_core::EINVAL, |s| c_int::from(s.is_allowed()))
}

/// One authorization question (`ZapRequest`), read only: what a handler reads
/// off its REP socket with `weida_zmq_zap_request_decode`.
pub struct weida_zmq_zap_request {
    request: ZapRequest,
    domain: CText,
    address: CText,
    mechanism: CText,
}

/// `ZapRequest::decode`: reads the frames of a request the library sent to the
/// handler. A message that is not 27/ZAP's request is the library's refusal
/// (`-WEIDA_ZMQ_ENOCOMPATPROTO`).
///
/// # Safety
///
/// `message` is NULL or a live message; `out` is NULL or writable. Release
/// the result with `weida_zmq_zap_request_drop`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_zap_request_decode(
    message: *const weida_zmq_message,
    out: *mut *mut weida_zmq_zap_request,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let message = unsafe { borrow(message) }?.multipart()?;
        let request = ZapRequest::decode(&message).map_err(fail)?;
        let made = weida_zmq_zap_request {
            domain: CText::new(request.domain.as_str()),
            address: CText::new(request.address.as_str()),
            mechanism: CText::new(request.mechanism.as_str()),
            request,
        };
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, into_handle(made)) };
        Ok(0)
    })
}

/// The bytes of one field, with their length in `len_out` (NULL allowed).
fn octets(data: &[u8], len_out: *mut usize) -> *const u8 {
    if !len_out.is_null() {
        // SAFETY: a non-NULL `len_out` is writable by the caller's contract.
        unsafe { len_out.write(data.len()) };
    }
    data.as_ptr()
}

/// `ZapRequest::request_id`: the opaque blob the reply must echo, with its
/// length in `len_out` (NULL allowed). Valid until the request is dropped.
///
/// # Safety
///
/// `r` is NULL or a live request; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_zap_request_request_id(
    r: *const weida_zmq_zap_request,
    len_out: *mut usize,
) -> *const u8 {
    guard_ptr(|| {
        // SAFETY: forwarded from this function's contract.
        unsafe { borrow(r) }.map_or(std::ptr::null(), |r| octets(&r.request.request_id, len_out))
    })
}

/// `ZapRequest::domain`: `ZMQ_ZAP_DOMAIN`, whose meaning is the
/// application's, as text with its length in `len_out` (NULL allowed).
///
/// # Safety
///
/// `r` is NULL or a live request; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_zap_request_domain(
    r: *const weida_zmq_zap_request,
    len_out: *mut usize,
) -> *const c_char {
    guard_ptr(|| {
        // SAFETY: forwarded from this function's contract.
        let Ok(r) = (unsafe { borrow(r) }) else {
            return std::ptr::null();
        };
        // SAFETY: `len_out` is NULL or writable by the contract.
        unsafe { text_out(Some(&r.domain), len_out) }
    })
}

/// `ZapRequest::address`: the peer's address, an IP for `tcp://` and empty
/// for every local transport.
///
/// # Safety
///
/// `r` is NULL or a live request; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_zap_request_address(
    r: *const weida_zmq_zap_request,
    len_out: *mut usize,
) -> *const c_char {
    guard_ptr(|| {
        // SAFETY: forwarded from this function's contract.
        let Ok(r) = (unsafe { borrow(r) }) else {
            return std::ptr::null();
        };
        // SAFETY: `len_out` is NULL or writable by the contract.
        unsafe { text_out(Some(&r.address), len_out) }
    })
}

/// `ZapRequest::identity`: the peer's `Identity` metadata property, at most
/// 255 octets and self-asserted; empty when it announced none.
///
/// # Safety
///
/// `r` is NULL or a live request; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_zap_request_identity(
    r: *const weida_zmq_zap_request,
    len_out: *mut usize,
) -> *const u8 {
    guard_ptr(|| {
        // SAFETY: forwarded from this function's contract.
        unsafe { borrow(r) }.map_or(std::ptr::null(), |r| octets(&r.request.identity, len_out))
    })
}

/// `ZapRequest::mechanism`: `NULL`, `PLAIN` or `CURVE`, whose credentials
/// follow.
///
/// # Safety
///
/// `r` is NULL or a live request; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_zap_request_mechanism(
    r: *const weida_zmq_zap_request,
    len_out: *mut usize,
) -> *const c_char {
    guard_ptr(|| {
        // SAFETY: forwarded from this function's contract.
        let Ok(r) = (unsafe { borrow(r) }) else {
            return std::ptr::null();
        };
        // SAFETY: `len_out` is NULL or writable by the contract.
        unsafe { text_out(Some(&r.mechanism), len_out) }
    })
}

/// How many credential frames the request has (`ZapRequest::credentials`):
/// PLAIN has two (username, password), CURVE one (the client's long-term
/// public key), NULL none. 0 for NULL.
///
/// # Safety
///
/// `r` is NULL or a live request.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_zap_request_credential_count(
    r: *const weida_zmq_zap_request,
) -> usize {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || {
        unsafe { borrow(r) }.map_or(0, |r| r.request.credentials.len())
    })
}

/// The `index`th credential frame, with its length in `len_out` (NULL
/// allowed); NULL past the end.
///
/// # Safety
///
/// `r` is NULL or a live request; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_zap_request_credential(
    r: *const weida_zmq_zap_request,
    index: usize,
    len_out: *mut usize,
) -> *const u8 {
    guard_ptr(|| {
        // SAFETY: forwarded from this function's contract.
        let Ok(r) = (unsafe { borrow(r) }) else {
            return std::ptr::null();
        };
        r.request
            .credentials
            .get(index)
            .map_or(std::ptr::null(), |c| octets(c, len_out))
    })
}

/// `ZapRequest::plain_credentials`: the username and the password of a PLAIN
/// request. Returns 1 and writes both (pointer and length each), or returns 0
/// for a request of another mechanism.
///
/// # Safety
///
/// `r` is NULL or a live request; the outs are NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_zap_request_plain_credentials(
    r: *const weida_zmq_zap_request,
    out_user: *mut *const u8,
    out_user_len: *mut usize,
    out_password: *mut *const u8,
    out_password_len: *mut usize,
) -> c_int {
    guard(|| {
        let outs = (
            out_ptr(out_user)?,
            out_ptr(out_user_len)?,
            out_ptr(out_password)?,
            out_ptr(out_password_len)?,
        );
        // SAFETY: forwarded from this function's contract.
        let r = unsafe { borrow(r) }?;
        let Some((user, password)) = r.request.plain_credentials() else {
            return Ok(0);
        };
        // SAFETY: the four passed `out_ptr`.
        unsafe {
            write_out(outs.0, user.as_ptr());
            write_out(outs.1, user.len());
            write_out(outs.2, password.as_ptr());
            write_out(outs.3, password.len());
        }
        Ok(1)
    })
}

/// `ZapRequest::local_principal`: what the kernel attributes to the local
/// (`ipc://`) peer. Returns 1 and writes the user id, the group id and the
/// process id (-1 where the platform reports none), or returns 0 for a peer
/// with none.
///
/// # Safety
///
/// `r` is NULL or a live request; the outs are NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_zap_request_local_principal(
    r: *const weida_zmq_zap_request,
    out_uid: *mut u32,
    out_gid: *mut u32,
    out_pid: *mut i64,
) -> c_int {
    guard(|| {
        let (out_uid, out_gid, out_pid) = (out_ptr(out_uid)?, out_ptr(out_gid)?, out_ptr(out_pid)?);
        // SAFETY: forwarded from this function's contract.
        let r = unsafe { borrow(r) }?;
        let Some(principal) = r.request.local_principal else {
            return Ok(0);
        };
        // SAFETY: the three passed `out_ptr`.
        unsafe {
            write_out(out_uid, principal.uid);
            write_out(out_gid, principal.gid);
            write_out(out_pid, principal.pid.map_or(-1, i64::from));
        }
        Ok(1)
    })
}

/// Releases a request. NULL does nothing.
///
/// # Safety
///
/// `r` is NULL or a live request, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_zap_request_drop(r: *mut weida_zmq_zap_request) {
    // SAFETY: forwarded from this function's contract.
    guard_void(|| drop(unsafe { release(r) }));
}

/// A handler's answer (`ZapReply`), read only once made: what
/// `weida_zmq_zap_reply_allowed` and `_refused` build and `_encode` turns
/// into the message the handler sends back on its REP socket.
pub struct weida_zmq_zap_reply {
    reply: ZapReply,
    text: CText,
    user_id: Option<CText>,
}

impl weida_zmq_zap_reply {
    fn new(reply: ZapReply) -> weida_zmq_zap_reply {
        weida_zmq_zap_reply {
            text: CText::new(reply.text.as_str()),
            user_id: reply.user_id.as_ref().map(|id| CText::new(id.as_str())),
            reply,
        }
    }
}

/// `ZapReply::allowed`: a `200` for the request `request_id` names, with the
/// user id the connection is known by. `metadata` (NULL with a length of 0
/// for none) is the public field of the same name: the bytes of the ZAP
/// metadata block that go to the peer.
///
/// # Safety
///
/// The byte arguments are NULL or point to their stated number of readable
/// bytes; `user_id` is a NUL-terminated string; `out` is NULL or writable.
/// Release the result with `weida_zmq_zap_reply_drop`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_zap_reply_allowed(
    request_id: *const u8,
    request_id_len: usize,
    user_id: *const c_char,
    metadata: *const u8,
    metadata_len: usize,
    out: *mut *mut weida_zmq_zap_reply,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let (id, user, metadata) = unsafe {
            (
                bytes(request_id, request_id_len)?.to_vec(),
                cstr(user_id)?,
                bytes(metadata, metadata_len)?.to_vec(),
            )
        };
        let mut reply = ZapReply::allowed(id, user);
        reply.metadata = metadata;
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, into_handle(weida_zmq_zap_reply::new(reply))) };
        Ok(0)
    })
}

/// `ZapReply::refused`: a refusal for the request `request_id` names, with
/// the `WEIDA_ZMQ_ZAP_STATUS_*` constant `status` and a status text for the
/// logs. A status that is none of the four is `-WEIDA_ZMQ_EINVAL`.
///
/// # Safety
///
/// `request_id` is NULL or points to `request_id_len` readable bytes; `text`
/// is a NUL-terminated string; `out` is NULL or writable. Release the result
/// with `weida_zmq_zap_reply_drop`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_zap_reply_refused(
    request_id: *const u8,
    request_id_len: usize,
    status: c_int,
    text: *const c_char,
    out: *mut *mut weida_zmq_zap_reply,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let (id, text) = unsafe { (bytes(request_id, request_id_len)?.to_vec(), cstr(text)?) };
        let status = weida_c_core::value::wire(status, |v| status_of(v as c_int))?;
        let reply = ZapReply::refused(id, status, text);
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, into_handle(weida_zmq_zap_reply::new(reply))) };
        Ok(0)
    })
}

/// `ZapReply::encode`: the frames the handler sends back on its REP socket.
///
/// # Safety
///
/// `r` is NULL or a live reply; `out` is NULL or writable. Release the result
/// with `weida_zmq_message_drop`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_zap_reply_encode(
    r: *const weida_zmq_zap_reply,
    out: *mut *mut weida_zmq_message,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let r = unsafe { borrow(r) }?;
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, into_handle(weida_zmq_message::of(r.reply.encode()))) };
        Ok(0)
    })
}

/// `ZapReply::decode`: reads the frames of a reply, for a client of a ZAP
/// handler or a test of one. A message that is not 27/ZAP's reply is the
/// library's refusal (`-WEIDA_ZMQ_ENOCOMPATPROTO`).
///
/// # Safety
///
/// `message` is NULL or a live message; `out` is NULL or writable. Release
/// the result with `weida_zmq_zap_reply_drop`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_zap_reply_decode(
    message: *const weida_zmq_message,
    out: *mut *mut weida_zmq_zap_reply,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let message = unsafe { borrow(message) }?.multipart()?;
        let reply = ZapReply::decode(&message).map_err(fail)?;
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, into_handle(weida_zmq_zap_reply::new(reply))) };
        Ok(0)
    })
}

/// `ZapReply::request_id`: the blob of the request this answers, with its
/// length in `len_out` (NULL allowed).
///
/// # Safety
///
/// `r` is NULL or a live reply; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_zap_reply_request_id(
    r: *const weida_zmq_zap_reply,
    len_out: *mut usize,
) -> *const u8 {
    guard_ptr(|| {
        // SAFETY: forwarded from this function's contract.
        unsafe { borrow(r) }.map_or(std::ptr::null(), |r| octets(&r.reply.request_id, len_out))
    })
}

/// `ZapReply::status`: a `WEIDA_ZMQ_ZAP_STATUS_*` constant; -1 for NULL.
///
/// # Safety
///
/// `r` is NULL or a live reply.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_zap_reply_status(r: *const weida_zmq_zap_reply) -> c_int {
    // SAFETY: forwarded from this function's contract.
    guard_or(-1, || {
        unsafe { borrow(r) }.map_or(-1, |r| status_wire(r.reply.status))
    })
}

/// `ZapReply::text`: the status text, with its length in `len_out` (NULL
/// allowed).
///
/// # Safety
///
/// `r` is NULL or a live reply; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_zap_reply_text(
    r: *const weida_zmq_zap_reply,
    len_out: *mut usize,
) -> *const c_char {
    guard_ptr(|| {
        // SAFETY: forwarded from this function's contract.
        let Ok(r) = (unsafe { borrow(r) }) else {
            return std::ptr::null();
        };
        // SAFETY: `len_out` is NULL or writable by the contract.
        unsafe { text_out(Some(&r.text), len_out) }
    })
}

/// `ZapReply::user_id`: the user id of a `200`, as text; NULL when the reply
/// carries none. A string a handler chose and nothing more.
///
/// # Safety
///
/// `r` is NULL or a live reply; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_zap_reply_user_id(
    r: *const weida_zmq_zap_reply,
    len_out: *mut usize,
) -> *const c_char {
    guard_ptr(|| {
        // SAFETY: forwarded from this function's contract.
        let Ok(r) = (unsafe { borrow(r) }) else {
            return std::ptr::null();
        };
        // SAFETY: `len_out` is NULL or writable by the contract.
        unsafe { text_out(r.user_id.as_ref(), len_out) }
    })
}

/// `ZapReply::metadata`: the bytes of the metadata block, with their length
/// in `len_out` (NULL allowed).
///
/// # Safety
///
/// `r` is NULL or a live reply; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_zap_reply_metadata(
    r: *const weida_zmq_zap_reply,
    len_out: *mut usize,
) -> *const u8 {
    guard_ptr(|| {
        // SAFETY: forwarded from this function's contract.
        unsafe { borrow(r) }.map_or(std::ptr::null(), |r| octets(&r.reply.metadata, len_out))
    })
}

/// Releases a reply. NULL does nothing.
///
/// # Safety
///
/// `r` is NULL or a live reply, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_zap_reply_drop(r: *mut weida_zmq_zap_reply) {
    // SAFETY: forwarded from this function's contract.
    guard_void(|| drop(unsafe { release(r) }));
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::WEIDA_ZMQ_ENOCOMPATPROTO;
    use crate::machinery::WEIDA_ZMQ_EINVAL;
    use std::ffi::CStr;
    use std::ptr::{null, null_mut};

    fn frames(reply: *const weida_zmq_zap_reply) -> Vec<Vec<u8>> {
        let mut message = null_mut();
        // SAFETY: a live reply and a writable out-parameter.
        assert_eq!(
            unsafe { weida_zmq_zap_reply_encode(reply, &mut message) },
            0
        );
        // SAFETY: a live message.
        let handle = unsafe { borrow(message) }.expect("live");
        let frames = handle
            .multipart()
            .expect("a message")
            .frames()
            .iter()
            .map(|f| f.as_slice().to_vec())
            .collect();
        // SAFETY: a live message, dropped once.
        unsafe { crate::message::weida_zmq_message_drop(message) };
        frames
    }

    #[test]
    fn a_reply_encodes_to_the_frames_of_27_zap_and_decodes_back() {
        // SAFETY: live handles, readable bytes, C strings and writable out-parameters.
        unsafe {
            let mut allowed = null_mut();
            assert_eq!(
                weida_zmq_zap_reply_allowed(
                    b"7".as_ptr(),
                    1,
                    c"admin".as_ptr(),
                    b"Meta".as_ptr(),
                    4,
                    &mut allowed
                ),
                0
            );
            let sent = frames(allowed);
            assert_eq!(&sent[0], b"1.0");
            assert_eq!(&sent[1], b"7");
            assert_eq!(&sent[2], b"200");
            assert_eq!(&sent[4], b"admin");
            assert_eq!(&sent[5], b"Meta");

            let mut message = null_mut();
            assert_eq!(weida_zmq_zap_reply_encode(allowed, &mut message), 0);
            let mut decoded = null_mut();
            assert_eq!(weida_zmq_zap_reply_decode(message, &mut decoded), 0);
            assert_eq!(
                weida_zmq_zap_reply_status(decoded),
                WEIDA_ZMQ_ZAP_STATUS_ALLOWED
            );
            let mut len = 0;
            let user = weida_zmq_zap_reply_user_id(decoded, &mut len);
            assert_eq!(std::slice::from_raw_parts(user.cast::<u8>(), len), b"admin");
            let id = weida_zmq_zap_reply_request_id(decoded, &mut len);
            assert_eq!(std::slice::from_raw_parts(id, len), b"7");
            let meta = weida_zmq_zap_reply_metadata(decoded, &mut len);
            assert_eq!(std::slice::from_raw_parts(meta, len), b"Meta");

            let mut refused = null_mut();
            assert_eq!(
                weida_zmq_zap_reply_refused(
                    b"8".as_ptr(),
                    1,
                    WEIDA_ZMQ_ZAP_STATUS_AUTHENTICATION_FAILURE,
                    c"bad password".as_ptr(),
                    &mut refused
                ),
                0
            );
            assert_eq!(&frames(refused)[2], b"400");
            assert_eq!(
                weida_zmq_zap_reply_status(refused),
                WEIDA_ZMQ_ZAP_STATUS_AUTHENTICATION_FAILURE
            );
            assert!(
                weida_zmq_zap_reply_user_id(refused, null_mut()).is_null(),
                "a refusal names no user"
            );
            let text = CStr::from_ptr(weida_zmq_zap_reply_text(refused, null_mut()));
            assert_eq!(text.to_str().expect("UTF-8"), "bad password");
            for r in [allowed, decoded, refused] {
                weida_zmq_zap_reply_drop(r);
            }
            crate::message::weida_zmq_message_drop(message);
        }
    }

    #[test]
    fn the_zap_words_are_the_rust_librarys() {
        let word = |f: extern "C" fn() -> *const c_char| {
            // SAFETY: a static NUL-terminated string.
            unsafe { CStr::from_ptr(f()) }
                .to_str()
                .expect("UTF-8")
                .to_owned()
        };
        assert_eq!(word(weida_zmq_zap_endpoint), weida_zmq_rs::ZAP_ENDPOINT);
        assert_eq!(word(weida_zmq_zap_name), weida_zmq_rs::ZAP_NAME);
        assert_eq!(
            word(weida_zmq_zap_version).as_bytes(),
            weida_zmq_rs::zap::ZAP_VERSION
        );
    }

    #[test]
    fn a_status_is_refused_when_27_zap_does_not_define_it() {
        // SAFETY: readable bytes, C strings and writable out-parameters.
        unsafe {
            assert_eq!(
                weida_zmq_zap_status_parse(b"200".as_ptr(), 3),
                WEIDA_ZMQ_ZAP_STATUS_ALLOWED
            );
            assert_eq!(
                weida_zmq_zap_status_parse(b"500".as_ptr(), 3),
                WEIDA_ZMQ_ZAP_STATUS_INTERNAL_ERROR
            );
            assert_eq!(weida_zmq_zap_status_parse(b"201".as_ptr(), 3), -1);
            assert_eq!(weida_zmq_zap_status_parse(null(), 3), -1);
            assert_eq!(weida_zmq_zap_status_is_allowed(200), 1);
            assert_eq!(weida_zmq_zap_status_is_allowed(400), 0);
            assert_eq!(weida_zmq_zap_status_is_allowed(201), -WEIDA_ZMQ_EINVAL);
            assert_eq!(
                CStr::from_ptr(weida_zmq_zap_status_code(300))
                    .to_str()
                    .expect("UTF-8"),
                "300"
            );
            assert!(weida_zmq_zap_status_code(301).is_null());
            let mut r = null_mut();
            assert_eq!(
                weida_zmq_zap_reply_refused(b"1".as_ptr(), 1, 201, c"x".as_ptr(), &mut r),
                -WEIDA_ZMQ_EINVAL
            );
            assert!(r.is_null());
            assert_eq!(weida_zmq_zap_reply_status(null()), -1);
        }
    }

    #[test]
    fn a_message_that_is_not_a_zap_request_is_the_librarys_refusal() {
        // SAFETY: live handles and writable out-parameters.
        unsafe {
            let mut message = null_mut();
            assert_eq!(
                crate::message::weida_zmq_message_single(b"hello".as_ptr(), 5, &mut message),
                0
            );
            let mut request = null_mut();
            assert_eq!(
                weida_zmq_zap_request_decode(message, &mut request),
                -WEIDA_ZMQ_ENOCOMPATPROTO
            );
            assert!(request.is_null());
            let mut reply = null_mut();
            assert_eq!(
                weida_zmq_zap_reply_decode(message, &mut reply),
                -WEIDA_ZMQ_ENOCOMPATPROTO
            );
            assert_eq!(
                weida_zmq_zap_request_decode(null(), &mut request),
                -WEIDA_ZMQ_EINVAL
            );
            crate::message::weida_zmq_message_drop(message);
            weida_zmq_zap_request_drop(null_mut());
        }
    }
}
