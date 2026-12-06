//! A delivered message (read only), the header block an application
//! publishes with (a builder) and the one a message carries (read only), and
//! the replies of a scatter-gather request (docs/c/nats.md, "Messages"; R7,
//! R8).

use std::ffi::{c_char, c_int};
use std::sync::{Arc, Mutex, OnceLock};

use weida_c_core::value::{Builder, create, optional, update};
use weida_c_core::{
    CText, borrow, cstr, guard, guard_or, guard_ptr, guard_void, into_handle, out_ptr, release,
    share, text_out, write_out,
};
use weida_nats_rs::{Message, OwnedHeaders};

use crate::error::fail;

/// A message the server delivered (`Message`), read only, owned: holding it
/// pins nothing of the connection. The payload is the buffer the server's
/// octets were read into, shared, not copied; the text of the subject and of
/// the reply subject is made when first asked for.
pub struct weida_nats_message {
    message: Message,
    subject: OnceLock<CText>,
    reply_to: OnceLock<CText>,
}

impl weida_nats_message {
    pub(crate) fn new(message: Message) -> weida_nats_message {
        weida_nats_message {
            message,
            subject: OnceLock::new(),
            reply_to: OnceLock::new(),
        }
    }
}

/// `Message::subject`: the literal subject the publisher used (R7 string
/// getter), exact octets, which need not be UTF-8; `*len_out` is their
/// count. Valid until the handle is dropped; NULL for NULL.
///
/// # Safety
///
/// `m` is NULL or a live message; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_message_subject(
    m: *const weida_nats_message,
    len_out: *mut usize,
) -> *const c_char {
    guard_ptr(|| {
        // SAFETY: forwarded from this function's contract.
        let Ok(m) = (unsafe { borrow(m) }) else {
            return std::ptr::null();
        };
        let text = m
            .subject
            .get_or_init(|| CText::new(m.message.subject.to_vec()));
        // SAFETY: forwarded from this function's contract; the text lives as
        // long as the handle.
        unsafe { text_out(Some(text), len_out) }
    })
}

/// `Message::sid`: the subscription identifier of the subscription this copy
/// was delivered to. 0 and `*out` written, `-WEIDA_NATS_EINVAL` for NULL.
///
/// # Safety
///
/// `m` is NULL or a live message; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_message_sid(
    m: *const weida_nats_message,
    out: *mut u64,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let m = unsafe { borrow(m) }?;
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, m.message.sid) };
        Ok(0)
    })
}

/// `Message::reply_to`: the subject the publisher is listening on for
/// responses (R7 string getter, exact octets); NULL when there is none. A
/// responder publishes its answer there.
///
/// # Safety
///
/// `m` is NULL or a live message; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_message_reply_to(
    m: *const weida_nats_message,
    len_out: *mut usize,
) -> *const c_char {
    guard_ptr(|| {
        // SAFETY: forwarded from this function's contract.
        let Ok(m) = (unsafe { borrow(m) }) else {
            return std::ptr::null();
        };
        let Some(reply_to) = &m.message.reply_to else {
            return std::ptr::null();
        };
        let text = m.reply_to.get_or_init(|| CText::new(reply_to.to_vec()));
        // SAFETY: forwarded from this function's contract; the text lives as
        // long as the handle.
        unsafe { text_out(Some(text), len_out) }
    })
}

/// `Message::payload`: the bytes (R7), `*len_out` of them; not NUL-valued
/// text. Never NULL for a live message, even when the payload is empty.
///
/// # Safety
///
/// `m` is NULL or a live message; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_message_payload(
    m: *const weida_nats_message,
    len_out: *mut usize,
) -> *const u8 {
    guard_ptr(|| {
        // SAFETY: forwarded from this function's contract.
        let Ok(m) = (unsafe { borrow(m) }) else {
            return std::ptr::null();
        };
        if !len_out.is_null() {
            // SAFETY: a non-NULL `len_out` is writable by the contract.
            unsafe { len_out.write(m.message.payload.len()) };
        }
        m.message.payload.as_ptr()
    })
}

/// `Message::headers`: 1 and a read-only `weida_nats_header_block` when
/// the message arrived as `HMSG`, 0 and NULL when it carried none. Release
/// the block with `weida_nats_header_block_drop`.
///
/// # Safety
///
/// `m` is NULL or a live message; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_message_headers(
    m: *const weida_nats_message,
    out: *mut *mut weida_nats_header_block,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let m = unsafe { borrow(m) }?;
        let Some(headers) = &m.message.headers else {
            // SAFETY: `out` passed `out_ptr`.
            unsafe { write_out(out, std::ptr::null_mut()) };
            return Ok(0);
        };
        // SAFETY: `out` passed `out_ptr`.
        unsafe {
            write_out(
                out,
                into_handle(weida_nats_header_block::new(headers.clone())),
            );
        };
        Ok(1)
    })
}

/// `Message::status`: the `NATS/1.0` status the header block carried, or -1
/// for none (and for NULL).
///
/// # Safety
///
/// `m` is NULL or a live message.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_message_status(m: *const weida_nats_message) -> c_int {
    // SAFETY: forwarded from this function's contract.
    guard_or(-1, || {
        unsafe { borrow(m) }.map_or(-1, |m| m.message.status().map_or(-1, c_int::from))
    })
}

/// `Message::is_no_responders`: 1 when this is the no-responder answer to a
/// request (a 503 status), 0 otherwise and for NULL.
///
/// # Safety
///
/// `m` is NULL or a live message.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_message_is_no_responders(
    m: *const weida_nats_message,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || {
        unsafe { borrow(m) }.map_or(0, |m| c_int::from(m.message.is_no_responders()))
    })
}

/// Releases a message. NULL does nothing.
///
/// # Safety
///
/// `m` is NULL or a live message, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_message_drop(m: *mut weida_nats_message) {
    // SAFETY: forwarded from this function's contract.
    guard_void(|| drop(unsafe { release(m) }));
}

/// The header block of a message (`OwnedHeaders`), read only: a copy, so it
/// pins nothing.
pub struct weida_nats_header_block {
    headers: OwnedHeaders,
    description: Option<CText>,
    entries: Vec<(CText, CText)>,
}

impl weida_nats_header_block {
    fn new(headers: OwnedHeaders) -> weida_nats_header_block {
        weida_nats_header_block {
            description: headers.description.as_deref().map(CText::new),
            entries: headers
                .entries()
                .map(|(name, value)| (CText::new(name), CText::new(value)))
                .collect(),
            headers,
        }
    }
}

/// `OwnedHeaders::status`: the `NATS/1.0` status after the version, or -1
/// for none (and for NULL).
///
/// # Safety
///
/// `h` is NULL or a live block.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_header_block_status(
    h: *const weida_nats_header_block,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    guard_or(-1, || {
        unsafe { borrow(h) }.map_or(-1, |h| h.headers.status.map_or(-1, c_int::from))
    })
}

/// `OwnedHeaders::description`: the text after the status (R7 string
/// getter); NULL when there is none.
///
/// # Safety
///
/// `h` is NULL or a live block; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_header_block_description(
    h: *const weida_nats_header_block,
    len_out: *mut usize,
) -> *const c_char {
    guard_ptr(|| {
        // SAFETY: forwarded from this function's contract.
        let Ok(h) = (unsafe { borrow(h) }) else {
            return std::ptr::null();
        };
        // SAFETY: forwarded from this function's contract; the text lives as
        // long as the handle.
        unsafe { text_out(h.description.as_ref(), len_out) }
    })
}

/// `OwnedHeaders::len`: how many entries the block holds, duplicates counted
/// separately; 0 for NULL. A block with a status and no entries is the
/// ordinary shape of a no-responder message (`OwnedHeaders::is_empty` is
/// `len == 0`).
///
/// # Safety
///
/// `h` is NULL or a live block.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_header_block_len(h: *const weida_nats_header_block) -> usize {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || unsafe { borrow(h) }.map_or(0, |h| h.entries.len()))
}

/// The name of the `index`th entry (`OwnedHeaders::entries`, in order,
/// duplicates kept; R7 string getter); NULL past the end.
///
/// # Safety
///
/// `h` is NULL or a live block; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_header_block_name_at(
    h: *const weida_nats_header_block,
    index: usize,
    len_out: *mut usize,
) -> *const c_char {
    guard_ptr(|| {
        // SAFETY: forwarded from this function's contract.
        let Ok(h) = (unsafe { borrow(h) }) else {
            return std::ptr::null();
        };
        // SAFETY: forwarded from this function's contract; the text lives as
        // long as the handle.
        unsafe { text_out(h.entries.get(index).map(|(name, _)| name), len_out) }
    })
}

/// The value of the `index`th entry (R7 string getter); NULL past the end.
///
/// # Safety
///
/// `h` is NULL or a live block; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_header_block_value_at(
    h: *const weida_nats_header_block,
    index: usize,
    len_out: *mut usize,
) -> *const c_char {
    guard_ptr(|| {
        // SAFETY: forwarded from this function's contract.
        let Ok(h) = (unsafe { borrow(h) }) else {
            return std::ptr::null();
        };
        // SAFETY: forwarded from this function's contract; the text lives as
        // long as the handle.
        unsafe { text_out(h.entries.get(index).map(|(_, value)| value), len_out) }
    })
}

/// The first entry `name` selects (`OwnedHeaders::get`, or with `ignore_case`
/// non-zero `OwnedHeaders::get_ignore_ascii_case`): 1 and its index in
/// `*out`, 0 when there is none. Exactly, the case of the name is
/// significant; the first of a repeated name wins. Read the value with
/// `weida_nats_header_block_value_at`.
///
/// # Safety
///
/// `h` is NULL or a live block; `name` is NULL or a NUL-terminated string;
/// `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_header_block_find(
    h: *const weida_nats_header_block,
    name: *const c_char,
    ignore_case: c_int,
    out: *mut usize,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let (h, name) = unsafe { (borrow(h)?, cstr(name)?) };
        let at = h.headers.entries().position(|(stored, _)| {
            if ignore_case == 0 {
                stored == name
            } else {
                stored.eq_ignore_ascii_case(name)
            }
        });
        let Some(at) = at else {
            return Ok(0);
        };
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, at) };
        Ok(1)
    })
}

/// Releases a header block. NULL does nothing.
///
/// # Safety
///
/// `h` is NULL or a live block, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_header_block_drop(h: *mut weida_nats_header_block) {
    // SAFETY: forwarded from this function's contract.
    guard_void(|| drop(unsafe { release(h) }));
}

/// A header block under construction (`OwnedHeaders`), for
/// `weida_nats_connection_publish_with`, which copies it: it may be changed
/// and published again.
pub struct weida_nats_headers {
    value: Mutex<OwnedHeaders>,
}

impl Builder for weida_nats_headers {
    type Value = OwnedHeaders;
    fn cell(&self) -> &Mutex<OwnedHeaders> {
        &self.value
    }
}

/// Creates an empty block (`OwnedHeaders::new`). Release the result with
/// `weida_nats_headers_drop`.
///
/// # Safety
///
/// `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_headers_new(out: *mut *mut weida_nats_headers) -> c_int {
    create(
        out,
        weida_nats_headers {
            value: Mutex::new(OwnedHeaders::new()),
        },
    )
}

/// Sets `OwnedHeaders::status`, the three-digit status after `NATS/1.0`, or
/// none for a negative value (R7). A value above 999, which three digits
/// cannot write, is `-WEIDA_NATS_EINVAL` and leaves the block as it was.
///
/// # Safety
///
/// `h` is NULL or a live block.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_headers_set_status(
    h: *const weida_nats_headers,
    v: i64,
) -> c_int {
    guard(|| {
        // `OwnedHeaders::status` is a `u16` the codec refuses above 999 only
        // when the block is encoded (`EncodeError::HeaderStatusOutOfRange`);
        // this function refuses it at the argument, as it is documented to.
        let status = match optional(v) {
            None => None,
            Some(v) => Some(
                u16::try_from(v)
                    .ok()
                    .filter(|status| *status <= 999)
                    .ok_or_else(weida_c_core::value::out_of_range)?,
            ),
        };
        // SAFETY: forwarded from this function's contract.
        match unsafe { update(h, |x| x.status = status) } {
            0 => Ok(0),
            code => Err(code),
        }
    })
}

/// Sets `OwnedHeaders::description`, the text after the status; NULL clears
/// it. A description without a status is refused when it is published.
///
/// # Safety
///
/// `h` is NULL or a live block; `v` is NULL or a NUL-terminated string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_headers_set_description(
    h: *const weida_nats_headers,
    v: *const c_char,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let v = unsafe { weida_c_core::value::optional_str(v) }?;
        // SAFETY: forwarded from this function's contract.
        match unsafe { update(h, |x| x.description = v) } {
            0 => Ok(0),
            code => Err(code),
        }
    })
}

/// `OwnedHeaders::push`: appends the entry `name: value`, keeping its case
/// and its position; a repeated name is a second entry. A byte the block
/// cannot carry is `-WEIDA_NATS_EENCODE` when the block is published.
///
/// # Safety
///
/// `h` is NULL or a live block; `name` and `value` are NULL or
/// NUL-terminated strings.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_headers_push(
    h: *const weida_nats_headers,
    name: *const c_char,
    value: *const c_char,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let (name, value) = unsafe { (cstr(name)?, cstr(value)?) };
        // SAFETY: forwarded from this function's contract.
        match unsafe { update(h, |x| x.push(name, value)) } {
            0 => Ok(0),
            code => Err(code),
        }
    })
}

/// `OwnedHeaders::len`: how many entries the block holds; 0 for NULL
/// (`OwnedHeaders::is_empty` is `len == 0`).
///
/// # Safety
///
/// `h` is NULL or a live block.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_headers_len(h: *const weida_nats_headers) -> usize {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || unsafe { borrow(h) }.map_or(0, |h| h.get().len()))
}

/// Releases a block. NULL does nothing.
///
/// # Safety
///
/// `h` is NULL or a live block, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_headers_drop(h: *mut weida_nats_headers) {
    // SAFETY: forwarded from this function's contract.
    guard_void(|| drop(unsafe { release(h) }));
}

/// The replies of a scatter-gather request (`request_many`), read only: what
/// arrived inside the window, in arrival order, which may be none.
pub struct weida_nats_replies {
    messages: Vec<Arc<weida_nats_message>>,
}

impl weida_nats_replies {
    pub(crate) fn new(messages: Vec<Message>) -> weida_nats_replies {
        weida_nats_replies {
            messages: messages
                .into_iter()
                .map(|m| Arc::new(weida_nats_message::new(m)))
                .collect(),
        }
    }
}

/// How many replies arrived; 0 for NULL.
///
/// # Safety
///
/// `r` is NULL or live replies.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_replies_len(r: *const weida_nats_replies) -> usize {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || unsafe { borrow(r) }.map_or(0, |r| r.messages.len()))
}

/// The `index`th reply as a message handle that shares the reply: release it
/// with `weida_nats_message_drop`. `-WEIDA_NATS_EINVAL` past the end.
///
/// # Safety
///
/// `r` is NULL or live replies; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_replies_at(
    r: *const weida_nats_replies,
    index: usize,
    out: *mut *mut weida_nats_message,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let r = unsafe { borrow(r) }?;
        let Some(message) = r.messages.get(index) else {
            return Err(weida_c_core::value::out_of_range());
        };
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, share(Arc::clone(message))) };
        Ok(0)
    })
}

/// Releases replies. NULL does nothing; messages taken from them stay valid.
///
/// # Safety
///
/// `r` is NULL or live replies, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_replies_drop(r: *mut weida_nats_replies) {
    // SAFETY: forwarded from this function's contract.
    guard_void(|| drop(unsafe { release(r) }));
}

/// The owned headers a publish takes, copied from the handle (NULL is none).
pub(crate) fn headers_in(h: *const weida_nats_headers) -> Result<Option<OwnedHeaders>, c_int> {
    if h.is_null() {
        return Ok(None);
    }
    // SAFETY: a non-NULL pointer is a live handle by the caller's contract.
    Ok(Some(unsafe { borrow(h) }?.get()))
}

/// Records a Rust failure and returns its code, for callers outside this
/// module that hold no `fail`.
#[allow(dead_code)]
pub(crate) fn failed(e: weida_nats_rs::Error) -> c_int {
    fail(e)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::machinery::WEIDA_NATS_EINVAL;
    use bytes::Bytes;
    use std::ffi::CStr;

    fn message() -> *mut weida_nats_message {
        let mut headers = OwnedHeaders::new();
        headers.status = Some(100);
        headers.description = Some("Idle Heartbeat".into());
        headers.push("Link", "a");
        headers.push("link", "b");
        headers.push("k", "Link");
        into_handle(weida_nats_message::new(Message {
            subject: Bytes::from_static(b"orders.created"),
            sid: 7,
            reply_to: Some(Bytes::from_static(b"_INBOX.x.1")),
            headers: Some(headers),
            payload: Bytes::from_static(b"a\r\nb"),
        }))
    }

    fn text(ptr: *const c_char, len: usize) -> Option<Vec<u8>> {
        if ptr.is_null() {
            return None;
        }
        // SAFETY: a getter's non-NULL result points to `len` bytes.
        Some(unsafe { std::slice::from_raw_parts(ptr.cast::<u8>(), len) }.to_vec())
    }

    #[test]
    fn a_message_reads_back_through_its_getters() {
        let m = message();
        let (mut len, mut sid) = (0usize, 0u64);
        // SAFETY: a live message and writable out-parameters.
        unsafe {
            let subject = weida_nats_message_subject(m, &mut len);
            assert_eq!(text(subject, len).as_deref(), Some(&b"orders.created"[..]));
            assert_eq!(weida_nats_message_sid(m, &mut sid), 0);
            assert_eq!(sid, 7);
            let reply = weida_nats_message_reply_to(m, &mut len);
            assert_eq!(text(reply, len).as_deref(), Some(&b"_INBOX.x.1"[..]));
            let payload = weida_nats_message_payload(m, &mut len);
            assert_eq!(std::slice::from_raw_parts(payload, len), b"a\r\nb");
            assert_eq!(weida_nats_message_status(m), 100);
            assert_eq!(weida_nats_message_is_no_responders(m), 0);
            weida_nats_message_drop(m);
        }
    }

    #[test]
    fn a_message_without_a_reply_or_headers_says_so_and_an_empty_payload_is_not_null() {
        let m = into_handle(weida_nats_message::new(Message::default()));
        let mut len = 9usize;
        let mut headers = std::ptr::null_mut();
        // SAFETY: a live message and writable out-parameters.
        unsafe {
            assert!(weida_nats_message_reply_to(m, &mut len).is_null());
            let payload = weida_nats_message_payload(m, &mut len);
            assert!(!payload.is_null());
            assert_eq!(len, 0);
            assert_eq!(weida_nats_message_headers(m, &mut headers), 0);
            assert!(headers.is_null());
            assert_eq!(weida_nats_message_status(m), -1);
            assert!(weida_nats_message_subject(std::ptr::null(), &mut len).is_null());
            weida_nats_message_drop(m);
        }
    }

    #[test]
    fn a_no_responder_message_is_a_503_with_no_entries() {
        let mut headers = OwnedHeaders::new();
        headers.status = Some(503);
        let m = into_handle(weida_nats_message::new(Message {
            headers: Some(headers),
            ..Message::default()
        }));
        let mut block = std::ptr::null_mut();
        // SAFETY: a live message and a writable out-parameter.
        unsafe {
            assert_eq!(weida_nats_message_is_no_responders(m), 1);
            assert_eq!(weida_nats_message_headers(m, &mut block), 1);
            assert_eq!(weida_nats_header_block_status(block), 503);
            assert_eq!(weida_nats_header_block_len(block), 0);
            weida_nats_header_block_drop(block);
            weida_nats_message_drop(m);
        }
    }

    #[test]
    fn a_header_block_keeps_order_duplicates_and_case() {
        let m = message();
        let mut block = std::ptr::null_mut();
        let mut len = 0usize;
        // SAFETY: a live message, a live block and writable out-parameters.
        unsafe {
            assert_eq!(weida_nats_message_headers(m, &mut block), 1);
            assert_eq!(weida_nats_header_block_status(block), 100);
            let description = weida_nats_header_block_description(block, &mut len);
            assert_eq!(
                text(description, len).as_deref(),
                Some(&b"Idle Heartbeat"[..])
            );
            assert_eq!(weida_nats_header_block_len(block), 3);
            let pairs: Vec<_> = (0..3)
                .map(|i| {
                    let name = weida_nats_header_block_name_at(block, i, &mut len);
                    let name = text(name, len).expect("a name");
                    let value = weida_nats_header_block_value_at(block, i, &mut len);
                    (name, text(value, len).expect("a value"))
                })
                .collect();
            assert_eq!(
                pairs,
                [
                    (b"Link".to_vec(), b"a".to_vec()),
                    (b"link".to_vec(), b"b".to_vec()),
                    (b"k".to_vec(), b"Link".to_vec()),
                ]
            );
            assert!(weida_nats_header_block_name_at(block, 3, &mut len).is_null());

            // Exactly, the case is significant; ignoring it the first wins.
            let mut at = 99usize;
            let find = |name: &CStr, ignore, at: &mut usize| {
                weida_nats_header_block_find(block, name.as_ptr(), ignore, at)
            };
            assert_eq!((find(c"link", 0, &mut at), at), (1, 1));
            assert_eq!((find(c"LINK", 0, &mut at), at), (0, 1));
            assert_eq!((find(c"LINK", 1, &mut at), at), (1, 0));
            assert_eq!((find(c"k", 1, &mut at), at), (1, 2));
            assert_eq!(
                weida_nats_header_block_find(block, std::ptr::null(), 0, &mut at),
                -WEIDA_NATS_EINVAL
            );
            weida_nats_header_block_drop(block);
            weida_nats_message_drop(m);
        }
    }

    #[test]
    fn a_builder_collects_entries_and_a_status_for_a_publish() {
        let mut h = std::ptr::null_mut();
        // SAFETY: a live block, NUL-terminated strings and a writable
        // out-parameter.
        unsafe {
            assert_eq!(weida_nats_headers_new(&mut h), 0);
            assert_eq!(
                weida_nats_headers_push(h, c"Nats-Msg-Id".as_ptr(), c"7".as_ptr()),
                0
            );
            assert_eq!(weida_nats_headers_push(h, c"x".as_ptr(), c"y".as_ptr()), 0);
            assert_eq!(weida_nats_headers_len(h), 2);
            assert_eq!(weida_nats_headers_set_status(h, 503), 0);
            assert_eq!(weida_nats_headers_set_description(h, c"gone".as_ptr()), 0);
            let copy = headers_in(h).expect("live").expect("some");
            assert_eq!(copy.status, Some(503));
            assert_eq!(copy.description.as_deref(), Some("gone"));
            assert_eq!(copy.get("Nats-Msg-Id"), Some("7"));
            assert_eq!(weida_nats_headers_set_status(h, -1), 0);
            assert_eq!(headers_in(h).expect("live").expect("some").status, None);
            // The documented range: 0 to 999, the three digits of the line.
            for status in [0, 100, 999] {
                assert_eq!(weida_nats_headers_set_status(h, status), 0);
                let block = headers_in(h).expect("live").expect("some");
                assert_eq!(block.status, Some(u16::try_from(status).expect("u16")));
            }
            // Above it is refused, whether or not a u16 holds it, and the
            // block keeps the status it had.
            for status in [1000, 65_535, 100_000] {
                assert_eq!(
                    weida_nats_headers_set_status(h, status),
                    -WEIDA_NATS_EINVAL,
                    "{status}"
                );
                assert_eq!(
                    headers_in(h).expect("live").expect("some").status,
                    Some(999)
                );
            }
            assert!(headers_in(std::ptr::null()).expect("none").is_none());
            weida_nats_headers_drop(h);
        }
    }

    #[test]
    fn replies_hand_out_shared_messages_and_refuse_past_the_end() {
        let replies = into_handle(weida_nats_replies::new(vec![
            Message {
                payload: Bytes::from_static(b"one"),
                ..Message::default()
            },
            Message {
                payload: Bytes::from_static(b"two"),
                ..Message::default()
            },
        ]));
        let (mut first, mut len) = (std::ptr::null_mut(), 0usize);
        // SAFETY: live replies and writable out-parameters.
        unsafe {
            assert_eq!(weida_nats_replies_len(replies), 2);
            assert_eq!(weida_nats_replies_at(replies, 1, &mut first), 0);
            weida_nats_replies_drop(replies);
            // The message outlives the list it was taken from.
            let payload = weida_nats_message_payload(first, &mut len);
            assert_eq!(std::slice::from_raw_parts(payload, len), b"two");
            weida_nats_message_drop(first);
        }
    }
}
