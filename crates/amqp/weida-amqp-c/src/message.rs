//! Messages: the sections of Part 3 §3.2 as a builder, the delivery that
//! carries one, and the bytes both turn into (docs/c/amqp.md, "Messages";
//! R7).
//!
//! The Rust `Message` borrows its strings and values from the buffer it was
//! decoded from or the caller's own. A C caller has neither, so
//! `weida_amqp_message` owns the sections: it is built with scalar setters
//! for the header, the properties and the application properties, a body as
//! bytes (`data` sections) or as an AMQP value the caller encoded, and
//! annotations as encoded maps. The same handle reads a message back:
//! `weida_amqp_delivery_message` decodes a received delivery into one, and
//! every setter has its getter. Whatever is richer than that (a body value
//! that is a map, a list, ...) is the caller's to encode: the library
//! decodes it, checks that it is one well-formed value, and carries the
//! bytes (`OwnedValue`), so nothing is lost and nothing is interpreted.
//!
//! Two refusals, both `-WEIDA_AMQP_ECONFIGURATION` with the reason in the
//! message: an annotation section or the footer that is not a map (Part 3
//! §3.2.2, §3.2.3, §3.2.9), and an application property whose value is a
//! map, a list, an array or a described type (Part 3 §3.2.5; the Rust
//! decoder tolerates them, the builder does not write them).

use std::ffi::{c_char, c_int};
use std::sync::Mutex;

use weida_amqp_codec::message::{Body, Header, Message, MessageId, Properties};
use weida_amqp_codec::{DecodeError, Limits, Value};
use weida_amqp_rs::{Delivery, Error, OwnedValue, Sent};
use weida_c_core::value::{Builder, create, optional, optional_bytes, optional_str, update};
use weida_c_core::{
    borrow, bytes, cstr, guard, guard_or, guard_ptr, guard_void, into_handle, out_ptr, release,
    write_out,
};

use crate::error::fail;
use crate::texts::Texts;
use crate::values::{
    WEIDA_AMQP_BODY_DATA, WEIDA_AMQP_BODY_EMPTY, WEIDA_AMQP_BODY_SEQUENCE, WEIDA_AMQP_BODY_VALUE,
    WEIDA_AMQP_MESSAGE_ID_BINARY, WEIDA_AMQP_MESSAGE_ID_STRING, WEIDA_AMQP_MESSAGE_ID_ULONG,
    WEIDA_AMQP_MESSAGE_ID_UUID,
};

/// The kind of a value, a `WEIDA_AMQP_VALUE_*` constant.
pub(crate) fn value_kind(value: &Value<'_>) -> c_int {
    match value {
        Value::Null => 0,
        Value::Boolean(_) => 1,
        Value::Ubyte(_) => 2,
        Value::Ushort(_) => 3,
        Value::Uint(_) => 4,
        Value::Ulong(_) => 5,
        Value::Byte(_) => 6,
        Value::Short(_) => 7,
        Value::Int(_) => 8,
        Value::Long(_) => 9,
        Value::Float(_) => 10,
        Value::Double(_) => 11,
        Value::Decimal32(_) => 12,
        Value::Decimal64(_) => 13,
        Value::Decimal128(_) => 14,
        Value::Char(_) => 15,
        Value::Timestamp(_) => 16,
        Value::Uuid(_) => 17,
        Value::Binary(_) => 18,
        Value::String(_) => 19,
        Value::Symbol(_) => 20,
        Value::List(_) => 21,
        Value::Map(_) => 22,
        Value::Array(_) => 23,
        Value::Described(_) => 24,
    }
}

/// The kind of a message or correlation identifier, a
/// `WEIDA_AMQP_MESSAGE_ID_*` constant.
pub(crate) fn message_id_kind(id: &MessageId<'_>) -> c_int {
    match id {
        MessageId::Ulong(_) => WEIDA_AMQP_MESSAGE_ID_ULONG,
        MessageId::Uuid(_) => WEIDA_AMQP_MESSAGE_ID_UUID,
        MessageId::Binary(_) => WEIDA_AMQP_MESSAGE_ID_BINARY,
        MessageId::String(_) => WEIDA_AMQP_MESSAGE_ID_STRING,
    }
}

/// `message-id` or `correlation-id`, owned.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum Id {
    Ulong(u64),
    Uuid([u8; 16]),
    Binary(Vec<u8>),
    String(String),
}

impl Id {
    fn of(id: &MessageId<'_>) -> Id {
        match id {
            MessageId::Ulong(v) => Id::Ulong(*v),
            MessageId::Uuid(v) => Id::Uuid(*v),
            MessageId::Binary(v) => Id::Binary(v.to_vec()),
            MessageId::String(v) => Id::String((*v).to_owned()),
        }
    }

    fn borrowed(&self) -> MessageId<'_> {
        match self {
            Id::Ulong(v) => MessageId::Ulong(*v),
            Id::Uuid(v) => MessageId::Uuid(*v),
            Id::Binary(v) => MessageId::Binary(v),
            Id::String(v) => MessageId::String(v),
        }
    }
}

/// `properties`, owned.
#[derive(Clone, Debug, Default, PartialEq)]
pub(crate) struct Props {
    message_id: Option<Id>,
    user_id: Option<Vec<u8>>,
    to: Option<String>,
    subject: Option<String>,
    reply_to: Option<String>,
    correlation_id: Option<Id>,
    content_type: Option<String>,
    content_encoding: Option<String>,
    absolute_expiry_time: Option<i64>,
    creation_time: Option<i64>,
    group_id: Option<String>,
    group_sequence: Option<u32>,
    reply_to_group_id: Option<String>,
}

/// The body, owned.
#[derive(Clone, Debug, Default, PartialEq)]
pub(crate) enum OwnedBody {
    #[default]
    Empty,
    Data(Vec<Vec<u8>>),
    Sequence(Vec<OwnedValue>),
    Value(OwnedValue),
}

/// A message, owned section by section (`Message` with nothing borrowed).
#[derive(Clone, Debug, Default, PartialEq)]
pub struct OwnedMessage {
    header: Option<Header>,
    delivery_annotations: Option<OwnedValue>,
    message_annotations: Option<OwnedValue>,
    properties: Option<Props>,
    application_properties: Option<Vec<(String, OwnedValue)>>,
    body: OwnedBody,
    footer: Option<OwnedValue>,
}

fn keep(value: &Value<'_>) -> Result<OwnedValue, Error> {
    Ok(OwnedValue::new(value)?)
}

fn keep_map(value: &Value<'_>) -> Result<OwnedValue, Error> {
    match value {
        Value::Map(_) => keep(value),
        other => Err(Error::Decode(DecodeError::WrongType {
            field: "annotations",
            code: other.canonical_code(),
        })),
    }
}

impl OwnedMessage {
    pub(crate) fn from_message(message: &Message<'_>) -> Result<OwnedMessage, Error> {
        let properties = message.properties.as_ref().map(|p| Props {
            message_id: p.message_id.as_ref().map(Id::of),
            user_id: p.user_id.map(<[u8]>::to_vec),
            to: p.to.map(str::to_owned),
            subject: p.subject.map(str::to_owned),
            reply_to: p.reply_to.map(str::to_owned),
            correlation_id: p.correlation_id.as_ref().map(Id::of),
            content_type: p.content_type.map(str::to_owned),
            content_encoding: p.content_encoding.map(str::to_owned),
            absolute_expiry_time: p.absolute_expiry_time,
            creation_time: p.creation_time,
            group_id: p.group_id.map(str::to_owned),
            group_sequence: p.group_sequence,
            reply_to_group_id: p.reply_to_group_id.map(str::to_owned),
        });
        let application_properties = match &message.application_properties {
            None => None,
            Some(Value::Map(entries)) => {
                let mut owned = Vec::with_capacity(entries.len());
                for (key, value) in entries {
                    let Value::String(key) = key else {
                        return Err(Error::Decode(DecodeError::WrongType {
                            field: "application-properties key",
                            code: key.canonical_code(),
                        }));
                    };
                    owned.push(((*key).to_owned(), keep(value)?));
                }
                Some(owned)
            }
            Some(other) => {
                return Err(Error::Decode(DecodeError::WrongType {
                    field: "application-properties",
                    code: other.canonical_code(),
                }));
            }
        };
        Ok(OwnedMessage {
            header: message.header,
            delivery_annotations: message
                .delivery_annotations
                .as_ref()
                .map(keep_map)
                .transpose()?,
            message_annotations: message
                .message_annotations
                .as_ref()
                .map(keep_map)
                .transpose()?,
            properties,
            application_properties,
            body: match &message.body {
                Body::Empty => OwnedBody::Empty,
                Body::Data(sections) => {
                    OwnedBody::Data(sections.iter().map(|s| s.to_vec()).collect())
                }
                Body::Sequence(items) => {
                    OwnedBody::Sequence(items.iter().map(keep).collect::<Result<_, _>>()?)
                }
                Body::Value(value) => OwnedBody::Value(keep(value)?),
            },
            footer: message.footer.as_ref().map(keep_map).transpose()?,
        })
    }

    /// The borrowed message the Rust library takes.
    pub(crate) fn to_message(&self) -> Message<'_> {
        Message {
            header: self.header,
            delivery_annotations: self.delivery_annotations.as_ref().map(OwnedValue::value),
            message_annotations: self.message_annotations.as_ref().map(OwnedValue::value),
            properties: self.properties.as_ref().map(|p| Properties {
                message_id: p.message_id.as_ref().map(Id::borrowed),
                user_id: p.user_id.as_deref(),
                to: p.to.as_deref(),
                subject: p.subject.as_deref(),
                reply_to: p.reply_to.as_deref(),
                correlation_id: p.correlation_id.as_ref().map(Id::borrowed),
                content_type: p.content_type.as_deref(),
                content_encoding: p.content_encoding.as_deref(),
                absolute_expiry_time: p.absolute_expiry_time,
                creation_time: p.creation_time,
                group_id: p.group_id.as_deref(),
                group_sequence: p.group_sequence,
                reply_to_group_id: p.reply_to_group_id.as_deref(),
            }),
            application_properties: self.application_properties.as_ref().map(|entries| {
                Value::Map(
                    entries
                        .iter()
                        .map(|(key, value)| (Value::String(key), value.value()))
                        .collect(),
                )
            }),
            body: match &self.body {
                OwnedBody::Empty => Body::Empty,
                OwnedBody::Data(sections) => {
                    Body::Data(sections.iter().map(Vec::as_slice).collect())
                }
                OwnedBody::Sequence(items) => {
                    Body::Sequence(items.iter().map(OwnedValue::value).collect())
                }
                OwnedBody::Value(value) => Body::Value(value.value()),
            },
            footer: self.footer.as_ref().map(OwnedValue::value),
        }
    }

    pub(crate) fn encode(&self) -> Result<Vec<u8>, Error> {
        let mut out = Vec::new();
        self.to_message().encode(&mut out)?;
        Ok(out)
    }

    fn props(&self) -> Option<&Props> {
        self.properties.as_ref()
    }

    fn props_mut(&mut self) -> &mut Props {
        self.properties.get_or_insert_with(Props::default)
    }

    fn header_mut(&mut self) -> &mut Header {
        self.header.get_or_insert_with(Header::default)
    }
}

/// A message under construction, or read back: every section as owned
/// values (`Message` with nothing borrowed). A setter changes the message, a
/// getter reads it; a string or byte run a getter returns is valid until the
/// message is dropped, whatever is set in between (R7). Send it with
/// `weida_amqp_link_send` or encode it with `weida_amqp_message_encode`.
pub struct weida_amqp_message {
    value: Mutex<OwnedMessage>,
    texts: Texts,
}

impl Builder for weida_amqp_message {
    type Value = OwnedMessage;
    fn cell(&self) -> &Mutex<OwnedMessage> {
        &self.value
    }
}

impl weida_amqp_message {
    pub(crate) fn new(value: OwnedMessage) -> weida_amqp_message {
        weida_amqp_message {
            value: Mutex::new(value),
            texts: Texts::default(),
        }
    }

    fn read<R>(&self, f: impl FnOnce(&OwnedMessage) -> R) -> R {
        f(&self.value.lock().unwrap_or_else(|e| e.into_inner()))
    }

    /// # Safety
    ///
    /// `len_out` is NULL or writable.
    unsafe fn text(
        &self,
        len_out: *mut usize,
        pick: impl FnOnce(&OwnedMessage) -> Option<Vec<u8>>,
    ) -> *const c_char {
        let picked = self.read(pick);
        // SAFETY: forwarded from this function's contract.
        unsafe { self.texts.opt(picked.as_deref(), len_out) }
    }
}

/// An encoded value of a property: one well-formed AMQP value that is not a
/// map, a list, an array or a described type (Part 3 §3.2.5).
fn simple(bytes: &[u8]) -> Result<OwnedValue, c_int> {
    let value = OwnedValue::try_from_bytes(bytes.to_vec()).map_err(|e| fail(Error::Decode(e)))?;
    match value.value() {
        Value::List(_) | Value::Map(_) | Value::Array(_) | Value::Described(_) => {
            Err(fail(Error::Configuration(
                "an application property is a simple value: a map, list, array or described \
                 type is refused (Part 3 §3.2.5)"
                    .into(),
            )))
        }
        _ => Ok(value),
    }
}

/// An encoded value: one well-formed AMQP value.
fn any(bytes: &[u8]) -> Result<OwnedValue, c_int> {
    OwnedValue::try_from_bytes(bytes.to_vec()).map_err(|e| fail(Error::Decode(e)))
}

/// An encoded annotation section or footer: one well-formed map.
fn map(bytes: &[u8]) -> Result<OwnedValue, c_int> {
    let value = any(bytes)?;
    match value.value() {
        Value::Map(_) => Ok(value),
        _ => Err(fail(Error::Configuration(
            "annotations and the footer are maps (Part 3 §3.2.2, §3.2.3, §3.2.9)".into(),
        ))),
    }
}

/// Encodes one value for a property setter.
fn encoded(value: &Value<'_>) -> Result<OwnedValue, c_int> {
    OwnedValue::new(value).map_err(|e| fail(Error::Encode(e)))
}

/// Creates an empty message: no header, no properties, no body. Release the
/// result with `weida_amqp_message_drop`.
///
/// # Safety
///
/// `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_message_new(out: *mut *mut weida_amqp_message) -> c_int {
    create(out, weida_amqp_message::new(OwnedMessage::default()))
}

/// Creates a message whose body is one `data` section holding `data`
/// (`Message::data`), copied now.
///
/// # Safety
///
/// `data` is NULL (only with `len == 0`) or `len` readable bytes; `out` is
/// NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_message_new_data(
    data: *const u8,
    len: usize,
    out: *mut *mut weida_amqp_message,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let data = unsafe { bytes(data, len) }?.to_vec();
        let value = OwnedMessage {
            body: OwnedBody::Data(vec![data]),
            ..OwnedMessage::default()
        };
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, into_handle(weida_amqp_message::new(value))) };
        Ok(0)
    })
}

/// Creates a message whose body is one `amqp-value` section holding the
/// value `encoded` of the `len` bytes the caller encoded (`Message::value`).
/// The bytes are validated: one well-formed AMQP value, else
/// `-WEIDA_AMQP_EDECODE`.
///
/// # Safety
///
/// `encoded` is NULL (only with `len == 0`) or `len` readable bytes; `out`
/// is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_message_new_value(
    encoded: *const u8,
    len: usize,
    out: *mut *mut weida_amqp_message,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let value = any(unsafe { bytes(encoded, len) }?)?;
        let value = OwnedMessage {
            body: OwnedBody::Value(value),
            ..OwnedMessage::default()
        };
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, into_handle(weida_amqp_message::new(value))) };
        Ok(0)
    })
}

/// Decodes the `len` bytes at `data` as an annotated message
/// (`Message::decode`, with `Limits::BODY`) into a new message. A payload
/// that does not decode is `-WEIDA_AMQP_EDECODE`; a section the handle
/// cannot hold (an application-properties key that is not a string, an
/// annotation that is not a map) is the same.
///
/// `bare_offset_out`, `bare_len_out` and `used_out` (each NULL allowed)
/// receive where the bare message (`properties`, `application-properties`
/// and the body, exactly as they arrived: what a signature covers) lies in
/// `data`, and how many bytes the whole message occupied.
///
/// # Safety
///
/// `data` is NULL (only with `len == 0`) or `len` readable bytes; `out` and
/// the other outputs are NULL (where allowed) or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_message_decode(
    data: *const u8,
    len: usize,
    out: *mut *mut weida_amqp_message,
    bare_offset_out: *mut usize,
    bare_len_out: *mut usize,
    used_out: *mut usize,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let data = unsafe { bytes(data, len) }?;
        // SAFETY: forwarded from this function's contract.
        let message = unsafe { decode_into(data, bare_offset_out, bare_len_out, used_out) }?;
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, into_handle(message)) };
        Ok(0)
    })
}

/// Decodes `data`, and writes the offsets only when it decoded.
///
/// # Safety
///
/// The outputs are NULL or writable.
unsafe fn decode_into(
    data: &[u8],
    bare_offset_out: *mut usize,
    bare_len_out: *mut usize,
    used_out: *mut usize,
) -> Result<weida_amqp_message, c_int> {
    let decoded = Message::decode(data, Limits::BODY).map_err(|e| fail(Error::Decode(e)))?;
    let owned = OwnedMessage::from_message(&decoded.message).map_err(fail)?;
    let offset = if decoded.bare.is_empty() {
        0
    } else {
        decoded.bare.as_ptr() as usize - data.as_ptr() as usize
    };
    for (out, value) in [
        (bare_offset_out, offset),
        (bare_len_out, decoded.bare.len()),
        (used_out, decoded.used),
    ] {
        if !out.is_null() {
            // SAFETY: by this function's contract a non-NULL output is
            // writable.
            unsafe { out.write(value) };
        }
    }
    Ok(weida_amqp_message::new(owned))
}

/// Copies a message: a new handle with the same sections, which changes
/// independently. Release the result with `weida_amqp_message_drop`.
///
/// # Safety
///
/// `m` is NULL or a live message; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_message_copy(
    m: *const weida_amqp_message,
    out: *mut *mut weida_amqp_message,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let m = unsafe { borrow(m) }?;
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, into_handle(weida_amqp_message::new(m.get()))) };
        Ok(0)
    })
}

/// Encodes the message's sections in the order of Part 3 §3.2
/// (`Message::encode`): the payload `weida_amqp_link_send_payload` sends and
/// `weida_amqp_message_decode` reads. Fails with `-WEIDA_AMQP_EENCODE` for
/// a message that cannot be encoded. Release the result with
/// `weida_amqp_bytes_drop`.
///
/// # Safety
///
/// `m` is NULL or a live message; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_message_encode(
    m: *const weida_amqp_message,
    out: *mut *mut weida_amqp_bytes,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let m = unsafe { borrow(m) }?;
        let payload = m.get().encode().map_err(fail)?;
        // SAFETY: `out` passed `out_ptr`.
        unsafe {
            write_out(
                out,
                into_handle(weida_amqp_bytes {
                    data: payload.into(),
                }),
            )
        };
        Ok(0)
    })
}

/// Releases a message. NULL does nothing.
///
/// # Safety
///
/// `m` is NULL or a live message, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_message_drop(m: *mut weida_amqp_message) {
    // SAFETY: forwarded from this function's contract.
    guard_void(|| drop(unsafe { release(m) }));
}

/// A run of bytes a call hands out (an encoded message): read only.
pub struct weida_amqp_bytes {
    pub(crate) data: Box<[u8]>,
}

/// The bytes; `len_out` (NULL allowed) receives their count. Valid until the
/// handle is dropped; NULL for NULL.
///
/// # Safety
///
/// `b` is NULL or live bytes; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_bytes_data(
    b: *const weida_amqp_bytes,
    len_out: *mut usize,
) -> *const u8 {
    guard_ptr(|| {
        // SAFETY: forwarded from this function's contract.
        let Ok(b) = (unsafe { borrow(b) }) else {
            return std::ptr::null();
        };
        if !len_out.is_null() {
            // SAFETY: by this function's contract a non-NULL `len_out` is
            // writable.
            unsafe { len_out.write(b.data.len()) };
        }
        // The handle's bytes live as long as the handle.
        b.data.as_ptr()
    })
}

/// Releases bytes. NULL does nothing.
///
/// # Safety
///
/// `b` is NULL or live bytes, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_bytes_drop(b: *mut weida_amqp_bytes) {
    // SAFETY: forwarded from this function's contract.
    guard_void(|| drop(unsafe { release(b) }));
}

/// Whether the message has a `header` section (set by any header setter):
/// 1 or 0; 0 for NULL.
///
/// # Safety
///
/// `m` is NULL or a live message.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_message_has_header(m: *const weida_amqp_message) -> c_int {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || {
        unsafe { borrow(m) }.map_or(0, |m| c_int::from(m.read(|x| x.header.is_some())))
    })
}

/// Removes the `header` section: every field is its default again.
///
/// # Safety
///
/// `m` is NULL or a live message.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_message_clear_header(m: *const weida_amqp_message) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(m, |x| x.header = None) }
}

/// Sets `Header::durable: a demand, not a hint; 0 is false, any other value true` (the header section is made if there was none).
///
/// # Safety
///
/// `m` is NULL or a live message.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_message_set_durable(
    m: *const weida_amqp_message,
    v: c_int,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(m, |x| x.header_mut().durable = v != 0) }
}

/// `Header::durable: a demand, not a hint; 0 is false, any other value true`: the field, 0 (false) without a header section; 0 (false) for NULL.
///
/// # Safety
///
/// `m` is NULL or a live message.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_message_durable(m: *const weida_amqp_message) -> c_int {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || {
        unsafe { borrow(m) }.map_or(0, |m| {
            m.read(|x| c_int::from(x.header.unwrap_or_default().durable))
        })
    })
}

/// Sets `Header::priority: higher is higher; 4 is the default` (the header section is made if there was none).
///
/// # Safety
///
/// `m` is NULL or a live message.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_message_set_priority(
    m: *const weida_amqp_message,
    v: u8,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(m, |x| x.header_mut().priority = v) }
}

/// `Header::priority: higher is higher; 4 is the default`: the field, 4 without a header section; 4 for NULL.
///
/// # Safety
///
/// `m` is NULL or a live message.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_message_priority(m: *const weida_amqp_message) -> c_int {
    // SAFETY: forwarded from this function's contract.
    guard_or(4, || {
        unsafe { borrow(m) }.map_or(4, |m| {
            m.read(|x| c_int::from(x.header.unwrap_or_default().priority))
        })
    })
}

/// Sets `Header::first_acquirer: 0 is false, any other value true` (the header section is made if there was none).
///
/// # Safety
///
/// `m` is NULL or a live message.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_message_set_first_acquirer(
    m: *const weida_amqp_message,
    v: c_int,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(m, |x| x.header_mut().first_acquirer = v != 0) }
}

/// `Header::first_acquirer: 0 is false, any other value true`: the field, 0 (false) without a header section; 0 (false) for NULL.
///
/// # Safety
///
/// `m` is NULL or a live message.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_message_first_acquirer(m: *const weida_amqp_message) -> c_int {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || {
        unsafe { borrow(m) }.map_or(0, |m| {
            m.read(|x| c_int::from(x.header.unwrap_or_default().first_acquirer))
        })
    })
}

/// Sets `Header::delivery_count: prior unsuccessful attempts` (the header section is made if there was none).
///
/// # Safety
///
/// `m` is NULL or a live message.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_message_set_delivery_count(
    m: *const weida_amqp_message,
    v: u32,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(m, |x| x.header_mut().delivery_count = v) }
}

/// `Header::delivery_count: prior unsuccessful attempts`: the field, 0 without a header section; 0 for NULL.
///
/// # Safety
///
/// `m` is NULL or a live message.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_message_delivery_count(m: *const weida_amqp_message) -> u32 {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || {
        unsafe { borrow(m) }.map_or(0, |m| {
            m.read(|x| x.header.unwrap_or_default().delivery_count)
        })
    })
}

/// Sets `Header::ttl` in milliseconds, or none for a negative value (R7).
/// Values above `u32::MAX` are `-WEIDA_AMQP_EINVAL`: the field is a `uint`.
///
/// # Safety
///
/// `m` is NULL or a live message.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_message_set_ttl_ms(
    m: *const weida_amqp_message,
    v: i64,
) -> c_int {
    guard(|| {
        let ttl = match optional(v) {
            None => None,
            Some(ms) => Some(u32::try_from(ms).map_err(|_| weida_c_core::value::out_of_range())?),
        };
        // SAFETY: forwarded from this function's contract.
        match unsafe { update(m, |x| x.header_mut().ttl = ttl) } {
            0 => Ok(0),
            code => Err(code),
        }
    })
}

/// `Header::ttl` in milliseconds; -1 for none and for NULL.
///
/// # Safety
///
/// `m` is NULL or a live message.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_message_ttl_ms(m: *const weida_amqp_message) -> i64 {
    // SAFETY: forwarded from this function's contract.
    guard_or(-1, || {
        unsafe { borrow(m) }.map_or(-1, |m| {
            m.read(|x| x.header.and_then(|h| h.ttl).map_or(-1, i64::from))
        })
    })
}

/// Sets `Properties::to: the node the message is destined for`; NULL clears it (the properties section is made if there
/// was none).
///
/// # Safety
///
/// `m` is NULL or a live message; `v` is NULL or a NUL-terminated string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_message_set_to(
    m: *const weida_amqp_message,
    v: *const c_char,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let v = unsafe { optional_str(v) }?;
        // SAFETY: forwarded from this function's contract.
        match unsafe { update(m, |x| x.props_mut().to = v) } {
            0 => Ok(0),
            code => Err(code),
        }
    })
}

/// `Properties::to: the node the message is destined for` (R7 string getter); NULL when unset or for NULL. `len_out` (NULL
/// allowed) receives the byte length. Valid until the message is dropped.
///
/// # Safety
///
/// `m` is NULL or a live message; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_message_to(
    m: *const weida_amqp_message,
    len_out: *mut usize,
) -> *const c_char {
    guard_ptr(|| {
        // SAFETY: forwarded from this function's contract.
        match unsafe { borrow(m) } {
            // SAFETY: forwarded from this function's contract.
            Ok(m) => unsafe {
                m.text(len_out, |x| {
                    x.props()
                        .and_then(|p| p.to.as_deref())
                        .map(|s| s.as_bytes().to_vec())
                })
            },
            // SAFETY: forwarded from this function's contract.
            Err(_) => unsafe { Texts::none(len_out) },
        }
    })
}

/// Sets `Properties::subject: summary of the content and purpose`; NULL clears it (the properties section is made if there
/// was none).
///
/// # Safety
///
/// `m` is NULL or a live message; `v` is NULL or a NUL-terminated string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_message_set_subject(
    m: *const weida_amqp_message,
    v: *const c_char,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let v = unsafe { optional_str(v) }?;
        // SAFETY: forwarded from this function's contract.
        match unsafe { update(m, |x| x.props_mut().subject = v) } {
            0 => Ok(0),
            code => Err(code),
        }
    })
}

/// `Properties::subject: summary of the content and purpose` (R7 string getter); NULL when unset or for NULL. `len_out` (NULL
/// allowed) receives the byte length. Valid until the message is dropped.
///
/// # Safety
///
/// `m` is NULL or a live message; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_message_subject(
    m: *const weida_amqp_message,
    len_out: *mut usize,
) -> *const c_char {
    guard_ptr(|| {
        // SAFETY: forwarded from this function's contract.
        match unsafe { borrow(m) } {
            // SAFETY: forwarded from this function's contract.
            Ok(m) => unsafe {
                m.text(len_out, |x| {
                    x.props()
                        .and_then(|p| p.subject.as_deref())
                        .map(|s| s.as_bytes().to_vec())
                })
            },
            // SAFETY: forwarded from this function's contract.
            Err(_) => unsafe { Texts::none(len_out) },
        }
    })
}

/// Sets `Properties::reply_to: the node to send replies to`; NULL clears it (the properties section is made if there
/// was none).
///
/// # Safety
///
/// `m` is NULL or a live message; `v` is NULL or a NUL-terminated string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_message_set_reply_to(
    m: *const weida_amqp_message,
    v: *const c_char,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let v = unsafe { optional_str(v) }?;
        // SAFETY: forwarded from this function's contract.
        match unsafe { update(m, |x| x.props_mut().reply_to = v) } {
            0 => Ok(0),
            code => Err(code),
        }
    })
}

/// `Properties::reply_to: the node to send replies to` (R7 string getter); NULL when unset or for NULL. `len_out` (NULL
/// allowed) receives the byte length. Valid until the message is dropped.
///
/// # Safety
///
/// `m` is NULL or a live message; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_message_reply_to(
    m: *const weida_amqp_message,
    len_out: *mut usize,
) -> *const c_char {
    guard_ptr(|| {
        // SAFETY: forwarded from this function's contract.
        match unsafe { borrow(m) } {
            // SAFETY: forwarded from this function's contract.
            Ok(m) => unsafe {
                m.text(len_out, |x| {
                    x.props()
                        .and_then(|p| p.reply_to.as_deref())
                        .map(|s| s.as_bytes().to_vec())
                })
            },
            // SAFETY: forwarded from this function's contract.
            Err(_) => unsafe { Texts::none(len_out) },
        }
    })
}

/// Sets `Properties::content_type: the RFC 2046 MIME type of the body (a symbol: ASCII)`; NULL clears it (the properties section is made if there
/// was none).
///
/// # Safety
///
/// `m` is NULL or a live message; `v` is NULL or a NUL-terminated string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_message_set_content_type(
    m: *const weida_amqp_message,
    v: *const c_char,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let v = unsafe { optional_str(v) }?;
        // SAFETY: forwarded from this function's contract.
        match unsafe { update(m, |x| x.props_mut().content_type = v) } {
            0 => Ok(0),
            code => Err(code),
        }
    })
}

/// `Properties::content_type: the RFC 2046 MIME type of the body (a symbol: ASCII)` (R7 string getter); NULL when unset or for NULL. `len_out` (NULL
/// allowed) receives the byte length. Valid until the message is dropped.
///
/// # Safety
///
/// `m` is NULL or a live message; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_message_content_type(
    m: *const weida_amqp_message,
    len_out: *mut usize,
) -> *const c_char {
    guard_ptr(|| {
        // SAFETY: forwarded from this function's contract.
        match unsafe { borrow(m) } {
            // SAFETY: forwarded from this function's contract.
            Ok(m) => unsafe {
                m.text(len_out, |x| {
                    x.props()
                        .and_then(|p| p.content_type.as_deref())
                        .map(|s| s.as_bytes().to_vec())
                })
            },
            // SAFETY: forwarded from this function's contract.
            Err(_) => unsafe { Texts::none(len_out) },
        }
    })
}

/// Sets `Properties::content_encoding: the MIME content-encoding of the body (a symbol: ASCII)`; NULL clears it (the properties section is made if there
/// was none).
///
/// # Safety
///
/// `m` is NULL or a live message; `v` is NULL or a NUL-terminated string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_message_set_content_encoding(
    m: *const weida_amqp_message,
    v: *const c_char,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let v = unsafe { optional_str(v) }?;
        // SAFETY: forwarded from this function's contract.
        match unsafe { update(m, |x| x.props_mut().content_encoding = v) } {
            0 => Ok(0),
            code => Err(code),
        }
    })
}

/// `Properties::content_encoding: the MIME content-encoding of the body (a symbol: ASCII)` (R7 string getter); NULL when unset or for NULL. `len_out` (NULL
/// allowed) receives the byte length. Valid until the message is dropped.
///
/// # Safety
///
/// `m` is NULL or a live message; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_message_content_encoding(
    m: *const weida_amqp_message,
    len_out: *mut usize,
) -> *const c_char {
    guard_ptr(|| {
        // SAFETY: forwarded from this function's contract.
        match unsafe { borrow(m) } {
            // SAFETY: forwarded from this function's contract.
            Ok(m) => unsafe {
                m.text(len_out, |x| {
                    x.props()
                        .and_then(|p| p.content_encoding.as_deref())
                        .map(|s| s.as_bytes().to_vec())
                })
            },
            // SAFETY: forwarded from this function's contract.
            Err(_) => unsafe { Texts::none(len_out) },
        }
    })
}

/// Sets `Properties::group_id: the group the message belongs to`; NULL clears it (the properties section is made if there
/// was none).
///
/// # Safety
///
/// `m` is NULL or a live message; `v` is NULL or a NUL-terminated string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_message_set_group_id(
    m: *const weida_amqp_message,
    v: *const c_char,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let v = unsafe { optional_str(v) }?;
        // SAFETY: forwarded from this function's contract.
        match unsafe { update(m, |x| x.props_mut().group_id = v) } {
            0 => Ok(0),
            code => Err(code),
        }
    })
}

/// `Properties::group_id: the group the message belongs to` (R7 string getter); NULL when unset or for NULL. `len_out` (NULL
/// allowed) receives the byte length. Valid until the message is dropped.
///
/// # Safety
///
/// `m` is NULL or a live message; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_message_group_id(
    m: *const weida_amqp_message,
    len_out: *mut usize,
) -> *const c_char {
    guard_ptr(|| {
        // SAFETY: forwarded from this function's contract.
        match unsafe { borrow(m) } {
            // SAFETY: forwarded from this function's contract.
            Ok(m) => unsafe {
                m.text(len_out, |x| {
                    x.props()
                        .and_then(|p| p.group_id.as_deref())
                        .map(|s| s.as_bytes().to_vec())
                })
            },
            // SAFETY: forwarded from this function's contract.
            Err(_) => unsafe { Texts::none(len_out) },
        }
    })
}

/// Sets `Properties::reply_to_group_id: the group a reply belongs to`; NULL clears it (the properties section is made if there
/// was none).
///
/// # Safety
///
/// `m` is NULL or a live message; `v` is NULL or a NUL-terminated string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_message_set_reply_to_group_id(
    m: *const weida_amqp_message,
    v: *const c_char,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let v = unsafe { optional_str(v) }?;
        // SAFETY: forwarded from this function's contract.
        match unsafe { update(m, |x| x.props_mut().reply_to_group_id = v) } {
            0 => Ok(0),
            code => Err(code),
        }
    })
}

/// `Properties::reply_to_group_id: the group a reply belongs to` (R7 string getter); NULL when unset or for NULL. `len_out` (NULL
/// allowed) receives the byte length. Valid until the message is dropped.
///
/// # Safety
///
/// `m` is NULL or a live message; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_message_reply_to_group_id(
    m: *const weida_amqp_message,
    len_out: *mut usize,
) -> *const c_char {
    guard_ptr(|| {
        // SAFETY: forwarded from this function's contract.
        match unsafe { borrow(m) } {
            // SAFETY: forwarded from this function's contract.
            Ok(m) => unsafe {
                m.text(len_out, |x| {
                    x.props()
                        .and_then(|p| p.reply_to_group_id.as_deref())
                        .map(|s| s.as_bytes().to_vec())
                })
            },
            // SAFETY: forwarded from this function's contract.
            Err(_) => unsafe { Texts::none(len_out) },
        }
    })
}

/// Sets `Properties::user_id`, copied now: the identity of the user
/// responsible for producing the message. NULL with `len == 0` clears it, a
/// non-NULL pointer with `len == 0` sets it empty.
///
/// # Safety
///
/// `m` is NULL or a live message; `data` is NULL or `len` readable bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_message_set_user_id(
    m: *const weida_amqp_message,
    data: *const u8,
    len: usize,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let v = unsafe { optional_bytes(data, len) }?;
        // SAFETY: forwarded from this function's contract.
        match unsafe { update(m, |x| x.props_mut().user_id = v) } {
            0 => Ok(0),
            code => Err(code),
        }
    })
}

/// `Properties::user_id`; NULL when unset or for NULL. `len_out` (NULL
/// allowed) receives the byte count. Valid until the message is dropped.
///
/// # Safety
///
/// `m` is NULL or a live message; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_message_user_id(
    m: *const weida_amqp_message,
    len_out: *mut usize,
) -> *const u8 {
    guard_ptr(|| {
        // SAFETY: forwarded from this function's contract.
        match unsafe { borrow(m) } {
            // SAFETY: forwarded from this function's contract.
            Ok(m) => {
                unsafe { m.text(len_out, |x| x.props().and_then(|p| p.user_id.clone())) }.cast()
            }
            // SAFETY: forwarded from this function's contract.
            Err(_) => unsafe { Texts::none(len_out) }.cast(),
        }
    })
}

/// Sets `Properties::absolute_expiry_time: when the message expires, in milliseconds since the Unix epoch`.
///
/// # Safety
///
/// `m` is NULL or a live message.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_message_set_absolute_expiry_time(
    m: *const weida_amqp_message,
    v: i64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(m, |x| x.props_mut().absolute_expiry_time = Some(v)) }
}

/// Clears `Properties::absolute_expiry_time: when the message expires, in milliseconds since the Unix epoch`.
///
/// # Safety
///
/// `m` is NULL or a live message.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_message_clear_absolute_expiry_time(
    m: *const weida_amqp_message,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(m, |x| x.props_mut().absolute_expiry_time = None) }
}

/// `Properties::absolute_expiry_time: when the message expires, in milliseconds since the Unix epoch`: 1 and `*out` when set, 0 when unset.
///
/// # Safety
///
/// `m` is NULL or a live message; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_message_absolute_expiry_time(
    m: *const weida_amqp_message,
    out: *mut i64,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let m = unsafe { borrow(m) }?;
        match m.read(|x| x.props().and_then(|p| p.absolute_expiry_time)) {
            Some(v) => {
                // SAFETY: `out` passed `out_ptr`.
                unsafe { write_out(out, v) };
                Ok(1)
            }
            None => Ok(0),
        }
    })
}

/// Sets `Properties::creation_time: when the message was created, in milliseconds since the Unix epoch`.
///
/// # Safety
///
/// `m` is NULL or a live message.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_message_set_creation_time(
    m: *const weida_amqp_message,
    v: i64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(m, |x| x.props_mut().creation_time = Some(v)) }
}

/// Clears `Properties::creation_time: when the message was created, in milliseconds since the Unix epoch`.
///
/// # Safety
///
/// `m` is NULL or a live message.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_message_clear_creation_time(
    m: *const weida_amqp_message,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(m, |x| x.props_mut().creation_time = None) }
}

/// `Properties::creation_time: when the message was created, in milliseconds since the Unix epoch`: 1 and `*out` when set, 0 when unset.
///
/// # Safety
///
/// `m` is NULL or a live message; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_message_creation_time(
    m: *const weida_amqp_message,
    out: *mut i64,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let m = unsafe { borrow(m) }?;
        match m.read(|x| x.props().and_then(|p| p.creation_time)) {
            Some(v) => {
                // SAFETY: `out` passed `out_ptr`.
                unsafe { write_out(out, v) };
                Ok(1)
            }
            None => Ok(0),
        }
    })
}

/// Sets `Properties::group_sequence: the message's position within its group`.
///
/// # Safety
///
/// `m` is NULL or a live message.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_message_set_group_sequence(
    m: *const weida_amqp_message,
    v: u32,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(m, |x| x.props_mut().group_sequence = Some(v)) }
}

/// Clears `Properties::group_sequence: the message's position within its group`.
///
/// # Safety
///
/// `m` is NULL or a live message.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_message_clear_group_sequence(
    m: *const weida_amqp_message,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(m, |x| x.props_mut().group_sequence = None) }
}

/// `Properties::group_sequence: the message's position within its group`: 1 and `*out` when set, 0 when unset.
///
/// # Safety
///
/// `m` is NULL or a live message; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_message_group_sequence(
    m: *const weida_amqp_message,
    out: *mut u32,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let m = unsafe { borrow(m) }?;
        match m.read(|x| x.props().and_then(|p| p.group_sequence)) {
            Some(v) => {
                // SAFETY: `out` passed `out_ptr`.
                unsafe { write_out(out, v) };
                Ok(1)
            }
            None => Ok(0),
        }
    })
}

/// Sets `Properties::message_id` to an unsigned 64-bit identifier (`MessageId::Ulong`).
///
/// # Safety
///
/// `m` is NULL or a live message.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_message_set_message_id_ulong(
    m: *const weida_amqp_message,
    v: u64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(m, |x| x.props_mut().message_id = Some(Id::Ulong(v))) }
}

/// Sets `Properties::message_id` to a UUID (`MessageId::Uuid`): 16 bytes.
///
/// # Safety
///
/// `m` is NULL or a live message; `v` is NULL or 16 readable bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_message_set_message_id_uuid(
    m: *const weida_amqp_message,
    v: *const u8,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let v: [u8; 16] = unsafe { bytes(v, 16) }?.try_into().expect("16 bytes");
        // SAFETY: forwarded from this function's contract.
        match unsafe { update(m, |x| x.props_mut().message_id = Some(Id::Uuid(v))) } {
            0 => Ok(0),
            code => Err(code),
        }
    })
}

/// Sets `Properties::message_id` to an opaque identifier (`MessageId::Binary`), copied now.
///
/// # Safety
///
/// `m` is NULL or a live message; `data` is NULL (only with `len == 0`) or
/// `len` readable bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_message_set_message_id_binary(
    m: *const weida_amqp_message,
    data: *const u8,
    len: usize,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let v = unsafe { bytes(data, len) }?.to_vec();
        // SAFETY: forwarded from this function's contract.
        match unsafe { update(m, |x| x.props_mut().message_id = Some(Id::Binary(v))) } {
            0 => Ok(0),
            code => Err(code),
        }
    })
}

/// Sets `Properties::message_id` to a string identifier (`MessageId::String`). The JMS
/// mapping requires application string correlation identifiers to use this
/// form.
///
/// # Safety
///
/// `m` is NULL or a live message; `v` is NULL or a NUL-terminated string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_message_set_message_id_string(
    m: *const weida_amqp_message,
    v: *const c_char,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let v = unsafe { cstr(v) }?.to_owned();
        // SAFETY: forwarded from this function's contract.
        match unsafe { update(m, |x| x.props_mut().message_id = Some(Id::String(v))) } {
            0 => Ok(0),
            code => Err(code),
        }
    })
}

/// Clears `Properties::message_id`.
///
/// # Safety
///
/// `m` is NULL or a live message.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_message_clear_message_id(
    m: *const weida_amqp_message,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(m, |x| x.props_mut().message_id = None) }
}

/// The kind of `Properties::message_id`, a `WEIDA_AMQP_MESSAGE_ID_*` constant; -1 when unset
/// and for NULL.
///
/// # Safety
///
/// `m` is NULL or a live message.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_message_message_id_kind(m: *const weida_amqp_message) -> c_int {
    // SAFETY: forwarded from this function's contract.
    guard_or(-1, || {
        unsafe { borrow(m) }.map_or(-1, |m| {
            m.read(|x| {
                x.props()
                    .and_then(|p| p.message_id.as_ref())
                    .map_or(-1, |id| message_id_kind(&id.borrowed()))
            })
        })
    })
}

/// `Properties::message_id` as an unsigned 64-bit identifier: 1 and `*out` when it is one, 0
/// otherwise.
///
/// # Safety
///
/// `m` is NULL or a live message; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_message_message_id_ulong(
    m: *const weida_amqp_message,
    out: *mut u64,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let m = unsafe { borrow(m) }?;
        match m.read(|x| match x.props().and_then(|p| p.message_id.as_ref()) {
            Some(Id::Ulong(v)) => Some(*v),
            _ => None,
        }) {
            Some(v) => {
                // SAFETY: `out` passed `out_ptr`.
                unsafe { write_out(out, v) };
                Ok(1)
            }
            None => Ok(0),
        }
    })
}

/// `Properties::message_id` as a UUID: 1 and the 16 bytes at `out` when it is one, 0
/// otherwise.
///
/// # Safety
///
/// `m` is NULL or a live message; `out` is NULL or 16 writable bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_message_message_id_uuid(
    m: *const weida_amqp_message,
    out: *mut u8,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let m = unsafe { borrow(m) }?;
        match m.read(|x| match x.props().and_then(|p| p.message_id.as_ref()) {
            Some(Id::Uuid(v)) => Some(*v),
            _ => None,
        }) {
            Some(v) => {
                // SAFETY: `out` passed `out_ptr` and is 16 writable bytes.
                unsafe { out.copy_from_nonoverlapping(v.as_ptr(), 16) };
                Ok(1)
            }
            None => Ok(0),
        }
    })
}

/// `Properties::message_id` as an opaque identifier: the bytes when it is one, NULL
/// otherwise; `len_out` (NULL allowed) receives their count. Valid until the
/// message is dropped.
///
/// # Safety
///
/// `m` is NULL or a live message; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_message_message_id_binary(
    m: *const weida_amqp_message,
    len_out: *mut usize,
) -> *const u8 {
    guard_ptr(|| {
        // SAFETY: forwarded from this function's contract.
        match unsafe { borrow(m) } {
            // SAFETY: forwarded from this function's contract.
            Ok(m) => unsafe {
                m.text(len_out, |x| {
                    match x.props().and_then(|p| p.message_id.as_ref()) {
                        Some(Id::Binary(v)) => Some(v.clone()),
                        _ => None,
                    }
                })
            }
            .cast(),
            // SAFETY: forwarded from this function's contract.
            Err(_) => unsafe { Texts::none(len_out) }.cast(),
        }
    })
}

/// `Properties::message_id` as a string identifier (R7 string getter); NULL when it is not
/// one. Valid until the message is dropped.
///
/// # Safety
///
/// `m` is NULL or a live message; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_message_message_id_string(
    m: *const weida_amqp_message,
    len_out: *mut usize,
) -> *const c_char {
    guard_ptr(|| {
        // SAFETY: forwarded from this function's contract.
        match unsafe { borrow(m) } {
            // SAFETY: forwarded from this function's contract.
            Ok(m) => unsafe {
                m.text(len_out, |x| {
                    match x.props().and_then(|p| p.message_id.as_ref()) {
                        Some(Id::String(v)) => Some(v.clone().into_bytes()),
                        _ => None,
                    }
                })
            },
            // SAFETY: forwarded from this function's contract.
            Err(_) => unsafe { Texts::none(len_out) },
        }
    })
}

/// Sets `Properties::correlation_id` to an unsigned 64-bit identifier (`MessageId::Ulong`).
///
/// # Safety
///
/// `m` is NULL or a live message.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_message_set_correlation_id_ulong(
    m: *const weida_amqp_message,
    v: u64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(m, |x| x.props_mut().correlation_id = Some(Id::Ulong(v))) }
}

/// Sets `Properties::correlation_id` to a UUID (`MessageId::Uuid`): 16 bytes.
///
/// # Safety
///
/// `m` is NULL or a live message; `v` is NULL or 16 readable bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_message_set_correlation_id_uuid(
    m: *const weida_amqp_message,
    v: *const u8,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let v: [u8; 16] = unsafe { bytes(v, 16) }?.try_into().expect("16 bytes");
        // SAFETY: forwarded from this function's contract.
        match unsafe { update(m, |x| x.props_mut().correlation_id = Some(Id::Uuid(v))) } {
            0 => Ok(0),
            code => Err(code),
        }
    })
}

/// Sets `Properties::correlation_id` to an opaque identifier (`MessageId::Binary`), copied now.
///
/// # Safety
///
/// `m` is NULL or a live message; `data` is NULL (only with `len == 0`) or
/// `len` readable bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_message_set_correlation_id_binary(
    m: *const weida_amqp_message,
    data: *const u8,
    len: usize,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let v = unsafe { bytes(data, len) }?.to_vec();
        // SAFETY: forwarded from this function's contract.
        match unsafe { update(m, |x| x.props_mut().correlation_id = Some(Id::Binary(v))) } {
            0 => Ok(0),
            code => Err(code),
        }
    })
}

/// Sets `Properties::correlation_id` to a string identifier (`MessageId::String`). The JMS
/// mapping requires application string correlation identifiers to use this
/// form.
///
/// # Safety
///
/// `m` is NULL or a live message; `v` is NULL or a NUL-terminated string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_message_set_correlation_id_string(
    m: *const weida_amqp_message,
    v: *const c_char,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let v = unsafe { cstr(v) }?.to_owned();
        // SAFETY: forwarded from this function's contract.
        match unsafe { update(m, |x| x.props_mut().correlation_id = Some(Id::String(v))) } {
            0 => Ok(0),
            code => Err(code),
        }
    })
}

/// Clears `Properties::correlation_id`.
///
/// # Safety
///
/// `m` is NULL or a live message.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_message_clear_correlation_id(
    m: *const weida_amqp_message,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(m, |x| x.props_mut().correlation_id = None) }
}

/// The kind of `Properties::correlation_id`, a `WEIDA_AMQP_MESSAGE_ID_*` constant; -1 when unset
/// and for NULL.
///
/// # Safety
///
/// `m` is NULL or a live message.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_message_correlation_id_kind(
    m: *const weida_amqp_message,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    guard_or(-1, || {
        unsafe { borrow(m) }.map_or(-1, |m| {
            m.read(|x| {
                x.props()
                    .and_then(|p| p.correlation_id.as_ref())
                    .map_or(-1, |id| message_id_kind(&id.borrowed()))
            })
        })
    })
}

/// `Properties::correlation_id` as an unsigned 64-bit identifier: 1 and `*out` when it is one, 0
/// otherwise.
///
/// # Safety
///
/// `m` is NULL or a live message; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_message_correlation_id_ulong(
    m: *const weida_amqp_message,
    out: *mut u64,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let m = unsafe { borrow(m) }?;
        match m.read(
            |x| match x.props().and_then(|p| p.correlation_id.as_ref()) {
                Some(Id::Ulong(v)) => Some(*v),
                _ => None,
            },
        ) {
            Some(v) => {
                // SAFETY: `out` passed `out_ptr`.
                unsafe { write_out(out, v) };
                Ok(1)
            }
            None => Ok(0),
        }
    })
}

/// `Properties::correlation_id` as a UUID: 1 and the 16 bytes at `out` when it is one, 0
/// otherwise.
///
/// # Safety
///
/// `m` is NULL or a live message; `out` is NULL or 16 writable bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_message_correlation_id_uuid(
    m: *const weida_amqp_message,
    out: *mut u8,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let m = unsafe { borrow(m) }?;
        match m.read(
            |x| match x.props().and_then(|p| p.correlation_id.as_ref()) {
                Some(Id::Uuid(v)) => Some(*v),
                _ => None,
            },
        ) {
            Some(v) => {
                // SAFETY: `out` passed `out_ptr` and is 16 writable bytes.
                unsafe { out.copy_from_nonoverlapping(v.as_ptr(), 16) };
                Ok(1)
            }
            None => Ok(0),
        }
    })
}

/// `Properties::correlation_id` as an opaque identifier: the bytes when it is one, NULL
/// otherwise; `len_out` (NULL allowed) receives their count. Valid until the
/// message is dropped.
///
/// # Safety
///
/// `m` is NULL or a live message; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_message_correlation_id_binary(
    m: *const weida_amqp_message,
    len_out: *mut usize,
) -> *const u8 {
    guard_ptr(|| {
        // SAFETY: forwarded from this function's contract.
        match unsafe { borrow(m) } {
            // SAFETY: forwarded from this function's contract.
            Ok(m) => unsafe {
                m.text(len_out, |x| {
                    match x.props().and_then(|p| p.correlation_id.as_ref()) {
                        Some(Id::Binary(v)) => Some(v.clone()),
                        _ => None,
                    }
                })
            }
            .cast(),
            // SAFETY: forwarded from this function's contract.
            Err(_) => unsafe { Texts::none(len_out) }.cast(),
        }
    })
}

/// `Properties::correlation_id` as a string identifier (R7 string getter); NULL when it is not
/// one. Valid until the message is dropped.
///
/// # Safety
///
/// `m` is NULL or a live message; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_message_correlation_id_string(
    m: *const weida_amqp_message,
    len_out: *mut usize,
) -> *const c_char {
    guard_ptr(|| {
        // SAFETY: forwarded from this function's contract.
        match unsafe { borrow(m) } {
            // SAFETY: forwarded from this function's contract.
            Ok(m) => unsafe {
                m.text(len_out, |x| {
                    match x.props().and_then(|p| p.correlation_id.as_ref()) {
                        Some(Id::String(v)) => Some(v.clone().into_bytes()),
                        _ => None,
                    }
                })
            },
            // SAFETY: forwarded from this function's contract.
            Err(_) => unsafe { Texts::none(len_out) },
        }
    })
}

/// Sets the `delivery-annotations` (one hop, sender to receiver) to the map `encoded` of the `len` bytes the caller
/// encoded. Fails with `-WEIDA_AMQP_EDECODE` for bytes that are not one
/// well-formed value and `-WEIDA_AMQP_ECONFIGURATION` for one that is not a
/// map. NULL with `len == 0` removes the section.
///
/// # Safety
///
/// `m` is NULL or a live message; `encoded` is NULL or `len` readable bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_message_set_delivery_annotations(
    m: *const weida_amqp_message,
    encoded: *const u8,
    len: usize,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let value = match unsafe { optional_bytes(encoded, len) }? {
            Some(bytes) => Some(map(&bytes)?),
            None => None,
        };
        // SAFETY: forwarded from this function's contract.
        match unsafe { update(m, |x| x.delivery_annotations = value) } {
            0 => Ok(0),
            code => Err(code),
        }
    })
}

/// The `delivery-annotations` (one hop, sender to receiver) as the canonical encoding of its map; NULL when the message has
/// none. `len_out` (NULL allowed) receives the byte count. Valid until the
/// message is dropped.
///
/// # Safety
///
/// `m` is NULL or a live message; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_message_delivery_annotations(
    m: *const weida_amqp_message,
    len_out: *mut usize,
) -> *const u8 {
    guard_ptr(|| {
        // SAFETY: forwarded from this function's contract.
        match unsafe { borrow(m) } {
            // SAFETY: forwarded from this function's contract.
            Ok(m) => unsafe {
                m.text(len_out, |x| {
                    x.delivery_annotations
                        .as_ref()
                        .map(|v| v.as_bytes().to_vec())
                })
            }
            .cast(),
            // SAFETY: forwarded from this function's contract.
            Err(_) => unsafe { Texts::none(len_out) }.cast(),
        }
    })
}

/// Sets the `message-annotations` (travels with the message) to the map `encoded` of the `len` bytes the caller
/// encoded. Fails with `-WEIDA_AMQP_EDECODE` for bytes that are not one
/// well-formed value and `-WEIDA_AMQP_ECONFIGURATION` for one that is not a
/// map. NULL with `len == 0` removes the section.
///
/// # Safety
///
/// `m` is NULL or a live message; `encoded` is NULL or `len` readable bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_message_set_message_annotations(
    m: *const weida_amqp_message,
    encoded: *const u8,
    len: usize,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let value = match unsafe { optional_bytes(encoded, len) }? {
            Some(bytes) => Some(map(&bytes)?),
            None => None,
        };
        // SAFETY: forwarded from this function's contract.
        match unsafe { update(m, |x| x.message_annotations = value) } {
            0 => Ok(0),
            code => Err(code),
        }
    })
}

/// The `message-annotations` (travels with the message) as the canonical encoding of its map; NULL when the message has
/// none. `len_out` (NULL allowed) receives the byte count. Valid until the
/// message is dropped.
///
/// # Safety
///
/// `m` is NULL or a live message; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_message_message_annotations(
    m: *const weida_amqp_message,
    len_out: *mut usize,
) -> *const u8 {
    guard_ptr(|| {
        // SAFETY: forwarded from this function's contract.
        match unsafe { borrow(m) } {
            // SAFETY: forwarded from this function's contract.
            Ok(m) => unsafe {
                m.text(len_out, |x| {
                    x.message_annotations
                        .as_ref()
                        .map(|v| v.as_bytes().to_vec())
                })
            }
            .cast(),
            // SAFETY: forwarded from this function's contract.
            Err(_) => unsafe { Texts::none(len_out) }.cast(),
        }
    })
}

/// Sets the `footer` (values computable only once the whole bare message is seen) to the map `encoded` of the `len` bytes the caller
/// encoded. Fails with `-WEIDA_AMQP_EDECODE` for bytes that are not one
/// well-formed value and `-WEIDA_AMQP_ECONFIGURATION` for one that is not a
/// map. NULL with `len == 0` removes the section.
///
/// # Safety
///
/// `m` is NULL or a live message; `encoded` is NULL or `len` readable bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_message_set_footer(
    m: *const weida_amqp_message,
    encoded: *const u8,
    len: usize,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let value = match unsafe { optional_bytes(encoded, len) }? {
            Some(bytes) => Some(map(&bytes)?),
            None => None,
        };
        // SAFETY: forwarded from this function's contract.
        match unsafe { update(m, |x| x.footer = value) } {
            0 => Ok(0),
            code => Err(code),
        }
    })
}

/// The `footer` (values computable only once the whole bare message is seen) as the canonical encoding of its map; NULL when the message has
/// none. `len_out` (NULL allowed) receives the byte count. Valid until the
/// message is dropped.
///
/// # Safety
///
/// `m` is NULL or a live message; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_message_footer(
    m: *const weida_amqp_message,
    len_out: *mut usize,
) -> *const u8 {
    guard_ptr(|| {
        // SAFETY: forwarded from this function's contract.
        match unsafe { borrow(m) } {
            // SAFETY: forwarded from this function's contract.
            Ok(m) => unsafe {
                m.text(len_out, |x| {
                    x.footer.as_ref().map(|v| v.as_bytes().to_vec())
                })
            }
            .cast(),
            // SAFETY: forwarded from this function's contract.
            Err(_) => unsafe { Texts::none(len_out) }.cast(),
        }
    })
}

// Application properties: an ordered list of string keys and simple values.
// A setter replaces the value of a key that is there and appends one that is
// not.

impl OwnedMessage {
    fn set_property(&mut self, key: String, value: OwnedValue) {
        let entries = self.application_properties.get_or_insert_with(Vec::new);
        match entries.iter_mut().find(|(k, _)| *k == key) {
            Some(entry) => entry.1 = value,
            None => entries.push((key, value)),
        }
    }

    fn property(&self, index: usize) -> Option<&(String, OwnedValue)> {
        self.application_properties
            .as_ref()
            .and_then(|e| e.get(index))
    }
}

/// Sets the application property `key` to an encoded simple value: one
/// well-formed AMQP value that is not a map, a list, an array or a described
/// type (`-WEIDA_AMQP_ECONFIGURATION`), or not well-formed
/// (`-WEIDA_AMQP_EDECODE`). The scalar setters below cover the common
/// types without encoding.
///
/// # Safety
///
/// `m` is NULL or a live message; `key` is NULL or a NUL-terminated string;
/// `encoded` is NULL (only with `len == 0`) or `len` readable bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_message_set_property_encoded(
    m: *const weida_amqp_message,
    key: *const c_char,
    encoded: *const u8,
    len: usize,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let (key, value) = unsafe { (cstr(key)?.to_owned(), simple(bytes(encoded, len)?)?) };
        // SAFETY: forwarded from this function's contract.
        match unsafe { update(m, |x| x.set_property(key, value)) } {
            0 => Ok(0),
            code => Err(code),
        }
    })
}

/// Sets the application property `key` to `null`.
///
/// # Safety
///
/// `m` is NULL or a live message; `key` is NULL or a NUL-terminated string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_message_set_property_null(
    m: *const weida_amqp_message,
    key: *const c_char,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let key = unsafe { cstr(key) }?.to_owned();
        let value = encoded(&Value::Null)?;
        // SAFETY: forwarded from this function's contract.
        match unsafe { update(m, |x| x.set_property(key, value)) } {
            0 => Ok(0),
            code => Err(code),
        }
    })
}

/// Sets the application property `key` to a `boolean`: 0 is false, any
/// other value true.
///
/// # Safety
///
/// `m` is NULL or a live message; `key` is NULL or a NUL-terminated string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_message_set_property_boolean(
    m: *const weida_amqp_message,
    key: *const c_char,
    v: c_int,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let key = unsafe { cstr(key) }?.to_owned();
        let value = encoded(&Value::Boolean(v != 0))?;
        // SAFETY: forwarded from this function's contract.
        match unsafe { update(m, |x| x.set_property(key, value)) } {
            0 => Ok(0),
            code => Err(code),
        }
    })
}

/// Sets the application property `key` to a `long`.
///
/// # Safety
///
/// `m` is NULL or a live message; `key` is NULL or a NUL-terminated string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_message_set_property_long(
    m: *const weida_amqp_message,
    key: *const c_char,
    v: i64,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let key = unsafe { cstr(key) }?.to_owned();
        let value = encoded(&Value::Long(v))?;
        // SAFETY: forwarded from this function's contract.
        match unsafe { update(m, |x| x.set_property(key, value)) } {
            0 => Ok(0),
            code => Err(code),
        }
    })
}

/// Sets the application property `key` to a `ulong`.
///
/// # Safety
///
/// `m` is NULL or a live message; `key` is NULL or a NUL-terminated string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_message_set_property_ulong(
    m: *const weida_amqp_message,
    key: *const c_char,
    v: u64,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let key = unsafe { cstr(key) }?.to_owned();
        let value = encoded(&Value::Ulong(v))?;
        // SAFETY: forwarded from this function's contract.
        match unsafe { update(m, |x| x.set_property(key, value)) } {
            0 => Ok(0),
            code => Err(code),
        }
    })
}

/// Sets the application property `key` to a `double`.
///
/// # Safety
///
/// `m` is NULL or a live message; `key` is NULL or a NUL-terminated string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_message_set_property_double(
    m: *const weida_amqp_message,
    key: *const c_char,
    v: f64,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let key = unsafe { cstr(key) }?.to_owned();
        let value = encoded(&Value::Double(v))?;
        // SAFETY: forwarded from this function's contract.
        match unsafe { update(m, |x| x.set_property(key, value)) } {
            0 => Ok(0),
            code => Err(code),
        }
    })
}

/// Sets the application property `key` to a `string`.
///
/// # Safety
///
/// `m` is NULL or a live message; `key` and `v` are NULL or NUL-terminated
/// strings.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_message_set_property_string(
    m: *const weida_amqp_message,
    key: *const c_char,
    v: *const c_char,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let (key, v) = unsafe { (cstr(key)?.to_owned(), cstr(v)?) };
        let value = encoded(&Value::String(v))?;
        // SAFETY: forwarded from this function's contract.
        match unsafe { update(m, |x| x.set_property(key, value)) } {
            0 => Ok(0),
            code => Err(code),
        }
    })
}

/// Sets the application property `key` to a `symbol`: ASCII text, else
/// `-WEIDA_AMQP_EENCODE`.
///
/// # Safety
///
/// `m` is NULL or a live message; `key` and `v` are NULL or NUL-terminated
/// strings.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_message_set_property_symbol(
    m: *const weida_amqp_message,
    key: *const c_char,
    v: *const c_char,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let (key, v) = unsafe { (cstr(key)?.to_owned(), cstr(v)?) };
        let value = encoded(&Value::Symbol(v))?;
        // SAFETY: forwarded from this function's contract.
        match unsafe { update(m, |x| x.set_property(key, value)) } {
            0 => Ok(0),
            code => Err(code),
        }
    })
}

/// Sets the application property `key` to a `binary`, copied now.
///
/// # Safety
///
/// `m` is NULL or a live message; `key` is NULL or a NUL-terminated string;
/// `data` is NULL (only with `len == 0`) or `len` readable bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_message_set_property_binary(
    m: *const weida_amqp_message,
    key: *const c_char,
    data: *const u8,
    len: usize,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let (key, data) = unsafe { (cstr(key)?.to_owned(), bytes(data, len)?) };
        let value = encoded(&Value::Binary(data))?;
        // SAFETY: forwarded from this function's contract.
        match unsafe { update(m, |x| x.set_property(key, value)) } {
            0 => Ok(0),
            code => Err(code),
        }
    })
}

/// Removes the application property `key`: 1 when there was one, 0 when not.
/// The section stays (empty) once it exists.
///
/// # Safety
///
/// `m` is NULL or a live message; `key` is NULL or a NUL-terminated string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_message_remove_property(
    m: *const weida_amqp_message,
    key: *const c_char,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let (m, key) = unsafe { (borrow(m)?, cstr(key)?) };
        let mut x = m.value.lock().unwrap_or_else(|e| e.into_inner());
        let Some(entries) = x.application_properties.as_mut() else {
            return Ok(0);
        };
        let before = entries.len();
        entries.retain(|(k, _)| k != key);
        Ok(c_int::from(entries.len() != before))
    })
}

/// Removes the whole `application-properties` section.
///
/// # Safety
///
/// `m` is NULL or a live message.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_message_clear_properties_section(
    m: *const weida_amqp_message,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(m, |x| x.application_properties = None) }
}

/// Whether the message has an `application-properties` section: 1 or 0; 0
/// for NULL.
///
/// # Safety
///
/// `m` is NULL or a live message.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_message_has_application_properties(
    m: *const weida_amqp_message,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || {
        unsafe { borrow(m) }.map_or(0, |m| {
            c_int::from(m.read(|x| x.application_properties.is_some()))
        })
    })
}

/// How many application properties there are; 0 for NULL.
///
/// # Safety
///
/// `m` is NULL or a live message.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_message_property_count(m: *const weida_amqp_message) -> usize {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || {
        unsafe { borrow(m) }.map_or(0, |m| {
            m.read(|x| x.application_properties.as_ref().map_or(0, Vec::len))
        })
    })
}

/// The key of the `index`th application property, in the order they were
/// set or arrived (R7 string getter); NULL past the end. Valid until the
/// message is dropped.
///
/// # Safety
///
/// `m` is NULL or a live message; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_message_property_key(
    m: *const weida_amqp_message,
    index: usize,
    len_out: *mut usize,
) -> *const c_char {
    guard_ptr(|| {
        // SAFETY: forwarded from this function's contract.
        match unsafe { borrow(m) } {
            // SAFETY: forwarded from this function's contract.
            Ok(m) => unsafe {
                m.text(len_out, |x| {
                    x.property(index).map(|(k, _)| k.clone().into_bytes())
                })
            },
            // SAFETY: forwarded from this function's contract.
            Err(_) => unsafe { Texts::none(len_out) },
        }
    })
}

/// The kind of the `index`th application property's value, a
/// `WEIDA_AMQP_VALUE_*` constant; -1 past the end.
///
/// # Safety
///
/// `m` is NULL or a live message.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_message_property_kind(
    m: *const weida_amqp_message,
    index: usize,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    guard_or(-1, || {
        unsafe { borrow(m) }.map_or(-1, |m| {
            m.read(|x| {
                x.property(index)
                    .map_or(-1, |(_, v)| value_kind(&v.value()))
            })
        })
    })
}

/// The `index`th application property's value as its canonical encoding,
/// whatever its kind; NULL past the end. Valid until the message is dropped.
///
/// # Safety
///
/// `m` is NULL or a live message; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_message_property_encoded(
    m: *const weida_amqp_message,
    index: usize,
    len_out: *mut usize,
) -> *const u8 {
    guard_ptr(|| {
        // SAFETY: forwarded from this function's contract.
        match unsafe { borrow(m) } {
            // SAFETY: forwarded from this function's contract.
            Ok(m) => unsafe {
                m.text(len_out, |x| {
                    x.property(index).map(|(_, v)| v.as_bytes().to_vec())
                })
            }
            .cast(),
            // SAFETY: forwarded from this function's contract.
            Err(_) => unsafe { Texts::none(len_out) }.cast(),
        }
    })
}

/// The `index`th application property as a `boolean`: 1 and `*out` (0 or 1)
/// when it is one, 0 when it is another kind or past the end.
///
/// # Safety
///
/// `m` is NULL or a live message; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_message_property_boolean(
    m: *const weida_amqp_message,
    index: usize,
    out: *mut c_int,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let m = unsafe { borrow(m) }?;
        match m.read(|x| {
            x.property(index).and_then(|(_, v)| match v.value() {
                Value::Boolean(b) => Some(c_int::from(b)),
                _ => None,
            })
        }) {
            Some(v) => {
                // SAFETY: `out` passed `out_ptr`.
                unsafe { write_out(out, v) };
                Ok(1)
            }
            None => Ok(0),
        }
    })
}

/// The `index`th application property as a signed integer (`byte`, `short`,
/// `int`, `long` or `timestamp`): 1 and `*out` when it is one, 0 otherwise.
///
/// # Safety
///
/// `m` is NULL or a live message; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_message_property_long(
    m: *const weida_amqp_message,
    index: usize,
    out: *mut i64,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let m = unsafe { borrow(m) }?;
        match m.read(|x| {
            x.property(index).and_then(|(_, v)| match v.value() {
                Value::Byte(n) => Some(i64::from(n)),
                Value::Short(n) => Some(i64::from(n)),
                Value::Int(n) => Some(i64::from(n)),
                Value::Long(n) | Value::Timestamp(n) => Some(n),
                _ => None,
            })
        }) {
            Some(v) => {
                // SAFETY: `out` passed `out_ptr`.
                unsafe { write_out(out, v) };
                Ok(1)
            }
            None => Ok(0),
        }
    })
}

/// The `index`th application property as an unsigned integer (`ubyte`,
/// `ushort`, `uint` or `ulong`): 1 and `*out` when it is one, 0 otherwise.
///
/// # Safety
///
/// `m` is NULL or a live message; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_message_property_ulong(
    m: *const weida_amqp_message,
    index: usize,
    out: *mut u64,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let m = unsafe { borrow(m) }?;
        match m.read(|x| {
            x.property(index).and_then(|(_, v)| match v.value() {
                Value::Ubyte(n) => Some(u64::from(n)),
                Value::Ushort(n) => Some(u64::from(n)),
                Value::Uint(n) => Some(u64::from(n)),
                Value::Ulong(n) => Some(n),
                _ => None,
            })
        }) {
            Some(v) => {
                // SAFETY: `out` passed `out_ptr`.
                unsafe { write_out(out, v) };
                Ok(1)
            }
            None => Ok(0),
        }
    })
}

/// The `index`th application property as a floating-point number (`float`
/// or `double`): 1 and `*out` when it is one, 0 otherwise.
///
/// # Safety
///
/// `m` is NULL or a live message; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_message_property_double(
    m: *const weida_amqp_message,
    index: usize,
    out: *mut f64,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let m = unsafe { borrow(m) }?;
        match m.read(|x| {
            x.property(index).and_then(|(_, v)| match v.value() {
                Value::Float(n) => Some(f64::from(n)),
                Value::Double(n) => Some(n),
                _ => None,
            })
        }) {
            Some(v) => {
                // SAFETY: `out` passed `out_ptr`.
                unsafe { write_out(out, v) };
                Ok(1)
            }
            None => Ok(0),
        }
    })
}

/// The `index`th application property as text (`string` or `symbol`; R7
/// string getter): NULL for another kind or past the end. Valid until the
/// message is dropped.
///
/// # Safety
///
/// `m` is NULL or a live message; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_message_property_string(
    m: *const weida_amqp_message,
    index: usize,
    len_out: *mut usize,
) -> *const c_char {
    guard_ptr(|| {
        // SAFETY: forwarded from this function's contract.
        match unsafe { borrow(m) } {
            // SAFETY: forwarded from this function's contract.
            Ok(m) => unsafe {
                m.text(len_out, |x| {
                    x.property(index).and_then(|(_, v)| match v.value() {
                        Value::String(s) | Value::Symbol(s) => Some(s.as_bytes().to_vec()),
                        _ => None,
                    })
                })
            },
            // SAFETY: forwarded from this function's contract.
            Err(_) => unsafe { Texts::none(len_out) },
        }
    })
}

/// The `index`th application property as bytes (`binary`, or a `uuid`'s 16
/// bytes): NULL for another kind or past the end. Valid until the message is
/// dropped.
///
/// # Safety
///
/// `m` is NULL or a live message; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_message_property_binary(
    m: *const weida_amqp_message,
    index: usize,
    len_out: *mut usize,
) -> *const u8 {
    guard_ptr(|| {
        // SAFETY: forwarded from this function's contract.
        match unsafe { borrow(m) } {
            // SAFETY: forwarded from this function's contract.
            Ok(m) => unsafe {
                m.text(len_out, |x| {
                    x.property(index).and_then(|(_, v)| match v.value() {
                        Value::Binary(b) => Some(b.to_vec()),
                        Value::Uuid(u) => Some(u.to_vec()),
                        _ => None,
                    })
                })
            }
            .cast(),
            // SAFETY: forwarded from this function's contract.
            Err(_) => unsafe { Texts::none(len_out) }.cast(),
        }
    })
}

// The body.

/// The kind of the body, a `WEIDA_AMQP_BODY_*` constant; -1 for NULL.
///
/// # Safety
///
/// `m` is NULL or a live message.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_message_body_kind(m: *const weida_amqp_message) -> c_int {
    // SAFETY: forwarded from this function's contract.
    guard_or(-1, || {
        unsafe { borrow(m) }.map_or(-1, |m| {
            m.read(|x| match x.body {
                OwnedBody::Empty => WEIDA_AMQP_BODY_EMPTY,
                OwnedBody::Data(_) => WEIDA_AMQP_BODY_DATA,
                OwnedBody::Sequence(_) => WEIDA_AMQP_BODY_SEQUENCE,
                OwnedBody::Value(_) => WEIDA_AMQP_BODY_VALUE,
            })
        })
    })
}

/// Removes the body: `WEIDA_AMQP_BODY_EMPTY`, which the Rust type documents
/// as not conformant (Part 3 §3.2 asks for one or more body sections).
///
/// # Safety
///
/// `m` is NULL or a live message.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_message_clear_body(m: *const weida_amqp_message) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(m, |x| x.body = OwnedBody::Empty) }
}

/// Makes the body one `data` section holding `data`, copied now, replacing
/// any body.
///
/// # Safety
///
/// `m` is NULL or a live message; `data` is NULL (only with `len == 0`) or
/// `len` readable bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_message_set_body_data(
    m: *const weida_amqp_message,
    data: *const u8,
    len: usize,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let data = unsafe { bytes(data, len) }?.to_vec();
        // SAFETY: forwarded from this function's contract.
        match unsafe { update(m, |x| x.body = OwnedBody::Data(vec![data])) } {
            0 => Ok(0),
            code => Err(code),
        }
    })
}

/// Appends one more `data` section to a body of `data` sections (or starts
/// one on an empty body): the boundaries between sections are part of the
/// message. A body of another kind is `-WEIDA_AMQP_ECONFIGURATION`: Part 3
/// §3.2 does not mix the three kinds.
///
/// # Safety
///
/// `m` is NULL or a live message; `data` is NULL (only with `len == 0`) or
/// `len` readable bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_message_add_body_data(
    m: *const weida_amqp_message,
    data: *const u8,
    len: usize,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let data = unsafe { bytes(data, len) }?.to_vec();
        // SAFETY: forwarded from this function's contract.
        let m = unsafe { borrow(m) }?;
        let mut x = m.value.lock().unwrap_or_else(|e| e.into_inner());
        match &mut x.body {
            body @ OwnedBody::Empty => *body = OwnedBody::Data(vec![data]),
            OwnedBody::Data(sections) => sections.push(data),
            _ => return Err(mixed()),
        }
        Ok(0)
    })
}

fn mixed() -> c_int {
    fail(Error::Configuration(
        "a body is data sections, amqp-sequence sections or one amqp-value, never a mix \
         (Part 3 §3.2)"
            .into(),
    ))
}

/// Makes the body one `amqp-value` section holding the value `encoded` of
/// the `len` bytes the caller encoded, replacing any body. The bytes are
/// validated: one well-formed value, else `-WEIDA_AMQP_EDECODE`.
///
/// # Safety
///
/// `m` is NULL or a live message; `encoded` is NULL (only with `len == 0`)
/// or `len` readable bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_message_set_body_value(
    m: *const weida_amqp_message,
    encoded: *const u8,
    len: usize,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let value = any(unsafe { bytes(encoded, len) }?)?;
        // SAFETY: forwarded from this function's contract.
        match unsafe { update(m, |x| x.body = OwnedBody::Value(value)) } {
            0 => Ok(0),
            code => Err(code),
        }
    })
}

/// Appends one `amqp-sequence` section to a body of such sections (or
/// starts one on an empty body): `encoded` is the `len` bytes of one encoded
/// `list`, else `-WEIDA_AMQP_ECONFIGURATION`. A body of another kind is
/// `-WEIDA_AMQP_ECONFIGURATION` too.
///
/// # Safety
///
/// `m` is NULL or a live message; `encoded` is NULL (only with `len == 0`)
/// or `len` readable bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_message_add_body_sequence(
    m: *const weida_amqp_message,
    encoded: *const u8,
    len: usize,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let value = any(unsafe { bytes(encoded, len) }?)?;
        if !matches!(value.value(), Value::List(_)) {
            return Err(fail(Error::Configuration(
                "an amqp-sequence section is a list (Part 3 §3.2.7)".into(),
            )));
        }
        // SAFETY: forwarded from this function's contract.
        let m = unsafe { borrow(m) }?;
        let mut x = m.value.lock().unwrap_or_else(|e| e.into_inner());
        match &mut x.body {
            body @ OwnedBody::Empty => *body = OwnedBody::Sequence(vec![value]),
            OwnedBody::Sequence(items) => items.push(value),
            _ => return Err(mixed()),
        }
        Ok(0)
    })
}

/// How many sections the body has: the `data` or `amqp-sequence` sections,
/// 1 for an `amqp-value`, 0 for an empty body and for NULL.
///
/// # Safety
///
/// `m` is NULL or a live message.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_message_body_count(m: *const weida_amqp_message) -> usize {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || {
        unsafe { borrow(m) }.map_or(0, |m| {
            m.read(|x| match &x.body {
                OwnedBody::Empty => 0,
                OwnedBody::Data(sections) => sections.len(),
                OwnedBody::Sequence(items) => items.len(),
                OwnedBody::Value(_) => 1,
            })
        })
    })
}

/// The `index`th section of a body of `data` sections; NULL for another
/// kind of body or past the end. `len_out` (NULL allowed) receives the byte
/// count. Valid until the message is dropped.
///
/// # Safety
///
/// `m` is NULL or a live message; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_message_body_data(
    m: *const weida_amqp_message,
    index: usize,
    len_out: *mut usize,
) -> *const u8 {
    guard_ptr(|| {
        // SAFETY: forwarded from this function's contract.
        match unsafe { borrow(m) } {
            // SAFETY: forwarded from this function's contract.
            Ok(m) => unsafe {
                m.text(len_out, |x| match &x.body {
                    OwnedBody::Data(sections) => sections.get(index).cloned(),
                    _ => None,
                })
            }
            .cast(),
            // SAFETY: forwarded from this function's contract.
            Err(_) => unsafe { Texts::none(len_out) }.cast(),
        }
    })
}

/// The `index`th section of a body of `amqp-sequence` sections, or the one
/// value of an `amqp-value` body (`index` 0), as its canonical encoding;
/// NULL for another kind of body or past the end. Valid until the message is
/// dropped.
///
/// # Safety
///
/// `m` is NULL or a live message; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_message_body_encoded(
    m: *const weida_amqp_message,
    index: usize,
    len_out: *mut usize,
) -> *const u8 {
    guard_ptr(|| {
        // SAFETY: forwarded from this function's contract.
        match unsafe { borrow(m) } {
            // SAFETY: forwarded from this function's contract.
            Ok(m) => unsafe {
                m.text(len_out, |x| match &x.body {
                    OwnedBody::Sequence(items) => items.get(index).map(|v| v.as_bytes().to_vec()),
                    OwnedBody::Value(v) if index == 0 => Some(v.as_bytes().to_vec()),
                    _ => None,
                })
            }
            .cast(),
            // SAFETY: forwarded from this function's contract.
            Err(_) => unsafe { Texts::none(len_out) }.cast(),
        }
    })
}

/// The kind of an `amqp-value` body's value, a `WEIDA_AMQP_VALUE_*`
/// constant; -1 for another kind of body.
///
/// # Safety
///
/// `m` is NULL or a live message.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_message_body_value_kind(m: *const weida_amqp_message) -> c_int {
    // SAFETY: forwarded from this function's contract.
    guard_or(-1, || {
        unsafe { borrow(m) }.map_or(-1, |m| {
            m.read(|x| match &x.body {
                OwnedBody::Value(v) => value_kind(&v.value()),
                _ => -1,
            })
        })
    })
}

/// An `amqp-value` body's value as text when it is a `string` or `symbol`
/// (R7 string getter); NULL for any other body. Valid until the message is
/// dropped.
///
/// # Safety
///
/// `m` is NULL or a live message; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_message_body_value_string(
    m: *const weida_amqp_message,
    len_out: *mut usize,
) -> *const c_char {
    guard_ptr(|| {
        // SAFETY: forwarded from this function's contract.
        match unsafe { borrow(m) } {
            // SAFETY: forwarded from this function's contract.
            Ok(m) => unsafe {
                m.text(len_out, |x| match &x.body {
                    OwnedBody::Value(v) => match v.value() {
                        Value::String(s) | Value::Symbol(s) => Some(s.as_bytes().to_vec()),
                        _ => None,
                    },
                    _ => None,
                })
            },
            // SAFETY: forwarded from this function's contract.
            Err(_) => unsafe { Texts::none(len_out) },
        }
    })
}

/// What the sender put on the wire, reassembled (`Delivery`): read only. Its
/// payload is the message's octets, every section in the order they
/// arrived; `weida_amqp_delivery_message` decodes it.
pub struct weida_amqp_delivery {
    value: Delivery,
}

impl weida_amqp_delivery {
    pub(crate) fn new(value: Delivery) -> weida_amqp_delivery {
        weida_amqp_delivery { value }
    }
}

macro_rules! delivery_getter {
    ($h:expr, $fallback:expr, |$d:ident| $body:expr) => {
        // SAFETY: forwarded from the contract of the function this expands in.
        guard_or($fallback, || {
            unsafe { borrow($h) }.map_or($fallback, |h| {
                let $d = &h.value;
                $body
            })
        })
    };
}

/// `Delivery::delivery_id`: the session-scoped id a disposition names.
///
/// # Safety
///
/// `d` is NULL or a live delivery.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_delivery_id(d: *const weida_amqp_delivery) -> u32 {
    delivery_getter!(d, 0, |x| x.delivery_id)
}

/// `Delivery::delivery_tag`: the sender's tag, up to 32 bytes, empty where
/// the sender sent none. `len_out` (NULL allowed) receives the byte count.
/// Valid until the delivery is dropped; NULL for NULL.
///
/// # Safety
///
/// `d` is NULL or a live delivery; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_delivery_tag(
    d: *const weida_amqp_delivery,
    len_out: *mut usize,
) -> *const u8 {
    guard_ptr(|| {
        // SAFETY: forwarded from this function's contract.
        let Ok(d) = (unsafe { borrow(d) }) else {
            // SAFETY: forwarded from this function's contract.
            return unsafe { Texts::none(len_out) }.cast();
        };
        if !len_out.is_null() {
            // SAFETY: by this function's contract a non-NULL `len_out` is
            // writable.
            unsafe { len_out.write(d.value.delivery_tag.len()) };
        }
        d.value.delivery_tag.as_ptr()
    })
}

/// `Delivery::message_format`: 0, the one format Part 3 defines.
///
/// # Safety
///
/// `d` is NULL or a live delivery.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_delivery_message_format(d: *const weida_amqp_delivery) -> u32 {
    delivery_getter!(d, 0, |x| x.message_format)
}

/// `Delivery::settled`: 1 when the sender settled the delivery as it sent
/// it (no disposition is wanted), 0 otherwise; 0 for NULL.
///
/// # Safety
///
/// `d` is NULL or a live delivery.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_delivery_settled(d: *const weida_amqp_delivery) -> c_int {
    delivery_getter!(d, 0, |x| c_int::from(x.settled))
}

/// `Delivery::handle`: this end's handle of the link it arrived on.
///
/// # Safety
///
/// `d` is NULL or a live delivery.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_delivery_handle(d: *const weida_amqp_delivery) -> u32 {
    delivery_getter!(d, 0, |x| x.handle)
}

/// `Delivery::payload`: the message's octets. `len_out` (NULL allowed)
/// receives the byte count (`Delivery::len`; 0 is `Delivery::is_empty`).
/// Valid until the delivery is dropped; NULL for NULL.
///
/// # Safety
///
/// `d` is NULL or a live delivery; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_delivery_payload(
    d: *const weida_amqp_delivery,
    len_out: *mut usize,
) -> *const u8 {
    guard_ptr(|| {
        // SAFETY: forwarded from this function's contract.
        let Ok(d) = (unsafe { borrow(d) }) else {
            // SAFETY: forwarded from this function's contract.
            return unsafe { Texts::none(len_out) }.cast();
        };
        if !len_out.is_null() {
            // SAFETY: by this function's contract a non-NULL `len_out` is
            // writable.
            unsafe { len_out.write(d.value.len()) };
        }
        d.value.payload().as_ptr()
    })
}

/// Decodes the delivery's payload into a new message (`Delivery::message`,
/// `Delivery::decoded`). A payload that does not decode is
/// `-WEIDA_AMQP_EDECODE`; the delivery is unchanged and may be settled as
/// rejected. `bare_offset_out`, `bare_len_out` and `used_out` (each NULL
/// allowed) receive the bare message's place in the payload and the octets
/// the whole message occupied, as `weida_amqp_message_decode` says.
/// Release the message with `weida_amqp_message_drop`.
///
/// # Safety
///
/// `d` is NULL or a live delivery; `out` and the other outputs are NULL
/// (where allowed) or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_delivery_message(
    d: *const weida_amqp_delivery,
    out: *mut *mut weida_amqp_message,
    bare_offset_out: *mut usize,
    bare_len_out: *mut usize,
    used_out: *mut usize,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let d = unsafe { borrow(d) }?;
        // SAFETY: forwarded from this function's contract.
        let message =
            unsafe { decode_into(d.value.payload(), bare_offset_out, bare_len_out, used_out) }?;
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, into_handle(message)) };
        Ok(0)
    })
}

/// Releases a delivery. NULL does nothing.
///
/// # Safety
///
/// `d` is NULL or a live delivery, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_delivery_drop(d: *mut weida_amqp_delivery) {
    // SAFETY: forwarded from this function's contract.
    guard_void(|| drop(unsafe { release(d) }));
}

/// What a sender learned about the message it sent (`Sent`): read only.
pub struct weida_amqp_sent {
    value: Sent,
}

impl weida_amqp_sent {
    pub(crate) fn new(value: Sent) -> weida_amqp_sent {
        weida_amqp_sent { value }
    }
}

/// `Sent::delivery_id`: the id a disposition from the peer will name.
///
/// # Safety
///
/// `s` is NULL or a live result.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_sent_delivery_id(s: *const weida_amqp_sent) -> u32 {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || {
        unsafe { borrow(s) }.map_or(0, |s| s.value.delivery_id)
    })
}

/// `Sent::delivery_tag`: the tag this end chose. `len_out` (NULL allowed)
/// receives the byte count. Valid until the result is dropped.
///
/// # Safety
///
/// `s` is NULL or a live result; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_sent_delivery_tag(
    s: *const weida_amqp_sent,
    len_out: *mut usize,
) -> *const u8 {
    guard_ptr(|| {
        // SAFETY: forwarded from this function's contract.
        let Ok(s) = (unsafe { borrow(s) }) else {
            // SAFETY: forwarded from this function's contract.
            return unsafe { Texts::none(len_out) }.cast();
        };
        if !len_out.is_null() {
            // SAFETY: by this function's contract a non-NULL `len_out` is
            // writable.
            unsafe { len_out.write(s.value.delivery_tag.len()) };
        }
        s.value.delivery_tag.as_ptr()
    })
}

/// `Sent::frames`: how many `transfer` frames the message took.
///
/// # Safety
///
/// `s` is NULL or a live result.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_sent_frames(s: *const weida_amqp_sent) -> usize {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || unsafe { borrow(s) }.map_or(0, |s| s.value.frames))
}

/// `Sent::settled`: 1 when the message went out settled (no disposition is
/// coming), 0 otherwise; 0 for NULL.
///
/// # Safety
///
/// `s` is NULL or a live result.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_sent_settled(s: *const weida_amqp_sent) -> c_int {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || {
        unsafe { borrow(s) }.map_or(0, |s| c_int::from(s.value.settled))
    })
}

/// Releases a send result. NULL does nothing.
///
/// # Safety
///
/// `s` is NULL or a live result, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_sent_drop(s: *mut weida_amqp_sent) {
    // SAFETY: forwarded from this function's contract.
    guard_void(|| drop(unsafe { release(s) }));
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::{WEIDA_AMQP_ECONFIGURATION, WEIDA_AMQP_EDECODE, WEIDA_AMQP_EENCODE};
    use crate::machinery::WEIDA_AMQP_EINVAL;
    use crate::values::{WEIDA_AMQP_VALUE_MAP, WEIDA_AMQP_VALUE_STRING};
    use std::ptr::{null, null_mut};

    fn message() -> *mut weida_amqp_message {
        let mut m = null_mut();
        // SAFETY: a writable out-parameter.
        assert_eq!(unsafe { weida_amqp_message_new(&mut m) }, 0);
        m
    }

    fn encoded(value: &Value<'_>) -> Vec<u8> {
        weida_amqp_codec::encode::to_vec(value).expect("encodes")
    }

    fn view(ptr: *const u8, len: usize) -> Vec<u8> {
        assert!(!ptr.is_null());
        // SAFETY: a getter's non-NULL result points to `len` bytes.
        unsafe { std::slice::from_raw_parts(ptr, len) }.to_vec()
    }

    #[test]
    fn every_section_survives_encode_and_decode() {
        let m = message();
        let annotations = encoded(&Value::Map(vec![(Value::Symbol("x-opt"), Value::Uint(1))]));
        // SAFETY: live handles, C strings and readable bytes; dropped once.
        unsafe {
            assert_eq!(weida_amqp_message_set_durable(m, 1), 0);
            assert_eq!(weida_amqp_message_set_priority(m, 9), 0);
            assert_eq!(weida_amqp_message_set_ttl_ms(m, 5000), 0);
            assert_eq!(weida_amqp_message_set_first_acquirer(m, 1), 0);
            assert_eq!(weida_amqp_message_set_delivery_count(m, 2), 0);
            assert_eq!(weida_amqp_message_set_reply_to(m, c"inbox".as_ptr()), 0);
            assert_eq!(weida_amqp_message_set_user_id(m, b"u".as_ptr(), 1), 0);
            assert_eq!(
                weida_amqp_message_set_message_id_uuid(m, [7u8; 16].as_ptr()),
                0
            );
            assert_eq!(weida_amqp_message_set_correlation_id_ulong(m, 42), 0);
            assert_eq!(weida_amqp_message_set_creation_time(m, -86_400_000), 0);
            assert_eq!(weida_amqp_message_set_group_sequence(m, 3), 0);
            assert_eq!(
                weida_amqp_message_set_message_annotations(
                    m,
                    annotations.as_ptr(),
                    annotations.len()
                ),
                0
            );
            assert_eq!(
                weida_amqp_message_set_footer(m, annotations.as_ptr(), annotations.len()),
                0
            );
            assert_eq!(weida_amqp_message_add_body_data(m, b"one".as_ptr(), 3), 0);
            assert_eq!(weida_amqp_message_add_body_data(m, b"two".as_ptr(), 3), 0);
            assert_eq!(
                weida_amqp_message_set_property_boolean(m, c"flag".as_ptr(), 1),
                0
            );
            assert_eq!(
                weida_amqp_message_set_property_long(m, c"n".as_ptr(), -5),
                0
            );
            assert_eq!(
                weida_amqp_message_set_property_string(m, c"s".as_ptr(), c"v".as_ptr()),
                0
            );
            // Setting a key again replaces it.
            assert_eq!(weida_amqp_message_set_property_long(m, c"n".as_ptr(), 6), 0);

            let mut payload = null_mut();
            assert_eq!(weida_amqp_message_encode(m, &mut payload), 0);
            let mut len = 0;
            let wire = view(weida_amqp_bytes_data(payload, &mut len), len);
            let mut back = null_mut();
            let (mut offset, mut bare, mut used) = (0, 0, 0);
            assert_eq!(
                weida_amqp_message_decode(
                    wire.as_ptr(),
                    wire.len(),
                    &mut back,
                    &mut offset,
                    &mut bare,
                    &mut used
                ),
                0
            );
            assert_eq!(used, wire.len());
            assert!(bare > 0 && offset + bare <= wire.len());

            assert_eq!(weida_amqp_message_has_header(back), 1);
            assert_eq!(weida_amqp_message_durable(back), 1);
            assert_eq!(weida_amqp_message_priority(back), 9);
            assert_eq!(weida_amqp_message_ttl_ms(back), 5000);
            assert_eq!(weida_amqp_message_first_acquirer(back), 1);
            assert_eq!(weida_amqp_message_delivery_count(back), 2);
            let mut n = 0;
            let reply_to = weida_amqp_message_reply_to(back, &mut n);
            assert_eq!(
                std::ffi::CStr::from_ptr(reply_to).to_str().expect("UTF-8"),
                "inbox"
            );
            assert_eq!(n, 5);
            assert_eq!(view(weida_amqp_message_user_id(back, &mut n), n), b"u");
            assert_eq!(
                weida_amqp_message_message_id_kind(back),
                WEIDA_AMQP_MESSAGE_ID_UUID
            );
            let mut uuid = [0u8; 16];
            assert_eq!(
                weida_amqp_message_message_id_uuid(back, uuid.as_mut_ptr()),
                1
            );
            assert_eq!(uuid, [7u8; 16]);
            let mut id = 0;
            assert_eq!(weida_amqp_message_correlation_id_ulong(back, &mut id), 1);
            assert_eq!(id, 42);
            assert!(weida_amqp_message_correlation_id_string(back, &mut n).is_null());
            let mut created = 0;
            assert_eq!(weida_amqp_message_creation_time(back, &mut created), 1);
            assert_eq!(created, -86_400_000);
            let mut expiry = 0;
            assert_eq!(
                weida_amqp_message_absolute_expiry_time(back, &mut expiry),
                0
            );
            assert_eq!(
                view(weida_amqp_message_message_annotations(back, &mut n), n),
                annotations
            );
            assert_eq!(
                view(weida_amqp_message_footer(back, &mut n), n),
                annotations
            );
            assert!(weida_amqp_message_delivery_annotations(back, &mut n).is_null());
            assert_eq!(weida_amqp_message_body_kind(back), WEIDA_AMQP_BODY_DATA);
            assert_eq!(weida_amqp_message_body_count(back), 2);
            assert_eq!(
                view(weida_amqp_message_body_data(back, 1, &mut n), n),
                b"two"
            );
            assert!(weida_amqp_message_body_data(back, 2, &mut n).is_null());

            assert_eq!(weida_amqp_message_property_count(back), 3);
            let mut flag = 0;
            assert_eq!(weida_amqp_message_property_boolean(back, 0, &mut flag), 1);
            assert_eq!(flag, 1);
            let mut long = 0;
            assert_eq!(weida_amqp_message_property_long(back, 1, &mut long), 1);
            assert_eq!(long, 6);
            assert_eq!(
                weida_amqp_message_property_kind(back, 2),
                WEIDA_AMQP_VALUE_STRING
            );
            assert_eq!(weida_amqp_message_property_long(back, 2, &mut long), 0);
            let s = weida_amqp_message_property_string(back, 2, &mut n);
            assert_eq!(std::ffi::CStr::from_ptr(s).to_str().expect("UTF-8"), "v");
            assert_eq!(weida_amqp_message_property_kind(back, 3), -1);
            assert_eq!(
                weida_amqp_message_remove_property(back, c"flag".as_ptr()),
                1
            );
            assert_eq!(weida_amqp_message_property_count(back), 2);

            // A getter's pointer outlives the next setter.
            let before = weida_amqp_message_reply_to(back, &mut n);
            assert_eq!(weida_amqp_message_set_reply_to(back, c"other".as_ptr()), 0);
            assert_eq!(
                std::ffi::CStr::from_ptr(before).to_str().expect("UTF-8"),
                "inbox"
            );

            weida_amqp_message_drop(back);
            weida_amqp_bytes_drop(payload);
            weida_amqp_message_drop(m);
        }
    }

    #[test]
    fn a_value_body_and_a_sequence_body_cross_as_encoded_bytes() {
        let map = encoded(&Value::Map(vec![(Value::String("k"), Value::Long(1))]));
        let list = encoded(&Value::List(vec![Value::Uint(1), Value::Uint(2)]));
        let mut m = null_mut();
        // SAFETY: live handles and readable bytes; dropped once.
        unsafe {
            assert_eq!(
                weida_amqp_message_new_value(map.as_ptr(), map.len(), &mut m),
                0
            );
            assert_eq!(weida_amqp_message_body_kind(m), WEIDA_AMQP_BODY_VALUE);
            assert_eq!(weida_amqp_message_body_value_kind(m), WEIDA_AMQP_VALUE_MAP);
            let mut n = 0;
            assert_eq!(view(weida_amqp_message_body_encoded(m, 0, &mut n), n), map);
            assert!(weida_amqp_message_body_value_string(m, &mut n).is_null());
            assert_eq!(
                weida_amqp_message_add_body_sequence(m, list.as_ptr(), list.len()),
                -WEIDA_AMQP_ECONFIGURATION,
                "not a mix"
            );
            assert_eq!(weida_amqp_message_clear_body(m), 0);
            assert_eq!(
                weida_amqp_message_add_body_sequence(m, list.as_ptr(), list.len()),
                0
            );
            assert_eq!(
                weida_amqp_message_add_body_sequence(m, list.as_ptr(), list.len()),
                0
            );
            assert_eq!(weida_amqp_message_body_kind(m), WEIDA_AMQP_BODY_SEQUENCE);
            assert_eq!(weida_amqp_message_body_count(m), 2);
            let mut wire = null_mut();
            assert_eq!(weida_amqp_message_encode(m, &mut wire), 0);
            let mut len = 0;
            let bytes = view(weida_amqp_bytes_data(wire, &mut len), len);
            let mut back = null_mut();
            assert_eq!(
                weida_amqp_message_decode(
                    bytes.as_ptr(),
                    bytes.len(),
                    &mut back,
                    null_mut(),
                    null_mut(),
                    null_mut()
                ),
                0
            );
            assert_eq!(
                view(weida_amqp_message_body_encoded(back, 1, &mut n), n),
                list
            );
            weida_amqp_message_drop(back);
            weida_amqp_bytes_drop(wire);
            weida_amqp_message_drop(m);
        }
    }

    #[test]
    fn what_the_builder_cannot_hold_is_refused_with_its_reason() {
        let m = message();
        let uint = encoded(&Value::Uint(1));
        let list = encoded(&Value::List(vec![]));
        let map = encoded(&Value::Map(vec![]));
        // SAFETY: live handles, C strings and readable bytes; dropped once.
        unsafe {
            // Annotations and the footer are maps.
            for set in [
                weida_amqp_message_set_delivery_annotations,
                weida_amqp_message_set_message_annotations,
                weida_amqp_message_set_footer,
            ] {
                assert_eq!(
                    set(m, uint.as_ptr(), uint.len()),
                    -WEIDA_AMQP_ECONFIGURATION
                );
                assert_eq!(set(m, [0xff].as_ptr(), 1), -WEIDA_AMQP_EDECODE);
                assert_eq!(set(m, map.as_ptr(), map.len()), 0);
                assert_eq!(set(m, null(), 0), 0, "NULL removes the section");
            }
            // Application properties are simple values.
            for refused in [&list, &map] {
                assert_eq!(
                    weida_amqp_message_set_property_encoded(
                        m,
                        c"k".as_ptr(),
                        refused.as_ptr(),
                        refused.len()
                    ),
                    -WEIDA_AMQP_ECONFIGURATION
                );
            }
            assert_eq!(
                weida_amqp_message_set_property_encoded(m, c"k".as_ptr(), [0xff].as_ptr(), 1),
                -WEIDA_AMQP_EDECODE
            );
            assert_eq!(
                weida_amqp_message_set_property_encoded(
                    m,
                    c"k".as_ptr(),
                    uint.as_ptr(),
                    uint.len()
                ),
                0
            );
            assert_eq!(weida_amqp_message_property_count(m), 1);
            // A sequence section is a list; the three body kinds do not mix.
            assert_eq!(
                weida_amqp_message_add_body_sequence(m, uint.as_ptr(), uint.len()),
                -WEIDA_AMQP_ECONFIGURATION
            );
            assert_eq!(weida_amqp_message_add_body_data(m, b"d".as_ptr(), 1), 0);
            assert_eq!(
                weida_amqp_message_add_body_sequence(m, list.as_ptr(), list.len()),
                -WEIDA_AMQP_ECONFIGURATION
            );
            assert_eq!(
                weida_amqp_message_set_body_value(m, [0xff].as_ptr(), 1),
                -WEIDA_AMQP_EDECODE
            );
            // A ttl is a `uint`; a symbol is ASCII; a required pointer is not NULL.
            assert_eq!(
                weida_amqp_message_set_ttl_ms(m, i64::from(u32::MAX) + 1),
                -WEIDA_AMQP_EINVAL
            );
            assert_eq!(weida_amqp_message_set_ttl_ms(m, -1), 0);
            assert_eq!(weida_amqp_message_ttl_ms(m), -1);
            assert_eq!(
                weida_amqp_message_set_property_symbol(m, c"k".as_ptr(), c"caf\u{e9}".as_ptr()),
                -WEIDA_AMQP_EENCODE
            );
            assert_eq!(
                weida_amqp_message_set_property_string(m, null(), c"v".as_ptr()),
                -WEIDA_AMQP_EINVAL
            );
            assert_eq!(
                weida_amqp_message_set_message_id_uuid(m, null()),
                -WEIDA_AMQP_EINVAL
            );
            // Bytes that are not a message do not decode.
            let mut out = null_mut();
            assert_eq!(
                weida_amqp_message_decode(
                    [0x00, 0x53, 0x70, 0xff].as_ptr(),
                    4,
                    &mut out,
                    null_mut(),
                    null_mut(),
                    null_mut()
                ),
                -WEIDA_AMQP_EDECODE
            );
            assert!(out.is_null());
            weida_amqp_message_drop(m);
        }
    }
}
