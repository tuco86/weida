//! What an application publishes (`Message`, a builder) and what it receives
//! (`Delivery`, read only) (docs/c/mqtt.md, "Messages"; R7, R8).

use std::ffi::{c_char, c_int};
use std::sync::Mutex;

use weida_c_core::{
    CText, borrow, bytes, cstr, guard, guard_or, guard_ptr, guard_void, into_handle, out_ptr,
    release, text_out, write_out,
};
use weida_mqtt_rs::{Bytes, Delivery, Message, RetainedOrigin};

use crate::error::fail;
use crate::limits::weida_mqtt_server_limits;
use crate::values::{payload_format, payload_format_wire, qos, qos_wire};
use weida_c_core::value::{
    Builder, ms, optional, optional_bytes, optional_str, try_update, update,
};

/// `RetainedOrigin::Retained`: the server's retained-message cache.
pub const WEIDA_MQTT_ORIGIN_RETAINED: c_int = 0;
/// `RetainedOrigin::Live`: forwarded live while the subscription was in
/// place.
pub const WEIDA_MQTT_ORIGIN_LIVE: c_int = 1;
/// `RetainedOrigin::Unknowable`: Retain As Published was set, so nothing in
/// the packet says where this copy came from.
pub const WEIDA_MQTT_ORIGIN_UNKNOWABLE: c_int = 2;

/// An Application Message to publish (`Message`) under construction. The
/// publish functions copy it, so it may be changed and published again.
pub struct weida_mqtt_message {
    value: Mutex<Message>,
}

impl Builder for weida_mqtt_message {
    type Value = Message;
    fn cell(&self) -> &Mutex<Message> {
        &self.value
    }
}

/// Creates a QoS 0 message on `topic` (`Message::new`); the payload is
/// copied now. Release the result with `weida_mqtt_message_drop`.
///
/// # Safety
///
/// `topic` is NULL or a NUL-terminated string; `data` is NULL (only with
/// `len == 0`) or `len` readable bytes; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_message_new(
    topic: *const c_char,
    data: *const u8,
    len: usize,
    out: *mut *mut weida_mqtt_message,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let (topic, data) = unsafe { (cstr(topic)?, bytes(data, len)?) };
        let message = Message::new(topic, Bytes::copy_from_slice(data));
        // SAFETY: `out` passed `out_ptr`.
        unsafe {
            write_out(
                out,
                into_handle(weida_mqtt_message {
                    value: Mutex::new(message),
                }),
            );
        };
        Ok(0)
    })
}

/// Creates the **delete** of a topic's retained message
/// (`Message::delete_retained`): RETAIN 1 and a zero-length payload. The QoS
/// is 0 until `weida_mqtt_message_set_qos` says otherwise; a delete that
/// must happen is a delete at QoS 1 or above.
///
/// # Safety
///
/// `topic` is NULL or a NUL-terminated string; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_message_delete_retained(
    topic: *const c_char,
    out: *mut *mut weida_mqtt_message,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let topic = unsafe { cstr(topic) }?;
        let message = Message::delete_retained(topic);
        // SAFETY: `out` passed `out_ptr`.
        unsafe {
            write_out(
                out,
                into_handle(weida_mqtt_message {
                    value: Mutex::new(message),
                }),
            );
        };
        Ok(0)
    })
}

/// Sets `Message::qos` (`Message::at`) to a `WEIDA_MQTT_QOS_*` constant; any
/// other value is `-WEIDA_MQTT_EINVAL`.
///
/// # Safety
///
/// `m` is NULL or a live message.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_message_set_qos(
    m: *const weida_mqtt_message,
    v: c_int,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { try_update(m, |x| qos(v).map(|v| x.qos = v)) }
}

/// Sets `Message::retain` (`Message::retained`): 0 is false, any other value
/// true.
///
/// # Safety
///
/// `m` is NULL or a live message.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_message_set_retain(
    m: *const weida_mqtt_message,
    v: c_int,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(m, |x| x.retain = v != 0) }
}

/// Sets `Message::payload_format_indicator` to a `WEIDA_MQTT_PAYLOAD_FORMAT_*`
/// constant, or none for a negative value (R7). Any other value is
/// `-WEIDA_MQTT_EINVAL`.
///
/// # Safety
///
/// `m` is NULL or a live message.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_message_set_payload_format(
    m: *const weida_mqtt_message,
    v: c_int,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe {
        try_update(m, |x| {
            x.payload_format_indicator = if v < 0 {
                None
            } else {
                Some(payload_format(v)?)
            };
            Ok(())
        })
    }
}

/// Sets `Message::message_expiry` in milliseconds, or none for a negative
/// value (R7): how long the server holds an undelivered copy. The wire
/// carries whole seconds; a value the four-byte count cannot hold fails the
/// publish with `-WEIDA_MQTT_ECONFIGURATION`.
///
/// # Safety
///
/// `m` is NULL or a live message.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_message_set_message_expiry_ms(
    m: *const weida_mqtt_message,
    v: i64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(m, |x| x.message_expiry = optional(v).map(ms)) }
}

/// Sets `Message::content_type`; NULL clears it.
///
/// # Safety
///
/// `m` is NULL or a live message; `v` is NULL or a NUL-terminated string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_message_set_content_type(
    m: *const weida_mqtt_message,
    v: *const c_char,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let v = unsafe { optional_str(v) }?;
        // SAFETY: forwarded from this function's contract.
        match unsafe { update(m, |x| x.content_type = v) } {
            0 => Ok(0),
            code => Err(code),
        }
    })
}

/// Sets `Message::response_topic`; NULL clears it.
///
/// # Safety
///
/// `m` is NULL or a live message; `v` is NULL or a NUL-terminated string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_message_set_response_topic(
    m: *const weida_mqtt_message,
    v: *const c_char,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let v = unsafe { optional_str(v) }?;
        // SAFETY: forwarded from this function's contract.
        match unsafe { update(m, |x| x.response_topic = v) } {
            0 => Ok(0),
            code => Err(code),
        }
    })
}

/// Sets `Message::correlation_data`, copied now; NULL with `len == 0`
/// clears it, a non-NULL pointer with `len == 0` sets it empty.
///
/// # Safety
///
/// `m` is NULL or a live message; `data` is NULL or `len` readable bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_message_set_correlation_data(
    m: *const weida_mqtt_message,
    data: *const u8,
    len: usize,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let v = unsafe { optional_bytes(data, len) }?;
        // SAFETY: forwarded from this function's contract.
        match unsafe { update(m, |x| x.correlation_data = v) } {
            0 => Ok(0),
            code => Err(code),
        }
    })
}

/// Appends one `User Property` pair to `Message::user_properties`, which
/// the server forwards unaltered and in order.
///
/// # Safety
///
/// `m` is NULL or a live message; `key` and `value` are NULL or
/// NUL-terminated strings.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_message_add_user_property(
    m: *const weida_mqtt_message,
    key: *const c_char,
    value: *const c_char,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let pair = unsafe { (cstr(key)?.to_owned(), cstr(value)?.to_owned()) };
        // SAFETY: forwarded from this function's contract.
        match unsafe { update(m, |x| x.user_properties.push(pair)) } {
            0 => Ok(0),
            code => Err(code),
        }
    })
}

/// `Message::check`: refuses what the server said it will not accept,
/// before the packet would reach the wire: a topic that is not a Topic
/// Name (`-WEIDA_MQTT_EINVALID_TOPIC`), a QoS above `Maximum QoS` or RETAIN
/// against `Retain Available` 0 (`-WEIDA_MQTT_EUNAVAILABLE`, with the code
/// the server would have sent in `weida_mqtt_last_error_reason`), an expiry
/// the wire cannot carry (`-WEIDA_MQTT_ECONFIGURATION`). The publish
/// functions do the same check themselves.
///
/// # Safety
///
/// `m` is NULL or a live message; `limits` is NULL or live server limits.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_message_check(
    m: *const weida_mqtt_message,
    limits: *const weida_mqtt_server_limits,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let (m, limits) = unsafe { (borrow(m)?, borrow(limits)?) };
        m.get().check(limits.limits()).map_err(fail)?;
        Ok(0)
    })
}

/// Releases a message. NULL does nothing.
///
/// # Safety
///
/// `m` is NULL or a live message, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_message_drop(m: *mut weida_mqtt_message) {
    // SAFETY: forwarded from this function's contract.
    guard_void(|| drop(unsafe { release(m) }));
}

/// A message the server delivered (`Delivery`), read only, owned: holding
/// it pins nothing of the connection.
pub struct weida_mqtt_delivery {
    delivery: Delivery,
    topic: CText,
    content_type: Option<CText>,
    response_topic: Option<CText>,
    correlation_data: Option<CText>,
    user_properties: Vec<(CText, CText)>,
}

impl weida_mqtt_delivery {
    pub(crate) fn new(delivery: Delivery) -> weida_mqtt_delivery {
        let properties = &delivery.properties;
        weida_mqtt_delivery {
            topic: CText::new(delivery.topic.as_str()),
            content_type: properties.content_type.as_deref().map(CText::new),
            response_topic: properties.response_topic.as_deref().map(CText::new),
            correlation_data: properties.correlation_data.as_deref().map(CText::new),
            user_properties: properties
                .user_properties
                .iter()
                .map(|(key, value)| (CText::new(key.as_str()), CText::new(value.as_str())))
                .collect(),
            delivery,
        }
    }
}

/// `Delivery::topic` (R7 string getter).
///
/// # Safety
///
/// `d` is NULL or a live delivery; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_delivery_topic(
    d: *const weida_mqtt_delivery,
    len_out: *mut usize,
) -> *const c_char {
    guard_ptr(|| {
        // SAFETY: forwarded from this function's contract.
        let Ok(d) = (unsafe { borrow(d) }) else {
            return std::ptr::null();
        };
        // SAFETY: forwarded from this function's contract; the text lives as
        // long as the handle.
        unsafe { text_out(Some(&d.topic), len_out) }
    })
}

/// `Delivery::payload`: the bytes (R7), `*len_out` of them; not NUL-valued
/// text. Never NULL for a live delivery, even when the payload is empty.
///
/// # Safety
///
/// `d` is NULL or a live delivery; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_delivery_payload(
    d: *const weida_mqtt_delivery,
    len_out: *mut usize,
) -> *const u8 {
    guard_ptr(|| {
        // SAFETY: forwarded from this function's contract.
        let Ok(d) = (unsafe { borrow(d) }) else {
            return std::ptr::null();
        };
        if !len_out.is_null() {
            // SAFETY: a non-NULL `len_out` is writable by the contract.
            unsafe { len_out.write(d.delivery.payload.len()) };
        }
        d.delivery.payload.as_ptr()
    })
}

/// `Delivery::qos`, a `WEIDA_MQTT_QOS_*` constant: the QoS it was
/// **delivered** at, which may be lower than it was published at. 0 for NULL.
///
/// # Safety
///
/// `d` is NULL or a live delivery.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_delivery_qos(d: *const weida_mqtt_delivery) -> c_int {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || {
        unsafe { borrow(d) }.map_or(0, |d| qos_wire(d.delivery.qos))
    })
}

/// `Delivery::retain`: 1 or 0; 0 for NULL.
///
/// # Safety
///
/// `d` is NULL or a live delivery.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_delivery_retain(d: *const weida_mqtt_delivery) -> c_int {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || {
        unsafe { borrow(d) }.map_or(0, |d| c_int::from(d.delivery.retain))
    })
}

/// `Delivery::dup`: 1 or 0; 0 for NULL. Reported because it is on the wire,
/// not because it deduplicates anything.
///
/// # Safety
///
/// `d` is NULL or a live delivery.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_delivery_dup(d: *const weida_mqtt_delivery) -> c_int {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || {
        unsafe { borrow(d) }.map_or(0, |d| c_int::from(d.delivery.dup))
    })
}

/// `Delivery::packet_id`: 1 and `*out` at QoS 1 and 2, 0 at QoS 0.
///
/// # Safety
///
/// `d` is NULL or a live delivery; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_delivery_packet_id(
    d: *const weida_mqtt_delivery,
    out: *mut u16,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let d = unsafe { borrow(d) }?;
        let Some(id) = d.delivery.packet_id else {
            return Ok(0);
        };
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, id) };
        Ok(1)
    })
}

/// `Delivery::origin`: where the delivery came from, as far as the protocol
/// can say, a `WEIDA_MQTT_ORIGIN_*` constant. `retain_as_published` is the
/// option of the subscription that matched (0 is false); with it set the
/// answer is always `WEIDA_MQTT_ORIGIN_UNKNOWABLE`.
///
/// # Safety
///
/// `d` is NULL or a live delivery.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_delivery_origin(
    d: *const weida_mqtt_delivery,
    retain_as_published: c_int,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let d = unsafe { borrow(d) }?;
        Ok(match d.delivery.origin(retain_as_published != 0) {
            RetainedOrigin::Retained => WEIDA_MQTT_ORIGIN_RETAINED,
            RetainedOrigin::Live => WEIDA_MQTT_ORIGIN_LIVE,
            RetainedOrigin::Unknowable => WEIDA_MQTT_ORIGIN_UNKNOWABLE,
        })
    })
}

/// `DeliveryProperties::payload_format_indicator`: 1 and a
/// `WEIDA_MQTT_PAYLOAD_FORMAT_*` constant in `*out`, or 0 when the publisher
/// sent none.
///
/// # Safety
///
/// `d` is NULL or a live delivery; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_delivery_payload_format(
    d: *const weida_mqtt_delivery,
    out: *mut c_int,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let d = unsafe { borrow(d) }?;
        let Some(format) = d.delivery.properties.payload_format_indicator else {
            return Ok(0);
        };
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, payload_format_wire(format)) };
        Ok(1)
    })
}

/// `DeliveryProperties::message_expiry_interval`, in microseconds (R7): 1
/// and `*out` when present, 0 when absent. It is what is left after the
/// server's waiting time.
///
/// # Safety
///
/// `d` is NULL or a live delivery; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_delivery_message_expiry_us(
    d: *const weida_mqtt_delivery,
    out: *mut u64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    match unsafe { borrow(d) } {
        Ok(d) => {
            let left = d
                .delivery
                .properties
                .message_expiry_interval
                .map(|seconds| std::time::Duration::from_secs(u64::from(seconds)));
            // SAFETY: forwarded from this function's contract.
            unsafe { crate::limits::duration_out(left, out) }
        }
        Err(code) => code,
    }
}

/// `DeliveryProperties::content_type` (R7 string getter), NULL when absent.
///
/// # Safety
///
/// `d` is NULL or a live delivery; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_delivery_content_type(
    d: *const weida_mqtt_delivery,
    len_out: *mut usize,
) -> *const c_char {
    guard_ptr(|| {
        // SAFETY: forwarded from this function's contract.
        let Ok(d) = (unsafe { borrow(d) }) else {
            return std::ptr::null();
        };
        // SAFETY: forwarded from this function's contract.
        unsafe { text_out(d.content_type.as_ref(), len_out) }
    })
}

/// `DeliveryProperties::response_topic` (R7 string getter), NULL when
/// absent.
///
/// # Safety
///
/// `d` is NULL or a live delivery; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_delivery_response_topic(
    d: *const weida_mqtt_delivery,
    len_out: *mut usize,
) -> *const c_char {
    guard_ptr(|| {
        // SAFETY: forwarded from this function's contract.
        let Ok(d) = (unsafe { borrow(d) }) else {
            return std::ptr::null();
        };
        // SAFETY: forwarded from this function's contract.
        unsafe { text_out(d.response_topic.as_ref(), len_out) }
    })
}

/// `DeliveryProperties::correlation_data`: the bytes, `*len_out` of them,
/// NULL when absent (an empty value is non-NULL with length 0).
///
/// # Safety
///
/// `d` is NULL or a live delivery; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_delivery_correlation_data(
    d: *const weida_mqtt_delivery,
    len_out: *mut usize,
) -> *const u8 {
    guard_ptr(|| {
        // SAFETY: forwarded from this function's contract.
        let Ok(d) = (unsafe { borrow(d) }) else {
            return std::ptr::null();
        };
        // SAFETY: forwarded from this function's contract.
        unsafe { text_out(d.correlation_data.as_ref(), len_out) }.cast()
    })
}

/// How many `User Property` pairs the delivery kept
/// (`DeliveryProperties::user_properties`); 0 for NULL.
///
/// # Safety
///
/// `d` is NULL or a live delivery.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_delivery_user_property_count(
    d: *const weida_mqtt_delivery,
) -> usize {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || {
        unsafe { borrow(d) }.map_or(0, |d| d.user_properties.len())
    })
}

/// The key of the `index`th `User Property` pair, in the order the publisher
/// sent them (R7 string getter); NULL past the end.
///
/// # Safety
///
/// `d` is NULL or a live delivery; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_delivery_user_property_key(
    d: *const weida_mqtt_delivery,
    index: usize,
    len_out: *mut usize,
) -> *const c_char {
    guard_ptr(|| {
        // SAFETY: forwarded from this function's contract.
        let Ok(d) = (unsafe { borrow(d) }) else {
            return std::ptr::null();
        };
        // SAFETY: forwarded from this function's contract.
        unsafe { text_out(d.user_properties.get(index).map(|(key, _)| key), len_out) }
    })
}

/// The value of the `index`th `User Property` pair (R7 string getter); NULL
/// past the end.
///
/// # Safety
///
/// `d` is NULL or a live delivery; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_delivery_user_property_value(
    d: *const weida_mqtt_delivery,
    index: usize,
    len_out: *mut usize,
) -> *const c_char {
    guard_ptr(|| {
        // SAFETY: forwarded from this function's contract.
        let Ok(d) = (unsafe { borrow(d) }) else {
            return std::ptr::null();
        };
        // SAFETY: forwarded from this function's contract.
        unsafe {
            text_out(
                d.user_properties.get(index).map(|(_, value)| value),
                len_out,
            )
        }
    })
}

/// How many Subscription Identifiers the delivery kept
/// (`DeliveryProperties::subscription_identifiers`); 0 for NULL.
///
/// # Safety
///
/// `d` is NULL or a live delivery.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_delivery_subscription_identifier_count(
    d: *const weida_mqtt_delivery,
) -> usize {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || {
        unsafe { borrow(d) }.map_or(0, |d| d.delivery.properties.subscription_identifiers.len())
    })
}

/// The `index`th Subscription Identifier; 0 past the end (0 is never a valid
/// identifier).
///
/// # Safety
///
/// `d` is NULL or a live delivery.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_delivery_subscription_identifier(
    d: *const weida_mqtt_delivery,
    index: usize,
) -> u32 {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || {
        unsafe { borrow(d) }.map_or(0, |d| {
            d.delivery
                .properties
                .subscription_identifiers
                .get(index)
                .copied()
                .unwrap_or(0)
        })
    })
}

/// `DeliveryProperties::truncated`: 1 when the delivery carried more `User
/// Property` pairs or Subscription Identifiers than the client's limits
/// keep, so the lists above hold the first of them; 0 otherwise and for
/// NULL.
///
/// # Safety
///
/// `d` is NULL or a live delivery.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_delivery_truncated(d: *const weida_mqtt_delivery) -> c_int {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || {
        unsafe { borrow(d) }.map_or(0, |d| c_int::from(d.delivery.properties.truncated))
    })
}

/// Releases a delivery. NULL does nothing.
///
/// # Safety
///
/// `d` is NULL or a live delivery, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_delivery_drop(d: *mut weida_mqtt_delivery) {
    // SAFETY: forwarded from this function's contract.
    guard_void(|| drop(unsafe { release(d) }));
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::{WEIDA_MQTT_ECONFIGURATION, WEIDA_MQTT_EINVALID_TOPIC};
    use crate::machinery::WEIDA_MQTT_EINVAL;
    use crate::values::{
        WEIDA_MQTT_PAYLOAD_FORMAT_UTF8, WEIDA_MQTT_QOS_AT_LEAST_ONCE, WEIDA_MQTT_QOS_EXACTLY_ONCE,
    };
    use std::time::Duration;
    use weida_mqtt_rs::{DeliveryProperties, PayloadFormat, QoS};

    fn message(topic: &std::ffi::CStr, payload: &[u8]) -> *mut weida_mqtt_message {
        let mut m = std::ptr::null_mut();
        // SAFETY: a NUL-terminated topic, readable bytes, a writable
        // out-parameter.
        assert_eq!(
            unsafe {
                weida_mqtt_message_new(topic.as_ptr(), payload.as_ptr(), payload.len(), &mut m)
            },
            0
        );
        m
    }

    fn read(m: *const weida_mqtt_message) -> Message {
        // SAFETY: a live message.
        unsafe { borrow(m) }.expect("live").get()
    }

    #[test]
    fn every_setter_lands_on_its_field() {
        let m = message(c"a/b", b"hello");
        // SAFETY: a live message, NUL-terminated strings, readable bytes.
        unsafe {
            assert_eq!(
                weida_mqtt_message_set_qos(m, WEIDA_MQTT_QOS_AT_LEAST_ONCE),
                0
            );
            assert_eq!(weida_mqtt_message_set_retain(m, 1), 0);
            assert_eq!(
                weida_mqtt_message_set_payload_format(m, WEIDA_MQTT_PAYLOAD_FORMAT_UTF8),
                0
            );
            assert_eq!(weida_mqtt_message_set_message_expiry_ms(m, 7_000), 0);
            assert_eq!(
                weida_mqtt_message_set_content_type(m, c"text/plain".as_ptr()),
                0
            );
            assert_eq!(weida_mqtt_message_set_response_topic(m, c"r/t".as_ptr()), 0);
            assert_eq!(
                weida_mqtt_message_set_correlation_data(m, b"id".as_ptr(), 2),
                0
            );
            assert_eq!(
                weida_mqtt_message_add_user_property(m, c"k1".as_ptr(), c"v1".as_ptr()),
                0
            );
            assert_eq!(
                weida_mqtt_message_add_user_property(m, c"k2".as_ptr(), c"v2".as_ptr()),
                0
            );
        }
        assert_eq!(
            read(m),
            Message {
                topic: "a/b".into(),
                payload: Bytes::from_static(b"hello"),
                qos: QoS::AtLeastOnce,
                retain: true,
                payload_format_indicator: Some(PayloadFormat::Utf8),
                message_expiry: Some(Duration::from_secs(7)),
                content_type: Some("text/plain".into()),
                response_topic: Some("r/t".into()),
                correlation_data: Some(b"id".to_vec()),
                user_properties: vec![("k1".into(), "v1".into()), ("k2".into(), "v2".into())],
            }
        );
        // SAFETY: a live message, dropped once.
        unsafe { weida_mqtt_message_drop(m) };
    }

    #[test]
    fn a_delete_is_a_retained_message_with_no_payload() {
        let mut m = std::ptr::null_mut();
        // SAFETY: a NUL-terminated topic and a writable out-parameter.
        unsafe {
            assert_eq!(
                weida_mqtt_message_delete_retained(c"gone".as_ptr(), &mut m),
                0
            );
            assert_eq!(
                weida_mqtt_message_set_qos(m, WEIDA_MQTT_QOS_EXACTLY_ONCE),
                0
            );
            weida_mqtt_message_drop(m);
        }
        let want = Message::delete_retained("gone").at(QoS::ExactlyOnce);
        assert!(want.retain && want.payload.is_empty());
    }

    #[test]
    fn arguments_outside_their_range_leave_the_message_alone() {
        let m = message(c"t", b"");
        // SAFETY: a live message; NULL on purpose.
        unsafe {
            assert_eq!(weida_mqtt_message_set_qos(m, 3), -WEIDA_MQTT_EINVAL);
            assert_eq!(
                weida_mqtt_message_set_payload_format(m, 2),
                -WEIDA_MQTT_EINVAL
            );
            assert_eq!(weida_mqtt_message_set_payload_format(m, -1), 0);
            assert_eq!(
                weida_mqtt_message_new(
                    std::ptr::null(),
                    std::ptr::null(),
                    0,
                    &mut std::ptr::null_mut()
                ),
                -WEIDA_MQTT_EINVAL
            );
            assert_eq!(
                weida_mqtt_message_new(
                    c"t".as_ptr(),
                    std::ptr::null(),
                    2,
                    &mut std::ptr::null_mut()
                ),
                -WEIDA_MQTT_EINVAL
            );
        }
        assert_eq!(read(m), Message::new("t", Bytes::new()));
        // SAFETY: a live message, dropped once.
        unsafe { weida_mqtt_message_drop(m) };
    }

    #[test]
    fn a_check_names_what_the_server_refuses() {
        use weida_mqtt_rs::ServerLimits;
        let limits = into_handle(crate::limits::weida_mqtt_server_limits::new(
            &ServerLimits {
                retain_available: false,
                ..ServerLimits::default()
            },
        ));
        let fine = message(c"a/b", b"x");
        let wild = message(c"a/+", b"x");
        let retained = message(c"a/b", b"x");
        // SAFETY: live handles.
        unsafe {
            assert_eq!(weida_mqtt_message_check(fine, limits), 0);
            assert_eq!(
                weida_mqtt_message_check(wild, limits),
                -WEIDA_MQTT_EINVALID_TOPIC
            );
            assert_eq!(weida_mqtt_message_set_retain(retained, 1), 0);
            assert_eq!(
                weida_mqtt_message_check(retained, limits),
                -crate::error::WEIDA_MQTT_EUNAVAILABLE
            );
            assert_eq!(weida_c_core::last_error_reason(), 0x9A);
            assert_eq!(weida_mqtt_message_set_message_expiry_ms(fine, i64::MAX), 0);
            assert_eq!(
                weida_mqtt_message_check(fine, limits),
                -WEIDA_MQTT_ECONFIGURATION
            );
            for m in [fine, wild, retained] {
                weida_mqtt_message_drop(m);
            }
            crate::limits::weida_mqtt_server_limits_drop(limits);
        }
    }

    fn delivery(properties: DeliveryProperties) -> *mut weida_mqtt_delivery {
        into_handle(weida_mqtt_delivery::new(Delivery {
            topic: "sensors/1".into(),
            payload: b"21.5".to_vec(),
            qos: QoS::AtLeastOnce,
            retain: true,
            dup: false,
            packet_id: Some(7),
            properties,
        }))
    }

    #[test]
    fn a_delivery_reads_back_through_its_getters() {
        let d = delivery(DeliveryProperties {
            payload_format_indicator: Some(PayloadFormat::Utf8),
            message_expiry_interval: Some(30),
            content_type: Some("text/plain".into()),
            response_topic: Some("reply".into()),
            correlation_data: Some(vec![0, 1, 0]),
            user_properties: vec![("k".into(), "v".into()), ("k".into(), "w".into())],
            subscription_identifiers: vec![5, 9],
            truncated: true,
        });
        let mut len = 0usize;
        let mut id = 0u16;
        let mut format = -1;
        let mut us = 0u64;
        // SAFETY: a live delivery and writable out-parameters.
        unsafe {
            let topic = weida_mqtt_delivery_topic(d, &mut len);
            assert_eq!(
                std::slice::from_raw_parts(topic.cast::<u8>(), len),
                b"sensors/1"
            );
            let payload = weida_mqtt_delivery_payload(d, &mut len);
            assert_eq!(std::slice::from_raw_parts(payload, len), b"21.5");
            assert_eq!(weida_mqtt_delivery_qos(d), WEIDA_MQTT_QOS_AT_LEAST_ONCE);
            assert_eq!(weida_mqtt_delivery_retain(d), 1);
            assert_eq!(weida_mqtt_delivery_dup(d), 0);
            assert_eq!(weida_mqtt_delivery_packet_id(d, &mut id), 1);
            assert_eq!(id, 7);
            assert_eq!(weida_mqtt_delivery_origin(d, 0), WEIDA_MQTT_ORIGIN_RETAINED);
            assert_eq!(
                weida_mqtt_delivery_origin(d, 1),
                WEIDA_MQTT_ORIGIN_UNKNOWABLE
            );
            assert_eq!(weida_mqtt_delivery_payload_format(d, &mut format), 1);
            assert_eq!(format, WEIDA_MQTT_PAYLOAD_FORMAT_UTF8);
            assert_eq!(weida_mqtt_delivery_message_expiry_us(d, &mut us), 1);
            assert_eq!(us, 30_000_000);
            let correlation = weida_mqtt_delivery_correlation_data(d, &mut len);
            assert_eq!(std::slice::from_raw_parts(correlation, len), [0, 1, 0]);
            assert_eq!(weida_mqtt_delivery_user_property_count(d), 2);
            let value = weida_mqtt_delivery_user_property_value(d, 1, &mut len);
            assert_eq!(std::slice::from_raw_parts(value.cast::<u8>(), len), b"w");
            assert!(weida_mqtt_delivery_user_property_key(d, 2, &mut len).is_null());
            assert_eq!(weida_mqtt_delivery_subscription_identifier_count(d), 2);
            assert_eq!(weida_mqtt_delivery_subscription_identifier(d, 1), 9);
            assert_eq!(weida_mqtt_delivery_subscription_identifier(d, 2), 0);
            assert_eq!(weida_mqtt_delivery_truncated(d), 1);
            weida_mqtt_delivery_drop(d);
        }
    }

    #[test]
    fn a_delivery_without_properties_has_none_and_an_empty_payload_is_not_null() {
        let d = into_handle(weida_mqtt_delivery::new(Delivery {
            topic: "t".into(),
            payload: Vec::new(),
            qos: QoS::AtMostOnce,
            retain: false,
            dup: false,
            packet_id: None,
            properties: DeliveryProperties::default(),
        }));
        let mut len = 9usize;
        let mut id = 0u16;
        let mut format = 0;
        // SAFETY: a live delivery and writable out-parameters.
        unsafe {
            assert!(!weida_mqtt_delivery_payload(d, &mut len).is_null());
            assert_eq!(len, 0);
            assert_eq!(weida_mqtt_delivery_packet_id(d, &mut id), 0);
            assert_eq!(weida_mqtt_delivery_payload_format(d, &mut format), 0);
            assert!(weida_mqtt_delivery_content_type(d, std::ptr::null_mut()).is_null());
            assert!(weida_mqtt_delivery_correlation_data(d, &mut len).is_null());
            assert_eq!(weida_mqtt_delivery_origin(d, 0), WEIDA_MQTT_ORIGIN_LIVE);
            weida_mqtt_delivery_drop(d);
            assert!(weida_mqtt_delivery_topic(std::ptr::null(), &mut len).is_null());
        }
    }
}
