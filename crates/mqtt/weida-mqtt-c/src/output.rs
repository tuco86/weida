//! Small read-only handles an op or a call hands out: the reason codes of an
//! acknowledgement and an owned text (docs/c/mqtt.md, "Results").

use std::ffi::{c_char, c_int};

use weida_c_core::{CText, borrow, guard_or, guard_ptr, guard_void, release, text_out};

/// The reason codes of a SUBACK or an UNSUBACK: one per filter, in the order
/// the filters were sent ([MQTT-3.9.3-1], [MQTT-3.11.3-1]), read only. A
/// failure for one filter leaves the others granted, so the op as a whole
/// does not fail when one is refused: read every code.
pub struct weida_mqtt_reason_codes {
    codes: Vec<u8>,
}

impl weida_mqtt_reason_codes {
    pub(crate) fn new(codes: Vec<u8>) -> weida_mqtt_reason_codes {
        weida_mqtt_reason_codes { codes }
    }
}

/// How many codes there are (one per filter sent); 0 for NULL.
///
/// # Safety
///
/// `c` is NULL or live codes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_reason_codes_len(c: *const weida_mqtt_reason_codes) -> usize {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || unsafe { borrow(c) }.map_or(0, |c| c.codes.len()))
}

/// The `index`th code, the byte of a `WEIDA_MQTT_SUBACK_*` or
/// `WEIDA_MQTT_UNSUBACK_*` constant: below 0x80 is a success (a SUBACK's
/// first three are the QoS granted, which may be lower than asked for),
/// 0x80 and above a failure for that filter. -1 past the end.
///
/// # Safety
///
/// `c` is NULL or live codes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_reason_codes_at(
    c: *const weida_mqtt_reason_codes,
    index: usize,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    guard_or(-1, || {
        unsafe { borrow(c) }.map_or(-1, |c| c.codes.get(index).map_or(-1, |b| c_int::from(*b)))
    })
}

/// Releases reason codes. NULL does nothing.
///
/// # Safety
///
/// `c` is NULL or live codes, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_reason_codes_drop(c: *mut weida_mqtt_reason_codes) {
    // SAFETY: forwarded from this function's contract.
    guard_void(|| drop(unsafe { release(c) }));
}

/// An owned text a call hands out (R7): NUL-terminated with its exact byte
/// length, so an interior NUL is representable.
pub struct weida_mqtt_text {
    text: CText,
}

impl weida_mqtt_text {
    pub(crate) fn new(text: &str) -> weida_mqtt_text {
        weida_mqtt_text {
            text: CText::new(text),
        }
    }
}

/// The text (R7 string getter); `len_out` (NULL allowed) receives its byte
/// length. Valid until the handle is dropped; NULL for NULL.
///
/// # Safety
///
/// `t` is NULL or a live text; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_text_data(
    t: *const weida_mqtt_text,
    len_out: *mut usize,
) -> *const c_char {
    guard_ptr(|| {
        // SAFETY: forwarded from this function's contract.
        let Ok(t) = (unsafe { borrow(t) }) else {
            return std::ptr::null();
        };
        // SAFETY: forwarded from this function's contract; the text lives as
        // long as the handle.
        unsafe { text_out(Some(&t.text), len_out) }
    })
}

/// Releases a text. NULL does nothing.
///
/// # Safety
///
/// `t` is NULL or a live text, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_text_drop(t: *mut weida_mqtt_text) {
    // SAFETY: forwarded from this function's contract.
    guard_void(|| drop(unsafe { release(t) }));
}
