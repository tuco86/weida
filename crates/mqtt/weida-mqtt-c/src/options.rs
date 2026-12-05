//! What a client declares in CONNECT: `WillMessage` and `ConnectOptions`
//! as builders (docs/c/mqtt.md, "Options"; R7).

use std::ffi::{c_char, c_int};
use std::sync::Mutex;

use weida_c_core::{borrow, bytes, cstr, guard, guard_or, guard_void, out_ptr, release, write_out};
use weida_mqtt_rs::{ConnectOptions, WillMessage};

use crate::error::fail;
use crate::limits::weida_mqtt_limits;
use crate::tls::weida_mqtt_tls_client;
use crate::values::qos;
use weida_c_core::value::{
    Builder, create, ms, optional, optional_bytes, optional_str, try_update, update,
    value_or_default,
};

/// The Will (`WillMessage`) under construction: one setter per field. Set on
/// the connection options with `weida_mqtt_connect_options_set_will`, which
/// copies it.
pub struct weida_mqtt_will {
    value: Mutex<WillMessage>,
}

impl Builder for weida_mqtt_will {
    type Value = WillMessage;
    fn cell(&self) -> &Mutex<WillMessage> {
        &self.value
    }
}

/// Creates an empty Will: no topic, an empty payload, QoS 0, not retained.
/// The topic is required: `weida_mqtt_connect_options_validate` refuses a
/// Will without a valid Topic Name. Release the result with
/// `weida_mqtt_will_drop`.
///
/// # Safety
///
/// `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_will_new(out: *mut *mut weida_mqtt_will) -> c_int {
    create(
        out,
        weida_mqtt_will {
            value: Mutex::new(WillMessage::default()),
        },
    )
}

/// Sets `WillMessage::topic`: a Topic Name, no wildcards.
///
/// # Safety
///
/// `w` is NULL or a live Will; `topic` is NULL or a NUL-terminated string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_will_set_topic(
    w: *const weida_mqtt_will,
    topic: *const c_char,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let topic = unsafe { cstr(topic) }?.to_owned();
        // SAFETY: forwarded from this function's contract.
        match unsafe { update(w, |x| x.topic = topic) } {
            0 => Ok(0),
            code => Err(code),
        }
    })
}

/// Sets `WillMessage::payload`: opaque bytes, copied now.
///
/// # Safety
///
/// `w` is NULL or a live Will; `data` is NULL (only with `len == 0`) or
/// `len` readable bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_will_set_payload(
    w: *const weida_mqtt_will,
    data: *const u8,
    len: usize,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let payload = unsafe { bytes(data, len) }?.to_vec();
        // SAFETY: forwarded from this function's contract.
        match unsafe { update(w, |x| x.payload = payload) } {
            0 => Ok(0),
            code => Err(code),
        }
    })
}

/// Sets `WillMessage::qos` to a `WEIDA_MQTT_QOS_*` constant; any other value
/// is `-WEIDA_MQTT_EINVAL`.
///
/// # Safety
///
/// `w` is NULL or a live Will.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_will_set_qos(w: *const weida_mqtt_will, v: c_int) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { try_update(w, |x| qos(v).map(|v| x.qos = v)) }
}

/// Sets `WillMessage::retain`: 0 is false, any other value true.
///
/// # Safety
///
/// `w` is NULL or a live Will.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_will_set_retain(w: *const weida_mqtt_will, v: c_int) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(w, |x| x.retain = v != 0) }
}

/// Sets `WillMessage::delay` in milliseconds, or none for a negative value
/// (R7): the `Will Delay Interval`.
///
/// # Safety
///
/// `w` is NULL or a live Will.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_will_set_delay_ms(w: *const weida_mqtt_will, v: i64) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(w, |x| x.delay = optional(v).map(ms)) }
}

/// Sets `WillMessage::message_expiry` in milliseconds, or none for a
/// negative value (R7).
///
/// # Safety
///
/// `w` is NULL or a live Will.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_will_set_message_expiry_ms(
    w: *const weida_mqtt_will,
    v: i64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(w, |x| x.message_expiry = optional(v).map(ms)) }
}

/// Sets `WillMessage::content_type`; NULL clears it.
///
/// # Safety
///
/// `w` is NULL or a live Will; `v` is NULL or a NUL-terminated string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_will_set_content_type(
    w: *const weida_mqtt_will,
    v: *const c_char,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let v = unsafe { optional_str(v) }?;
        // SAFETY: forwarded from this function's contract.
        match unsafe { update(w, |x| x.content_type = v) } {
            0 => Ok(0),
            code => Err(code),
        }
    })
}

/// Sets `WillMessage::response_topic`; NULL clears it.
///
/// # Safety
///
/// `w` is NULL or a live Will; `v` is NULL or a NUL-terminated string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_will_set_response_topic(
    w: *const weida_mqtt_will,
    v: *const c_char,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let v = unsafe { optional_str(v) }?;
        // SAFETY: forwarded from this function's contract.
        match unsafe { update(w, |x| x.response_topic = v) } {
            0 => Ok(0),
            code => Err(code),
        }
    })
}

/// Sets `WillMessage::correlation_data`, copied now; NULL with `len == 0`
/// clears it, a non-NULL pointer with `len == 0` sets it empty.
///
/// # Safety
///
/// `w` is NULL or a live Will; `data` is NULL or `len` readable bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_will_set_correlation_data(
    w: *const weida_mqtt_will,
    data: *const u8,
    len: usize,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let v = unsafe { optional_bytes(data, len) }?;
        // SAFETY: forwarded from this function's contract.
        match unsafe { update(w, |x| x.correlation_data = v) } {
            0 => Ok(0),
            code => Err(code),
        }
    })
}

/// Releases a Will. NULL does nothing.
///
/// # Safety
///
/// `w` is NULL or a live Will, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_will_drop(w: *mut weida_mqtt_will) {
    // SAFETY: forwarded from this function's contract.
    guard_void(|| drop(unsafe { release(w) }));
}

/// What a client puts in CONNECT (`ConnectOptions`) under construction: one
/// setter per field. A connect function copies it, validates it
/// (`ConnectOptions::validate`) and reports a refusal as its op's failure,
/// `-WEIDA_MQTT_ECONFIGURATION`.
pub struct weida_mqtt_connect_options {
    value: Mutex<ConnectOptions>,
}

impl Builder for weida_mqtt_connect_options {
    type Value = ConnectOptions;
    fn cell(&self) -> &Mutex<ConnectOptions> {
        &self.value
    }
}

/// Creates options for `client_id` with the library's defaults
/// (`ConnectOptions::new`): Clean Start, Keep Alive 60 s, no TLS, no Will.
/// A zero-length Client Identifier asks the server to assign one. Release
/// the result with `weida_mqtt_connect_options_drop`.
///
/// # Safety
///
/// `client_id` is NULL or a NUL-terminated string; `out` is NULL or
/// writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_connect_options_new(
    client_id: *const c_char,
    out: *mut *mut weida_mqtt_connect_options,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let client_id = unsafe { cstr(client_id) }?;
        let value = weida_mqtt_connect_options {
            value: Mutex::new(ConnectOptions::new(client_id)),
        };
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, weida_c_core::into_handle(value)) };
        Ok(0)
    })
}

/// Sets `ConnectOptions::clean_start`: 0 is false, any other value true.
///
/// # Safety
///
/// `o` is NULL or live options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_connect_options_set_clean_start(
    o: *const weida_mqtt_connect_options,
    v: c_int,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(o, |x| x.clean_start = v != 0) }
}

/// Sets `ConnectOptions::keep_alive`, in milliseconds. 0 disables the
/// mechanism; a value that is not whole seconds, or above
/// `WEIDA_MQTT_MAX_KEEP_ALIVE_MS`, is refused by validation.
///
/// # Safety
///
/// `o` is NULL or live options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_connect_options_set_keep_alive_ms(
    o: *const weida_mqtt_connect_options,
    v: u64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(o, |x| x.keep_alive = ms(v)) }
}

/// Sets `ConnectOptions::session_expiry` in milliseconds, or none for a
/// negative value (R7): the `Session Expiry Interval`.
///
/// # Safety
///
/// `o` is NULL or live options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_connect_options_set_session_expiry_ms(
    o: *const weida_mqtt_connect_options,
    v: i64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(o, |x| x.session_expiry = optional(v).map(ms)) }
}

/// Sets `ConnectOptions::request_response_information`: 0 is false, any
/// other value true.
///
/// # Safety
///
/// `o` is NULL or live options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_connect_options_set_request_response_information(
    o: *const weida_mqtt_connect_options,
    v: c_int,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(o, |x| x.request_response_information = v != 0) }
}

/// Sets `ConnectOptions::request_problem_information`: 0 is false, any
/// other value true.
///
/// # Safety
///
/// `o` is NULL or live options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_connect_options_set_request_problem_information(
    o: *const weida_mqtt_connect_options,
    v: c_int,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(o, |x| x.request_problem_information = v != 0) }
}

/// Sets `ConnectOptions::user_name`; NULL clears it.
///
/// # Safety
///
/// `o` is NULL or live options; `v` is NULL or a NUL-terminated string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_connect_options_set_user_name(
    o: *const weida_mqtt_connect_options,
    v: *const c_char,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let v = unsafe { optional_str(v) }?;
        // SAFETY: forwarded from this function's contract.
        match unsafe { update(o, |x| x.user_name = v) } {
            0 => Ok(0),
            code => Err(code),
        }
    })
}

/// Sets `ConnectOptions::password`, copied now; NULL with `len == 0`
/// clears it, a non-NULL pointer with `len == 0` sets an empty one.
///
/// # Safety
///
/// `o` is NULL or live options; `data` is NULL or `len` readable bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_connect_options_set_password(
    o: *const weida_mqtt_connect_options,
    data: *const u8,
    len: usize,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let v = unsafe { optional_bytes(data, len) }?;
        // SAFETY: forwarded from this function's contract.
        match unsafe { update(o, |x| x.password = v) } {
            0 => Ok(0),
            code => Err(code),
        }
    })
}

/// Sets `ConnectOptions::authentication_method`; NULL clears it. Naming a
/// method starts the AUTH exchange, which an authentication queue answers
/// (`weida_mqtt_client_connect_with`).
///
/// # Safety
///
/// `o` is NULL or live options; `v` is NULL or a NUL-terminated string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_connect_options_set_authentication_method(
    o: *const weida_mqtt_connect_options,
    v: *const c_char,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let v = unsafe { optional_str(v) }?;
        // SAFETY: forwarded from this function's contract.
        match unsafe { update(o, |x| x.authentication_method = v) } {
            0 => Ok(0),
            code => Err(code),
        }
    })
}

/// Sets `ConnectOptions::authentication_data`, copied now; NULL with
/// `len == 0` clears it. Validation refuses data without a method.
///
/// # Safety
///
/// `o` is NULL or live options; `data` is NULL or `len` readable bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_connect_options_set_authentication_data(
    o: *const weida_mqtt_connect_options,
    data: *const u8,
    len: usize,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let v = unsafe { optional_bytes(data, len) }?;
        // SAFETY: forwarded from this function's contract.
        match unsafe { update(o, |x| x.authentication_data = v) } {
            0 => Ok(0),
            code => Err(code),
        }
    })
}

/// Sets `ConnectOptions::will` to a copy of `w`, taken now; NULL is no Will.
///
/// # Safety
///
/// `o` is NULL or live options; `w` is NULL or a live Will.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_connect_options_set_will(
    o: *const weida_mqtt_connect_options,
    w: *const weida_mqtt_will,
) -> c_int {
    guard(|| {
        let will = if w.is_null() {
            None
        } else {
            // SAFETY: forwarded from this function's contract.
            Some(unsafe { borrow(w) }?.get())
        };
        // SAFETY: forwarded from this function's contract.
        match unsafe { update(o, |x| x.will = will) } {
            0 => Ok(0),
            code => Err(code),
        }
    })
}

/// Sets `ConnectOptions::tls` from `tls`, built now (so the terms are copied
/// and may be dropped or changed afterwards); NULL is plain TCP.
/// `-WEIDA_MQTT_ECONFIGURATION` when the terms cannot be built, for example
/// verification with no trust anchor; the options are unchanged then.
///
/// # Safety
///
/// `o` is NULL or live options; `tls` is NULL or live TLS terms.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_connect_options_set_tls(
    o: *const weida_mqtt_connect_options,
    tls: *const weida_mqtt_tls_client,
) -> c_int {
    guard(|| {
        let options = if tls.is_null() {
            None
        } else {
            // SAFETY: forwarded from this function's contract.
            Some(unsafe { borrow(tls) }?.options().map_err(fail)?)
        };
        // SAFETY: forwarded from this function's contract.
        match unsafe { update(o, |x| x.tls = options) } {
            0 => Ok(0),
            code => Err(code),
        }
    })
}

/// Appends one `User Property` pair to `ConnectOptions::user_properties`,
/// kept in order.
///
/// # Safety
///
/// `o` is NULL or live options; `key` and `value` are NULL or
/// NUL-terminated strings.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_connect_options_add_user_property(
    o: *const weida_mqtt_connect_options,
    key: *const c_char,
    value: *const c_char,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let pair = unsafe { (cstr(key)?.to_owned(), cstr(value)?.to_owned()) };
        // SAFETY: forwarded from this function's contract.
        match unsafe { update(o, |x| x.user_properties.push(pair)) } {
            0 => Ok(0),
            code => Err(code),
        }
    })
}

/// Sets `ConnectOptions::limits` to a copy of `l`, taken now; NULL is
/// `Limits::default()`.
///
/// # Safety
///
/// `o` is NULL or live options; `l` is NULL or live limits.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_connect_options_set_limits(
    o: *const weida_mqtt_connect_options,
    l: *const weida_mqtt_limits,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let limits = unsafe { value_or_default(l) }?;
        // SAFETY: forwarded from this function's contract.
        match unsafe { update(o, |x| x.limits = limits) } {
            0 => Ok(0),
            code => Err(code),
        }
    })
}

/// Sets `ConnectOptions::connect_timeout`, in milliseconds: how long the
/// whole connect may take. Validation refuses 0 and anything above
/// `WEIDA_MQTT_MAX_TIMEOUT_MS`.
///
/// # Safety
///
/// `o` is NULL or live options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_connect_options_set_connect_timeout_ms(
    o: *const weida_mqtt_connect_options,
    v: u64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(o, |x| x.connect_timeout = ms(v)) }
}

/// Sets `ConnectOptions::ping_timeout` in milliseconds, or none for a
/// negative value (R7): how long to wait for a PINGRESP.
///
/// # Safety
///
/// `o` is NULL or live options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_connect_options_set_ping_timeout_ms(
    o: *const weida_mqtt_connect_options,
    v: i64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(o, |x| x.ping_timeout = optional(v).map(ms)) }
}

/// Sets `ConnectOptions::write_timeout` in milliseconds, or none for a
/// negative value (R7): how long a write may make no progress.
///
/// # Safety
///
/// `o` is NULL or live options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_connect_options_set_write_timeout_ms(
    o: *const weida_mqtt_connect_options,
    v: i64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(o, |x| x.write_timeout = optional(v).map(ms)) }
}

/// Refuses an unusable configuration before a byte is sent
/// (`ConnectOptions::validate`). The connect functions validate too; this is
/// for a caller that wants the verdict earlier. `-WEIDA_MQTT_ECONFIGURATION`
/// or `-WEIDA_MQTT_EINVALID_TOPIC` for a bad Will topic.
///
/// # Safety
///
/// `o` is NULL or live options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_connect_options_validate(
    o: *const weida_mqtt_connect_options,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let o = unsafe { borrow(o) }?;
        o.get().validate().map_err(fail)?;
        Ok(0)
    })
}

/// `ConnectOptions::keep_alive_seconds`: writes the Keep Alive as the
/// two-byte count of seconds the wire carries. `-WEIDA_MQTT_ECONFIGURATION`
/// above the ceiling and for a non-zero value under a second.
///
/// # Safety
///
/// `o` is NULL or live options; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_connect_options_keep_alive_seconds(
    o: *const weida_mqtt_connect_options,
    out: *mut u16,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let o = unsafe { borrow(o) }?;
        let seconds = o.get().keep_alive_seconds().map_err(fail)?;
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, seconds) };
        Ok(0)
    })
}

/// `ConnectOptions::effective_ping_timeout`, in microseconds (R7): how long
/// a PINGRESP is waited for given the Keep Alive in force
/// (`keep_alive_ms`, negative for none). 1 and `*out` when a timeout
/// applies, 0 when none does.
///
/// # Safety
///
/// `o` is NULL or live options; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_connect_options_effective_ping_timeout_us(
    o: *const weida_mqtt_connect_options,
    keep_alive_ms: i64,
    out: *mut u64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    match unsafe { borrow(o) } {
        Ok(o) => {
            let timeout = o
                .get()
                .effective_ping_timeout(optional(keep_alive_ms).map(ms));
            // SAFETY: forwarded from this function's contract.
            unsafe { crate::limits::duration_out(timeout, out) }
        }
        Err(code) => code,
    }
}

/// `ConnectOptions::effective_write_timeout`, in microseconds (R7): how
/// long a write may make no progress given the Keep Alive in force
/// (`keep_alive_ms`, negative for none); saturating at `UINT64_MAX`, 0 for
/// NULL.
///
/// # Safety
///
/// `o` is NULL or live options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_connect_options_effective_write_timeout_us(
    o: *const weida_mqtt_connect_options,
    keep_alive_ms: i64,
) -> u64 {
    guard_or(0, || {
        // SAFETY: forwarded from this function's contract.
        unsafe { borrow(o) }.map_or(0, |o| {
            let timeout = o
                .get()
                .effective_write_timeout(optional(keep_alive_ms).map(ms));
            u64::try_from(timeout.as_micros()).unwrap_or(u64::MAX)
        })
    })
}

/// Releases options. NULL does nothing.
///
/// # Safety
///
/// `o` is NULL or live options, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_connect_options_drop(o: *mut weida_mqtt_connect_options) {
    // SAFETY: forwarded from this function's contract.
    guard_void(|| drop(unsafe { release(o) }));
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::{WEIDA_MQTT_ECONFIGURATION, WEIDA_MQTT_EINVALID_TOPIC};
    use crate::machinery::WEIDA_MQTT_EINVAL;
    use crate::values::WEIDA_MQTT_QOS_AT_LEAST_ONCE;
    use std::time::Duration;
    use weida_mqtt_rs::QoS;

    fn options() -> *mut weida_mqtt_connect_options {
        let mut o = std::ptr::null_mut();
        // SAFETY: a NUL-terminated name and a writable out-parameter.
        assert_eq!(
            unsafe { weida_mqtt_connect_options_new(c"sensor-1".as_ptr(), &mut o) },
            0
        );
        o
    }

    fn read(o: *const weida_mqtt_connect_options) -> ConnectOptions {
        // SAFETY: live options.
        unsafe { borrow(o) }.expect("live").get()
    }

    #[test]
    fn every_setter_lands_on_its_field() {
        let o = options();
        let mut w = std::ptr::null_mut();
        let mut l = std::ptr::null_mut();
        // SAFETY: live handles, NUL-terminated strings, readable bytes.
        unsafe {
            assert_eq!(weida_mqtt_will_new(&mut w), 0);
            assert_eq!(weida_mqtt_will_set_topic(w, c"gone".as_ptr()), 0);
            assert_eq!(weida_mqtt_will_set_payload(w, b"bye".as_ptr(), 3), 0);
            assert_eq!(weida_mqtt_will_set_qos(w, WEIDA_MQTT_QOS_AT_LEAST_ONCE), 0);
            assert_eq!(weida_mqtt_will_set_retain(w, 1), 0);
            assert_eq!(weida_mqtt_will_set_delay_ms(w, 5_000), 0);
            assert_eq!(weida_mqtt_will_set_message_expiry_ms(w, -1), 0);
            assert_eq!(
                weida_mqtt_will_set_content_type(w, c"text/plain".as_ptr()),
                0
            );
            assert_eq!(weida_mqtt_will_set_response_topic(w, c"reply".as_ptr()), 0);
            assert_eq!(weida_mqtt_will_set_correlation_data(w, b"c".as_ptr(), 1), 0);
            assert_eq!(crate::limits::weida_mqtt_limits_new(&mut l), 0);

            assert_eq!(weida_mqtt_connect_options_set_clean_start(o, 0), 0);
            assert_eq!(weida_mqtt_connect_options_set_keep_alive_ms(o, 30_000), 0);
            assert_eq!(
                weida_mqtt_connect_options_set_session_expiry_ms(o, 60_000),
                0
            );
            assert_eq!(
                weida_mqtt_connect_options_set_request_response_information(o, 1),
                0
            );
            assert_eq!(
                weida_mqtt_connect_options_set_request_problem_information(o, 0),
                0
            );
            assert_eq!(
                weida_mqtt_connect_options_set_user_name(o, c"ada".as_ptr()),
                0
            );
            assert_eq!(
                weida_mqtt_connect_options_set_password(o, b"pw".as_ptr(), 2),
                0
            );
            assert_eq!(
                weida_mqtt_connect_options_set_authentication_method(o, c"SCRAM".as_ptr()),
                0
            );
            assert_eq!(
                weida_mqtt_connect_options_set_authentication_data(o, b"d".as_ptr(), 1),
                0
            );
            assert_eq!(weida_mqtt_connect_options_set_will(o, w), 0);
            assert_eq!(
                weida_mqtt_connect_options_add_user_property(o, c"k".as_ptr(), c"v".as_ptr()),
                0
            );
            assert_eq!(weida_mqtt_connect_options_set_limits(o, l), 0);
            assert_eq!(
                weida_mqtt_connect_options_set_connect_timeout_ms(o, 2_500),
                0
            );
            assert_eq!(weida_mqtt_connect_options_set_ping_timeout_ms(o, 1_000), 0);
            assert_eq!(weida_mqtt_connect_options_set_write_timeout_ms(o, -1), 0);
        }
        let got = read(o);
        assert_eq!(got.client_id, "sensor-1");
        assert!(!got.clean_start);
        assert_eq!(got.keep_alive, Duration::from_secs(30));
        assert_eq!(got.session_expiry, Some(Duration::from_secs(60)));
        assert!(got.request_response_information && !got.request_problem_information);
        assert_eq!(got.user_name.as_deref(), Some("ada"));
        assert_eq!(got.password.as_deref(), Some(&b"pw"[..]));
        assert_eq!(got.authentication_method.as_deref(), Some("SCRAM"));
        assert_eq!(got.authentication_data.as_deref(), Some(&b"d"[..]));
        assert_eq!(got.user_properties, [("k".to_owned(), "v".to_owned())]);
        assert_eq!(got.connect_timeout, Duration::from_millis(2_500));
        assert_eq!(got.ping_timeout, Some(Duration::from_secs(1)));
        assert_eq!(got.write_timeout, None);
        let will = got.will.expect("a will");
        assert_eq!(
            will,
            WillMessage {
                topic: "gone".into(),
                payload: b"bye".to_vec(),
                qos: QoS::AtLeastOnce,
                retain: true,
                delay: Some(Duration::from_secs(5)),
                message_expiry: None,
                content_type: Some("text/plain".into()),
                response_topic: Some("reply".into()),
                correlation_data: Some(b"c".to_vec()),
            }
        );
        // SAFETY: live handles, dropped once.
        unsafe {
            weida_mqtt_will_drop(w);
            crate::limits::weida_mqtt_limits_drop(l);
            weida_mqtt_connect_options_drop(o);
        }
    }

    #[test]
    fn optional_text_and_bytes_clear_on_null_and_null_with_a_length_is_invalid() {
        let o = options();
        // SAFETY: live options, readable bytes; NULL on purpose.
        unsafe {
            assert_eq!(
                weida_mqtt_connect_options_set_password(o, b"".as_ptr(), 0),
                0
            );
            assert_eq!(read(o).password, Some(Vec::new()));
            assert_eq!(
                weida_mqtt_connect_options_set_password(o, std::ptr::null(), 0),
                0
            );
            assert_eq!(read(o).password, None);
            assert_eq!(
                weida_mqtt_connect_options_set_password(o, std::ptr::null(), 4),
                -WEIDA_MQTT_EINVAL
            );
            assert_eq!(
                weida_mqtt_connect_options_set_user_name(o, std::ptr::null()),
                0
            );
            assert_eq!(weida_mqtt_connect_options_set_will(o, std::ptr::null()), 0);
            assert_eq!(
                weida_mqtt_connect_options_add_user_property(o, c"k".as_ptr(), std::ptr::null()),
                -WEIDA_MQTT_EINVAL
            );
            assert_eq!(read(o).user_properties, []);
            weida_mqtt_connect_options_drop(o);
        }
    }

    #[test]
    fn validation_is_the_rust_librarys_and_names_the_rule() {
        let o = options();
        let mut w = std::ptr::null_mut();
        // SAFETY: live handles.
        unsafe {
            assert_eq!(weida_mqtt_connect_options_validate(o), 0);
            // A key without a method is a Protocol Error on the wire.
            assert_eq!(
                weida_mqtt_connect_options_set_authentication_data(o, b"x".as_ptr(), 1),
                0
            );
            assert_eq!(
                weida_mqtt_connect_options_validate(o),
                -WEIDA_MQTT_ECONFIGURATION
            );
            assert_eq!(
                weida_mqtt_connect_options_set_authentication_data(o, std::ptr::null(), 0),
                0
            );
            // A Will whose topic holds a wildcard.
            assert_eq!(weida_mqtt_will_new(&mut w), 0);
            assert_eq!(weida_mqtt_will_set_topic(w, c"a/#".as_ptr()), 0);
            assert_eq!(weida_mqtt_connect_options_set_will(o, w), 0);
            assert_eq!(
                weida_mqtt_connect_options_validate(o),
                -WEIDA_MQTT_EINVALID_TOPIC
            );
            // A sub-second Keep Alive would silently disable keep-alive.
            assert_eq!(weida_mqtt_connect_options_set_will(o, std::ptr::null()), 0);
            assert_eq!(weida_mqtt_connect_options_set_keep_alive_ms(o, 500), 0);
            let mut seconds = 0u16;
            assert_eq!(
                weida_mqtt_connect_options_keep_alive_seconds(o, &mut seconds),
                -WEIDA_MQTT_ECONFIGURATION
            );
            assert_eq!(weida_mqtt_connect_options_set_keep_alive_ms(o, 45_000), 0);
            assert_eq!(
                weida_mqtt_connect_options_keep_alive_seconds(o, &mut seconds),
                0
            );
            assert_eq!(seconds, 45);
            weida_mqtt_will_drop(w);
            weida_mqtt_connect_options_drop(o);
        }
    }

    #[test]
    fn the_derived_timeouts_follow_the_keep_alive_in_force() {
        let o = options();
        let mut us = 0u64;
        // SAFETY: live options and a writable out-parameter.
        unsafe {
            // No keep-alive and no explicit timeout: nothing to time out.
            assert_eq!(
                weida_mqtt_connect_options_effective_ping_timeout_us(o, -1, &mut us),
                0
            );
            assert_eq!(
                weida_mqtt_connect_options_effective_ping_timeout_us(o, 20_000, &mut us),
                1
            );
            assert_eq!(us, 20_000_000);
            // The floor of ten seconds.
            assert_eq!(
                weida_mqtt_connect_options_effective_write_timeout_us(o, 2_000),
                10_000_000
            );
            assert_eq!(weida_mqtt_connect_options_set_write_timeout_ms(o, 3_000), 0);
            assert_eq!(
                weida_mqtt_connect_options_effective_write_timeout_us(o, 2_000),
                3_000_000
            );
            weida_mqtt_connect_options_drop(o);
        }
    }
}
