//! `Limits` (ours, a builder) and `ServerLimits` (the server's, read only)
//! with the numeric constants of the Rust crate (docs/c/mqtt.md, "Limits").

use std::ffi::{c_char, c_int};
use std::sync::Mutex;

use weida_c_core::{
    CText, borrow, guard, guard_or, guard_ptr, guard_void, out_ptr, release, text_out, write_out,
};
use weida_mqtt_rs::{
    DEFAULT_RECEIVE_MAXIMUM, DEFAULT_TOPIC_ALIAS_MAXIMUM, Limits, MAX_INTERVAL, MAX_KEEP_ALIVE,
    MAX_TIMEOUT, MAX_TOPIC_BYTES, ServerLimits,
};

use crate::error::fail;
use crate::values::{feature, qos_wire};
use weida_c_core::value::{Builder, count, create, update};

/// `DEFAULT_RECEIVE_MAXIMUM`: `Receive Maximum` when the property is absent.
pub const WEIDA_MQTT_DEFAULT_RECEIVE_MAXIMUM: u16 = 65_535;
/// `DEFAULT_TOPIC_ALIAS_MAXIMUM`: `Topic Alias Maximum` when the property is
/// absent.
pub const WEIDA_MQTT_DEFAULT_TOPIC_ALIAS_MAXIMUM: u16 = 0;
/// `Limits::MAX_PACKET_SIZE`: the largest packet the encoding can express.
pub const WEIDA_MQTT_MAX_PACKET_SIZE: u32 = 268_435_460;
/// `MAX_TOPIC_BYTES`: the longest a Topic Name or Filter may encode to.
pub const WEIDA_MQTT_MAX_TOPIC_BYTES: u64 = 65_535;
/// `MAX_KEEP_ALIVE`, in milliseconds: Keep Alive's ceiling.
pub const WEIDA_MQTT_MAX_KEEP_ALIVE_MS: u64 = 65_535_000;
/// `MAX_INTERVAL`, in milliseconds: the ceiling of a `Session Expiry
/// Interval` and a `Will Delay Interval`.
pub const WEIDA_MQTT_MAX_INTERVAL_MS: u64 = 4_294_967_295_000;
/// `MAX_TIMEOUT`, in milliseconds: the longest `connect_timeout`,
/// `ping_timeout` or `write_timeout` may be (one year).
pub const WEIDA_MQTT_MAX_TIMEOUT_MS: u64 = 31_536_000_000;

const _: () = {
    assert!(WEIDA_MQTT_DEFAULT_RECEIVE_MAXIMUM == DEFAULT_RECEIVE_MAXIMUM);
    assert!(WEIDA_MQTT_DEFAULT_TOPIC_ALIAS_MAXIMUM == DEFAULT_TOPIC_ALIAS_MAXIMUM);
    assert!(WEIDA_MQTT_MAX_PACKET_SIZE == Limits::MAX_PACKET_SIZE);
    assert!(WEIDA_MQTT_MAX_TOPIC_BYTES == MAX_TOPIC_BYTES as u64);
    assert!(WEIDA_MQTT_MAX_KEEP_ALIVE_MS as u128 == MAX_KEEP_ALIVE.as_millis());
    assert!(WEIDA_MQTT_MAX_INTERVAL_MS as u128 == MAX_INTERVAL.as_millis());
    assert!(WEIDA_MQTT_MAX_TIMEOUT_MS as u128 == MAX_TIMEOUT.as_millis());
};

/// What this client declares about itself, and the two bounds the protocol
/// does not supply (`Limits`), under construction: one setter per field.
/// NULL stands for `Limits::default()` wherever one is taken.
pub struct weida_mqtt_limits {
    value: Mutex<Limits>,
}

impl Builder for weida_mqtt_limits {
    type Value = Limits;
    fn cell(&self) -> &Mutex<Limits> {
        &self.value
    }
}

/// Creates limits holding the library's defaults (`Limits::default`).
///
/// # Safety
///
/// `out` is NULL or writable. Release the result with
/// `weida_mqtt_limits_drop`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_limits_new(out: *mut *mut weida_mqtt_limits) -> c_int {
    create(
        out,
        weida_mqtt_limits {
            value: Mutex::new(Limits::default()),
        },
    )
}

/// Releases limits. NULL does nothing.
///
/// # Safety
///
/// `l` is NULL or live limits, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_limits_drop(l: *mut weida_mqtt_limits) {
    // SAFETY: forwarded from this function's contract.
    guard_void(|| drop(unsafe { release(l) }));
}

/// Refuses unusable limits (`Limits::validate`): a zero `Receive Maximum` or
/// `Maximum Packet Size`, a packet size above
/// `WEIDA_MQTT_MAX_PACKET_SIZE`, a zero ceiling or queue. The connect
/// functions validate too; this is for a caller that wants the verdict
/// earlier. `-WEIDA_MQTT_ECONFIGURATION`.
///
/// # Safety
///
/// `l` is NULL or live limits.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_limits_validate(l: *const weida_mqtt_limits) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let l = unsafe { borrow(l) }?;
        l.get().validate().map_err(fail)?;
        Ok(0)
    })
}

/// Sets `Limits::receive_maximum`: unacknowledged QoS 1 and 2 PUBLISH
/// packets the server may have in flight toward this client.
///
/// # Safety
///
/// `l` is NULL or live limits.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_limits_set_receive_maximum(
    l: *const weida_mqtt_limits,
    v: u16,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(l, |x| x.receive_maximum = v) }
}

/// Sets `Limits::maximum_packet_size`: the largest packet this client
/// accepts, in bytes.
///
/// # Safety
///
/// `l` is NULL or live limits.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_limits_set_maximum_packet_size(
    l: *const weida_mqtt_limits,
    v: u32,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(l, |x| x.maximum_packet_size = v) }
}

/// Sets `Limits::topic_alias_maximum`: the highest alias the server may use
/// toward this client; 0 refuses aliases.
///
/// # Safety
///
/// `l` is NULL or live limits.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_limits_set_topic_alias_maximum(
    l: *const weida_mqtt_limits,
    v: u16,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(l, |x| x.topic_alias_maximum = v) }
}

/// Sets `Limits::max_subscription_identifiers` (a count, R7): Subscription
/// Identifiers kept on one delivery.
///
/// # Safety
///
/// `l` is NULL or live limits.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_limits_set_max_subscription_identifiers(
    l: *const weida_mqtt_limits,
    v: u64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(l, |x| x.max_subscription_identifiers = count(v)) }
}

/// Sets `Limits::max_user_properties` (a count, R7): `User Property` pairs
/// kept on one delivery.
///
/// # Safety
///
/// `l` is NULL or live limits.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_limits_set_max_user_properties(
    l: *const weida_mqtt_limits,
    v: u64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(l, |x| x.max_user_properties = count(v)) }
}

/// Sets `Limits::incoming_queue` (a count, R7): deliveries held for the
/// application before the reader stops reading.
///
/// # Safety
///
/// `l` is NULL or live limits.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_limits_set_incoming_queue(
    l: *const weida_mqtt_limits,
    v: u64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(l, |x| x.incoming_queue = count(v)) }
}

/// Sets `Limits::incoming_queue_bytes` (a count, R7): the same bound in
/// bytes.
///
/// # Safety
///
/// `l` is NULL or live limits.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_limits_set_incoming_queue_bytes(
    l: *const weida_mqtt_limits,
    v: u64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(l, |x| x.incoming_queue_bytes = count(v)) }
}

/// Sets `Limits::max_inflight` (a count, R7): QoS 1 and 2 messages kept
/// unacknowledged at once.
///
/// # Safety
///
/// `l` is NULL or live limits.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_limits_set_max_inflight(
    l: *const weida_mqtt_limits,
    v: u64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(l, |x| x.max_inflight = count(v)) }
}

/// Sets `Limits::max_inflight_bytes` (a count, R7): the same bound in bytes.
///
/// # Safety
///
/// `l` is NULL or live limits.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_limits_set_max_inflight_bytes(
    l: *const weida_mqtt_limits,
    v: u64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(l, |x| x.max_inflight_bytes = count(v)) }
}

/// Sets `Limits::max_alias_bytes` (a count, R7): bytes of Topic Names one
/// alias table may hold.
///
/// # Safety
///
/// `l` is NULL or live limits.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_limits_set_max_alias_bytes(
    l: *const weida_mqtt_limits,
    v: u64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(l, |x| x.max_alias_bytes = count(v)) }
}

/// Sets `Limits::max_addresses` (a count, R7): addresses a resolver answer
/// may contribute.
///
/// # Safety
///
/// `l` is NULL or live limits.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_limits_set_max_addresses(
    l: *const weida_mqtt_limits,
    v: u64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(l, |x| x.max_addresses = count(v)) }
}

/// What the server declared in CONNACK (`ServerLimits`), read only: the
/// values with §11's defaults applied, and the text properties.
pub struct weida_mqtt_server_limits {
    limits: ServerLimits,
    assigned_client_identifier: Option<CText>,
    response_information: Option<CText>,
    server_reference: Option<CText>,
    reason_string: Option<CText>,
}

impl weida_mqtt_server_limits {
    pub(crate) fn new(limits: &ServerLimits) -> weida_mqtt_server_limits {
        let text = |s: &Option<String>| s.as_deref().map(CText::new);
        weida_mqtt_server_limits {
            limits: limits.clone(),
            assigned_client_identifier: text(&limits.assigned_client_identifier),
            response_information: text(&limits.response_information),
            server_reference: text(&limits.server_reference),
            reason_string: text(&limits.reason_string),
        }
    }

    pub(crate) fn response_information(&self) -> Option<&CText> {
        self.response_information.as_ref()
    }

    pub(crate) fn limits(&self) -> &ServerLimits {
        &self.limits
    }
}

/// The `uint64_t` microseconds of an optional duration out (R7, R2): 1 and
/// `*out` when present, 0 when absent, saturating at `UINT64_MAX`.
///
/// # Safety
///
/// `out` is NULL or writable.
pub(crate) unsafe fn duration_out(d: Option<std::time::Duration>, out: *mut u64) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        let Some(d) = d else { return Ok(0) };
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, u64::try_from(d.as_micros()).unwrap_or(u64::MAX)) };
        Ok(1)
    })
}

/// `ServerLimits::receive_maximum`; 0 for NULL.
///
/// # Safety
///
/// `s` is NULL or live server limits.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_server_limits_receive_maximum(
    s: *const weida_mqtt_server_limits,
) -> u16 {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || {
        unsafe { borrow(s) }.map_or(0, |s| s.limits.receive_maximum)
    })
}

/// `ServerLimits::maximum_qos`, a `WEIDA_MQTT_QOS_*` constant; 0 for NULL.
///
/// # Safety
///
/// `s` is NULL or live server limits.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_server_limits_maximum_qos(
    s: *const weida_mqtt_server_limits,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || {
        unsafe { borrow(s) }.map_or(0, |s| qos_wire(s.limits.maximum_qos))
    })
}

/// `ServerLimits::retain_available`: 1 or 0; 0 for NULL.
///
/// # Safety
///
/// `s` is NULL or live server limits.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_server_limits_retain_available(
    s: *const weida_mqtt_server_limits,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || {
        unsafe { borrow(s) }.map_or(0, |s| c_int::from(s.limits.retain_available))
    })
}

/// `ServerLimits::maximum_packet_size`: 1 and `*out` when the server
/// declared one, 0 when it did not (no limit below what the encoding allows).
///
/// # Safety
///
/// `s` is NULL or live server limits; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_server_limits_maximum_packet_size(
    s: *const weida_mqtt_server_limits,
    out: *mut u32,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let s = unsafe { borrow(s) }?;
        let Some(size) = s.limits.maximum_packet_size else {
            return Ok(0);
        };
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, size) };
        Ok(1)
    })
}

/// `ServerLimits::topic_alias_maximum`; 0 for NULL.
///
/// # Safety
///
/// `s` is NULL or live server limits.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_server_limits_topic_alias_maximum(
    s: *const weida_mqtt_server_limits,
) -> u16 {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || {
        unsafe { borrow(s) }.map_or(0, |s| s.limits.topic_alias_maximum)
    })
}

/// `ServerLimits::wildcard_subscription_available`: 1 or 0; 0 for NULL.
///
/// # Safety
///
/// `s` is NULL or live server limits.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_server_limits_wildcard_subscription_available(
    s: *const weida_mqtt_server_limits,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || {
        unsafe { borrow(s) }.map_or(0, |s| c_int::from(s.limits.wildcard_subscription_available))
    })
}

/// `ServerLimits::subscription_identifiers_available`: 1 or 0; 0 for NULL.
///
/// # Safety
///
/// `s` is NULL or live server limits.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_server_limits_subscription_identifiers_available(
    s: *const weida_mqtt_server_limits,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || {
        unsafe { borrow(s) }.map_or(0, |s| {
            c_int::from(s.limits.subscription_identifiers_available)
        })
    })
}

/// `ServerLimits::shared_subscription_available`: 1 or 0; 0 for NULL.
///
/// # Safety
///
/// `s` is NULL or live server limits.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_server_limits_shared_subscription_available(
    s: *const weida_mqtt_server_limits,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || {
        unsafe { borrow(s) }.map_or(0, |s| c_int::from(s.limits.shared_subscription_available))
    })
}

/// `ServerLimits::server_keep_alive`, in microseconds (R7): 1 and `*out`
/// when the server overrode the Keep Alive, 0 when it did not.
///
/// # Safety
///
/// `s` is NULL or live server limits; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_server_limits_server_keep_alive_us(
    s: *const weida_mqtt_server_limits,
    out: *mut u64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    match unsafe { borrow(s) } {
        Ok(s) => unsafe { duration_out(s.limits.server_keep_alive, out) },
        Err(code) => code,
    }
}

/// `ServerLimits::session_expiry_interval`, in microseconds (R7): 1 and
/// `*out` when the server revised the interval, 0 when it did not.
///
/// # Safety
///
/// `s` is NULL or live server limits; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_server_limits_session_expiry_interval_us(
    s: *const weida_mqtt_server_limits,
    out: *mut u64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    match unsafe { borrow(s) } {
        Ok(s) => unsafe { duration_out(s.limits.session_expiry_interval, out) },
        Err(code) => code,
    }
}

/// `ServerLimits::assigned_client_identifier` (R7 string getter), NULL when
/// the server assigned none.
///
/// # Safety
///
/// `s` is NULL or live server limits; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_server_limits_assigned_client_identifier(
    s: *const weida_mqtt_server_limits,
    len_out: *mut usize,
) -> *const c_char {
    guard_ptr(|| {
        // SAFETY: forwarded from this function's contract.
        let Ok(s) = (unsafe { borrow(s) }) else {
            return std::ptr::null();
        };
        // SAFETY: forwarded from this function's contract; the text lives as
        // long as the handle.
        unsafe { text_out(s.assigned_client_identifier.as_ref(), len_out) }
    })
}

/// `ServerLimits::response_information` (R7 string getter), NULL when the
/// server offered none.
///
/// # Safety
///
/// `s` is NULL or live server limits; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_server_limits_response_information(
    s: *const weida_mqtt_server_limits,
    len_out: *mut usize,
) -> *const c_char {
    guard_ptr(|| {
        // SAFETY: forwarded from this function's contract.
        let Ok(s) = (unsafe { borrow(s) }) else {
            return std::ptr::null();
        };
        // SAFETY: forwarded from this function's contract.
        unsafe { text_out(s.response_information(), len_out) }
    })
}

/// `ServerLimits::server_reference` (R7 string getter), NULL when the server
/// sent none.
///
/// # Safety
///
/// `s` is NULL or live server limits; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_server_limits_server_reference(
    s: *const weida_mqtt_server_limits,
    len_out: *mut usize,
) -> *const c_char {
    guard_ptr(|| {
        // SAFETY: forwarded from this function's contract.
        let Ok(s) = (unsafe { borrow(s) }) else {
            return std::ptr::null();
        };
        // SAFETY: forwarded from this function's contract.
        unsafe { text_out(s.server_reference.as_ref(), len_out) }
    })
}

/// `ServerLimits::reason_string` (R7 string getter), NULL when the server
/// sent none. The specification says it "SHOULD NOT be parsed".
///
/// # Safety
///
/// `s` is NULL or live server limits; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_server_limits_reason_string(
    s: *const weida_mqtt_server_limits,
    len_out: *mut usize,
) -> *const c_char {
    guard_ptr(|| {
        // SAFETY: forwarded from this function's contract.
        let Ok(s) = (unsafe { borrow(s) }) else {
            return std::ptr::null();
        };
        // SAFETY: forwarded from this function's contract.
        unsafe { text_out(s.reason_string.as_ref(), len_out) }
    })
}

/// `ServerLimits::send_packet_ceiling`: the cap to pass an encoder, the
/// server's `Maximum Packet Size` or the encoding's own ceiling; 0 for NULL.
///
/// # Safety
///
/// `s` is NULL or live server limits.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_server_limits_send_packet_ceiling(
    s: *const weida_mqtt_server_limits,
) -> u32 {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || {
        unsafe { borrow(s) }.map_or(0, |s| s.limits.send_packet_ceiling())
    })
}

/// `ServerLimits::require`: refuses `feature` (a `WEIDA_MQTT_FEATURE_*`
/// constant) when the server declared it unavailable, with
/// `-WEIDA_MQTT_EUNAVAILABLE` and the reason code the server would have sent
/// (`weida_mqtt_last_error_reason`); 0 when it is available. Any other value
/// is `-WEIDA_MQTT_EINVAL`.
///
/// # Safety
///
/// `s` is NULL or live server limits.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_server_limits_require(
    s: *const weida_mqtt_server_limits,
    feature_id: c_int,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let s = unsafe { borrow(s) }?;
        s.limits.require(feature(feature_id)?).map_err(fail)?;
        Ok(0)
    })
}

/// `ServerLimits::check_topic_alias`: 0 when `alias` is within the server's
/// `Topic Alias Maximum`, `-WEIDA_MQTT_EUNAVAILABLE` (reason 0x94) for an
/// alias of 0 or above it.
///
/// # Safety
///
/// `s` is NULL or live server limits.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_server_limits_check_topic_alias(
    s: *const weida_mqtt_server_limits,
    alias: u16,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let s = unsafe { borrow(s) }?;
        s.limits.check_topic_alias(alias).map_err(fail)?;
        Ok(0)
    })
}

/// Releases server limits. NULL does nothing.
///
/// # Safety
///
/// `s` is NULL or live server limits, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_server_limits_drop(s: *mut weida_mqtt_server_limits) {
    // SAFETY: forwarded from this function's contract.
    guard_void(|| drop(unsafe { release(s) }));
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::WEIDA_MQTT_ECONFIGURATION;
    use crate::error::WEIDA_MQTT_EUNAVAILABLE;
    use crate::machinery::WEIDA_MQTT_EINVAL;
    use crate::values::*;
    use weida_c_core::{into_handle, last_error_reason};
    use weida_mqtt_rs::QoS;

    fn live(value: ServerLimits) -> *mut weida_mqtt_server_limits {
        into_handle(weida_mqtt_server_limits::new(&value))
    }

    #[test]
    fn every_setter_lands_on_its_field() {
        let mut l = std::ptr::null_mut();
        // SAFETY: a writable out-parameter, a live handle, the contracts of
        // each setter.
        unsafe {
            assert_eq!(weida_mqtt_limits_new(&mut l), 0);
            assert_eq!(weida_mqtt_limits_set_receive_maximum(l, 2), 0);
            assert_eq!(weida_mqtt_limits_set_maximum_packet_size(l, 3), 0);
            assert_eq!(weida_mqtt_limits_set_topic_alias_maximum(l, 4), 0);
            assert_eq!(weida_mqtt_limits_set_max_subscription_identifiers(l, 5), 0);
            assert_eq!(weida_mqtt_limits_set_max_user_properties(l, 6), 0);
            assert_eq!(weida_mqtt_limits_set_incoming_queue(l, 7), 0);
            assert_eq!(weida_mqtt_limits_set_incoming_queue_bytes(l, 8), 0);
            assert_eq!(weida_mqtt_limits_set_max_inflight(l, 9), 0);
            assert_eq!(weida_mqtt_limits_set_max_inflight_bytes(l, 10), 0);
            assert_eq!(weida_mqtt_limits_set_max_alias_bytes(l, 11), 0);
            assert_eq!(weida_mqtt_limits_set_max_addresses(l, 12), 0);
            let got = borrow(l).expect("live").get();
            assert_eq!(
                got,
                Limits {
                    receive_maximum: 2,
                    maximum_packet_size: 3,
                    topic_alias_maximum: 4,
                    max_subscription_identifiers: 5,
                    max_user_properties: 6,
                    incoming_queue: 7,
                    incoming_queue_bytes: 8,
                    max_inflight: 9,
                    max_inflight_bytes: 10,
                    max_alias_bytes: 11,
                    max_addresses: 12,
                }
            );
            weida_mqtt_limits_drop(l);
        }
    }

    #[test]
    fn limits_that_cannot_work_are_a_configuration_error() {
        let mut l = std::ptr::null_mut();
        // SAFETY: as above.
        unsafe {
            assert_eq!(weida_mqtt_limits_new(&mut l), 0);
            assert_eq!(weida_mqtt_limits_validate(l), 0);
            assert_eq!(weida_mqtt_limits_set_receive_maximum(l, 0), 0);
            assert_eq!(weida_mqtt_limits_validate(l), -WEIDA_MQTT_ECONFIGURATION);
            assert_eq!(
                weida_mqtt_limits_validate(std::ptr::null()),
                -WEIDA_MQTT_EINVAL
            );
            weida_mqtt_limits_drop(l);
        }
    }

    #[test]
    fn a_server_that_declared_nothing_means_the_specifications_defaults() {
        let s = live(ServerLimits::default());
        let mut size = 0u32;
        let mut us = 0u64;
        // SAFETY: live server limits and writable out-parameters.
        unsafe {
            assert_eq!(weida_mqtt_server_limits_receive_maximum(s), 65_535);
            assert_eq!(
                weida_mqtt_server_limits_maximum_qos(s),
                WEIDA_MQTT_QOS_EXACTLY_ONCE
            );
            assert_eq!(weida_mqtt_server_limits_retain_available(s), 1);
            assert_eq!(
                weida_mqtt_server_limits_maximum_packet_size(s, &mut size),
                0
            );
            assert_eq!(weida_mqtt_server_limits_server_keep_alive_us(s, &mut us), 0);
            assert_eq!(
                weida_mqtt_server_limits_send_packet_ceiling(s),
                WEIDA_MQTT_MAX_PACKET_SIZE
            );
            assert!(
                weida_mqtt_server_limits_response_information(s, std::ptr::null_mut()).is_null()
            );
            weida_mqtt_server_limits_drop(s);
        }
    }

    #[test]
    fn what_the_server_declared_reads_back_and_refuses_locally() {
        let s = live(ServerLimits {
            maximum_qos: QoS::AtLeastOnce,
            retain_available: false,
            maximum_packet_size: Some(2_000_000),
            topic_alias_maximum: 3,
            server_keep_alive: Some(std::time::Duration::from_secs(30)),
            response_information: Some("reply/x".into()),
            ..ServerLimits::default()
        });
        let mut size = 0u32;
        let mut us = 0u64;
        let mut len = 0usize;
        // SAFETY: live server limits and writable out-parameters.
        unsafe {
            assert_eq!(
                weida_mqtt_server_limits_maximum_packet_size(s, &mut size),
                1
            );
            assert_eq!(size, 2_000_000);
            assert_eq!(weida_mqtt_server_limits_server_keep_alive_us(s, &mut us), 1);
            assert_eq!(us, 30_000_000);
            let text = weida_mqtt_server_limits_response_information(s, &mut len);
            assert_eq!(
                std::slice::from_raw_parts(text.cast::<u8>(), len),
                b"reply/x"
            );

            assert_eq!(
                weida_mqtt_server_limits_require(s, WEIDA_MQTT_FEATURE_QOS_1),
                0
            );
            assert_eq!(
                weida_mqtt_server_limits_require(s, WEIDA_MQTT_FEATURE_QOS_2),
                -WEIDA_MQTT_EUNAVAILABLE
            );
            assert_eq!(last_error_reason(), 0x9B);
            assert_eq!(
                weida_mqtt_server_limits_require(s, WEIDA_MQTT_FEATURE_RETAIN),
                -WEIDA_MQTT_EUNAVAILABLE
            );
            assert_eq!(last_error_reason(), 0x9A);
            assert_eq!(weida_mqtt_server_limits_require(s, 99), -WEIDA_MQTT_EINVAL);
            assert_eq!(weida_mqtt_server_limits_check_topic_alias(s, 3), 0);
            assert_eq!(
                weida_mqtt_server_limits_check_topic_alias(s, 4),
                -WEIDA_MQTT_EUNAVAILABLE
            );
            assert_eq!(last_error_reason(), 0x94);
            weida_mqtt_server_limits_drop(s);
        }
    }
}
