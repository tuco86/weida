//! What a client subscribes with (`Subscription`, a builder) and its mirror
//! of what the server holds (`Subscriptions`, a snapshot) (docs/c/mqtt.md,
//! "Subscriptions").

use std::ffi::{c_char, c_int};
use std::sync::Mutex;

use weida_c_core::{
    CText, borrow, cstr, guard, guard_or, guard_ptr, guard_void, out_ptr, release, text_out,
    write_out,
};
use weida_mqtt_rs::{Subscription, Subscriptions};

use crate::error::fail;
use crate::limits::weida_mqtt_server_limits;
use crate::values::{qos, qos_wire, retain_handling, retain_handling_wire};
use weida_c_core::value::{Builder, try_update, update};

/// A filter to subscribe with, and its options (`Subscription`) under
/// construction. The subscribe functions copy it.
pub struct weida_mqtt_subscription {
    value: Mutex<Subscription>,
}

impl Builder for weida_mqtt_subscription {
    type Value = Subscription;
    fn cell(&self) -> &Mutex<Subscription> {
        &self.value
    }
}

/// Creates a subscription to `filter` at `maximum_qos`, defaults elsewhere
/// (`Subscription::new`). `filter` may be `$share/{name}/{filter}`; its
/// grammar is checked by the subscribe, not here. Release the result with
/// `weida_mqtt_subscription_drop`.
///
/// # Safety
///
/// `filter` is NULL or a NUL-terminated string; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_subscription_new(
    filter: *const c_char,
    maximum_qos: c_int,
    out: *mut *mut weida_mqtt_subscription,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let filter = unsafe { cstr(filter) }?;
        let subscription = Subscription::new(filter, qos(maximum_qos)?);
        // SAFETY: `out` passed `out_ptr`.
        unsafe {
            write_out(
                out,
                weida_c_core::into_handle(weida_mqtt_subscription {
                    value: Mutex::new(subscription),
                }),
            );
        };
        Ok(0)
    })
}

/// Sets No Local (`Subscription::no_local`): 0 is false, any other value
/// true. A Protocol Error on a shared subscription, which the subscribe
/// refuses with `-WEIDA_MQTT_EINVALID_TOPIC`.
///
/// # Safety
///
/// `s` is NULL or a live subscription.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_subscription_set_no_local(
    s: *const weida_mqtt_subscription,
    v: c_int,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(s, |x| x.options.no_local = v != 0) }
}

/// Sets Retain As Published (`Subscription::retain_as_published`): 0 is
/// false, any other value true.
///
/// # Safety
///
/// `s` is NULL or a live subscription.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_subscription_set_retain_as_published(
    s: *const weida_mqtt_subscription,
    v: c_int,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(s, |x| x.options.retain_as_published = v != 0) }
}

/// Sets Retain Handling (`Subscription::retain_handling`) to a
/// `WEIDA_MQTT_RETAIN_HANDLING_*` constant; any other value is
/// `-WEIDA_MQTT_EINVAL`.
///
/// # Safety
///
/// `s` is NULL or a live subscription.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_subscription_set_retain_handling(
    s: *const weida_mqtt_subscription,
    v: c_int,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe {
        try_update(s, |x| {
            retain_handling(v).map(|v| x.options.retain_handling = v)
        })
    }
}

/// `Subscription::is_shared`: 1 for a `$share/` filter, 0 otherwise and for
/// NULL.
///
/// # Safety
///
/// `s` is NULL or a live subscription.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_subscription_is_shared(
    s: *const weida_mqtt_subscription,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || {
        unsafe { borrow(s) }.map_or(0, |s| c_int::from(s.get().is_shared()))
    })
}

/// `Subscription::check`: refuses what the grammar and the server's
/// declarations forbid, before the packet would reach the wire:
/// `-WEIDA_MQTT_EINVALID_TOPIC` for a bad filter or No Local on a shared
/// one, `-WEIDA_MQTT_EUNAVAILABLE` (with the code the server would have
/// sent in `weida_mqtt_last_error_reason`) for a wildcard or shared
/// subscription the server declared unavailable. The subscribe functions
/// do the same check themselves.
///
/// # Safety
///
/// `s` is NULL or a live subscription; `limits` is NULL or live server
/// limits.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_subscription_check(
    s: *const weida_mqtt_subscription,
    limits: *const weida_mqtt_server_limits,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let (s, limits) = unsafe { (borrow(s)?, borrow(limits)?) };
        s.get().check(limits.limits()).map_err(fail)?;
        Ok(0)
    })
}

/// Releases a subscription. NULL does nothing.
///
/// # Safety
///
/// `s` is NULL or a live subscription, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_subscription_drop(s: *mut weida_mqtt_subscription) {
    // SAFETY: forwarded from this function's contract.
    guard_void(|| drop(unsafe { release(s) }));
}

/// The client's mirror of its own subscriptions (`Subscriptions`), a
/// snapshot of the moment it was taken, read only: one entry per filter, in
/// the order each was first recorded. A mirror of the server's state and not
/// an authority.
pub struct weida_mqtt_subscriptions {
    subscriptions: Subscriptions,
    filters: Vec<CText>,
}

impl weida_mqtt_subscriptions {
    pub(crate) fn new(subscriptions: Subscriptions) -> weida_mqtt_subscriptions {
        let filters = subscriptions
            .iter()
            .map(|record| CText::new(record.subscription.filter.as_str()))
            .collect();
        weida_mqtt_subscriptions {
            subscriptions,
            filters,
        }
    }

    fn record(&self, index: usize) -> Option<&weida_mqtt_rs::SubscriptionRecord> {
        self.subscriptions.iter().nth(index)
    }
}

/// `Subscriptions::len`; 0 for NULL.
///
/// # Safety
///
/// `s` is NULL or a live snapshot.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_subscriptions_len(s: *const weida_mqtt_subscriptions) -> usize {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || {
        unsafe { borrow(s) }.map_or(0, |s| s.subscriptions.len())
    })
}

/// `Subscriptions::get`: 1 and the index of the entry for `filter` in
/// `*out_index`, 0 when none is held.
///
/// # Safety
///
/// `s` is NULL or a live snapshot; `filter` is NULL or a NUL-terminated
/// string; `out_index` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_subscriptions_find(
    s: *const weida_mqtt_subscriptions,
    filter: *const c_char,
    out_index: *mut usize,
) -> c_int {
    guard(|| {
        let out_index = out_ptr(out_index)?;
        // SAFETY: forwarded from this function's contract.
        let (s, filter) = unsafe { (borrow(s)?, cstr(filter)?) };
        let Some(index) = s
            .subscriptions
            .iter()
            .position(|record| record.subscription.filter == filter)
        else {
            return Ok(0);
        };
        // SAFETY: `out_index` passed `out_ptr`.
        unsafe { write_out(out_index, index) };
        Ok(1)
    })
}

/// The filter of the `index`th entry (R7 string getter); NULL past the end.
///
/// # Safety
///
/// `s` is NULL or a live snapshot; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_subscriptions_filter(
    s: *const weida_mqtt_subscriptions,
    index: usize,
    len_out: *mut usize,
) -> *const c_char {
    guard_ptr(|| {
        // SAFETY: forwarded from this function's contract.
        let Ok(s) = (unsafe { borrow(s) }) else {
            return std::ptr::null();
        };
        // SAFETY: forwarded from this function's contract; the text lives as
        // long as the snapshot.
        unsafe { text_out(s.filters.get(index), len_out) }
    })
}

/// The requested maximum QoS of the `index`th entry, a `WEIDA_MQTT_QOS_*`
/// constant; -1 past the end.
///
/// # Safety
///
/// `s` is NULL or a live snapshot.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_subscriptions_maximum_qos(
    s: *const weida_mqtt_subscriptions,
    index: usize,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    guard_or(-1, || {
        unsafe { borrow(s) }.map_or(-1, |s| {
            s.record(index)
                .map_or(-1, |r| qos_wire(r.subscription.options.maximum_qos))
        })
    })
}

/// No Local of the `index`th entry: 1 or 0; -1 past the end.
///
/// # Safety
///
/// `s` is NULL or a live snapshot.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_subscriptions_no_local(
    s: *const weida_mqtt_subscriptions,
    index: usize,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    guard_or(-1, || {
        unsafe { borrow(s) }.map_or(-1, |s| {
            s.record(index)
                .map_or(-1, |r| c_int::from(r.subscription.options.no_local))
        })
    })
}

/// Retain As Published of the `index`th entry: 1 or 0; -1 past the end.
///
/// # Safety
///
/// `s` is NULL or a live snapshot.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_subscriptions_retain_as_published(
    s: *const weida_mqtt_subscriptions,
    index: usize,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    guard_or(-1, || {
        unsafe { borrow(s) }.map_or(-1, |s| {
            s.record(index).map_or(-1, |r| {
                c_int::from(r.subscription.options.retain_as_published)
            })
        })
    })
}

/// Retain Handling of the `index`th entry, a
/// `WEIDA_MQTT_RETAIN_HANDLING_*` constant; -1 past the end.
///
/// # Safety
///
/// `s` is NULL or a live snapshot.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_subscriptions_retain_handling(
    s: *const weida_mqtt_subscriptions,
    index: usize,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    guard_or(-1, || {
        unsafe { borrow(s) }.map_or(-1, |s| {
            s.record(index).map_or(-1, |r| {
                retain_handling_wire(r.subscription.options.retain_handling)
            })
        })
    })
}

/// The Subscription Identifier the `index`th entry was sent with
/// (`SubscriptionRecord::identifier`): 1 and the identifier in `*out`, 0
/// when it had none.
/// `-WEIDA_MQTT_EINVAL` past the end.
///
/// # Safety
///
/// `s` is NULL or a live snapshot; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_subscriptions_identifier(
    s: *const weida_mqtt_subscriptions,
    index: usize,
    out: *mut u32,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let s = unsafe { borrow(s) }?;
        let record = s
            .record(index)
            .ok_or_else(weida_c_core::value::out_of_range)?;
        let Some(id) = record.identifier else {
            return Ok(0);
        };
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, id) };
        Ok(1)
    })
}

/// What the SUBACK granted for the `index`th entry
/// (`SubscriptionRecord::granted`), the byte of a `WEIDA_MQTT_SUBACK_*`
/// constant; -1 past the end. It may be lower than the QoS asked for.
///
/// # Safety
///
/// `s` is NULL or a live snapshot.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_subscriptions_granted(
    s: *const weida_mqtt_subscriptions,
    index: usize,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    guard_or(-1, || {
        unsafe { borrow(s) }.map_or(-1, |s| {
            s.record(index)
                .map_or(-1, |r| c_int::from(r.granted.as_byte()))
        })
    })
}

/// Releases a snapshot. NULL does nothing.
///
/// # Safety
///
/// `s` is NULL or a live snapshot, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_subscriptions_drop(s: *mut weida_mqtt_subscriptions) {
    // SAFETY: forwarded from this function's contract.
    guard_void(|| drop(unsafe { release(s) }));
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::{WEIDA_MQTT_EINVALID_TOPIC, WEIDA_MQTT_EUNAVAILABLE};
    use crate::machinery::WEIDA_MQTT_EINVAL;
    use crate::values::*;
    use weida_c_core::into_handle;
    use weida_mqtt_rs::{QoS, RetainHandling, ServerLimits, SubackReasonCode};

    fn subscription(filter: &std::ffi::CStr, qos: c_int) -> *mut weida_mqtt_subscription {
        let mut s = std::ptr::null_mut();
        // SAFETY: a NUL-terminated filter and a writable out-parameter.
        assert_eq!(
            unsafe { weida_mqtt_subscription_new(filter.as_ptr(), qos, &mut s) },
            0
        );
        s
    }

    #[test]
    fn the_setters_land_on_the_options() {
        let s = subscription(c"a/+", WEIDA_MQTT_QOS_AT_LEAST_ONCE);
        // SAFETY: a live subscription.
        unsafe {
            assert_eq!(weida_mqtt_subscription_set_no_local(s, 1), 0);
            assert_eq!(weida_mqtt_subscription_set_retain_as_published(s, 1), 0);
            assert_eq!(
                weida_mqtt_subscription_set_retain_handling(
                    s,
                    WEIDA_MQTT_RETAIN_HANDLING_DO_NOT_SEND
                ),
                0
            );
            assert_eq!(
                weida_mqtt_subscription_set_retain_handling(s, 3),
                -WEIDA_MQTT_EINVAL
            );
            assert_eq!(weida_mqtt_subscription_is_shared(s), 0);
            assert_eq!(
                borrow(s).expect("live").get(),
                Subscription::new("a/+", QoS::AtLeastOnce)
                    .no_local()
                    .retain_as_published()
                    .retain_handling(RetainHandling::DoNotSend)
            );
            weida_mqtt_subscription_drop(s);
            let mut none = std::ptr::null_mut();
            assert_eq!(
                weida_mqtt_subscription_new(c"a".as_ptr(), 3, &mut none),
                -WEIDA_MQTT_EINVAL
            );
        }
    }

    #[test]
    fn a_check_refuses_with_the_code_the_server_would_have_sent() {
        let limits = into_handle(weida_mqtt_server_limits::new(&ServerLimits {
            shared_subscription_available: false,
            wildcard_subscription_available: false,
            ..ServerLimits::default()
        }));
        let plain = subscription(c"a/b", 0);
        let wild = subscription(c"a/+", 0);
        let shared = subscription(c"$share/g/a", 0);
        let bad = subscription(c"a/#/b", 0);
        // SAFETY: live handles.
        unsafe {
            assert_eq!(weida_mqtt_subscription_check(plain, limits), 0);
            assert_eq!(
                weida_mqtt_subscription_check(wild, limits),
                -WEIDA_MQTT_EUNAVAILABLE
            );
            assert_eq!(weida_c_core::last_error_reason(), 0xA2);
            assert_eq!(weida_mqtt_subscription_is_shared(shared), 1);
            assert_eq!(
                weida_mqtt_subscription_check(shared, limits),
                -WEIDA_MQTT_EUNAVAILABLE
            );
            assert_eq!(weida_c_core::last_error_reason(), 0x9E);
            assert_eq!(
                weida_mqtt_subscription_check(bad, limits),
                -WEIDA_MQTT_EINVALID_TOPIC
            );
            for s in [plain, wild, shared, bad] {
                weida_mqtt_subscription_drop(s);
            }
            crate::limits::weida_mqtt_server_limits_drop(limits);
        }
    }

    #[test]
    fn a_snapshot_reads_back_each_entry_in_recorded_order() {
        let mut mirror = Subscriptions::new();
        mirror.record(
            Subscription::new("a/b", QoS::ExactlyOnce).retain_handling(RetainHandling::SendIfNew),
            Some(7),
            SubackReasonCode::GrantedQos1,
        );
        mirror.record(
            Subscription::new("c/#", QoS::AtMostOnce).no_local(),
            None,
            SubackReasonCode::GrantedQos0,
        );
        let s = into_handle(weida_mqtt_subscriptions::new(mirror));
        let mut len = 0usize;
        let mut index = 9usize;
        let mut id = 0u32;
        // SAFETY: a live snapshot and writable out-parameters.
        unsafe {
            assert_eq!(weida_mqtt_subscriptions_len(s), 2);
            assert_eq!(
                weida_mqtt_subscriptions_find(s, c"c/#".as_ptr(), &mut index),
                1
            );
            assert_eq!(index, 1);
            assert_eq!(
                weida_mqtt_subscriptions_find(s, c"nope".as_ptr(), &mut index),
                0
            );
            let filter = weida_mqtt_subscriptions_filter(s, 0, &mut len);
            assert_eq!(std::slice::from_raw_parts(filter.cast::<u8>(), len), b"a/b");
            assert_eq!(
                weida_mqtt_subscriptions_maximum_qos(s, 0),
                WEIDA_MQTT_QOS_EXACTLY_ONCE
            );
            assert_eq!(
                weida_mqtt_subscriptions_granted(s, 0),
                WEIDA_MQTT_SUBACK_GRANTED_QOS_1
            );
            assert_eq!(
                weida_mqtt_subscriptions_retain_handling(s, 0),
                WEIDA_MQTT_RETAIN_HANDLING_SEND_IF_NEW
            );
            assert_eq!(weida_mqtt_subscriptions_no_local(s, 1), 1);
            assert_eq!(weida_mqtt_subscriptions_retain_as_published(s, 1), 0);
            assert_eq!(weida_mqtt_subscriptions_identifier(s, 0, &mut id), 1);
            assert_eq!(id, 7);
            assert_eq!(weida_mqtt_subscriptions_identifier(s, 1, &mut id), 0);
            assert_eq!(
                weida_mqtt_subscriptions_identifier(s, 2, &mut id),
                -WEIDA_MQTT_EINVAL
            );
            assert_eq!(weida_mqtt_subscriptions_maximum_qos(s, 2), -1);
            assert!(weida_mqtt_subscriptions_filter(s, 2, &mut len).is_null());
            weida_mqtt_subscriptions_drop(s);
        }
    }
}
