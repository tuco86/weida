//! Topic Names and Filters: the grammar checks, the matcher and the split of
//! a shared subscription (docs/c/mqtt.md, "Topics").

use std::ffi::{c_char, c_int};

use weida_c_core::{
    CText, borrow, cstr, guard, guard_ptr, guard_void, into_handle, out_ptr, release, text_out,
    write_out,
};
use weida_mqtt_rs::{check_topic_filter, check_topic_name, matches, split_shared};

use crate::error::fail;

/// The parts of a Shared Subscription (`Shared`): the ShareName and the
/// filter it shares. Read only; the texts live as long as the handle.
pub struct weida_mqtt_shared {
    name: CText,
    filter: CText,
}

/// `check_topic_filter`: 0 for a valid Topic Filter, `-WEIDA_MQTT_EINVALID_TOPIC`
/// naming the broken rule in `weida_mqtt_last_error_condition` otherwise.
///
/// # Safety
///
/// `filter` is NULL or a NUL-terminated string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_check_topic_filter(filter: *const c_char) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let filter = unsafe { cstr(filter) }?;
        check_topic_filter(filter).map_err(fail)?;
        Ok(0)
    })
}

/// `check_topic_name`: 0 for a valid Topic Name (a PUBLISH's topic: no
/// wildcards), `-WEIDA_MQTT_EINVALID_TOPIC` otherwise. `allow_empty` (0 is
/// false) admits a zero-length name, which is legal only with an
/// established Topic Alias.
///
/// # Safety
///
/// `topic` is NULL or a NUL-terminated string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_check_topic_name(
    topic: *const c_char,
    allow_empty: c_int,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let topic = unsafe { cstr(topic) }?;
        check_topic_name(topic, allow_empty != 0).map_err(fail)?;
        Ok(0)
    })
}

/// `matches`: 1 when `filter` selects `topic` under MQTT's matcher (a
/// filter that begins with a wildcard never matches a `$` topic; a `$share/`
/// prefix is ignored), 0 when it does not.
///
/// # Safety
///
/// `filter` and `topic` are NULL or NUL-terminated strings.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_matches(filter: *const c_char, topic: *const c_char) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let (filter, topic) = unsafe { (cstr(filter)?, cstr(topic)?) };
        Ok(c_int::from(matches(filter, topic)))
    })
}

/// `split_shared`: 1 and a `weida_mqtt_shared` in `*out` for a
/// `$share/{ShareName}/{filter}` filter, 0 and NULL for a filter that is not
/// shared, `-WEIDA_MQTT_EINVALID_TOPIC` for a `$share/` filter that is
/// malformed.
///
/// # Safety
///
/// `filter` is NULL or a NUL-terminated string; `out` is NULL or writable.
/// Release a non-NULL result with `weida_mqtt_shared_drop`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_split_shared(
    filter: *const c_char,
    out: *mut *mut weida_mqtt_shared,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let filter = unsafe { cstr(filter) }?;
        let shared = split_shared(filter).map_err(fail)?;
        let handle = shared.map_or(std::ptr::null_mut(), |shared| {
            into_handle(weida_mqtt_shared {
                name: CText::new(shared.name),
                filter: CText::new(shared.filter),
            })
        });
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, handle) };
        Ok(c_int::from(!handle.is_null()))
    })
}

/// `Shared::name`: the ShareName (R7 string getter).
///
/// # Safety
///
/// `s` is NULL or a live shared subscription; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_shared_name(
    s: *const weida_mqtt_shared,
    len_out: *mut usize,
) -> *const c_char {
    guard_ptr(|| {
        // SAFETY: forwarded from this function's contract.
        let Ok(s) = (unsafe { borrow(s) }) else {
            return std::ptr::null();
        };
        // SAFETY: forwarded from this function's contract; the text lives as
        // long as the handle.
        unsafe { text_out(Some(&s.name), len_out) }
    })
}

/// `Shared::filter`: the filter that is shared, which is what matching uses
/// (R7 string getter).
///
/// # Safety
///
/// `s` is NULL or a live shared subscription; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_shared_filter(
    s: *const weida_mqtt_shared,
    len_out: *mut usize,
) -> *const c_char {
    guard_ptr(|| {
        // SAFETY: forwarded from this function's contract.
        let Ok(s) = (unsafe { borrow(s) }) else {
            return std::ptr::null();
        };
        // SAFETY: forwarded from this function's contract.
        unsafe { text_out(Some(&s.filter), len_out) }
    })
}

/// Releases a shared subscription's parts. NULL does nothing.
///
/// # Safety
///
/// `s` is NULL or live, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_shared_drop(s: *mut weida_mqtt_shared) {
    // SAFETY: forwarded from this function's contract.
    guard_void(|| drop(unsafe { release(s) }));
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::WEIDA_MQTT_EINVALID_TOPIC;
    use crate::machinery::WEIDA_MQTT_EINVAL;
    use weida_c_core::last_error_condition;

    fn text(p: *const c_char, len: usize) -> String {
        // SAFETY: a getter's non-NULL result points to `len` bytes.
        String::from_utf8(unsafe { std::slice::from_raw_parts(p.cast::<u8>(), len) }.to_vec())
            .expect("UTF-8")
    }

    #[test]
    fn the_matcher_is_the_specifications_with_its_dollar_rule() {
        // SAFETY: NUL-terminated strings.
        unsafe {
            for (filter, topic, want) in [
                (c"sport/tennis/player1/#", c"sport/tennis/player1", 1),
                (c"sport/+", c"sport", 0),
                (c"sport/+", c"sport/", 1),
                (c"#", c"$SYS/uptime", 0),
                (c"$SYS/#", c"$SYS/uptime", 1),
                (c"$share/g/a/+", c"a/b", 1),
            ] {
                assert_eq!(weida_mqtt_matches(filter.as_ptr(), topic.as_ptr()), want);
            }
            assert_eq!(
                weida_mqtt_matches(std::ptr::null(), c"a".as_ptr()),
                -WEIDA_MQTT_EINVAL
            );
        }
    }

    #[test]
    fn a_broken_grammar_names_its_rule() {
        // SAFETY: NUL-terminated strings.
        unsafe {
            assert_eq!(weida_mqtt_check_topic_filter(c"a/+/b".as_ptr()), 0);
            assert_eq!(
                weida_mqtt_check_topic_filter(c"a/#/b".as_ptr()),
                -WEIDA_MQTT_EINVALID_TOPIC
            );
            let rule = std::ffi::CStr::from_ptr(last_error_condition());
            assert!(rule.to_str().expect("UTF-8").contains("MQTT-4.7.1-1"));
            assert_eq!(weida_mqtt_check_topic_name(c"a/b".as_ptr(), 0), 0);
            assert_eq!(
                weida_mqtt_check_topic_name(c"a/+".as_ptr(), 0),
                -WEIDA_MQTT_EINVALID_TOPIC
            );
            assert_eq!(
                weida_mqtt_check_topic_name(c"".as_ptr(), 0),
                -WEIDA_MQTT_EINVALID_TOPIC
            );
            assert_eq!(weida_mqtt_check_topic_name(c"".as_ptr(), 1), 0);
        }
    }

    #[test]
    fn a_shared_filter_splits_and_a_plain_one_does_not() {
        let mut s = std::ptr::null_mut();
        let mut len = 0;
        // SAFETY: NUL-terminated strings and writable out-parameters.
        unsafe {
            assert_eq!(
                weida_mqtt_split_shared(c"$share/workers/jobs/+".as_ptr(), &mut s),
                1
            );
            assert_eq!(text(weida_mqtt_shared_name(s, &mut len), len), "workers");
            assert_eq!(text(weida_mqtt_shared_filter(s, &mut len), len), "jobs/+");
            weida_mqtt_shared_drop(s);

            assert_eq!(weida_mqtt_split_shared(c"jobs/+".as_ptr(), &mut s), 0);
            assert!(s.is_null());
            assert_eq!(
                weida_mqtt_split_shared(c"$share//x".as_ptr(), &mut s),
                -WEIDA_MQTT_EINVALID_TOPIC
            );
        }
    }
}
