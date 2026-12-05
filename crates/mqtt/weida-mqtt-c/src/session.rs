//! The client half of an MQTT session, held by the application so that it
//! outlives the connection (docs/c/mqtt.md, "Sessions").

use std::ffi::{c_char, c_int};

use weida_c_core::{
    CText, borrow, cstr, guard, guard_or, guard_ptr, guard_void, into_handle, out_ptr, release,
    text_out, write_out,
};
use weida_mqtt_rs::Session;

use crate::limits::weida_mqtt_limits;
use crate::subscription::weida_mqtt_subscriptions;
use weida_c_core::value::value_or_default;

/// A session (`Session`): the unacknowledged exchanges and the mirror of the
/// subscriptions, keyed by the Client Identifier. Hand the same session to
/// every `weida_mqtt_client_connect_session` of one client, and a reconnect
/// is a resumption; a connection started with `weida_mqtt_client_connect`
/// has a session of its own that dies with it. The handle shares the state
/// with the connection that uses it (`Session` is a shared handle in Rust
/// too), so reading it while connected reads the live state.
pub struct weida_mqtt_session {
    pub(crate) session: Session,
    pub(crate) client_id: CText,
}

/// Creates a fresh, empty session for `client_id` (`Session::new`);
/// `limits` supplies `receive_maximum`, `max_inflight` and
/// `max_inflight_bytes` until a CONNACK replaces the first with the
/// server's, NULL meaning `Limits::default()`. Release the result with
/// `weida_mqtt_session_drop`.
///
/// # Safety
///
/// `client_id` is NULL or a NUL-terminated string; `limits` is NULL or live
/// limits; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_session_new(
    client_id: *const c_char,
    limits: *const weida_mqtt_limits,
    out: *mut *mut weida_mqtt_session,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let (client_id, limits) = unsafe { (cstr(client_id)?, value_or_default(limits)?) };
        let handle = weida_mqtt_session {
            session: Session::new(client_id, &limits),
            client_id: CText::new(client_id),
        };
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, into_handle(handle)) };
        Ok(0)
    })
}

/// `Session::client_id` (R7 string getter): the key to session state.
///
/// # Safety
///
/// `s` is NULL or a live session; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_session_client_id(
    s: *const weida_mqtt_session,
    len_out: *mut usize,
) -> *const c_char {
    guard_ptr(|| {
        // SAFETY: forwarded from this function's contract.
        let Ok(s) = (unsafe { borrow(s) }) else {
            return std::ptr::null();
        };
        // SAFETY: forwarded from this function's contract; the text lives as
        // long as the handle.
        unsafe { text_out(Some(&s.client_id), len_out) }
    })
}

/// `Session::is_empty`: 1 when there is nothing to resume (no
/// unacknowledged outbound message and no unreleased inbound QoS 2
/// identifier), 0 otherwise and for NULL.
///
/// # Safety
///
/// `s` is NULL or a live session.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_session_is_empty(s: *const weida_mqtt_session) -> c_int {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || {
        unsafe { borrow(s) }.map_or(0, |s| c_int::from(s.session.is_empty()))
    })
}

/// `Session::in_flight`: unacknowledged outbound messages; 0 for NULL.
///
/// # Safety
///
/// `s` is NULL or a live session.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_session_in_flight(s: *const weida_mqtt_session) -> usize {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || {
        unsafe { borrow(s) }.map_or(0, |s| s.session.in_flight())
    })
}

/// `Session::awaiting_pubrel`: received QoS 2 identifiers awaiting their
/// PUBREL; 0 for NULL.
///
/// # Safety
///
/// `s` is NULL or a live session.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_session_awaiting_pubrel(s: *const weida_mqtt_session) -> usize {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || {
        unsafe { borrow(s) }.map_or(0, |s| s.session.awaiting_pubrel())
    })
}

/// `Session::send_quota`: how many more QoS 1 or 2 publishes may be in
/// flight before the next stalls (the smaller of the server's `Receive
/// Maximum` and the library's in-flight ceiling, minus what is
/// outstanding); 0 for NULL.
///
/// # Safety
///
/// `s` is NULL or a live session.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_session_send_quota(s: *const weida_mqtt_session) -> u16 {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || {
        unsafe { borrow(s) }.map_or(0, |s| s.session.send_quota())
    })
}

/// `Session::receive_maximum`: this client's own declared `Receive Maximum`,
/// not overwritten by the server's; 0 for NULL.
///
/// # Safety
///
/// `s` is NULL or a live session.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_session_receive_maximum(s: *const weida_mqtt_session) -> u16 {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || {
        unsafe { borrow(s) }.map_or(0, |s| s.session.receive_maximum())
    })
}

/// `Session::clear`: throws the whole session away, as Clean Start 1 does
/// before connecting.
///
/// # Safety
///
/// `s` is NULL or a live session.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_session_clear(s: *const weida_mqtt_session) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        unsafe { borrow(s) }?.session.clear();
        Ok(0)
    })
}

/// `Session::subscriptions`: a snapshot of the client's mirror of its
/// subscriptions (`weida_mqtt_subscriptions`). Release it with
/// `weida_mqtt_subscriptions_drop`.
///
/// # Safety
///
/// `s` is NULL or a live session; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_session_subscriptions(
    s: *const weida_mqtt_session,
    out: *mut *mut weida_mqtt_subscriptions,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let s = unsafe { borrow(s) }?;
        let snapshot = weida_mqtt_subscriptions::new(s.session.subscriptions());
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, into_handle(snapshot)) };
        Ok(0)
    })
}

/// Releases the caller's reference to a session. A connection that uses it
/// keeps the state alive until it ends. NULL does nothing.
///
/// # Safety
///
/// `s` is NULL or a live session, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_session_drop(s: *mut weida_mqtt_session) {
    // SAFETY: forwarded from this function's contract.
    guard_void(|| drop(unsafe { release(s) }));
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::machinery::WEIDA_MQTT_EINVAL;

    #[test]
    fn a_new_session_is_empty_and_keyed_by_its_client_id() {
        let mut s = std::ptr::null_mut();
        let mut len = 0usize;
        let mut mirror = std::ptr::null_mut();
        // SAFETY: a NUL-terminated id, NULL limits (the default) and writable
        // out-parameters.
        unsafe {
            assert_eq!(
                weida_mqtt_session_new(c"dev-1".as_ptr(), std::ptr::null(), &mut s),
                0
            );
            let id = weida_mqtt_session_client_id(s, &mut len);
            assert_eq!(std::slice::from_raw_parts(id.cast::<u8>(), len), b"dev-1");
            assert_eq!(weida_mqtt_session_is_empty(s), 1);
            assert_eq!(weida_mqtt_session_in_flight(s), 0);
            assert_eq!(weida_mqtt_session_awaiting_pubrel(s), 0);
            assert_eq!(
                weida_mqtt_session_receive_maximum(s),
                weida_mqtt_rs::Limits::default().receive_maximum
            );
            assert_eq!(weida_mqtt_session_send_quota(s), (*s).session.send_quota());
            assert!(weida_mqtt_session_send_quota(s) > 0);
            assert_eq!(weida_mqtt_session_send_quota(std::ptr::null()), 0);
            assert_eq!(weida_mqtt_session_clear(s), 0);
            assert_eq!(weida_mqtt_session_subscriptions(s, &mut mirror), 0);
            assert_eq!(crate::subscription::weida_mqtt_subscriptions_len(mirror), 0);
            crate::subscription::weida_mqtt_subscriptions_drop(mirror);
            weida_mqtt_session_drop(s);
            assert_eq!(
                weida_mqtt_session_new(std::ptr::null(), std::ptr::null(), &mut s),
                -WEIDA_MQTT_EINVAL
            );
        }
    }
}
