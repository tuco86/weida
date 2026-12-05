//! What the server said and where the connection is: `RemoteInfo` and
//! `State` as read-only handles (docs/c/nats.md, "The connection"; R7).

use std::ffi::{c_char, c_int};

use weida_c_core::{
    CText, borrow, guard, guard_or, guard_ptr, guard_void, out_ptr, release, text_out, write_out,
};
use weida_nats_rs::{RemoteInfo, State};

use crate::values::{WEIDA_NATS_STATE_CLOSED, WEIDA_NATS_STATE_CONNECTED, WEIDA_NATS_STATE_FAILED};

/// What the server said in an `INFO` (`RemoteInfo`), read only: a snapshot
/// of the latest one, handshake or asynchronous, with the absences resolved
/// as the Rust library resolves them.
pub struct weida_nats_info {
    info: RemoteInfo,
    server_id: Option<CText>,
    server_name: Option<CText>,
    version: Option<CText>,
    host: Option<CText>,
    nonce: Option<CText>,
    connect_urls: Vec<CText>,
}

impl weida_nats_info {
    pub(crate) fn new(info: RemoteInfo) -> weida_nats_info {
        let text = |value: &Option<String>| value.as_deref().map(CText::new);
        weida_nats_info {
            server_id: text(&info.server_id),
            server_name: text(&info.server_name),
            version: text(&info.version),
            host: text(&info.host),
            nonce: text(&info.nonce),
            connect_urls: info
                .connect_urls
                .iter()
                .map(|u| CText::new(u.as_str()))
                .collect(),
            info,
        }
    }

    /// An R7 string getter over one of the optional texts.
    fn string(
        i: *const weida_nats_info,
        len_out: *mut usize,
        pick: fn(&weida_nats_info) -> Option<&CText>,
    ) -> *const c_char {
        guard_ptr(|| {
            // SAFETY: the caller passes the contract of its own export.
            let Ok(i) = (unsafe { borrow(i) }) else {
                return std::ptr::null();
            };
            // SAFETY: as above; the text lives as long as the handle.
            unsafe { text_out(pick(&i), len_out) }
        })
    }
}

/// `RemoteInfo::server_id`: the unique identifier of the server (R7 string
/// getter); NULL when it sent none.
///
/// # Safety
///
/// `i` is NULL or a live info; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_info_server_id(
    i: *const weida_nats_info,
    len_out: *mut usize,
) -> *const c_char {
    weida_nats_info::string(i, len_out, |i| i.server_id.as_ref())
}

/// `RemoteInfo::server_name`: the name of the server (R7 string getter);
/// NULL when it sent none.
///
/// # Safety
///
/// `i` is NULL or a live info; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_info_server_name(
    i: *const weida_nats_info,
    len_out: *mut usize,
) -> *const c_char {
    weida_nats_info::string(i, len_out, |i| i.server_name.as_ref())
}

/// `RemoteInfo::version`: the version of NATS (R7 string getter); NULL when
/// the server sent none.
///
/// # Safety
///
/// `i` is NULL or a live info; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_info_version(
    i: *const weida_nats_info,
    len_out: *mut usize,
) -> *const c_char {
    weida_nats_info::string(i, len_out, |i| i.version.as_ref())
}

/// `RemoteInfo::host`: the address the server listens on (R7 string getter);
/// NULL when it sent none.
///
/// # Safety
///
/// `i` is NULL or a live info; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_info_host(
    i: *const weida_nats_info,
    len_out: *mut usize,
) -> *const c_char {
    weida_nats_info::string(i, len_out, |i| i.host.as_ref())
}

/// `RemoteInfo::nonce`: the nonce for the `CONNECT`'s signature (R7 string
/// getter); NULL when the server sent none.
///
/// # Safety
///
/// `i` is NULL or a live info; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_info_nonce(
    i: *const weida_nats_info,
    len_out: *mut usize,
) -> *const c_char {
    weida_nats_info::string(i, len_out, |i| i.nonce.as_ref())
}

/// `RemoteInfo::proto`: the protocol version of the server; 1 and above
/// permits `echo` and asynchronous `INFO`. 0 for NULL.
///
/// # Safety
///
/// `i` is NULL or a live info.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_info_proto(i: *const weida_nats_info) -> u64 {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || unsafe { borrow(i) }.map_or(0, |i| i.info.proto))
}

/// `RemoteInfo::port`: the port the server listens on. 1 and `*out` when it
/// sent one, 0 when it did not.
///
/// # Safety
///
/// `i` is NULL or a live info; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_info_port(i: *const weida_nats_info, out: *mut u64) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let i = unsafe { borrow(i) }?;
        let Some(port) = i.info.port else {
            return Ok(0);
        };
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, port) };
        Ok(1)
    })
}

/// `RemoteInfo::max_payload`: the largest payload the server accepts from
/// this client, in octets; the one every publish is checked against. 0 for
/// NULL.
///
/// # Safety
///
/// `i` is NULL or a live info.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_info_max_payload(i: *const weida_nats_info) -> u64 {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || unsafe { borrow(i) }.map_or(0, |i| i.info.max_payload))
}

/// A boolean field of the `INFO`: 1 or 0, 0 for NULL.
fn flag(i: *const weida_nats_info, pick: fn(&RemoteInfo) -> bool) -> c_int {
    // SAFETY: the caller passes the contract of its own export.
    guard_or(0, || {
        unsafe { borrow(i) }.map_or(0, |i| c_int::from(pick(&i.info)))
    })
}

/// `RemoteInfo::headers`: the server supports headers. 1 or 0.
///
/// # Safety
///
/// `i` is NULL or a live info.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_info_headers(i: *const weida_nats_info) -> c_int {
    flag(i, |i| i.headers)
}

/// `RemoteInfo::auth_required`: the client should authenticate. 1 or 0.
///
/// # Safety
///
/// `i` is NULL or a live info.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_info_auth_required(i: *const weida_nats_info) -> c_int {
    flag(i, |i| i.auth_required)
}

/// `RemoteInfo::tls_required`: the client must perform the TLS handshake
/// before ordinary traffic. 1 or 0.
///
/// # Safety
///
/// `i` is NULL or a live info.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_info_tls_required(i: *const weida_nats_info) -> c_int {
    flag(i, |i| i.tls_required)
}

/// `RemoteInfo::tls_available`: the server accepts TLS but does not require
/// it. 1 or 0.
///
/// # Safety
///
/// `i` is NULL or a live info.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_info_tls_available(i: *const weida_nats_info) -> c_int {
    flag(i, |i| i.tls_available)
}

/// `RemoteInfo::tls_verify`: the client must present a certificate. 1 or 0.
///
/// # Safety
///
/// `i` is NULL or a live info.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_info_tls_verify(i: *const weida_nats_info) -> c_int {
    flag(i, |i| i.tls_verify)
}

/// `RemoteInfo::lame_duck`: the server has entered Lame Duck Mode and will
/// drain its clients. 1 or 0.
///
/// # Safety
///
/// `i` is NULL or a live info.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_info_lame_duck(i: *const weida_nats_info) -> c_int {
    flag(i, |i| i.lame_duck)
}

/// `RemoteInfo::connect_urls`: how many servers the `INFO` listed, at most
/// `max_connect_urls`; 0 for NULL.
///
/// # Safety
///
/// `i` is NULL or a live info.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_info_connect_url_count(i: *const weida_nats_info) -> usize {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || {
        unsafe { borrow(i) }.map_or(0, |i| i.connect_urls.len())
    })
}

/// The `index`th of `RemoteInfo::connect_urls` (R7 string getter); NULL past
/// the end.
///
/// # Safety
///
/// `i` is NULL or a live info; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_info_connect_url_at(
    i: *const weida_nats_info,
    index: usize,
    len_out: *mut usize,
) -> *const c_char {
    guard_ptr(|| {
        // SAFETY: forwarded from this function's contract.
        let Ok(i) = (unsafe { borrow(i) }) else {
            return std::ptr::null();
        };
        // SAFETY: forwarded from this function's contract; the text lives as
        // long as the handle.
        unsafe { text_out(i.connect_urls.get(index), len_out) }
    })
}

/// Releases an info. NULL does nothing.
///
/// # Safety
///
/// `i` is NULL or a live info, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_info_drop(i: *mut weida_nats_info) {
    // SAFETY: forwarded from this function's contract.
    guard_void(|| drop(unsafe { release(i) }));
}

/// Where a connection is (`State`), read only: a snapshot.
pub struct weida_nats_state {
    kind: c_int,
    message: Option<CText>,
}

impl weida_nats_state {
    pub(crate) fn new(state: &State) -> weida_nats_state {
        match state {
            State::Connected => weida_nats_state {
                kind: WEIDA_NATS_STATE_CONNECTED,
                message: None,
            },
            State::Closed => weida_nats_state {
                kind: WEIDA_NATS_STATE_CLOSED,
                message: None,
            },
            State::Failed(why) => weida_nats_state {
                kind: WEIDA_NATS_STATE_FAILED,
                message: Some(CText::new(why.as_str())),
            },
        }
    }
}

/// The state's kind, a `WEIDA_NATS_STATE_*` constant (`State::is_usable` is
/// `kind == WEIDA_NATS_STATE_CONNECTED`); -1 for NULL.
///
/// # Safety
///
/// `s` is NULL or a live state.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_state_kind(s: *const weida_nats_state) -> c_int {
    // SAFETY: forwarded from this function's contract.
    guard_or(-1, || unsafe { borrow(s) }.map_or(-1, |s| s.kind))
}

/// The error text of a `WEIDA_NATS_STATE_FAILED` state, as it was reported
/// (R7 string getter); NULL for another kind.
///
/// # Safety
///
/// `s` is NULL or a live state; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_state_message(
    s: *const weida_nats_state,
    len_out: *mut usize,
) -> *const c_char {
    guard_ptr(|| {
        // SAFETY: forwarded from this function's contract.
        let Ok(s) = (unsafe { borrow(s) }) else {
            return std::ptr::null();
        };
        // SAFETY: forwarded from this function's contract; the text lives as
        // long as the handle.
        unsafe { text_out(s.message.as_ref(), len_out) }
    })
}

/// Releases a state. NULL does nothing.
///
/// # Safety
///
/// `s` is NULL or a live state, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_state_drop(s: *mut weida_nats_state) {
    // SAFETY: forwarded from this function's contract.
    guard_void(|| drop(unsafe { release(s) }));
}

#[cfg(test)]
mod tests {
    use super::*;
    use weida_c_core::into_handle;

    fn text(ptr: *const c_char, len: usize) -> Option<String> {
        if ptr.is_null() {
            return None;
        }
        // SAFETY: a getter's non-NULL result points to `len` bytes.
        let bytes = unsafe { std::slice::from_raw_parts(ptr.cast::<u8>(), len) };
        Some(String::from_utf8(bytes.to_vec()).expect("UTF-8"))
    }

    #[test]
    fn an_info_reads_back_every_field() {
        let info = into_handle(weida_nats_info::new(RemoteInfo {
            server_id: Some("S1".into()),
            server_name: Some("nats-1".into()),
            version: Some("2.14.0".into()),
            proto: 1,
            host: Some("0.0.0.0".into()),
            port: Some(4222),
            max_payload: 1_048_576,
            headers: true,
            auth_required: true,
            tls_required: false,
            tls_available: true,
            tls_verify: true,
            nonce: Some("n-0123".into()),
            connect_urls: vec!["10.0.0.2:4222".into(), "10.0.0.3:4222".into()],
            lame_duck: true,
        }));
        let (mut len, mut port) = (0usize, 0u64);
        // SAFETY: a live info and writable out-parameters.
        unsafe {
            let get =
                |f: unsafe extern "C" fn(*const weida_nats_info, *mut usize) -> *const c_char,
                 len: &mut usize| text(f(info, len), *len);
            assert_eq!(
                get(weida_nats_info_server_id, &mut len).as_deref(),
                Some("S1")
            );
            assert_eq!(
                get(weida_nats_info_server_name, &mut len).as_deref(),
                Some("nats-1")
            );
            assert_eq!(
                get(weida_nats_info_version, &mut len).as_deref(),
                Some("2.14.0")
            );
            assert_eq!(
                get(weida_nats_info_host, &mut len).as_deref(),
                Some("0.0.0.0")
            );
            assert_eq!(
                get(weida_nats_info_nonce, &mut len).as_deref(),
                Some("n-0123")
            );
            assert_eq!(weida_nats_info_proto(info), 1);
            assert_eq!(weida_nats_info_port(info, &mut port), 1);
            assert_eq!(port, 4222);
            assert_eq!(weida_nats_info_max_payload(info), 1_048_576);
            assert_eq!(
                [
                    weida_nats_info_headers(info),
                    weida_nats_info_auth_required(info),
                    weida_nats_info_tls_required(info),
                    weida_nats_info_tls_available(info),
                    weida_nats_info_tls_verify(info),
                    weida_nats_info_lame_duck(info),
                ],
                [1, 1, 0, 1, 1, 1]
            );
            assert_eq!(weida_nats_info_connect_url_count(info), 2);
            let url = weida_nats_info_connect_url_at(info, 1, &mut len);
            assert_eq!(text(url, len).as_deref(), Some("10.0.0.3:4222"));
            assert!(weida_nats_info_connect_url_at(info, 2, &mut len).is_null());
            weida_nats_info_drop(info);
        }
    }

    #[test]
    fn an_info_of_a_bare_server_has_the_rust_defaults_and_no_texts() {
        let info = into_handle(weida_nats_info::new(RemoteInfo::default()));
        let (mut len, mut port) = (0usize, 0u64);
        // SAFETY: a live info and writable out-parameters.
        unsafe {
            assert!(weida_nats_info_server_id(info, &mut len).is_null());
            assert_eq!(weida_nats_info_port(info, &mut port), 0);
            assert_eq!(weida_nats_info_max_payload(info), 1_048_576);
            assert_eq!(weida_nats_info_headers(info), 0);
            assert_eq!(weida_nats_info_connect_url_count(info), 0);
            assert_eq!(weida_nats_info_proto(std::ptr::null()), 0);
            weida_nats_info_drop(info);
        }
    }

    #[test]
    fn a_state_carries_its_kind_and_a_failure_its_text() {
        let mut len = 0usize;
        for (state, kind, message) in [
            (State::Connected, WEIDA_NATS_STATE_CONNECTED, None),
            (State::Closed, WEIDA_NATS_STATE_CLOSED, None),
            (
                State::Failed("stale".into()),
                WEIDA_NATS_STATE_FAILED,
                Some("stale"),
            ),
        ] {
            let s = into_handle(weida_nats_state::new(&state));
            // SAFETY: a live state and a writable out-parameter.
            unsafe {
                assert_eq!(weida_nats_state_kind(s), kind);
                let got = weida_nats_state_message(s, &mut len);
                assert_eq!(text(got, len).as_deref(), message);
                weida_nats_state_drop(s);
            }
        }
        // SAFETY: NULL is the case under test.
        assert_eq!(unsafe { weida_nats_state_kind(std::ptr::null()) }, -1);
    }
}
