//! `Limits`, `ClientOptions` and `ServerOptions` as builders: one setter per
//! field, validated where the owning call runs (docs/c/http.md, "Options";
//! R7).

use std::ffi::c_int;
use std::sync::Mutex;

use weida_c_core::value::{Builder, count, create, ms, try_update, update, value_or_default};
use weida_c_core::{borrow, guard, guard_void, release};
use weida_http_rs::{ClientOptions, Limits, ServerOptions};

use crate::error::fail;
use crate::tls::weida_http_tls_client;
use crate::values::protocol;

/// What this side accepts from its peer (`Limits`), under construction: one
/// setter per field. Every bound is the recipient's own; there is no way to
/// switch one off. NULL stands for `Limits::default()` wherever one is
/// taken.
pub struct weida_http_limits {
    value: Mutex<Limits>,
}

impl Builder for weida_http_limits {
    type Value = Limits;
    fn cell(&self) -> &Mutex<Limits> {
        &self.value
    }
}

/// Creates limits holding the library's defaults (`Limits::default`).
/// Release the result with `weida_http_limits_drop`.
///
/// # Safety
///
/// `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_limits_new(out: *mut *mut weida_http_limits) -> c_int {
    create(
        out,
        weida_http_limits {
            value: Mutex::new(Limits::default()),
        },
    )
}

/// Sets `Limits::max_head_bytes` (a count, R7): the largest head, field
/// section or trailer section, in octets.
///
/// # Safety
///
/// `l` is NULL or live limits.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_limits_set_max_head_bytes(
    l: *const weida_http_limits,
    v: u64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(l, |x| x.max_head_bytes = count(v)) }
}

/// Sets `Limits::max_fields` (a count, R7): the largest number of fields in
/// one field section.
///
/// # Safety
///
/// `l` is NULL or live limits.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_limits_set_max_fields(
    l: *const weida_http_limits,
    v: u64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(l, |x| x.max_fields = count(v)) }
}

/// Sets `Limits::max_chunk_line` (a count, R7): the largest chunk-size line.
///
/// # Safety
///
/// `l` is NULL or live limits.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_limits_set_max_chunk_line(
    l: *const weida_http_limits,
    v: u64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(l, |x| x.max_chunk_line = count(v)) }
}

/// Sets `Limits::max_frame_size`: the largest HTTP/2 frame payload (16 384
/// to 16 777 215, which the options' validation checks).
///
/// # Safety
///
/// `l` is NULL or live limits.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_limits_set_max_frame_size(
    l: *const weida_http_limits,
    v: u32,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(l, |x| x.max_frame_size = v) }
}

/// Releases limits. NULL does nothing.
///
/// # Safety
///
/// `l` is NULL or live limits, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_limits_drop(l: *mut weida_http_limits) {
    // SAFETY: forwarded from this function's contract.
    guard_void(|| drop(unsafe { release(l) }));
}

/// A client's options under construction (`ClientOptions`): one setter per
/// field. `weida_http_client_new` takes a copy and validates it; NULL
/// stands for `ClientOptions::default()`.
pub struct weida_http_client_options {
    value: Mutex<ClientOptions>,
}

impl Builder for weida_http_client_options {
    type Value = ClientOptions;
    fn cell(&self) -> &Mutex<ClientOptions> {
        &self.value
    }
}

/// Creates options holding the library's defaults (`ClientOptions::default`):
/// no TLS terms, `WEIDA_HTTP_PROTOCOL_AUTO`, a 10 s connect timeout, 90 s
/// idle timeout, 4 idle connections per origin, 8 addresses, a 1 MiB stream
/// window and a 4 MiB connection window. Release the result with
/// `weida_http_client_options_drop`.
///
/// # Safety
///
/// `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_client_options_new(
    out: *mut *mut weida_http_client_options,
) -> c_int {
    create(
        out,
        weida_http_client_options {
            value: Mutex::new(ClientOptions::default()),
        },
    )
}

/// Sets `ClientOptions::tls`: builds the terms **at this call** and copies
/// the result (the caller's trust anchors; NULL is no TLS, which refuses
/// `https` URLs). Verifying with no trust anchor is refused here
/// (`-WEIDA_HTTP_ETLS`) because it could only fail every handshake; the
/// options are unchanged then.
///
/// # Safety
///
/// `o` is NULL or live options; `tls` is NULL or live terms.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_client_options_set_tls(
    o: *const weida_http_client_options,
    tls: *const weida_http_tls_client,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe {
        try_update(o, |x| {
            x.tls = if tls.is_null() {
                None
            } else {
                Some(borrow(tls)?.config().map_err(fail)?)
            };
            Ok(())
        })
    }
}

/// Sets `ClientOptions::protocol`: a `WEIDA_HTTP_PROTOCOL_*` constant. Any
/// other value is `-WEIDA_HTTP_EINVAL`.
///
/// # Safety
///
/// `o` is NULL or live options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_client_options_set_protocol(
    o: *const weida_http_client_options,
    protocol_: c_int,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe {
        try_update(o, |x| {
            x.protocol = protocol(protocol_)?;
            Ok(())
        })
    }
}

/// Sets `ClientOptions::connect_timeout` in milliseconds: the name lookup,
/// the TCP connect and the TLS or QUIC handshake, together.
///
/// # Safety
///
/// `o` is NULL or live options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_client_options_set_connect_timeout_ms(
    o: *const weida_http_client_options,
    v: u64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(o, |x| x.connect_timeout = ms(v)) }
}

/// Sets `ClientOptions::idle_timeout` in milliseconds: how long an idle
/// HTTP/1.1 connection is kept for reuse.
///
/// # Safety
///
/// `o` is NULL or live options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_client_options_set_idle_timeout_ms(
    o: *const weida_http_client_options,
    v: u64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(o, |x| x.idle_timeout = ms(v)) }
}

/// Sets `ClientOptions::max_idle_per_origin` (a count, R7): idle HTTP/1.1
/// connections kept per origin.
///
/// # Safety
///
/// `o` is NULL or live options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_client_options_set_max_idle_per_origin(
    o: *const weida_http_client_options,
    v: u64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(o, |x| x.max_idle_per_origin = count(v)) }
}

/// Sets `ClientOptions::max_resolved_addresses` (a count, R7): how many of a
/// name's addresses are tried. 0 is refused by the validation.
///
/// # Safety
///
/// `o` is NULL or live options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_client_options_set_max_resolved_addresses(
    o: *const weida_http_client_options,
    v: u64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(o, |x| x.max_resolved_addresses = count(v)) }
}

/// Sets `ClientOptions::stream_window`: what one HTTP/2 stream may send
/// before it is read, 1 to 2^31 - 1 (checked by the validation).
///
/// # Safety
///
/// `o` is NULL or live options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_client_options_set_stream_window(
    o: *const weida_http_client_options,
    v: u32,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(o, |x| x.stream_window = v) }
}

/// Sets `ClientOptions::connection_window`: what one HTTP/2 connection may
/// send before it is read, 1 to 2^31 - 1 (checked by the validation).
///
/// # Safety
///
/// `o` is NULL or live options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_client_options_set_connection_window(
    o: *const weida_http_client_options,
    v: u32,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(o, |x| x.connection_window = v) }
}

/// Sets `ClientOptions::limits`: bounds on what a server sends (a copy;
/// NULL is the default).
///
/// # Safety
///
/// `o` is NULL or live options; `limits` is NULL or live limits.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_client_options_set_limits(
    o: *const weida_http_client_options,
    limits: *const weida_http_limits,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe {
        try_update(o, |x| {
            x.limits = value_or_default(limits)?;
            Ok(())
        })
    }
}

/// Refuses unusable options (`ClientOptions::validate`): a zero count or a
/// window outside 1 to 2^31 - 1, a frame size outside 16 384 to 16 777 215.
/// `weida_http_client_new` validates too; this is for a caller that wants
/// the verdict earlier. `-WEIDA_HTTP_ECONFIGURATION`, naming the option.
///
/// # Safety
///
/// `o` is NULL or live options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_client_options_validate(
    o: *const weida_http_client_options,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let o = unsafe { borrow(o) }?;
        o.get().validate().map_err(fail)?;
        Ok(0)
    })
}

/// Releases options. NULL does nothing.
///
/// # Safety
///
/// `o` is NULL or live options, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_client_options_drop(o: *mut weida_http_client_options) {
    // SAFETY: forwarded from this function's contract.
    guard_void(|| drop(unsafe { release(o) }));
}

/// A server's options under construction (`ServerOptions`): one setter per
/// field. `weida_http_server_new` takes a copy and validates it; NULL stands
/// for `ServerOptions::default()`.
pub struct weida_http_server_options {
    value: Mutex<ServerOptions>,
}

impl Builder for weida_http_server_options {
    type Value = ServerOptions;
    fn cell(&self) -> &Mutex<ServerOptions> {
        &self.value
    }
}

/// Creates options holding the library's defaults (`ServerOptions::default`):
/// 1024 connections, an accept queue of 64, 100 concurrent HTTP/2 streams, a
/// 10 s header timeout, a 60 s idle timeout, a 5 s close timeout, a 1 MiB
/// stream window and a 4 MiB connection window. Release the result with
/// `weida_http_server_options_drop`.
///
/// # Safety
///
/// `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_server_options_new(
    out: *mut *mut weida_http_server_options,
) -> c_int {
    create(
        out,
        weida_http_server_options {
            value: Mutex::new(ServerOptions::default()),
        },
    )
}

/// Sets `ServerOptions::max_connections` (a count, R7): connections served
/// at once; one beyond waits in the listen backlog. 0 is refused by the
/// validation.
///
/// # Safety
///
/// `o` is NULL or live options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_server_options_set_max_connections(
    o: *const weida_http_server_options,
    v: u64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(o, |x| x.max_connections = count(v)) }
}

/// Sets `ServerOptions::accept_queue` (a count, R7): exchanges that wait
/// for `weida_http_server_accept`; a full queue makes connections wait. 0 is
/// refused by the validation.
///
/// # Safety
///
/// `o` is NULL or live options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_server_options_set_accept_queue(
    o: *const weida_http_server_options,
    v: u64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(o, |x| x.accept_queue = count(v)) }
}

/// Sets `ServerOptions::max_concurrent_streams`: HTTP/2 streams a client may
/// open at once. 0 is refused by the validation.
///
/// # Safety
///
/// `o` is NULL or live options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_server_options_set_max_concurrent_streams(
    o: *const weida_http_server_options,
    v: u32,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(o, |x| x.max_concurrent_streams = v) }
}

/// Sets `ServerOptions::header_timeout` in milliseconds: how long an
/// HTTP/1.1 head, an HTTP/2 preface, or a TLS or QUIC handshake may take.
///
/// # Safety
///
/// `o` is NULL or live options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_server_options_set_header_timeout_ms(
    o: *const weida_http_server_options,
    v: u64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(o, |x| x.header_timeout = ms(v)) }
}

/// Sets `ServerOptions::idle_timeout` in milliseconds: how long a connection
/// may sit idle between requests.
///
/// # Safety
///
/// `o` is NULL or live options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_server_options_set_idle_timeout_ms(
    o: *const weida_http_server_options,
    v: u64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(o, |x| x.idle_timeout = ms(v)) }
}

/// Sets `ServerOptions::close_timeout` in milliseconds: how long
/// `weida_http_server_close` waits for exchanges in flight.
///
/// # Safety
///
/// `o` is NULL or live options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_server_options_set_close_timeout_ms(
    o: *const weida_http_server_options,
    v: u64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(o, |x| x.close_timeout = ms(v)) }
}

/// Sets `ServerOptions::stream_window`: what one HTTP/2 stream may send
/// before it is read, 1 to 2^31 - 1 (checked by the validation).
///
/// # Safety
///
/// `o` is NULL or live options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_server_options_set_stream_window(
    o: *const weida_http_server_options,
    v: u32,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(o, |x| x.stream_window = v) }
}

/// Sets `ServerOptions::connection_window`: what one HTTP/2 connection may
/// send before it is read, 1 to 2^31 - 1 (checked by the validation).
///
/// # Safety
///
/// `o` is NULL or live options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_server_options_set_connection_window(
    o: *const weida_http_server_options,
    v: u32,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(o, |x| x.connection_window = v) }
}

/// Sets `ServerOptions::limits`: bounds on what a client sends (a copy; NULL
/// is the default).
///
/// # Safety
///
/// `o` is NULL or live options; `limits` is NULL or live limits.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_server_options_set_limits(
    o: *const weida_http_server_options,
    limits: *const weida_http_limits,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe {
        try_update(o, |x| {
            x.limits = value_or_default(limits)?;
            Ok(())
        })
    }
}

/// Refuses unusable options (`ServerOptions::validate`). `weida_http_server_new`
/// validates too; this is for a caller that wants the verdict earlier.
/// `-WEIDA_HTTP_ECONFIGURATION`, naming the option.
///
/// # Safety
///
/// `o` is NULL or live options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_server_options_validate(
    o: *const weida_http_server_options,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let o = unsafe { borrow(o) }?;
        o.get().validate().map_err(fail)?;
        Ok(0)
    })
}

/// Releases options. NULL does nothing.
///
/// # Safety
///
/// `o` is NULL or live options, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_server_options_drop(o: *mut weida_http_server_options) {
    // SAFETY: forwarded from this function's contract.
    guard_void(|| drop(unsafe { release(o) }));
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::{WEIDA_HTTP_ECONFIGURATION, WEIDA_HTTP_ETLS};
    use crate::machinery::WEIDA_HTTP_EINVAL;
    use crate::tls::{
        WEIDA_HTTP_TLS_VERIFY_NONE, weida_http_tls_client_drop, weida_http_tls_client_new,
        weida_http_tls_client_set_verify,
    };
    use crate::values::WEIDA_HTTP_PROTOCOL_HTTP2;
    use std::time::Duration;
    use weida_http_rs::Protocol;

    fn limits() -> *mut weida_http_limits {
        let mut l = std::ptr::null_mut();
        // SAFETY: a writable out-parameter.
        assert_eq!(unsafe { weida_http_limits_new(&mut l) }, 0);
        l
    }

    #[test]
    fn every_limit_setter_lands_on_its_field() {
        let l = limits();
        // SAFETY: live limits.
        unsafe {
            assert_eq!(weida_http_limits_set_max_head_bytes(l, 1000), 0);
            assert_eq!(weida_http_limits_set_max_fields(l, 7), 0);
            assert_eq!(weida_http_limits_set_max_chunk_line(l, 33), 0);
            assert_eq!(weida_http_limits_set_max_frame_size(l, 32_768), 0);
            let got = borrow(l).expect("live").get();
            assert_eq!(got.max_head_bytes, 1000);
            assert_eq!(got.max_fields, 7);
            assert_eq!(got.max_chunk_line, 33);
            assert_eq!(got.max_frame_size, 32_768);
            assert_eq!(
                weida_http_limits_set_max_fields(std::ptr::null(), 1),
                -WEIDA_HTTP_EINVAL
            );
            weida_http_limits_drop(l);
        }
    }

    #[test]
    fn every_client_option_setter_lands_on_its_field() {
        let mut o = std::ptr::null_mut();
        let l = limits();
        let mut tls = std::ptr::null_mut();
        // SAFETY: writable out-parameters and live handles.
        unsafe {
            assert_eq!(weida_http_client_options_new(&mut o), 0);
            assert_eq!(weida_http_tls_client_new(&mut tls), 0);
            assert_eq!(
                weida_http_tls_client_set_verify(tls, WEIDA_HTTP_TLS_VERIFY_NONE),
                0
            );
            assert_eq!(weida_http_client_options_set_tls(o, tls), 0);
            assert_eq!(
                weida_http_client_options_set_protocol(o, WEIDA_HTTP_PROTOCOL_HTTP2),
                0
            );
            assert_eq!(weida_http_client_options_set_connect_timeout_ms(o, 1500), 0);
            assert_eq!(weida_http_client_options_set_idle_timeout_ms(o, 2500), 0);
            assert_eq!(weida_http_client_options_set_max_idle_per_origin(o, 9), 0);
            assert_eq!(
                weida_http_client_options_set_max_resolved_addresses(o, 3),
                0
            );
            assert_eq!(weida_http_client_options_set_stream_window(o, 70_000), 0);
            assert_eq!(
                weida_http_client_options_set_connection_window(o, 80_000),
                0
            );
            assert_eq!(weida_http_limits_set_max_fields(l, 5), 0);
            assert_eq!(weida_http_client_options_set_limits(o, l), 0);
            let got = borrow(o).expect("live").get();
            assert!(got.tls.is_some());
            assert_eq!(got.protocol, Protocol::Http2);
            assert_eq!(got.connect_timeout, Duration::from_millis(1500));
            assert_eq!(got.idle_timeout, Duration::from_millis(2500));
            assert_eq!(got.max_idle_per_origin, 9);
            assert_eq!(got.max_resolved_addresses, 3);
            assert_eq!(got.stream_window, 70_000);
            assert_eq!(got.connection_window, 80_000);
            assert_eq!(got.limits.max_fields, 5);
            assert_eq!(weida_http_client_options_validate(o), 0);

            // NULL terms clear the TLS configuration, NULL limits are the
            // default, and a refusal leaves the options as they were.
            assert_eq!(weida_http_client_options_set_tls(o, std::ptr::null()), 0);
            assert!(borrow(o).expect("live").get().tls.is_none());
            assert_eq!(weida_http_client_options_set_limits(o, std::ptr::null()), 0);
            assert_eq!(borrow(o).expect("live").get().limits, Limits::default());
            assert_eq!(
                weida_http_client_options_set_protocol(o, 9),
                -WEIDA_HTTP_EINVAL
            );
            assert_eq!(borrow(o).expect("live").get().protocol, Protocol::Http2);

            weida_http_client_options_drop(o);
            weida_http_limits_drop(l);
            weida_http_tls_client_drop(tls);
        }
    }

    #[test]
    fn tls_terms_that_cannot_work_refuse_at_the_set_and_leave_the_options() {
        let mut o = std::ptr::null_mut();
        let mut tls = std::ptr::null_mut();
        // SAFETY: writable out-parameters and live handles.
        unsafe {
            assert_eq!(weida_http_client_options_new(&mut o), 0);
            assert_eq!(weida_http_tls_client_new(&mut tls), 0);
            assert_eq!(weida_http_client_options_set_tls(o, tls), -WEIDA_HTTP_ETLS);
            assert!(borrow(o).expect("live").get().tls.is_none());
            weida_http_client_options_drop(o);
            weida_http_tls_client_drop(tls);
        }
    }

    #[test]
    fn options_that_cannot_work_are_a_configuration_error_naming_the_option() {
        let mut c = std::ptr::null_mut();
        let mut s = std::ptr::null_mut();
        // SAFETY: writable out-parameters and live handles.
        unsafe {
            assert_eq!(weida_http_client_options_new(&mut c), 0);
            assert_eq!(weida_http_server_options_new(&mut s), 0);
            assert_eq!(weida_http_client_options_validate(c), 0);
            assert_eq!(weida_http_server_options_validate(s), 0);

            assert_eq!(weida_http_client_options_set_stream_window(c, 0), 0);
            assert_eq!(
                weida_http_client_options_validate(c),
                -WEIDA_HTTP_ECONFIGURATION
            );
            assert_eq!(weida_http_client_options_set_stream_window(c, 1 << 31), 0);
            assert_eq!(
                weida_http_client_options_validate(c),
                -WEIDA_HTTP_ECONFIGURATION
            );
            assert_eq!(weida_http_client_options_set_stream_window(c, 1), 0);
            assert_eq!(
                weida_http_client_options_set_max_resolved_addresses(c, 0),
                0
            );
            assert_eq!(
                weida_http_client_options_validate(c),
                -WEIDA_HTTP_ECONFIGURATION
            );

            assert_eq!(weida_http_server_options_set_accept_queue(s, 0), 0);
            assert_eq!(
                weida_http_server_options_validate(s),
                -WEIDA_HTTP_ECONFIGURATION
            );
            let message =
                std::ffi::CStr::from_ptr(crate::machinery::weida_http_last_error_message());
            assert!(message.to_str().expect("UTF-8").contains("accept_queue"));
            assert_eq!(weida_http_server_options_set_accept_queue(s, 1), 0);
            assert_eq!(weida_http_server_options_validate(s), 0);

            let l = limits();
            assert_eq!(weida_http_limits_set_max_frame_size(l, 100), 0);
            assert_eq!(weida_http_server_options_set_limits(s, l), 0);
            assert_eq!(
                weida_http_server_options_validate(s),
                -WEIDA_HTTP_ECONFIGURATION
            );

            weida_http_limits_drop(l);
            weida_http_client_options_drop(c);
            weida_http_server_options_drop(s);
        }
    }

    #[test]
    fn every_server_option_setter_lands_on_its_field() {
        let mut o = std::ptr::null_mut();
        // SAFETY: a writable out-parameter and live options.
        unsafe {
            assert_eq!(weida_http_server_options_new(&mut o), 0);
            assert_eq!(weida_http_server_options_set_max_connections(o, 11), 0);
            assert_eq!(weida_http_server_options_set_accept_queue(o, 12), 0);
            assert_eq!(
                weida_http_server_options_set_max_concurrent_streams(o, 13),
                0
            );
            assert_eq!(weida_http_server_options_set_header_timeout_ms(o, 1400), 0);
            assert_eq!(weida_http_server_options_set_idle_timeout_ms(o, 1500), 0);
            assert_eq!(weida_http_server_options_set_close_timeout_ms(o, 1600), 0);
            assert_eq!(weida_http_server_options_set_stream_window(o, 17), 0);
            assert_eq!(weida_http_server_options_set_connection_window(o, 18), 0);
            let got = borrow(o).expect("live").get();
            assert_eq!(got.max_connections, 11);
            assert_eq!(got.accept_queue, 12);
            assert_eq!(got.max_concurrent_streams, 13);
            assert_eq!(got.header_timeout, Duration::from_millis(1400));
            assert_eq!(got.idle_timeout, Duration::from_millis(1500));
            assert_eq!(got.close_timeout, Duration::from_millis(1600));
            assert_eq!(got.stream_window, 17);
            assert_eq!(got.connection_window, 18);
            weida_http_server_options_drop(o);
        }
    }
}
