//! What a connection, a session and a link are begun with: `ConnectionOptions`,
//! `SessionOptions` and `LinkOptions` as builders (docs/c/amqp.md,
//! "Options"; R7).
//!
//! A builder is a value under a mutex: a setter changes it, a getter reads
//! it, and the call that takes it copies it and validates it
//! (`ConnectionOptions::validate`, `LinkOptions::validate`), so a refusal is
//! that call's failure, `-WEIDA_AMQP_ECONFIGURATION`. The strings a getter
//! returns are valid until the handle is dropped.

use std::ffi::{c_char, c_int};
use std::sync::Mutex;

use weida_amqp_rs::{ConnectionOptions, LinkOptions, Sasl, SessionOptions};
use weida_c_core::tls::ClientTlsBuilder;
use weida_c_core::value::{Builder, count, create, ms, optional, optional_str, try_update, update};
use weida_c_core::{
    borrow, cstr, guard, guard_or, guard_ptr, guard_void, out_ptr, release, write_out,
};

use crate::error::fail;
use crate::terminus::{weida_amqp_source, weida_amqp_target};
use crate::texts::Texts;
use crate::tls::weida_amqp_tls_client;
use crate::values as conv;

/// A connection's terms: the options of `open`, and the TLS terms
/// (`connect_tls`'s `ClientConfig`) that go with them when the connect
/// function takes the handle. `ConnectionOptions::tls` says how TLS is
/// reached; the terms say what is trusted.
#[derive(Clone)]
pub struct ConnectSpec {
    pub(crate) options: ConnectionOptions,
    pub(crate) tls: Option<ClientTlsBuilder>,
}

/// What a client says in `open` and every bound it applies
/// (`ConnectionOptions`), with the TLS terms of a TLS connection, under
/// construction: one setter and one getter per field. A connect function
/// copies it, validates it and reports a refusal as its op's failure,
/// `-WEIDA_AMQP_ECONFIGURATION`. Nothing on it is sent until then.
pub struct weida_amqp_connection_options {
    value: Mutex<ConnectSpec>,
    texts: Texts,
}

impl Builder for weida_amqp_connection_options {
    type Value = ConnectSpec;
    fn cell(&self) -> &Mutex<ConnectSpec> {
        &self.value
    }
}

impl weida_amqp_connection_options {
    pub(crate) fn new(value: ConnectSpec) -> weida_amqp_connection_options {
        weida_amqp_connection_options {
            value: Mutex::new(value),
            texts: Texts::default(),
        }
    }

    fn read<R>(&self, f: impl FnOnce(&ConnectSpec) -> R) -> R {
        f(&self.value.lock().unwrap_or_else(|e| e.into_inner()))
    }

    /// # Safety
    ///
    /// `len_out` is NULL or writable.
    unsafe fn text(
        &self,
        len_out: *mut usize,
        pick: impl FnOnce(&ConnectSpec) -> Option<Vec<u8>>,
    ) -> *const c_char {
        let picked = self.read(pick);
        // SAFETY: forwarded from this function's contract.
        unsafe { self.texts.opt(picked.as_deref(), len_out) }
    }
}

/// Creates options for a container named `container_id`
/// (`ConnectionOptions::new`) with this client's defaults: a 128 KiB
/// `max-frame-size`, a 60 s idle threshold, `channel-max` 255, no SASL, no
/// TLS. The container id is mandatory and stable across reconnects.
/// Release the result with `weida_amqp_connection_options_drop`.
///
/// # Safety
///
/// `container_id` is NULL or a NUL-terminated string; `out` is NULL or
/// writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_connection_options_new(
    container_id: *const c_char,
    out: *mut *mut weida_amqp_connection_options,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let container_id = unsafe { cstr(container_id) }?;
        let value = weida_amqp_connection_options::new(ConnectSpec {
            options: ConnectionOptions::new(container_id),
            tls: None,
        });
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, weida_c_core::into_handle(value)) };
        Ok(0)
    })
}

/// Selects no SASL layer: the header is `AMQP %d0 1.0.0` and `open` follows
/// at once (`Sasl::None`). The default.
///
/// # Safety
///
/// `h` is NULL or live options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_connection_options_set_sasl_none(
    h: *const weida_amqp_connection_options,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(h, |x| x.options.sasl = Sasl::None) }
}

/// Selects `ANONYMOUS` (`Sasl::Anonymous`).
///
/// # Safety
///
/// `h` is NULL or live options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_connection_options_set_sasl_anonymous(
    h: *const weida_amqp_connection_options,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(h, |x| x.options.sasl = Sasl::Anonymous) }
}

/// Selects `PLAIN` with a user name and a password (`Sasl::Plain`): the
/// password goes in the clear, so it belongs inside TLS. It cannot be read
/// back.
///
/// # Safety
///
/// `h` is NULL or live options; `username` and `password` are NULL or
/// NUL-terminated strings.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_connection_options_set_sasl_plain(
    h: *const weida_amqp_connection_options,
    username: *const c_char,
    password: *const c_char,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let (username, password) =
            unsafe { (cstr(username)?.to_owned(), cstr(password)?.to_owned()) };
        // SAFETY: forwarded from this function's contract.
        match unsafe { update(h, |x| x.options.sasl = Sasl::Plain { username, password }) } {
            0 => Ok(0),
            code => Err(code),
        }
    })
}

/// Selects `EXTERNAL` (`Sasl::External`): the identity comes from the layer
/// below, in practice a TLS client certificate. `authzid` is the optional
/// authorization identity; NULL or empty means whatever the lower layer
/// says.
///
/// # Safety
///
/// `h` is NULL or live options; `authzid` is NULL or a NUL-terminated
/// string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_connection_options_set_sasl_external(
    h: *const weida_amqp_connection_options,
    authzid: *const c_char,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let authzid = unsafe { optional_str(authzid) }?.unwrap_or_default();
        // SAFETY: forwarded from this function's contract.
        match unsafe { update(h, |x| x.options.sasl = Sasl::External { authzid }) } {
            0 => Ok(0),
            code => Err(code),
        }
    })
}

/// The SASL mechanism name (`Sasl::mechanism`): `"ANONYMOUS"`, `"PLAIN"` or
/// `"EXTERNAL"`; NULL for no SASL layer and for NULL. The string is static.
///
/// # Safety
///
/// `h` is NULL or live options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_connection_options_sasl_mechanism(
    h: *const weida_amqp_connection_options,
) -> *const c_char {
    guard_ptr(|| {
        // SAFETY: forwarded from this function's contract.
        let Ok(h) = (unsafe { borrow(h) }) else {
            return std::ptr::null();
        };
        match h.read(|x| x.options.sasl.mechanism()) {
            Some("ANONYMOUS") => c"ANONYMOUS".as_ptr(),
            Some("PLAIN") => c"PLAIN".as_ptr(),
            Some("EXTERNAL") => c"EXTERNAL".as_ptr(),
            _ => std::ptr::null(),
        }
    })
}

/// The `PLAIN` user name (R7 string getter); NULL for another mechanism.
/// The password is never handed back. Valid until the handle is dropped.
///
/// # Safety
///
/// `h` is NULL or live options; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_connection_options_sasl_username(
    h: *const weida_amqp_connection_options,
    len_out: *mut usize,
) -> *const c_char {
    guard_ptr(|| {
        // SAFETY: forwarded from this function's contract.
        match unsafe { borrow(h) } {
            // SAFETY: forwarded from this function's contract.
            Ok(h) => unsafe {
                h.text(len_out, |x| match &x.options.sasl {
                    Sasl::Plain { username, .. } => Some(username.clone().into_bytes()),
                    _ => None,
                })
            },
            // SAFETY: forwarded from this function's contract.
            Err(_) => unsafe { Texts::none(len_out) },
        }
    })
}

/// The `EXTERNAL` authorization identity (R7 string getter); NULL for
/// another mechanism. Valid until the handle is dropped.
///
/// # Safety
///
/// `h` is NULL or live options; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_connection_options_sasl_authzid(
    h: *const weida_amqp_connection_options,
    len_out: *mut usize,
) -> *const c_char {
    guard_ptr(|| {
        // SAFETY: forwarded from this function's contract.
        match unsafe { borrow(h) } {
            // SAFETY: forwarded from this function's contract.
            Ok(h) => unsafe {
                h.text(len_out, |x| match &x.options.sasl {
                    Sasl::External { authzid } => Some(authzid.clone().into_bytes()),
                    _ => None,
                })
            },
            // SAFETY: forwarded from this function's contract.
            Err(_) => unsafe { Texts::none(len_out) },
        }
    })
}

/// Sets the TLS terms of the connection: the trust anchors, the client
/// identity and the verification the connect function builds the rustls
/// configuration from (`Connection::connect_tls`'s `ClientConfig`). The
/// terms are copied now. NULL removes them. A connect function with terms
/// set is `connect_tls` and one without is `connect`, so
/// `weida_amqp_connection_options_set_tls_mode` must say how TLS is
/// reached (`WEIDA_AMQP_TLS_MODE_LAYERED` or `_DIRECT`) for the terms to
/// be used: the Rust library refuses `TlsMode::None` with terms, and a
/// TLS mode without terms, as a configuration error. A server name in the
/// terms is the connection's `tls_server_name` unless one was set on these
/// options.
///
/// # Safety
///
/// `h` is NULL or live options; `tls` is NULL or live terms.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_connection_options_set_tls(
    h: *const weida_amqp_connection_options,
    tls: *const weida_amqp_tls_client,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let tls = if tls.is_null() {
            None
        } else {
            Some(unsafe { borrow(tls) }?.get())
        };
        // SAFETY: forwarded from this function's contract.
        match unsafe { update(h, |x| x.tls = tls) } {
            0 => Ok(0),
            code => Err(code),
        }
    })
}

/// Whether TLS terms are set: 1 or 0; 0 for NULL.
///
/// # Safety
///
/// `h` is NULL or live options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_connection_options_has_tls(
    h: *const weida_amqp_connection_options,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || {
        unsafe { borrow(h) }.map_or(0, |h| h.read(|x| c_int::from(x.tls.is_some())))
    })
}

/// Refuses an unusable configuration where it was configured
/// (`ConnectionOptions::validate`): an empty container id, a `max-frame-size`
/// below 512, a zero or over-long deadline, a TLS server name without TLS.
/// `-WEIDA_AMQP_ECONFIGURATION`, with the reason in the message. The
/// connect functions run it again.
///
/// # Safety
///
/// `h` is NULL or live options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_connection_options_validate(
    h: *const weida_amqp_connection_options,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let h = unsafe { borrow(h) }?;
        h.get().options.validate().map_err(fail)?;
        Ok(0)
    })
}

/// What goes in `open.idle-time-out` (`advertised_idle_time_out`): half the
/// local threshold in milliseconds, at least 1. 1 and `*out` when an idle
/// time-out is set, 0 when none is (nothing is advertised).
///
/// # Safety
///
/// `h` is NULL or live options; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_connection_options_advertised_idle_time_out_ms(
    h: *const weida_amqp_connection_options,
    out: *mut u32,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let h = unsafe { borrow(h) }?;
        match h.read(|x| x.options.advertised_idle_time_out()) {
            Some(v) => {
                // SAFETY: `out` passed `out_ptr`.
                unsafe { write_out(out, v) };
                Ok(1)
            }
            None => Ok(0),
        }
    })
}

/// How many sessions the connection may hold: `channel-max + 1`
/// (`max_sessions`); 0 for NULL.
///
/// # Safety
///
/// `h` is NULL or live options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_connection_options_max_sessions(
    h: *const weida_amqp_connection_options,
) -> u32 {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || {
        unsafe { borrow(h) }.map_or(0, |h| h.read(|x| x.options.max_sessions()))
    })
}

/// Sets `ConnectionOptions::container_id (`open.container-id`, mandatory, stable across reconnects)`.
///
/// # Safety
///
/// `h` is NULL or a live handle; `v` is NULL or a NUL-terminated string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_connection_options_set_container_id(
    h: *const weida_amqp_connection_options,
    v: *const c_char,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let v = unsafe { cstr(v) }?.to_owned();
        // SAFETY: forwarded from this function's contract.
        match unsafe { update(h, |x| x.options.container_id = v) } {
            0 => Ok(0),
            code => Err(code),
        }
    })
}

/// `ConnectionOptions::container_id (`open.container-id`, mandatory, stable across reconnects)` (R7 string getter); NULL for NULL. `len_out` (NULL allowed)
/// receives the byte length. Valid until the handle is dropped.
///
/// # Safety
///
/// `h` is NULL or a live handle; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_connection_options_container_id(
    h: *const weida_amqp_connection_options,
    len_out: *mut usize,
) -> *const c_char {
    guard_ptr(|| {
        // SAFETY: forwarded from this function's contract.
        match unsafe { borrow(h) } {
            // SAFETY: forwarded from this function's contract.
            Ok(h) => unsafe {
                h.text(len_out, |x| {
                    Some(x.options.container_id.as_bytes().to_vec())
                })
            },
            // SAFETY: forwarded from this function's contract.
            Err(_) => unsafe { Texts::none(len_out) },
        }
    })
}

/// Sets `ConnectionOptions::hostname (`open.hostname`; RabbitMQ selects a virtual host through it)`; NULL clears it.
///
/// # Safety
///
/// `h` is NULL or a live handle; `v` is NULL or a NUL-terminated string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_connection_options_set_hostname(
    h: *const weida_amqp_connection_options,
    v: *const c_char,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let v = unsafe { optional_str(v) }?;
        // SAFETY: forwarded from this function's contract.
        match unsafe { update(h, |x| x.options.hostname = v) } {
            0 => Ok(0),
            code => Err(code),
        }
    })
}

/// `ConnectionOptions::hostname (`open.hostname`; RabbitMQ selects a virtual host through it)` (R7 string getter); NULL when unset and for NULL. `len_out` (NULL allowed)
/// receives the byte length. Valid until the handle is dropped.
///
/// # Safety
///
/// `h` is NULL or a live handle; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_connection_options_hostname(
    h: *const weida_amqp_connection_options,
    len_out: *mut usize,
) -> *const c_char {
    guard_ptr(|| {
        // SAFETY: forwarded from this function's contract.
        match unsafe { borrow(h) } {
            // SAFETY: forwarded from this function's contract.
            Ok(h) => unsafe {
                h.text(len_out, |x| {
                    x.options.hostname.as_deref().map(|s| s.as_bytes().to_vec())
                })
            },
            // SAFETY: forwarded from this function's contract.
            Err(_) => unsafe { Texts::none(len_out) },
        }
    })
}

/// Sets `ConnectionOptions::max_frame_size: the largest frame this client accepts (at least 512)`.
///
/// # Safety
///
/// `h` is NULL or a live handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_connection_options_set_max_frame_size(
    h: *const weida_amqp_connection_options,
    v: u32,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(h, |x| x.options.max_frame_size = v) }
}

/// `ConnectionOptions::max_frame_size: the largest frame this client accepts (at least 512)`; 0 for NULL.
///
/// # Safety
///
/// `h` is NULL or a live handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_connection_options_max_frame_size(
    h: *const weida_amqp_connection_options,
) -> u32 {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || {
        unsafe { borrow(h) }.map_or(0, |h| h.read(|x| x.options.max_frame_size))
    })
}

/// Sets `ConnectionOptions::channel_max: the highest channel number this client accepts, one less than the sessions`.
///
/// # Safety
///
/// `h` is NULL or a live handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_connection_options_set_channel_max(
    h: *const weida_amqp_connection_options,
    v: u16,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(h, |x| x.options.channel_max = v) }
}

/// `ConnectionOptions::channel_max: the highest channel number this client accepts, one less than the sessions`; 0 for NULL.
///
/// # Safety
///
/// `h` is NULL or a live handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_connection_options_channel_max(
    h: *const weida_amqp_connection_options,
) -> u16 {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || {
        unsafe { borrow(h) }.map_or(0, |h| h.read(|x| x.options.channel_max))
    })
}

/// Sets `ConnectionOptions::idle_time_out: the local idle threshold (half of it goes on the wire); none turns expiry off` in milliseconds, or none for a negative value (R7).
///
/// # Safety
///
/// `h` is NULL or a live handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_connection_options_set_idle_time_out_ms(
    h: *const weida_amqp_connection_options,
    v: i64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(h, |x| x.options.idle_time_out = optional(v).map(ms)) }
}

/// `ConnectionOptions::idle_time_out: the local idle threshold (half of it goes on the wire); none turns expiry off` in milliseconds; -1 for none and for NULL.
///
/// # Safety
///
/// `h` is NULL or a live handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_connection_options_idle_time_out_ms(
    h: *const weida_amqp_connection_options,
) -> i64 {
    // SAFETY: forwarded from this function's contract.
    guard_or(-1, || {
        unsafe { borrow(h) }.map_or(-1, |h| {
            h.read(|x| {
                x.options
                    .idle_time_out
                    .map_or(-1, |d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX))
            })
        })
    })
}

/// Adds one `open.offered-capabilities` entry (a symbol: ASCII).
///
/// # Safety
///
/// `h` is NULL or a live handle; `v` is NULL or a NUL-terminated string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_connection_options_add_offered_capability(
    h: *const weida_amqp_connection_options,
    v: *const c_char,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let v = unsafe { cstr(v) }?.to_owned();
        // SAFETY: forwarded from this function's contract.
        match unsafe { update(h, |x| x.options.offered_capabilities.push(v)) } {
            0 => Ok(0),
            code => Err(code),
        }
    })
}

/// Removes every `open.offered-capabilities` entry.
///
/// # Safety
///
/// `h` is NULL or a live handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_connection_options_clear_offered_capabilities(
    h: *const weida_amqp_connection_options,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(h, |x| x.options.offered_capabilities.clear()) }
}

/// How many `open.offered-capabilities` entrys there are; 0 for NULL.
///
/// # Safety
///
/// `h` is NULL or a live handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_connection_options_offered_capability_count(
    h: *const weida_amqp_connection_options,
) -> usize {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || {
        unsafe { borrow(h) }.map_or(0, |h| h.read(|x| x.options.offered_capabilities.len()))
    })
}

/// The `index`th `open.offered-capabilities` entry (R7 string getter); NULL past the end. Valid until the
/// handle is dropped.
///
/// # Safety
///
/// `h` is NULL or a live handle; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_connection_options_offered_capability_at(
    h: *const weida_amqp_connection_options,
    index: usize,
    len_out: *mut usize,
) -> *const c_char {
    guard_ptr(|| {
        // SAFETY: forwarded from this function's contract.
        match unsafe { borrow(h) } {
            // SAFETY: forwarded from this function's contract.
            Ok(h) => unsafe {
                h.text(len_out, |x| {
                    x.options
                        .offered_capabilities
                        .get(index)
                        .map(|s| s.as_bytes().to_vec())
                })
            },
            // SAFETY: forwarded from this function's contract.
            Err(_) => unsafe { Texts::none(len_out) },
        }
    })
}

/// Adds one `open.desired-capabilities` entry (a symbol: ASCII).
///
/// # Safety
///
/// `h` is NULL or a live handle; `v` is NULL or a NUL-terminated string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_connection_options_add_desired_capability(
    h: *const weida_amqp_connection_options,
    v: *const c_char,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let v = unsafe { cstr(v) }?.to_owned();
        // SAFETY: forwarded from this function's contract.
        match unsafe { update(h, |x| x.options.desired_capabilities.push(v)) } {
            0 => Ok(0),
            code => Err(code),
        }
    })
}

/// Removes every `open.desired-capabilities` entry.
///
/// # Safety
///
/// `h` is NULL or a live handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_connection_options_clear_desired_capabilities(
    h: *const weida_amqp_connection_options,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(h, |x| x.options.desired_capabilities.clear()) }
}

/// How many `open.desired-capabilities` entrys there are; 0 for NULL.
///
/// # Safety
///
/// `h` is NULL or a live handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_connection_options_desired_capability_count(
    h: *const weida_amqp_connection_options,
) -> usize {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || {
        unsafe { borrow(h) }.map_or(0, |h| h.read(|x| x.options.desired_capabilities.len()))
    })
}

/// The `index`th `open.desired-capabilities` entry (R7 string getter); NULL past the end. Valid until the
/// handle is dropped.
///
/// # Safety
///
/// `h` is NULL or a live handle; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_connection_options_desired_capability_at(
    h: *const weida_amqp_connection_options,
    index: usize,
    len_out: *mut usize,
) -> *const c_char {
    guard_ptr(|| {
        // SAFETY: forwarded from this function's contract.
        match unsafe { borrow(h) } {
            // SAFETY: forwarded from this function's contract.
            Ok(h) => unsafe {
                h.text(len_out, |x| {
                    x.options
                        .desired_capabilities
                        .get(index)
                        .map(|s| s.as_bytes().to_vec())
                })
            },
            // SAFETY: forwarded from this function's contract.
            Err(_) => unsafe { Texts::none(len_out) },
        }
    })
}

/// Sets `ConnectionOptions::tls` to a ``WEIDA_AMQP_TLS_MODE_*`` constant; any other value is `-WEIDA_AMQP_EINVAL`.
///
/// # Safety
///
/// `h` is NULL or a live handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_connection_options_set_tls_mode(
    h: *const weida_amqp_connection_options,
    v: c_int,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { try_update(h, |x| conv::tls_mode(v).map(|v| x.options.tls = v)) }
}

/// `ConnectionOptions::tls`, a ``WEIDA_AMQP_TLS_MODE_*`` constant; 0 for NULL.
///
/// # Safety
///
/// `h` is NULL or a live handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_connection_options_tls_mode(
    h: *const weida_amqp_connection_options,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || {
        unsafe { borrow(h) }.map_or(0, |h| h.read(|x| conv::tls_mode_wire(x.options.tls)))
    })
}

/// Sets `ConnectionOptions::tls_server_name: the name the server certificate is validated against (defaults to the host dialled)`; NULL clears it.
///
/// # Safety
///
/// `h` is NULL or a live handle; `v` is NULL or a NUL-terminated string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_connection_options_set_tls_server_name(
    h: *const weida_amqp_connection_options,
    v: *const c_char,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let v = unsafe { optional_str(v) }?;
        // SAFETY: forwarded from this function's contract.
        match unsafe { update(h, |x| x.options.tls_server_name = v) } {
            0 => Ok(0),
            code => Err(code),
        }
    })
}

/// `ConnectionOptions::tls_server_name: the name the server certificate is validated against (defaults to the host dialled)` (R7 string getter); NULL when unset and for NULL. `len_out` (NULL allowed)
/// receives the byte length. Valid until the handle is dropped.
///
/// # Safety
///
/// `h` is NULL or a live handle; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_connection_options_tls_server_name(
    h: *const weida_amqp_connection_options,
    len_out: *mut usize,
) -> *const c_char {
    guard_ptr(|| {
        // SAFETY: forwarded from this function's contract.
        match unsafe { borrow(h) } {
            // SAFETY: forwarded from this function's contract.
            Ok(h) => unsafe {
                h.text(len_out, |x| {
                    x.options
                        .tls_server_name
                        .as_deref()
                        .map(|s| s.as_bytes().to_vec())
                })
            },
            // SAFETY: forwarded from this function's contract.
            Err(_) => unsafe { Texts::none(len_out) },
        }
    })
}

/// Sets `ConnectionOptions::handshake_timeout: the deadline of every handshake step` in milliseconds.
///
/// # Safety
///
/// `h` is NULL or a live handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_connection_options_set_handshake_timeout_ms(
    h: *const weida_amqp_connection_options,
    v: u64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(h, |x| x.options.handshake_timeout = ms(v)) }
}

/// `ConnectionOptions::handshake_timeout: the deadline of every handshake step` in milliseconds; 0 for NULL.
///
/// # Safety
///
/// `h` is NULL or a live handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_connection_options_handshake_timeout_ms(
    h: *const weida_amqp_connection_options,
) -> u64 {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || {
        unsafe { borrow(h) }.map_or(0, |h| {
            h.read(|x| u64::try_from(x.options.handshake_timeout.as_millis()).unwrap_or(u64::MAX))
        })
    })
}

/// Sets `ConnectionOptions::close_budget: how long `close` waits for the peer's answer` in milliseconds.
///
/// # Safety
///
/// `h` is NULL or a live handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_connection_options_set_close_budget_ms(
    h: *const weida_amqp_connection_options,
    v: u64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(h, |x| x.options.close_budget = ms(v)) }
}

/// `ConnectionOptions::close_budget: how long `close` waits for the peer's answer` in milliseconds; 0 for NULL.
///
/// # Safety
///
/// `h` is NULL or a live handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_connection_options_close_budget_ms(
    h: *const weida_amqp_connection_options,
) -> u64 {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || {
        unsafe { borrow(h) }.map_or(0, |h| {
            h.read(|x| u64::try_from(x.options.close_budget.as_millis()).unwrap_or(u64::MAX))
        })
    })
}

/// Sets `ConnectionOptions::write_timeout: how long the socket may take no octets while output waits for it` in milliseconds.
///
/// # Safety
///
/// `h` is NULL or a live handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_connection_options_set_write_timeout_ms(
    h: *const weida_amqp_connection_options,
    v: u64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(h, |x| x.options.write_timeout = ms(v)) }
}

/// `ConnectionOptions::write_timeout: how long the socket may take no octets while output waits for it` in milliseconds; 0 for NULL.
///
/// # Safety
///
/// `h` is NULL or a live handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_connection_options_write_timeout_ms(
    h: *const weida_amqp_connection_options,
) -> u64 {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || {
        unsafe { borrow(h) }.map_or(0, |h| {
            h.read(|x| u64::try_from(x.options.write_timeout.as_millis()).unwrap_or(u64::MAX))
        })
    })
}

/// Sets `ConnectionOptions::max_resolved_addresses: how many addresses a host name may expand to (R7 count)`.
///
/// # Safety
///
/// `h` is NULL or a live handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_connection_options_set_max_resolved_addresses(
    h: *const weida_amqp_connection_options,
    v: u64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(h, |x| x.options.max_resolved_addresses = count(v)) }
}

/// `ConnectionOptions::max_resolved_addresses: how many addresses a host name may expand to (R7 count)`; 0 for NULL.
///
/// # Safety
///
/// `h` is NULL or a live handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_connection_options_max_resolved_addresses(
    h: *const weida_amqp_connection_options,
) -> u64 {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || {
        unsafe { borrow(h) }.map_or(0, |h| h.read(|x| x.options.max_resolved_addresses as u64))
    })
}

/// Releases connection options. NULL does nothing.
///
/// # Safety
///
/// `h` is NULL or live options, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_connection_options_drop(h: *mut weida_amqp_connection_options) {
    // SAFETY: forwarded from this function's contract.
    guard_void(|| drop(unsafe { release(h) }));
}

/// How a session is begun (`SessionOptions`) under construction: one setter
/// and one getter per field. `weida_amqp_connection_begin` copies it.
pub struct weida_amqp_session_options {
    value: Mutex<SessionOptions>,
    texts: Texts,
}

impl Builder for weida_amqp_session_options {
    type Value = SessionOptions;
    fn cell(&self) -> &Mutex<SessionOptions> {
        &self.value
    }
}

impl weida_amqp_session_options {
    pub(crate) fn new(value: SessionOptions) -> weida_amqp_session_options {
        weida_amqp_session_options {
            value: Mutex::new(value),
            texts: Texts::default(),
        }
    }

    fn read<R>(&self, f: impl FnOnce(&SessionOptions) -> R) -> R {
        f(&self.value.lock().unwrap_or_else(|e| e.into_inner()))
    }

    /// # Safety
    ///
    /// `len_out` is NULL or writable.
    unsafe fn text(
        &self,
        len_out: *mut usize,
        pick: impl FnOnce(&SessionOptions) -> Option<Vec<u8>>,
    ) -> *const c_char {
        let picked = self.read(pick);
        // SAFETY: forwarded from this function's contract.
        unsafe { self.texts.opt(picked.as_deref(), len_out) }
    }
}

/// Sets `SessionOptions::incoming_window (`begin.incoming-window`, in `transfer` frames)`.
///
/// # Safety
///
/// `h` is NULL or a live handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_session_options_set_incoming_window(
    h: *const weida_amqp_session_options,
    v: u32,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(h, |x| x.incoming_window = v) }
}

/// `SessionOptions::incoming_window (`begin.incoming-window`, in `transfer` frames)`; 0 for NULL.
///
/// # Safety
///
/// `h` is NULL or a live handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_session_options_incoming_window(
    h: *const weida_amqp_session_options,
) -> u32 {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || {
        unsafe { borrow(h) }.map_or(0, |h| h.read(|x| x.incoming_window))
    })
}

/// Sets `SessionOptions::outgoing_window (`begin.outgoing-window`, in `transfer` frames)`.
///
/// # Safety
///
/// `h` is NULL or a live handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_session_options_set_outgoing_window(
    h: *const weida_amqp_session_options,
    v: u32,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(h, |x| x.outgoing_window = v) }
}

/// `SessionOptions::outgoing_window (`begin.outgoing-window`, in `transfer` frames)`; 0 for NULL.
///
/// # Safety
///
/// `h` is NULL or a live handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_session_options_outgoing_window(
    h: *const weida_amqp_session_options,
) -> u32 {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || {
        unsafe { borrow(h) }.map_or(0, |h| h.read(|x| x.outgoing_window))
    })
}

/// Sets `SessionOptions::handle_max (`begin.handle-max`, the highest link handle this end accepts)`.
///
/// # Safety
///
/// `h` is NULL or a live handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_session_options_set_handle_max(
    h: *const weida_amqp_session_options,
    v: u32,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(h, |x| x.handle_max = v) }
}

/// `SessionOptions::handle_max (`begin.handle-max`, the highest link handle this end accepts)`; 0 for NULL.
///
/// # Safety
///
/// `h` is NULL or a live handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_session_options_handle_max(
    h: *const weida_amqp_session_options,
) -> u32 {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || {
        unsafe { borrow(h) }.map_or(0, |h| h.read(|x| x.handle_max))
    })
}

/// Adds one `begin.offered-capabilities` entry (a symbol: ASCII).
///
/// # Safety
///
/// `h` is NULL or a live handle; `v` is NULL or a NUL-terminated string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_session_options_add_offered_capability(
    h: *const weida_amqp_session_options,
    v: *const c_char,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let v = unsafe { cstr(v) }?.to_owned();
        // SAFETY: forwarded from this function's contract.
        match unsafe { update(h, |x| x.offered_capabilities.push(v)) } {
            0 => Ok(0),
            code => Err(code),
        }
    })
}

/// Removes every `begin.offered-capabilities` entry.
///
/// # Safety
///
/// `h` is NULL or a live handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_session_options_clear_offered_capabilities(
    h: *const weida_amqp_session_options,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(h, |x| x.offered_capabilities.clear()) }
}

/// How many `begin.offered-capabilities` entrys there are; 0 for NULL.
///
/// # Safety
///
/// `h` is NULL or a live handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_session_options_offered_capability_count(
    h: *const weida_amqp_session_options,
) -> usize {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || {
        unsafe { borrow(h) }.map_or(0, |h| h.read(|x| x.offered_capabilities.len()))
    })
}

/// The `index`th `begin.offered-capabilities` entry (R7 string getter); NULL past the end. Valid until the
/// handle is dropped.
///
/// # Safety
///
/// `h` is NULL or a live handle; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_session_options_offered_capability_at(
    h: *const weida_amqp_session_options,
    index: usize,
    len_out: *mut usize,
) -> *const c_char {
    guard_ptr(|| {
        // SAFETY: forwarded from this function's contract.
        match unsafe { borrow(h) } {
            // SAFETY: forwarded from this function's contract.
            Ok(h) => unsafe {
                h.text(len_out, |x| {
                    x.offered_capabilities
                        .get(index)
                        .map(|s| s.as_bytes().to_vec())
                })
            },
            // SAFETY: forwarded from this function's contract.
            Err(_) => unsafe { Texts::none(len_out) },
        }
    })
}

/// Adds one `begin.desired-capabilities` entry (a symbol: ASCII).
///
/// # Safety
///
/// `h` is NULL or a live handle; `v` is NULL or a NUL-terminated string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_session_options_add_desired_capability(
    h: *const weida_amqp_session_options,
    v: *const c_char,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let v = unsafe { cstr(v) }?.to_owned();
        // SAFETY: forwarded from this function's contract.
        match unsafe { update(h, |x| x.desired_capabilities.push(v)) } {
            0 => Ok(0),
            code => Err(code),
        }
    })
}

/// Removes every `begin.desired-capabilities` entry.
///
/// # Safety
///
/// `h` is NULL or a live handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_session_options_clear_desired_capabilities(
    h: *const weida_amqp_session_options,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(h, |x| x.desired_capabilities.clear()) }
}

/// How many `begin.desired-capabilities` entrys there are; 0 for NULL.
///
/// # Safety
///
/// `h` is NULL or a live handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_session_options_desired_capability_count(
    h: *const weida_amqp_session_options,
) -> usize {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || {
        unsafe { borrow(h) }.map_or(0, |h| h.read(|x| x.desired_capabilities.len()))
    })
}

/// The `index`th `begin.desired-capabilities` entry (R7 string getter); NULL past the end. Valid until the
/// handle is dropped.
///
/// # Safety
///
/// `h` is NULL or a live handle; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_session_options_desired_capability_at(
    h: *const weida_amqp_session_options,
    index: usize,
    len_out: *mut usize,
) -> *const c_char {
    guard_ptr(|| {
        // SAFETY: forwarded from this function's contract.
        match unsafe { borrow(h) } {
            // SAFETY: forwarded from this function's contract.
            Ok(h) => unsafe {
                h.text(len_out, |x| {
                    x.desired_capabilities
                        .get(index)
                        .map(|s| s.as_bytes().to_vec())
                })
            },
            // SAFETY: forwarded from this function's contract.
            Err(_) => unsafe { Texts::none(len_out) },
        }
    })
}

/// Creates session options with the defaults (`SessionOptions::default`):
/// both windows `WEIDA_AMQP_DEFAULT_WINDOW`, `handle-max`
/// `WEIDA_AMQP_DEFAULT_HANDLE_MAX`, no capabilities. Release the result with
/// `weida_amqp_session_options_drop`.
///
/// # Safety
///
/// `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_session_options_new(
    out: *mut *mut weida_amqp_session_options,
) -> c_int {
    create(
        out,
        weida_amqp_session_options::new(SessionOptions::default()),
    )
}

/// Releases session options. NULL does nothing.
///
/// # Safety
///
/// `h` is NULL or live options, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_session_options_drop(h: *mut weida_amqp_session_options) {
    // SAFETY: forwarded from this function's contract.
    guard_void(|| drop(unsafe { release(h) }));
}

/// How a link is attached (`LinkOptions`) under construction: one setter and
/// one getter per field. `weida_amqp_session_attach` copies it and
/// validates it (`LinkOptions::validate`), so a refusal is that op's
/// failure, `-WEIDA_AMQP_ECONFIGURATION`.
pub struct weida_amqp_link_options {
    value: Mutex<LinkOptions>,
    texts: Texts,
}

impl Builder for weida_amqp_link_options {
    type Value = LinkOptions;
    fn cell(&self) -> &Mutex<LinkOptions> {
        &self.value
    }
}

impl weida_amqp_link_options {
    pub(crate) fn new(value: LinkOptions) -> weida_amqp_link_options {
        weida_amqp_link_options {
            value: Mutex::new(value),
            texts: Texts::default(),
        }
    }

    fn read<R>(&self, f: impl FnOnce(&LinkOptions) -> R) -> R {
        f(&self.value.lock().unwrap_or_else(|e| e.into_inner()))
    }

    /// # Safety
    ///
    /// `len_out` is NULL or writable.
    unsafe fn text(
        &self,
        len_out: *mut usize,
        pick: impl FnOnce(&LinkOptions) -> Option<Vec<u8>>,
    ) -> *const c_char {
        let picked = self.read(pick);
        // SAFETY: forwarded from this function's contract.
        unsafe { self.texts.opt(picked.as_deref(), len_out) }
    }
}

/// Sets `LinkOptions::name (`attach.name`, mandatory: the link's identity; a second attach of a name steals the first)`.
///
/// # Safety
///
/// `h` is NULL or a live handle; `v` is NULL or a NUL-terminated string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_link_options_set_name(
    h: *const weida_amqp_link_options,
    v: *const c_char,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let v = unsafe { cstr(v) }?.to_owned();
        // SAFETY: forwarded from this function's contract.
        match unsafe { update(h, |x| x.name = v) } {
            0 => Ok(0),
            code => Err(code),
        }
    })
}

/// `LinkOptions::name (`attach.name`, mandatory: the link's identity; a second attach of a name steals the first)` (R7 string getter); NULL for NULL. `len_out` (NULL allowed)
/// receives the byte length. Valid until the handle is dropped.
///
/// # Safety
///
/// `h` is NULL or a live handle; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_link_options_name(
    h: *const weida_amqp_link_options,
    len_out: *mut usize,
) -> *const c_char {
    guard_ptr(|| {
        // SAFETY: forwarded from this function's contract.
        match unsafe { borrow(h) } {
            // SAFETY: forwarded from this function's contract.
            Ok(h) => unsafe { h.text(len_out, |x| Some(x.name.as_bytes().to_vec())) },
            // SAFETY: forwarded from this function's contract.
            Err(_) => unsafe { Texts::none(len_out) },
        }
    })
}

/// Sets `LinkOptions::role` to a ``WEIDA_AMQP_ROLE_*`` constant; any other value is `-WEIDA_AMQP_EINVAL`.
///
/// # Safety
///
/// `h` is NULL or a live handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_link_options_set_role(
    h: *const weida_amqp_link_options,
    v: c_int,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { try_update(h, |x| conv::role(v).map(|v| x.role = v)) }
}

/// `LinkOptions::role`, a ``WEIDA_AMQP_ROLE_*`` constant; 0 for NULL.
///
/// # Safety
///
/// `h` is NULL or a live handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_link_options_role(h: *const weida_amqp_link_options) -> c_int {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || {
        unsafe { borrow(h) }.map_or(0, |h| h.read(|x| conv::role_wire(x.role)))
    })
}

/// Sets `LinkOptions::snd_settle_mode` to a ``WEIDA_AMQP_SND_SETTLE_MODE_*`` constant; any other value is `-WEIDA_AMQP_EINVAL`.
///
/// # Safety
///
/// `h` is NULL or a live handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_link_options_set_snd_settle_mode(
    h: *const weida_amqp_link_options,
    v: c_int,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe {
        try_update(h, |x| {
            conv::snd_settle_mode(v).map(|v| x.snd_settle_mode = v)
        })
    }
}

/// `LinkOptions::snd_settle_mode`, a ``WEIDA_AMQP_SND_SETTLE_MODE_*`` constant; 2 for NULL.
///
/// # Safety
///
/// `h` is NULL or a live handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_link_options_snd_settle_mode(
    h: *const weida_amqp_link_options,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    guard_or(2, || {
        unsafe { borrow(h) }.map_or(2, |h| {
            h.read(|x| conv::snd_settle_mode_wire(x.snd_settle_mode))
        })
    })
}

/// Sets `LinkOptions::rcv_settle_mode` to a ``WEIDA_AMQP_RCV_SETTLE_MODE_*`` constant; any other value is `-WEIDA_AMQP_EINVAL`.
///
/// # Safety
///
/// `h` is NULL or a live handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_link_options_set_rcv_settle_mode(
    h: *const weida_amqp_link_options,
    v: c_int,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe {
        try_update(h, |x| {
            conv::rcv_settle_mode(v).map(|v| x.rcv_settle_mode = v)
        })
    }
}

/// `LinkOptions::rcv_settle_mode`, a ``WEIDA_AMQP_RCV_SETTLE_MODE_*`` constant; 0 for NULL.
///
/// # Safety
///
/// `h` is NULL or a live handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_link_options_rcv_settle_mode(
    h: *const weida_amqp_link_options,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || {
        unsafe { borrow(h) }.map_or(0, |h| {
            h.read(|x| conv::rcv_settle_mode_wire(x.rcv_settle_mode))
        })
    })
}

/// Sets `LinkOptions::initial_delivery_count: where a sender starts its `delivery-count``.
///
/// # Safety
///
/// `h` is NULL or a live handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_link_options_set_initial_delivery_count(
    h: *const weida_amqp_link_options,
    v: u32,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(h, |x| x.initial_delivery_count = v) }
}

/// `LinkOptions::initial_delivery_count: where a sender starts its `delivery-count``; 0 for NULL.
///
/// # Safety
///
/// `h` is NULL or a live handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_link_options_initial_delivery_count(
    h: *const weida_amqp_link_options,
) -> u32 {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || {
        unsafe { borrow(h) }.map_or(0, |h| h.read(|x| x.initial_delivery_count))
    })
}

/// Adds one `attach.offered-capabilities` entry (a symbol: ASCII).
///
/// # Safety
///
/// `h` is NULL or a live handle; `v` is NULL or a NUL-terminated string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_link_options_add_offered_capability(
    h: *const weida_amqp_link_options,
    v: *const c_char,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let v = unsafe { cstr(v) }?.to_owned();
        // SAFETY: forwarded from this function's contract.
        match unsafe { update(h, |x| x.offered_capabilities.push(v)) } {
            0 => Ok(0),
            code => Err(code),
        }
    })
}

/// Removes every `attach.offered-capabilities` entry.
///
/// # Safety
///
/// `h` is NULL or a live handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_link_options_clear_offered_capabilities(
    h: *const weida_amqp_link_options,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(h, |x| x.offered_capabilities.clear()) }
}

/// How many `attach.offered-capabilities` entrys there are; 0 for NULL.
///
/// # Safety
///
/// `h` is NULL or a live handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_link_options_offered_capability_count(
    h: *const weida_amqp_link_options,
) -> usize {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || {
        unsafe { borrow(h) }.map_or(0, |h| h.read(|x| x.offered_capabilities.len()))
    })
}

/// The `index`th `attach.offered-capabilities` entry (R7 string getter); NULL past the end. Valid until the
/// handle is dropped.
///
/// # Safety
///
/// `h` is NULL or a live handle; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_link_options_offered_capability_at(
    h: *const weida_amqp_link_options,
    index: usize,
    len_out: *mut usize,
) -> *const c_char {
    guard_ptr(|| {
        // SAFETY: forwarded from this function's contract.
        match unsafe { borrow(h) } {
            // SAFETY: forwarded from this function's contract.
            Ok(h) => unsafe {
                h.text(len_out, |x| {
                    x.offered_capabilities
                        .get(index)
                        .map(|s| s.as_bytes().to_vec())
                })
            },
            // SAFETY: forwarded from this function's contract.
            Err(_) => unsafe { Texts::none(len_out) },
        }
    })
}

/// Adds one `attach.desired-capabilities` entry (a symbol: ASCII).
///
/// # Safety
///
/// `h` is NULL or a live handle; `v` is NULL or a NUL-terminated string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_link_options_add_desired_capability(
    h: *const weida_amqp_link_options,
    v: *const c_char,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let v = unsafe { cstr(v) }?.to_owned();
        // SAFETY: forwarded from this function's contract.
        match unsafe { update(h, |x| x.desired_capabilities.push(v)) } {
            0 => Ok(0),
            code => Err(code),
        }
    })
}

/// Removes every `attach.desired-capabilities` entry.
///
/// # Safety
///
/// `h` is NULL or a live handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_link_options_clear_desired_capabilities(
    h: *const weida_amqp_link_options,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(h, |x| x.desired_capabilities.clear()) }
}

/// How many `attach.desired-capabilities` entrys there are; 0 for NULL.
///
/// # Safety
///
/// `h` is NULL or a live handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_link_options_desired_capability_count(
    h: *const weida_amqp_link_options,
) -> usize {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || {
        unsafe { borrow(h) }.map_or(0, |h| h.read(|x| x.desired_capabilities.len()))
    })
}

/// The `index`th `attach.desired-capabilities` entry (R7 string getter); NULL past the end. Valid until the
/// handle is dropped.
///
/// # Safety
///
/// `h` is NULL or a live handle; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_link_options_desired_capability_at(
    h: *const weida_amqp_link_options,
    index: usize,
    len_out: *mut usize,
) -> *const c_char {
    guard_ptr(|| {
        // SAFETY: forwarded from this function's contract.
        match unsafe { borrow(h) } {
            // SAFETY: forwarded from this function's contract.
            Ok(h) => unsafe {
                h.text(len_out, |x| {
                    x.desired_capabilities
                        .get(index)
                        .map(|s| s.as_bytes().to_vec())
                })
            },
            // SAFETY: forwarded from this function's contract.
            Err(_) => unsafe { Texts::none(len_out) },
        }
    })
}

/// The Rust constructors' own value: the terminus the caller names, and a
/// default one for the other end (`Source::default`, `Target::default`), so a
/// peer is never sent a null terminus it must refuse.
fn new_link(
    name: &str,
    source: Option<weida_amqp_rs::Source>,
    target: Option<weida_amqp_rs::Target>,
    receiver: bool,
) -> LinkOptions {
    if receiver {
        LinkOptions::receiver(name, source.unwrap_or_default())
    } else {
        LinkOptions::sender(name, target.unwrap_or_default())
    }
}

/// Creates options for a sending link to `target` (`LinkOptions::sender`):
/// `snd-settle-mode` mixed, `rcv-settle-mode` first, a 16 MiB
/// `max-message-size`, a default (null) source. A NULL `target` is the
/// anonymous terminus (`Target::anonymous`: every transfer then carries
/// `properties.to`). `target` is copied now. Release the result with
/// `weida_amqp_link_options_drop`.
///
/// # Safety
///
/// `name` is NULL or a NUL-terminated string; `target` is NULL or a live
/// target; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_link_options_sender(
    name: *const c_char,
    target: *const weida_amqp_target,
    out: *mut *mut weida_amqp_link_options,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let name = unsafe { cstr(name) }?;
        let target = if target.is_null() {
            weida_amqp_rs::Target::default()
        } else {
            // SAFETY: forwarded from this function's contract.
            unsafe { borrow(target) }?.get()
        };
        let value = weida_amqp_link_options::new(new_link(name, None, Some(target), false));
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, weida_c_core::into_handle(value)) };
        Ok(0)
    })
}

/// Creates options for a receiving link from `source`
/// (`LinkOptions::receiver`), with the defaults of the sender's. A NULL
/// `source` is a default source (no address). `source` is copied now.
/// Release the result with `weida_amqp_link_options_drop`.
///
/// # Safety
///
/// `name` is NULL or a NUL-terminated string; `source` is NULL or a live
/// source; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_link_options_receiver(
    name: *const c_char,
    source: *const weida_amqp_source,
    out: *mut *mut weida_amqp_link_options,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let name = unsafe { cstr(name) }?;
        let source = if source.is_null() {
            weida_amqp_rs::Source::default()
        } else {
            // SAFETY: forwarded from this function's contract.
            unsafe { borrow(source) }?.get()
        };
        let value = weida_amqp_link_options::new(new_link(name, Some(source), None, true));
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, weida_c_core::into_handle(value)) };
        Ok(0)
    })
}

/// Sets `LinkOptions::source`, copied now; NULL removes it (a null source in
/// `attach`).
///
/// # Safety
///
/// `h` is NULL or live options; `source` is NULL or a live source.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_link_options_set_source(
    h: *const weida_amqp_link_options,
    source: *const weida_amqp_source,
) -> c_int {
    guard(|| {
        let source = if source.is_null() {
            None
        } else {
            // SAFETY: forwarded from this function's contract.
            Some(unsafe { borrow(source) }?.get())
        };
        // SAFETY: forwarded from this function's contract.
        match unsafe { update(h, |x| x.source = source) } {
            0 => Ok(0),
            code => Err(code),
        }
    })
}

/// Sets `LinkOptions::target`, copied now; NULL removes it (a null target in
/// `attach`, which is not the anonymous terminus: that is a target with no
/// address).
///
/// # Safety
///
/// `h` is NULL or live options; `target` is NULL or a live target.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_link_options_set_target(
    h: *const weida_amqp_link_options,
    target: *const weida_amqp_target,
) -> c_int {
    guard(|| {
        let target = if target.is_null() {
            None
        } else {
            // SAFETY: forwarded from this function's contract.
            Some(unsafe { borrow(target) }?.get())
        };
        // SAFETY: forwarded from this function's contract.
        match unsafe { update(h, |x| x.target = target) } {
            0 => Ok(0),
            code => Err(code),
        }
    })
}

/// `LinkOptions::source` as a new source handle: 1 and `*out` when set, 0
/// when not. Release the result with `weida_amqp_source_drop`.
///
/// # Safety
///
/// `h` is NULL or live options; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_link_options_source(
    h: *const weida_amqp_link_options,
    out: *mut *mut weida_amqp_source,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let h = unsafe { borrow(h) }?;
        match h.read(|x| x.source.clone()) {
            Some(source) => {
                // SAFETY: `out` passed `out_ptr`.
                unsafe {
                    write_out(
                        out,
                        weida_c_core::into_handle(weida_amqp_source::new(source)),
                    )
                };
                Ok(1)
            }
            None => Ok(0),
        }
    })
}

/// `LinkOptions::target` as a new target handle: 1 and `*out` when set, 0
/// when not. Release the result with `weida_amqp_target_drop`.
///
/// # Safety
///
/// `h` is NULL or live options; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_link_options_target(
    h: *const weida_amqp_link_options,
    out: *mut *mut weida_amqp_target,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let h = unsafe { borrow(h) }?;
        match h.read(|x| x.target.clone()) {
            Some(target) => {
                // SAFETY: `out` passed `out_ptr`.
                unsafe {
                    write_out(
                        out,
                        weida_c_core::into_handle(weida_amqp_target::new(target)),
                    )
                };
                Ok(1)
            }
            None => Ok(0),
        }
    })
}

/// Sets `LinkOptions::max_message_size`, or none for a negative value (R7):
/// zero or none means no limit, which is agreeing to a message of unbounded
/// size. The default is `WEIDA_AMQP_DEFAULT_MAX_MESSAGE_SIZE`.
///
/// # Safety
///
/// `h` is NULL or live options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_link_options_set_max_message_size(
    h: *const weida_amqp_link_options,
    v: i64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(h, |x| x.max_message_size = optional(v)) }
}

/// `LinkOptions::max_message_size`; -1 for none and for NULL (and for a size
/// above `i64::MAX`, which the setter cannot make).
///
/// # Safety
///
/// `h` is NULL or live options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_link_options_max_message_size(
    h: *const weida_amqp_link_options,
) -> i64 {
    // SAFETY: forwarded from this function's contract.
    guard_or(-1, || {
        unsafe { borrow(h) }.map_or(-1, |h| {
            h.read(|x| {
                x.max_message_size
                    .map_or(-1, |n| i64::try_from(n).unwrap_or(-1))
            })
        })
    })
}

/// Refuses an unusable configuration where it is configured
/// (`LinkOptions::validate`): an empty name. `-WEIDA_AMQP_ECONFIGURATION`.
/// `weida_amqp_session_attach` runs it again.
///
/// # Safety
///
/// `h` is NULL or live options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_link_options_validate(
    h: *const weida_amqp_link_options,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let h = unsafe { borrow(h) }?;
        h.get().validate().map_err(fail)?;
        Ok(0)
    })
}

/// Releases link options. NULL does nothing.
///
/// # Safety
///
/// `h` is NULL or live options, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_link_options_drop(h: *mut weida_amqp_link_options) {
    // SAFETY: forwarded from this function's contract.
    guard_void(|| drop(unsafe { release(h) }));
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::WEIDA_AMQP_ECONFIGURATION;
    use crate::machinery::WEIDA_AMQP_EINVAL;
    use crate::terminus::{
        weida_amqp_source_address, weida_amqp_source_drop, weida_amqp_target_drop,
    };
    use crate::values::*;
    use std::ffi::CStr;
    use std::ptr::{null, null_mut};

    fn text(ptr: *const c_char) -> Option<String> {
        // SAFETY: a getter's non-NULL result is a NUL-terminated string.
        (!ptr.is_null()).then(|| {
            unsafe { CStr::from_ptr(ptr) }
                .to_str()
                .expect("UTF-8")
                .to_owned()
        })
    }

    #[test]
    fn connection_options_land_on_their_fields_and_read_back() {
        let mut h = null_mut();
        // SAFETY: live handles, C strings and writable out-parameters.
        unsafe {
            assert_eq!(weida_amqp_connection_options_new(c"me".as_ptr(), &mut h), 0);
            assert_eq!(
                text(weida_amqp_connection_options_container_id(h, null_mut())).as_deref(),
                Some("me")
            );
            assert_eq!(
                weida_amqp_connection_options_max_frame_size(h),
                WEIDA_AMQP_DEFAULT_MAX_FRAME_SIZE
            );
            assert_eq!(
                weida_amqp_connection_options_idle_time_out_ms(h),
                WEIDA_AMQP_DEFAULT_IDLE_TIME_OUT_MS
            );
            assert_eq!(weida_amqp_connection_options_set_max_frame_size(h, 4096), 0);
            assert_eq!(weida_amqp_connection_options_set_channel_max(h, 9), 0);
            assert_eq!(weida_amqp_connection_options_max_sessions(h), 10);
            assert_eq!(
                weida_amqp_connection_options_set_hostname(h, c"vhost:a".as_ptr()),
                0
            );
            assert_eq!(
                text(weida_amqp_connection_options_hostname(h, null_mut())).as_deref(),
                Some("vhost:a")
            );
            assert_eq!(weida_amqp_connection_options_set_hostname(h, null()), 0);
            assert!(weida_amqp_connection_options_hostname(h, null_mut()).is_null());
            assert_eq!(
                weida_amqp_connection_options_add_offered_capability(h, c"a".as_ptr()),
                0
            );
            assert_eq!(
                weida_amqp_connection_options_add_desired_capability(h, c"b".as_ptr()),
                0
            );
            assert_eq!(weida_amqp_connection_options_offered_capability_count(h), 1);
            assert_eq!(
                text(weida_amqp_connection_options_desired_capability_at(
                    h,
                    0,
                    null_mut()
                ))
                .as_deref(),
                Some("b")
            );
            assert!(
                weida_amqp_connection_options_desired_capability_at(h, 1, null_mut()).is_null()
            );
            assert_eq!(
                weida_amqp_connection_options_set_handshake_timeout_ms(h, 1500),
                0
            );
            assert_eq!(weida_amqp_connection_options_handshake_timeout_ms(h), 1500);
            assert_eq!(
                weida_amqp_connection_options_set_max_resolved_addresses(h, 3),
                0
            );
            assert_eq!(weida_amqp_connection_options_max_resolved_addresses(h), 3);

            // Half the threshold is advertised, and none turns it off.
            assert_eq!(
                weida_amqp_connection_options_set_idle_time_out_ms(h, 1000),
                0
            );
            let mut advertised = 0;
            assert_eq!(
                weida_amqp_connection_options_advertised_idle_time_out_ms(h, &mut advertised),
                1
            );
            assert_eq!(advertised, 500);
            assert_eq!(weida_amqp_connection_options_set_idle_time_out_ms(h, -1), 0);
            assert_eq!(
                weida_amqp_connection_options_advertised_idle_time_out_ms(h, &mut advertised),
                0
            );
            assert_eq!(weida_amqp_connection_options_idle_time_out_ms(h), -1);

            // The four SASL choices, and a password that is not read back.
            assert!(weida_amqp_connection_options_sasl_mechanism(h).is_null());
            assert_eq!(weida_amqp_connection_options_set_sasl_anonymous(h), 0);
            assert_eq!(
                text(weida_amqp_connection_options_sasl_mechanism(h)).as_deref(),
                Some("ANONYMOUS")
            );
            assert_eq!(
                weida_amqp_connection_options_set_sasl_plain(
                    h,
                    c"user".as_ptr(),
                    c"secret".as_ptr()
                ),
                0
            );
            assert_eq!(
                text(weida_amqp_connection_options_sasl_mechanism(h)).as_deref(),
                Some("PLAIN")
            );
            assert_eq!(
                text(weida_amqp_connection_options_sasl_username(h, null_mut())).as_deref(),
                Some("user")
            );
            assert_eq!(
                weida_amqp_connection_options_set_sasl_external(h, null()),
                0
            );
            assert_eq!(
                text(weida_amqp_connection_options_sasl_mechanism(h)).as_deref(),
                Some("EXTERNAL")
            );
            assert_eq!(
                text(weida_amqp_connection_options_sasl_authzid(h, null_mut())).as_deref(),
                Some("")
            );
            assert_eq!(weida_amqp_connection_options_set_sasl_none(h), 0);
            assert!(weida_amqp_connection_options_sasl_mechanism(h).is_null());

            // Refusals are at configuration time.
            assert_eq!(weida_amqp_connection_options_validate(h), 0);
            assert_eq!(weida_amqp_connection_options_set_max_frame_size(h, 100), 0);
            assert_eq!(
                weida_amqp_connection_options_validate(h),
                -WEIDA_AMQP_ECONFIGURATION
            );
            assert_eq!(weida_amqp_connection_options_set_max_frame_size(h, 4096), 0);
            assert_eq!(
                weida_amqp_connection_options_set_tls_server_name(h, c"x".as_ptr()),
                0
            );
            assert_eq!(
                weida_amqp_connection_options_validate(h),
                -WEIDA_AMQP_ECONFIGURATION,
                "a server name without TLS"
            );
            assert_eq!(
                weida_amqp_connection_options_set_tls_mode(h, 7),
                -WEIDA_AMQP_EINVAL
            );
            assert_eq!(
                weida_amqp_connection_options_set_container_id(h, null()),
                -WEIDA_AMQP_EINVAL
            );
            weida_amqp_connection_options_drop(h);
        }
    }

    #[test]
    fn session_options_default_to_the_rust_defaults() {
        let mut h = null_mut();
        // SAFETY: live handles and writable out-parameters.
        unsafe {
            assert_eq!(weida_amqp_session_options_new(&mut h), 0);
            assert_eq!(
                weida_amqp_session_options_incoming_window(h),
                WEIDA_AMQP_DEFAULT_WINDOW
            );
            assert_eq!(
                weida_amqp_session_options_outgoing_window(h),
                WEIDA_AMQP_DEFAULT_WINDOW
            );
            assert_eq!(
                weida_amqp_session_options_handle_max(h),
                WEIDA_AMQP_DEFAULT_HANDLE_MAX
            );
            assert_eq!(weida_amqp_session_options_set_handle_max(h, 7), 0);
            assert_eq!(weida_amqp_session_options_handle_max(h), 7);
            assert_eq!(
                weida_amqp_session_options_add_desired_capability(h, c"c".as_ptr()),
                0
            );
            assert_eq!(weida_amqp_session_options_desired_capability_count(h), 1);
            assert_eq!(weida_amqp_session_options_clear_desired_capabilities(h), 0);
            assert_eq!(weida_amqp_session_options_desired_capability_count(h), 0);
            weida_amqp_session_options_drop(h);
        }
    }

    #[test]
    fn link_options_give_the_other_end_the_rust_default_terminus() {
        let (mut sender, mut receiver) = (null_mut(), null_mut());
        let (mut source, mut target) = (null_mut(), null_mut());
        // SAFETY: live handles, C strings and writable out-parameters.
        unsafe {
            assert_eq!(
                weida_amqp_link_options_sender(c"s".as_ptr(), null(), &mut sender),
                0
            );
            assert_eq!(weida_amqp_link_options_role(sender), WEIDA_AMQP_ROLE_SENDER);
            // `LinkOptions::sender` gives the sender a default source and the
            // named (here: anonymous) target.
            assert_eq!(weida_amqp_link_options_source(sender, &mut source), 1);
            assert_eq!(weida_amqp_link_options_target(sender, &mut target), 1);
            assert!(weida_amqp_source_address(source, null_mut()).is_null());
            weida_amqp_source_drop(source);
            weida_amqp_target_drop(target);
            assert_eq!(
                weida_amqp_link_options_snd_settle_mode(sender),
                WEIDA_AMQP_SND_SETTLE_MODE_MIXED
            );
            assert_eq!(
                weida_amqp_link_options_max_message_size(sender),
                16 * 1024 * 1024
            );
            assert_eq!(weida_amqp_link_options_set_max_message_size(sender, -1), 0);
            assert_eq!(weida_amqp_link_options_max_message_size(sender), -1);
            assert_eq!(
                weida_amqp_link_options_set_rcv_settle_mode(
                    sender,
                    WEIDA_AMQP_RCV_SETTLE_MODE_SECOND
                ),
                0
            );
            assert_eq!(
                weida_amqp_link_options_rcv_settle_mode(sender),
                WEIDA_AMQP_RCV_SETTLE_MODE_SECOND
            );
            assert_eq!(
                weida_amqp_link_options_set_role(sender, 5),
                -WEIDA_AMQP_EINVAL
            );
            assert_eq!(weida_amqp_link_options_set_target(sender, null()), 0);
            assert_eq!(
                weida_amqp_link_options_target(sender, &mut target),
                0,
                "NULL removes it"
            );
            assert_eq!(weida_amqp_link_options_validate(sender), 0);

            assert_eq!(
                weida_amqp_link_options_receiver(c"r".as_ptr(), null(), &mut receiver),
                0
            );
            assert_eq!(
                weida_amqp_link_options_role(receiver),
                WEIDA_AMQP_ROLE_RECEIVER
            );
            assert_eq!(weida_amqp_link_options_source(receiver, &mut source), 1);
            assert_eq!(weida_amqp_link_options_target(receiver, &mut target), 1);
            weida_amqp_source_drop(source);
            weida_amqp_target_drop(target);
            assert_eq!(weida_amqp_link_options_set_name(receiver, c"".as_ptr()), 0);
            assert_eq!(
                weida_amqp_link_options_validate(receiver),
                -WEIDA_AMQP_ECONFIGURATION
            );
            weida_amqp_link_options_drop(sender);
            weida_amqp_link_options_drop(receiver);
        }
    }
}
