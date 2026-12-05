//! `TlsConfig`, the `tls+tcp` transport's configuration: the authentication
//! mode, the CA, this side's certificate and key, the server name to expect
//! (docs/c/nng.md, "TLS").
//!
//! One handle serves both roles, because the Rust library's value does: a
//! listener needs a certificate and key, a dialler needs a CA (or an
//! authentication mode of none), and `TlsConfig::validate(listening)` says
//! which. The PEM is checked by the core's TLS builders when it is set, so
//! a text that is not PEM is refused at the setter and not at the first
//! handshake.

use std::ffi::{c_char, c_int};
use std::sync::Mutex;

use weida_c_core::tls::ClientTlsBuilder;
use weida_c_core::value::{Builder, create, optional_str, update, value_or_default};
use weida_c_core::{borrow, guard, guard_or, guard_void, into_handle, release, write_out};
use weida_nng_rs::{AuthMode, Error, TlsConfig};
use zeroize::Zeroizing;

use crate::error::fail;
use crate::values::{auth_mode_from, auth_mode_to};

/// A TLS configuration with its private key held in memory that is wiped
/// when it is dropped. Everything else is the Rust value.
#[derive(Clone, Default)]
pub struct TlsValue {
    auth_mode: AuthMode,
    ca_pem: Option<Vec<u8>>,
    cert_pem: Option<Vec<u8>>,
    key_pem: Option<Zeroizing<Vec<u8>>>,
    server_name: Option<String>,
}

impl TlsValue {
    /// The Rust library's value. Its `key_pem` is a plain `Vec<u8>` that the
    /// library does not wipe (a finding for `weida-nng`, docs/c/nng.md,
    /// "Decisions this mapping took"); the copy made here lives as long as
    /// the socket options that take it.
    pub(crate) fn config(&self) -> TlsConfig {
        TlsConfig {
            auth_mode: self.auth_mode,
            ca_pem: self.ca_pem.clone(),
            cert_pem: self.cert_pem.clone(),
            key_pem: self.key_pem.as_ref().map(|key| key.to_vec()),
            server_name: self.server_name.clone(),
        }
    }

    /// The value of a configuration the Rust library holds.
    pub(crate) fn of(config: &TlsConfig) -> TlsValue {
        TlsValue {
            auth_mode: config.auth_mode,
            ca_pem: config.ca_pem.clone(),
            cert_pem: config.cert_pem.clone(),
            key_pem: config
                .key_pem
                .as_ref()
                .map(|key| Zeroizing::new(key.clone())),
            server_name: config.server_name.clone(),
        }
    }

    /// `TlsConfig::validate`, and the PEM the library would only read at the
    /// first handshake.
    fn validate(&self, listening: bool) -> Result<(), Error> {
        self.config().validate(listening)?;
        if let Some(ca) = &self.ca_pem {
            check_anchors(ca)?;
        }
        if let (Some(cert), Some(key)) = (&self.cert_pem, &self.key_pem) {
            check_identity(cert, key)?;
        }
        Ok(())
    }
}

fn refused(why: impl std::fmt::Display) -> Error {
    Error::EINVAL(why.to_string().into())
}

/// Refuses PEM that holds no usable certificate.
fn check_anchors(pem: &[u8]) -> Result<(), Error> {
    match ClientTlsBuilder::new().add_anchors_pem(pem) {
        Ok(0) => Err(refused("the CA PEM contains no certificate")),
        Ok(_) => Ok(()),
        Err(e) => Err(refused(e)),
    }
}

/// Refuses a chain and key that do not parse. The key is held in the
/// builder's own wiped memory for the call.
fn check_identity(cert: &[u8], key: &[u8]) -> Result<(), Error> {
    ClientTlsBuilder::new()
        .set_identity_pem(cert, key)
        .map_err(refused)
}

/// `TlsConfig` as a builder. Wherever a function takes one, NULL means no
/// TLS configuration (`SocketOptions::tls` is `None`). The private key is
/// write only, as in the Rust library, and is wiped when the handle is
/// dropped.
pub struct weida_nng_tls_config {
    cell: Mutex<TlsValue>,
}

impl Builder for weida_nng_tls_config {
    type Value = TlsValue;
    fn cell(&self) -> &Mutex<TlsValue> {
        &self.cell
    }
}

impl weida_nng_tls_config {
    pub(crate) fn of(value: TlsValue) -> weida_nng_tls_config {
        weida_nng_tls_config {
            cell: Mutex::new(value),
        }
    }
}

/// Creates a configuration with `TlsConfig::default`: authentication mode
/// `WEIDA_NNG_TLS_AUTH_MODE_REQUIRED`, no CA, no certificate or key, no
/// server name. Release it with `weida_nng_tls_config_drop`.
///
/// # Safety
///
/// `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_tls_config_new(out: *mut *mut weida_nng_tls_config) -> c_int {
    create(out, weida_nng_tls_config::of(TlsValue::default()))
}

/// `TlsConfig::auth_mode`: a `WEIDA_NNG_TLS_AUTH_MODE_*` constant, otherwise
/// `-WEIDA_NNG_EINVAL`.
///
/// # Safety
///
/// `c` is NULL or a live configuration.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_tls_config_set_auth_mode(
    c: *const weida_nng_tls_config,
    auth_mode: c_int,
) -> c_int {
    guard(|| {
        let mode = auth_mode_from(auth_mode)?;
        // SAFETY: forwarded from this function's contract.
        match unsafe { update(c, |c| c.auth_mode = mode) } {
            rc if rc < 0 => Err(rc),
            rc => Ok(rc),
        }
    })
}

/// `TlsConfig::ca_pem`: the anchors a peer's certificate is validated
/// against, PEM. NULL with `len == 0` is none. A text that holds no PEM
/// certificate is refused with `-WEIDA_NNG_EINVALID_VALUE` and the value is
/// left as it was.
///
/// # Safety
///
/// `c` is NULL or a live configuration; `pem` is NULL or `len` readable
/// bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_tls_config_set_ca_pem(
    c: *const weida_nng_tls_config,
    pem: *const u8,
    len: usize,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let pem = unsafe { weida_c_core::value::optional_bytes(pem, len) }?;
        if let Some(pem) = &pem {
            check_anchors(pem).map_err(fail)?;
        }
        // SAFETY: forwarded from this function's contract.
        match unsafe { update(c, |c| c.ca_pem = pem) } {
            rc if rc < 0 => Err(rc),
            rc => Ok(rc),
        }
    })
}

/// `TlsConfig::cert_pem`: this side's certificate chain, leaf first, PEM.
/// NULL with `len == 0` is none. Required on a listener. It is checked
/// together with the key by `weida_nng_tls_config_validate`.
///
/// # Safety
///
/// `c` is NULL or a live configuration; `pem` is NULL or `len` readable
/// bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_tls_config_set_cert_pem(
    c: *const weida_nng_tls_config,
    pem: *const u8,
    len: usize,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let pem = unsafe { weida_c_core::value::optional_bytes(pem, len) }?;
        // SAFETY: forwarded from this function's contract.
        match unsafe { update(c, |c| c.cert_pem = pem) } {
            rc if rc < 0 => Err(rc),
            rc => Ok(rc),
        }
    })
}

/// `TlsConfig::key_pem`: this side's private key, PEM. NULL with `len == 0`
/// is none. **Write only**: nothing reads it back, and the copy this handle
/// holds is wiped when it is dropped. The Rust library keeps its own copy in
/// the socket options that take this configuration, which it does not wipe.
///
/// # Safety
///
/// `c` is NULL or a live configuration; `pem` is NULL or `len` readable
/// bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_tls_config_set_key_pem(
    c: *const weida_nng_tls_config,
    pem: *const u8,
    len: usize,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let pem = unsafe { weida_c_core::value::optional_bytes(pem, len) }?;
        let pem = pem.map(Zeroizing::new);
        // SAFETY: forwarded from this function's contract.
        match unsafe { update(c, |c| c.key_pem = pem) } {
            rc if rc < 0 => Err(rc),
            rc => Ok(rc),
        }
    })
}

/// `TlsConfig::server_name`: the name a dialled peer's certificate is
/// checked against, overriding the one in the URL. NULL is none.
///
/// # Safety
///
/// `c` is NULL or a live configuration; `name` is NULL or a NUL-terminated
/// string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_tls_config_set_server_name(
    c: *const weida_nng_tls_config,
    name: *const c_char,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let name = unsafe { optional_str(name) }?;
        // SAFETY: forwarded from this function's contract.
        match unsafe { update(c, |c| c.server_name = name) } {
            rc if rc < 0 => Err(rc),
            rc => Ok(rc),
        }
    })
}

/// `TlsConfig::validate`: refuses a configuration that cannot do what it
/// says, where it is configured: an authentication mode with no CA, a
/// certificate without its key or the key without its certificate, a
/// listener (`listening` non-zero) with no certificate, PEM that does not
/// parse. `-WEIDA_NNG_EINVALID_VALUE`, with the reason in the message.
///
/// # Safety
///
/// `c` is NULL or a live configuration.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_tls_config_validate(
    c: *const weida_nng_tls_config,
    listening: c_int,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        unsafe { borrow(c) }?
            .get()
            .validate(listening != 0)
            .map_err(fail)?;
        Ok(0)
    })
}

/// `TlsConfig::auth_mode`: a `WEIDA_NNG_TLS_AUTH_MODE_*` constant; -1 for
/// NULL.
///
/// # Safety
///
/// `c` is NULL or a live configuration.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_tls_config_auth_mode(c: *const weida_nng_tls_config) -> c_int {
    // SAFETY: forwarded from this function's contract.
    guard_or(-1, || {
        unsafe { borrow(c) }.map_or(-1, |c| auth_mode_to(c.get().auth_mode))
    })
}

/// 1 when a CA is configured (`TlsConfig::ca_pem`), 0 when not.
///
/// # Safety
///
/// `c` is NULL or a live configuration.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_tls_config_has_ca(c: *const weida_nng_tls_config) -> c_int {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || {
        unsafe { borrow(c) }.map_or(0, |c| c_int::from(c.get().ca_pem.is_some()))
    })
}

/// 1 when a certificate chain is configured (`TlsConfig::cert_pem`), 0 when
/// not.
///
/// # Safety
///
/// `c` is NULL or a live configuration.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_tls_config_has_cert(c: *const weida_nng_tls_config) -> c_int {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || {
        unsafe { borrow(c) }.map_or(0, |c| c_int::from(c.get().cert_pem.is_some()))
    })
}

/// 1 when a private key is configured (`TlsConfig::key_pem`; the key itself
/// is write only), 0 when not.
///
/// # Safety
///
/// `c` is NULL or a live configuration.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_tls_config_has_key(c: *const weida_nng_tls_config) -> c_int {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || {
        unsafe { borrow(c) }.map_or(0, |c| c_int::from(c.get().key_pem.is_some()))
    })
}

/// 1 when a server name is configured (`TlsConfig::server_name`), 0 when
/// not.
///
/// # Safety
///
/// `c` is NULL or a live configuration.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_tls_config_has_server_name(
    c: *const weida_nng_tls_config,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || {
        unsafe { borrow(c) }.map_or(0, |c| c_int::from(c.get().server_name.is_some()))
    })
}

/// Releases a configuration and wipes its copy of the private key. NULL does
/// nothing.
///
/// # Safety
///
/// `c` is NULL or a live configuration, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_tls_config_drop(c: *mut weida_nng_tls_config) {
    // SAFETY: forwarded from this function's contract.
    guard_void(|| drop(unsafe { release(c) }));
}

/// The TLS configuration a call takes: a copy of the handle's, or none for
/// NULL.
///
/// # Safety
///
/// `c` is NULL or a live configuration.
pub(crate) unsafe fn optional_config(
    c: *const weida_nng_tls_config,
) -> Result<Option<TlsConfig>, c_int> {
    if c.is_null() {
        return Ok(None);
    }
    // SAFETY: forwarded from this function's contract.
    Ok(Some(unsafe { value_or_default(c) }?.config()))
}

/// Hands a copy of `config` to the caller as a new handle.
///
/// # Safety
///
/// `out` passed `out_ptr`.
pub(crate) unsafe fn hand_out(config: &TlsConfig, out: *mut *mut weida_nng_tls_config) {
    // SAFETY: by the caller's contract `out` is non-NULL and writable.
    unsafe {
        write_out(
            out,
            into_handle(weida_nng_tls_config::of(TlsValue::of(config))),
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::WEIDA_NNG_EINVALID_VALUE;
    use crate::machinery::WEIDA_NNG_EINVAL;
    use crate::values::{WEIDA_NNG_TLS_AUTH_MODE_NONE, WEIDA_NNG_TLS_AUTH_MODE_OPTIONAL};
    use std::ptr::{null, null_mut};

    /// A CA, and a leaf signed by it for `localhost`, as PEM.
    pub(crate) fn pems() -> (String, String, String) {
        let pki = crate::testing::pki("localhost");
        (
            String::from_utf8(pki.ca_pem).expect("PEM"),
            String::from_utf8(pki.cert_pem).expect("PEM"),
            String::from_utf8(pki.key_pem).expect("PEM"),
        )
    }

    fn config() -> *mut weida_nng_tls_config {
        let mut c = null_mut();
        // SAFETY: a writable out-parameter.
        assert_eq!(unsafe { weida_nng_tls_config_new(&mut c) }, 0);
        c
    }

    #[test]
    fn every_setter_lands_on_its_field_and_the_key_stays_write_only() {
        let (ca, cert, key) = pems();
        let c = config();
        // SAFETY: a live configuration and readable PEM throughout.
        unsafe {
            assert_eq!(
                weida_nng_tls_config_auth_mode(c),
                crate::values::WEIDA_NNG_TLS_AUTH_MODE_REQUIRED
            );
            assert_eq!(
                weida_nng_tls_config_set_auth_mode(c, WEIDA_NNG_TLS_AUTH_MODE_OPTIONAL),
                0
            );
            assert_eq!(weida_nng_tls_config_set_ca_pem(c, ca.as_ptr(), ca.len()), 0);
            assert_eq!(
                weida_nng_tls_config_set_cert_pem(c, cert.as_ptr(), cert.len()),
                0
            );
            assert_eq!(
                weida_nng_tls_config_set_key_pem(c, key.as_ptr(), key.len()),
                0
            );
            assert_eq!(
                weida_nng_tls_config_set_server_name(c, c"example.test".as_ptr()),
                0
            );
            let value = borrow(c).expect("live").get().config();
            assert_eq!(value.auth_mode, AuthMode::Optional);
            assert_eq!(value.ca_pem.as_deref(), Some(ca.as_bytes()));
            assert_eq!(value.cert_pem.as_deref(), Some(cert.as_bytes()));
            assert_eq!(value.key_pem.as_deref(), Some(key.as_bytes()));
            assert_eq!(value.server_name.as_deref(), Some("example.test"));
            assert_eq!(weida_nng_tls_config_validate(c, 1), 0);
            assert_eq!(weida_nng_tls_config_has_ca(c), 1);
            assert_eq!(weida_nng_tls_config_has_cert(c), 1);
            assert_eq!(weida_nng_tls_config_has_key(c), 1);
            assert_eq!(weida_nng_tls_config_has_server_name(c), 1);

            assert_eq!(weida_nng_tls_config_set_key_pem(c, null(), 0), 0);
            assert_eq!(weida_nng_tls_config_has_key(c), 0);
            assert_eq!(
                weida_nng_tls_config_validate(c, 0),
                -WEIDA_NNG_EINVALID_VALUE,
                "a certificate without its key"
            );
            weida_nng_tls_config_drop(c);
        }
    }

    #[test]
    fn what_the_rust_library_refuses_is_refused_where_it_is_configured() {
        let (ca, _, _) = pems();
        let c = config();
        // SAFETY: a live configuration and readable bytes throughout.
        unsafe {
            assert_eq!(
                weida_nng_tls_config_validate(c, 0),
                -WEIDA_NNG_EINVALID_VALUE,
                "an authentication mode with no CA"
            );
            assert_eq!(
                weida_nng_tls_config_set_auth_mode(c, WEIDA_NNG_TLS_AUTH_MODE_NONE),
                0
            );
            assert_eq!(weida_nng_tls_config_validate(c, 0), 0);
            assert_eq!(
                weida_nng_tls_config_validate(c, 1),
                -WEIDA_NNG_EINVALID_VALUE,
                "a listener with no certificate"
            );
            assert_eq!(
                weida_nng_tls_config_set_ca_pem(c, b"not pem".as_ptr(), 7),
                -WEIDA_NNG_EINVALID_VALUE
            );
            assert_eq!(weida_nng_tls_config_has_ca(c), 0, "left as it was");
            assert_eq!(weida_nng_tls_config_set_ca_pem(c, ca.as_ptr(), ca.len()), 0);
            assert_eq!(weida_nng_tls_config_set_auth_mode(c, 9), -WEIDA_NNG_EINVAL);
            assert_eq!(
                weida_nng_tls_config_set_cert_pem(c, b"x".as_ptr(), 0),
                0,
                "an empty non-NULL text is an empty certificate"
            );
            assert_eq!(
                weida_nng_tls_config_set_cert_pem(c, null(), 3),
                -WEIDA_NNG_EINVAL
            );
            weida_nng_tls_config_drop(c);
            assert_eq!(
                weida_nng_tls_config_set_auth_mode(null(), 0),
                -WEIDA_NNG_EINVAL
            );
            assert_eq!(weida_nng_tls_config_auth_mode(null()), -1);
        }
    }

    #[test]
    fn a_copy_handed_out_holds_the_same_value() {
        let (ca, cert, key) = pems();
        let original = TlsConfig {
            auth_mode: AuthMode::None,
            ca_pem: Some(ca.into_bytes()),
            cert_pem: Some(cert.into_bytes()),
            key_pem: Some(key.into_bytes()),
            server_name: Some("h".into()),
        };
        let mut out = null_mut();
        // SAFETY: a writable out-parameter and a live handle.
        unsafe {
            hand_out(&original, &mut out);
            assert_eq!(optional_config(out).expect("live"), Some(original));
            assert_eq!(optional_config(null()).expect("NULL is none"), None);
            weida_nng_tls_config_drop(out);
        }
    }
}
