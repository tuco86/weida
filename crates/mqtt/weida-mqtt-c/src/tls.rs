//! TLS terms for the connection (docs/c/mqtt.md, "TLS"): the core's client
//! builder, which every protocol library exports under its own prefix.

use std::ffi::{c_char, c_int};
use std::sync::Mutex;

use weida_c_core::tls::{ClientTlsBuilder, Verify};
use weida_c_core::{borrow, bytes, cstr, guard, guard_void, release};
use weida_mqtt_rs::{Error, TlsOptions};

use crate::error::fail;
use weida_c_core::value::{Builder, create, wire};

/// Check the server's certificate: the chain must lead to a trust anchor and
/// name the server. The default.
pub const WEIDA_MQTT_TLS_VERIFY_PEER: c_int = 0;
/// Accept any certificate. The handshake is encrypted and authenticates
/// nobody; for tests and for a link something else authenticates.
pub const WEIDA_MQTT_TLS_VERIFY_NONE: c_int = 1;

/// A client's TLS terms under construction: trust anchors, an optional
/// client identity, the name the certificate must carry. Set on the
/// connection options with `weida_mqtt_connect_options_set_tls`, which
/// copies it.
pub struct weida_mqtt_tls_client {
    builder: Mutex<ClientTlsBuilder>,
}

impl Builder for weida_mqtt_tls_client {
    type Value = ClientTlsBuilder;
    fn cell(&self) -> &Mutex<ClientTlsBuilder> {
        &self.builder
    }
}

impl weida_mqtt_tls_client {
    /// The `TlsOptions` of the terms as they stand. Material the core's
    /// builder refuses is `Error::Configuration`, as is every unusable
    /// option of this library.
    pub(crate) fn options(&self) -> Result<TlsOptions, Error> {
        let tls = self
            .get()
            .build()
            .map_err(|e| Error::Configuration(format!("TLS: {e}")))?;
        let options = TlsOptions::new(tls.config);
        Ok(match tls.server_name {
            Some(name) => options.with_server_name(name.to_str()),
            None => options,
        })
    }
}

/// Creates empty terms: no anchor, no identity, verification on. Release the
/// result with `weida_mqtt_tls_client_drop`.
///
/// # Safety
///
/// `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_tls_client_new(out: *mut *mut weida_mqtt_tls_client) -> c_int {
    create(
        out,
        weida_mqtt_tls_client {
            builder: Mutex::new(ClientTlsBuilder::new()),
        },
    )
}

/// Adds every certificate of a PEM text as a trust anchor; returns how many
/// (0 or more), or `-WEIDA_MQTT_ECONFIGURATION` for a text that is not
/// PEM certificates or an anchor rustls refuses, nothing added.
///
/// # Safety
///
/// `b` is NULL or live terms; `pem` is NULL or `len` readable bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_tls_client_add_anchors_pem(
    b: *const weida_mqtt_tls_client,
    pem: *const u8,
    len: usize,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let (b, pem) = unsafe { (borrow(b)?, bytes(pem, len)?) };
        let added = b
            .cell()
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .add_anchors_pem(pem)
            .map_err(|e| fail(Error::Configuration(format!("TLS: {e}"))))?;
        Ok(c_int::try_from(added).unwrap_or(c_int::MAX))
    })
}

/// As `weida_mqtt_tls_client_add_anchors_pem`, reading the PEM file at
/// `path`. The file is read now, not at connect.
///
/// # Safety
///
/// `b` is NULL or live terms; `path` is NULL or a NUL-terminated string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_tls_client_add_anchors_path(
    b: *const weida_mqtt_tls_client,
    path: *const c_char,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let (b, path) = unsafe { (borrow(b)?, cstr(path)?) };
        let added = b
            .cell()
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .add_anchors_path(std::path::Path::new(path))
            .map_err(|e| fail(Error::Configuration(format!("TLS: {e}"))))?;
        Ok(c_int::try_from(added).unwrap_or(c_int::MAX))
    })
}

/// Sets the client's own identity for a server that asks for one: a PEM
/// certificate chain and its PEM private key. The key is held in memory
/// that is wiped when the terms are dropped. `-WEIDA_MQTT_ECONFIGURATION`
/// for a chain or key that is not PEM, the identity unchanged.
///
/// # Safety
///
/// `b` is NULL or live terms; `chain` and `key` are NULL or point to
/// `chain_len` and `key_len` readable bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_tls_client_set_identity_pem(
    b: *const weida_mqtt_tls_client,
    chain: *const u8,
    chain_len: usize,
    key: *const u8,
    key_len: usize,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let (b, chain, key) =
            unsafe { (borrow(b)?, bytes(chain, chain_len)?, bytes(key, key_len)?) };
        b.cell()
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .set_identity_pem(chain, key)
            .map_err(|e| fail(Error::Configuration(format!("TLS: {e}"))))?;
        Ok(0)
    })
}

/// Sets the name the server's certificate must carry and that goes in SNI
/// (`TlsOptions::with_server_name`): a DNS name or an IP literal.
/// Without one, the host of the connect address is used.
/// `-WEIDA_MQTT_ECONFIGURATION` for text that is neither.
///
/// # Safety
///
/// `b` is NULL or live terms; `name` is NULL or a NUL-terminated string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_tls_client_set_server_name(
    b: *const weida_mqtt_tls_client,
    name: *const c_char,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let (b, name) = unsafe { (borrow(b)?, cstr(name)?) };
        b.cell()
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .set_server_name(name)
            .map_err(|e| fail(Error::Configuration(format!("TLS: {e}"))))?;
        Ok(0)
    })
}

/// Sets how the server's certificate is judged: a
/// `WEIDA_MQTT_TLS_VERIFY_*` constant. Any other value is
/// `-WEIDA_MQTT_EINVAL`. Verifying with no anchor added is refused by
/// `weida_mqtt_connect_options_set_tls`, which builds the terms, not here.
///
/// # Safety
///
/// `b` is NULL or live terms.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_tls_client_set_verify(
    b: *const weida_mqtt_tls_client,
    verify: c_int,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let b = unsafe { borrow(b) }?;
        let verify = wire(verify, |v| match v {
            0 => Some(Verify::Verify),
            1 => Some(Verify::None),
            _ => None,
        })?;
        b.cell()
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .set_verify(verify);
        Ok(0)
    })
}

/// Releases TLS terms. NULL does nothing.
///
/// # Safety
///
/// `b` is NULL or live terms, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_tls_client_drop(b: *mut weida_mqtt_tls_client) {
    // SAFETY: forwarded from this function's contract.
    guard_void(|| drop(unsafe { release(b) }));
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::WEIDA_MQTT_ECONFIGURATION;
    use crate::machinery::WEIDA_MQTT_EINVAL;

    fn terms() -> *mut weida_mqtt_tls_client {
        let mut b = std::ptr::null_mut();
        // SAFETY: a writable out-parameter.
        assert_eq!(unsafe { weida_mqtt_tls_client_new(&mut b) }, 0);
        b
    }

    #[test]
    fn terms_without_an_anchor_refuse_when_they_are_built() {
        let b = terms();
        // SAFETY: live terms.
        let built = unsafe { borrow(b) }.expect("live").options();
        assert!(matches!(built, Err(Error::Configuration(_))));
        // SAFETY: live terms, dropped once.
        unsafe { weida_mqtt_tls_client_drop(b) };
    }

    #[test]
    fn terms_that_accept_any_certificate_build_and_carry_their_name() {
        let b = terms();
        let name = c"broker.example";
        // SAFETY: live terms and NUL-terminated names.
        unsafe {
            assert_eq!(
                weida_mqtt_tls_client_set_verify(b, WEIDA_MQTT_TLS_VERIFY_NONE),
                0
            );
            assert_eq!(weida_mqtt_tls_client_set_server_name(b, name.as_ptr()), 0);
            let options = borrow(b).expect("live").options().expect("builds");
            assert_eq!(options.server_name.as_deref(), Some("broker.example"));
            weida_mqtt_tls_client_drop(b);
        }
    }

    #[test]
    fn material_that_is_not_pem_and_enums_out_of_range_are_refused() {
        let b = terms();
        // SAFETY: live terms and readable bytes.
        unsafe {
            assert_eq!(weida_mqtt_tls_client_set_verify(b, 2), -WEIDA_MQTT_EINVAL);
            let junk = b"-----BEGIN CERTIFICATE-----\nnot base64!\n-----END CERTIFICATE-----\n";
            assert_eq!(
                weida_mqtt_tls_client_add_anchors_pem(b, junk.as_ptr(), junk.len()),
                -WEIDA_MQTT_ECONFIGURATION
            );
            assert_eq!(
                weida_mqtt_tls_client_set_server_name(b, c"not a name".as_ptr()),
                -WEIDA_MQTT_ECONFIGURATION
            );
            assert_eq!(
                weida_mqtt_tls_client_add_anchors_pem(b, std::ptr::null(), 1),
                -WEIDA_MQTT_EINVAL
            );
            weida_mqtt_tls_client_drop(b);
        }
    }
}
