//! TLS terms (docs/c/http.md, "TLS"): the core's client and server
//! builders, which every protocol library exports under its own prefix.

use std::ffi::{c_char, c_int};
use std::sync::{Arc, Mutex};

use weida_c_core::tls::{ClientAuth, ClientTlsBuilder, ServerTlsBuilder, Verify};
use weida_c_core::value::{Builder, create, wire};
use weida_c_core::{borrow, bytes, cstr, guard, guard_void, release};
use weida_http_rs::Error;

use crate::error::fail;

/// Check the server's certificate: the chain must lead to a trust anchor and
/// name the server (the host of the URL). The default.
pub const WEIDA_HTTP_TLS_VERIFY_PEER: c_int = 0;
/// Accept any certificate. The handshake is encrypted and authenticates
/// nobody; for tests and for a link something else authenticates.
pub const WEIDA_HTTP_TLS_VERIFY_NONE: c_int = 1;

/// Ask for no client certificate. The default.
pub const WEIDA_HTTP_CLIENT_AUTH_NONE: c_int = 0;
/// Ask for a client certificate and verify it when one is presented.
pub const WEIDA_HTTP_CLIENT_AUTH_OPTIONAL: c_int = 1;
/// Require a client certificate and verify it.
pub const WEIDA_HTTP_CLIENT_AUTH_REQUIRED: c_int = 2;

fn tls_error(e: impl std::fmt::Display) -> c_int {
    fail(Error::Tls(e.to_string()))
}

/// A client's TLS terms under construction: trust anchors, an optional
/// client identity, verification on or off. Set on the client options with
/// `weida_http_client_options_set_tls`, which builds the terms and copies
/// the result. There is no server name: the name the certificate must carry
/// is the host of each URL (`ClientOptions::tls` is a rustls configuration
/// and nothing more).
pub struct weida_http_tls_client {
    builder: Mutex<ClientTlsBuilder>,
}

impl Builder for weida_http_tls_client {
    type Value = ClientTlsBuilder;
    fn cell(&self) -> &Mutex<ClientTlsBuilder> {
        &self.builder
    }
}

impl weida_http_tls_client {
    /// The rustls configuration of the terms as they stand: `Error::Tls`
    /// for material the core's builder refuses.
    pub(crate) fn config(&self) -> Result<Arc<rustls::ClientConfig>, Error> {
        self.get()
            .build()
            .map(|tls| tls.config)
            .map_err(|e| Error::Tls(e.to_string()))
    }
}

/// Creates empty terms: no anchor, no identity, verification on. Release the
/// result with `weida_http_tls_client_drop`.
///
/// # Safety
///
/// `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_tls_client_new(out: *mut *mut weida_http_tls_client) -> c_int {
    create(
        out,
        weida_http_tls_client {
            builder: Mutex::new(ClientTlsBuilder::new()),
        },
    )
}

/// Adds every certificate of a PEM text as a trust anchor; returns how many
/// (0 or more), or `-WEIDA_HTTP_ETLS` for a text that is not PEM
/// certificates or an anchor rustls refuses, nothing added.
///
/// # Safety
///
/// `b` is NULL or live terms; `pem` is NULL or `len` readable bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_tls_client_add_anchors_pem(
    b: *const weida_http_tls_client,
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
            .map_err(tls_error)?;
        Ok(c_int::try_from(added).unwrap_or(c_int::MAX))
    })
}

/// As `weida_http_tls_client_add_anchors_pem`, reading the PEM file at
/// `path`. The file is read now, not at connect.
///
/// # Safety
///
/// `b` is NULL or live terms; `path` is NULL or a NUL-terminated string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_tls_client_add_anchors_path(
    b: *const weida_http_tls_client,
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
            .map_err(tls_error)?;
        Ok(c_int::try_from(added).unwrap_or(c_int::MAX))
    })
}

/// Sets the client's own identity for a server that asks for one: a PEM
/// certificate chain and its PEM private key. The key is held in memory
/// that is wiped when the terms are dropped. `-WEIDA_HTTP_ETLS` for a chain
/// or key that is not PEM, the identity unchanged.
///
/// # Safety
///
/// `b` is NULL or live terms; `chain` and `key` are NULL or point to
/// `chain_len` and `key_len` readable bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_tls_client_set_identity_pem(
    b: *const weida_http_tls_client,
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
            .map_err(tls_error)?;
        Ok(0)
    })
}

/// Sets how the server's certificate is judged: a
/// `WEIDA_HTTP_TLS_VERIFY_*` constant. Any other value is
/// `-WEIDA_HTTP_EINVAL`. Verifying with no anchor added is refused by
/// `weida_http_client_options_set_tls`, which builds the terms, not here.
///
/// # Safety
///
/// `b` is NULL or live terms.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_tls_client_set_verify(
    b: *const weida_http_tls_client,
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
pub unsafe extern "C" fn weida_http_tls_client_drop(b: *mut weida_http_tls_client) {
    // SAFETY: forwarded from this function's contract.
    guard_void(|| drop(unsafe { release(b) }));
}

/// A server's TLS terms under construction: its identity and how it judges
/// client certificates. Used by `weida_http_server_bind_tls` and
/// `weida_http_server_bind_quic`, which build the terms and copy the result.
pub struct weida_http_tls_server {
    builder: Mutex<ServerTlsBuilder>,
}

impl Builder for weida_http_tls_server {
    type Value = ServerTlsBuilder;
    fn cell(&self) -> &Mutex<ServerTlsBuilder> {
        &self.builder
    }
}

/// The rustls configuration of server terms as they stand: `Error::Tls` for
/// material the core's builder refuses or for no identity. The bind calls
/// build a copy of the terms taken at the call.
pub(crate) fn server_config(terms: &ServerTlsBuilder) -> Result<Arc<rustls::ServerConfig>, Error> {
    terms.build().map_err(|e| Error::Tls(e.to_string()))
}

/// Creates empty terms: no identity, no client certificates asked for.
/// Release the result with `weida_http_tls_server_drop`.
///
/// # Safety
///
/// `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_tls_server_new(out: *mut *mut weida_http_tls_server) -> c_int {
    create(
        out,
        weida_http_tls_server {
            builder: Mutex::new(ServerTlsBuilder::new()),
        },
    )
}

/// Sets the server's identity: a PEM certificate chain and its PEM private
/// key, held in memory that is wiped when the terms are dropped.
/// `-WEIDA_HTTP_ETLS` for a chain or key that is not PEM, the identity
/// unchanged.
///
/// # Safety
///
/// `b` is NULL or live terms; `chain` and `key` are NULL or point to
/// `chain_len` and `key_len` readable bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_tls_server_set_identity_pem(
    b: *const weida_http_tls_server,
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
            .map_err(tls_error)?;
        Ok(0)
    })
}

/// Adds every certificate of a PEM text as an anchor client certificates are
/// verified against; returns how many, or `-WEIDA_HTTP_ETLS` for a text that
/// is not PEM certificates, nothing added.
///
/// # Safety
///
/// `b` is NULL or live terms; `pem` is NULL or `len` readable bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_tls_server_add_client_anchors_pem(
    b: *const weida_http_tls_server,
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
            .add_client_anchors_pem(pem)
            .map_err(tls_error)?;
        Ok(c_int::try_from(added).unwrap_or(c_int::MAX))
    })
}

/// Sets how client certificates are judged: a `WEIDA_HTTP_CLIENT_AUTH_*`
/// constant. Any other value is `-WEIDA_HTTP_EINVAL`. Asking for client
/// certificates with no anchor added is refused when the terms are built.
///
/// # Safety
///
/// `b` is NULL or live terms.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_tls_server_set_client_auth(
    b: *const weida_http_tls_server,
    auth: c_int,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let b = unsafe { borrow(b) }?;
        let auth = wire(auth, |v| match v {
            0 => Some(ClientAuth::None),
            1 => Some(ClientAuth::Optional),
            2 => Some(ClientAuth::Required),
            _ => None,
        })?;
        b.cell()
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .set_client_auth(auth);
        Ok(0)
    })
}

/// Releases TLS terms. NULL does nothing.
///
/// # Safety
///
/// `b` is NULL or live terms, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_tls_server_drop(b: *mut weida_http_tls_server) {
    // SAFETY: forwarded from this function's contract.
    guard_void(|| drop(unsafe { release(b) }));
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::WEIDA_HTTP_ETLS;
    use crate::machinery::WEIDA_HTTP_EINVAL;

    fn client_terms() -> *mut weida_http_tls_client {
        let mut b = std::ptr::null_mut();
        // SAFETY: a writable out-parameter.
        assert_eq!(unsafe { weida_http_tls_client_new(&mut b) }, 0);
        b
    }

    fn server_terms() -> *mut weida_http_tls_server {
        let mut b = std::ptr::null_mut();
        // SAFETY: a writable out-parameter.
        assert_eq!(unsafe { weida_http_tls_server_new(&mut b) }, 0);
        b
    }

    #[test]
    fn client_terms_without_an_anchor_refuse_when_they_are_built() {
        let b = client_terms();
        // SAFETY: live terms.
        let built = unsafe { borrow(b) }.expect("live").config();
        assert!(matches!(built, Err(Error::Tls(_))));
        // SAFETY: live terms, dropped once.
        unsafe { weida_http_tls_client_drop(b) };
    }

    #[test]
    fn client_terms_that_accept_any_certificate_build() {
        let b = client_terms();
        // SAFETY: live terms.
        unsafe {
            assert_eq!(
                weida_http_tls_client_set_verify(b, WEIDA_HTTP_TLS_VERIFY_NONE),
                0
            );
            assert!(borrow(b).expect("live").config().is_ok());
            weida_http_tls_client_drop(b);
        }
    }

    #[test]
    fn server_terms_need_an_identity_and_an_anchor_when_certificates_are_required() {
        let b = server_terms();
        // SAFETY: live terms.
        unsafe {
            assert!(matches!(
                server_config(&borrow(b).expect("live").get()),
                Err(Error::Tls(_))
            ));
            assert_eq!(
                weida_http_tls_server_set_client_auth(b, 3),
                -WEIDA_HTTP_EINVAL
            );
            weida_http_tls_server_drop(b);
        }
    }

    #[test]
    fn material_that_is_not_pem_is_a_tls_error_and_a_null_is_invalid() {
        let b = client_terms();
        let s = server_terms();
        let junk = b"-----BEGIN CERTIFICATE-----\nnot base64!\n-----END CERTIFICATE-----\n";
        // SAFETY: live terms and readable bytes.
        unsafe {
            assert_eq!(weida_http_tls_client_set_verify(b, 2), -WEIDA_HTTP_EINVAL);
            assert_eq!(
                weida_http_tls_client_add_anchors_pem(b, junk.as_ptr(), junk.len()),
                -WEIDA_HTTP_ETLS
            );
            assert_eq!(
                weida_http_tls_server_add_client_anchors_pem(s, junk.as_ptr(), junk.len()),
                -WEIDA_HTTP_ETLS
            );
            assert_eq!(
                weida_http_tls_server_set_identity_pem(
                    s,
                    junk.as_ptr(),
                    junk.len(),
                    junk.as_ptr(),
                    junk.len()
                ),
                -WEIDA_HTTP_ETLS
            );
            assert_eq!(
                weida_http_tls_client_add_anchors_pem(b, std::ptr::null(), 1),
                -WEIDA_HTTP_EINVAL
            );
            weida_http_tls_client_drop(b);
            weida_http_tls_server_drop(s);
        }
    }
}
