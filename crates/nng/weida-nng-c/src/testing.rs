//! What the unit tests of the socket modules share.

use std::ffi::{CStr, c_int};
use std::time::Duration;

use crate::context::{weida_nng_context, weida_nng_context_owned};
use crate::machinery::{WEIDA_NNG_EAGAIN, weida_nng_last_error_message};

/// The expected time of one wait: past it a wait reports and goes on.
pub(crate) const WAIT: Duration = Duration::from_secs(10);

pub(crate) fn last_message() -> String {
    // SAFETY: read on the thread that failed, before its next failure.
    let text = unsafe { weida_nng_last_error_message() };
    if text.is_null() {
        return "(no error recorded)".to_owned();
    }
    // SAFETY: a non-NULL message is a NUL-terminated string.
    unsafe { CStr::from_ptr(text) }
        .to_string_lossy()
        .into_owned()
}

#[track_caller]
pub(crate) fn ok(rc: c_int) {
    assert_eq!(rc, 0, "failed with {rc}: {}", last_message());
}

/// A context with two workers, which the pipe-event queue's blocking bridge
/// needs only on a multi-thread runtime, and every context is one.
pub(crate) fn context() -> *mut weida_nng_context {
    let mut ctx = std::ptr::null_mut();
    // SAFETY: a writable out-parameter.
    ok(unsafe { weida_nng_context_owned(2, &mut ctx) });
    ctx
}

/// Calls `attempt` (a wait at timeout 0) until it stops answering
/// `-WEIDA_NNG_EAGAIN`, reporting past the expected time.
pub(crate) async fn settle(what: &str, mut attempt: impl FnMut() -> c_int) -> c_int {
    let mut rc = -WEIDA_NNG_EAGAIN;
    weida_testkit::until(what, WAIT, || {
        rc = attempt();
        rc != -WEIDA_NNG_EAGAIN
    })
    .await;
    rc
}

/// A certificate authority and one identity signed by it.
pub(crate) struct Pki {
    pub(crate) ca_pem: Vec<u8>,
    pub(crate) cert_pem: Vec<u8>,
    pub(crate) key_pem: Vec<u8>,
}

/// A CA and a leaf for `name`, generated for the test so that nothing
/// expires and no private key lives in the repository.
pub(crate) fn pki(name: &str) -> Pki {
    let mut ca_params = rcgen::CertificateParams::new(Vec::<String>::new()).expect("ca params");
    ca_params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
    ca_params
        .distinguished_name
        .push(rcgen::DnType::CommonName, "weida-nng-c test CA");
    let ca =
        rcgen::CertifiedIssuer::self_signed(ca_params, rcgen::KeyPair::generate().expect("ca key"))
            .expect("ca");
    let mut leaf_params =
        rcgen::CertificateParams::new(vec![name.to_owned()]).expect("leaf params");
    leaf_params
        .distinguished_name
        .push(rcgen::DnType::CommonName, name);
    let leaf_key = rcgen::KeyPair::generate().expect("leaf key");
    let leaf = leaf_params.signed_by(&leaf_key, &ca).expect("leaf");
    Pki {
        ca_pem: ca.pem().into_bytes(),
        cert_pem: leaf.pem().into_bytes(),
        key_pem: leaf_key.serialize_pem().into_bytes(),
    }
}
