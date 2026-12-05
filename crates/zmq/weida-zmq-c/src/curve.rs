//! The CURVE keys at the ABI, as the bytes they are (docs/c/zmq.md,
//! "CURVE keys"). A key crosses as 32 binary octets, or as the 40
//! characters of Z85 `zmq_setsockopt` also takes; the sockets take them
//! through `weida_zmq_socket_options_set_curve_*`.

use std::ffi::{c_char, c_int};

use weida_c_core::{bytes, guard, out_ptr};
use weida_zmq_rs::{CurvePublicKey, CurveSecretKey};
use weida_zmtp::z85;

use crate::error::fail;

/// Writes `key` and a NUL to the 41 bytes at `out`, which passed `out_ptr`.
///
/// # Safety
///
/// `out` points to 41 writable bytes.
unsafe fn write_z85(text: &str, out: *mut c_char) {
    // SAFETY: by the caller's contract `out` has room for 40 characters and
    // the NUL, and a Z85 key text is 40 ASCII characters.
    unsafe {
        std::ptr::copy_nonoverlapping(text.as_ptr().cast::<c_char>(), out, text.len());
        out.add(text.len()).write(0);
    }
}

/// `keypair`: a fresh key pair, as `zmq_curve_keypair` returns one: the
/// public key to the 32 bytes at `out_public`, the secret key to the 32 bytes
/// at `out_secret`. The secret key is the caller's to protect and to wipe.
///
/// # Safety
///
/// Both outs are NULL or point to 32 writable bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_curve_keypair(
    out_public: *mut u8,
    out_secret: *mut u8,
) -> c_int {
    guard(|| {
        let (out_public, out_secret) = (out_ptr(out_public)?, out_ptr(out_secret)?);
        let (public, secret) = weida_zmq_rs::curve::keypair();
        let raw = z85::decode_key(&secret.to_z85()).expect("our own Z85 text decodes");
        // SAFETY: both passed `out_ptr` and have room for 32 bytes.
        unsafe {
            std::ptr::copy_nonoverlapping(public.as_bytes().as_ptr(), out_public, 32);
            std::ptr::copy_nonoverlapping(raw.as_ptr(), out_secret, 32);
        }
        Ok(0)
    })
}

/// `CurvePublicKey::parse`: a public key as `zmq_setsockopt` takes one, 32
/// binary octets or 40 characters of Z85, written as 32 octets to `out`.
/// Any other length, or 40 characters that are not Z85, is
/// `-WEIDA_ZMQ_EINVALID_VALUE`.
///
/// # Safety
///
/// `data` is NULL or points to `len` readable bytes; `out` is NULL or points
/// to 32 writable bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_curve_public_key_parse(
    data: *const u8,
    len: usize,
    out: *mut u8,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let key = CurvePublicKey::parse(unsafe { bytes(data, len) }?).map_err(fail)?;
        // SAFETY: `out` passed `out_ptr` and has room for 32 bytes.
        unsafe { std::ptr::copy_nonoverlapping(key.as_bytes().as_ptr(), out, 32) };
        Ok(0)
    })
}

/// `CurvePublicKey::to_z85`: the 40-character Z85 form of the 32-octet key at
/// `key`, and a NUL, written to the 41 bytes at `out`.
///
/// # Safety
///
/// `key` is NULL or points to 32 readable bytes; `out` is NULL or points to 41
/// writable bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_curve_public_key_to_z85(
    key: *const u8,
    out: *mut c_char,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let key = unsafe { bytes(key, 32) }?;
        let key = CurvePublicKey::from_bytes(key.try_into().expect("32 octets"));
        // SAFETY: `out` passed `out_ptr` and has room for 41 bytes.
        unsafe { write_z85(&key.to_z85(), out) };
        Ok(0)
    })
}

/// `CurveSecretKey::parse`: a secret key as `zmq_setsockopt` takes one, 32
/// binary octets or 40 characters of Z85, written as 32 octets to `out`.
/// Errors as `weida_zmq_curve_public_key_parse`.
///
/// # Safety
///
/// `data` is NULL or points to `len` readable bytes; `out` is NULL or points
/// to 32 writable bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_curve_secret_key_parse(
    data: *const u8,
    len: usize,
    out: *mut u8,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let key = CurveSecretKey::parse(unsafe { bytes(data, len) }?).map_err(fail)?;
        let raw = z85::decode_key(&key.to_z85()).expect("our own Z85 text decodes");
        // SAFETY: `out` passed `out_ptr` and has room for 32 bytes.
        unsafe { std::ptr::copy_nonoverlapping(raw.as_ptr(), out, 32) };
        Ok(0)
    })
}

/// `CurveSecretKey::public_key`: the public key a secret key belongs to
/// (X25519 derives one from the other), written as 32 octets to `out`. The
/// secret key is 32 binary octets or 40 characters of Z85.
///
/// # Safety
///
/// `data` is NULL or points to `len` readable bytes; `out` is NULL or points
/// to 32 writable bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_curve_secret_key_public_key(
    data: *const u8,
    len: usize,
    out: *mut u8,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let key = CurveSecretKey::parse(unsafe { bytes(data, len) }?).map_err(fail)?;
        // SAFETY: `out` passed `out_ptr` and has room for 32 bytes.
        unsafe { std::ptr::copy_nonoverlapping(key.public_key().as_bytes().as_ptr(), out, 32) };
        Ok(0)
    })
}

/// `CurveSecretKey::to_z85`: the 40-character Z85 form of a secret key (32
/// octets or 40 characters), and a NUL, written to the 41 bytes at `out`.
/// Writing a secret key down is this deliberate call; the text is the
/// caller's to protect and to wipe.
///
/// # Safety
///
/// `data` is NULL or points to `len` readable bytes; `out` is NULL or points
/// to 41 writable bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_curve_secret_key_to_z85(
    data: *const u8,
    len: usize,
    out: *mut c_char,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let key = CurveSecretKey::parse(unsafe { bytes(data, len) }?).map_err(fail)?;
        // SAFETY: `out` passed `out_ptr` and has room for 41 bytes.
        unsafe { write_z85(&key.to_z85(), out) };
        Ok(0)
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::WEIDA_ZMQ_EINVALID_VALUE;
    use crate::machinery::WEIDA_ZMQ_EINVAL;
    use std::ffi::CStr;
    use std::ptr::{null, null_mut};

    fn pair() -> ([u8; 32], [u8; 32]) {
        let (mut public, mut secret) = ([0u8; 32], [0u8; 32]);
        // SAFETY: two writable 32-byte buffers.
        assert_eq!(
            unsafe { weida_zmq_curve_keypair(public.as_mut_ptr(), secret.as_mut_ptr()) },
            0
        );
        (public, secret)
    }

    #[test]
    fn a_keypair_is_a_pair_and_both_forms_parse_to_the_same_octets() {
        let (public, secret) = pair();
        let (other, _) = pair();
        assert_ne!(public, other, "every pair is fresh");
        // SAFETY: readable and writable buffers of the stated sizes.
        unsafe {
            let mut derived = [0u8; 32];
            assert_eq!(
                weida_zmq_curve_secret_key_public_key(secret.as_ptr(), 32, derived.as_mut_ptr()),
                0
            );
            assert_eq!(
                derived, public,
                "the public key is derived from the secret key"
            );

            let mut text = [0 as c_char; 41];
            assert_eq!(
                weida_zmq_curve_public_key_to_z85(public.as_ptr(), text.as_mut_ptr()),
                0
            );
            let z85 = CStr::from_ptr(text.as_ptr()).to_bytes().to_vec();
            assert_eq!(z85.len(), 40);
            let mut parsed = [0u8; 32];
            assert_eq!(
                weida_zmq_curve_public_key_parse(z85.as_ptr(), 40, parsed.as_mut_ptr()),
                0
            );
            assert_eq!(parsed, public);

            let mut secret_text = [0 as c_char; 41];
            assert_eq!(
                weida_zmq_curve_secret_key_to_z85(secret.as_ptr(), 32, secret_text.as_mut_ptr()),
                0
            );
            let z85 = CStr::from_ptr(secret_text.as_ptr()).to_bytes().to_vec();
            let mut parsed = [0u8; 32];
            assert_eq!(
                weida_zmq_curve_secret_key_parse(z85.as_ptr(), 40, parsed.as_mut_ptr()),
                0
            );
            assert_eq!(parsed, secret);
        }
    }

    #[test]
    fn a_key_of_another_length_is_the_librarys_refusal_and_null_is_the_abis() {
        let mut out = [0u8; 32];
        // SAFETY: readable and writable buffers, NULL on purpose.
        unsafe {
            assert_eq!(
                weida_zmq_curve_public_key_parse(b"short".as_ptr(), 5, out.as_mut_ptr()),
                -WEIDA_ZMQ_EINVALID_VALUE
            );
            assert_eq!(
                weida_zmq_curve_secret_key_parse([1u8; 40].as_ptr(), 40, out.as_mut_ptr()),
                -WEIDA_ZMQ_EINVALID_VALUE,
                "forty octets outside the Z85 alphabet"
            );
            assert_eq!(
                weida_zmq_curve_public_key_parse(null(), 32, out.as_mut_ptr()),
                -WEIDA_ZMQ_EINVAL
            );
            assert_eq!(
                weida_zmq_curve_keypair(null_mut(), out.as_mut_ptr()),
                -WEIDA_ZMQ_EINVAL
            );
            assert_eq!(
                weida_zmq_curve_public_key_to_z85(null(), null_mut()),
                -WEIDA_ZMQ_EINVAL
            );
        }
    }
}
