//! `RoutingKey` at the ABI, and the list a ROUTER's `peers` hands out
//! (docs/c/zmq.md, "Identities"). A routing id is bytes: it enters through
//! `weida_zmq_socket_options_set_routing_id`, which runs `RoutingId::new`.

use std::ffi::c_int;

use weida_c_core::{
    borrow, bytes, guard, guard_or, guard_ptr, guard_void, into_handle, out_ptr, release, write_out,
};
use weida_zmq_rs::{RoutingId, RoutingKey};

use crate::error::fail;

/// What a ROUTER addresses a peer by (`RoutingKey`): the identity the peer
/// announced, or one the socket generated for it. Read only.
pub struct weida_zmq_routing_key {
    key: RoutingKey,
}

fn made(key: RoutingKey, out: *mut *mut weida_zmq_routing_key) -> Result<c_int, c_int> {
    // SAFETY: `out` passed `out_ptr` in the caller.
    unsafe { write_out(out, into_handle(weida_zmq_routing_key { key })) };
    Ok(0)
}

/// `RoutingKey::announced`: the key of the identity `len` bytes at `data`
/// are, which `RoutingId::new` first checks: 1 to 255 bytes with a nonzero
/// first byte (`-WEIDA_ZMQ_EINVALID_VALUE` otherwise).
///
/// # Safety
///
/// `data` is NULL or points to `len` readable bytes; `out` is NULL or
/// writable. Release the result with `weida_zmq_routing_key_drop`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_routing_key_announced(
    data: *const u8,
    len: usize,
    out: *mut *mut weida_zmq_routing_key,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let id = RoutingId::new(unsafe { bytes(data, len) }?).map_err(fail)?;
        made(RoutingKey::announced(&id), out)
    })
}

/// `RoutingKey::generated`: the key a socket gives the `n`th peer that
/// announced nothing.
///
/// # Safety
///
/// `out` is NULL or writable. Release the result with
/// `weida_zmq_routing_key_drop`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_routing_key_generated(
    n: u32,
    out: *mut *mut weida_zmq_routing_key,
) -> c_int {
    guard(|| made(RoutingKey::generated(n), out_ptr(out)?))
}

/// `RoutingKey::from_wire`: the key the first frame of a message that was
/// read from a ROUTER stands for (generated keys are recognised by their
/// shape).
///
/// # Safety
///
/// `data` is NULL or points to `len` readable bytes; `out` is NULL or
/// writable. Release the result with `weida_zmq_routing_key_drop`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_routing_key_from_wire(
    data: *const u8,
    len: usize,
    out: *mut *mut weida_zmq_routing_key,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let wire = unsafe { bytes(data, len) }?;
        made(RoutingKey::from_wire(wire), out)
    })
}

/// `RoutingKey::as_bytes`: the bytes, which are the frame a message to the
/// peer starts with. Their number is in `len_out` (NULL allowed); NULL for
/// NULL. Valid until the key is dropped.
///
/// # Safety
///
/// `k` is NULL or a live key; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_routing_key_data(
    k: *const weida_zmq_routing_key,
    len_out: *mut usize,
) -> *const u8 {
    guard_ptr(|| {
        // SAFETY: forwarded from this function's contract.
        let Ok(k) = (unsafe { borrow(k) }) else {
            return std::ptr::null();
        };
        let data = k.key.as_bytes();
        if !len_out.is_null() {
            // SAFETY: a non-NULL `len_out` is writable by the contract.
            unsafe { len_out.write(data.len()) };
        }
        data.as_ptr()
    })
}

/// `RoutingKey::is_generated`: 1 when the socket made the key up because the
/// peer announced no identity, 0 otherwise and for NULL.
///
/// # Safety
///
/// `k` is NULL or a live key.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_routing_key_is_generated(
    k: *const weida_zmq_routing_key,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || {
        unsafe { borrow(k) }.map_or(0, |k| c_int::from(k.key.is_generated()))
    })
}

/// Releases a key. NULL does nothing.
///
/// # Safety
///
/// `k` is NULL or a live key, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_routing_key_drop(k: *mut weida_zmq_routing_key) {
    // SAFETY: forwarded from this function's contract.
    guard_void(|| drop(unsafe { release(k) }));
}

/// The keys of a ROUTER's peers (`RouterSocket::peers`), read only.
pub struct weida_zmq_routing_keys {
    keys: Vec<RoutingKey>,
}

impl weida_zmq_routing_keys {
    pub(crate) fn new(keys: Vec<RoutingKey>) -> weida_zmq_routing_keys {
        weida_zmq_routing_keys { keys }
    }
}

/// How many keys the list has; 0 for NULL.
///
/// # Safety
///
/// `l` is NULL or a live list.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_routing_keys_len(l: *const weida_zmq_routing_keys) -> usize {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || unsafe { borrow(l) }.map_or(0, |l| l.keys.len()))
}

/// The `index`th key as a handle of its own, which outlives the list
/// (`-WEIDA_ZMQ_EINVAL` past the end).
///
/// # Safety
///
/// `l` is NULL or a live list; `out` is NULL or writable. Release the result
/// with `weida_zmq_routing_key_drop`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_routing_keys_at(
    l: *const weida_zmq_routing_keys,
    index: usize,
    out: *mut *mut weida_zmq_routing_key,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let l = unsafe { borrow(l) }?;
        let key = l
            .keys
            .get(index)
            .cloned()
            .ok_or_else(weida_c_core::value::out_of_range)?;
        made(key, out)
    })
}

/// Releases a list. NULL does nothing.
///
/// # Safety
///
/// `l` is NULL or a live list, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_routing_keys_drop(l: *mut weida_zmq_routing_keys) {
    // SAFETY: forwarded from this function's contract.
    guard_void(|| drop(unsafe { release(l) }));
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::WEIDA_ZMQ_EINVALID_VALUE;
    use crate::machinery::WEIDA_ZMQ_EINVAL;
    use std::ptr::{null, null_mut};

    fn data(k: *const weida_zmq_routing_key) -> Vec<u8> {
        let mut len = 0;
        // SAFETY: a live key and a writable length.
        let ptr = unsafe { weida_zmq_routing_key_data(k, &mut len) };
        // SAFETY: a non-NULL result points to `len` bytes.
        unsafe { std::slice::from_raw_parts(ptr, len) }.to_vec()
    }

    #[test]
    fn an_announced_id_is_its_bytes_and_a_generated_one_is_the_sockets() {
        // SAFETY: live handles and writable out-parameters.
        unsafe {
            let mut announced = null_mut();
            assert_eq!(
                weida_zmq_routing_key_announced(b"worker".as_ptr(), 6, &mut announced),
                0
            );
            assert_eq!(data(announced), b"worker");
            assert_eq!(weida_zmq_routing_key_is_generated(announced), 0);

            let mut generated = null_mut();
            assert_eq!(weida_zmq_routing_key_generated(7, &mut generated), 0);
            assert_eq!(weida_zmq_routing_key_is_generated(generated), 1);
            assert_eq!(data(generated), RoutingKey::generated(7).as_bytes());

            let mut wire = null_mut();
            let bytes = data(generated);
            assert_eq!(
                weida_zmq_routing_key_from_wire(bytes.as_ptr(), bytes.len(), &mut wire),
                0
            );
            assert_eq!(
                weida_zmq_routing_key_is_generated(wire),
                1,
                "a generated key is recognised by its shape"
            );
            for k in [announced, generated, wire] {
                weida_zmq_routing_key_drop(k);
            }
        }
    }

    #[test]
    fn an_announced_id_the_library_refuses_is_its_error() {
        // SAFETY: readable bytes, writable out-parameters, NULL on purpose.
        unsafe {
            let mut k = null_mut();
            assert_eq!(
                weida_zmq_routing_key_announced(b"\0x".as_ptr(), 2, &mut k),
                -WEIDA_ZMQ_EINVALID_VALUE
            );
            assert_eq!(
                weida_zmq_routing_key_announced(null(), 0, &mut k),
                -WEIDA_ZMQ_EINVALID_VALUE,
                "an empty id is the library's refusal, not a NULL"
            );
            assert_eq!(
                weida_zmq_routing_key_announced(null(), 3, &mut k),
                -WEIDA_ZMQ_EINVAL
            );
            assert!(k.is_null());
            assert!(weida_zmq_routing_key_data(null(), null_mut()).is_null());
            assert_eq!(weida_zmq_routing_key_is_generated(null()), 0);
        }
    }

    #[test]
    fn a_list_hands_out_keys_that_outlive_it() {
        let list = into_handle(weida_zmq_routing_keys::new(vec![
            RoutingKey::generated(1),
            RoutingKey::from_wire(b"named"),
        ]));
        // SAFETY: live handles and writable out-parameters.
        unsafe {
            assert_eq!(weida_zmq_routing_keys_len(list), 2);
            let mut second = null_mut();
            assert_eq!(weida_zmq_routing_keys_at(list, 1, &mut second), 0);
            weida_zmq_routing_keys_drop(list);
            assert_eq!(data(second), b"named");
            let list = into_handle(weida_zmq_routing_keys::new(Vec::new()));
            assert_eq!(
                weida_zmq_routing_keys_at(list, 0, &mut second),
                -WEIDA_ZMQ_EINVAL
            );
            weida_zmq_routing_keys_drop(list);
            weida_zmq_routing_key_drop(second);
        }
    }
}
