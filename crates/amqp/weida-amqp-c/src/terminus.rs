//! `Source` and `Target`, the stateful ends of a link, as builders
//! (docs/c/amqp.md, "Termini"; R7).
//!
//! The same handle reads a terminus back: `weida_amqp_link_remote_source`
//! and `weida_amqp_link_remote_target` hand out what the peer says it
//! created (the answering `attach` is data, not an acknowledgement), and a
//! caller compares it with what it asked for. The `OwnedValue` fields
//! (dynamic node properties, filter, default outcome) cross as encoded
//! bytes: the library validates and carries them, and interprets none of
//! them (the filter families are the broker's, docs/libraries/amqp.md §7.3).

use std::ffi::{c_char, c_int};
use std::sync::Mutex;

use weida_amqp_codec::{Limits, decode};
use weida_amqp_rs::{OwnedValue, Source, Target};
use weida_c_core::value::{Builder, create, optional_bytes, optional_str, try_update, update};
use weida_c_core::{
    borrow, bytes, cstr, guard, guard_or, guard_ptr, guard_void, into_handle, out_ptr, release,
    write_out,
};

use crate::error::fail;
use crate::message::weida_amqp_bytes;
use crate::texts::Texts;
use crate::values as conv;

/// `Source::DESCRIPTOR`: the descriptor of a `source` on the wire.
pub const WEIDA_AMQP_SOURCE_DESCRIPTOR: u64 = 0x28;
/// `Target::DESCRIPTOR`: the descriptor of a `target` on the wire.
pub const WEIDA_AMQP_TARGET_DESCRIPTOR: u64 = 0x29;

/// `source` (`Source`) under construction, or read back from a link: one
/// setter and one getter per field. A link's options copy it
/// (`weida_amqp_link_options_receiver`, `_set_source`); the strings a getter
/// returns are valid until the handle is dropped.
pub struct weida_amqp_source {
    value: Mutex<Source>,
    texts: Texts,
}

impl Builder for weida_amqp_source {
    type Value = Source;
    fn cell(&self) -> &Mutex<Source> {
        &self.value
    }
}

impl weida_amqp_source {
    pub(crate) fn new(value: Source) -> weida_amqp_source {
        weida_amqp_source {
            value: Mutex::new(value),
            texts: Texts::default(),
        }
    }

    fn read<R>(&self, f: impl FnOnce(&Source) -> R) -> R {
        f(&self.value.lock().unwrap_or_else(|e| e.into_inner()))
    }

    /// # Safety
    ///
    /// `len_out` is NULL or writable.
    unsafe fn text(
        &self,
        len_out: *mut usize,
        pick: impl FnOnce(&Source) -> Option<Vec<u8>>,
    ) -> *const c_char {
        let picked = self.read(pick);
        // SAFETY: forwarded from this function's contract.
        unsafe { self.texts.opt(picked.as_deref(), len_out) }
    }
}

/// Sets `Source::address: the node's address, in whatever syntax the peer demands (none with `dynamic`; none in an answer means the peer refused a terminus)`; NULL clears it.
///
/// # Safety
///
/// `h` is NULL or a live handle; `v` is NULL or a NUL-terminated string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_source_set_address(
    h: *const weida_amqp_source,
    v: *const c_char,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let v = unsafe { optional_str(v) }?;
        // SAFETY: forwarded from this function's contract.
        match unsafe { update(h, |x| x.address = v) } {
            0 => Ok(0),
            code => Err(code),
        }
    })
}

/// `Source::address: the node's address, in whatever syntax the peer demands (none with `dynamic`; none in an answer means the peer refused a terminus)` (R7 string getter); NULL when unset and for NULL. `len_out` (NULL allowed)
/// receives the byte length. Valid until the handle is dropped.
///
/// # Safety
///
/// `h` is NULL or a live handle; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_source_address(
    h: *const weida_amqp_source,
    len_out: *mut usize,
) -> *const c_char {
    guard_ptr(|| {
        // SAFETY: forwarded from this function's contract.
        match unsafe { borrow(h) } {
            // SAFETY: forwarded from this function's contract.
            Ok(h) => unsafe {
                h.text(len_out, |x| {
                    x.address.as_deref().map(|s| s.as_bytes().to_vec())
                })
            },
            // SAFETY: forwarded from this function's contract.
            Err(_) => unsafe { Texts::none(len_out) },
        }
    })
}

/// Sets `Source::durable` to a ``WEIDA_AMQP_DURABILITY_*`` constant; any other value is `-WEIDA_AMQP_EINVAL`.
///
/// # Safety
///
/// `h` is NULL or a live handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_source_set_durable(
    h: *const weida_amqp_source,
    v: c_int,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { try_update(h, |x| conv::durability(v).map(|v| x.durable = v)) }
}

/// `Source::durable`, a ``WEIDA_AMQP_DURABILITY_*`` constant; 0 for NULL.
///
/// # Safety
///
/// `h` is NULL or a live handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_source_durable(h: *const weida_amqp_source) -> c_int {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || {
        unsafe { borrow(h) }.map_or(0, |h| h.read(|x| conv::durability_wire(x.durable)))
    })
}

/// Sets `Source::expiry_policy: when the `timeout` countdown starts` to a ``WEIDA_AMQP_EXPIRY_POLICY_*`` constant; any other value is `-WEIDA_AMQP_EINVAL`.
///
/// # Safety
///
/// `h` is NULL or a live handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_source_set_expiry_policy(
    h: *const weida_amqp_source,
    v: c_int,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { try_update(h, |x| conv::expiry_policy(v).map(|v| x.expiry_policy = v)) }
}

/// `Source::expiry_policy: when the `timeout` countdown starts`, a ``WEIDA_AMQP_EXPIRY_POLICY_*`` constant; 1 for NULL.
///
/// # Safety
///
/// `h` is NULL or a live handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_source_expiry_policy(h: *const weida_amqp_source) -> c_int {
    // SAFETY: forwarded from this function's contract.
    guard_or(1, || {
        unsafe { borrow(h) }.map_or(1, |h| h.read(|x| conv::expiry_policy_wire(x.expiry_policy)))
    })
}

/// Sets `Source::timeout: seconds`.
///
/// # Safety
///
/// `h` is NULL or a live handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_source_set_timeout(
    h: *const weida_amqp_source,
    v: u32,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(h, |x| x.timeout = v) }
}

/// `Source::timeout: seconds`; 0 for NULL.
///
/// # Safety
///
/// `h` is NULL or a live handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_source_timeout(h: *const weida_amqp_source) -> u32 {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || {
        unsafe { borrow(h) }.map_or(0, |h| h.read(|x| x.timeout))
    })
}

/// Sets `Source::dynamic: ask the partner to create the node`: 0 is false, any other value true.
///
/// # Safety
///
/// `h` is NULL or a live handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_source_set_dynamic(
    h: *const weida_amqp_source,
    v: c_int,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(h, |x| x.dynamic = v != 0) }
}

/// `Source::dynamic: ask the partner to create the node`: 1 or 0; 0 for NULL.
///
/// # Safety
///
/// `h` is NULL or a live handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_source_dynamic(h: *const weida_amqp_source) -> c_int {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || {
        unsafe { borrow(h) }.map_or(0, |h| h.read(|x| c_int::from(x.dynamic)))
    })
}

/// Sets `Source::dynamic_node_properties` to the AMQP value `encoded` of the `len` bytes the caller
/// encoded (an `OwnedValue`): one well-formed value, else
/// `-WEIDA_AMQP_EDECODE`. NULL with `len == 0` clears it.
///
/// # Safety
///
/// `h` is NULL or a live handle; `encoded` is NULL or `len` readable bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_source_set_dynamic_node_properties(
    h: *const weida_amqp_source,
    encoded: *const u8,
    len: usize,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let value = match unsafe { optional_bytes(encoded, len) }? {
            Some(bytes) => Some(
                OwnedValue::try_from_bytes(bytes)
                    .map_err(|e| crate::error::fail(weida_amqp_rs::Error::Decode(e)))?,
            ),
            None => None,
        };
        // SAFETY: forwarded from this function's contract.
        match unsafe { update(h, |x| x.dynamic_node_properties = value) } {
            0 => Ok(0),
            code => Err(code),
        }
    })
}

/// `Source::dynamic_node_properties` as the canonical encoding of its value; NULL when unset and for
/// NULL. `len_out` (NULL allowed) receives the byte count. Valid until the
/// handle is dropped.
///
/// # Safety
///
/// `h` is NULL or a live handle; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_source_dynamic_node_properties(
    h: *const weida_amqp_source,
    len_out: *mut usize,
) -> *const u8 {
    guard_ptr(|| {
        // SAFETY: forwarded from this function's contract.
        match unsafe { borrow(h) } {
            // SAFETY: forwarded from this function's contract.
            Ok(h) => unsafe {
                h.text(len_out, |x| {
                    x.dynamic_node_properties
                        .as_ref()
                        .map(|v| v.as_bytes().to_vec())
                })
            }
            .cast(),
            // SAFETY: forwarded from this function's contract.
            Err(_) => unsafe { Texts::none(len_out) }.cast(),
        }
    })
}

/// Sets `Source::distribution_mode` to a `WEIDA_AMQP_DISTRIBUTION_MODE_*`
/// constant, or none for a negative value (R7); any other value is
/// `-WEIDA_AMQP_EINVAL`.
///
/// # Safety
///
/// `h` is NULL or a live source.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_source_set_distribution_mode(
    h: *const weida_amqp_source,
    v: c_int,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe {
        try_update(h, |x| {
            conv::distribution_mode(v).map(|v| x.distribution_mode = v)
        })
    }
}

/// `Source::distribution_mode`, a `WEIDA_AMQP_DISTRIBUTION_MODE_*` constant;
/// -1 for none and for NULL.
///
/// # Safety
///
/// `h` is NULL or a live source.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_source_distribution_mode(h: *const weida_amqp_source) -> c_int {
    // SAFETY: forwarded from this function's contract.
    guard_or(-1, || {
        unsafe { borrow(h) }.map_or(-1, |h| {
            h.read(|x| conv::distribution_mode_wire(x.distribution_mode))
        })
    })
}

/// Sets `Source::filter: a filter-set, a symbol-keyed map of described types; carried, never interpreted` to the AMQP value `encoded` of the `len` bytes the caller
/// encoded (an `OwnedValue`): one well-formed value, else
/// `-WEIDA_AMQP_EDECODE`. NULL with `len == 0` clears it.
///
/// # Safety
///
/// `h` is NULL or a live handle; `encoded` is NULL or `len` readable bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_source_set_filter(
    h: *const weida_amqp_source,
    encoded: *const u8,
    len: usize,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let value = match unsafe { optional_bytes(encoded, len) }? {
            Some(bytes) => Some(
                OwnedValue::try_from_bytes(bytes)
                    .map_err(|e| crate::error::fail(weida_amqp_rs::Error::Decode(e)))?,
            ),
            None => None,
        };
        // SAFETY: forwarded from this function's contract.
        match unsafe { update(h, |x| x.filter = value) } {
            0 => Ok(0),
            code => Err(code),
        }
    })
}

/// `Source::filter: a filter-set, a symbol-keyed map of described types; carried, never interpreted` as the canonical encoding of its value; NULL when unset and for
/// NULL. `len_out` (NULL allowed) receives the byte count. Valid until the
/// handle is dropped.
///
/// # Safety
///
/// `h` is NULL or a live handle; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_source_filter(
    h: *const weida_amqp_source,
    len_out: *mut usize,
) -> *const u8 {
    guard_ptr(|| {
        // SAFETY: forwarded from this function's contract.
        match unsafe { borrow(h) } {
            // SAFETY: forwarded from this function's contract.
            Ok(h) => unsafe {
                h.text(len_out, |x| {
                    x.filter.as_ref().map(|v| v.as_bytes().to_vec())
                })
            }
            .cast(),
            // SAFETY: forwarded from this function's contract.
            Err(_) => unsafe { Texts::none(len_out) }.cast(),
        }
    })
}

/// Sets `Source::default_outcome` to the AMQP value `encoded` of the `len` bytes the caller
/// encoded (an `OwnedValue`): one well-formed value, else
/// `-WEIDA_AMQP_EDECODE`. NULL with `len == 0` clears it.
///
/// # Safety
///
/// `h` is NULL or a live handle; `encoded` is NULL or `len` readable bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_source_set_default_outcome(
    h: *const weida_amqp_source,
    encoded: *const u8,
    len: usize,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let value = match unsafe { optional_bytes(encoded, len) }? {
            Some(bytes) => Some(
                OwnedValue::try_from_bytes(bytes)
                    .map_err(|e| crate::error::fail(weida_amqp_rs::Error::Decode(e)))?,
            ),
            None => None,
        };
        // SAFETY: forwarded from this function's contract.
        match unsafe { update(h, |x| x.default_outcome = value) } {
            0 => Ok(0),
            code => Err(code),
        }
    })
}

/// `Source::default_outcome` as the canonical encoding of its value; NULL when unset and for
/// NULL. `len_out` (NULL allowed) receives the byte count. Valid until the
/// handle is dropped.
///
/// # Safety
///
/// `h` is NULL or a live handle; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_source_default_outcome(
    h: *const weida_amqp_source,
    len_out: *mut usize,
) -> *const u8 {
    guard_ptr(|| {
        // SAFETY: forwarded from this function's contract.
        match unsafe { borrow(h) } {
            // SAFETY: forwarded from this function's contract.
            Ok(h) => unsafe {
                h.text(len_out, |x| {
                    x.default_outcome.as_ref().map(|v| v.as_bytes().to_vec())
                })
            }
            .cast(),
            // SAFETY: forwarded from this function's contract.
            Err(_) => unsafe { Texts::none(len_out) }.cast(),
        }
    })
}

/// Adds one `Source::outcomes` entry (a symbolic outcome descriptor) (a symbol: ASCII).
///
/// # Safety
///
/// `h` is NULL or a live handle; `v` is NULL or a NUL-terminated string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_source_add_outcome(
    h: *const weida_amqp_source,
    v: *const c_char,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let v = unsafe { cstr(v) }?.to_owned();
        // SAFETY: forwarded from this function's contract.
        match unsafe { update(h, |x| x.outcomes.push(v)) } {
            0 => Ok(0),
            code => Err(code),
        }
    })
}

/// Removes every `Source::outcomes` entry (a symbolic outcome descriptor).
///
/// # Safety
///
/// `h` is NULL or a live handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_source_clear_outcomes(h: *const weida_amqp_source) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(h, |x| x.outcomes.clear()) }
}

/// How many `Source::outcomes` entry (a symbolic outcome descriptor)s there are; 0 for NULL.
///
/// # Safety
///
/// `h` is NULL or a live handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_source_outcome_count(h: *const weida_amqp_source) -> usize {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || {
        unsafe { borrow(h) }.map_or(0, |h| h.read(|x| x.outcomes.len()))
    })
}

/// The `index`th `Source::outcomes` entry (a symbolic outcome descriptor) (R7 string getter); NULL past the end. Valid until the
/// handle is dropped.
///
/// # Safety
///
/// `h` is NULL or a live handle; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_source_outcome_at(
    h: *const weida_amqp_source,
    index: usize,
    len_out: *mut usize,
) -> *const c_char {
    guard_ptr(|| {
        // SAFETY: forwarded from this function's contract.
        match unsafe { borrow(h) } {
            // SAFETY: forwarded from this function's contract.
            Ok(h) => unsafe {
                h.text(len_out, |x| {
                    x.outcomes.get(index).map(|s| s.as_bytes().to_vec())
                })
            },
            // SAFETY: forwarded from this function's contract.
            Err(_) => unsafe { Texts::none(len_out) },
        }
    })
}

/// Adds one `Source::capabilities` entry (a symbol: ASCII).
///
/// # Safety
///
/// `h` is NULL or a live handle; `v` is NULL or a NUL-terminated string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_source_add_capability(
    h: *const weida_amqp_source,
    v: *const c_char,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let v = unsafe { cstr(v) }?.to_owned();
        // SAFETY: forwarded from this function's contract.
        match unsafe { update(h, |x| x.capabilities.push(v)) } {
            0 => Ok(0),
            code => Err(code),
        }
    })
}

/// Removes every `Source::capabilities` entry.
///
/// # Safety
///
/// `h` is NULL or a live handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_source_clear_capabilities(
    h: *const weida_amqp_source,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(h, |x| x.capabilities.clear()) }
}

/// How many `Source::capabilities` entrys there are; 0 for NULL.
///
/// # Safety
///
/// `h` is NULL or a live handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_source_capability_count(h: *const weida_amqp_source) -> usize {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || {
        unsafe { borrow(h) }.map_or(0, |h| h.read(|x| x.capabilities.len()))
    })
}

/// The `index`th `Source::capabilities` entry (R7 string getter); NULL past the end. Valid until the
/// handle is dropped.
///
/// # Safety
///
/// `h` is NULL or a live handle; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_source_capability_at(
    h: *const weida_amqp_source,
    index: usize,
    len_out: *mut usize,
) -> *const c_char {
    guard_ptr(|| {
        // SAFETY: forwarded from this function's contract.
        match unsafe { borrow(h) } {
            // SAFETY: forwarded from this function's contract.
            Ok(h) => unsafe {
                h.text(len_out, |x| {
                    x.capabilities.get(index).map(|s| s.as_bytes().to_vec())
                })
            },
            // SAFETY: forwarded from this function's contract.
            Err(_) => unsafe { Texts::none(len_out) },
        }
    })
}

/// Creates a default source (`Source::default`): no address, nothing else.
/// Release the result with `weida_amqp_source_drop`.
///
/// # Safety
///
/// `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_source_new(out: *mut *mut weida_amqp_source) -> c_int {
    create(out, weida_amqp_source::new(Source::default()))
}

/// Creates a source naming one address and nothing else (`Source::at`).
///
/// # Safety
///
/// `address` is NULL or a NUL-terminated string; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_source_at(
    address: *const c_char,
    out: *mut *mut weida_amqp_source,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let address = unsafe { cstr(address) }?;
        // SAFETY: `out` passed `out_ptr`.
        unsafe {
            write_out(
                out,
                into_handle(weida_amqp_source::new(Source::at(address))),
            )
        };
        Ok(0)
    })
}

/// Creates a source asking the partner to create the node and report its
/// address (`Source::dynamic`): how a request-reply inbox is made.
///
/// # Safety
///
/// `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_source_new_dynamic(out: *mut *mut weida_amqp_source) -> c_int {
    create(out, weida_amqp_source::new(Source::dynamic()))
}

/// The described value the source encodes to (`Source::to_value`), as its
/// canonical encoding. Release the result with `weida_amqp_bytes_drop`.
///
/// # Safety
///
/// `h` is NULL or a live source; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_source_encode(
    h: *const weida_amqp_source,
    out: *mut *mut weida_amqp_bytes,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let h = unsafe { borrow(h) }?;
        let source = h.get();
        let value = OwnedValue::new(&source.to_value())
            .map_err(|e| fail(weida_amqp_rs::Error::Encode(e)))?;
        // SAFETY: `out` passed `out_ptr`.
        unsafe {
            write_out(
                out,
                into_handle(weida_amqp_bytes {
                    data: value.as_bytes().into(),
                }),
            )
        };
        Ok(0)
    })
}

/// Reads a source from the `len` bytes of an encoded described value
/// (`Source::from_value`): the wrong descriptor or field types are
/// `-WEIDA_AMQP_EDECODE`.
///
/// # Safety
///
/// `data` is NULL (only with `len == 0`) or `len` readable bytes; `out` is
/// NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_source_decode(
    data: *const u8,
    len: usize,
    out: *mut *mut weida_amqp_source,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let data = unsafe { bytes(data, len) }?;
        let (value, _) =
            decode::value(data, Limits::BODY).map_err(|e| fail(weida_amqp_rs::Error::Decode(e)))?;
        let source =
            Source::from_value(value).map_err(|e| fail(weida_amqp_rs::Error::Decode(e)))?;
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, into_handle(weida_amqp_source::new(source))) };
        Ok(0)
    })
}

/// Releases a source. NULL does nothing.
///
/// # Safety
///
/// `h` is NULL or a live source, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_source_drop(h: *mut weida_amqp_source) {
    // SAFETY: forwarded from this function's contract.
    guard_void(|| drop(unsafe { release(h) }));
}

/// `target` (`Target`) under construction, or read back from a link: one
/// setter and one getter per field, the same as a source's minus the four
/// that only make sense where messages come from.
pub struct weida_amqp_target {
    value: Mutex<Target>,
    texts: Texts,
}

impl Builder for weida_amqp_target {
    type Value = Target;
    fn cell(&self) -> &Mutex<Target> {
        &self.value
    }
}

impl weida_amqp_target {
    pub(crate) fn new(value: Target) -> weida_amqp_target {
        weida_amqp_target {
            value: Mutex::new(value),
            texts: Texts::default(),
        }
    }

    fn read<R>(&self, f: impl FnOnce(&Target) -> R) -> R {
        f(&self.value.lock().unwrap_or_else(|e| e.into_inner()))
    }

    /// # Safety
    ///
    /// `len_out` is NULL or writable.
    unsafe fn text(
        &self,
        len_out: *mut usize,
        pick: impl FnOnce(&Target) -> Option<Vec<u8>>,
    ) -> *const c_char {
        let picked = self.read(pick);
        // SAFETY: forwarded from this function's contract.
        unsafe { self.texts.opt(picked.as_deref(), len_out) }
    }
}

/// Sets `Target::address: the node's address (none is the anonymous terminus, where every transfer carries `properties.to`)`; NULL clears it.
///
/// # Safety
///
/// `h` is NULL or a live handle; `v` is NULL or a NUL-terminated string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_target_set_address(
    h: *const weida_amqp_target,
    v: *const c_char,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let v = unsafe { optional_str(v) }?;
        // SAFETY: forwarded from this function's contract.
        match unsafe { update(h, |x| x.address = v) } {
            0 => Ok(0),
            code => Err(code),
        }
    })
}

/// `Target::address: the node's address (none is the anonymous terminus, where every transfer carries `properties.to`)` (R7 string getter); NULL when unset and for NULL. `len_out` (NULL allowed)
/// receives the byte length. Valid until the handle is dropped.
///
/// # Safety
///
/// `h` is NULL or a live handle; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_target_address(
    h: *const weida_amqp_target,
    len_out: *mut usize,
) -> *const c_char {
    guard_ptr(|| {
        // SAFETY: forwarded from this function's contract.
        match unsafe { borrow(h) } {
            // SAFETY: forwarded from this function's contract.
            Ok(h) => unsafe {
                h.text(len_out, |x| {
                    x.address.as_deref().map(|s| s.as_bytes().to_vec())
                })
            },
            // SAFETY: forwarded from this function's contract.
            Err(_) => unsafe { Texts::none(len_out) },
        }
    })
}

/// Sets `Target::durable` to a ``WEIDA_AMQP_DURABILITY_*`` constant; any other value is `-WEIDA_AMQP_EINVAL`.
///
/// # Safety
///
/// `h` is NULL or a live handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_target_set_durable(
    h: *const weida_amqp_target,
    v: c_int,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { try_update(h, |x| conv::durability(v).map(|v| x.durable = v)) }
}

/// `Target::durable`, a ``WEIDA_AMQP_DURABILITY_*`` constant; 0 for NULL.
///
/// # Safety
///
/// `h` is NULL or a live handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_target_durable(h: *const weida_amqp_target) -> c_int {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || {
        unsafe { borrow(h) }.map_or(0, |h| h.read(|x| conv::durability_wire(x.durable)))
    })
}

/// Sets `Target::expiry_policy: when the `timeout` countdown starts` to a ``WEIDA_AMQP_EXPIRY_POLICY_*`` constant; any other value is `-WEIDA_AMQP_EINVAL`.
///
/// # Safety
///
/// `h` is NULL or a live handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_target_set_expiry_policy(
    h: *const weida_amqp_target,
    v: c_int,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { try_update(h, |x| conv::expiry_policy(v).map(|v| x.expiry_policy = v)) }
}

/// `Target::expiry_policy: when the `timeout` countdown starts`, a ``WEIDA_AMQP_EXPIRY_POLICY_*`` constant; 1 for NULL.
///
/// # Safety
///
/// `h` is NULL or a live handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_target_expiry_policy(h: *const weida_amqp_target) -> c_int {
    // SAFETY: forwarded from this function's contract.
    guard_or(1, || {
        unsafe { borrow(h) }.map_or(1, |h| h.read(|x| conv::expiry_policy_wire(x.expiry_policy)))
    })
}

/// Sets `Target::timeout: seconds`.
///
/// # Safety
///
/// `h` is NULL or a live handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_target_set_timeout(
    h: *const weida_amqp_target,
    v: u32,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(h, |x| x.timeout = v) }
}

/// `Target::timeout: seconds`; 0 for NULL.
///
/// # Safety
///
/// `h` is NULL or a live handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_target_timeout(h: *const weida_amqp_target) -> u32 {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || {
        unsafe { borrow(h) }.map_or(0, |h| h.read(|x| x.timeout))
    })
}

/// Sets `Target::dynamic: ask the partner to create the node`: 0 is false, any other value true.
///
/// # Safety
///
/// `h` is NULL or a live handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_target_set_dynamic(
    h: *const weida_amqp_target,
    v: c_int,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(h, |x| x.dynamic = v != 0) }
}

/// `Target::dynamic: ask the partner to create the node`: 1 or 0; 0 for NULL.
///
/// # Safety
///
/// `h` is NULL or a live handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_target_dynamic(h: *const weida_amqp_target) -> c_int {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || {
        unsafe { borrow(h) }.map_or(0, |h| h.read(|x| c_int::from(x.dynamic)))
    })
}

/// Sets `Target::dynamic_node_properties` to the AMQP value `encoded` of the `len` bytes the caller
/// encoded (an `OwnedValue`): one well-formed value, else
/// `-WEIDA_AMQP_EDECODE`. NULL with `len == 0` clears it.
///
/// # Safety
///
/// `h` is NULL or a live handle; `encoded` is NULL or `len` readable bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_target_set_dynamic_node_properties(
    h: *const weida_amqp_target,
    encoded: *const u8,
    len: usize,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let value = match unsafe { optional_bytes(encoded, len) }? {
            Some(bytes) => Some(
                OwnedValue::try_from_bytes(bytes)
                    .map_err(|e| crate::error::fail(weida_amqp_rs::Error::Decode(e)))?,
            ),
            None => None,
        };
        // SAFETY: forwarded from this function's contract.
        match unsafe { update(h, |x| x.dynamic_node_properties = value) } {
            0 => Ok(0),
            code => Err(code),
        }
    })
}

/// `Target::dynamic_node_properties` as the canonical encoding of its value; NULL when unset and for
/// NULL. `len_out` (NULL allowed) receives the byte count. Valid until the
/// handle is dropped.
///
/// # Safety
///
/// `h` is NULL or a live handle; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_target_dynamic_node_properties(
    h: *const weida_amqp_target,
    len_out: *mut usize,
) -> *const u8 {
    guard_ptr(|| {
        // SAFETY: forwarded from this function's contract.
        match unsafe { borrow(h) } {
            // SAFETY: forwarded from this function's contract.
            Ok(h) => unsafe {
                h.text(len_out, |x| {
                    x.dynamic_node_properties
                        .as_ref()
                        .map(|v| v.as_bytes().to_vec())
                })
            }
            .cast(),
            // SAFETY: forwarded from this function's contract.
            Err(_) => unsafe { Texts::none(len_out) }.cast(),
        }
    })
}

/// Adds one `Target::capabilities` entry (a symbol: ASCII).
///
/// # Safety
///
/// `h` is NULL or a live handle; `v` is NULL or a NUL-terminated string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_target_add_capability(
    h: *const weida_amqp_target,
    v: *const c_char,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let v = unsafe { cstr(v) }?.to_owned();
        // SAFETY: forwarded from this function's contract.
        match unsafe { update(h, |x| x.capabilities.push(v)) } {
            0 => Ok(0),
            code => Err(code),
        }
    })
}

/// Removes every `Target::capabilities` entry.
///
/// # Safety
///
/// `h` is NULL or a live handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_target_clear_capabilities(
    h: *const weida_amqp_target,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(h, |x| x.capabilities.clear()) }
}

/// How many `Target::capabilities` entrys there are; 0 for NULL.
///
/// # Safety
///
/// `h` is NULL or a live handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_target_capability_count(h: *const weida_amqp_target) -> usize {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || {
        unsafe { borrow(h) }.map_or(0, |h| h.read(|x| x.capabilities.len()))
    })
}

/// The `index`th `Target::capabilities` entry (R7 string getter); NULL past the end. Valid until the
/// handle is dropped.
///
/// # Safety
///
/// `h` is NULL or a live handle; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_target_capability_at(
    h: *const weida_amqp_target,
    index: usize,
    len_out: *mut usize,
) -> *const c_char {
    guard_ptr(|| {
        // SAFETY: forwarded from this function's contract.
        match unsafe { borrow(h) } {
            // SAFETY: forwarded from this function's contract.
            Ok(h) => unsafe {
                h.text(len_out, |x| {
                    x.capabilities.get(index).map(|s| s.as_bytes().to_vec())
                })
            },
            // SAFETY: forwarded from this function's contract.
            Err(_) => unsafe { Texts::none(len_out) },
        }
    })
}

/// Creates the anonymous target (`Target::default`, `Target::anonymous`): no address, nothing else.
/// Release the result with `weida_amqp_target_drop`.
///
/// # Safety
///
/// `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_target_new(out: *mut *mut weida_amqp_target) -> c_int {
    create(out, weida_amqp_target::new(Target::default()))
}

/// Creates a target naming one address and nothing else (`Target::at`).
///
/// # Safety
///
/// `address` is NULL or a NUL-terminated string; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_target_at(
    address: *const c_char,
    out: *mut *mut weida_amqp_target,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let address = unsafe { cstr(address) }?;
        // SAFETY: `out` passed `out_ptr`.
        unsafe {
            write_out(
                out,
                into_handle(weida_amqp_target::new(Target::at(address))),
            )
        };
        Ok(0)
    })
}

/// Creates the anonymous target (`Target::anonymous`): a null address, where
/// every transfer must carry `properties.to` instead. The same value as
/// `weida_amqp_target_new`; a distinct thing from no target at all, which is
/// what an answering `attach` with a null target means.
///
/// # Safety
///
/// `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_target_anonymous(out: *mut *mut weida_amqp_target) -> c_int {
    create(out, weida_amqp_target::new(Target::anonymous()))
}

/// The described value the target encodes to (`Target::to_value`), as its
/// canonical encoding. Release the result with `weida_amqp_bytes_drop`.
///
/// # Safety
///
/// `h` is NULL or a live target; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_target_encode(
    h: *const weida_amqp_target,
    out: *mut *mut weida_amqp_bytes,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let h = unsafe { borrow(h) }?;
        let target = h.get();
        let value = OwnedValue::new(&target.to_value())
            .map_err(|e| fail(weida_amqp_rs::Error::Encode(e)))?;
        // SAFETY: `out` passed `out_ptr`.
        unsafe {
            write_out(
                out,
                into_handle(weida_amqp_bytes {
                    data: value.as_bytes().into(),
                }),
            )
        };
        Ok(0)
    })
}

/// Reads a target from the `len` bytes of an encoded described value
/// (`Target::from_value`): the wrong descriptor or field types are
/// `-WEIDA_AMQP_EDECODE`.
///
/// # Safety
///
/// `data` is NULL (only with `len == 0`) or `len` readable bytes; `out` is
/// NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_target_decode(
    data: *const u8,
    len: usize,
    out: *mut *mut weida_amqp_target,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let data = unsafe { bytes(data, len) }?;
        let (value, _) =
            decode::value(data, Limits::BODY).map_err(|e| fail(weida_amqp_rs::Error::Decode(e)))?;
        let target =
            Target::from_value(value).map_err(|e| fail(weida_amqp_rs::Error::Decode(e)))?;
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, into_handle(weida_amqp_target::new(target))) };
        Ok(0)
    })
}

/// Releases a target. NULL does nothing.
///
/// # Safety
///
/// `h` is NULL or a live target, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_target_drop(h: *mut weida_amqp_target) {
    // SAFETY: forwarded from this function's contract.
    guard_void(|| drop(unsafe { release(h) }));
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::WEIDA_AMQP_EDECODE;
    use crate::machinery::WEIDA_AMQP_EINVAL;
    use crate::message::{weida_amqp_bytes_data, weida_amqp_bytes_drop};
    use crate::values::*;
    use std::ffi::CStr;
    use std::ptr::{null, null_mut};
    use weida_amqp_codec::Value;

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
    fn a_source_lands_on_its_fields_and_survives_its_encoding() {
        let filter = weida_amqp_codec::encode::to_vec(&Value::Map(vec![(
            Value::Symbol("f"),
            Value::String("x = 1"),
        )]))
        .expect("encodes");
        let mut s = null_mut();
        // SAFETY: live handles, C strings and readable bytes.
        unsafe {
            assert_eq!(weida_amqp_source_at(c"q".as_ptr(), &mut s), 0);
            assert_eq!(
                weida_amqp_source_set_durable(s, WEIDA_AMQP_DURABILITY_CONFIGURATION),
                0
            );
            assert_eq!(
                weida_amqp_source_set_expiry_policy(s, WEIDA_AMQP_EXPIRY_POLICY_NEVER),
                0
            );
            assert_eq!(weida_amqp_source_set_timeout(s, 30), 0);
            assert_eq!(
                weida_amqp_source_set_distribution_mode(s, WEIDA_AMQP_DISTRIBUTION_MODE_COPY),
                0
            );
            assert_eq!(
                weida_amqp_source_set_filter(s, filter.as_ptr(), filter.len()),
                0
            );
            assert_eq!(
                weida_amqp_source_add_outcome(s, c"amqp:accepted:list".as_ptr()),
                0
            );
            assert_eq!(weida_amqp_source_add_capability(s, c"shared".as_ptr()), 0);

            let mut wire = null_mut();
            assert_eq!(weida_amqp_source_encode(s, &mut wire), 0);
            let mut len = 0;
            let data = weida_amqp_bytes_data(wire, &mut len);
            let mut back = null_mut();
            assert_eq!(weida_amqp_source_decode(data, len, &mut back), 0);
            assert_eq!(
                text(weida_amqp_source_address(back, null_mut())).as_deref(),
                Some("q")
            );
            assert_eq!(
                weida_amqp_source_durable(back),
                WEIDA_AMQP_DURABILITY_CONFIGURATION
            );
            assert_eq!(
                weida_amqp_source_expiry_policy(back),
                WEIDA_AMQP_EXPIRY_POLICY_NEVER
            );
            assert_eq!(weida_amqp_source_timeout(back), 30);
            assert_eq!(
                weida_amqp_source_distribution_mode(back),
                WEIDA_AMQP_DISTRIBUTION_MODE_COPY
            );
            let mut n = 0;
            let kept = weida_amqp_source_filter(back, &mut n);
            assert_eq!(std::slice::from_raw_parts(kept, n), filter.as_slice());
            assert_eq!(weida_amqp_source_outcome_count(back), 1);
            assert_eq!(
                text(weida_amqp_source_capability_at(back, 0, null_mut())).as_deref(),
                Some("shared")
            );
            assert!(weida_amqp_source_default_outcome(back, &mut n).is_null());
            assert_eq!(weida_amqp_source_dynamic(back), 0);

            // What does not decode, and what is not a source, is refused.
            assert_eq!(
                weida_amqp_source_set_filter(s, [0xff].as_ptr(), 1),
                -WEIDA_AMQP_EDECODE
            );
            assert_eq!(weida_amqp_source_set_durable(s, 3), -WEIDA_AMQP_EINVAL);
            assert_eq!(
                weida_amqp_source_set_distribution_mode(s, 2),
                -WEIDA_AMQP_EINVAL
            );
            assert_eq!(weida_amqp_source_set_distribution_mode(s, -1), 0);
            assert_eq!(weida_amqp_source_distribution_mode(s), -1);
            let mut target = null_mut();
            assert_eq!(
                weida_amqp_target_decode(data, len, &mut target),
                -WEIDA_AMQP_EDECODE
            );
            let mut bad = null_mut();
            assert_eq!(
                weida_amqp_source_decode([0xff].as_ptr(), 1, &mut bad),
                -WEIDA_AMQP_EDECODE
            );

            weida_amqp_source_drop(back);
            weida_amqp_bytes_drop(wire);
            weida_amqp_source_drop(s);
        }
    }

    #[test]
    fn a_target_is_anonymous_without_an_address_and_dynamic_on_request() {
        let (mut t, mut d) = (null_mut(), null_mut());
        // SAFETY: live handles and writable out-parameters.
        unsafe {
            assert_eq!(weida_amqp_target_anonymous(&mut t), 0);
            assert!(weida_amqp_target_address(t, null_mut()).is_null());
            assert_eq!(weida_amqp_target_set_dynamic(t, 1), 0);
            assert_eq!(weida_amqp_target_dynamic(t), 1);
            assert_eq!(weida_amqp_target_set_address(t, c"a".as_ptr()), 0);
            assert_eq!(
                text(weida_amqp_target_address(t, null_mut())).as_deref(),
                Some("a")
            );
            assert_eq!(weida_amqp_source_new_dynamic(&mut d), 0);
            assert_eq!(weida_amqp_source_dynamic(d), 1);
            weida_amqp_source_drop(d);
            weida_amqp_target_drop(t);
            weida_amqp_target_drop(null_mut());
            assert_eq!(
                weida_amqp_target_set_address(null(), c"a".as_ptr()),
                -WEIDA_AMQP_EINVAL
            );
        }
    }
}
