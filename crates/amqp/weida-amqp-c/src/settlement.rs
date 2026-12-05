//! `Outcome`, `Pending` and `Settlement`: what a delivery ended in and what
//! this end still holds of it (docs/c/amqp.md, "Outcomes"; R7).

use std::ffi::{c_char, c_int};
use std::sync::{Arc, Mutex};

use weida_amqp_rs::{Outcome, Pending};
use weida_c_core::value::{Builder, optional_bytes};
use weida_c_core::{
    EINVAL, borrow, fail_abi, guard, guard_or, guard_ptr, guard_void, into_handle, out_ptr,
    release, share, write_out,
};

use crate::condition::{condition_arg, weida_amqp_condition};
use crate::error::fail;
use crate::texts::Texts;
use crate::values::{
    WEIDA_AMQP_OUTCOME_ACCEPTED, WEIDA_AMQP_OUTCOME_MODIFIED, WEIDA_AMQP_OUTCOME_REJECTED,
    WEIDA_AMQP_OUTCOME_RELEASED,
};

/// An outcome (`Outcome`): what a delivery ended in, built for a settling
/// call (`weida_amqp_link_settle`) or read from an event or a settled
/// send. Its kind is a `WEIDA_AMQP_OUTCOME_*` constant, fixed at creation;
/// the fields of `rejected` (an error) and `modified` (two flags and
/// annotations) are set and read with the functions below, which refuse
/// another kind with `-WEIDA_AMQP_EINVAL`.
pub struct weida_amqp_outcome {
    value: Mutex<Outcome>,
    texts: Texts,
}

impl Builder for weida_amqp_outcome {
    type Value = Outcome;
    fn cell(&self) -> &Mutex<Outcome> {
        &self.value
    }
}

impl weida_amqp_outcome {
    pub(crate) fn new(value: Outcome) -> weida_amqp_outcome {
        weida_amqp_outcome {
            value: Mutex::new(value),
            texts: Texts::default(),
        }
    }

    fn read<R>(&self, f: impl FnOnce(&Outcome) -> R) -> R {
        f(&self.value.lock().unwrap_or_else(|e| e.into_inner()))
    }
}

fn wrong_kind() -> c_int {
    fail_abi(
        EINVAL,
        c"the outcome is not of the kind that has this field",
    )
}

fn kind_of(outcome: &Outcome) -> c_int {
    match outcome {
        Outcome::Accepted => WEIDA_AMQP_OUTCOME_ACCEPTED,
        Outcome::Rejected { .. } => WEIDA_AMQP_OUTCOME_REJECTED,
        Outcome::Released => WEIDA_AMQP_OUTCOME_RELEASED,
        Outcome::Modified { .. } => WEIDA_AMQP_OUTCOME_MODIFIED,
    }
}

/// Creates an outcome of `kind`, a `WEIDA_AMQP_OUTCOME_*` constant (any other
/// value is `-WEIDA_AMQP_EINVAL`): `accepted` and `released` have no fields,
/// `rejected` starts with no error and `modified` with both flags unset.
/// Release the result with `weida_amqp_outcome_drop`.
///
/// # Safety
///
/// `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_outcome_new(
    kind: c_int,
    out: *mut *mut weida_amqp_outcome,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        let value = match kind {
            WEIDA_AMQP_OUTCOME_ACCEPTED => Outcome::Accepted,
            WEIDA_AMQP_OUTCOME_REJECTED => Outcome::Rejected { error: None },
            WEIDA_AMQP_OUTCOME_RELEASED => Outcome::Released,
            WEIDA_AMQP_OUTCOME_MODIFIED => Outcome::Modified {
                delivery_failed: None,
                undeliverable_here: None,
                message_annotations: None,
            },
            _ => return Err(weida_c_core::value::invalid_enum()),
        };
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, into_handle(weida_amqp_outcome::new(value))) };
        Ok(0)
    })
}

/// The outcome's kind, a `WEIDA_AMQP_OUTCOME_*` constant; -1 for NULL.
///
/// # Safety
///
/// `h` is NULL or a live outcome.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_outcome_kind(h: *const weida_amqp_outcome) -> c_int {
    // SAFETY: forwarded from this function's contract.
    guard_or(-1, || unsafe { borrow(h) }.map_or(-1, |h| h.read(kind_of)))
}

/// The specification's name for it (`Outcome::name`): `"accepted"`,
/// `"rejected"`, `"released"` or `"modified"`. The string is static; NULL
/// for NULL.
///
/// # Safety
///
/// `h` is NULL or a live outcome.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_outcome_name(h: *const weida_amqp_outcome) -> *const c_char {
    guard_ptr(|| {
        // SAFETY: forwarded from this function's contract.
        let Ok(h) = (unsafe { borrow(h) }) else {
            return std::ptr::null();
        };
        match h.read(Outcome::name) {
            "accepted" => c"accepted".as_ptr(),
            "rejected" => c"rejected".as_ptr(),
            "released" => c"released".as_ptr(),
            _ => c"modified".as_ptr(),
        }
    })
}

/// Whether the outcome increments the message's `delivery-count`
/// (`Outcome::increments_delivery_count`): 1 or 0; 0 for NULL.
///
/// # Safety
///
/// `h` is NULL or a live outcome.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_outcome_increments_delivery_count(
    h: *const weida_amqp_outcome,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || {
        unsafe { borrow(h) }.map_or(0, |h| {
            h.read(|x| c_int::from(x.increments_delivery_count()))
        })
    })
}

/// Whether the message may reach a consumer again
/// (`Outcome::may_be_redelivered`): 1 or 0; 0 for NULL.
///
/// # Safety
///
/// `h` is NULL or a live outcome.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_outcome_may_be_redelivered(
    h: *const weida_amqp_outcome,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || {
        unsafe { borrow(h) }.map_or(0, |h| h.read(|x| c_int::from(x.may_be_redelivered())))
    })
}

/// Sets the error of a `rejected` outcome (`Outcome::Rejected::error`) to
/// the condition `name` with an optional `description`; a NULL `name` clears
/// it. `-WEIDA_AMQP_EINVAL` for another kind.
///
/// # Safety
///
/// `h` is NULL or a live outcome; `name` and `description` are NULL or
/// NUL-terminated strings.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_outcome_set_error(
    h: *const weida_amqp_outcome,
    name: *const c_char,
    description: *const c_char,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let condition = unsafe { condition_arg(name, description) }?;
        // SAFETY: forwarded from this function's contract.
        let h = unsafe { borrow(h) }?;
        match &mut *h.value.lock().unwrap_or_else(|e| e.into_inner()) {
            Outcome::Rejected { error } => *error = condition,
            _ => return Err(wrong_kind()),
        }
        Ok(0)
    })
}

/// The error of a `rejected` outcome as a new condition: 1 and `*out` when
/// it has one, 0 when it has none or the outcome is another kind. Release
/// the result with `weida_amqp_condition_drop`.
///
/// # Safety
///
/// `h` is NULL or a live outcome; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_outcome_error(
    h: *const weida_amqp_outcome,
    out: *mut *mut weida_amqp_condition,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let h = unsafe { borrow(h) }?;
        match h.read(|x| match x {
            Outcome::Rejected { error } => error.clone(),
            _ => None,
        }) {
            Some(condition) => {
                // SAFETY: `out` passed `out_ptr`.
                unsafe { write_out(out, into_handle(weida_amqp_condition::new(condition))) };
                Ok(1)
            }
            None => Ok(0),
        }
    })
}

/// Sets `delivery_failed` of a `modified` outcome: 1 or 0, or none for a
/// negative value (the specification gives it no default).
/// `-WEIDA_AMQP_EINVAL` for another kind.
///
/// # Safety
///
/// `h` is NULL or a live outcome.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_outcome_set_delivery_failed(
    h: *const weida_amqp_outcome,
    v: c_int,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let h = unsafe { borrow(h) }?;
        match &mut *h.value.lock().unwrap_or_else(|e| e.into_inner()) {
            Outcome::Modified {
                delivery_failed, ..
            } => {
                *delivery_failed = (v >= 0).then_some(v != 0);
            }
            _ => return Err(wrong_kind()),
        }
        Ok(0)
    })
}

/// Sets `undeliverable_here` of a `modified` outcome, as
/// `weida_amqp_outcome_set_delivery_failed`.
///
/// # Safety
///
/// `h` is NULL or a live outcome.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_outcome_set_undeliverable_here(
    h: *const weida_amqp_outcome,
    v: c_int,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let h = unsafe { borrow(h) }?;
        match &mut *h.value.lock().unwrap_or_else(|e| e.into_inner()) {
            Outcome::Modified {
                undeliverable_here, ..
            } => {
                *undeliverable_here = (v >= 0).then_some(v != 0);
            }
            _ => return Err(wrong_kind()),
        }
        Ok(0)
    })
}

/// Sets the `message_annotations` of a `modified` outcome to the map
/// `encoded` of the `len` bytes the caller encoded (merged into the
/// message's own annotations, these values replacing existing keys). NULL
/// with `len == 0` clears them. `-WEIDA_AMQP_EDECODE` for bytes that are not
/// one well-formed value, `-WEIDA_AMQP_ECONFIGURATION` for a value that is
/// not a map, `-WEIDA_AMQP_EINVAL` for another kind.
///
/// # Safety
///
/// `h` is NULL or a live outcome; `encoded` is NULL or `len` readable bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_outcome_set_message_annotations(
    h: *const weida_amqp_outcome,
    encoded: *const u8,
    len: usize,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let bytes = unsafe { optional_bytes(encoded, len) }?;
        let value = match bytes {
            Some(bytes) => {
                let value = weida_amqp_rs::OwnedValue::try_from_bytes(bytes)
                    .map_err(|e| fail(weida_amqp_rs::Error::Decode(e)))?;
                if !matches!(value.value(), weida_amqp_codec::Value::Map(_)) {
                    return Err(fail(weida_amqp_rs::Error::Configuration(
                        "message annotations are a map".into(),
                    )));
                }
                Some(value)
            }
            None => None,
        };
        // SAFETY: forwarded from this function's contract.
        let h = unsafe { borrow(h) }?;
        match &mut *h.value.lock().unwrap_or_else(|e| e.into_inner()) {
            Outcome::Modified {
                message_annotations,
                ..
            } => *message_annotations = value,
            _ => return Err(wrong_kind()),
        }
        Ok(0)
    })
}

fn flag(v: Option<bool>) -> c_int {
    v.map_or(-1, c_int::from)
}

/// `delivery_failed` of a `modified` outcome: 1 or 0, -1 when unset, for
/// another kind and for NULL.
///
/// # Safety
///
/// `h` is NULL or a live outcome.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_outcome_delivery_failed(h: *const weida_amqp_outcome) -> c_int {
    // SAFETY: forwarded from this function's contract.
    guard_or(-1, || {
        unsafe { borrow(h) }.map_or(-1, |h| {
            h.read(|x| match x {
                Outcome::Modified {
                    delivery_failed, ..
                } => flag(*delivery_failed),
                _ => -1,
            })
        })
    })
}

/// `undeliverable_here` of a `modified` outcome, as
/// `weida_amqp_outcome_delivery_failed`.
///
/// # Safety
///
/// `h` is NULL or a live outcome.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_outcome_undeliverable_here(
    h: *const weida_amqp_outcome,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    guard_or(-1, || {
        unsafe { borrow(h) }.map_or(-1, |h| {
            h.read(|x| match x {
                Outcome::Modified {
                    undeliverable_here, ..
                } => flag(*undeliverable_here),
                _ => -1,
            })
        })
    })
}

/// The `message_annotations` of a `modified` outcome as the canonical
/// encoding of its map; NULL when unset, for another kind and for NULL.
/// `len_out` (NULL allowed) receives the byte count. Valid until the handle
/// is dropped.
///
/// # Safety
///
/// `h` is NULL or a live outcome; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_outcome_message_annotations(
    h: *const weida_amqp_outcome,
    len_out: *mut usize,
) -> *const u8 {
    guard_ptr(|| {
        // SAFETY: forwarded from this function's contract.
        let Ok(h) = (unsafe { borrow(h) }) else {
            // SAFETY: forwarded from this function's contract.
            return unsafe { Texts::none(len_out) }.cast();
        };
        let picked = h.read(|x| match x {
            Outcome::Modified {
                message_annotations,
                ..
            } => message_annotations.as_ref().map(|v| v.as_bytes().to_vec()),
            _ => None,
        });
        // SAFETY: forwarded from this function's contract.
        unsafe { h.texts.opt(picked.as_deref(), len_out) }.cast()
    })
}

/// Copies an outcome: a new handle that changes independently. Release the
/// result with `weida_amqp_outcome_drop`.
///
/// # Safety
///
/// `h` is NULL or a live outcome; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_outcome_copy(
    h: *const weida_amqp_outcome,
    out: *mut *mut weida_amqp_outcome,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let h = unsafe { borrow(h) }?;
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, into_handle(weida_amqp_outcome::new(h.get()))) };
        Ok(0)
    })
}

/// Releases a outcome. NULL does nothing.
///
/// # Safety
///
/// `h` is NULL or a live outcome, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_outcome_drop(h: *mut weida_amqp_outcome) {
    // SAFETY: forwarded from this function's contract.
    guard_void(|| drop(unsafe { release(h) }));
}

/// One unsettled delivery as this end sees it (`Pending`): read only.
pub struct weida_amqp_pending {
    value: Pending,
    ours: Option<Arc<weida_amqp_outcome>>,
    theirs: Option<Arc<weida_amqp_outcome>>,
}

impl weida_amqp_pending {
    fn new(value: Pending) -> weida_amqp_pending {
        weida_amqp_pending {
            ours: value
                .ours
                .clone()
                .map(|o| Arc::new(weida_amqp_outcome::new(o))),
            theirs: value
                .theirs
                .clone()
                .map(|o| Arc::new(weida_amqp_outcome::new(o))),
            value,
        }
    }
}

/// `Pending::delivery_id`: the session-scoped id a disposition names; 0 for NULL.
///
/// # Safety
///
/// `h` is NULL or a live pending delivery.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_pending_delivery_id(h: *const weida_amqp_pending) -> u32 {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || {
        unsafe { borrow(h) }.map_or(0, |h| h.value.delivery_id)
    })
}

/// `Pending::delivery_tag`: the sender's tag, which is what survives a link
/// being re-attached. `len_out` (NULL allowed) receives the byte count.
/// Valid until the handle is dropped.
///
/// # Safety
///
/// `h` is NULL or a live pending delivery; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_pending_delivery_tag(
    h: *const weida_amqp_pending,
    len_out: *mut usize,
) -> *const u8 {
    guard_ptr(|| {
        // SAFETY: forwarded from this function's contract.
        let Ok(h) = (unsafe { borrow(h) }) else {
            // SAFETY: forwarded from this function's contract.
            return unsafe { Texts::none(len_out) }.cast();
        };
        if !len_out.is_null() {
            // SAFETY: by this function's contract a non-NULL `len_out` is
            // writable.
            unsafe { len_out.write(h.value.delivery_tag.len()) };
        }
        h.value.delivery_tag.as_ptr()
    })
}

/// `Pending::ours`: the outcome this end has published, as a handle shared
/// with this one: 1 and `*out` when there is one, 0 when not. Release the
/// result with `weida_amqp_outcome_drop`.
///
/// # Safety
///
/// `h` is NULL or a live pending delivery; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_pending_ours(
    h: *const weida_amqp_pending,
    out: *mut *mut weida_amqp_outcome,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let h = unsafe { borrow(h) }?;
        match &h.ours {
            Some(outcome) => {
                // SAFETY: `out` passed `out_ptr`.
                unsafe { write_out(out, share(Arc::clone(outcome))) };
                Ok(1)
            }
            None => Ok(0),
        }
    })
}

/// `Pending::theirs`: the outcome the peer has published, as
/// `weida_amqp_pending_ours`.
///
/// # Safety
///
/// `h` is NULL or a live pending delivery; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_pending_theirs(
    h: *const weida_amqp_pending,
    out: *mut *mut weida_amqp_outcome,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let h = unsafe { borrow(h) }?;
        match &h.theirs {
            Some(outcome) => {
                // SAFETY: `out` passed `out_ptr`.
                unsafe { write_out(out, share(Arc::clone(outcome))) };
                Ok(1)
            }
            None => Ok(0),
        }
    })
}

/// `Pending::settled_here`: whether this end has settled (1 or 0); 0 for NULL.
///
/// # Safety
///
/// `h` is NULL or a live pending delivery.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_pending_settled_here(h: *const weida_amqp_pending) -> c_int {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || {
        unsafe { borrow(h) }.map_or(0, |h| c_int::from(h.value.settled_here))
    })
}

/// `Pending::settled_there`: whether the peer has settled, which makes its outcome final (1 or 0); 0 for NULL.
///
/// # Safety
///
/// `h` is NULL or a live pending delivery.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_pending_settled_there(h: *const weida_amqp_pending) -> c_int {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || {
        unsafe { borrow(h) }.map_or(0, |h| c_int::from(h.value.settled_there))
    })
}

/// Releases a pending delivery. NULL does nothing.
///
/// # Safety
///
/// `h` is NULL or a live pending delivery, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_pending_drop(h: *mut weida_amqp_pending) {
    // SAFETY: forwarded from this function's contract.
    guard_void(|| drop(unsafe { release(h) }));
}

/// The deliveries this end holds state for, in delivery-id order
/// (`Link::unsettled`): read only.
pub struct weida_amqp_unsettled {
    items: Vec<Arc<weida_amqp_pending>>,
}

impl weida_amqp_unsettled {
    pub(crate) fn new(pending: Vec<Pending>) -> weida_amqp_unsettled {
        weida_amqp_unsettled {
            items: pending
                .into_iter()
                .map(|p| Arc::new(weida_amqp_pending::new(p)))
                .collect(),
        }
    }
}

/// How many deliveries there are; 0 for NULL.
///
/// # Safety
///
/// `h` is NULL or a live list.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_unsettled_len(h: *const weida_amqp_unsettled) -> usize {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || unsafe { borrow(h) }.map_or(0, |h| h.items.len()))
}

/// The `index`th delivery as a handle shared with the list: 0, or
/// `-WEIDA_AMQP_EINVAL` past the end. Release the result with
/// `weida_amqp_pending_drop`.
///
/// # Safety
///
/// `h` is NULL or a live list; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_unsettled_at(
    h: *const weida_amqp_unsettled,
    index: usize,
    out: *mut *mut weida_amqp_pending,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let h = unsafe { borrow(h) }?;
        let Some(item) = h.items.get(index) else {
            return Err(weida_c_core::value::out_of_range());
        };
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, share(Arc::clone(item))) };
        Ok(0)
    })
}

/// Releases a list of unsettled deliveries. NULL does nothing.
///
/// # Safety
///
/// `h` is NULL or a live list of unsettled deliveries, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_unsettled_drop(h: *mut weida_amqp_unsettled) {
    // SAFETY: forwarded from this function's contract.
    guard_void(|| drop(unsafe { release(h) }));
}

#[cfg(test)]
mod tests {
    use super::*;
    use weida_amqp_codec::Value;

    fn outcome(kind: c_int) -> *mut weida_amqp_outcome {
        let mut h = std::ptr::null_mut();
        // SAFETY: a writable out-parameter.
        assert_eq!(unsafe { weida_amqp_outcome_new(kind, &mut h) }, 0);
        h
    }

    #[test]
    fn an_outcome_has_the_fields_of_its_kind_only() {
        // SAFETY: live handles and NUL-terminated strings.
        unsafe {
            let rejected = outcome(WEIDA_AMQP_OUTCOME_REJECTED);
            assert_eq!(
                weida_amqp_outcome_kind(rejected),
                WEIDA_AMQP_OUTCOME_REJECTED
            );
            assert_eq!(
                weida_amqp_outcome_set_error(
                    rejected,
                    c"amqp:not-allowed".as_ptr(),
                    c"no".as_ptr()
                ),
                0
            );
            let mut error = std::ptr::null_mut();
            assert_eq!(weida_amqp_outcome_error(rejected, &mut error), 1);
            assert_eq!(
                std::ffi::CStr::from_ptr(crate::condition::weida_amqp_condition_name(
                    error,
                    std::ptr::null_mut()
                ))
                .to_str()
                .expect("UTF-8"),
                "amqp:not-allowed"
            );
            crate::condition::weida_amqp_condition_drop(error);
            assert_eq!(weida_amqp_outcome_increments_delivery_count(rejected), 1);
            assert_eq!(weida_amqp_outcome_may_be_redelivered(rejected), 0);
            assert_eq!(
                weida_amqp_outcome_set_delivery_failed(rejected, 1),
                -crate::machinery::WEIDA_AMQP_EINVAL,
                "rejected has no flags"
            );
            assert_eq!(
                weida_amqp_outcome_set_error(rejected, std::ptr::null(), std::ptr::null()),
                0
            );
            assert_eq!(weida_amqp_outcome_error(rejected, &mut error), 0);

            let modified = outcome(WEIDA_AMQP_OUTCOME_MODIFIED);
            assert_eq!(weida_amqp_outcome_delivery_failed(modified), -1);
            assert_eq!(weida_amqp_outcome_set_delivery_failed(modified, 1), 0);
            assert_eq!(weida_amqp_outcome_set_undeliverable_here(modified, 0), 0);
            assert_eq!(weida_amqp_outcome_delivery_failed(modified), 1);
            assert_eq!(weida_amqp_outcome_undeliverable_here(modified), 0);
            assert_eq!(weida_amqp_outcome_increments_delivery_count(modified), 1);
            assert_eq!(weida_amqp_outcome_set_delivery_failed(modified, -1), 0);
            assert_eq!(weida_amqp_outcome_delivery_failed(modified), -1);
            assert_eq!(
                weida_amqp_outcome_set_error(modified, c"x".as_ptr(), std::ptr::null()),
                -crate::machinery::WEIDA_AMQP_EINVAL
            );
            assert_eq!(
                std::ffi::CStr::from_ptr(weida_amqp_outcome_name(modified))
                    .to_str()
                    .expect("UTF-8"),
                "modified"
            );

            // Annotations are an encoded map and nothing else.
            let map = weida_amqp_codec::encode::to_vec(&Value::Map(vec![(
                Value::Symbol("x-opt"),
                Value::Uint(1),
            )]))
            .expect("encodes");
            assert_eq!(
                weida_amqp_outcome_set_message_annotations(modified, map.as_ptr(), map.len()),
                0
            );
            let mut len = 0;
            let kept = weida_amqp_outcome_message_annotations(modified, &mut len);
            assert_eq!(std::slice::from_raw_parts(kept, len), map.as_slice());
            let not_a_map = weida_amqp_codec::encode::to_vec(&Value::Uint(1)).expect("encodes");
            assert_eq!(
                weida_amqp_outcome_set_message_annotations(
                    modified,
                    not_a_map.as_ptr(),
                    not_a_map.len()
                ),
                -crate::error::WEIDA_AMQP_ECONFIGURATION
            );
            assert_eq!(
                weida_amqp_outcome_set_message_annotations(modified, [0xff].as_ptr(), 1),
                -crate::error::WEIDA_AMQP_EDECODE
            );

            for kind in [WEIDA_AMQP_OUTCOME_ACCEPTED, WEIDA_AMQP_OUTCOME_RELEASED] {
                let plain = outcome(kind);
                assert_eq!(weida_amqp_outcome_kind(plain), kind);
                weida_amqp_outcome_drop(plain);
            }
            let mut bad = std::ptr::null_mut();
            assert_eq!(
                weida_amqp_outcome_new(0x23, &mut bad),
                -crate::machinery::WEIDA_AMQP_EINVAL
            );
            weida_amqp_outcome_drop(rejected);
            weida_amqp_outcome_drop(modified);
        }
    }

    #[test]
    fn an_unsettled_list_hands_out_its_deliveries_by_index() {
        let items = vec![
            Pending {
                delivery_id: 4,
                delivery_tag: vec![1, 2],
                ours: Some(Outcome::Accepted),
                theirs: None,
                settled_here: true,
                settled_there: false,
            },
            Pending {
                delivery_id: 5,
                delivery_tag: vec![],
                ours: None,
                theirs: Some(Outcome::Released),
                settled_here: false,
                settled_there: true,
            },
        ];
        let h = into_handle(weida_amqp_unsettled::new(items));
        // SAFETY: a live list and writable out-parameters.
        unsafe {
            assert_eq!(weida_amqp_unsettled_len(h), 2);
            let mut p = std::ptr::null_mut();
            assert_eq!(weida_amqp_unsettled_at(h, 0, &mut p), 0);
            assert_eq!(weida_amqp_pending_delivery_id(p), 4);
            let mut len = 0;
            let tag = weida_amqp_pending_delivery_tag(p, &mut len);
            assert_eq!(std::slice::from_raw_parts(tag, len), [1, 2]);
            let mut o = std::ptr::null_mut();
            assert_eq!(weida_amqp_pending_ours(p, &mut o), 1);
            assert_eq!(weida_amqp_outcome_kind(o), WEIDA_AMQP_OUTCOME_ACCEPTED);
            weida_amqp_outcome_drop(o);
            assert_eq!(weida_amqp_pending_theirs(p, &mut o), 0);
            assert_eq!(weida_amqp_pending_settled_here(p), 1);
            assert_eq!(weida_amqp_pending_settled_there(p), 0);
            weida_amqp_pending_drop(p);
            assert_eq!(
                weida_amqp_unsettled_at(h, 2, &mut p),
                -crate::machinery::WEIDA_AMQP_EINVAL
            );
            weida_amqp_unsettled_drop(h);
        }
    }
}
