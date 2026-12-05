//! The subject helpers: pure functions over the caller's own values
//! (docs/c/nats.md, "Subjects"; R7).

use std::ffi::{c_char, c_int};

use weida_c_core::{cstr, guard};
use weida_nats_rs::subject;

use crate::error::fail;

/// `subject::SEPARATOR`: the token separator, `.`.
pub const WEIDA_NATS_SUBJECT_SEPARATOR: u8 = 46;
/// `subject::MATCH_ONE`: the single-token wildcard `*`, legal in a
/// subscription subject only.
pub const WEIDA_NATS_SUBJECT_MATCH_ONE: u8 = 42;
/// `subject::MATCH_MANY`: the trailing-tokens wildcard `>`, legal as the last
/// token of a subscription subject only.
pub const WEIDA_NATS_SUBJECT_MATCH_MANY: u8 = 62;

const _: () = {
    assert!(WEIDA_NATS_SUBJECT_SEPARATOR == subject::SEPARATOR);
    assert!(WEIDA_NATS_SUBJECT_MATCH_ONE == subject::MATCH_ONE);
    assert!(WEIDA_NATS_SUBJECT_MATCH_MANY == subject::MATCH_MANY);
};

/// `subject::matches`: 1 when the subscription `pattern` (wildcards allowed)
/// matches the literal `subject` a message arrived on, 0 when it does not.
/// Neither is validated here: see `weida_nats_check_subscribe_subject` and
/// `weida_nats_check_publish_subject`. `-WEIDA_NATS_EINVAL` for a NULL
/// argument.
///
/// # Safety
///
/// `pattern` and `subject` are NULL or NUL-terminated strings.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_subject_matches(
    pattern: *const c_char,
    subject: *const c_char,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let (pattern, subject) = unsafe { (cstr(pattern)?, cstr(subject)?) };
        Ok(c_int::from(subject::matches(
            pattern.as_bytes(),
            subject.as_bytes(),
        )))
    })
}

/// `subject::check_publish_subject`: 0 for a subject this client will
/// publish on, `-WEIDA_NATS_EINVALID_SUBJECT` (the broken rule is
/// `weida_nats_last_error_condition`) for one it will not: empty, an empty
/// token, whitespace, or a token that is `*` or `>`.
///
/// # Safety
///
/// `subject` is NULL or a NUL-terminated string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_check_publish_subject(subject: *const c_char) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let text = unsafe { cstr(subject) }?;
        subject::check_publish_subject(text.as_bytes()).map_err(fail)?;
        Ok(0)
    })
}

/// `subject::check_subscribe_subject`: 0 for a subscription subject this
/// client will send in a `SUB` (wildcards allowed), `-WEIDA_NATS_EINVALID_SUBJECT`
/// for one it will not: as a publish subject, and a `>` that is not the
/// final token.
///
/// # Safety
///
/// `subject` is NULL or a NUL-terminated string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_check_subscribe_subject(subject: *const c_char) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let text = unsafe { cstr(subject) }?;
        subject::check_subscribe_subject(text.as_bytes()).map_err(fail)?;
        Ok(0)
    })
}

/// `subject::check_queue_group`: 0 for a queue-group name this client will
/// send in a `SUB`, `-WEIDA_NATS_EINVALID_SUBJECT` for an empty one or one
/// with whitespace or a control byte.
///
/// # Safety
///
/// `group` is NULL or a NUL-terminated string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_check_queue_group(group: *const c_char) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let text = unsafe { cstr(group) }?;
        subject::check_queue_group(text.as_bytes()).map_err(fail)?;
        Ok(0)
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::WEIDA_NATS_EINVALID_SUBJECT;
    use crate::machinery::WEIDA_NATS_EINVAL;
    use weida_c_core::last_error_condition;

    fn matches(pattern: &std::ffi::CStr, subject: &std::ffi::CStr) -> c_int {
        // SAFETY: NUL-terminated strings.
        unsafe { weida_nats_subject_matches(pattern.as_ptr(), subject.as_ptr()) }
    }

    /// The reference's own examples: `*` is one whole token, `>` is one or
    /// more trailing tokens, and a wildcard is a wildcard only as a whole
    /// token.
    #[test]
    fn the_matcher_is_the_references_with_its_wildcards() {
        assert_eq!(matches(c"orders.*", c"orders.created"), 1);
        assert_eq!(matches(c"orders.*", c"orders.eu.created"), 0);
        assert_eq!(matches(c"orders.>", c"orders.created"), 1);
        assert_eq!(matches(c"orders.>", c"orders.eu.created"), 1);
        assert_eq!(matches(c"orders.>", c"orders"), 0);
        assert_eq!(matches(c"orders.*x", c"orders.*x"), 1);
        assert_eq!(matches(c"orders.*x", c"orders.ax"), 0);
        // SAFETY: NULL is the case under test.
        assert_eq!(
            unsafe { weida_nats_subject_matches(std::ptr::null(), c"a".as_ptr()) },
            -WEIDA_NATS_EINVAL
        );
    }

    #[test]
    fn a_broken_grammar_names_its_rule() {
        // SAFETY: NUL-terminated strings.
        unsafe {
            assert_eq!(
                weida_nats_check_publish_subject(c"orders.created".as_ptr()),
                0
            );
            for bad in [c"", c"a..b", c".a", c"a.", c"orders.*", c"a b"] {
                assert_eq!(
                    weida_nats_check_publish_subject(bad.as_ptr()),
                    -WEIDA_NATS_EINVALID_SUBJECT,
                    "{bad:?}"
                );
                assert!(!last_error_condition().is_null());
            }
            assert_eq!(weida_nats_check_publish_subject(c"orders.*x".as_ptr()), 0);

            assert_eq!(weida_nats_check_subscribe_subject(c"orders.*".as_ptr()), 0);
            assert_eq!(weida_nats_check_subscribe_subject(c"orders.>".as_ptr()), 0);
            assert_eq!(
                weida_nats_check_subscribe_subject(c"orders.>.created".as_ptr()),
                -WEIDA_NATS_EINVALID_SUBJECT
            );
            let rule = std::ffi::CStr::from_ptr(last_error_condition());
            assert!(rule.to_str().expect("UTF-8").contains("final token"));

            assert_eq!(weida_nats_check_queue_group(c"workers".as_ptr()), 0);
            assert_eq!(
                weida_nats_check_queue_group(c"work ers".as_ptr()),
                -WEIDA_NATS_EINVALID_SUBJECT
            );
            assert_eq!(
                weida_nats_check_queue_group(c"".as_ptr()),
                -WEIDA_NATS_EINVALID_SUBJECT
            );
            assert_eq!(
                weida_nats_check_queue_group(std::ptr::null()),
                -WEIDA_NATS_EINVAL
            );
        }
    }
}
