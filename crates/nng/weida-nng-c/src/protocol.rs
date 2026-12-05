//! The two tables of the Rust crate as plain functions: one row per SP
//! protocol (`PROTOCOLS`, `protocol`) and one per NNG option (`OPTIONS`,
//! `lookup`, `require_honoured`) (docs/c/nng.md, "Protocols and options").

use std::ffi::{c_char, c_int};
use std::sync::LazyLock;

use weida_c_core::{CText, cstr, guard, guard_or, guard_ptr, out_ptr, text_out, write_out};
use weida_nng_rs::optiontable::{lookup, require_honoured};
use weida_nng_rs::pair::POLYAMOROUS_ABSENT;
use weida_nng_rs::protocol::protocol;
use weida_nng_rs::{OPTIONS, PROTOCOLS, Refusal};
use weida_sp::EndpointType;

use crate::error::fail;
use crate::values::{disposition_to, full_action_to, protocol_from, protocol_to, scope_to};

fn row(protocol_constant: c_int) -> Option<&'static weida_nng_rs::Protocol> {
    protocol_from(protocol_constant).ok().map(protocol)
}

/// How many SP protocols the library speaks (`PROTOCOLS`): 11.
///
/// # Safety
///
/// Always safe to call.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_protocol_count() -> usize {
    PROTOCOLS.len()
}

/// The `i`th row of the table as a `WEIDA_NNG_PROTOCOL_*` constant, in the
/// order of `PROTOCOLS`; -1 past the end.
///
/// # Safety
///
/// Always safe to call.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_protocol_at(i: usize) -> c_int {
    guard_or(-1, || {
        PROTOCOLS.get(i).map_or(-1, |row| protocol_to(row.endpoint))
    })
}

fn names() -> &'static [(EndpointType, CText)] {
    static NAMES: LazyLock<Vec<(EndpointType, CText)>> = LazyLock::new(|| {
        PROTOCOLS
            .iter()
            .map(|row| (row.endpoint, CText::new(row.name)))
            .collect()
    });
    &NAMES
}

/// NNG's own name of the protocol, as `nng_pair1_open()` spells it: `"pair1"`,
/// `"req0"` (`Protocol::name`). Static; NULL for a value that is not a
/// `WEIDA_NNG_PROTOCOL_*` constant.
///
/// # Safety
///
/// `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_protocol_name(
    protocol: c_int,
    len_out: *mut usize,
) -> *const c_char {
    guard_ptr(|| {
        let Ok(endpoint) = protocol_from(protocol) else {
            return std::ptr::null();
        };
        let text = names()
            .iter()
            .find(|(e, _)| *e == endpoint)
            .map(|(_, text)| text);
        // SAFETY: forwarded from this function's contract; the table is
        // static.
        unsafe { text_out(text, len_out) }
    })
}

/// The 16-bit type field the protocol puts in its header
/// (`Protocol::wire_id`); -1 for a value that is not a `WEIDA_NNG_PROTOCOL_*`
/// constant.
///
/// # Safety
///
/// Always safe to call.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_protocol_wire_id(protocol: c_int) -> c_int {
    guard_or(-1, || {
        row(protocol).map_or(-1, |r| c_int::from(r.wire_id()))
    })
}

/// The protocol a peer must speak for a pipe to be admitted (`Protocol::peer`),
/// as a `WEIDA_NNG_PROTOCOL_*` constant; -1 for a value that is not one.
///
/// # Safety
///
/// Always safe to call.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_protocol_peer(protocol: c_int) -> c_int {
    guard_or(-1, || row(protocol).map_or(-1, |r| protocol_to(r.peer())))
}

/// 1 when a cooked socket of the protocol has a send operation
/// (`Protocol::can_send`), 0 when it has not; -1 for a value that is not a
/// `WEIDA_NNG_PROTOCOL_*` constant.
///
/// # Safety
///
/// Always safe to call.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_protocol_can_send(protocol: c_int) -> c_int {
    guard_or(-1, || row(protocol).map_or(-1, |r| c_int::from(r.can_send)))
}

/// 1 when a cooked socket of the protocol has a receive operation
/// (`Protocol::can_recv`), 0 when it has not; -1 for a value that is not a
/// `WEIDA_NNG_PROTOCOL_*` constant.
///
/// # Safety
///
/// Always safe to call.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_protocol_can_recv(protocol: c_int) -> c_int {
    guard_or(-1, || row(protocol).map_or(-1, |r| c_int::from(r.can_recv)))
}

/// 1 when the protocol holds the per-transaction state a context is made of
/// (`Protocol::contexts`: REQ, REP, SURVEYOR, RESPONDENT), 0 when it does not;
/// -1 for a value that is not a `WEIDA_NNG_PROTOCOL_*` constant.
///
/// # Safety
///
/// Always safe to call.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_protocol_has_contexts(protocol: c_int) -> c_int {
    guard_or(-1, || row(protocol).map_or(-1, |r| c_int::from(r.contexts)))
}

/// 1 when a send or receive depth means anything for the protocol
/// (`Protocol::buffers`), 0 when it does not (REQ); -1 for a value that is
/// not a `WEIDA_NNG_PROTOCOL_*` constant.
///
/// # Safety
///
/// Always safe to call.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_protocol_has_buffers(protocol: c_int) -> c_int {
    guard_or(-1, || row(protocol).map_or(-1, |r| c_int::from(r.buffers)))
}

/// What the protocol does at a full outgoing queue
/// (`Protocol::full_when_sending`), a `WEIDA_NNG_FULL_*` constant; -1 for a
/// value that is not a `WEIDA_NNG_PROTOCOL_*` constant.
///
/// # Safety
///
/// Always safe to call.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_protocol_full_when_sending(protocol: c_int) -> c_int {
    guard_or(-1, || {
        row(protocol).map_or(-1, |r| full_action_to(r.full_when_sending()))
    })
}

/// What the protocol does at a full incoming queue
/// (`Protocol::full_when_receiving`), a `WEIDA_NNG_FULL_*` constant; -1 for a
/// value that is not a `WEIDA_NNG_PROTOCOL_*` constant.
///
/// # Safety
///
/// Always safe to call.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_protocol_full_when_receiving(protocol: c_int) -> c_int {
    guard_or(-1, || {
        row(protocol).map_or(-1, |r| full_action_to(r.full_when_receiving()))
    })
}

/// `Protocol::require_contexts`: 0, or `-WEIDA_NNG_ENOTSUP` naming the
/// protocol when it holds no per-transaction state for a context to hold.
/// `-WEIDA_NNG_EINVAL` for a value that is not a `WEIDA_NNG_PROTOCOL_*`
/// constant.
///
/// # Safety
///
/// Always safe to call.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_protocol_require_contexts(protocol: c_int) -> c_int {
    guard(|| {
        let protocol = protocol_from(protocol)?;
        weida_nng_rs::protocol::protocol(protocol)
            .require_contexts()
            .map_err(fail)?;
        Ok(0)
    })
}

/// `Protocol::require_buffers`: 0, or `-WEIDA_NNG_ENOTSUP` naming `option`
/// and the protocol when the protocol permits one outstanding transaction per
/// context, so `option` has nothing to bound.
///
/// # Safety
///
/// `option` is NULL or a NUL-terminated string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_protocol_require_buffers(
    protocol: c_int,
    option: *const c_char,
) -> c_int {
    guard(|| {
        let protocol = protocol_from(protocol)?;
        // SAFETY: forwarded from this function's contract.
        let option = unsafe { cstr(option) }?;
        weida_nng_rs::protocol::protocol(protocol)
            .require_buffers(option)
            .map_err(fail)?;
        Ok(0)
    })
}

/// `Protocol::require_direction`: 0 when `has` is non-zero, otherwise
/// `-WEIDA_NNG_ENOTSUP` naming `option`, the protocol and `direction` (the
/// word the message uses: `"send"` or `"receive"`).
///
/// # Safety
///
/// `option` and `direction` are NULL or NUL-terminated strings.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_protocol_require_direction(
    protocol: c_int,
    option: *const c_char,
    has: c_int,
    direction: *const c_char,
) -> c_int {
    guard(|| {
        let protocol = protocol_from(protocol)?;
        // SAFETY: forwarded from this function's contract.
        let (option, direction) = unsafe { (cstr(option)?, cstr(direction)?) };
        weida_nng_rs::protocol::protocol(protocol)
            .require_direction(option, has != 0, direction)
            .map_err(fail)?;
        Ok(0)
    })
}

/// Why polyamorous PAIR v1 (`nng_pair1_open_poly`) is absent
/// (`POLYAMOROUS_ABSENT`): a sentence, static.
///
/// # Safety
///
/// `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_polyamorous_absent(len_out: *mut usize) -> *const c_char {
    static TEXT: LazyLock<CText> = LazyLock::new(|| CText::new(POLYAMOROUS_ABSENT));
    // SAFETY: forwarded from this function's contract; the text is static.
    guard_ptr(|| unsafe { text_out(Some(&TEXT), len_out) })
}

/// The strings of the option table, with a NUL each.
struct OptionTexts {
    name: CText,
    honoured_by: Option<CText>,
    note: CText,
}

struct Texts {
    options: Vec<OptionTexts>,
    refusals: [CText; 5],
}

fn texts() -> &'static Texts {
    static TEXTS: LazyLock<Texts> = LazyLock::new(|| Texts {
        options: OPTIONS
            .iter()
            .map(|row| OptionTexts {
                name: CText::new(row.name),
                honoured_by: match row.disposition {
                    weida_nng_rs::Disposition::Honoured(by) => Some(CText::new(by)),
                    weida_nng_rs::Disposition::Refused(_) => None,
                },
                note: CText::new(row.note),
            })
            .collect(),
        refusals: [
            Refusal::NoSuchTransport,
            Refusal::NotThisProtocol,
            Refusal::ExperimentalUpstream,
            Refusal::ReplacedByRuntime,
            Refusal::Absent,
        ]
        .map(|refusal| CText::new(refusal.reason())),
    });
    &TEXTS
}

/// How many options the table names (`OPTIONS`): every one of
/// `nng_options(5)` and the transport pages, honoured or refused.
///
/// # Safety
///
/// Always safe to call.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_option_count() -> usize {
    OPTIONS.len()
}

/// The name of the `i`th option as NNG spells it (`OptionRow::name`):
/// `"NNG_OPT_RECVMAXSZ"`. Static; NULL past the end.
///
/// # Safety
///
/// `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_option_name(i: usize, len_out: *mut usize) -> *const c_char {
    // SAFETY: forwarded from this function's contract; the table is static.
    guard_ptr(|| unsafe { text_out(texts().options.get(i).map(|o| &o.name), len_out) })
}

/// What the `i`th option applies to (`OptionRow::scope`), a
/// `WEIDA_NNG_SCOPE_*` constant; -1 past the end.
///
/// # Safety
///
/// Always safe to call.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_option_scope(i: usize) -> c_int {
    guard_or(-1, || OPTIONS.get(i).map_or(-1, |row| scope_to(row.scope)))
}

/// 1 when the `i`th option is honoured (`OptionRow::is_honoured`), 0 when it
/// is refused; -1 past the end.
///
/// # Safety
///
/// Always safe to call.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_option_is_honoured(i: usize) -> c_int {
    guard_or(-1, || {
        OPTIONS
            .get(i)
            .map_or(-1, |row| c_int::from(disposition_to(row.disposition).0))
    })
}

/// What honours the `i`th option (`Disposition::Honoured`): the Rust field,
/// method or type that carries it, static; NULL for a refused option or past
/// the end.
///
/// # Safety
///
/// `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_option_honoured_by(
    i: usize,
    len_out: *mut usize,
) -> *const c_char {
    guard_ptr(|| {
        let text = texts().options.get(i).and_then(|o| o.honoured_by.as_ref());
        // SAFETY: forwarded from this function's contract; the table is
        // static.
        unsafe { text_out(text, len_out) }
    })
}

/// Why the `i`th option is refused (`Disposition::Refused`), a
/// `WEIDA_NNG_REFUSAL_*` constant; -1 for an honoured option or past the end.
///
/// # Safety
///
/// Always safe to call.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_option_refusal(i: usize) -> c_int {
    guard_or(-1, || {
        OPTIONS
            .get(i)
            .map_or(-1, |row| disposition_to(row.disposition).1)
    })
}

/// The `i`th option's note (`OptionRow::note`): what is honoured, or what is
/// missing, never empty, static; NULL past the end.
///
/// # Safety
///
/// `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_option_note(i: usize, len_out: *mut usize) -> *const c_char {
    // SAFETY: forwarded from this function's contract; the table is static.
    guard_ptr(|| unsafe { text_out(texts().options.get(i).map(|o| &o.note), len_out) })
}

/// The sentence a refusal prints (`Refusal::reason`), static; NULL for a value
/// that is not a `WEIDA_NNG_REFUSAL_*` constant.
///
/// # Safety
///
/// `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_refusal_reason(
    refusal: c_int,
    len_out: *mut usize,
) -> *const c_char {
    guard_ptr(|| {
        let text = usize::try_from(refusal)
            .ok()
            .and_then(|i| texts().refusals.get(i));
        // SAFETY: forwarded from this function's contract; the table is
        // static.
        unsafe { text_out(text, len_out) }
    })
}

/// `OptionRow::refusal`: 0 for an honoured option, otherwise
/// `-WEIDA_NNG_ENOTSUP` with the reason and the note in the message.
/// `-WEIDA_NNG_EINVAL` past the end.
///
/// # Safety
///
/// Always safe to call.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_option_check(i: usize) -> c_int {
    guard(|| {
        let row = OPTIONS.get(i).ok_or_else(|| {
            weida_c_core::fail_abi(weida_c_core::EINVAL, c"the index is past the last option")
        })?;
        match row.refusal() {
            Some(error) => Err(fail(error)),
            None => Ok(0),
        }
    })
}

/// `lookup`: 1 and the index of the option named `name` in `*out_index`, 0
/// for a name NNG does not have.
///
/// # Safety
///
/// `name` is NULL or a NUL-terminated string; `out_index` is NULL or
/// writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_option_lookup(
    name: *const c_char,
    out_index: *mut usize,
) -> c_int {
    guard(|| {
        let out = out_ptr(out_index)?;
        // SAFETY: forwarded from this function's contract.
        let name = unsafe { cstr(name) }?;
        match lookup(name) {
            Some(found) => {
                let index = OPTIONS
                    .iter()
                    .position(|row| row.name == found.name)
                    .expect("a looked-up row is in the table");
                // SAFETY: `out` passed `out_ptr`.
                unsafe { write_out(out, index) };
                Ok(1)
            }
            None => Ok(0),
        }
    })
}

/// `require_honoured`: 0 for an option the library honours, otherwise
/// `-WEIDA_NNG_ENOTSUP` with the reason for an option NNG has and the library
/// refuses, or `-WEIDA_NNG_EINVALID_VALUE` for a name that is not an NNG
/// option.
///
/// # Safety
///
/// `name` is NULL or a NUL-terminated string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_option_require_honoured(name: *const c_char) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let name = unsafe { cstr(name) }?;
        require_honoured(name).map_err(fail)?;
        Ok(0)
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::{WEIDA_NNG_EINVALID_VALUE, WEIDA_NNG_ENOTSUP};
    use crate::machinery::WEIDA_NNG_EINVAL;
    use crate::values::{
        WEIDA_NNG_FULL_BLOCK, WEIDA_NNG_FULL_DROP, WEIDA_NNG_PROTOCOL_PUB, WEIDA_NNG_PROTOCOL_REP,
        WEIDA_NNG_PROTOCOL_REQ, WEIDA_NNG_PROTOCOL_SUB, WEIDA_NNG_REFUSAL_ABSENT,
        WEIDA_NNG_SCOPE_SOCKET, refusal_to,
    };

    fn string(ptr: *const c_char, len: usize) -> Option<String> {
        if ptr.is_null() {
            return None;
        }
        // SAFETY: a getter's non-NULL result is a string of `len` bytes.
        let bytes = unsafe { std::slice::from_raw_parts(ptr.cast::<u8>(), len) };
        Some(String::from_utf8(bytes.to_vec()).expect("UTF-8"))
    }

    fn name(i: usize) -> Option<String> {
        let mut len = 0;
        // SAFETY: a writable length.
        let ptr = unsafe { weida_nng_option_name(i, &mut len) };
        string(ptr, len)
    }

    /// Every row of the Rust table reads back through the functions, so a
    /// protocol or an option the library adds is carried or fails here.
    #[test]
    fn the_protocol_table_reads_back_row_by_row() {
        // SAFETY: always safe to call.
        unsafe {
            assert_eq!(weida_nng_protocol_count(), PROTOCOLS.len());
            for (i, row) in PROTOCOLS.iter().enumerate() {
                let p = weida_nng_protocol_at(i);
                assert_eq!(p, protocol_to(row.endpoint));
                let mut len = 0;
                assert_eq!(
                    string(weida_nng_protocol_name(p, &mut len), len).as_deref(),
                    Some(row.name)
                );
                assert_eq!(weida_nng_protocol_wire_id(p), c_int::from(row.wire_id()));
                assert_eq!(weida_nng_protocol_peer(p), protocol_to(row.peer()));
                assert_eq!(weida_nng_protocol_can_send(p), c_int::from(row.can_send));
                assert_eq!(weida_nng_protocol_can_recv(p), c_int::from(row.can_recv));
                assert_eq!(
                    weida_nng_protocol_has_contexts(p),
                    c_int::from(row.contexts)
                );
                assert_eq!(weida_nng_protocol_has_buffers(p), c_int::from(row.buffers));
                assert_eq!(
                    weida_nng_protocol_full_when_sending(p),
                    full_action_to(row.full_when_sending())
                );
                assert_eq!(
                    weida_nng_protocol_full_when_receiving(p),
                    full_action_to(row.full_when_receiving())
                );
            }
            assert_eq!(weida_nng_protocol_at(PROTOCOLS.len()), -1);
            assert_eq!(weida_nng_protocol_can_send(1), -1);
            assert!(weida_nng_protocol_name(1, std::ptr::null_mut()).is_null());
        }
    }

    #[test]
    fn the_protocols_say_which_directions_and_which_bounds_they_have() {
        // SAFETY: always safe to call.
        unsafe {
            assert_eq!(weida_nng_protocol_can_recv(WEIDA_NNG_PROTOCOL_PUB), 0);
            assert_eq!(weida_nng_protocol_can_send(WEIDA_NNG_PROTOCOL_SUB), 0);
            assert_eq!(
                weida_nng_protocol_full_when_sending(WEIDA_NNG_PROTOCOL_REP),
                WEIDA_NNG_FULL_DROP
            );
            assert_eq!(
                weida_nng_protocol_full_when_sending(WEIDA_NNG_PROTOCOL_REQ),
                WEIDA_NNG_FULL_BLOCK
            );
            assert_eq!(
                weida_nng_protocol_require_contexts(WEIDA_NNG_PROTOCOL_REQ),
                0
            );
            assert_eq!(
                weida_nng_protocol_require_contexts(WEIDA_NNG_PROTOCOL_PUB),
                -WEIDA_NNG_ENOTSUP
            );
            assert_eq!(
                weida_nng_protocol_require_buffers(
                    WEIDA_NNG_PROTOCOL_REQ,
                    c"NNG_OPT_SENDBUF".as_ptr()
                ),
                -WEIDA_NNG_ENOTSUP
            );
            assert_eq!(
                weida_nng_protocol_require_buffers(
                    WEIDA_NNG_PROTOCOL_REP,
                    c"NNG_OPT_SENDBUF".as_ptr()
                ),
                0
            );
            assert_eq!(
                weida_nng_protocol_require_direction(
                    WEIDA_NNG_PROTOCOL_SUB,
                    c"NNG_OPT_SENDBUF".as_ptr(),
                    0,
                    c"send".as_ptr()
                ),
                -WEIDA_NNG_ENOTSUP
            );
            assert_eq!(
                weida_nng_protocol_require_direction(
                    WEIDA_NNG_PROTOCOL_SUB,
                    c"NNG_OPT_RECVBUF".as_ptr(),
                    1,
                    c"receive".as_ptr()
                ),
                0
            );
            assert_eq!(weida_nng_protocol_require_contexts(7), -WEIDA_NNG_EINVAL);
            assert_eq!(
                weida_nng_protocol_require_buffers(WEIDA_NNG_PROTOCOL_REQ, std::ptr::null()),
                -WEIDA_NNG_EINVAL
            );
        }
    }

    #[test]
    fn the_option_table_reads_back_row_by_row() {
        // SAFETY: always safe to call.
        unsafe {
            assert_eq!(weida_nng_option_count(), OPTIONS.len());
            for (i, row) in OPTIONS.iter().enumerate() {
                assert_eq!(name(i).as_deref(), Some(row.name));
                assert_eq!(weida_nng_option_scope(i), scope_to(row.scope));
                assert_eq!(
                    weida_nng_option_is_honoured(i),
                    c_int::from(row.is_honoured())
                );
                let mut len = 0;
                assert_eq!(
                    string(weida_nng_option_note(i, &mut len), len).as_deref(),
                    Some(row.note)
                );
                match row.disposition {
                    weida_nng_rs::Disposition::Honoured(by) => {
                        assert_eq!(
                            string(weida_nng_option_honoured_by(i, &mut len), len).as_deref(),
                            Some(by)
                        );
                        assert_eq!(weida_nng_option_refusal(i), -1);
                        assert_eq!(weida_nng_option_check(i), 0);
                    }
                    weida_nng_rs::Disposition::Refused(refusal) => {
                        assert!(weida_nng_option_honoured_by(i, &mut len).is_null());
                        assert_eq!(weida_nng_option_refusal(i), refusal_to(refusal));
                        assert_eq!(weida_nng_option_check(i), -WEIDA_NNG_ENOTSUP);
                        assert_eq!(
                            string(weida_nng_refusal_reason(refusal_to(refusal), &mut len), len)
                                .as_deref(),
                            Some(refusal.reason())
                        );
                    }
                }
            }
            assert_eq!(name(OPTIONS.len()), None);
            assert_eq!(weida_nng_option_scope(OPTIONS.len()), -1);
            assert_eq!(weida_nng_option_check(OPTIONS.len()), -WEIDA_NNG_EINVAL);
            assert!(weida_nng_refusal_reason(5, std::ptr::null_mut()).is_null());
            assert_eq!(WEIDA_NNG_REFUSAL_ABSENT, 4);
        }
    }

    #[test]
    fn an_option_is_found_by_its_name_and_refused_by_its_row() {
        let mut index = 0usize;
        // SAFETY: C strings and a writable out-parameter.
        unsafe {
            assert_eq!(
                weida_nng_option_lookup(c"NNG_OPT_RECVMAXSZ".as_ptr(), &mut index),
                1
            );
            assert_eq!(name(index).as_deref(), Some("NNG_OPT_RECVMAXSZ"));
            assert_eq!(weida_nng_option_scope(index), WEIDA_NNG_SCOPE_SOCKET);
            assert_eq!(
                weida_nng_option_require_honoured(c"NNG_OPT_RECVMAXSZ".as_ptr()),
                0
            );
            assert_eq!(
                weida_nng_option_lookup(c"NNG_OPT_NOPE".as_ptr(), &mut index),
                0
            );
            assert_eq!(
                weida_nng_option_require_honoured(c"NNG_OPT_NOPE".as_ptr()),
                -WEIDA_NNG_EINVALID_VALUE
            );
            let refused = OPTIONS
                .iter()
                .find(|row| !row.is_honoured())
                .expect("the table refuses some option");
            let refused = std::ffi::CString::new(refused.name).expect("no NUL");
            assert_eq!(
                weida_nng_option_require_honoured(refused.as_ptr()),
                -WEIDA_NNG_ENOTSUP
            );
            assert_eq!(
                weida_nng_option_lookup(std::ptr::null(), &mut index),
                -WEIDA_NNG_EINVAL
            );
        }
    }

    #[test]
    fn the_absence_of_polyamorous_pair_carries_its_reason() {
        let mut len = 0;
        // SAFETY: a writable length.
        let text = string(unsafe { weida_nng_polyamorous_absent(&mut len) }, len).expect("a text");
        assert!(text.contains("deprecates") && text.contains("pair1_open_poly"));
    }
}
