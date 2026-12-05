//! Status codes, the thread-local record of the last failure, and the panic
//! guards every export runs in (docs/c/README.md R9, R10).
//!
//! A library describes its failures through [`Abi`]: its error type, the
//! code of each variant, and what a failure adds to the record. Everything
//! else is here once.

use std::any::Any;
use std::cell::RefCell;
use std::ffi::{CStr, CString, c_char, c_int};
use std::fmt::Display;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::ptr;

/// The wait gave up: nothing was ready within the timeout (R4).
pub const EAGAIN: c_int = 100;
/// A signal reached the waiting thread (R4). Never on Windows.
pub const EINTR: c_int = 101;
/// A required pointer was NULL, a string was not UTF-8, or an argument was
/// out of range.
pub const EINVAL: c_int = 102;
/// The handle was dropped, spent or consumed.
pub const ECLOSED: c_int = 103;
/// A panic was caught at the boundary (R10).
pub const EPANIC: c_int = 104;

/// A library's failures at the ABI: which error type it has, the code of
/// each variant, and what a failure records beyond its text.
///
/// Implemented by a marker type of the library (never by its error type,
/// which the library does not own in every case), and passed as a type
/// parameter to the pieces here that fail: [`fail`], [`crate::Tried`],
/// [`crate::Op`], [`poll`](crate::poll()).
pub trait Abi: 'static {
    /// The library's error. Its `Display` is the record's message.
    type Error: Display + Send + 'static;

    /// The positive code of a failure, below 100 (the ABI's own codes are
    /// 100 to 104). One exhaustive match, so a new variant does not compile
    /// without one.
    fn code(e: &Self::Error) -> c_int;

    /// Adds what a failure carries beyond its code and text.
    fn record(e: &Self::Error, record: &mut Record);

    /// The description of one of this library's own codes, `None` for any
    /// other.
    fn describe(code: c_int) -> Option<&'static CStr>;

    /// An OS failure of the machinery itself (a readiness descriptor, a
    /// poll), as this library reports it: the OS code is recorded by
    /// [`Abi::record`].
    fn io(e: std::io::Error) -> Self::Error;

    /// An operation whose task ended without a result because its runtime
    /// shut down.
    fn runtime_ended(why: &str) -> Self::Error;
}

/// The text of a record: a constant for the ABI's own failures, so an
/// `EAGAIN` allocates nothing.
enum Message {
    Static(&'static CStr),
    Owned(CString),
}

/// What the last failing call on this thread said: the text, and the
/// details a library adds in [`Abi::record`].
pub struct Record {
    message: Message,
    loss_cause: c_int,
    fingerprint: Option<CString>,
    max: i64,
    os_code: c_int,
    reason: c_int,
    condition: Option<CString>,
}

impl Record {
    fn new(message: Message) -> Record {
        Record {
            message,
            loss_cause: 0,
            fingerprint: None,
            max: -1,
            os_code: 0,
            reason: 0,
            condition: None,
        }
    }

    /// The cause of a lost connection (0: none).
    pub fn set_loss_cause(&mut self, cause: c_int) {
        self.loss_cause = cause;
    }

    /// The fingerprint text of an untrusted peer.
    pub fn set_fingerprint(&mut self, text: &str) {
        self.fingerprint = Some(c_text(text));
    }

    /// The limit a too-large payload hit (-1: none).
    pub fn set_max(&mut self, max: i64) {
        self.max = max;
    }

    /// The raw OS error (0: none).
    pub fn set_os_code(&mut self, code: c_int) {
        self.os_code = code;
    }

    /// A library's own reason code: an AMQP reply code, an MQTT reason
    /// code, an HTTP status (0: none).
    pub fn set_reason(&mut self, reason: c_int) {
        self.reason = reason;
    }

    /// A library's own condition name: an AMQP condition, a NATS error
    /// string. Interior NULs are replaced by U+FFFD.
    pub fn set_condition(&mut self, text: &str) {
        self.condition = Some(c_text(text));
    }
}

thread_local! {
    static LAST: RefCell<Option<Record>> = const { RefCell::new(None) };
}

fn store(record: Record) {
    LAST.with_borrow_mut(|last| *last = Some(record));
}

/// Text with interior NULs replaced by U+FFFD, so it fits a C string whole.
fn c_text(text: &str) -> CString {
    CString::new(text.replace('\0', "\u{FFFD}")).expect("no NUL is left")
}

/// Records `e` on this thread and returns its negative code.
pub fn fail<L: Abi>(e: L::Error) -> c_int {
    let code = L::code(&e);
    let mut record = Record::new(Message::Owned(c_text(&e.to_string())));
    L::record(&e, &mut record);
    store(record);
    -code
}

/// Records one of the ABI's own failures and returns its negative code.
pub fn fail_abi(code: c_int, message: &'static CStr) -> c_int {
    store(Record::new(Message::Static(message)));
    -code
}

/// `-EINVAL` for a NULL where a pointer is required.
pub fn null_arg() -> c_int {
    fail_abi(EINVAL, c"a required pointer argument was NULL")
}

/// `-ECLOSED` for a handle that was dropped, spent or consumed.
pub fn closed() -> c_int {
    fail_abi(ECLOSED, c"the handle was dropped, spent or consumed")
}

fn panic_text(payload: &(dyn Any + Send)) -> String {
    let what = payload
        .downcast_ref::<&str>()
        .copied()
        .or_else(|| payload.downcast_ref::<String>().map(String::as_str))
        .unwrap_or("a non-text payload");
    format!("panic: {what}")
}

/// Runs an `int` export: `Ok(n)` returns `n`, `Err(code)` returns the
/// negative code its failure recorded, and a panic is recorded and returned
/// as `-EPANIC` (R10).
pub fn guard(f: impl FnOnce() -> Result<c_int, c_int>) -> c_int {
    match catch_unwind(AssertUnwindSafe(f)) {
        Ok(Ok(n)) => n,
        Ok(Err(code)) => code,
        Err(payload) => {
            store(Record::new(Message::Owned(c_text(&panic_text(
                payload.as_ref(),
            )))));
            -EPANIC
        }
    }
}

/// Runs a pointer getter: a panic returns NULL (R10).
pub fn guard_ptr<T>(f: impl FnOnce() -> *const T) -> *const T {
    catch_unwind(AssertUnwindSafe(f)).unwrap_or(ptr::null())
}

/// Runs an infallible scalar accessor: a panic returns `fallback`.
pub fn guard_or<T>(fallback: T, f: impl FnOnce() -> T) -> T {
    catch_unwind(AssertUnwindSafe(f)).unwrap_or(fallback)
}

/// Runs a `_drop`: a panic is swallowed (R10).
pub fn guard_void(f: impl FnOnce()) {
    let _ = catch_unwind(AssertUnwindSafe(f));
}

fn abi_description(code: c_int) -> Option<&'static CStr> {
    match code {
        EAGAIN => Some(c"nothing was ready within the timeout"),
        EINTR => Some(c"interrupted by a signal"),
        EINVAL => Some(c"invalid argument"),
        ECLOSED => Some(c"the handle was dropped, spent or consumed"),
        EPANIC => Some(c"a panic was caught at the boundary"),
        _ => None,
    }
}

/// `strerror`: the description of a status code, positive or negative;
/// `"unknown error"` for one neither the library nor the ABI defines. The
/// string is static.
pub fn strerror<L: Abi>(code: c_int) -> *const c_char {
    guard_ptr(|| {
        let code = code.checked_abs().unwrap_or(0);
        L::describe(code)
            .or_else(|| abi_description(code))
            .unwrap_or(c"unknown error")
            .as_ptr()
    })
}

/// `last_error_message`: the `Display` text of the last failure on this
/// thread, or NULL when no call on this thread has failed. Valid until the
/// next failing call on this thread.
pub fn last_error_message() -> *const c_char {
    guard_ptr(|| {
        LAST.with_borrow(|last| match last {
            Some(Record {
                message: Message::Static(text),
                ..
            }) => text.as_ptr(),
            Some(Record {
                message: Message::Owned(text),
                ..
            }) => text.as_ptr(),
            None => ptr::null(),
        })
    })
}

/// `last_error_loss_cause`: the cause recorded by the last failure on this
/// thread, 0 for none.
pub fn last_error_loss_cause() -> c_int {
    guard_or(0, || {
        LAST.with_borrow(|last| last.as_ref().map_or(0, |r| r.loss_cause))
    })
}

/// `last_error_fingerprint`: the fingerprint text recorded by the last
/// failure on this thread, NULL for none. Valid until the next failing call
/// on this thread.
pub fn last_error_fingerprint() -> *const c_char {
    guard_ptr(|| {
        LAST.with_borrow(|last| {
            last.as_ref()
                .and_then(|r| r.fingerprint.as_ref())
                .map_or(ptr::null(), |fp| fp.as_ptr())
        })
    })
}

/// `last_error_max`: the limit recorded by the last failure on this thread,
/// -1 for none.
pub fn last_error_max() -> i64 {
    guard_or(-1, || {
        LAST.with_borrow(|last| last.as_ref().map_or(-1, |r| r.max))
    })
}

/// `last_error_os_code`: the raw OS error recorded by the last failure on
/// this thread, 0 for none.
pub fn last_error_os_code() -> c_int {
    guard_or(0, || {
        LAST.with_borrow(|last| last.as_ref().map_or(0, |r| r.os_code))
    })
}

/// `last_error_reason`: the library's own reason code recorded by the last
/// failure on this thread, 0 for none.
pub fn last_error_reason() -> c_int {
    guard_or(0, || {
        LAST.with_borrow(|last| last.as_ref().map_or(0, |r| r.reason))
    })
}

/// `last_error_condition`: the library's own condition name recorded by the
/// last failure on this thread, NULL for none. Valid until the next failing
/// call on this thread.
pub fn last_error_condition() -> *const c_char {
    guard_ptr(|| {
        LAST.with_borrow(|last| {
            last.as_ref()
                .and_then(|r| r.condition.as_ref())
                .map_or(ptr::null(), |c| c.as_ptr())
        })
    })
}

#[cfg(test)]
pub(crate) mod testing {
    //! A library for the unit tests of this crate.

    use super::*;

    #[derive(Debug)]
    pub(crate) enum Failure {
        Plain,
        Lost(c_int),
        Big(u64),
        Untrusted(&'static str),
        Os(c_int),
        Reply {
            reason: c_int,
            condition: &'static str,
        },
        Runtime(String),
    }

    impl Display for Failure {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            match self {
                Failure::Runtime(why) => f.write_str(why),
                other => write!(f, "failure {other:?}"),
            }
        }
    }

    pub(crate) struct Test;

    impl Abi for Test {
        type Error = Failure;

        fn code(e: &Failure) -> c_int {
            match e {
                Failure::Plain => 1,
                Failure::Lost(_) => 2,
                Failure::Big(_) => 3,
                Failure::Untrusted(_) => 4,
                Failure::Os(_) => 5,
                Failure::Reply { .. } => 6,
                Failure::Runtime(_) => 7,
            }
        }

        fn record(e: &Failure, r: &mut Record) {
            match e {
                Failure::Lost(cause) => r.set_loss_cause(*cause),
                Failure::Big(max) => r.set_max(i64::try_from(*max).unwrap_or(i64::MAX)),
                Failure::Untrusted(fp) => r.set_fingerprint(fp),
                Failure::Os(code) => r.set_os_code(*code),
                Failure::Reply { reason, condition } => {
                    r.set_reason(*reason);
                    r.set_condition(condition);
                }
                Failure::Plain | Failure::Runtime(_) => {}
            }
        }

        fn describe(code: c_int) -> Option<&'static CStr> {
            (code == 1).then_some(c"plain")
        }

        fn io(e: std::io::Error) -> Failure {
            Failure::Os(e.raw_os_error().unwrap_or(0))
        }

        fn runtime_ended(why: &str) -> Failure {
            Failure::Runtime(why.to_owned())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::testing::{Failure, Test};
    use super::*;

    fn text(p: *const c_char) -> Option<String> {
        // SAFETY: every pointer here comes from this module's getters, which
        // return NULL or a NUL-terminated string valid until the next failure.
        (!p.is_null()).then(|| unsafe { CStr::from_ptr(p) }.to_string_lossy().into_owned())
    }

    #[test]
    fn a_failure_records_what_the_library_adds() {
        assert_eq!(fail::<Test>(Failure::Lost(4)), -2);
        assert_eq!(last_error_loss_cause(), 4);
        assert_eq!(last_error_max(), -1);
        assert_eq!(last_error_os_code(), 0);
        assert!(last_error_fingerprint().is_null());

        assert_eq!(fail::<Test>(Failure::Big(1200)), -3);
        assert_eq!(last_error_max(), 1200);
        assert_eq!(
            last_error_loss_cause(),
            0,
            "the next failure replaces the record"
        );

        assert_eq!(fail::<Test>(Failure::Untrusted("sha256:ab")), -4);
        assert_eq!(text(last_error_fingerprint()).as_deref(), Some("sha256:ab"));

        assert_eq!(fail::<Test>(Failure::Os(111)), -5);
        assert_eq!(last_error_os_code(), 111);

        assert_eq!(
            fail::<Test>(Failure::Reply {
                reason: 404,
                condition: "amqp:not-found"
            }),
            -6
        );
        assert_eq!(last_error_reason(), 404);
        assert_eq!(
            text(last_error_condition()).as_deref(),
            Some("amqp:not-found")
        );
        assert_eq!(
            text(last_error_message()).as_deref(),
            Some("failure Reply { reason: 404, condition: \"amqp:not-found\" }")
        );
    }

    #[test]
    fn the_abi_failures_allocate_a_constant_and_clear_the_details() {
        fail::<Test>(Failure::Os(7));
        assert_eq!(
            fail_abi(EAGAIN, c"nothing was ready within the timeout"),
            -EAGAIN
        );
        assert_eq!(
            text(last_error_message()).as_deref(),
            Some("nothing was ready within the timeout")
        );
        assert_eq!(last_error_os_code(), 0);
        assert_eq!(null_arg(), -EINVAL);
        assert_eq!(closed(), -ECLOSED);
    }

    #[test]
    fn interior_nuls_become_replacement_characters() {
        fail::<Test>(Failure::Untrusted("a\0b"));
        assert_eq!(
            text(last_error_fingerprint()).as_deref(),
            Some("a\u{FFFD}b")
        );
    }

    #[test]
    fn a_panic_is_caught_recorded_and_coded() {
        assert_eq!(guard(|| Ok(5)), 5);
        assert_eq!(guard(|| Err(-EAGAIN)), -EAGAIN);
        assert_eq!(guard(|| panic!("boom")), -EPANIC);
        assert_eq!(text(last_error_message()).as_deref(), Some("panic: boom"));
        assert_eq!(guard(|| panic!("{}", String::from("owned"))), -EPANIC);
        assert_eq!(text(last_error_message()).as_deref(), Some("panic: owned"));
        assert!(guard_ptr::<u8>(|| panic!("boom")).is_null());
        assert_eq!(guard_or(9, || panic!("boom")), 9);
        guard_void(|| panic!("boom"));
    }

    #[test]
    fn strerror_asks_the_library_then_the_abi() {
        assert_eq!(text(strerror::<Test>(1)).as_deref(), Some("plain"));
        assert_eq!(text(strerror::<Test>(-1)).as_deref(), Some("plain"));
        assert_eq!(
            text(strerror::<Test>(EPANIC)).as_deref(),
            Some("a panic was caught at the boundary")
        );
        assert_eq!(text(strerror::<Test>(99)).as_deref(), Some("unknown error"));
        assert_eq!(
            text(strerror::<Test>(c_int::MIN)).as_deref(),
            Some("unknown error")
        );
    }
}
