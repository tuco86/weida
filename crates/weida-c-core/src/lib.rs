//! The machinery every weida C library shares.
//!
//! `libweida` and every protocol library (`libweida_mqtt`, ...) implement
//! the C ABI rules R1 to R13 of `docs/c/README.md`. This crate is the part
//! of that which does not depend on which library it is: handles and
//! pointer arguments ([`handle`]), the thread-local error record and the
//! panic guards ([`error`]), readiness descriptors ([`ready`]), tries
//! ([`try_handle`]), ops ([`op`]), `poll` ([`mod@poll`]), request queues for
//! synchronous callbacks ([`request`]), the context base ([`reactor`]),
//! value helpers ([`value`]) and, behind the `tls` feature, TLS values
//! ([`mod@tls`]).
//!
//! A library's difference is its [`Abi`] marker: its error type, its codes
//! and what a failure records. The exports themselves are not generated
//! here (cbindgen does not see macro output on a stable compiler): each C
//! crate has one file, `src/machinery.rs`, of explicit exports under its
//! prefix that delegate to the functions of this crate. The template is in
//! `docs/c/implementing.md`.

pub mod error;
pub mod handle;
pub mod op;
pub mod poll;
pub mod reactor;
pub mod ready;
pub mod request;
#[cfg(feature = "tls")]
pub mod tls;
pub mod try_handle;
pub mod value;

pub use error::{
    Abi, EAGAIN, ECLOSED, EINTR, EINVAL, EPANIC, Record, closed, fail, fail_abi, guard, guard_or,
    guard_ptr, guard_void, last_error_condition, last_error_fingerprint, last_error_loss_cause,
    last_error_max, last_error_message, last_error_os_code, last_error_reason, null_arg, strerror,
};
pub use handle::{
    CText, borrow, bytes, cstr, into_handle, names, out_ptr, release, share, text_out, write_out,
};
pub use op::{AsOp, Op, op_drop, op_fd, op_wait};
pub use poll::{POLLIN, PollItem, poll};
pub use reactor::Reactor;
pub use request::{Bridge, Request, RequestQueue, request_queue};
pub use try_handle::{Lent, Tried, gave_up};

use std::ffi::c_char;

/// `version`: the workspace version every library of one build carries
/// (README §2 rule 6), e.g. `"0.1.0-alpha.18-dev"`. The string is static.
#[must_use]
pub fn version() -> *const c_char {
    concat!(env!("CARGO_PKG_VERSION"), "\0").as_ptr().cast()
}
