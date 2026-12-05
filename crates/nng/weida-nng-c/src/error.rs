//! `weida_nng_rs::Error` at the ABI: one code per variant, in declaration
//! order, and what a failure records beyond its text (docs/c/nng.md,
//! "Errors"; docs/c/README.md R9).

use std::ffi::{CStr, c_int};

use weida_c_core::{Abi, Record};
use weida_nng_rs::Error;

/// `Error::ESTATE`: the operation is not permitted in the protocol's current
/// state (a reply with no request received, a receive with no outstanding
/// request or survey).
pub const WEIDA_NNG_ESTATE: c_int = 1;
/// `Error::ETIMEDOUT`: a bounded wait ran out: a send with nowhere to go
/// under `send_timeout`, a receive under `recv_timeout`, a survey past its
/// deadline. Not `WEIDA_NNG_EAGAIN`, which is a caller's own wait giving up
/// (R4).
pub const WEIDA_NNG_ETIMEDOUT: c_int = 2;
/// `Error::ECLOSED`: the socket, pipe, context or dialer was closed (by its
/// `_close`, or by the context shutting down). Not `WEIDA_NNG_ECLOSED`,
/// which is a handle that was dropped.
pub const WEIDA_NNG_EOBJECT_CLOSED: c_int = 3;
/// `Error::EMSGSIZE`: a message is larger than `recv_max_size` allows.
pub const WEIDA_NNG_EMSGSIZE: c_int = 4;
/// `Error::ECONNREFUSED`: nothing was listening.
pub const WEIDA_NNG_ECONNREFUSED: c_int = 5;
/// `Error::ECONNABORTED`: the connection was aborted before it was usable.
pub const WEIDA_NNG_ECONNABORTED: c_int = 6;
/// `Error::ECONNRESET`: the peer reset the connection.
pub const WEIDA_NNG_ECONNRESET: c_int = 7;
/// `Error::EUNREACHABLE`: there is no route to the peer.
pub const WEIDA_NNG_EUNREACHABLE: c_int = 8;
/// `Error::EADDRINUSE`: the address is already bound.
pub const WEIDA_NNG_EADDRINUSE: c_int = 9;
/// `Error::EADDRINVAL`: the URL is not one the library can use.
pub const WEIDA_NNG_EADDRINVAL: c_int = 10;
/// `Error::ENOTSUP`: the operation does not exist here (an option the
/// library refuses, a transport it does not implement, a context on a
/// protocol that holds none).
pub const WEIDA_NNG_ENOTSUP: c_int = 11;
/// `Error::EINVAL`: a value the library refuses, raised where the owning
/// call runs (an option's `validate`, a TLS configuration, a queue depth).
/// Not `WEIDA_NNG_EINVAL`, which is a NULL, an invalid UTF-8 string or an
/// argument outside what the C type holds, refused by the ABI before the
/// library sees it.
pub const WEIDA_NNG_EINVALID_VALUE: c_int = 12;
/// `Error::EAGAIN`: the operation would have blocked and the caller asked
/// not to (an io error of kind `WouldBlock`). Not `WEIDA_NNG_EAGAIN`, which
/// is a caller's own wait giving up (R4).
pub const WEIDA_NNG_EWOULD_BLOCK: c_int = 13;
/// `Error::EPROTO`: a protocol error: a peer's malformed header or an
/// endpoint type that may not pair with this socket's.
pub const WEIDA_NNG_EPROTO: c_int = 14;
/// `Error::EPEERAUTH`: the peer could not be authenticated: TLS verification
/// failed, or a pipe event answered `reject`.
pub const WEIDA_NNG_EPEERAUTH: c_int = 15;
/// `Error::EPERM`: the operating system refused permission.
pub const WEIDA_NNG_EPERM: c_int = 16;
/// `Error::ENOENT`: the object named does not exist (an unsubscribe of a
/// prefix never subscribed, a path that is not there).
pub const WEIDA_NNG_ENOENT: c_int = 17;
/// `Error::EREADONLY`: the option can be read, not set.
pub const WEIDA_NNG_EREADONLY: c_int = 18;
/// `Error::EWRITEONLY`: the option can be set, not read.
pub const WEIDA_NNG_EWRITEONLY: c_int = 19;
/// `Error::ECANCELED`: the operation was aborted because the object it ran
/// on was closed under it.
pub const WEIDA_NNG_ECANCELED: c_int = 20;
/// `Error::EINTR`: the operation was interrupted (an io error of kind
/// `Interrupted`). Not `WEIDA_NNG_EINTR`, which is a signal reaching the
/// waiting thread (R4), after which the caller recomputes and calls again.
pub const WEIDA_NNG_EINTERRUPTED: c_int = 21;
/// `Error::ENOFILES`: a resource ceiling was reached: the sockets of a
/// context, the pipes of a socket, the reactor's threads.
pub const WEIDA_NNG_ENOFILES: c_int = 22;
/// `Error::ESYSERR`: the operating system reported something that is none
/// of the above.
pub const WEIDA_NNG_ESYSERR: c_int = 23;

/// The marker the core's generic pieces take (`Tried<S, Nng>`,
/// `Op<T, Nng>`, `fail::<Nng>`). Public only because the handles' `AsOp`
/// impls name it; the module is private.
pub struct Nng;

impl Abi for Nng {
    type Error = Error;

    /// One exhaustive match: a new variant does not compile without a code.
    fn code(e: &Error) -> c_int {
        match e {
            Error::ESTATE(_) => WEIDA_NNG_ESTATE,
            Error::ETIMEDOUT(_) => WEIDA_NNG_ETIMEDOUT,
            Error::ECLOSED(_) => WEIDA_NNG_EOBJECT_CLOSED,
            Error::EMSGSIZE(_) => WEIDA_NNG_EMSGSIZE,
            Error::ECONNREFUSED(_) => WEIDA_NNG_ECONNREFUSED,
            Error::ECONNABORTED(_) => WEIDA_NNG_ECONNABORTED,
            Error::ECONNRESET(_) => WEIDA_NNG_ECONNRESET,
            Error::EUNREACHABLE(_) => WEIDA_NNG_EUNREACHABLE,
            Error::EADDRINUSE(_) => WEIDA_NNG_EADDRINUSE,
            Error::EADDRINVAL(_) => WEIDA_NNG_EADDRINVAL,
            Error::ENOTSUP(_) => WEIDA_NNG_ENOTSUP,
            Error::EINVAL(_) => WEIDA_NNG_EINVALID_VALUE,
            Error::EAGAIN(_) => WEIDA_NNG_EWOULD_BLOCK,
            Error::EPROTO(_) => WEIDA_NNG_EPROTO,
            Error::EPEERAUTH(_) => WEIDA_NNG_EPEERAUTH,
            Error::EPERM(_) => WEIDA_NNG_EPERM,
            Error::ENOENT(_) => WEIDA_NNG_ENOENT,
            Error::EREADONLY(_) => WEIDA_NNG_EREADONLY,
            Error::EWRITEONLY(_) => WEIDA_NNG_EWRITEONLY,
            Error::ECANCELED(_) => WEIDA_NNG_ECANCELED,
            Error::EINTR(_) => WEIDA_NNG_EINTERRUPTED,
            Error::ENOFILES(_) => WEIDA_NNG_ENOFILES,
            Error::ESYSERR(_) => WEIDA_NNG_ESYSERR,
        }
    }

    /// The record's condition is the error's NNG name (`NNG_ESTATE`, ...),
    /// the one thing an NNG program branches on.
    fn record(e: &Error, record: &mut Record) {
        record.set_condition(e.name());
    }

    fn describe(code: c_int) -> Option<&'static CStr> {
        Some(match code {
            WEIDA_NNG_ESTATE => c"the operation is not permitted in the protocol's current state",
            WEIDA_NNG_ETIMEDOUT => c"a bounded wait ran out",
            WEIDA_NNG_EOBJECT_CLOSED => c"the socket, pipe, context or dialer is closed",
            WEIDA_NNG_EMSGSIZE => c"the message is larger than the receive limit allows",
            WEIDA_NNG_ECONNREFUSED => c"nothing was listening",
            WEIDA_NNG_ECONNABORTED => c"the connection was aborted",
            WEIDA_NNG_ECONNRESET => c"the peer reset the connection",
            WEIDA_NNG_EUNREACHABLE => c"there is no route to the peer",
            WEIDA_NNG_EADDRINUSE => c"the address is already bound",
            WEIDA_NNG_EADDRINVAL => c"the endpoint URL is not valid",
            WEIDA_NNG_ENOTSUP => c"the operation, option or transport is not supported",
            WEIDA_NNG_EINVALID_VALUE => c"a value the library refuses",
            WEIDA_NNG_EWOULD_BLOCK => c"the operation would have blocked",
            WEIDA_NNG_EPROTO => c"a protocol error",
            WEIDA_NNG_EPEERAUTH => c"the peer could not be authenticated",
            WEIDA_NNG_EPERM => c"permission denied",
            WEIDA_NNG_ENOENT => c"the object named does not exist",
            WEIDA_NNG_EREADONLY => c"the option is read only",
            WEIDA_NNG_EWRITEONLY => c"the option is write only",
            WEIDA_NNG_ECANCELED => c"the operation was canceled",
            WEIDA_NNG_EINTERRUPTED => c"the operation was interrupted",
            WEIDA_NNG_ENOFILES => c"a resource ceiling was reached",
            WEIDA_NNG_ESYSERR => c"the operating system reported an error",
            _ => return None,
        })
    }

    fn io(e: std::io::Error) -> Error {
        Error::from(e)
    }

    /// `weida_nng_rs`'s own mapping of a missing reactor
    /// (`From<weida_core::Error>`).
    fn runtime_ended(why: &str) -> Error {
        Error::from(weida_core::Error::Runtime(why.to_owned()))
    }
}

/// Records `e` on this thread and returns its negative code.
pub(crate) fn fail(e: Error) -> c_int {
    weida_c_core::fail::<Nng>(e)
}

#[cfg(test)]
mod tests {
    use super::*;
    use weida_c_core::last_error_condition;

    /// One value of every variant. A new variant fails the exhaustive match
    /// of `code` first; this list is what the next tests walk.
    fn every_variant() -> Vec<Error> {
        vec![
            Error::ESTATE("a".into()),
            Error::ETIMEDOUT("a".into()),
            Error::ECLOSED("a".into()),
            Error::EMSGSIZE("a".into()),
            Error::ECONNREFUSED("a".into()),
            Error::ECONNABORTED("a".into()),
            Error::ECONNRESET("a".into()),
            Error::EUNREACHABLE("a".into()),
            Error::EADDRINUSE("a".into()),
            Error::EADDRINVAL("a".into()),
            Error::ENOTSUP("a".into()),
            Error::EINVAL("a".into()),
            Error::EAGAIN("a".into()),
            Error::EPROTO("a".into()),
            Error::EPEERAUTH("a".into()),
            Error::EPERM("a".into()),
            Error::ENOENT("a".into()),
            Error::EREADONLY("a".into()),
            Error::EWRITEONLY("a".into()),
            Error::ECANCELED("a".into()),
            Error::EINTR("a".into()),
            Error::ENOFILES("a".into()),
            Error::ESYSERR("a".into()),
        ]
    }

    #[test]
    fn every_variant_has_its_own_code_below_the_abi_codes() {
        let mut seen = Vec::new();
        for e in every_variant() {
            let code = Nng::code(&e);
            assert!((1..100).contains(&code), "{e}: {code}");
            assert!(!seen.contains(&code), "{e}: {code} is used twice");
            assert!(Nng::describe(code).is_some(), "{e}: {code} has no text");
            seen.push(code);
        }
        assert_eq!(seen, (1..=23).collect::<Vec<_>>(), "declaration order");
    }

    /// The four variants named like an ABI code each mean something else at
    /// the ABI, so none of them may take the ABI's number.
    #[test]
    fn the_variants_named_like_abi_codes_do_not_take_their_numbers() {
        for (e, abi) in [
            (Error::EAGAIN("a".into()), weida_c_core::EAGAIN),
            (Error::EINTR("a".into()), weida_c_core::EINTR),
            (Error::EINVAL("a".into()), weida_c_core::EINVAL),
            (Error::ECLOSED("a".into()), weida_c_core::ECLOSED),
        ] {
            assert_ne!(Nng::code(&e), abi, "{e}");
            assert!(Nng::code(&e) < 100, "{e}");
        }
    }

    #[test]
    fn a_failure_records_its_nng_name_as_the_condition() {
        assert_eq!(fail(Error::ESTATE("no request".into())), -WEIDA_NNG_ESTATE);
        assert_eq!(condition(), "NNG_ESTATE");
        assert_eq!(
            fail(Error::EINVAL("depth".into())),
            -WEIDA_NNG_EINVALID_VALUE
        );
        assert_eq!(condition(), "NNG_EINVAL");
    }

    #[test]
    fn a_runtime_that_ended_is_the_libraries_own_resource_error() {
        assert!(matches!(
            Nng::runtime_ended("gone"),
            Error::ENOFILES(cause) if cause == "gone"
        ));
    }

    fn condition() -> String {
        let text = last_error_condition();
        assert!(!text.is_null());
        // SAFETY: a non-NULL condition is a NUL-terminated string valid until
        // the next failure on this thread.
        unsafe { CStr::from_ptr(text) }
            .to_str()
            .expect("UTF-8")
            .to_owned()
    }
}
