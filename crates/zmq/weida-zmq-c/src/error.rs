//! `weida_zmq_rs::Error` at the ABI: one code per variant, in declaration
//! order, and what a failure records beyond its text (docs/c/zmq.md,
//! "Errors"; docs/c/README.md R9).

use std::ffi::{CStr, c_int};

use weida_c_core::{Abi, Record};
use weida_zmq_rs::Error;

use crate::machinery::WEIDA_ZMQ_EAGAIN;

/// `Error::EFSM`: the operation is not permitted in the socket's current
/// state: a REQ that must receive its reply before it sends again, a receive
/// with no request outstanding.
pub const WEIDA_ZMQ_EFSM: c_int = 1;
/// `Error::ETERM`: the context of this socket was terminated
/// (`weida_zmq_context_shutdown`).
pub const WEIDA_ZMQ_ETERM: c_int = 2;
/// `Error::EHOSTUNREACH`: the message cannot be routed: a ROUTER with
/// `ZMQ_ROUTER_MANDATORY` and an unknown routing id, or a peer that is not
/// connected.
pub const WEIDA_ZMQ_EHOSTUNREACH: c_int = 3;
/// `Error::EMFILE`: the context's socket ceiling (`ZMQ_MAX_SOCKETS`) is
/// reached.
pub const WEIDA_ZMQ_EMFILE: c_int = 4;
/// `Error::EINVAL`: an endpoint, an option name or an option value is invalid,
/// including an option this library refuses on purpose. **Not
/// `WEIDA_ZMQ_EINVAL`**, which is the ABI's own check of a NULL, a string
/// that is not UTF-8 or an argument outside what the C type holds.
pub const WEIDA_ZMQ_EINVALID_VALUE: c_int = 5;
/// `Error::EPROTONOSUPPORT`: the transport an endpoint names is not
/// supported (`pgm`, `epgm`, `udp`, `ws`, `wss`, `vmci`, `tipc`, `vsock`).
pub const WEIDA_ZMQ_EPROTONOSUPPORT: c_int = 6;
/// `Error::ENOCOMPATPROTO`: the peer speaks something this socket cannot pair
/// with: an incompatible ZMTP version or a socket type that is not a legal
/// peer of ours.
pub const WEIDA_ZMQ_ENOCOMPATPROTO: c_int = 7;
/// `Error::EACCES`: a ZAP handler refused this connection.
pub const WEIDA_ZMQ_EACCES: c_int = 8;
/// `Error::EADDRINUSE`: the endpoint is already bound.
pub const WEIDA_ZMQ_EADDRINUSE: c_int = 9;
/// `Error::EADDRNOTAVAIL`: the address cannot be bound on this host.
pub const WEIDA_ZMQ_EADDRNOTAVAIL: c_int = 10;
/// `Error::ENOTSOCK`: the socket is not one any more: it was closed or split
/// into its halves.
pub const WEIDA_ZMQ_ENOTSOCK: c_int = 11;
/// `Error::EINTR`: an operating system call of the library was interrupted.
/// **Not `WEIDA_ZMQ_EINTR`**, which is a signal reaching the thread that
/// waits in `weida_zmq_poll` or a try (R4).
pub const WEIDA_ZMQ_EINTERRUPTED: c_int = 12;
/// `Error::EMTHREAD`: libzmq's "no I/O thread": here the reactor, which the
/// OS refused threads for, or which was shut down.
pub const WEIDA_ZMQ_EMTHREAD: c_int = 13;
/// `Error::EMSGSIZE`: a message is larger than `ZMQ_MAXMSGSIZE` allows.
pub const WEIDA_ZMQ_EMSGSIZE: c_int = 14;
/// `Error::ENOTSUP`: the operation does not exist for this socket type.
pub const WEIDA_ZMQ_ENOTSUP: c_int = 15;
/// `Error::ETIMEDOUT`: a bounded wait of the library ran out: one connect
/// attempt against `ZMQ_CONNECT_TIMEOUT` or a handshake against
/// `ZMQ_HANDSHAKE_IVL`. Not `WEIDA_ZMQ_EAGAIN`, which is a caller's own wait
/// giving up (R4) or the library's `ZMQ_SNDTIMEO`/`ZMQ_RCVTIMEO`.
pub const WEIDA_ZMQ_ETIMEDOUT: c_int = 16;
/// `Error::ENOENT`: the endpoint named is not one this socket has bound or
/// connected.
pub const WEIDA_ZMQ_ENOENT: c_int = 17;
/// `Error::EIO`: the operating system reported something that is none of the
/// above; the text carries it.
pub const WEIDA_ZMQ_EIO: c_int = 18;

/// The marker the core's generic pieces take (`Tried<S, Zmq>`,
/// `Op<T, Zmq>`, `fail::<Zmq>`). Public only because the handles' `AsOp`
/// impls name it; the module is private.
pub struct Zmq;

impl Abi for Zmq {
    type Error = Error;

    /// One exhaustive match: a new variant does not compile without a code.
    /// `Error::EAGAIN` is the ABI's own `WEIDA_ZMQ_EAGAIN`: the library's
    /// "would have blocked" (`ZMQ_DONTWAIT`, an expired `ZMQ_SNDTIMEO` or
    /// `ZMQ_RCVTIMEO`) is the same fact as a caller's wait giving up.
    fn code(e: &Error) -> c_int {
        match e {
            Error::EAGAIN(_) => WEIDA_ZMQ_EAGAIN,
            Error::EFSM(_) => WEIDA_ZMQ_EFSM,
            Error::ETERM(_) => WEIDA_ZMQ_ETERM,
            Error::EHOSTUNREACH(_) => WEIDA_ZMQ_EHOSTUNREACH,
            Error::EMFILE(_) => WEIDA_ZMQ_EMFILE,
            Error::EINVAL(_) => WEIDA_ZMQ_EINVALID_VALUE,
            Error::EPROTONOSUPPORT(_) => WEIDA_ZMQ_EPROTONOSUPPORT,
            Error::ENOCOMPATPROTO(_) => WEIDA_ZMQ_ENOCOMPATPROTO,
            Error::EACCES(_) => WEIDA_ZMQ_EACCES,
            Error::EADDRINUSE(_) => WEIDA_ZMQ_EADDRINUSE,
            Error::EADDRNOTAVAIL(_) => WEIDA_ZMQ_EADDRNOTAVAIL,
            Error::ENOTSOCK(_) => WEIDA_ZMQ_ENOTSOCK,
            Error::EINTR(_) => WEIDA_ZMQ_EINTERRUPTED,
            Error::EMTHREAD(_) => WEIDA_ZMQ_EMTHREAD,
            Error::EMSGSIZE(_) => WEIDA_ZMQ_EMSGSIZE,
            Error::ENOTSUP(_) => WEIDA_ZMQ_ENOTSUP,
            Error::ETIMEDOUT(_) => WEIDA_ZMQ_ETIMEDOUT,
            Error::ENOENT(_) => WEIDA_ZMQ_ENOENT,
            Error::EIO(_) => WEIDA_ZMQ_EIO,
        }
    }

    /// The condition is libzmq's errno name (`Error::errno`), the one name a
    /// ZeroMQ program branches on, whatever code the ABI gave it.
    fn record(e: &Error, record: &mut Record) {
        record.set_condition(e.errno());
    }

    fn describe(code: c_int) -> Option<&'static CStr> {
        Some(match code {
            WEIDA_ZMQ_EFSM => c"the operation is not permitted in the socket's current state",
            WEIDA_ZMQ_ETERM => c"the context was terminated",
            WEIDA_ZMQ_EHOSTUNREACH => c"the message cannot be routed",
            WEIDA_ZMQ_EMFILE => c"the context's socket ceiling is reached",
            WEIDA_ZMQ_EINVALID_VALUE => c"an endpoint, option or option value is invalid",
            WEIDA_ZMQ_EPROTONOSUPPORT => c"the transport is not supported",
            WEIDA_ZMQ_ENOCOMPATPROTO => c"the peer's protocol or socket type is not compatible",
            WEIDA_ZMQ_EACCES => c"a ZAP handler refused the connection",
            WEIDA_ZMQ_EADDRINUSE => c"the endpoint is already bound",
            WEIDA_ZMQ_EADDRNOTAVAIL => c"the address cannot be bound on this host",
            WEIDA_ZMQ_ENOTSOCK => c"the socket was closed or split",
            WEIDA_ZMQ_EINTERRUPTED => c"an operating system call was interrupted",
            WEIDA_ZMQ_EMTHREAD => c"the reactor is unavailable",
            WEIDA_ZMQ_EMSGSIZE => c"the message exceeds the maximum message size",
            WEIDA_ZMQ_ENOTSUP => c"the operation does not exist for this socket type",
            WEIDA_ZMQ_ETIMEDOUT => c"a bounded wait of the library ran out",
            WEIDA_ZMQ_ENOENT => c"the endpoint is not bound or connected on this socket",
            WEIDA_ZMQ_EIO => c"the operating system reported an error",
            _ => return None,
        })
    }

    fn io(e: std::io::Error) -> Error {
        Error::from(e)
    }

    fn runtime_ended(why: &str) -> Error {
        Error::EMTHREAD(why.to_owned().into())
    }
}

/// Records `e` on this thread and returns its negative code.
pub(crate) fn fail(e: Error) -> c_int {
    weida_c_core::fail::<Zmq>(e)
}

#[cfg(test)]
mod tests {
    use super::*;
    use weida_c_core::{last_error_condition, last_error_message};

    /// One value of every variant, in declaration order. A new variant fails
    /// the exhaustive match of `code` first; this list is what the next tests
    /// walk.
    fn every_variant() -> Vec<Error> {
        let c = || std::borrow::Cow::Borrowed("cause");
        vec![
            Error::EAGAIN(c()),
            Error::EFSM(c()),
            Error::ETERM(c()),
            Error::EHOSTUNREACH(c()),
            Error::EMFILE(c()),
            Error::EINVAL(c()),
            Error::EPROTONOSUPPORT(c()),
            Error::ENOCOMPATPROTO(c()),
            Error::EACCES(c()),
            Error::EADDRINUSE(c()),
            Error::EADDRNOTAVAIL(c()),
            Error::ENOTSOCK(c()),
            Error::EINTR(c()),
            Error::EMTHREAD(c()),
            Error::EMSGSIZE(c()),
            Error::ENOTSUP(c()),
            Error::ETIMEDOUT(c()),
            Error::ENOENT(c()),
            Error::EIO(c()),
        ]
    }

    #[test]
    fn every_variant_has_its_own_code_and_a_description() {
        let mut seen = Vec::new();
        for e in every_variant() {
            let code = Zmq::code(&e);
            assert!(!seen.contains(&code), "{e}: {code} is used twice");
            seen.push(code);
            if code != WEIDA_ZMQ_EAGAIN {
                assert!((1..100).contains(&code), "{e}: {code}");
                assert!(Zmq::describe(code).is_some(), "{e}: {code} has no text");
            }
        }
        assert_eq!(seen.len(), 19, "the family's count");
        assert_eq!(seen[0], WEIDA_ZMQ_EAGAIN);
        assert_eq!(
            &seen[1..],
            &(1..=18).collect::<Vec<_>>()[..],
            "declaration order"
        );
    }

    #[test]
    fn the_libraries_would_block_is_the_abis_and_the_look_alikes_are_not() {
        assert_eq!(
            Zmq::code(&Error::EAGAIN("x".into())),
            weida_c_core::EAGAIN,
            "a DONTWAIT or an expired RCVTIMEO is the caller's wait giving up"
        );
        assert_ne!(
            Zmq::code(&Error::EINVAL("x".into())),
            weida_c_core::EINVAL,
            "the library's refusal of a value is not the ABI's argument check"
        );
        assert_ne!(
            Zmq::code(&Error::EINTR("x".into())),
            weida_c_core::EINTR,
            "an interrupted library call is not a signal in a wait"
        );
    }

    #[test]
    fn a_failure_records_the_errno_name_as_its_condition() {
        for e in every_variant() {
            let name = e.errno();
            let text = e.to_string();
            let code = Zmq::code(&e);
            assert_eq!(fail(e), -code);
            // SAFETY: read on the thread that failed, before its next failure.
            let condition = unsafe { CStr::from_ptr(last_error_condition()) };
            assert_eq!(condition.to_str().expect("UTF-8"), name);
            // SAFETY: as above.
            let message = unsafe { CStr::from_ptr(last_error_message()) };
            assert_eq!(message.to_str().expect("UTF-8"), text);
        }
    }

    #[test]
    fn an_os_failure_of_the_machinery_is_the_librarys_own_mapping() {
        let refused = std::io::Error::from(std::io::ErrorKind::AddrInUse);
        assert_eq!(Zmq::code(&Zmq::io(refused)), WEIDA_ZMQ_EADDRINUSE);
        assert_eq!(
            Zmq::code(&Zmq::runtime_ended("gone")),
            WEIDA_ZMQ_EMTHREAD,
            "a runtime that shut down is the reactor"
        );
    }
}
