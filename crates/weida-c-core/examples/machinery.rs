//! A protocol C crate in miniature, compiled with the core so that the
//! template in `docs/c/implementing.md` cannot rot. A real crate has
//! `src/error.rs` (the `Abi` marker and the error table), `src/machinery.rs`
//! (the exports under its prefix) and one module per handle family; here the
//! prefix is `weida_demo` and the three are modules of one file.
//!
//! cbindgen cannot expand macros on a stable compiler, so every export is
//! written out; each is one line of delegation to the core.

#![allow(non_camel_case_types)]

use std::ffi::{CStr, c_char, c_int};

fn main() {}

/// The library's own failures: the error type of its Rust crate, here a
/// stand-in.
#[derive(Debug)]
pub enum DemoError {
    Tls(String),
    Io(std::io::Error),
    Runtime(String),
    Reply { status: u16, condition: String },
}

impl std::fmt::Display for DemoError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            DemoError::Tls(why) | DemoError::Runtime(why) => f.write_str(why),
            DemoError::Io(e) => write!(f, "io error: {e}"),
            DemoError::Reply { status, condition } => write!(f, "{status} {condition}"),
        }
    }
}

pub mod error {
    use super::*;
    use weida_c_core::{Abi, Record};

    /// The library's codes start at 1, one per variant in declaration order,
    /// named `WEIDA_<P>_E<NAME>`; the five ABI codes are the core's.
    pub const WEIDA_DEMO_ETLS: c_int = 1;
    pub const WEIDA_DEMO_EIO: c_int = 2;
    pub const WEIDA_DEMO_ERUNTIME: c_int = 3;
    pub const WEIDA_DEMO_EREPLY: c_int = 4;

    /// The marker the core's generic pieces take: `Tried<S, Demo>`,
    /// `Op<T, Demo>`, `fail::<Demo>`.
    pub struct Demo;

    impl Abi for Demo {
        type Error = DemoError;

        fn code(e: &DemoError) -> c_int {
            match e {
                DemoError::Tls(_) => WEIDA_DEMO_ETLS,
                DemoError::Io(_) => WEIDA_DEMO_EIO,
                DemoError::Runtime(_) => WEIDA_DEMO_ERUNTIME,
                DemoError::Reply { .. } => WEIDA_DEMO_EREPLY,
            }
        }

        fn record(e: &DemoError, record: &mut Record) {
            match e {
                DemoError::Io(io) => record.set_os_code(io.raw_os_error().unwrap_or(0)),
                DemoError::Reply { status, condition } => {
                    record.set_reason(c_int::from(*status));
                    record.set_condition(condition);
                }
                DemoError::Tls(_) | DemoError::Runtime(_) => {}
            }
        }

        fn describe(code: c_int) -> Option<&'static CStr> {
            Some(match code {
                WEIDA_DEMO_ETLS => c"tls error",
                WEIDA_DEMO_EIO => c"io error",
                WEIDA_DEMO_ERUNTIME => c"runtime error",
                WEIDA_DEMO_EREPLY => c"the peer answered with an error",
                _ => return None,
            })
        }

        fn io(e: std::io::Error) -> DemoError {
            DemoError::Io(e)
        }

        fn runtime_ended(why: &str) -> DemoError {
            DemoError::Runtime(why.to_owned())
        }
    }
}

/// `src/machinery.rs`: copy it, replace `demo` and `DEMO`, keep the
/// `Record` getters the library has data for.
pub mod machinery {
    use super::error::Demo;
    use super::*;
    use weida_c_core as core;

    /// The ABI's own codes. The header needs the literals, so they are
    /// written here and a test of the crate compares them with the core's.
    pub const WEIDA_DEMO_EAGAIN: c_int = 100;
    pub const WEIDA_DEMO_EINTR: c_int = 101;
    pub const WEIDA_DEMO_EINVAL: c_int = 102;
    pub const WEIDA_DEMO_ECLOSED: c_int = 103;
    pub const WEIDA_DEMO_EPANIC: c_int = 104;
    pub const WEIDA_DEMO_POLLIN: i16 = 1;

    /// One descriptor `weida_demo_poll` waits on.
    #[repr(C)]
    pub struct weida_demo_poll_item {
        pub fd: i64,
        pub events: i16,
        pub revents: i16,
    }

    /// The library's version.
    ///
    /// # Safety
    ///
    /// Always safe to call.
    #[unsafe(no_mangle)]
    pub unsafe extern "C" fn weida_demo_version() -> *const c_char {
        core::version()
    }

    /// The description of a status code.
    ///
    /// # Safety
    ///
    /// Always safe to call.
    #[unsafe(no_mangle)]
    pub unsafe extern "C" fn weida_demo_strerror(code: c_int) -> *const c_char {
        core::strerror::<Demo>(code)
    }

    /// The text of the last failure on this thread.
    ///
    /// # Safety
    ///
    /// Always safe to call.
    #[unsafe(no_mangle)]
    pub unsafe extern "C" fn weida_demo_last_error_message() -> *const c_char {
        core::last_error_message()
    }

    /// The raw OS error of the last failure on this thread.
    ///
    /// # Safety
    ///
    /// Always safe to call.
    #[unsafe(no_mangle)]
    pub unsafe extern "C" fn weida_demo_last_error_os_code() -> c_int {
        core::last_error_os_code()
    }

    /// The library's reason code (here: the status) of the last failure.
    ///
    /// # Safety
    ///
    /// Always safe to call.
    #[unsafe(no_mangle)]
    pub unsafe extern "C" fn weida_demo_last_error_reason() -> c_int {
        core::last_error_reason()
    }

    /// The library's condition name of the last failure, or NULL.
    ///
    /// # Safety
    ///
    /// Always safe to call.
    #[unsafe(no_mangle)]
    pub unsafe extern "C" fn weida_demo_last_error_condition() -> *const c_char {
        core::last_error_condition()
    }

    /// Waits on several readiness descriptors (docs/c/poll.md).
    ///
    /// # Safety
    ///
    /// `items` is NULL or points to `n` writable items whose descriptors
    /// belong to live handles.
    #[unsafe(no_mangle)]
    pub unsafe extern "C" fn weida_demo_poll(
        items: *mut weida_demo_poll_item,
        n: usize,
        timeout_ms: i64,
    ) -> c_int {
        // SAFETY: `weida_demo_poll_item` is `PollItem`'s layout.
        unsafe { core::poll::<Demo>(items.cast(), n, timeout_ms) }
    }
}

/// A handle family: a TLS builder over the core's, and the request queue of
/// a synchronous callback. A real crate has one module per family.
pub mod handles {
    use super::error::Demo;
    use super::*;
    use std::sync::{Arc, Mutex};
    use std::time::Duration;
    use weida_c_core::tls::{ClientTlsBuilder, Verify};
    use weida_c_core::{
        Bridge, Request, RequestQueue, borrow, bytes, fail, guard, into_handle, out_ptr, release,
        request_queue, write_out,
    };

    /// A client's TLS terms under construction.
    pub struct weida_demo_tls_client {
        builder: Mutex<ClientTlsBuilder>,
    }

    /// Makes an empty builder; release it with `weida_demo_tls_client_drop`.
    ///
    /// # Safety
    ///
    /// `out` is NULL or writable.
    #[unsafe(no_mangle)]
    pub unsafe extern "C" fn weida_demo_tls_client_new(
        out: *mut *mut weida_demo_tls_client,
    ) -> c_int {
        guard(|| {
            let out = out_ptr(out)?;
            let handle = into_handle(weida_demo_tls_client {
                builder: Mutex::new(ClientTlsBuilder::new()),
            });
            // SAFETY: `out` passed `out_ptr`.
            unsafe { write_out(out, handle) };
            Ok(0)
        })
    }

    /// Adds the certificates of a PEM text as trust anchors; returns how many.
    ///
    /// # Safety
    ///
    /// `b` is NULL or a live builder; `pem` is NULL or `len` readable bytes.
    #[unsafe(no_mangle)]
    pub unsafe extern "C" fn weida_demo_tls_client_add_anchors_pem(
        b: *const weida_demo_tls_client,
        pem: *const u8,
        len: usize,
    ) -> c_int {
        guard(|| {
            // SAFETY: forwarded from this function's contract.
            let (b, pem) = unsafe { (borrow(b)?, bytes(pem, len)?) };
            let added = b
                .builder
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .add_anchors_pem(pem)
                .map_err(|e| fail::<Demo>(DemoError::Tls(e.to_string())))?;
            Ok(c_int::try_from(added).unwrap_or(c_int::MAX))
        })
    }

    /// Accepts any server certificate (`verify` 0) or checks it (1).
    ///
    /// # Safety
    ///
    /// `b` is NULL or a live builder.
    #[unsafe(no_mangle)]
    pub unsafe extern "C" fn weida_demo_tls_client_set_verify(
        b: *const weida_demo_tls_client,
        verify: c_int,
    ) -> c_int {
        guard(|| {
            // SAFETY: forwarded from this function's contract.
            let b = unsafe { borrow(b) }?;
            let verify = if verify == 0 {
                Verify::None
            } else {
                Verify::Verify
            };
            b.builder
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .set_verify(verify);
            Ok(0)
        })
    }

    /// Releases the builder. NULL does nothing.
    ///
    /// # Safety
    ///
    /// `b` is NULL or a live builder, dropped at most once.
    #[unsafe(no_mangle)]
    pub unsafe extern "C" fn weida_demo_tls_client_drop(b: *mut weida_demo_tls_client) {
        weida_c_core::guard_void(|| {
            // SAFETY: forwarded from this function's contract.
            drop(unsafe { release(b) });
        });
    }

    /// The questions the library's synchronous callback asks, and the answers
    /// it takes.
    type Auth = RequestQueue<String, Vec<u8>, Demo>;

    /// A queue of authentication questions the caller answers.
    pub struct weida_demo_auth_queue {
        queue: Auth,
        /// The library side, handed to the Rust client that implements its
        /// synchronous `Authenticator` with `bridge.ask(..)`.
        bridge: Bridge<String, Vec<u8>>,
    }

    /// One question waiting for its answer.
    pub struct weida_demo_auth_request {
        request: Request<String, Vec<u8>>,
    }

    /// Makes a queue whose requests expire after `bound_ms`.
    ///
    /// # Safety
    ///
    /// `out` is NULL or writable.
    #[unsafe(no_mangle)]
    pub unsafe extern "C" fn weida_demo_auth_queue_new(
        bound_ms: u64,
        out: *mut *mut weida_demo_auth_queue,
    ) -> c_int {
        guard(|| {
            let out = out_ptr(out)?;
            let (queue, bridge) = request_queue(Duration::from_millis(bound_ms));
            let handle = into_handle(weida_demo_auth_queue { queue, bridge });
            // SAFETY: `out` passed `out_ptr`.
            unsafe { write_out(out, handle) };
            Ok(0)
        })
    }

    /// Takes the next request within `timeout_ms`; NULL once the queue ended.
    ///
    /// # Safety
    ///
    /// `q` is NULL or a live queue; `out` is NULL or writable.
    #[unsafe(no_mangle)]
    pub unsafe extern "C" fn weida_demo_auth_queue_recv(
        q: *const weida_demo_auth_queue,
        timeout_ms: i64,
        out: *mut *mut weida_demo_auth_request,
    ) -> c_int {
        guard(|| {
            let out = out_ptr(out)?;
            // SAFETY: forwarded from this function's contract.
            let q = unsafe { borrow(q) }?;
            let request = q.queue.recv(timeout_ms)?;
            let handle = request.map_or(std::ptr::null_mut(), |request| {
                into_handle(weida_demo_auth_request { request })
            });
            // SAFETY: `out` passed `out_ptr`.
            unsafe { write_out(out, handle) };
            Ok(0)
        })
    }

    /// Answers a request; it stays valid for `_drop`.
    ///
    /// # Safety
    ///
    /// `r` is NULL or a live request; `data` is NULL or `len` readable bytes.
    #[unsafe(no_mangle)]
    pub unsafe extern "C" fn weida_demo_auth_request_answer(
        r: *const weida_demo_auth_request,
        data: *const u8,
        len: usize,
    ) -> c_int {
        guard(|| {
            // SAFETY: forwarded from this function's contract.
            let (r, data) = unsafe { (borrow(r)?, bytes(data, len)?) };
            r.request.answer(data.to_vec())?;
            Ok(0)
        })
    }

    /// Releases a request; one not answered is refused. NULL does nothing.
    ///
    /// # Safety
    ///
    /// `r` is NULL or a live request, dropped at most once.
    #[unsafe(no_mangle)]
    pub unsafe extern "C" fn weida_demo_auth_request_drop(r: *mut weida_demo_auth_request) {
        weida_c_core::guard_void(|| {
            // SAFETY: forwarded from this function's contract.
            drop(unsafe { release(r) });
        });
    }

    /// The Rust side of the queue, for the client that is being bound.
    pub fn bridge_of(queue: &Arc<weida_demo_auth_queue>) -> Bridge<String, Vec<u8>> {
        queue.bridge.clone()
    }
}
