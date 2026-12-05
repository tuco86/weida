//! The context: the reactor every client and server of it runs on
//! (docs/c/http.md, "The context"; R12, R13).

use std::ffi::c_int;

use weida_c_core::value::count;
use weida_c_core::{Reactor, guard, guard_void, into_handle, out_ptr, release, write_out};

use crate::error::fail;

/// The reactor every client and server of it runs on. `weida-http` has no
/// context type of its own (a `Client` and a `Server` take an executor), so
/// this is the core's reactor and nothing else. Everything made from it
/// holds the reactor too (R13).
pub struct weida_http_context {
    pub(crate) reactor: Reactor,
}

/// Creates a context that owns a reactor of `worker_threads` workers (the
/// executor `Client::new` and `Server::new` take; there is no ambient-runtime
/// constructor, since a C caller has no Tokio runtime to hand over).
///
/// The reactor's threads block every asynchronous signal (R12). The reactor
/// shuts down in the background once the context and everything made from it
/// are dropped (R13).
///
/// Fails with `-WEIDA_HTTP_ERUNTIME` when `worker_threads` is 0 or the OS
/// refuses the threads.
///
/// # Safety
///
/// `out` is NULL or writable. Release the result with
/// `weida_http_context_drop`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_context_owned(
    worker_threads: u64,
    out: *mut *mut weida_http_context,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        let reactor = Reactor::owned(count(worker_threads), "weida-http")
            .map_err(|e| fail(weida_http_rs::Error::from(e)))?;
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, into_handle(weida_http_context { reactor })) };
        Ok(0)
    })
}

/// Releases the caller's reference to a context. The reactor lives on while
/// anything made from it does (R13). NULL does nothing.
///
/// # Safety
///
/// `ctx` is NULL or a live context, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_context_drop(ctx: *mut weida_http_context) {
    // SAFETY: forwarded from this function's contract.
    guard_void(|| drop(unsafe { release(ctx) }));
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::WEIDA_HTTP_ERUNTIME;
    use crate::machinery::WEIDA_HTTP_EINVAL;

    #[test]
    fn a_context_needs_a_worker_and_an_out_parameter() {
        let mut ctx = std::ptr::null_mut();
        // SAFETY: a writable out-parameter, or NULL on purpose.
        unsafe {
            assert_eq!(weida_http_context_owned(0, &mut ctx), -WEIDA_HTTP_ERUNTIME);
            assert!(ctx.is_null());
            assert_eq!(
                weida_http_context_owned(1, std::ptr::null_mut()),
                -WEIDA_HTTP_EINVAL
            );
            assert_eq!(weida_http_context_owned(1, &mut ctx), 0);
            weida_http_context_drop(ctx);
            weida_http_context_drop(std::ptr::null_mut());
        }
    }
}
