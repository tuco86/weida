//! The context: the reactor every connection of it runs on (docs/c/nats.md,
//! "The context"; R12, R13).

use std::ffi::c_int;

use weida_c_core::value::count;
use weida_c_core::{Reactor, guard, guard_void, into_handle, out_ptr, release, write_out};

use crate::error::fail;

/// The reactor every connection of it runs on: the core's reactor. The Rust
/// library has no context type of its own (`Connection::connect` takes an
/// `Exec`), so the handle is the `Reactor` itself. Everything made from it
/// holds the reactor too (R13).
pub struct weida_nats_context {
    pub(crate) reactor: Reactor,
}

/// Creates a context that owns a reactor of `worker_threads` workers (the
/// `Exec` every `Connection::connect` takes; an ambient `Exec::current` has
/// no counterpart, since a C caller has no Tokio runtime to hand over).
///
/// The reactor's threads block every asynchronous signal (R12). The reactor
/// shuts down in the background once the context and everything made from it
/// are dropped (R13). The reactor is a multi-thread runtime whatever the
/// count, which the nonce queue's blocking bridge needs
/// (docs/c/nats.md, "The nonce queue").
///
/// Fails with `-WEIDA_NATS_ERUNTIME` when `worker_threads` is 0 or the OS
/// refuses the threads.
///
/// # Safety
///
/// `out` is NULL or writable. Release the result with
/// `weida_nats_context_drop`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_context_owned(
    worker_threads: u64,
    out: *mut *mut weida_nats_context,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        let reactor = Reactor::owned(count(worker_threads), "weida-nats")
            .map_err(|e| fail(weida_nats_rs::Error::from(e)))?;
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, into_handle(weida_nats_context { reactor })) };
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
pub unsafe extern "C" fn weida_nats_context_drop(ctx: *mut weida_nats_context) {
    // SAFETY: forwarded from this function's contract.
    guard_void(|| drop(unsafe { release(ctx) }));
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::WEIDA_NATS_ERUNTIME;
    use crate::machinery::WEIDA_NATS_EINVAL;

    #[test]
    fn a_context_needs_a_worker_and_an_out_parameter() {
        let mut ctx = std::ptr::null_mut();
        // SAFETY: a writable out-parameter, or NULL on purpose.
        unsafe {
            assert_eq!(weida_nats_context_owned(0, &mut ctx), -WEIDA_NATS_ERUNTIME);
            assert!(ctx.is_null());
            assert_eq!(
                weida_nats_context_owned(1, std::ptr::null_mut()),
                -WEIDA_NATS_EINVAL
            );
            assert_eq!(weida_nats_context_owned(1, &mut ctx), 0);
            weida_nats_context_drop(ctx);
            weida_nats_context_drop(std::ptr::null_mut());
        }
    }
}
