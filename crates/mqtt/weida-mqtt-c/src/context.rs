//! The context: the reactor every client of it runs on (docs/c/mqtt.md,
//! "The context"; R12, R13).

use std::ffi::c_int;

use weida_c_core::{Reactor, guard, guard_void, into_handle, out_ptr, release, write_out};

use crate::error::fail;
use weida_c_core::value::count;
use weida_mqtt_rs::Context;

/// The reactor every client of it runs on (`Context::owned`): the core's
/// reactor and the Rust library's context on it. Everything made from it
/// holds the reactor too (R13).
pub struct weida_mqtt_context {
    pub(crate) reactor: Reactor,
    pub(crate) context: Context,
}

/// Creates a context that owns a reactor of `worker_threads` workers
/// (`Context::owned`; `Context::new` and `Context::with_handle` have no
/// counterpart, since a C caller has no Tokio runtime to hand over).
///
/// The reactor's threads block every asynchronous signal (R12). The reactor
/// shuts down in the background once the context and everything made from it
/// are dropped (R13). The reactor is a multi-thread runtime whatever the
/// count, which the authentication queue's blocking bridge needs
/// (docs/c/mqtt.md, "The authentication queue").
///
/// Fails with `-WEIDA_MQTT_ERUNTIME` when `worker_threads` is 0 or the OS
/// refuses the threads.
///
/// # Safety
///
/// `out` is NULL or writable. Release the result with
/// `weida_mqtt_context_drop`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_context_owned(
    worker_threads: u64,
    out: *mut *mut weida_mqtt_context,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        let reactor = Reactor::owned(count(worker_threads), "weida-mqtt")
            .map_err(|e| fail(weida_mqtt_rs::Error::from(e)))?;
        // The Rust library's context on the reactor just made: `Context::new`
        // takes the runtime it is entered in, and `reactor` keeps that
        // runtime alive for as long as the context handle or anything made
        // from it is.
        let context = {
            let _entered = reactor.exec().enter();
            Context::new().map_err(fail)?
        };
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, into_handle(weida_mqtt_context { reactor, context })) };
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
pub unsafe extern "C" fn weida_mqtt_context_drop(ctx: *mut weida_mqtt_context) {
    // SAFETY: forwarded from this function's contract.
    guard_void(|| drop(unsafe { release(ctx) }));
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::WEIDA_MQTT_ERUNTIME;
    use crate::machinery::WEIDA_MQTT_EINVAL;

    #[test]
    fn a_context_needs_a_worker_and_an_out_parameter() {
        let mut ctx = std::ptr::null_mut();
        // SAFETY: a writable out-parameter, or NULL on purpose.
        unsafe {
            assert_eq!(weida_mqtt_context_owned(0, &mut ctx), -WEIDA_MQTT_ERUNTIME);
            assert!(ctx.is_null());
            assert_eq!(
                weida_mqtt_context_owned(1, std::ptr::null_mut()),
                -WEIDA_MQTT_EINVAL
            );
            assert_eq!(weida_mqtt_context_owned(1, &mut ctx), 0);
            weida_mqtt_context_drop(ctx);
            weida_mqtt_context_drop(std::ptr::null_mut());
        }
    }
}
