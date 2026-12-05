//! The context: the reactor every socket of it runs on, the `inproc://`
//! namespace and the socket ceiling (docs/c/zmq.md, "The context"; R12, R13).

use std::ffi::c_int;
use std::sync::{Arc, Mutex};

use weida_c_core::value::{Builder, count, create, ms, update, value_or_default};
use weida_c_core::{
    AsOp, Reactor, borrow, guard, guard_or, guard_void, into_handle, null_arg, out_ptr, release,
    write_out,
};
use weida_zmq_rs::{Context, ContextConfig, Error};

use crate::error::{Zmq, fail};
use crate::op::{Op, op_drop, op_fd};

/// The configuration of a context (`ContextConfig`): a value under a mutex
/// with one setter per field (R7). `weida_zmq_context_owned` takes a copy, so
/// the builder may be changed or dropped afterwards and used again; NULL
/// stands for the defaults.
pub struct weida_zmq_context_config {
    cell: Mutex<ContextConfig>,
}

impl Builder for weida_zmq_context_config {
    type Value = ContextConfig;
    fn cell(&self) -> &Mutex<ContextConfig> {
        &self.cell
    }
}

/// Makes the default configuration: `ZMQ_MAX_SOCKETS` 1023, one worker
/// thread, a close budget of one second.
///
/// # Safety
///
/// `out` is NULL or writable. Release the result with
/// `weida_zmq_context_config_drop`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_context_config_new(
    out: *mut *mut weida_zmq_context_config,
) -> c_int {
    create(
        out,
        weida_zmq_context_config {
            cell: Mutex::new(ContextConfig::default()),
        },
    )
}

/// `ContextConfig::max_sockets`: sockets the context may hold at once
/// (`ZMQ_MAX_SOCKETS`). 0 is refused where the context is made
/// (`-WEIDA_ZMQ_EINVALID_VALUE`).
///
/// # Safety
///
/// `c` is NULL or a live configuration.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_context_config_set_max_sockets(
    c: *const weida_zmq_context_config,
    max_sockets: u64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(c, |v| v.max_sockets = count(max_sockets)) }
}

/// `ContextConfig::worker_threads`: the workers of the reactor the context
/// owns, which replace `ZMQ_IO_THREADS`. 0 is refused where the context is
/// made (`-WEIDA_ZMQ_EINVALID_VALUE`).
///
/// # Safety
///
/// `c` is NULL or a live configuration.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_context_config_set_worker_threads(
    c: *const weida_zmq_context_config,
    worker_threads: u64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(c, |v| v.worker_threads = count(worker_threads)) }
}

/// `ContextConfig::close_budget`: how long the context's shutdown waits for
/// its sockets to be dropped, in milliseconds. libzmq's `ZMQ_LINGER` is
/// infinite by default; this budget is finite on purpose.
///
/// # Safety
///
/// `c` is NULL or a live configuration.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_context_config_set_close_budget_ms(
    c: *const weida_zmq_context_config,
    close_budget_ms: u64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(c, |v| v.close_budget = ms(close_budget_ms)) }
}

/// Releases a configuration. NULL does nothing.
///
/// # Safety
///
/// `c` is NULL or a live configuration, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_context_config_drop(c: *mut weida_zmq_context_config) {
    // SAFETY: forwarded from this function's contract.
    guard_void(|| drop(unsafe { release(c) }));
}

/// The reactor every socket of it runs on (`Context::owned`): the core's
/// reactor and the Rust library's context on it. Everything made from it
/// holds the reactor too (R13).
pub struct weida_zmq_context {
    pub(crate) reactor: Reactor,
    pub(crate) context: Context,
}

/// Creates a context that owns a reactor of `config`'s `worker_threads`
/// workers (`Context::owned`; `Context::new` and `Context::with_handle` have
/// no counterpart, since a C caller has no Tokio runtime to borrow or hand
/// over). NULL `config` is the defaults.
///
/// The reactor's threads block every asynchronous signal (R12). The reactor
/// shuts down in the background once the context and everything made from it
/// are dropped (R13).
///
/// Fails with `-WEIDA_ZMQ_EINVALID_VALUE` for 0 sockets or 0 workers and
/// with `-WEIDA_ZMQ_EMTHREAD` when the OS refuses the threads.
///
/// # Safety
///
/// `config` is NULL or a live configuration; `out` is NULL or writable.
/// Release the result with `weida_zmq_context_drop`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_context_owned(
    config: *const weida_zmq_context_config,
    out: *mut *mut weida_zmq_context,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let config = unsafe { value_or_default(config) }?;
        if config.worker_threads == 0 {
            return Err(fail(Error::EINVAL(
                "ContextConfig::worker_threads must be at least 1".into(),
            )));
        }
        let reactor =
            Reactor::owned(config.worker_threads, "weida-zmq").map_err(|e| fail(Error::from(e)))?;
        // The Rust library's context on the reactor just made: `Context::new`
        // takes the runtime it is entered in, and `reactor` keeps that
        // runtime alive for as long as the context handle or anything made
        // from it is.
        let context = {
            let _entered = reactor.exec().enter();
            Context::new(config).map_err(fail)?
        };
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, into_handle(weida_zmq_context { reactor, context })) };
        Ok(0)
    })
}

/// Makes another handle to the same context: the same reactor, the same
/// `inproc://` namespace and the same socket ceiling (`Context` and the
/// core's `Reactor` are reference counted, so this copies two references).
/// Shutting one handle down (it is consumed, R6) terminates the context for
/// every handle, and the others stay usable for what still works: the
/// getters, and a shutdown that reports the sockets still open. A binding
/// whose `Context` object may be shut down more than once, or read after a
/// shutdown, hands `weida_zmq_context_shutdown` a clone each time.
///
/// # Safety
///
/// `ctx` is NULL or a live context; `out` is NULL or writable. Release the
/// result with `weida_zmq_context_drop`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_context_clone(
    ctx: *const weida_zmq_context,
    out: *mut *mut weida_zmq_context,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let ctx = unsafe { borrow(ctx) }?;
        let copy = weida_zmq_context {
            reactor: ctx.reactor.clone(),
            context: ctx.context.clone(),
        };
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, into_handle(copy)) };
        Ok(0)
    })
}

/// `Context::config().max_sockets`: sockets the context may hold at once.
/// 0 for NULL.
///
/// # Safety
///
/// `ctx` is NULL or a live context.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_context_max_sockets(ctx: *const weida_zmq_context) -> u64 {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || {
        unsafe { borrow(ctx) }.map_or(0, |c| c.context.config().max_sockets as u64)
    })
}

/// `Context::config().worker_threads`. 0 for NULL.
///
/// # Safety
///
/// `ctx` is NULL or a live context.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_context_worker_threads(ctx: *const weida_zmq_context) -> u64 {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || {
        unsafe { borrow(ctx) }.map_or(0, |c| c.context.config().worker_threads as u64)
    })
}

/// `Context::config().close_budget`, in milliseconds (saturating). 0 for
/// NULL.
///
/// # Safety
///
/// `ctx` is NULL or a live context.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_context_close_budget_ms(ctx: *const weida_zmq_context) -> u64 {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || {
        unsafe { borrow(ctx) }.map_or(0, |c| {
            u64::try_from(c.context.config().close_budget.as_millis()).unwrap_or(u64::MAX)
        })
    })
}

/// `Context::socket_count`: sockets currently open on this context. 0 for
/// NULL.
///
/// # Safety
///
/// `ctx` is NULL or a live context.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_context_socket_count(ctx: *const weida_zmq_context) -> u64 {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || {
        unsafe { borrow(ctx) }.map_or(0, |c| c.context.socket_count() as u64)
    })
}

/// `Context::is_terminated`: 1 once `weida_zmq_context_shutdown` has begun,
/// 0 otherwise and for NULL.
///
/// # Safety
///
/// `ctx` is NULL or a live context.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_context_is_terminated(ctx: *const weida_zmq_context) -> c_int {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || {
        unsafe { borrow(ctx) }.map_or(0, |c| c_int::from(c.context.is_terminated()))
    })
}

/// The pending `Context::shutdown`.
pub struct weida_zmq_context_shutdown_op {
    op: Arc<Op<usize>>,
    _reactor: Reactor,
}

impl AsOp for weida_zmq_context_shutdown_op {
    type Output = usize;
    type Lib = Zmq;
    fn op(&self) -> &Op<usize> {
        &self.op
    }
}

/// Terminates the context (`Context::shutdown`, R6: **consumes** `ctx`): it
/// admits no further socket (a new one fails with `-WEIDA_ZMQ_ETERM`), then
/// waits, for at most the close budget, for the sockets it still holds to be
/// dropped. This is `zmq_ctx_term` with a bound. Sockets that outlive the
/// budget are not broken: they keep working until they are dropped, and
/// every operation on them reports `WEIDA_ZMQ_ETERM`.
///
/// Never blocks; the shutdown runs as the op written to `out`. Release the
/// op with `weida_zmq_context_shutdown_op_drop`.
///
/// # Safety
///
/// `ctx` is NULL or a live context, consumed on every return path; `out` is
/// NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_context_shutdown(
    ctx: *mut weida_zmq_context,
    out: *mut *mut weida_zmq_context_shutdown_op,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    let taken = unsafe { release(ctx) };
    guard(|| {
        let out = out_ptr(out)?;
        let ctx = taken.ok_or_else(null_arg)?;
        let (reactor, context) = (ctx.reactor.clone(), ctx.context.clone());
        drop(ctx);
        let op = Op::start(reactor.exec(), async move {
            Ok(context.shutdown().await.outstanding())
        });
        // SAFETY: `out` passed `out_ptr`.
        unsafe {
            write_out(
                out,
                into_handle(weida_zmq_context_shutdown_op {
                    op,
                    _reactor: reactor,
                }),
            );
        }
        Ok(0)
    })
}

/// The readiness descriptor of a shutdown op.
///
/// # Safety
///
/// `op` is NULL or a live shutdown op; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_context_shutdown_op_fd(
    op: *const weida_zmq_context_shutdown_op,
    out: *mut i64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_fd(op, out) }
}

/// Waits up to `timeout_ms` (R4) for the shutdown and writes
/// `Terminated::outstanding` to `out_outstanding`: how many sockets were
/// still open when the budget ran out, 0 for a clean shutdown. A number to
/// log or retry against, not a failure.
///
/// # Safety
///
/// `op` is NULL or a live shutdown op; `out_outstanding` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_context_shutdown_op_wait(
    op: *const weida_zmq_context_shutdown_op,
    timeout_ms: i64,
    out_outstanding: *mut u64,
) -> c_int {
    guard(|| {
        let out = out_ptr(out_outstanding)?;
        // SAFETY: forwarded from this function's contract.
        let outstanding = unsafe { weida_c_core::op_wait(op, timeout_ms) }?;
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, outstanding as u64) };
        Ok(0)
    })
}

/// Releases a shutdown op; one unfinished is aborted. NULL does nothing.
///
/// # Safety
///
/// `op` is NULL or a live shutdown op, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_context_shutdown_op_drop(
    op: *mut weida_zmq_context_shutdown_op,
) {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_drop(op) }
}

/// Releases the caller's reference to a context. The reactor lives on while
/// anything made from it does (R13). NULL does nothing.
///
/// # Safety
///
/// `ctx` is NULL or a live context, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_context_drop(ctx: *mut weida_zmq_context) {
    // SAFETY: forwarded from this function's contract.
    guard_void(|| drop(unsafe { release(ctx) }));
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::WEIDA_ZMQ_EINVALID_VALUE;
    use crate::machinery::WEIDA_ZMQ_EINVAL;
    use crate::values::{WEIDA_ZMQ_DEFAULT_CLOSE_BUDGET_MS, WEIDA_ZMQ_DEFAULT_MAX_SOCKETS};
    use std::ptr::{null, null_mut};

    fn config() -> *mut weida_zmq_context_config {
        let mut c = null_mut();
        // SAFETY: a writable out-parameter.
        assert_eq!(unsafe { weida_zmq_context_config_new(&mut c) }, 0);
        c
    }

    #[test]
    fn the_defaults_are_the_rust_librarys_and_every_setter_lands() {
        // SAFETY: live handles, writable out-parameters, NULL on purpose.
        unsafe {
            let mut ctx = null_mut();
            assert_eq!(weida_zmq_context_owned(null(), &mut ctx), 0);
            assert_eq!(
                weida_zmq_context_max_sockets(ctx),
                WEIDA_ZMQ_DEFAULT_MAX_SOCKETS
            );
            assert_eq!(weida_zmq_context_worker_threads(ctx), 1);
            assert_eq!(
                weida_zmq_context_close_budget_ms(ctx),
                WEIDA_ZMQ_DEFAULT_CLOSE_BUDGET_MS
            );
            assert_eq!(weida_zmq_context_socket_count(ctx), 0);
            assert_eq!(weida_zmq_context_is_terminated(ctx), 0);
            weida_zmq_context_drop(ctx);

            let c = config();
            assert_eq!(weida_zmq_context_config_set_max_sockets(c, 7), 0);
            assert_eq!(weida_zmq_context_config_set_worker_threads(c, 2), 0);
            assert_eq!(weida_zmq_context_config_set_close_budget_ms(c, 250), 0);
            assert_eq!(weida_zmq_context_owned(c, &mut ctx), 0);
            assert_eq!(weida_zmq_context_max_sockets(ctx), 7);
            assert_eq!(weida_zmq_context_worker_threads(ctx), 2);
            assert_eq!(weida_zmq_context_close_budget_ms(ctx), 250);
            weida_zmq_context_drop(ctx);
            weida_zmq_context_config_drop(c);
        }
    }

    #[test]
    fn a_clone_is_the_same_context_and_survives_the_shutdown_of_another() {
        // SAFETY: live handles, writable out-parameters, NULL on purpose.
        unsafe {
            let mut ctx = null_mut();
            assert_eq!(weida_zmq_context_owned(null(), &mut ctx), 0);
            let mut copy = null_mut();
            assert_eq!(weida_zmq_context_clone(ctx, &mut copy), 0);
            assert_eq!(
                weida_zmq_context_max_sockets(copy),
                weida_zmq_context_max_sockets(ctx)
            );
            assert_eq!(weida_zmq_context_is_terminated(ctx), 0);

            let mut op = null_mut();
            assert_eq!(weida_zmq_context_shutdown(copy, &mut op), 0);
            let mut outstanding = 99;
            assert_eq!(
                weida_zmq_context_shutdown_op_wait(op, -1, &mut outstanding),
                0
            );
            assert_eq!(outstanding, 0);
            weida_zmq_context_shutdown_op_drop(op);
            assert_eq!(
                weida_zmq_context_is_terminated(ctx),
                1,
                "the shutdown of a clone is the context's"
            );
            assert_eq!(
                weida_zmq_context_max_sockets(ctx),
                WEIDA_ZMQ_DEFAULT_MAX_SOCKETS
            );
            assert_eq!(
                weida_zmq_context_clone(null(), &mut copy),
                -WEIDA_ZMQ_EINVAL
            );
            assert_eq!(weida_zmq_context_clone(ctx, null_mut()), -WEIDA_ZMQ_EINVAL);
            weida_zmq_context_drop(ctx);
        }
    }

    #[test]
    fn a_context_needs_a_socket_a_worker_and_an_out_parameter() {
        // SAFETY: live handles, a writable out-parameter, or NULL on purpose.
        unsafe {
            let c = config();
            let mut ctx = null_mut();
            assert_eq!(weida_zmq_context_config_set_max_sockets(c, 0), 0);
            assert_eq!(
                weida_zmq_context_owned(c, &mut ctx),
                -WEIDA_ZMQ_EINVALID_VALUE,
                "the library's own refusal, not the ABI's"
            );
            assert!(ctx.is_null());
            assert_eq!(weida_zmq_context_config_set_max_sockets(c, 1), 0);
            assert_eq!(weida_zmq_context_config_set_worker_threads(c, 0), 0);
            assert_eq!(
                weida_zmq_context_owned(c, &mut ctx),
                -WEIDA_ZMQ_EINVALID_VALUE
            );
            assert_eq!(
                weida_zmq_context_owned(null(), null_mut()),
                -WEIDA_ZMQ_EINVAL
            );
            assert_eq!(
                weida_zmq_context_config_set_max_sockets(null(), 1),
                -WEIDA_ZMQ_EINVAL
            );
            weida_zmq_context_config_drop(c);
            weida_zmq_context_config_drop(null_mut());
            weida_zmq_context_drop(null_mut());
            assert_eq!(weida_zmq_context_max_sockets(null()), 0);
        }
    }

    #[test]
    fn shutdown_without_a_context_or_an_out_parameter_is_refused() {
        // SAFETY: NULL on purpose, and a live context for the out-parameter
        // check, which consumes it all the same (R6).
        unsafe {
            let mut op = null_mut();
            assert_eq!(
                weida_zmq_context_shutdown(null_mut(), &mut op),
                -WEIDA_ZMQ_EINVAL
            );
            let mut ctx = null_mut();
            assert_eq!(weida_zmq_context_owned(null(), &mut ctx), 0);
            assert_eq!(
                weida_zmq_context_shutdown(ctx, null_mut()),
                -WEIDA_ZMQ_EINVAL
            );
            assert!(op.is_null());
        }
    }
}
