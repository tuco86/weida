//! The context: the reactor every socket of it runs on, the `inproc://`
//! namespace and the socket ceiling (docs/c/nng.md, "The context"; R12,
//! R13).

use std::ffi::c_int;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use weida_c_core::value::{Builder, count, create, ms, update};
use weida_c_core::{
    AsOp, Reactor, borrow, guard, guard_or, guard_void, into_handle, op_wait, out_ptr, release,
    write_out,
};
use weida_nng_rs::{Closed, Context, ContextConfig, Error};

use crate::error::{Nng, fail};
use crate::op::{Op, op_drop, op_fd};

/// `ContextConfig` as a builder: the socket ceiling, the reactor's workers
/// and the close budget. NULL stands for the default wherever a function
/// takes one (R7).
pub struct weida_nng_context_config {
    cell: Mutex<ContextConfig>,
}

impl Builder for weida_nng_context_config {
    type Value = ContextConfig;
    fn cell(&self) -> &Mutex<ContextConfig> {
        &self.cell
    }
}

/// Creates a configuration with the defaults of `ContextConfig::default`:
/// 1023 sockets, one worker thread, a close budget of one second. Release
/// it with `weida_nng_context_config_drop`.
///
/// # Safety
///
/// `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_context_config_new(
    out: *mut *mut weida_nng_context_config,
) -> c_int {
    create(
        out,
        weida_nng_context_config {
            cell: Mutex::new(ContextConfig::default()),
        },
    )
}

/// `ContextConfig::max_sockets`: sockets one context may hold at once. 0 is
/// refused where the context is made (`-WEIDA_NNG_EINVALID_VALUE`).
///
/// # Safety
///
/// `c` is NULL or a live configuration.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_context_config_set_max_sockets(
    c: *const weida_nng_context_config,
    max_sockets: u64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(c, |c| c.max_sockets = count(max_sockets)) }
}

/// `ContextConfig::worker_threads`: the workers of the reactor
/// `weida_nng_context_owned_with` creates. 0 is refused where the context is
/// made (`-WEIDA_NNG_EINVALID_VALUE`).
///
/// # Safety
///
/// `c` is NULL or a live configuration.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_context_config_set_worker_threads(
    c: *const weida_nng_context_config,
    worker_threads: u64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(c, |c| c.worker_threads = count(worker_threads)) }
}

/// `ContextConfig::close_budget`, in milliseconds: how long a shutdown waits
/// for the context's sockets to be dropped.
///
/// # Safety
///
/// `c` is NULL or a live configuration.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_context_config_set_close_budget_ms(
    c: *const weida_nng_context_config,
    close_budget_ms: u64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(c, |c| c.close_budget = ms(close_budget_ms)) }
}

/// Releases a configuration. NULL does nothing.
///
/// # Safety
///
/// `c` is NULL or a live configuration, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_context_config_drop(c: *mut weida_nng_context_config) {
    // SAFETY: forwarded from this function's contract.
    guard_void(|| drop(unsafe { release(c) }));
}

/// The reactor every socket of it runs on (`Context::owned`): the core's
/// reactor and the Rust library's context on it, which holds the
/// `inproc://` namespace and the socket ceiling. Everything made from it
/// holds the reactor too (R13).
pub struct weida_nng_context {
    pub(crate) context: Context,
    // Last, so that the reactor outlives what runs on it (R13).
    pub(crate) reactor: Reactor,
}

/// Creates a context with the default configuration whose reactor has
/// `worker_threads` workers (`Context::owned`; `Context::new` and
/// `Context::with_handle` have no counterpart, since a C caller has no Tokio
/// runtime to hand over).
///
/// The reactor's threads block every asynchronous signal (R12). The reactor
/// shuts down in the background once the context and everything made from
/// it are dropped (R13). The reactor is a multi-thread runtime whatever the
/// count, which the pipe-event queue's blocking bridge needs
/// (docs/c/nng.md, "The pipe-event queue").
///
/// Fails with `-WEIDA_NNG_EINVALID_VALUE` when `worker_threads` is 0 and
/// `-WEIDA_NNG_ENOFILES` when the OS refuses the threads.
///
/// # Safety
///
/// `out` is NULL or writable. Release the result with
/// `weida_nng_context_drop`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_context_owned(
    worker_threads: u64,
    out: *mut *mut weida_nng_context,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        let config = ContextConfig {
            worker_threads: count(worker_threads),
            ..ContextConfig::default()
        };
        let context = make(config)?;
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, into_handle(context)) };
        Ok(0)
    })
}

/// Creates a context from `config` (`Context::owned`); NULL is the default
/// configuration. Failures as `weida_nng_context_owned`, and
/// `-WEIDA_NNG_EINVALID_VALUE` for a `max_sockets` of 0.
///
/// # Safety
///
/// `config` is NULL or a live configuration; `out` is NULL or writable.
/// Release the result with `weida_nng_context_drop`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_context_owned_with(
    config: *const weida_nng_context_config,
    out: *mut *mut weida_nng_context,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let config = unsafe { weida_c_core::value::value_or_default(config) }?;
        let context = make(config)?;
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, into_handle(context)) };
        Ok(0)
    })
}

/// The core's reactor and the Rust library's context on it.
fn make(config: ContextConfig) -> Result<weida_nng_context, c_int> {
    if config.worker_threads == 0 {
        return Err(fail(Error::EINVAL(
            "ContextConfig::worker_threads must be at least 1".into(),
        )));
    }
    let reactor =
        Reactor::owned(config.worker_threads, "weida-nng").map_err(|e| fail(Error::from(e)))?;
    // `Context::new` takes the runtime it is entered in, and `reactor` keeps
    // that runtime alive for as long as the context handle or anything made
    // from it is.
    let context = {
        let _entered = reactor.exec().enter();
        Context::new(config).map_err(fail)?
    };
    Ok(weida_nng_context { context, reactor })
}

/// Sockets currently open on the context (`Context::socket_count`); 0 for
/// NULL.
///
/// # Safety
///
/// `ctx` is NULL or a live context.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_context_socket_count(ctx: *const weida_nng_context) -> usize {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || {
        unsafe { borrow(ctx) }.map_or(0, |c| c.context.socket_count())
    })
}

/// 1 once a shutdown has begun, so the context admits no new socket
/// (`Context::is_closed`); 0 otherwise or for NULL.
///
/// # Safety
///
/// `ctx` is NULL or a live context.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_context_is_closed(ctx: *const weida_nng_context) -> c_int {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || {
        unsafe { borrow(ctx) }.map_or(0, |c| c32(c.context.is_closed()))
    })
}

fn c32(flag: bool) -> c_int {
    c_int::from(flag)
}

/// The context's `ContextConfig::max_sockets` (`Context::config`); 0 for
/// NULL.
///
/// # Safety
///
/// `ctx` is NULL or a live context.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_context_max_sockets(ctx: *const weida_nng_context) -> usize {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || {
        unsafe { borrow(ctx) }.map_or(0, |c| c.context.config().max_sockets)
    })
}

/// The context's `ContextConfig::worker_threads` (`Context::config`); 0 for
/// NULL.
///
/// # Safety
///
/// `ctx` is NULL or a live context.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_context_worker_threads(ctx: *const weida_nng_context) -> usize {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || {
        unsafe { borrow(ctx) }.map_or(0, |c| c.context.config().worker_threads)
    })
}

/// The context's `ContextConfig::close_budget` in microseconds
/// (`Context::config`, R7); 0 for NULL.
///
/// # Safety
///
/// `ctx` is NULL or a live context.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_context_close_budget_us(ctx: *const weida_nng_context) -> u64 {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || {
        unsafe { borrow(ctx) }.map_or(0, |c| micros(c.context.config().close_budget))
    })
}

fn micros(d: Duration) -> u64 {
    u64::try_from(d.as_micros()).unwrap_or(u64::MAX)
}

/// The byte budget of an `inproc://` name in this context
/// (`Context::max_inproc_name_bytes`); 0 for NULL.
///
/// # Safety
///
/// `ctx` is NULL or a live context.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_context_max_inproc_name_bytes(
    ctx: *const weida_nng_context,
) -> usize {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || {
        unsafe { borrow(ctx) }.map_or(0, |c| c.context.max_inproc_name_bytes())
    })
}

/// The pending `Context::shutdown`.
pub struct weida_nng_context_shutdown_op {
    op: Arc<Op<Closed>>,
    _reactor: Reactor,
}

impl AsOp for weida_nng_context_shutdown_op {
    type Output = Closed;
    type Lib = Nng;
    fn op(&self) -> &Op<Closed> {
        &self.op
    }
}

/// Closes the context (`Context::shutdown`): it admits no further socket,
/// then waits, for at most the close budget, for its sockets to be dropped.
/// Consumes `ctx` on every return path (R6): drop nothing but the op
/// afterwards. Sockets that outlive the budget keep working until they are
/// dropped. Never blocks; the shutdown runs as the op written to `out`.
/// Release the op with `weida_nng_context_shutdown_op_drop`.
///
/// # Safety
///
/// `ctx` is NULL or a live context, consumed; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_context_shutdown(
    ctx: *mut weida_nng_context,
    out: *mut *mut weida_nng_context_shutdown_op,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract; the reference
        // is the caller's, given back whatever happens next.
        let ctx = unsafe { release(ctx) }.ok_or_else(weida_c_core::null_arg)?;
        let out = out_ptr(out)?;
        let reactor = ctx.reactor.clone();
        let context = ctx.context.clone();
        let op = Op::start(reactor.exec(), async move { Ok(context.shutdown().await) });
        // SAFETY: `out` passed `out_ptr`.
        unsafe {
            write_out(
                out,
                into_handle(weida_nng_context_shutdown_op {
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
pub unsafe extern "C" fn weida_nng_context_shutdown_op_fd(
    op: *const weida_nng_context_shutdown_op,
    out: *mut i64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_fd(op, out) }
}

/// Waits up to `timeout_ms` (R4) for the shutdown and writes how many sockets
/// were still open when the close budget ran out (`Closed::outstanding`):
/// 0 means the context is fully closed; anything else is a number to log,
/// not an error.
///
/// # Safety
///
/// `op` is NULL or a live shutdown op; `out_outstanding` is NULL or
/// writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_context_shutdown_op_wait(
    op: *const weida_nng_context_shutdown_op,
    timeout_ms: i64,
    out_outstanding: *mut usize,
) -> c_int {
    guard(|| {
        let out = out_ptr(out_outstanding)?;
        // SAFETY: forwarded from this function's contract.
        let closed = unsafe { op_wait(op, timeout_ms) }?;
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, closed.outstanding()) };
        Ok(0)
    })
}

/// Releases a shutdown op; one unfinished is aborted (the context is still
/// closed to new sockets). NULL does nothing.
///
/// # Safety
///
/// `op` is NULL or a live shutdown op, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_context_shutdown_op_drop(
    op: *mut weida_nng_context_shutdown_op,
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
pub unsafe extern "C" fn weida_nng_context_drop(ctx: *mut weida_nng_context) {
    // SAFETY: forwarded from this function's contract.
    guard_void(|| drop(unsafe { release(ctx) }));
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::WEIDA_NNG_EINVALID_VALUE;
    use crate::machinery::WEIDA_NNG_EINVAL;
    use std::ptr::{null, null_mut};

    #[test]
    fn a_context_needs_a_worker_a_socket_and_an_out_parameter() {
        let mut ctx = null_mut();
        // SAFETY: a writable out-parameter, or NULL on purpose.
        unsafe {
            assert_eq!(
                weida_nng_context_owned(0, &mut ctx),
                -WEIDA_NNG_EINVALID_VALUE
            );
            assert!(ctx.is_null());
            assert_eq!(weida_nng_context_owned(1, null_mut()), -WEIDA_NNG_EINVAL);
            assert_eq!(weida_nng_context_owned(1, &mut ctx), 0);
            assert_eq!(weida_nng_context_max_sockets(ctx), 1023);
            assert_eq!(weida_nng_context_worker_threads(ctx), 1);
            assert_eq!(weida_nng_context_socket_count(ctx), 0);
            assert_eq!(weida_nng_context_is_closed(ctx), 0);
            assert_eq!(weida_nng_context_close_budget_us(ctx), 1_000_000);
            assert_eq!(weida_nng_context_max_inproc_name_bytes(ctx), 119);
            weida_nng_context_drop(ctx);
            weida_nng_context_drop(null_mut());
        }
    }

    #[test]
    fn every_config_setter_lands_on_its_field() {
        let mut config = null_mut();
        let mut ctx = null_mut();
        // SAFETY: writable out-parameters and live handles throughout.
        unsafe {
            assert_eq!(weida_nng_context_config_new(&mut config), 0);
            assert_eq!(weida_nng_context_config_set_max_sockets(config, 7), 0);
            assert_eq!(weida_nng_context_config_set_worker_threads(config, 2), 0);
            assert_eq!(weida_nng_context_config_set_close_budget_ms(config, 250), 0);
            let value = borrow(config).expect("live").get();
            assert_eq!(value.max_sockets, 7);
            assert_eq!(value.worker_threads, 2);
            assert_eq!(value.close_budget, Duration::from_millis(250));
            assert_eq!(weida_nng_context_owned_with(config, &mut ctx), 0);
            assert_eq!(weida_nng_context_max_sockets(ctx), 7);
            assert_eq!(weida_nng_context_worker_threads(ctx), 2);
            assert_eq!(weida_nng_context_close_budget_us(ctx), 250_000);
            weida_nng_context_drop(ctx);

            assert_eq!(weida_nng_context_config_set_max_sockets(config, 0), 0);
            assert_eq!(
                weida_nng_context_owned_with(config, &mut ctx),
                -WEIDA_NNG_EINVALID_VALUE
            );
            weida_nng_context_config_drop(config);
            assert_eq!(weida_nng_context_owned_with(null(), &mut ctx), 0);
            assert_eq!(weida_nng_context_max_sockets(ctx), 1023);
            weida_nng_context_drop(ctx);
            assert_eq!(
                weida_nng_context_config_set_max_sockets(null(), 1),
                -WEIDA_NNG_EINVAL
            );
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_shutdown_consumes_the_context_and_reports_what_is_left() {
        let mut ctx = null_mut();
        let mut op = null_mut();
        let mut outstanding = 99;
        // SAFETY: writable out-parameters and live handles throughout.
        unsafe {
            assert_eq!(weida_nng_context_owned(1, &mut ctx), 0);
            assert_eq!(weida_nng_context_shutdown(ctx, &mut op), 0);
            weida_testkit::until("the shutdown", std::time::Duration::from_secs(5), || {
                weida_nng_context_shutdown_op_wait(op, 0, &mut outstanding) == 0
            })
            .await;
            assert_eq!(outstanding, 0, "no socket was open");
            assert_eq!(
                weida_nng_context_shutdown_op_wait(op, 0, &mut outstanding),
                -crate::machinery::WEIDA_NNG_ECLOSED,
                "the result is taken once"
            );
            weida_nng_context_shutdown_op_drop(op);
            assert_eq!(
                weida_nng_context_shutdown(null_mut(), &mut op),
                -WEIDA_NNG_EINVAL
            );
        }
    }
}
