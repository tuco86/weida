//! The one implementation behind every pending operation: work spawned on
//! the runtime's reactor, whose result is taken once (docs/c/README.md R3b,
//! R11).

use std::ffi::c_int;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use tokio::task::AbortHandle;
use weida_runtime::Exec;

use crate::error::{Abi, closed, fail, guard, guard_void};
use crate::handle::{borrow, out_ptr, release, write_out};
use crate::ready::{Signal, wait_readable};
use crate::try_handle::gave_up;

/// One spawned operation and the result it left.
pub struct Op<T, L: Abi> {
    result: Mutex<Option<Result<T, L::Error>>>,
    taken: AtomicBool,
    dropped: AtomicBool,
    signal: Arc<Signal>,
    task: Mutex<Option<AbortHandle>>,
}

/// Stores a result when the task ends without one: a runtime that shut down
/// drops its tasks, and a waiter must not wait for that forever.
struct Completion<T, L: Abi> {
    op: Arc<Op<T, L>>,
    done: bool,
}

impl<T, L: Abi> Completion<T, L> {
    fn complete(&mut self, result: Result<T, L::Error>) {
        self.done = true;
        *self.op.lock() = Some(result);
        self.op.signal.raise();
    }
}

impl<T, L: Abi> Drop for Completion<T, L> {
    fn drop(&mut self) {
        if !self.done {
            self.complete(Err(L::runtime_ended(
                "the operation ended without a result: its runtime shut down",
            )));
        }
    }
}

impl<T: Send + 'static, L: Abi> Op<T, L> {
    /// Spawns `work` on `exec`'s reactor; its result is stored and the
    /// op's descriptor raised when it ends.
    pub fn start(
        exec: &Exec,
        work: impl Future<Output = Result<T, L::Error>> + Send + 'static,
    ) -> Arc<Op<T, L>> {
        let op = Arc::new(Op {
            result: Mutex::new(None),
            taken: AtomicBool::new(false),
            dropped: AtomicBool::new(false),
            signal: Signal::new(),
            task: Mutex::new(None),
        });
        let mut completion = Completion {
            op: Arc::clone(&op),
            done: false,
        };
        let task = exec.spawn(async move {
            let result = work.await;
            completion.complete(result);
        });
        *op.task.lock().unwrap_or_else(|e| e.into_inner()) = Some(task.abort_handle());
        op
    }
}

impl<T, L: Abi> Op<T, L> {
    fn lock(&self) -> MutexGuard<'_, Option<Result<T, L::Error>>> {
        self.result.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// The readiness descriptor: readable exactly while a result waits.
    pub fn fd(&self) -> Result<i64, c_int> {
        self.signal.fd::<L>()
    }

    /// Takes the result, waiting up to `timeout_ms` (R4) for it.
    ///
    /// A failed operation records its error on the calling thread. Every
    /// call after the one that took the result returns `-ECLOSED`.
    pub fn wait(&self, timeout_ms: i64) -> Result<T, c_int> {
        let deadline = u64::try_from(timeout_ms)
            .ok()
            .filter(|ms| *ms > 0)
            .and_then(|ms| Instant::now().checked_add(Duration::from_millis(ms)));
        loop {
            if self.dropped.load(Ordering::Acquire) || self.taken.load(Ordering::Acquire) {
                return Err(closed());
            }
            if let Some(result) = self.lock().take() {
                self.taken.store(true, Ordering::Release);
                self.signal.clear();
                return result.map_err(fail::<L>);
            }
            let wait_ms = match (timeout_ms, deadline) {
                (0, _) => return Err(gave_up()),
                (ms, _) if ms < 0 => -1,
                (_, Some(deadline)) => {
                    let left = deadline.saturating_duration_since(Instant::now());
                    if left.is_zero() {
                        return Err(gave_up());
                    }
                    i64::try_from(left.as_millis().max(1)).unwrap_or(i64::MAX)
                }
                (_, None) => -1,
            };
            let fd = self.signal.fd::<L>()?;
            wait_readable::<L>(fd, wait_ms)?;
            // A wake that found no result is the op's own clear racing a
            // late raise; drain it before waiting again.
            if self.lock().is_none() {
                self.signal.clear();
            }
        }
    }

    /// Ends the op: an unfinished task is aborted, and every wait on it
    /// returns `-ECLOSED`.
    pub fn close(&self) {
        self.dropped.store(true, Ordering::Release);
        if let Some(task) = self.task.lock().unwrap_or_else(|e| e.into_inner()).take() {
            task.abort();
        }
        self.signal.raise();
    }

    #[cfg(test)]
    fn is_ready(&self) -> bool {
        self.signal.is_raised()
    }
}

/// An op handle: the shared shape of every `_op_fd`, `_op_wait` and
/// `_op_drop`.
pub trait AsOp {
    type Output;
    type Lib: Abi;
    fn op(&self) -> &Op<Self::Output, Self::Lib>;
}

/// `_op_fd`: writes the op's readiness descriptor to `out`.
///
/// # Safety
///
/// `h` is NULL or a live op handle of type `H`; `out` is NULL or writable.
pub unsafe fn op_fd<H: AsOp>(h: *const H, out: *mut i64) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let h = unsafe { borrow(h) }?;
        let fd = h.op().fd()?;
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, fd) };
        Ok(0)
    })
}

/// `_op_wait`: takes the op's result within `timeout_ms`.
///
/// # Safety
///
/// `h` is NULL or a live op handle of type `H`.
pub unsafe fn op_wait<H: AsOp>(h: *const H, timeout_ms: i64) -> Result<H::Output, c_int> {
    // SAFETY: forwarded from this function's contract.
    let h = unsafe { borrow(h) }?;
    h.op().wait(timeout_ms)
}

/// `_op_drop`: aborts an unfinished op and releases the caller's reference.
///
/// # Safety
///
/// `h` is NULL or a live op handle of type `H`, dropped at most once.
pub unsafe fn op_drop<H: AsOp>(h: *const H) {
    guard_void(|| {
        // SAFETY: forwarded from this function's contract.
        if let Some(h) = unsafe { release(h) } {
            h.op().close();
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::testing::{Failure, Test};
    use crate::error::{EAGAIN, ECLOSED, last_error_message};
    use tokio::sync::oneshot;

    const WAIT: Duration = Duration::from_secs(5);

    #[tokio::test(start_paused = true)]
    async fn an_op_hands_its_result_over_once() {
        let exec = Exec::current().expect("ambient runtime");
        let (tx, rx) = oneshot::channel::<u32>();
        let op = Op::<_, Test>::start(&exec, async move { rx.await.map_err(|_| Failure::Plain) });

        assert_eq!(op.wait(0).err(), Some(-EAGAIN));
        tx.send(9).expect("the op is waiting");
        weida_testkit::until("the op completes", WAIT, || op.is_ready()).await;
        assert_eq!(op.wait(0).ok(), Some(9));
        assert_eq!(op.wait(0).err(), Some(-ECLOSED));
    }

    #[test]
    fn an_op_whose_runtime_shut_down_fails_instead_of_waiting_forever() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .expect("a current-thread runtime");
        let exec = Exec::from_handle(runtime.handle().clone());
        let op = Op::<(), Test>::start(&exec, std::future::pending());
        drop(runtime);
        assert_eq!(op.wait(0).err(), Some(-7));
        // SAFETY: the message getter returns a string valid until the next failure.
        let text = unsafe { std::ffi::CStr::from_ptr(last_error_message()) };
        assert!(text.to_str().expect("UTF-8").contains("runtime shut down"));
    }

    #[tokio::test(start_paused = true)]
    async fn a_failed_op_records_its_error_on_the_waiting_thread() {
        let exec = Exec::current().expect("ambient runtime");
        let op = Op::<(), Test>::start(&exec, async { Err(Failure::Os(5)) });
        weida_testkit::until("the op completes", WAIT, || op.is_ready()).await;
        assert_eq!(op.wait(0).err(), Some(-5));
        let message = last_error_message();
        assert!(!message.is_null());
    }

    #[tokio::test(start_paused = true)]
    async fn closing_an_unfinished_op_aborts_its_task() {
        let exec = Exec::current().expect("ambient runtime");
        let (tx, rx) = oneshot::channel::<()>();
        let op = Op::<(), Test>::start(&exec, async move {
            let _held = tx;
            std::future::pending::<Result<(), Failure>>().await
        });
        tokio::task::yield_now().await;
        op.close();
        weida_testkit::within("the task is dropped", WAIT, rx)
            .await
            .expect_err("the aborted task drops its sender");
        assert_eq!(op.wait(0).err(), Some(-ECLOSED));
    }
}
