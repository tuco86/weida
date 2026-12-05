//! The context base: the reactor every protocol library's `<p>_context`
//! wraps (R12, docs/c/implementing.md).

use std::sync::Arc;

use weida_core::Error;
use weida_runtime::{Exec, OwnedReactor};

/// An executor, and the reactor behind it when this value created it.
///
/// Cloning is a handle clone; an owned reactor dies with the last clone, so
/// a context holds one beside every handle it hands out. Contexts are
/// multi-thread runtimes (`Exec::owned` builds one), which the request
/// queue's blocking bridge requires ([`crate::request`]).
#[derive(Clone)]
pub struct Reactor {
    exec: Exec,
    /// Kept alive for as long as any clone of this value is, and dropped
    /// last.
    _owned: Option<Arc<OwnedReactor>>,
}

impl Reactor {
    /// A reactor with `worker_threads` workers named `thread_name`, owned
    /// by the returned value.
    ///
    /// # Errors
    ///
    /// `Error::Runtime` for `worker_threads` of 0, `Error::Io` when the OS
    /// refuses the threads.
    pub fn owned(worker_threads: usize, thread_name: &str) -> Result<Reactor, Error> {
        let (exec, reactor) = Exec::owned(worker_threads, thread_name)?;
        Ok(Reactor {
            exec,
            _owned: Some(Arc::new(reactor)),
        })
    }

    /// A reactor on somebody else's executor: the door to sharing weida's
    /// reactor inside `libweida_full` later (README §2 rule 5). No library
    /// uses it yet.
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) fn from_exec(exec: Exec) -> Reactor {
        Reactor { exec, _owned: None }
    }

    /// The executor operations are spawned on.
    #[must_use]
    pub fn exec(&self) -> &Exec {
        &self.exec
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_owned_reactor_needs_a_worker() {
        assert!(matches!(Reactor::owned(0, "test"), Err(Error::Runtime(_))));
    }

    #[test]
    fn a_reactor_on_an_existing_executor_owns_nothing() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .expect("a current-thread runtime");
        let reactor = Reactor::from_exec(Exec::from_handle(runtime.handle().clone()));
        assert!(reactor._owned.is_none());
        let _ = reactor.exec();
    }

    #[test]
    fn clones_share_one_owned_reactor() {
        let reactor = Reactor::owned(1, "test").expect("one worker");
        let clone = reactor.clone();
        drop(reactor);
        let (tx, rx) = std::sync::mpsc::channel();
        clone
            .exec()
            .spawn(async move { tx.send(5).expect("the test waits") });
        assert_eq!(rx.recv().expect("the task runs"), 5);
    }
}
