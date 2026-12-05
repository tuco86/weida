//! A queue of notices the C side reads, some of which ask a question and
//! make the library wait for the answer: the pipe events of a socket
//! (docs/c/nng.md, "The pipe-event queue").
//!
//! `weida-c-core`'s request queue is the model, and it is not enough:
//! every item of that queue is a question, and the bridge blocks until it
//! is answered. A pipe has three events and only `AddPre` is a question;
//! `AddPost` and `RemPost` are told, and a reactor thread that waited for
//! the application to read them would stall every connection behind the
//! slowest reader. So this queue has `post` beside `ask`, and a capacity,
//! because a peer that opens and closes connections produces events the
//! application may never read, and nothing a remote peer does may grow a
//! queue without bound.
//!
//! A private module of this crate, written so that the director can hoist it
//! into `weida-c-core` if another library gains a callback of this shape.

use std::ffi::c_int;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::mpsc::{SyncSender, sync_channel};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::runtime::{Handle, RuntimeFlavor};
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel};
use weida_c_core::{Abi, ECLOSED, Tried, fail_abi};

/// One thing told to the C side, and the way to answer it when it is a
/// question.
pub(crate) struct Notice<Q, A> {
    query: Q,
    answer: Mutex<Option<SyncSender<A>>>,
    pending: Arc<AtomicUsize>,
}

impl<Q, A> Notice<Q, A> {
    pub(crate) fn query(&self) -> &Q {
        &self.query
    }

    /// Whether this notice is a question that has not been answered or
    /// refused.
    #[cfg(test)]
    pub(crate) fn waits(&self) -> bool {
        self.answer
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .is_some()
    }

    /// Answers a question once. `-ECLOSED` when it was answered or refused
    /// already, when it was never a question, or when it no longer waits:
    /// the bound expired or the library gave up.
    pub(crate) fn answer(&self, answer: A) -> Result<(), c_int> {
        let sender = self.answer.lock().unwrap_or_else(|e| e.into_inner()).take();
        let Some(sender) = sender else {
            return Err(fail_abi(
                ECLOSED,
                c"the notice is not a question, or was answered or refused already",
            ));
        };
        sender.send(answer).map_err(|_| {
            fail_abi(
                ECLOSED,
                c"the question no longer waits: its bound expired or its asker gave up",
            )
        })
    }
}

/// The C side of a queue: a try handle over what the bridge sent.
pub(crate) struct NoticeQueue<Q, A, L: Abi> {
    tried: Tried<UnboundedReceiver<Notice<Q, A>>, L>,
    bound: Arc<AtomicU64>,
    dropped: Arc<AtomicU64>,
}

/// The library's side of a queue. Cloning shares the queue.
pub(crate) struct NoticeBridge<Q, A> {
    sender: UnboundedSender<Notice<Q, A>>,
    bound: Arc<AtomicU64>,
    pending: Arc<AtomicUsize>,
    dropped: Arc<AtomicU64>,
    capacity: usize,
}

impl<Q, A> Clone for NoticeBridge<Q, A> {
    fn clone(&self) -> Self {
        NoticeBridge {
            sender: self.sender.clone(),
            bound: Arc::clone(&self.bound),
            pending: Arc::clone(&self.pending),
            dropped: Arc::clone(&self.dropped),
            capacity: self.capacity,
        }
    }
}

/// A queue and its bridge. `bound` is how long `ask` waits for an answer
/// before it refuses; `capacity` is how many notices may wait unread.
pub(crate) fn notice_queue<Q: Send + 'static, A: Send + 'static, L: Abi>(
    bound: Duration,
    capacity: usize,
) -> (NoticeQueue<Q, A, L>, NoticeBridge<Q, A>) {
    let (sender, receiver) = unbounded_channel();
    let bound = Arc::new(AtomicU64::new(millis(bound)));
    let dropped = Arc::new(AtomicU64::new(0));
    let queue = NoticeQueue {
        tried: Tried::new(receiver),
        bound: Arc::clone(&bound),
        dropped: Arc::clone(&dropped),
    };
    // A notice that arrives before the first `recv` still raises the
    // descriptor: the queue is empty here, so this poll only registers.
    let _ = queue.tried.arm(|receiver, cx| {
        let _ = receiver.poll_recv(cx);
    });
    (
        queue,
        NoticeBridge {
            sender,
            bound,
            pending: Arc::new(AtomicUsize::new(0)),
            dropped,
            capacity,
        },
    )
}

fn millis(bound: Duration) -> u64 {
    u64::try_from(bound.as_millis()).unwrap_or(u64::MAX)
}

impl<Q, A, L: Abi> NoticeQueue<Q, A, L> {
    /// The queue's readiness descriptor: readable when the next `recv` will
    /// not block.
    pub(crate) fn fd(&self) -> Result<i64, c_int> {
        self.tried.fd()
    }

    /// Takes the next notice, waiting up to `timeout_ms` (R4). `Ok(None)`
    /// once every bridge is gone and the queue is empty.
    pub(crate) fn recv(&self, timeout_ms: i64) -> Result<Option<Notice<Q, A>>, c_int> {
        let taken = self
            .tried
            .attempt(timeout_ms, |receiver, cx| receiver.poll_recv(cx))?;
        if let Some(notice) = &taken {
            notice.pending.fetch_sub(1, Ordering::AcqRel);
        }
        Ok(taken)
    }

    /// Sets the bound of every question asked from now on, in milliseconds.
    pub(crate) fn set_bound_ms(&self, ms: u64) {
        self.bound.store(ms, Ordering::Relaxed);
    }

    /// Notices that were told and not queued because the queue was full.
    pub(crate) fn dropped(&self) -> u64 {
        self.dropped.load(Ordering::Relaxed)
    }

    /// Ends the queue: a question still in it is refused, every later one is
    /// refused at once, and a wait on the queue returns `-ECLOSED`.
    pub(crate) fn close(&self) {
        drop(self.tried.close());
    }
}

impl<Q: Send + 'static, A: Send + 'static> NoticeBridge<Q, A> {
    fn enqueue(&self, query: Q, answer: Option<SyncSender<A>>) -> bool {
        if self.pending.fetch_add(1, Ordering::AcqRel) >= self.capacity {
            self.pending.fetch_sub(1, Ordering::AcqRel);
            self.dropped.fetch_add(1, Ordering::Relaxed);
            return false;
        }
        let notice = Notice {
            query,
            answer: Mutex::new(answer),
            pending: Arc::clone(&self.pending),
        };
        if self.sender.send(notice).is_err() {
            self.pending.fetch_sub(1, Ordering::AcqRel);
            return false;
        }
        true
    }

    /// Tells `query` and does not wait. `false` when it was not queued: the
    /// queue is full (counted) or ended.
    pub(crate) fn post(&self, query: Q) -> bool {
        self.enqueue(query, None)
    }

    /// Asks `query` and waits for the answer: `Some` when the caller
    /// answered, `None` when it refused, the bound expired, the queue is
    /// full or ended, or the runtime cannot park a thread (current-thread).
    ///
    /// Blocks the calling thread in `block_in_place`: call it from a reactor
    /// thread of a multi-thread runtime or from a plain thread.
    pub(crate) fn ask(&self, query: Q) -> Option<A> {
        if let Ok(handle) = Handle::try_current()
            && handle.runtime_flavor() == RuntimeFlavor::CurrentThread
        {
            return None;
        }
        let (answer, answered) = sync_channel(1);
        if !self.enqueue(query, Some(answer)) {
            return None;
        }
        let bound = Duration::from_millis(self.bound.load(Ordering::Relaxed));
        let wait = || answered.recv_timeout(bound).ok();
        if Handle::try_current().is_ok() {
            tokio::task::block_in_place(wait)
        } else {
            wait()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::Nng;
    use weida_c_core::EAGAIN;

    const WAIT: Duration = Duration::from_secs(5);
    const BOUND: Duration = Duration::from_secs(600);

    type Queue = NoticeQueue<u32, u32, Nng>;

    /// The next notice, once the sending task has queued it.
    async fn next(queue: &Queue) -> Notice<u32, u32> {
        let mut taken = None;
        weida_testkit::until("a notice is queued", WAIT, || {
            taken = queue.recv(0).ok().flatten();
            taken.is_some()
        })
        .await;
        taken.expect("until returned with a notice")
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_question_is_answered_once_and_a_told_notice_is_not_a_question() {
        let (queue, bridge) = notice_queue::<u32, u32, Nng>(BOUND, 8);
        assert!(bridge.post(1));
        let told = next(&queue).await;
        assert_eq!(*told.query(), 1);
        assert!(!told.waits());
        assert_eq!(told.answer(0), Err(-ECLOSED));

        let asker = bridge.clone();
        let asked = tokio::spawn(async move { asker.ask(20) });
        let question = next(&queue).await;
        assert!(question.waits());
        question.answer(22).expect("the question waits");
        assert_eq!(asked.await.expect("the task ends"), Some(22));
        assert_eq!(question.answer(23), Err(-ECLOSED), "answered once");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_dropped_question_refuses_its_asker() {
        let (queue, bridge) = notice_queue::<u32, u32, Nng>(BOUND, 8);
        let asked = tokio::spawn(async move { bridge.ask(1) });
        drop(next(&queue).await);
        assert_eq!(asked.await.expect("the task ends"), None);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_full_queue_drops_what_is_told_and_refuses_what_is_asked() {
        let (queue, bridge) = notice_queue::<u32, u32, Nng>(BOUND, 2);
        assert!(bridge.post(1));
        assert!(bridge.post(2));
        assert!(!bridge.post(3));
        assert_eq!(bridge.ask(4), None, "refused at once, nothing waits");
        assert_eq!(queue.dropped(), 2);
        // Taking one makes room for the next.
        assert_eq!(*next(&queue).await.query(), 1);
        assert!(bridge.post(5));
        assert_eq!(*next(&queue).await.query(), 2);
        assert_eq!(*next(&queue).await.query(), 5);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn closing_the_queue_refuses_what_waits_and_what_comes() {
        let (queue, bridge) = notice_queue::<u32, u32, Nng>(BOUND, 8);
        let asker = bridge.clone();
        let waiting = tokio::spawn(async move { asker.ask(1) });
        weida_testkit::until("the question is queued", WAIT, || {
            bridge.pending.load(Ordering::Acquire) == 1
        })
        .await;
        queue.close();
        assert_eq!(waiting.await.expect("the task ends"), None);
        assert_eq!(bridge.ask(2), None);
        assert!(!bridge.post(3));
        assert_eq!(queue.recv(0).err(), Some(-ECLOSED));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_empty_queue_gives_up_and_ends_with_its_bridges() {
        let (queue, bridge) = notice_queue::<u32, u32, Nng>(BOUND, 8);
        assert_eq!(queue.recv(0).err(), Some(-EAGAIN));
        drop(bridge);
        assert!(matches!(queue.recv(0), Ok(None)));
    }

    #[tokio::test]
    async fn a_current_thread_runtime_is_refused_instead_of_blocked() {
        let (_queue, bridge) = notice_queue::<u32, u32, Nng>(BOUND, 8);
        assert_eq!(bridge.ask(1), None);
    }

    mod io {
        use super::*;

        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn an_unanswered_question_is_refused_when_the_bound_expires() {
            let (queue, bridge) = notice_queue::<u32, u32, Nng>(Duration::from_millis(20), 8);
            let asked = tokio::spawn(async move { bridge.ask(1) });
            assert_eq!(asked.await.expect("the task ends"), None);

            // The question is still queued, but nobody waits for it any more.
            let notice = queue.recv(0).expect("queued").expect("a notice");
            assert_eq!(notice.answer(2), Err(-ECLOSED));
        }
    }
}
