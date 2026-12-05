//! Requests the caller of a C library answers: the request queue and its
//! blocking bridge (docs/c/implementing.md, "Synchronous callbacks").
//!
//! Three libraries take a *synchronous* callback that runs on a reactor
//! thread and must return an answer: mqtt's `Authenticator`, nats's
//! `SignNonce`, nng's `PipeCallback`. The resolver of `libweida` answers
//! through a future and needs none of this; a synchronous trait has no
//! future to park. The bridge is the synchronous trait's implementation: it
//! enqueues a [`Request`] for the C side and blocks the calling reactor
//! thread until the C side answers or the bound expires, in which case it
//! refuses.
//!
//! The C side reads the queue as any try handle (R3a): [`RequestQueue::recv`]
//! takes the next request within a timeout, [`RequestQueue::fd`] is its
//! readiness descriptor, a request is read ([`Request::query`]) and then
//! answered ([`Request::answer`]) or refused ([`Request::refuse`], or by
//! dropping it).
//!
//! Each request in service holds one reactor thread, which is why a
//! context is a multi-thread runtime (`block_in_place` requires one). On a
//! current-thread runtime the bridge refuses at once instead of panicking.

use std::ffi::c_int;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{SyncSender, sync_channel};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::runtime::{Handle, RuntimeFlavor};
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel};

use crate::error::{Abi, ECLOSED, fail_abi};
use crate::try_handle::Tried;

/// One question waiting for the caller's answer.
pub struct Request<Q, A> {
    query: Q,
    answer: Mutex<Option<SyncSender<A>>>,
}

impl<Q, A> Request<Q, A> {
    /// What the library asks.
    pub fn query(&self) -> &Q {
        &self.query
    }

    /// Answers the request. `-ECLOSED` when it was answered or refused
    /// already, or when it no longer waits: the bound expired or the
    /// library gave up.
    pub fn answer(&self, answer: A) -> Result<(), c_int> {
        let sender = self.answer.lock().unwrap_or_else(|e| e.into_inner()).take();
        let Some(sender) = sender else {
            return Err(fail_abi(
                ECLOSED,
                c"the request was answered or refused already",
            ));
        };
        sender.send(answer).map_err(|_| {
            fail_abi(
                ECLOSED,
                c"the request no longer waits: its bound expired or its caller gave up",
            )
        })
    }

    /// Refuses the request: the bridge returns `None` to the library.
    /// Dropping the request does the same.
    pub fn refuse(&self) {
        self.answer.lock().unwrap_or_else(|e| e.into_inner()).take();
    }
}

/// The C side of a queue: a try handle over the requests the bridge made.
pub struct RequestQueue<Q, A, L: Abi> {
    tried: Tried<UnboundedReceiver<Request<Q, A>>, L>,
    bound: Arc<AtomicU64>,
}

/// The library side of a queue: implements a synchronous callback by
/// asking. Cloning shares the queue.
pub struct Bridge<Q, A> {
    requests: UnboundedSender<Request<Q, A>>,
    bound: Arc<AtomicU64>,
}

impl<Q, A> Clone for Bridge<Q, A> {
    fn clone(&self) -> Self {
        Bridge {
            requests: self.requests.clone(),
            bound: Arc::clone(&self.bound),
        }
    }
}

/// A queue and its bridge. `bound` is how long the bridge waits for an
/// answer before it refuses; the protocol worker chooses the default
/// (mqtt AUTH rounds and nats nonce signing are interactive, nng `AddPre`
/// gates a connection) and may expose [`RequestQueue::set_bound_ms`].
pub fn request_queue<Q: Send + 'static, A: Send + 'static, L: Abi>(
    bound: Duration,
) -> (RequestQueue<Q, A, L>, Bridge<Q, A>) {
    let (requests, receiver) = unbounded_channel();
    let bound = Arc::new(AtomicU64::new(millis(bound)));
    let queue = RequestQueue {
        tried: Tried::new(receiver),
        bound: Arc::clone(&bound),
    };
    // A request that arrives before the first `recv` still raises the
    // descriptor: the queue is empty here, so this poll only registers.
    let _ = queue.tried.arm(|receiver, cx| {
        let _ = receiver.poll_recv(cx);
    });
    (queue, Bridge { requests, bound })
}

fn millis(bound: Duration) -> u64 {
    u64::try_from(bound.as_millis()).unwrap_or(u64::MAX)
}

impl<Q, A, L: Abi> RequestQueue<Q, A, L> {
    /// The queue's readiness descriptor: readable when the next
    /// [`RequestQueue::recv`] will not block.
    pub fn fd(&self) -> Result<i64, c_int> {
        self.tried.fd()
    }

    /// Takes the next request, waiting up to `timeout_ms` (R4). `Ok(None)`
    /// once every bridge is gone and the queue is empty.
    pub fn recv(&self, timeout_ms: i64) -> Result<Option<Request<Q, A>>, c_int> {
        self.tried
            .attempt(timeout_ms, |receiver, cx| receiver.poll_recv(cx))
    }

    /// Sets the bound of every request asked from now on, in
    /// milliseconds.
    pub fn set_bound_ms(&self, ms: u64) {
        self.bound.store(ms, Ordering::Relaxed);
    }

    /// Ends the queue: a request still in it is refused, every later ask
    /// is refused at once, and a wait on the queue returns `-ECLOSED`.
    pub fn close(&self) {
        // Dropping the receiver drops the queued requests, which refuses
        // them; the bridge's sends fail from now on.
        drop(self.tried.close());
    }
}

impl<Q: Send + 'static, A: Send + 'static> Bridge<Q, A> {
    /// Asks `query` and waits for the answer: `Some` when the caller
    /// answered, `None` when it refused, the bound expired, the queue ended
    /// or the runtime cannot park a thread (current-thread).
    ///
    /// Blocks the calling thread in `block_in_place`: call it from a
    /// reactor thread of a multi-thread runtime or from a plain thread.
    pub fn ask(&self, query: Q) -> Option<A> {
        if let Ok(handle) = Handle::try_current()
            && handle.runtime_flavor() == RuntimeFlavor::CurrentThread
        {
            return None;
        }
        let (answer, answered) = sync_channel(1);
        let request = Request {
            query,
            answer: Mutex::new(Some(answer)),
        };
        self.requests.send(request).ok()?;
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
    use crate::error::EAGAIN;
    use crate::error::testing::Test;

    const WAIT: Duration = Duration::from_secs(5);
    const BOUND: Duration = Duration::from_secs(600);

    type Queue = RequestQueue<u32, u32, Test>;

    /// The next request, once the bridge's task has queued it.
    async fn next(queue: &Queue) -> Request<u32, u32> {
        let mut taken = None;
        weida_testkit::until("a request is queued", WAIT, || {
            taken = queue.recv(0).ok().flatten();
            taken.is_some()
        })
        .await;
        taken.expect("until returned with a request")
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_answer_reaches_the_asking_thread() {
        let (queue, bridge) = request_queue::<u32, u32, Test>(BOUND);
        let asked = tokio::spawn(async move { bridge.ask(20) });
        let request = next(&queue).await;
        assert_eq!(*request.query(), 20);
        request.answer(22).expect("the request waits");
        assert_eq!(asked.await.expect("the task ends"), Some(22));
        assert_eq!(
            request.answer(23),
            Err(-ECLOSED),
            "a request is answered once"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_refused_or_dropped_request_refuses_the_ask() {
        let (queue, bridge) = request_queue::<u32, u32, Test>(BOUND);
        let asked = tokio::spawn({
            let bridge = bridge.clone();
            async move { bridge.ask(1) }
        });
        next(&queue).await.refuse();
        assert_eq!(asked.await.expect("the task ends"), None);

        let asked = tokio::spawn(async move { bridge.ask(2) });
        drop(next(&queue).await);
        assert_eq!(asked.await.expect("the task ends"), None);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn closing_the_queue_refuses_what_waits_and_what_comes() {
        let (queue, bridge) = request_queue::<u32, u32, Test>(BOUND);
        let waiting = tokio::spawn({
            let bridge = bridge.clone();
            async move { bridge.ask(1) }
        });
        // The request is queued once a take sees it; closing then refuses it.
        weida_testkit::until("the ask is queued", WAIT, || {
            queue.tried.with(|r| !r.is_empty()).unwrap_or(true)
        })
        .await;
        queue.close();
        assert_eq!(waiting.await.expect("the task ends"), None);
        assert_eq!(bridge.ask(2), None);
        assert_eq!(queue.recv(0).err(), Some(-ECLOSED));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_empty_queue_gives_up_and_ends_with_its_bridges() {
        let (queue, bridge) = request_queue::<u32, u32, Test>(BOUND);
        assert_eq!(queue.recv(0).err(), Some(-EAGAIN));
        drop(bridge);
        assert!(matches!(queue.recv(0), Ok(None)));
    }

    #[tokio::test]
    async fn a_current_thread_runtime_is_refused_instead_of_blocked() {
        let (_queue, bridge) = request_queue::<u32, u32, Test>(BOUND);
        assert_eq!(bridge.ask(1), None);
    }

    mod io {
        use super::*;
        use crate::poll::{POLLIN, PollItem, poll};

        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn an_unanswered_request_is_refused_when_the_bound_expires() {
            let (queue, bridge) = request_queue::<u32, u32, Test>(Duration::from_millis(20));
            let asked = tokio::spawn(async move { bridge.ask(1) });
            assert_eq!(asked.await.expect("the task ends"), None);

            // The request is still queued, but nobody waits for it any more.
            let request = queue.recv(0).expect("queued").expect("a request");
            assert_eq!(request.answer(2), Err(-ECLOSED));
        }

        #[test]
        fn a_request_raises_the_descriptor_before_any_recv() {
            let (queue, bridge) = request_queue::<u32, u32, Test>(BOUND);
            let fd = queue.fd().expect("a descriptor");
            let mut items = [PollItem {
                fd,
                events: POLLIN,
                revents: 0,
            }];
            // SAFETY: `items` is one writable item whose descriptor belongs
            // to `queue`, alive for the call.
            assert_eq!(unsafe { poll::<Test>(items.as_mut_ptr(), 1, 0) }, 0);

            let asking = std::thread::spawn(move || bridge.ask(5));
            // SAFETY: as above.
            assert_eq!(unsafe { poll::<Test>(items.as_mut_ptr(), 1, -1) }, 1);
            let request = queue.recv(0).expect("queued").expect("a request");
            assert_eq!(*request.query(), 5);
            request.answer(6).expect("the request waits");
            assert_eq!(asking.join().expect("the thread ends"), Some(6));
        }
    }
}
