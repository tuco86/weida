//! A value that has both `&self` operations and a `&mut self` take, usable
//! from any thread (docs/c/amqp.md, "Links and sessions"; R3, R5).
//!
//! `Link` and `Session` take their events through `&mut self` while every
//! other call is `&self`. The core's `Lent` keeps the value inside the take
//! in flight, so a caller that waits for an event with nothing queued would
//! lock the value away from `grant_credit` for as long as it waits: a
//! receiver that reads before it grants never reads. Here the take yields
//! instead. The value lives in a [`Home`]; a take in flight is a future that
//! borrows it from there and gives it back when it ends **or when it is
//! dropped**, and every other call drops the take first:
//!
//! ```text
//! consumer thread                         any other thread or op
//! next(timeout)  -- takes value, polls     turn() / lease() / now()
//!                   its event future   <--  drops the flight: the value is home,
//!                   (no result yet)         and takes it for its own call
//! next(timeout)  -- waits for the value to come home, then starts a new flight
//! ```
//!
//! The drop of the flight and the taking of the value are one step under the
//! take's mutex, the only place a take is polled: a reader that tried again
//! in between (the drop wakes it) would start a new flight with the value
//! and leave the call that dropped the old one without it.
//!
//! An operation takes its turn (`turn`) in the thread that starts it, before
//! its work is spawned on the reactor, and the value (`lease`) once the turn
//! came: operations take turns in the order they were started, as the
//! operations of one Rust handle would through its owner, and an accessor
//! (`now`), which never waits, answers `-EAGAIN` from an operation's start to
//! its end. A turn taken in the spawned work would let an accessor in until
//! a reactor worker polled it, and let two operations started one after the
//! other take the value in either order. The event futures are cancel-safe
//! (`Link::next_event` and `Session::next_event` wait on a notification and
//! hold nothing between awaits), so a flight that was dropped loses nothing.
//!
//! This is a private helper of this crate. Every `&mut self` receive of the
//! other libraries (zmq sockets, nats subscriptions, mqtt events) has the
//! same shape, so it is a candidate for the core.

use std::ffi::c_int;
use std::ops::{Deref, DerefMut};
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard};
use std::task::{Context, Poll, Waker};

use tokio::sync::{AcquireError, OwnedSemaphorePermit, Semaphore};
use weida_c_core::{EAGAIN, Tried, fail_abi};

use crate::error::Amqp;

/// Where the value is when nothing uses it, and who wants to know when it
/// comes back.
struct Slot<T> {
    item: Option<T>,
    wakers: Vec<Waker>,
}

struct Home<T> {
    slot: Mutex<Slot<T>>,
    /// One permit: the operations (and accessors) of the value take turns.
    gate: Arc<Semaphore>,
}

impl<T> Home<T> {
    fn lock(&self) -> MutexGuard<'_, Slot<T>> {
        self.slot.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn put_back(&self, item: T) {
        let wakers = {
            let mut slot = self.lock();
            slot.item = Some(item);
            std::mem::take(&mut slot.wakers)
        };
        for waker in wakers {
            waker.wake();
        }
    }

    /// The value once it is home, else `cx` is woken when it comes back.
    fn poll_take(&self, cx: &mut Context<'_>) -> Poll<T> {
        let mut slot = self.lock();
        match slot.item.take() {
            Some(item) => Poll::Ready(item),
            None => {
                slot.wakers.push(cx.waker().clone());
                Poll::Pending
            }
        }
    }
}

/// The value while a take in flight uses it. Dropping it, because the take
/// ended or was cancelled, gives the value back.
pub(crate) struct Holder<T> {
    item: Option<T>,
    home: Arc<Home<T>>,
}

impl<T> Deref for Holder<T> {
    type Target = T;
    fn deref(&self) -> &T {
        self.item.as_ref().expect("held until dropped")
    }
}

impl<T> DerefMut for Holder<T> {
    fn deref_mut(&mut self) -> &mut T {
        self.item.as_mut().expect("held until dropped")
    }
}

impl<T> Drop for Holder<T> {
    fn drop(&mut self) {
        if let Some(item) = self.item.take() {
            self.home.put_back(item);
        }
    }
}

/// An operation's use of the value: exclusive, for as long as the lease
/// lives, and given back (and the next operation let in) when it is
/// dropped, which an aborted op does too.
pub(crate) struct Lease<T> {
    item: Option<T>,
    home: Arc<Home<T>>,
    _turn: OwnedSemaphorePermit,
}

impl<T> Deref for Lease<T> {
    type Target = T;
    fn deref(&self) -> &T {
        self.item.as_ref().expect("held until dropped")
    }
}

impl<T> DerefMut for Lease<T> {
    fn deref_mut(&mut self) -> &mut T {
        self.item.as_mut().expect("held until dropped")
    }
}

impl<T> Drop for Lease<T> {
    fn drop(&mut self) {
        if let Some(item) = self.item.take() {
            self.home.put_back(item);
        }
    }
}

/// An operation's place at the gate, taken when the operation is started
/// (`Held::turn`) and redeemed by its work (`Held::lease`). Dropping it, as
/// an op aborted before its turn came does, gives the place up.
pub(crate) enum Turn {
    /// The gate was free: the turn is the operation's from its start.
    Now(OwnedSemaphorePermit),
    /// Queued behind the operations started before it.
    Queued(Pin<Box<dyn Future<Output = Result<OwnedSemaphorePermit, AcquireError>> + Send>>),
}

pub(crate) type Flight<E> = Pin<Box<dyn Future<Output = E> + Send>>;

/// The take in flight, and a completion that arrived while only arming.
pub(crate) struct Takes<T, E> {
    flight: Option<Flight<E>>,
    done: Option<E>,
    home: Arc<Home<T>>,
}

impl<T, E> Takes<T, E> {
    fn poll(&mut self, cx: &mut Context<'_>, start: fn(Holder<T>) -> Flight<E>) -> Poll<E> {
        if let Some(done) = self.done.take() {
            return Poll::Ready(done);
        }
        if self.flight.is_none() {
            // An operation has the value; its return wakes this take.
            let Poll::Ready(item) = self.home.poll_take(cx) else {
                return Poll::Pending;
            };
            self.flight = Some(start(Holder {
                item: Some(item),
                home: Arc::clone(&self.home),
            }));
        }
        let flight = self.flight.as_mut().expect("a flight was just started");
        match flight.as_mut().poll(cx) {
            Poll::Ready(out) => {
                self.flight = None;
                Poll::Ready(out)
            }
            Poll::Pending => Poll::Pending,
        }
    }

    /// Polls once so that the descriptor follows the source before the
    /// first try; a completion is kept for that try.
    fn arm(&mut self, cx: &mut Context<'_>, start: fn(Holder<T>) -> Flight<E>) {
        if self.done.is_some() {
            return;
        }
        if let Poll::Ready(out) = self.poll(cx, start) {
            self.done = Some(out);
            cx.waker().wake_by_ref();
        }
    }

    /// Drops the take in flight, which gives the value back.
    fn cancel(&mut self) {
        self.flight = None;
    }
}

/// A value shared by its operations and one taker.
pub(crate) struct Held<T: Send + 'static, E: Send + 'static> {
    home: Arc<Home<T>>,
    takes: Tried<Takes<T, E>, Amqp>,
    start: fn(Holder<T>) -> Flight<E>,
}

/// `-EAGAIN` for an accessor that found an operation running.
fn busy() -> c_int {
    fail_abi(EAGAIN, c"an operation of this handle is running")
}

impl<T: Send + 'static, E: Send + 'static> Held<T, E> {
    /// `start` makes the take of one flight from the value it is lent.
    pub(crate) fn new(item: T, start: fn(Holder<T>) -> Flight<E>) -> Held<T, E> {
        let home = Arc::new(Home {
            slot: Mutex::new(Slot {
                item: Some(item),
                wakers: Vec::new(),
            }),
            gate: Arc::new(Semaphore::new(1)),
        });
        Held {
            takes: Tried::new(Takes {
                flight: None,
                done: None,
                home: Arc::clone(&home),
            }),
            home,
            start,
        }
    }

    /// The value, taken from its home, or from the take in flight, which is
    /// dropped and so gives it back, in one step with the drop (the module
    /// doc). `None` only once the take was closed: the close drops the
    /// flight it took out after it let go of the take's mutex, and the value
    /// comes home with that drop.
    fn reclaim(&self) -> Option<T> {
        if let Some(item) = self.home.lock().item.take() {
            return Some(item);
        }
        let Ok(item) = self.takes.with(|takes| {
            takes.cancel();
            self.home.lock().item.take()
        }) else {
            return self.home.lock().item.take();
        };
        // A reader waiting on the descriptor armed the flight just dropped:
        // nothing else would wake it, so it is woken to start again (it then
        // waits for the value to come home, whose return wakes it).
        self.takes.wake();
        item
    }

    /// The turn of an operation being started, taken now, in the starting
    /// thread: the gate when it is free, else a place in its queue behind
    /// the operations started before. From here on an accessor answers
    /// `-EAGAIN` until the operation's lease ends or the turn is dropped.
    pub(crate) fn turn(&self) -> Turn {
        let gate = Arc::clone(&self.home.gate);
        if let Ok(permit) = Arc::clone(&gate).try_acquire_owned() {
            return Turn::Now(permit);
        }
        // The semaphore queues an acquire at its first poll, here; the op's
        // work polls it on with its own waker, and finds there a permit
        // handed to it before (which woke the no-op waker).
        let mut queued = Box::pin(gate.acquire_owned());
        match queued
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
        {
            Poll::Ready(permit) => Turn::Now(permit.expect("the gate is never closed")),
            Poll::Pending => Turn::Queued(queued),
        }
    }

    /// The value, for the operation whose turn `turn` is, once the turn
    /// came.
    pub(crate) async fn lease(&self, turn: Turn) -> Lease<T> {
        let turn = match turn {
            Turn::Now(permit) => permit,
            Turn::Queued(queued) => queued.await.expect("the gate is never closed"),
        };
        let item = match self.reclaim() {
            Some(item) => item,
            None => std::future::poll_fn(|cx| self.home.poll_take(cx)).await,
        };
        Lease {
            item: Some(item),
            home: Arc::clone(&self.home),
            _turn: turn,
        }
    }

    /// The value, for one accessor: `-EAGAIN` while an operation runs.
    pub(crate) fn now<R>(&self, f: impl FnOnce(&T) -> R) -> Result<R, c_int> {
        let _turn = self.home.gate.try_acquire().map_err(|_| busy())?;
        let item = self.reclaim().ok_or_else(busy)?;
        let out = f(&item);
        self.home.put_back(item);
        Ok(out)
    }

    /// The readiness descriptor (R11), armed: asking starts the take when
    /// none is in flight, so an event that came before the first try raises
    /// it, and asking never raises it by itself.
    pub(crate) fn fd(&self) -> Result<i64, c_int> {
        let start = self.start;
        self.takes.arm(|takes, cx| takes.arm(cx, start))?;
        self.takes.fd()
    }

    /// The take of R3a: waits up to `timeout_ms` (R4) for the flight.
    pub(crate) fn take(&self, timeout_ms: i64) -> Result<E, c_int> {
        let start = self.start;
        self.takes
            .attempt(timeout_ms, |takes, cx| takes.poll(cx, start))
    }

    /// Ends the take: every wait on it returns `-ECLOSED`. Operations go on.
    pub(crate) fn close(&self) {
        drop(self.takes.close());
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, Ordering};
    use tokio::sync::mpsc;
    use weida_c_core::ECLOSED;

    /// A value with a `&mut` take (`next`) and a `&self` call (`id`), as
    /// `Link` has.
    struct Source {
        events: mpsc::UnboundedReceiver<u32>,
        id: u32,
    }

    impl Source {
        async fn next(&mut self) -> Option<u32> {
            self.events.recv().await
        }
    }

    fn start(mut holder: Holder<Source>) -> Flight<Option<u32>> {
        Box::pin(async move { holder.next().await })
    }

    fn held() -> (Arc<Held<Source, Option<u32>>>, mpsc::UnboundedSender<u32>) {
        let (tx, events) = mpsc::unbounded_channel();
        (Arc::new(Held::new(Source { events, id: 7 }, start)), tx)
    }

    #[test]
    fn a_take_that_gave_up_resumes_and_loses_nothing() {
        let (held, tx) = held();
        assert_eq!(held.take(0), Err(-EAGAIN));
        tx.send(1).expect("the source lives");
        tx.send(2).expect("the source lives");
        assert_eq!(held.take(0), Ok(Some(1)));
        assert_eq!(held.take(0), Ok(Some(2)));
        assert_eq!(held.take(0), Err(-EAGAIN));
        drop(tx);
        assert_eq!(held.take(0), Ok(None), "the end is a value, once");
    }

    #[test]
    fn an_accessor_takes_the_value_back_from_a_take_in_flight() {
        let (held, tx) = held();
        assert_eq!(held.take(0), Err(-EAGAIN));
        assert_eq!(held.now(|s| s.id), Ok(7), "the take yields");
        tx.send(5).expect("the source lives");
        assert_eq!(held.take(0), Ok(Some(5)), "and starts again");
    }

    #[tokio::test]
    async fn an_operation_holds_the_value_until_its_lease_ends() {
        let (held, tx) = held();
        assert_eq!(held.take(0), Err(-EAGAIN));

        let lease = held.lease(held.turn()).await;
        assert_eq!(lease.id, 7);
        // While the operation runs an accessor is refused, and a take waits.
        assert_eq!(held.now(|s| s.id), Err(-EAGAIN));
        tx.send(9).expect("the source lives");
        assert_eq!(held.take(0), Err(-EAGAIN));

        drop(lease);
        assert_eq!(
            held.take(0),
            Ok(Some(9)),
            "the value came home with the event"
        );
    }

    #[tokio::test]
    async fn a_reader_that_tries_again_at_once_cannot_keep_the_value_from_an_operation() {
        // A reader whose take was dropped tries again at once (a descriptor
        // that turned readable, a loop with a timeout): between the drop
        // and the taking of the value it would start a new flight with it,
        // and the operation would find it gone, unless the two are one step.
        let (held, _tx) = held();
        let stop = Arc::new(AtomicBool::new(false));
        let reader = std::thread::spawn({
            let (held, stop) = (Arc::clone(&held), Arc::clone(&stop));
            move || {
                while !stop.load(Ordering::Relaxed) {
                    let _ = held.take(0);
                }
            }
        });
        for _ in 0..1000 {
            assert_eq!(held.lease(held.turn()).await.id, 7, "an operation");
            assert_eq!(held.now(|s| s.id), Ok(7), "an accessor");
        }
        stop.store(true, Ordering::Relaxed);
        reader.join().expect("the reader ran");
    }

    #[test]
    fn an_operation_holds_the_value_from_its_start() {
        // Its turn is taken where it is started, before the reactor polls
        // its work: an accessor in between is refused.
        let (held, _tx) = held();
        let turn = held.turn();
        assert_eq!(held.now(|s| s.id), Err(-EAGAIN));
        drop(turn);
        assert_eq!(held.now(|s| s.id), Ok(7), "released before its work ran");
    }

    #[tokio::test]
    async fn an_aborted_operation_gives_the_value_back() {
        let (held, _tx) = held();
        let (leased, has_it) = tokio::sync::oneshot::channel();
        let turn = held.turn();
        let op = tokio::spawn({
            let held = Arc::clone(&held);
            async move {
                let _lease = held.lease(turn).await;
                leased.send(()).expect("the test waits");
                std::future::pending::<()>().await;
            }
        });
        has_it.await.expect("the operation took the value");
        op.abort();
        let _ = op.await;
        assert_eq!(held.now(|s| s.id), Ok(7));
    }

    #[tokio::test]
    async fn operations_take_turns_in_the_order_they_were_started() {
        let (held, _tx) = held();
        let order = Arc::new(Mutex::new(Vec::new()));
        let first = held.lease(held.turn()).await;
        let mut turns: Vec<Option<Turn>> = (0..3).map(|_| Some(held.turn())).collect();
        // An op released before its turn came gives its place up.
        turns[1] = None;
        // The work of the others is spawned, and polled to its wait for the
        // turn, in the opposite order.
        let mut tasks = Vec::new();
        for (n, turn) in turns.into_iter().enumerate().rev() {
            let Some(turn) = turn else { continue };
            let (held, order) = (Arc::clone(&held), Arc::clone(&order));
            tasks.push(tokio::spawn(async move {
                let lease = held.lease(turn).await;
                order.lock().expect("unpoisoned").push(n);
                drop(lease);
            }));
            tokio::task::yield_now().await;
        }
        drop(first);
        for task in tasks {
            task.await.expect("the operation finished");
        }
        assert_eq!(*order.lock().expect("unpoisoned"), vec![0, 2]);
    }

    #[tokio::test]
    async fn a_closed_take_answers_closed_and_operations_still_run() {
        let (held, _tx) = held();
        assert_eq!(held.take(0), Err(-EAGAIN));
        held.close();
        assert_eq!(held.take(0), Err(-ECLOSED));
        assert_eq!(held.now(|s| s.id), Ok(7), "the flight gave the value back");
        let lease = held.lease(held.turn()).await;
        assert_eq!(lease.id, 7);
    }
}
