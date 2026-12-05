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
//! next(timeout)  -- takes value, polls     lease() / now()
//!                   its event future   <--  drops the flight: the value is home,
//!                   (no result yet)         and takes it for its own call
//! next(timeout)  -- starts a new flight
//! ```
//!
//! Operations (`lease`) take turns in the order they asked, as the
//! operations of one Rust handle would through its owner; an accessor
//! (`now`) never waits and answers `-EAGAIN` while an operation runs. The
//! event futures are cancel-safe (`Link::next_event` and
//! `Session::next_event` wait on a notification and hold nothing between
//! awaits), so a flight that was dropped loses nothing.
//!
//! This is a private helper of this crate. Every `&mut self` receive of the
//! other libraries (zmq sockets, nats subscriptions, mqtt events) has the
//! same shape, so it is a candidate for the core.

use std::ffi::c_int;
use std::ops::{Deref, DerefMut};
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard};
use std::task::{Context, Poll, Waker};

use tokio::sync::{OwnedSemaphorePermit, Semaphore};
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
            let mut slot = self.home.lock();
            match slot.item.take() {
                Some(item) => {
                    drop(slot);
                    self.flight = Some(start(Holder {
                        item: Some(item),
                        home: Arc::clone(&self.home),
                    }));
                }
                None => {
                    // An operation has it; its return wakes this take.
                    slot.wakers.push(cx.waker().clone());
                    return Poll::Pending;
                }
            }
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

    /// Drops the take in flight, if any. A closed handle has none.
    fn yield_flight(&self) {
        // A reader waiting on the descriptor armed this flight: with the
        // flight gone nothing would wake it, so it is woken to start again
        // (it then waits for the value to come home, whose return wakes it).
        if self.takes.with(Takes::cancel).is_ok() {
            self.takes.wake();
        }
    }

    /// The value, for one operation, waiting for its turn. `None` when the
    /// value is gone (a take's future panicked).
    pub(crate) async fn lease(&self) -> Option<Lease<T>> {
        let turn = Arc::clone(&self.home.gate)
            .acquire_owned()
            .await
            .expect("the gate is never closed");
        let item = {
            let taken = self.home.lock().item.take();
            match taken {
                Some(item) => Some(item),
                None => {
                    self.yield_flight();
                    self.home.lock().item.take()
                }
            }
        }?;
        Some(Lease {
            item: Some(item),
            home: Arc::clone(&self.home),
            _turn: turn,
        })
    }

    /// The value, for one accessor: `-EAGAIN` while an operation runs.
    pub(crate) fn now<R>(&self, f: impl FnOnce(&T) -> R) -> Result<R, c_int> {
        let _turn = self.home.gate.try_acquire().map_err(|_| busy())?;
        let taken = self.home.lock().item.take();
        let item = match taken {
            Some(item) => item,
            None => {
                self.yield_flight();
                self.home.lock().item.take().ok_or_else(busy)?
            }
        };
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

        let lease = held.lease().await.expect("the take yields the value");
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
    async fn an_aborted_operation_gives_the_value_back() {
        let (held, _tx) = held();
        let op = tokio::spawn({
            let held = Arc::clone(&held);
            async move {
                let _lease = held.lease().await.expect("home");
                std::future::pending::<()>().await;
            }
        });
        weida_testkit::until(
            "the operation holds the value",
            std::time::Duration::from_secs(10),
            || held.now(|s| s.id).is_err(),
        )
        .await;
        op.abort();
        let _ = op.await;
        assert_eq!(held.now(|s| s.id), Ok(7));
    }

    #[tokio::test]
    async fn operations_take_turns_in_the_order_they_asked() {
        let (held, _tx) = held();
        let order = Arc::new(Mutex::new(Vec::new()));
        let first = held.lease().await.expect("home");
        let mut tasks = Vec::new();
        for n in 0..3u32 {
            let (held, order) = (Arc::clone(&held), Arc::clone(&order));
            tasks.push(tokio::spawn(async move {
                let lease = held.lease().await.expect("home");
                order.lock().expect("unpoisoned").push(n);
                drop(lease);
            }));
            // Runs the task to its wait for a turn, so the spawns are the
            // order they asked in.
            tokio::task::yield_now().await;
        }
        drop(first);
        for task in tasks {
            task.await.expect("the operation finished");
        }
        assert_eq!(*order.lock().expect("unpoisoned"), vec![0, 1, 2]);
    }

    #[tokio::test]
    async fn a_closed_take_answers_closed_and_operations_still_run() {
        let (held, _tx) = held();
        assert_eq!(held.take(0), Err(-EAGAIN));
        held.close();
        assert_eq!(held.take(0), Err(-ECLOSED));
        assert_eq!(held.now(|s| s.id), Ok(7), "the flight gave the value back");
        let lease = held.lease().await.expect("home");
        assert_eq!(lease.id, 7);
    }
}
