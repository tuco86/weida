//! The one implementation behind every socket handle (docs/c/zmq.md, "Sockets
//! and threads"; docs/c/README.md R3, R5, R11).
//!
//! A Rust socket is `Send` and not `Sync`, and its sends and receives take
//! `&mut self`. The C socket may be used from any thread (R5), so the Rust
//! socket sits behind a lock, and what a call does with it depends on what
//! the call is:
//!
//! - **a receive** is a try (R3a): the future of `recv` owns the lock
//!   (`lock_owned`) and the state of the try is that future, kept across
//!   tries so that a message a take already received is not lost. A take
//!   that waits for a message **holds the socket**, so every other call
//!   first cancels it. That is safe because ZeroMQ's receives are
//!   cancellation safe (a message is taken in one step, after the last
//!   wait), and it is what lets a thread that polls a socket with a timeout
//!   still call `connect` or `subscribe` on it between two polls;
//! - **a send** is an op (R3b): the task of the op owns the lock for the
//!   time the send waits for room. The op takes its [`Turn`] at the lock in
//!   the thread that starts it, before the task is spawned, so the socket is
//!   the op's (or the op is queued for it) from the call's return: a plain
//!   call right after it answers `-EAGAIN`, and two ops started one after
//!   the other take the socket in that order, not in the order the
//!   reactor's workers happen to poll their tasks;
//! - **everything else** is a short synchronous access: [`Held::with`]
//!   cancels a waiting take and tries the lock, and answers
//!   `-WEIDA_ZMQ_EAGAIN` when an op in flight holds the socket;
//! - **except a close**, which takes no lock: the socket handle keeps the
//!   Rust socket's `Closer` beside this, so a close reaches the socket
//!   while a take or an op holds it, and that take or op ends with the
//!   library's `ENOTSOCK`, its descriptor raised (R11), instead of the
//!   close waiting for it.
//!
//! A call that needs the socket **goes first**: it takes a [`Ticket`] before
//! it cancels the take, and a receive try that finds a ticket outstanding
//! neither starts nor resumes a take, so a thread that re-arms its receive
//! at once cannot win the lock back from the send (or the access) that
//! cancelled it. The try waits instead, with its waker registered, and the
//! ticket's drop wakes it (which also raises the descriptor of R11).
//!
//! ZeroMQ's own rule, "one thread at a time", thus becomes "the C layer
//! serialises", without changing the Rust library. A caller that wants a
//! receive and a send in flight at once splits the socket into its halves,
//! which are separate handles with separate locks.

use std::ffi::c_int;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};

use tokio::sync::{Mutex as AsyncMutex, OwnedMutexGuard};
use weida_c_core::{EAGAIN, Reactor, Tried, fail_abi};
use weida_zmq_rs::{Error, Multipart, Result, Sent};

use crate::error::{Zmq, fail};
use crate::op::Op;

/// A socket (or one half of one) that may be taken out of its slot: by a
/// split, which leaves the slot empty.
pub(crate) type Slot<S> = Arc<AsyncMutex<Option<S>>>;

/// An op's turn at a socket's lock, taken where the op is started (the lock
/// when it is free, else a place in its queue behind the ops started
/// before) and redeemed by the op's task. Dropping it, as an op aborted
/// before its task ran does, gives the socket or the place up.
pub(crate) enum Turn<S> {
    Now(OwnedMutexGuard<Option<S>>),
    Queued(Pin<Box<dyn Future<Output = OwnedMutexGuard<Option<S>>> + Send>>),
}

impl<S: Send + 'static> Turn<S> {
    /// Takes the turn at `slot` now, in the calling thread.
    pub(crate) fn take(slot: &Slot<S>) -> Turn<S> {
        if let Ok(guard) = Arc::clone(slot).try_lock_owned() {
            return Turn::Now(guard);
        }
        // The lock queues a waiter at its first poll, here; the op's task
        // polls it on with its own waker, and finds there a lock handed to
        // it before (which woke the no-op waker).
        let mut queued = Box::pin(Arc::clone(slot).lock_owned());
        match queued
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
        {
            Poll::Ready(guard) => Turn::Now(guard),
            Poll::Pending => Turn::Queued(queued),
        }
    }

    /// The socket's lock, once the turn came.
    pub(crate) async fn socket(self) -> OwnedMutexGuard<Option<S>> {
        match self {
            Turn::Now(guard) => guard,
            Turn::Queued(queued) => queued.await,
        }
    }
}

/// A socket type, or a monitor, that has something to receive.
pub(crate) trait Receives: Send + 'static {
    /// What one receive yields.
    type Item: Send + 'static;

    /// The receive; `forwarded` asks for the receive a forwarding device
    /// uses (`XPubSocket::recv_forwarded`), which no other type has.
    fn receive(&mut self, forwarded: bool) -> impl Future<Output = Result<Self::Item>> + Send;
}

/// A socket type whose send blocks rather than discards.
pub(crate) trait Transmits: Send + 'static {
    fn transmit(&mut self, message: Multipart) -> impl Future<Output = Result<()>> + Send;
    fn transmit_now(&mut self, message: Multipart) -> Result<()>;
}

/// A socket type whose send reports what became of the message.
pub(crate) trait Reports: Send + 'static {
    fn report(&mut self, message: Multipart) -> impl Future<Output = Result<Sent>> + Send;
}

/// A reporting socket type that also has `ZMQ_DONTWAIT`'s form.
pub(crate) trait ReportsNow: Reports {
    fn report_now(&mut self, message: Multipart) -> Result<Sent>;
}

type Take<T> = Pin<Box<dyn Future<Output = Result<T>> + Send>>;

enum Flight<T> {
    /// No take: the socket is free.
    Idle,
    /// A take that waits for a message, and holds the socket while it does.
    Waiting { forwarded: bool, take: Take<T> },
}

/// The calls that wait for the socket, and the receive try to wake once
/// they have it.
pub(crate) struct Gate {
    writers: AtomicUsize,
    waker: Mutex<Option<Waker>>,
}

/// A call's place ahead of the receives: held from before it cancels the
/// take until it has the socket.
pub(crate) struct Ticket(Arc<Gate>);

impl Gate {
    fn new() -> Arc<Gate> {
        Arc::new(Gate {
            writers: AtomicUsize::new(0),
            waker: Mutex::new(None),
        })
    }

    fn ticket(self: &Arc<Gate>) -> Ticket {
        self.writers.fetch_add(1, Ordering::SeqCst);
        Ticket(Arc::clone(self))
    }

    /// Whether a call is waiting for the socket; if so, `cx` is woken when
    /// the last one has it. Registered before the count is read again, so
    /// a ticket dropped in between is not missed.
    fn closed(&self, cx: &mut Context<'_>) -> bool {
        if self.writers.load(Ordering::SeqCst) == 0 {
            return false;
        }
        *self.waker.lock().unwrap_or_else(|e| e.into_inner()) = Some(cx.waker().clone());
        self.writers.load(Ordering::SeqCst) > 0
    }
}

impl Drop for Ticket {
    fn drop(&mut self) {
        if self.0.writers.fetch_sub(1, Ordering::SeqCst) == 1 {
            let waker = self
                .0
                .waker
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .take();
            if let Some(waker) = waker {
                waker.wake();
            }
        }
    }
}

/// The state of a handle's receive: the take in flight.
pub(crate) struct Takes<T> {
    flight: Flight<T>,
    gate: Arc<Gate>,
}

fn take_of<S: Receives>(slot: &Slot<S>, forwarded: bool) -> Take<S::Item> {
    let slot = Arc::clone(slot);
    Box::pin(async move {
        let mut guard = slot.lock_owned().await;
        match guard.as_mut() {
            Some(socket) => socket.receive(forwarded).await,
            None => Err(retired()),
        }
    })
}

impl<T> Takes<T> {
    fn poll<S: Receives<Item = T>>(
        &mut self,
        slot: &Slot<S>,
        forwarded: bool,
        cx: &mut Context<'_>,
    ) -> Poll<Result<T>> {
        if self.gate.closed(cx) {
            // A call is waiting for the socket: it goes first.
            self.flight = Flight::Idle;
            return Poll::Pending;
        }
        let mut take = match std::mem::replace(&mut self.flight, Flight::Idle) {
            Flight::Waiting {
                forwarded: kind,
                take,
            } if kind == forwarded => take,
            // Another kind of receive replaces the one in flight, which is
            // cancellation safe.
            Flight::Waiting { .. } | Flight::Idle => take_of(slot, forwarded),
        };
        match take.as_mut().poll(cx) {
            Poll::Ready(done) => Poll::Ready(done),
            Poll::Pending => {
                self.flight = Flight::Waiting { forwarded, take };
                Poll::Pending
            }
        }
    }

    /// Cancels a take that waits, which releases the socket; whether there
    /// was one.
    fn cancel(&mut self) -> bool {
        !matches!(
            std::mem::replace(&mut self.flight, Flight::Idle),
            Flight::Idle
        )
    }
}

/// The socket was split into halves: what a call that was queued behind the
/// split finds.
pub(crate) fn retired() -> Error {
    Error::ENOTSOCK("the socket was split into its halves, which hold it now".into())
}

/// `-EAGAIN` for a call that found the socket held by an operation in
/// flight.
fn busy() -> c_int {
    fail_abi(
        EAGAIN,
        c"the socket is held by an operation in flight: wait for it, or drop it",
    )
}

/// A Rust socket behind its lock, with the receive state of its handle and
/// the reactor everything that waits runs on.
pub(crate) struct Held<S, T = ()> {
    reactor: Reactor,
    slot: Slot<S>,
    takes: Tried<Takes<T>, Zmq>,
    gate: Arc<Gate>,
}

impl<S: Send + 'static, T> Held<S, T> {
    pub(crate) fn new(reactor: Reactor, socket: S) -> Held<S, T> {
        let gate = Gate::new();
        Held {
            reactor,
            slot: Arc::new(AsyncMutex::new(Some(socket))),
            takes: Tried::new(Takes {
                flight: Flight::Idle,
                gate: Arc::clone(&gate),
            }),
            gate,
        }
    }

    pub(crate) fn reactor(&self) -> &Reactor {
        &self.reactor
    }

    pub(crate) fn slot(&self) -> &Slot<S> {
        &self.slot
    }

    /// Cancels a receive that waits for a message, so that the socket is
    /// free. The signal is raised when there was one, so that a thread
    /// waiting on the descriptor polls again and starts a new take.
    ///
    /// `-ECLOSED` once the handle was dropped.
    pub(crate) fn free(&self) -> std::result::Result<(), c_int> {
        if self.takes.with(Takes::cancel)? {
            self.takes.wake();
        }
        Ok(())
    }

    /// Runs `f` on the socket: a short synchronous access.
    ///
    /// `-EAGAIN` when an operation in flight holds the socket, `-ECLOSED`
    /// once the handle was dropped, and the library's `ENOTSOCK` when the
    /// socket was split.
    pub(crate) fn with<R>(&self, f: impl FnOnce(&mut S) -> R) -> std::result::Result<R, c_int> {
        let _first = self.gate.ticket();
        self.free()?;
        let mut guard = self.slot.try_lock().map_err(|_| busy())?;
        let socket = guard.as_mut().ok_or_else(|| fail(retired()))?;
        Ok(f(socket))
    }

    /// Takes the socket out of its slot, for `split`. Waits for an
    /// operation in flight on this socket to end, which is the one place an
    /// access waits: the handle is consumed (R6), so there is no failing
    /// without losing it.
    pub(crate) fn take_out(&self) -> std::result::Result<S, c_int> {
        let _first = self.gate.ticket();
        drop(self.takes.close());
        self.slot
            .blocking_lock()
            .take()
            .ok_or_else(|| fail(retired()))
    }

    /// Ends the handle: a take in flight is dropped, which releases the
    /// socket; the Rust socket is closed when the last operation using it
    /// ends.
    pub(crate) fn close(&self) {
        drop(self.takes.close());
    }

    /// Starts `work` on the reactor as an op.
    pub(crate) fn start<R: Send + 'static>(
        &self,
        work: impl Future<Output = Result<R>> + Send + 'static,
    ) -> Arc<Op<R>> {
        Op::start(self.reactor.exec(), work)
    }
}

impl<S: Transmits, T> Held<S, T> {
    /// The op of a blocking send (R3b): its task owns the socket while the
    /// send waits for room, from the turn taken here.
    pub(crate) fn send_op(&self, message: Multipart) -> std::result::Result<Arc<Op<()>>, c_int> {
        let ticket = self.gate.ticket();
        self.free()?;
        let turn = Turn::take(&self.slot);
        Ok(self.start(async move {
            let mut guard = turn.socket().await;
            drop(ticket);
            guard.as_mut().ok_or_else(retired)?.transmit(message).await
        }))
    }
}

impl<S: Reports, T> Held<S, T> {
    /// The op of a send that reports a drop, holding the socket as
    /// [`Held::send_op`] does.
    pub(crate) fn report_op(
        &self,
        message: Multipart,
    ) -> std::result::Result<Arc<Op<Sent>>, c_int> {
        let ticket = self.gate.ticket();
        self.free()?;
        let turn = Turn::take(&self.slot);
        Ok(self.start(async move {
            let mut guard = turn.socket().await;
            drop(ticket);
            guard.as_mut().ok_or_else(retired)?.report(message).await
        }))
    }
}

impl<S: Receives<Item = T>, T: Send + 'static> Held<S, T> {
    /// The readiness descriptor (R11), raised once when first asked for
    /// ([`Tried::fd_raised_once`]).
    pub(crate) fn fd(&self) -> std::result::Result<i64, c_int> {
        self.takes.fd_raised_once()
    }

    /// Receives within `timeout_ms` (R4). The take that gave up stays in
    /// flight and the next try resumes it.
    pub(crate) fn recv(&self, timeout_ms: i64, forwarded: bool) -> std::result::Result<T, c_int> {
        self.takes
            .attempt(timeout_ms, |takes, cx| {
                takes.poll(&self.slot, forwarded, cx)
            })?
            .map_err(fail)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;
    use tokio::sync::mpsc;
    use weida_c_core::ECLOSED;

    const WAIT: Duration = Duration::from_secs(10);

    /// A socket whose receive needs `&mut self` and waits for a loaded
    /// number, and whose send waits for a go-ahead.
    struct Fake {
        inbox: mpsc::UnboundedReceiver<u32>,
        go: Option<tokio::sync::oneshot::Receiver<()>>,
        sent: mpsc::UnboundedSender<Multipart>,
    }

    impl Receives for Fake {
        type Item = u32;
        async fn receive(&mut self, _forwarded: bool) -> Result<u32> {
            self.inbox
                .recv()
                .await
                .ok_or_else(|| Error::ETERM("the sender is gone".into()))
        }
    }

    impl Transmits for Fake {
        async fn transmit(&mut self, message: Multipart) -> Result<()> {
            if let Some(go) = self.go.take() {
                let _ = go.await;
            }
            self.sent
                .send(message)
                .map_err(|_| Error::ETERM("closed".into()))
        }
        fn transmit_now(&mut self, message: Multipart) -> Result<()> {
            self.sent
                .send(message)
                .map_err(|_| Error::ETERM("closed".into()))
        }
    }

    struct Rig {
        held: Held<Fake, u32>,
        tx: mpsc::UnboundedSender<u32>,
        go: Option<tokio::sync::oneshot::Sender<()>>,
        out: mpsc::UnboundedReceiver<Multipart>,
    }

    fn rig() -> Rig {
        let (tx, inbox) = mpsc::unbounded_channel();
        let (go_tx, go) = tokio::sync::oneshot::channel();
        let (sent, out) = mpsc::unbounded_channel();
        let reactor = Reactor::owned(1, "held-test").expect("one worker");
        Rig {
            held: Held::new(
                reactor,
                Fake {
                    inbox,
                    go: Some(go),
                    sent,
                },
            ),
            tx,
            go: Some(go_tx),
            out,
        }
    }

    fn frame(text: &str) -> Multipart {
        Multipart::single(text)
    }

    #[test]
    fn a_take_that_gave_up_resumes_and_loses_nothing() {
        let rig = rig();
        assert_eq!(rig.held.recv(0, false), Err(-EAGAIN));
        rig.tx.send(7).expect("the socket lives");
        rig.tx.send(8).expect("the socket lives");
        assert_eq!(rig.held.recv(0, false), Ok(7));
        assert_eq!(rig.held.recv(0, false), Ok(8));
        assert_eq!(rig.held.recv(0, false), Err(-EAGAIN));
    }

    #[test]
    fn an_access_cancels_a_waiting_take_and_the_next_take_loses_nothing() {
        let rig = rig();
        assert_eq!(rig.held.recv(0, false), Err(-EAGAIN));
        assert!(
            rig.held.slot().try_lock().is_err(),
            "the waiting take holds the socket"
        );
        // The socket is free again for the access, which sees it.
        assert_eq!(rig.held.with(|fake| fake.go.is_some()), Ok(true));
        assert!(
            rig.held.slot().try_lock().is_ok(),
            "the cancelled take released the socket"
        );
        rig.tx.send(3).expect("the socket lives");
        assert_eq!(rig.held.recv(0, false), Ok(3));
    }

    #[test]
    fn a_send_op_holds_the_socket_from_its_start_and_an_access_says_so_until_it_ends() {
        let mut rig = rig();
        // The reactor's one worker is kept busy, so the send's task has not
        // run when the access comes: the op holds the socket from the call
        // that started it, not from its task's first poll.
        let (busy, started) = std::sync::mpsc::channel();
        let (free, freed) = std::sync::mpsc::channel::<()>();
        rig.held.reactor().exec().spawn(async move {
            busy.send(()).expect("the test waits");
            let _ = freed.recv();
        });
        started.recv().expect("the worker is busy");
        let op = rig.held.send_op(frame("hello")).expect("started");
        assert_eq!(
            rig.held.with(|_| ()),
            Err(-EAGAIN),
            "an access does not wait for an op"
        );
        drop(free);
        rig.go
            .take()
            .expect("not sent yet")
            .send(())
            .expect("the op waits");
        assert_eq!(op.wait(-1), Ok(()));
        assert_eq!(rig.held.with(|_| ()), Ok(()));
        assert_eq!(
            rig.out.try_recv().expect("sent").frames()[0].as_slice(),
            b"hello"
        );
    }

    #[test]
    fn a_receive_try_does_not_take_the_socket_back_from_a_call_that_waits_for_it() {
        let rig = rig();
        assert_eq!(rig.held.recv(0, false), Err(-EAGAIN));
        let first = rig.held.gate.ticket();
        rig.held.free().expect("the handle lives");
        // The receive that re-arms at once, which used to win the lock back.
        assert_eq!(rig.held.recv(0, false), Err(-EAGAIN));
        assert!(
            rig.held.slot().try_lock().is_ok(),
            "the try left the socket to the call that waits"
        );
        drop(first);
        rig.tx.send(5).expect("the socket lives");
        assert_eq!(rig.held.recv(0, false), Ok(5), "and resumes once it has it");
    }

    #[test]
    fn a_send_gets_the_socket_from_a_receive_that_re_arms_at_once() {
        let mut rig = rig();
        let held = Arc::new(rig.held);
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let spinner = {
            let (held, stop) = (Arc::clone(&held), Arc::clone(&stop));
            std::thread::spawn(move || {
                while !stop.load(Ordering::SeqCst) {
                    let _ = held.recv(1, false);
                }
            })
        };
        weida_testkit::poll_until("the receive is waiting", WAIT, || {
            held.slot().try_lock().is_err()
        });
        let op = held.send_op(frame("first")).expect("started");
        rig.go
            .take()
            .expect("not sent yet")
            .send(())
            .expect("the op waits");
        assert_eq!(op.wait(-1), Ok(()), "the send is not starved");
        stop.store(true, Ordering::SeqCst);
        spinner.join().expect("the spinner ends");
        assert_eq!(
            rig.out.try_recv().expect("sent").frames()[0].as_slice(),
            b"first"
        );
    }

    #[test]
    fn a_dropped_handle_answers_closed_and_a_taken_out_socket_is_gone() {
        let rig = rig();
        assert!(rig.held.take_out().is_ok());
        let split = rig.held.with(|_| ());
        assert!(split.is_err(), "the slot is empty after take_out");
        let rig = self::rig();
        rig.held.close();
        assert_eq!(rig.held.recv(0, false), Err(-ECLOSED));
        assert_eq!(rig.held.with(|_| ()), Err(-ECLOSED));
    }
}
