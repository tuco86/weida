//! The one implementation behind every handle whose calls are tries on the
//! caller's thread (docs/c/README.md R3a, R4, R11), and the pattern that
//! turns a `&mut self` take into one (R5).

use std::ffi::c_int;
use std::marker::PhantomData;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::task::{Context, Poll, Waker};
use std::time::{Duration, Instant};

use crate::error::{Abi, EAGAIN, closed, fail_abi};
use crate::ready::{Signal, wait_readable};

/// A handle's state, polled under its own mutex with a waker that raises
/// its readiness signal. `L` is the library whose errors the machinery
/// records.
pub struct Tried<S, L> {
    state: Mutex<Option<S>>,
    signal: Arc<Signal>,
    dropped: AtomicBool,
    /// Whether `fd_raised_once` was called: only its first call raises.
    asked: AtomicBool,
    library: PhantomData<fn() -> L>,
}

impl<S, L: Abi> Tried<S, L> {
    pub fn new(state: S) -> Tried<S, L> {
        Tried {
            state: Mutex::new(Some(state)),
            signal: Signal::new(),
            dropped: AtomicBool::new(false),
            asked: AtomicBool::new(false),
            library: PhantomData,
        }
    }

    fn lock(&self) -> MutexGuard<'_, Option<S>> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// The readiness descriptor; asking for it changes no readiness. For a
    /// source that is armed ([`Tried::arm`]), or whose callers try first.
    pub fn fd(&self) -> Result<i64, c_int> {
        self.signal.fd::<L>()
    }

    /// The readiness descriptor of a take that starts at its first try
    /// (R11), raised by the first call and by no later one.
    ///
    /// A take that has not started registers no waker, so what arrived
    /// before the first try would otherwise never raise the descriptor; the
    /// first try starts the take and may find nothing, the stale wake R11
    /// allows. Every later call leaves the readiness as it is, so a caller
    /// may ask in every wait round without the descriptor staying readable.
    pub fn fd_raised_once(&self) -> Result<i64, c_int> {
        let fd = self.signal.fd::<L>()?;
        if !self.asked.swap(true, Ordering::AcqRel) {
            self.signal.raise();
        }
        Ok(fd)
    }

    /// Runs `f` on the state without polling: a synchronous accessor.
    /// `-ECLOSED` once the handle was dropped or consumed.
    pub fn with<R>(&self, f: impl FnOnce(&mut S) -> R) -> Result<R, c_int> {
        match self.lock().as_mut() {
            Some(state) => Ok(f(state)),
            None => Err(closed()),
        }
    }

    /// Polls `f` once under the mutex with this handle's waker and changes
    /// no readiness: arms a source that may produce before the first try,
    /// so the descriptor of a handle nobody has tried yet still turns
    /// readable (R11). `f` must not consume what it polls.
    pub fn arm(&self, f: impl FnOnce(&mut S, &mut Context<'_>)) -> Result<(), c_int> {
        let waker = Waker::from(Arc::clone(&self.signal));
        self.with(|state| f(state, &mut Context::from_waker(&waker)))
    }

    /// Ends the handle: every wait on it returns `-ECLOSED`, and the state
    /// is handed back for the caller to drop or consume.
    pub fn close(&self) -> Option<S> {
        self.dropped.store(true, Ordering::Release);
        let state = self.lock().take();
        self.signal.raise();
        state
    }

    /// Raises the readiness signal without polling, so a reader waiting on
    /// the descriptor polls again: for an accessor that took back what a
    /// read in flight held.
    pub fn wake(&self) {
        self.signal.raise();
    }

    /// Polls `f` until it is ready or `timeout_ms` (R4) gives up.
    ///
    /// Each round clears the signal, polls under the mutex, and raises the
    /// signal again on `Ready`, since there may be more. On `Pending` it
    /// waits for the descriptor with no lock held: a wake raises it, and so
    /// does a drop from another thread.
    pub fn attempt<R>(
        &self,
        timeout_ms: i64,
        mut f: impl FnMut(&mut S, &mut Context<'_>) -> Poll<R>,
    ) -> Result<R, c_int> {
        let deadline = u64::try_from(timeout_ms)
            .ok()
            .filter(|ms| *ms > 0)
            .and_then(|ms| Instant::now().checked_add(Duration::from_millis(ms)));
        let waker = Waker::from(Arc::clone(&self.signal));
        loop {
            if self.dropped.load(Ordering::Acquire) {
                return Err(closed());
            }
            self.signal.clear();
            let polled = {
                let mut state = self.lock();
                let Some(state) = state.as_mut() else {
                    return Err(closed());
                };
                f(state, &mut Context::from_waker(&waker))
            };
            if let Poll::Ready(out) = polled {
                self.signal.raise();
                return Ok(out);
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
                // A bound so large that `Instant` cannot hold it.
                (_, None) => -1,
            };
            let fd = self.signal.fd::<L>()?;
            wait_readable::<L>(fd, wait_ms)?;
        }
    }
}

/// `-EAGAIN`: nothing was ready within the timeout.
pub fn gave_up() -> c_int {
    fail_abi(EAGAIN, c"nothing was ready within the timeout")
}

/// A take that is a future owning its state: the lock pattern for a
/// `&mut self` receive (zmq sockets, mqtt `Events::next`, nats
/// `Subscription::next`, amqp `Link::next_event`).
///
/// A handle keeps `Tried<Lent<S, R>, L>`. Each try calls
/// [`Lent::poll_take`] with a closure that moves the state into the future
/// of the take and gets it back with the result:
///
/// ```ignore
/// tried.attempt(timeout_ms, |lent, cx| {
///     lent.poll_take(cx, |mut events| Box::pin(async move {
///         let next = events.next().await;
///         (events, next)
///     }))
/// })
/// ```
///
/// The mutex serialises concurrent callers (R5), nothing is `!Sync` at the
/// ABI, and a try that gives up leaves the take in flight: the next try
/// resumes it, so nothing the take already received is lost.
pub struct Lent<S, R> {
    idle: Option<S>,
    flight: Option<Flight<S, R>>,
}

type Flight<S, R> = Pin<Box<dyn Future<Output = (S, R)> + Send>>;

impl<S, R> Lent<S, R> {
    pub fn new(state: S) -> Lent<S, R> {
        Lent {
            idle: Some(state),
            flight: None,
        }
    }

    /// The state for a synchronous accessor; `None` while a take is in
    /// flight and holds it.
    pub fn idle(&mut self) -> Option<&mut S> {
        self.idle.as_mut()
    }

    /// Polls the take in flight, starting one with `start` from the idle
    /// state when none is. The state is idle again once the take is ready.
    ///
    /// # Panics
    ///
    /// Never from this function: with no flight and no idle state the
    /// state was lost to a panic of an earlier poll, and the take stays
    /// pending.
    pub fn poll_take(
        &mut self,
        cx: &mut Context<'_>,
        start: impl FnOnce(S) -> Pin<Box<dyn Future<Output = (S, R)> + Send>>,
    ) -> Poll<R> {
        if self.flight.is_none() {
            let Some(state) = self.idle.take() else {
                return Poll::Pending;
            };
            self.flight = Some(start(state));
        }
        let flight = self.flight.as_mut().expect("a flight was just started");
        match flight.as_mut().poll(cx) {
            Poll::Ready((state, out)) => {
                self.flight = None;
                self.idle = Some(state);
                Poll::Ready(out)
            }
            Poll::Pending => Poll::Pending,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::ECLOSED;
    use crate::error::testing::Test;

    /// A source driven by hand: `Ready` when a value is loaded, otherwise
    /// `Pending` with the waker kept.
    #[derive(Default)]
    struct Source {
        value: Option<u32>,
        waker: Option<Waker>,
    }

    fn take(source: &mut Source, cx: &mut Context<'_>) -> Poll<u32> {
        match source.value.take() {
            Some(v) => Poll::Ready(v),
            None => {
                source.waker = Some(cx.waker().clone());
                Poll::Pending
            }
        }
    }

    #[test]
    fn a_try_follows_the_wakes_of_its_source() {
        let tried = Tried::<_, Test>::new(Source::default());

        assert_eq!(tried.attempt(0, take), Err(-EAGAIN));
        assert!(!tried.signal.is_raised());

        let waker = tried
            .with(|s| s.waker.take())
            .expect("open")
            .expect("the pending poll kept a waker");
        tried.with(|s| s.value = Some(5)).expect("open");
        waker.wake();
        assert!(tried.signal.is_raised(), "a wake raises the signal");

        assert_eq!(tried.attempt(0, take), Ok(5));
        assert!(tried.signal.is_raised(), "a ready try leaves it raised");

        assert_eq!(tried.attempt(0, take), Err(-EAGAIN));
        assert!(!tried.signal.is_raised(), "a pending try clears it");
    }

    #[test]
    fn an_armed_source_raises_the_signal_before_any_try() {
        let tried = Tried::<_, Test>::new(Source::default());
        tried
            .arm(|source, cx| source.waker = Some(cx.waker().clone()))
            .expect("open");
        assert!(!tried.signal.is_raised(), "arming changes no readiness");

        let waker = tried
            .with(|s| s.waker.take())
            .expect("open")
            .expect("the arming poll kept a waker");
        waker.wake();
        assert!(tried.signal.is_raised());
    }

    #[test]
    fn a_closed_handle_answers_closed() {
        let tried = Tried::<_, Test>::new(Source::default());
        assert!(tried.close().is_some());
        assert_eq!(tried.attempt(0, take), Err(-ECLOSED));
        assert_eq!(tried.with(|_| ()), Err(-ECLOSED));
    }

    /// A socket whose `next` needs `&mut self` and waits for a loaded value.
    struct Socket {
        inbox: tokio::sync::mpsc::UnboundedReceiver<u32>,
    }

    impl Socket {
        async fn next(&mut self) -> u32 {
            self.inbox.recv().await.expect("the sender lives")
        }
    }

    fn lent_take(lent: &mut Lent<Socket, u32>, cx: &mut Context<'_>) -> Poll<u32> {
        lent.poll_take(cx, |mut socket| {
            Box::pin(async move {
                let item = socket.next().await;
                (socket, item)
            })
        })
    }

    #[test]
    fn a_take_that_gave_up_resumes_and_loses_nothing() {
        let (tx, inbox) = tokio::sync::mpsc::unbounded_channel();
        let tried = Tried::<_, Test>::new(Lent::new(Socket { inbox }));

        assert_eq!(tried.attempt(0, lent_take), Err(-EAGAIN));
        assert!(
            tried.with(|lent| lent.idle().is_none()).expect("open"),
            "the take in flight holds the socket"
        );

        tx.send(7).expect("the socket lives");
        tx.send(8).expect("the socket lives");
        assert_eq!(tried.attempt(0, lent_take), Ok(7));
        assert!(
            tried.with(|lent| lent.idle().is_some()).expect("open"),
            "a finished take gives the socket back"
        );
        assert_eq!(tried.attempt(0, lent_take), Ok(8));
        assert_eq!(tried.attempt(0, lent_take), Err(-EAGAIN));
    }

    mod io {
        use super::*;

        const WAIT: Duration = Duration::from_secs(5);

        fn readable(fd: i64) -> bool {
            wait_readable::<Test>(fd, 0).expect("a poll of a live descriptor")
        }

        #[test]
        fn only_the_first_ask_raises_the_descriptor() {
            let tried = Tried::<_, Test>::new(Source::default());
            let fd = tried.fd_raised_once().expect("a descriptor");
            weida_testkit::poll_until("the first ask raises it", WAIT, || readable(fd));

            assert_eq!(tried.attempt(0, take), Err(-EAGAIN));
            assert_eq!(tried.fd_raised_once(), Ok(fd));
            assert_eq!(tried.fd_raised_once(), Ok(fd));
            assert!(
                !readable(fd),
                "asking again after a try that found nothing raises nothing"
            );

            let waker = tried
                .with(|s| s.waker.take())
                .expect("open")
                .expect("the pending poll kept a waker");
            waker.wake();
            weida_testkit::poll_until("news raises it", WAIT, || readable(fd));
        }
    }
}
