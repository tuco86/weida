//! The authentication queue: `Authenticator`, a synchronous callback on the
//! connection's loop, as a queue of requests the application answers
//! (docs/c/mqtt.md, "The authentication queue"; docs/c/implementing.md,
//! "Synchronous callbacks: the request queue").

use std::ffi::c_int;
use std::sync::Arc;
use std::time::Duration;

use weida_c_core::{
    Bridge, CText, Request, RequestQueue, borrow, bytes, guard, guard_or, guard_ptr, guard_void,
    into_handle, out_ptr, release, request_queue, text_out, write_out,
};
use weida_mqtt_rs::{Authenticator, Error};

use crate::error::Mqtt;

/// `Authenticator::challenge`: the server sent a `Continue authentication`
/// challenge; answer with the client's `Authentication Data`.
pub const WEIDA_MQTT_AUTH_CHALLENGE: c_int = 0;
/// `Authenticator::finish`: the exchange ended and the server's final
/// `Authentication Data` is to be verified. Any answer accepts the server,
/// a refusal fails the connect with `-WEIDA_MQTT_EAUTHENTICATION_FAILED`.
pub const WEIDA_MQTT_AUTH_FINISH: c_int = 1;

/// What the connection asks.
pub(crate) enum Query {
    Challenge(Option<Vec<u8>>),
    Finish(Option<Vec<u8>>),
}

type Answer = Vec<u8>;

/// `Authenticator` over the bridge: a request per call, answered by the
/// application, refused when it does not answer within the bound or refuses.
struct QueueAuthenticator {
    bridge: Bridge<Query, Answer>,
}

impl QueueAuthenticator {
    fn ask(&self, query: Query) -> Result<Answer, Error> {
        self.bridge.ask(query).ok_or_else(|| {
            Error::AuthenticationFailed(
                "the application refused the authentication request or did not answer it \
                 within the queue's bound"
                    .into(),
            )
        })
    }
}

impl Authenticator for QueueAuthenticator {
    fn challenge(&self, data: Option<&[u8]>) -> Result<Vec<u8>, Error> {
        self.ask(Query::Challenge(data.map(<[u8]>::to_vec)))
    }

    fn finish(&self, data: Option<&[u8]>) -> Result<(), Error> {
        self.ask(Query::Finish(data.map(<[u8]>::to_vec)))
            .map(|_| ())
    }
}

/// A queue of authentication requests the caller answers. Hand it to
/// `weida_mqtt_client_connect_with` (or `_connect_full`); serve it while the
/// connect op runs, **and for as long as the connection lives** when it
/// re-authenticates (`weida_mqtt_client_reauthenticate`). Serve it in the
/// same `weida_mqtt_poll` set as the op, or on another thread: a caller that
/// only waits on the op deadlocks until the bound refuses.
pub struct weida_mqtt_auth_queue {
    queue: RequestQueue<Query, Answer, Mqtt>,
    bridge: Bridge<Query, Answer>,
}

impl weida_mqtt_auth_queue {
    /// The `Authenticator` a connect takes: one more bridge to this queue.
    pub(crate) fn authenticator(&self) -> Arc<dyn Authenticator> {
        Arc::new(QueueAuthenticator {
            bridge: self.bridge.clone(),
        })
    }
}

/// One authentication request waiting for its answer: what the server sent,
/// and the application's turn.
pub struct weida_mqtt_auth_request {
    request: Request<Query, Answer>,
    data: Option<CText>,
}

/// Creates a queue whose requests expire after `bound_ms` milliseconds
/// (0 refuses every request at once; `weida_mqtt_auth_queue_set_bound_ms`
/// changes it for later requests). Release the result with
/// `weida_mqtt_auth_queue_drop`, which refuses what still waits.
///
/// # Safety
///
/// `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_auth_queue_new(
    bound_ms: u64,
    out: *mut *mut weida_mqtt_auth_queue,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        let (queue, bridge) = request_queue(Duration::from_millis(bound_ms));
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, into_handle(weida_mqtt_auth_queue { queue, bridge })) };
        Ok(0)
    })
}

/// Sets the bound of every request asked from now on, in milliseconds.
///
/// # Safety
///
/// `q` is NULL or a live queue.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_auth_queue_set_bound_ms(
    q: *const weida_mqtt_auth_queue,
    ms: u64,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        unsafe { borrow(q) }?.queue.set_bound_ms(ms);
        Ok(0)
    })
}

/// The queue's readiness descriptor (R11): readable when the next
/// `weida_mqtt_auth_queue_recv` will not block.
///
/// # Safety
///
/// `q` is NULL or a live queue; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_auth_queue_fd(
    q: *const weida_mqtt_auth_queue,
    out: *mut i64,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let fd = unsafe { borrow(q) }?.queue.fd()?;
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, fd) };
        Ok(0)
    })
}

/// Takes the next request (try, R3a) within `timeout_ms` (R4) and writes it
/// to `out`; `-WEIDA_MQTT_EAGAIN` when none came, `-WEIDA_MQTT_ECLOSED`
/// once the queue was dropped. Release the request with
/// `weida_mqtt_auth_request_drop`.
///
/// # Safety
///
/// `q` is NULL or a live queue; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_auth_queue_recv(
    q: *const weida_mqtt_auth_queue,
    timeout_ms: i64,
    out: *mut *mut weida_mqtt_auth_request,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let q = unsafe { borrow(q) }?;
        // The queue's own bridge is alive for as long as this handle is, so
        // `None` (every bridge gone) cannot happen here.
        let request = q.queue.recv(timeout_ms)?.ok_or_else(weida_c_core::closed)?;
        let data = match request.query() {
            Query::Challenge(data) | Query::Finish(data) => data.as_deref().map(CText::new),
        };
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, into_handle(weida_mqtt_auth_request { request, data })) };
        Ok(0)
    })
}

/// Ends the queue and releases the caller's reference: a request still in it
/// is refused, every later one is refused at once, and a `recv` waiting on
/// it returns `-WEIDA_MQTT_ECLOSED`. A connection that holds the queue's
/// authenticator fails its next AUTH round with
/// `-WEIDA_MQTT_EAUTHENTICATION_FAILED`. NULL does nothing.
///
/// # Safety
///
/// `q` is NULL or a live queue, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_auth_queue_drop(q: *mut weida_mqtt_auth_queue) {
    guard_void(|| {
        // SAFETY: forwarded from this function's contract.
        if let Some(q) = unsafe { release(q) } {
            q.queue.close();
        }
    });
}

/// What the request asks: `WEIDA_MQTT_AUTH_CHALLENGE` or
/// `WEIDA_MQTT_AUTH_FINISH`; -1 for NULL.
///
/// # Safety
///
/// `r` is NULL or a live request.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_auth_request_kind(r: *const weida_mqtt_auth_request) -> c_int {
    // SAFETY: forwarded from this function's contract.
    guard_or(-1, || {
        unsafe { borrow(r) }.map_or(-1, |r| match r.request.query() {
            Query::Challenge(_) => WEIDA_MQTT_AUTH_CHALLENGE,
            Query::Finish(_) => WEIDA_MQTT_AUTH_FINISH,
        })
    })
}

/// The server's `Authentication Data` of the request: the bytes, `*len_out`
/// of them; NULL when the server sent none.
///
/// # Safety
///
/// `r` is NULL or a live request; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_auth_request_data(
    r: *const weida_mqtt_auth_request,
    len_out: *mut usize,
) -> *const u8 {
    guard_ptr(|| {
        // SAFETY: forwarded from this function's contract.
        let Ok(r) = (unsafe { borrow(r) }) else {
            return std::ptr::null();
        };
        // SAFETY: forwarded from this function's contract; the bytes live as
        // long as the handle.
        unsafe { text_out(r.data.as_ref(), len_out) }.cast::<u8>()
    })
}

/// Answers the request once. For a `WEIDA_MQTT_AUTH_CHALLENGE` the bytes
/// become the client's `Authentication Data` (copied now; `data` may be NULL
/// only with `len == 0`). For a `WEIDA_MQTT_AUTH_FINISH` any answer accepts
/// the server and the bytes are ignored. `-WEIDA_MQTT_ECLOSED` when the
/// request was answered or refused already, or no longer waits because its
/// bound expired.
///
/// # Safety
///
/// `r` is NULL or a live request; `data` is NULL or `len` readable bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_auth_request_answer(
    r: *const weida_mqtt_auth_request,
    data: *const u8,
    len: usize,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let (r, data) = unsafe { (borrow(r)?, bytes(data, len)?) };
        r.request.answer(data.to_vec())?;
        Ok(0)
    })
}

/// Refuses the request: the connect, or the re-authentication, fails with
/// `-WEIDA_MQTT_EAUTHENTICATION_FAILED` and the connection is closed.
/// Dropping the request unanswered does the same.
///
/// # Safety
///
/// `r` is NULL or a live request.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_auth_request_refuse(
    r: *const weida_mqtt_auth_request,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        unsafe { borrow(r) }?.request.refuse();
        Ok(0)
    })
}

/// Releases a request; one not answered is refused. NULL does nothing.
///
/// # Safety
///
/// `r` is NULL or a live request, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_auth_request_drop(r: *mut weida_mqtt_auth_request) {
    // SAFETY: forwarded from this function's contract.
    guard_void(|| drop(unsafe { release(r) }));
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::{WEIDA_MQTT_EAUTHENTICATION_FAILED, fail};
    use crate::machinery::{WEIDA_MQTT_EAGAIN, WEIDA_MQTT_ECLOSED};
    use std::time::Duration;

    const WAIT: Duration = Duration::from_secs(5);

    fn queue(bound_ms: u64) -> *mut weida_mqtt_auth_queue {
        let mut q = std::ptr::null_mut();
        // SAFETY: a writable out-parameter.
        assert_eq!(unsafe { weida_mqtt_auth_queue_new(bound_ms, &mut q) }, 0);
        q
    }

    /// The next request, once the asking task has queued it.
    async fn next(q: *const weida_mqtt_auth_queue) -> *mut weida_mqtt_auth_request {
        let mut request = std::ptr::null_mut();
        weida_testkit::until("a request is queued", WAIT, || {
            // SAFETY: a live queue and a writable out-parameter.
            unsafe { weida_mqtt_auth_queue_recv(q, 0, &mut request) == 0 }
        })
        .await;
        request
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_challenge_is_answered_by_the_applications_bytes() {
        let q = queue(600_000);
        // SAFETY: a live queue.
        let authenticator = unsafe { borrow(q) }.expect("live").authenticator();
        let asked = tokio::spawn(async move { authenticator.challenge(Some(b"nonce")) });

        let request = next(q).await;
        // SAFETY: a live request; the answer is readable bytes.
        unsafe {
            assert_eq!(
                weida_mqtt_auth_request_kind(request),
                WEIDA_MQTT_AUTH_CHALLENGE
            );
            let mut len = 0;
            let data = weida_mqtt_auth_request_data(request, &mut len);
            assert_eq!(std::slice::from_raw_parts(data, len), b"nonce");
            assert_eq!(
                weida_mqtt_auth_request_answer(request, b"proof".as_ptr(), 5),
                0
            );
            // A second answer finds the request spent.
            assert_eq!(
                weida_mqtt_auth_request_answer(request, b"x".as_ptr(), 1),
                -WEIDA_MQTT_ECLOSED
            );
            weida_mqtt_auth_request_drop(request);
        }
        assert_eq!(
            asked.await.expect("the task ends").expect("answered"),
            b"proof"
        );
        // SAFETY: a live queue, dropped once.
        unsafe { weida_mqtt_auth_queue_drop(q) };
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_finish_is_accepted_by_any_answer_and_failed_by_a_refusal() {
        let q = queue(600_000);
        // SAFETY: a live queue.
        let authenticator = unsafe { borrow(q) }.expect("live").authenticator();
        let (accepting, refusing) = (Arc::clone(&authenticator), authenticator);
        let first = tokio::spawn(async move { accepting.finish(Some(b"server-proof")) });
        let request = next(q).await;
        // SAFETY: a live request.
        unsafe {
            assert_eq!(
                weida_mqtt_auth_request_kind(request),
                WEIDA_MQTT_AUTH_FINISH
            );
            assert_eq!(
                weida_mqtt_auth_request_answer(request, std::ptr::null(), 0),
                0
            );
            weida_mqtt_auth_request_drop(request);
        }
        first.await.expect("the task ends").expect("accepted");

        let second = tokio::spawn(async move { refusing.finish(None) });
        let request = next(q).await;
        let mut len = 7;
        // SAFETY: a live request; dropping it unanswered refuses.
        unsafe {
            assert!(weida_mqtt_auth_request_data(request, &mut len).is_null());
            weida_mqtt_auth_request_drop(request);
        }
        let refused = second.await.expect("the task ends").expect_err("refused");
        assert_eq!(fail(refused), -WEIDA_MQTT_EAUTHENTICATION_FAILED);
        // SAFETY: a live queue, dropped once.
        unsafe { weida_mqtt_auth_queue_drop(q) };
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_request_nobody_answers_is_refused_when_its_bound_expires() {
        let q = queue(1);
        // SAFETY: a live queue.
        let authenticator = unsafe { borrow(q) }.expect("live").authenticator();
        let asked = tokio::spawn(async move { authenticator.challenge(None) });
        assert!(matches!(
            asked.await.expect("the task ends"),
            Err(Error::AuthenticationFailed(_))
        ));
        // The request is still queued; a late answer finds it spent.
        let request = next(q).await;
        // SAFETY: a live request and queue, each dropped once.
        unsafe {
            assert_eq!(
                weida_mqtt_auth_request_answer(request, b"late".as_ptr(), 4),
                -WEIDA_MQTT_ECLOSED
            );
            weida_mqtt_auth_request_drop(request);
            weida_mqtt_auth_queue_drop(q);
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_empty_queue_gives_up_and_a_dropped_one_is_closed() {
        let q = queue(1_000);
        let mut request = std::ptr::null_mut();
        // SAFETY: a live queue and a writable out-parameter.
        unsafe {
            assert_eq!(
                weida_mqtt_auth_queue_recv(q, 0, &mut request),
                -WEIDA_MQTT_EAGAIN
            );
            assert!(request.is_null());
            assert_eq!(weida_mqtt_auth_queue_set_bound_ms(q, 5), 0);
            let held = borrow(q).expect("live");
            weida_mqtt_auth_queue_drop(q);
            // The reference this thread still holds keeps the state, and the
            // queue is closed.
            assert_eq!(held.queue.recv(0).err(), Some(-WEIDA_MQTT_ECLOSED));
        }
    }
}
