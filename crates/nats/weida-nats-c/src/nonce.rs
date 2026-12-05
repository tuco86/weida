//! The nonce queue: `SignNonce`, a synchronous callback on the connection's
//! handshake, as a queue of requests the application answers (docs/c/nats.md,
//! "The nonce queue"; docs/c/implementing.md, "Synchronous callbacks: the
//! request queue").

use std::ffi::{c_char, c_int};
use std::time::Duration;

use weida_c_core::value::optional_str;
use weida_c_core::{
    Bridge, CText, Request, RequestQueue, borrow, cstr, guard, guard_ptr, guard_void, into_handle,
    out_ptr, release, request_queue, text_out, write_out,
};
use weida_nats_rs::options::{NonceSignature, Signer};

use crate::error::Nats;

/// What the handshake asks: the server's nonce, exactly as `INFO` carried
/// it.
type Query = Vec<u8>;

/// The application's answer: the signature and, for an NKey, the public key.
type Answer = NonceSignature;

/// A queue of nonce requests the caller answers. Hand it to
/// `weida_nats_connection_connect` (or `_connect_tls`) when the credentials
/// are an NKey or a signed JWT; serve it while the connect op runs. Serve it
/// in the same `weida_nats_poll` set as the op, or on another thread: a
/// caller that only waits on the op deadlocks until the bound refuses.
pub struct weida_nats_nonce_queue {
    queue: RequestQueue<Query, Answer, Nats>,
    bridge: Bridge<Query, Answer>,
}

impl weida_nats_nonce_queue {
    /// The `Signer` a connect takes: a closure that asks this queue. A
    /// request the application refuses, or leaves unanswered past the bound,
    /// is the signer's error and so the connect's `Error::Signature`.
    pub(crate) fn signer(&self) -> Signer {
        let bridge = self.bridge.clone();
        Signer::new(move |nonce| {
            bridge.ask(nonce.to_vec()).ok_or_else(|| {
                "the application refused the nonce request or did not answer it within the \
                 queue's bound"
                    .to_owned()
            })
        })
    }
}

/// One nonce waiting for its signature: what the server sent, and the
/// application's turn.
pub struct weida_nats_nonce_request {
    request: Request<Query, Answer>,
    nonce: CText,
}

/// Creates a queue whose requests expire after `bound_ms` milliseconds (0
/// refuses every request at once; `weida_nats_nonce_queue_set_bound_ms`
/// changes it for later requests). Release the result with
/// `weida_nats_nonce_queue_drop`, which refuses what still waits.
///
/// # Safety
///
/// `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_nonce_queue_new(
    bound_ms: u64,
    out: *mut *mut weida_nats_nonce_queue,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        let (queue, bridge) = request_queue(Duration::from_millis(bound_ms));
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, into_handle(weida_nats_nonce_queue { queue, bridge })) };
        Ok(0)
    })
}

/// Sets the bound of every request asked from now on, in milliseconds.
///
/// # Safety
///
/// `q` is NULL or a live queue.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_nonce_queue_set_bound_ms(
    q: *const weida_nats_nonce_queue,
    ms: u64,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        unsafe { borrow(q) }?.queue.set_bound_ms(ms);
        Ok(0)
    })
}

/// The queue's readiness descriptor (R11): readable when the next
/// `weida_nats_nonce_queue_recv` will not block.
///
/// # Safety
///
/// `q` is NULL or a live queue; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_nonce_queue_fd(
    q: *const weida_nats_nonce_queue,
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
/// to `out`; `-WEIDA_NATS_EAGAIN` when none came, `-WEIDA_NATS_ECLOSED`
/// once the queue was dropped. Release the request with
/// `weida_nats_nonce_request_drop`.
///
/// # Safety
///
/// `q` is NULL or a live queue; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_nonce_queue_recv(
    q: *const weida_nats_nonce_queue,
    timeout_ms: i64,
    out: *mut *mut weida_nats_nonce_request,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let q = unsafe { borrow(q) }?;
        // The queue's own bridge is alive for as long as this handle is, so
        // `None` (every bridge gone) cannot happen here.
        let request = q.queue.recv(timeout_ms)?.ok_or_else(weida_c_core::closed)?;
        let nonce = CText::new(request.query().as_slice());
        // SAFETY: `out` passed `out_ptr`.
        unsafe {
            write_out(
                out,
                into_handle(weida_nats_nonce_request { request, nonce }),
            )
        };
        Ok(0)
    })
}

/// Ends the queue and releases the caller's reference: a request still in it
/// is refused, every later one is refused at once, and a `recv` waiting on
/// it returns `-WEIDA_NATS_ECLOSED`. A connect that holds the queue's signer
/// fails with `-WEIDA_NATS_ESIGNATURE`. NULL does nothing.
///
/// # Safety
///
/// `q` is NULL or a live queue, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_nonce_queue_drop(q: *mut weida_nats_nonce_queue) {
    guard_void(|| {
        // SAFETY: forwarded from this function's contract.
        if let Some(q) = unsafe { release(q) } {
            q.queue.close();
        }
    });
}

/// The server's nonce, exactly as `INFO` carried it (R7 string getter): the
/// octets the signature is made over, with no decoding, trimming or
/// re-encoding. Valid until the request is dropped; NULL for NULL.
///
/// # Safety
///
/// `r` is NULL or a live request; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_nonce_request_nonce(
    r: *const weida_nats_nonce_request,
    len_out: *mut usize,
) -> *const c_char {
    guard_ptr(|| {
        // SAFETY: forwarded from this function's contract.
        let Ok(r) = (unsafe { borrow(r) }) else {
            return std::ptr::null();
        };
        // SAFETY: forwarded from this function's contract; the text lives as
        // long as the handle.
        unsafe { text_out(Some(&r.nonce), len_out) }
    })
}

/// Answers the request once with the signature the application made
/// (`NonceSignature::signature`, base64url as `CONNECT.sig` carries it) and
/// the public key beside it (`NonceSignature::public_key`, `CONNECT.nkey`;
/// NULL where the identity travels in a JWT). An NKey connect whose answer
/// has no public key fails with `-WEIDA_NATS_ESIGNATURE`.
/// `-WEIDA_NATS_ECLOSED` when the request was answered or refused already,
/// or no longer waits because its bound expired.
///
/// # Safety
///
/// `r` is NULL or a live request; `signature` is NULL or a NUL-terminated
/// string; `public_key` is NULL or a NUL-terminated string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_nonce_request_answer(
    r: *const weida_nats_nonce_request,
    signature: *const c_char,
    public_key: *const c_char,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let (r, signature, public_key) = unsafe {
            (
                borrow(r)?,
                cstr(signature)?.to_owned(),
                optional_str(public_key)?,
            )
        };
        r.request.answer(NonceSignature {
            signature,
            public_key,
        })?;
        Ok(0)
    })
}

/// Refuses the request: the connect fails with `-WEIDA_NATS_ESIGNATURE`.
/// Dropping the request unanswered does the same.
///
/// # Safety
///
/// `r` is NULL or a live request.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_nonce_request_refuse(
    r: *const weida_nats_nonce_request,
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
pub unsafe extern "C" fn weida_nats_nonce_request_drop(r: *mut weida_nats_nonce_request) {
    // SAFETY: forwarded from this function's contract.
    guard_void(|| drop(unsafe { release(r) }));
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::{WEIDA_NATS_ESIGNATURE, fail};
    use crate::machinery::{WEIDA_NATS_EAGAIN, WEIDA_NATS_ECLOSED};
    use std::time::Duration;
    use weida_nats_rs::Error;

    const WAIT: Duration = Duration::from_secs(5);

    fn queue(bound_ms: u64) -> *mut weida_nats_nonce_queue {
        let mut q = std::ptr::null_mut();
        // SAFETY: a writable out-parameter.
        assert_eq!(unsafe { weida_nats_nonce_queue_new(bound_ms, &mut q) }, 0);
        q
    }

    /// The next request, once the asking task has queued it.
    async fn next(q: *const weida_nats_nonce_queue) -> *mut weida_nats_nonce_request {
        let mut request = std::ptr::null_mut();
        weida_testkit::until("a request is queued", WAIT, || {
            // SAFETY: a live queue and a writable out-parameter.
            unsafe { weida_nats_nonce_queue_recv(q, 0, &mut request) == 0 }
        })
        .await;
        request
    }

    /// The signer as the handshake calls it: a synchronous closure on a
    /// reactor thread.
    fn sign_on_a_worker(
        signer: Signer,
        nonce: &'static [u8],
    ) -> tokio::task::JoinHandle<Result<NonceSignature, String>> {
        tokio::spawn(async move { signer.sign(nonce) })
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_nonce_is_answered_by_the_applications_signature() {
        let q = queue(600_000);
        // SAFETY: a live queue.
        let signer = unsafe { borrow(q) }.expect("live").signer();
        let asked = sign_on_a_worker(signer, b"nonce-0123_-");

        let request = next(q).await;
        // SAFETY: a live request; the answer is NUL-terminated strings.
        unsafe {
            let mut len = 0;
            let nonce = weida_nats_nonce_request_nonce(request, &mut len);
            assert_eq!(
                std::slice::from_raw_parts(nonce.cast::<u8>(), len),
                b"nonce-0123_-"
            );
            assert_eq!(
                weida_nats_nonce_request_answer(request, c"c2ln".as_ptr(), c"UPUB".as_ptr()),
                0
            );
            // A second answer finds the request spent.
            assert_eq!(
                weida_nats_nonce_request_answer(request, c"x".as_ptr(), std::ptr::null()),
                -WEIDA_NATS_ECLOSED
            );
            weida_nats_nonce_request_drop(request);
        }
        let signature = asked.await.expect("the task ends").expect("answered");
        assert_eq!(signature.signature, "c2ln");
        assert_eq!(signature.public_key.as_deref(), Some("UPUB"));
        // SAFETY: a live queue, dropped once.
        unsafe { weida_nats_nonce_queue_drop(q) };
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_refused_request_is_the_signers_error() {
        let q = queue(600_000);
        // SAFETY: a live queue.
        let signer = unsafe { borrow(q) }.expect("live").signer();
        let asked = sign_on_a_worker(signer, b"n");
        let request = next(q).await;
        // SAFETY: a live request, dropped unanswered, which refuses.
        unsafe { weida_nats_nonce_request_drop(request) };
        let refused = asked.await.expect("the task ends").expect_err("refused");
        assert!(refused.contains("refused"), "{refused}");
        assert_eq!(fail(Error::Signature(refused)), -WEIDA_NATS_ESIGNATURE);
        // SAFETY: a live queue, dropped once.
        unsafe { weida_nats_nonce_queue_drop(q) };
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_request_nobody_answers_is_refused_when_its_bound_expires() {
        let q = queue(1);
        // SAFETY: a live queue.
        let signer = unsafe { borrow(q) }.expect("live").signer();
        let asked = sign_on_a_worker(signer, b"n");
        assert!(asked.await.expect("the task ends").is_err());
        // The request is still queued; a late answer finds it spent.
        let request = next(q).await;
        // SAFETY: a live request and queue, each dropped once.
        unsafe {
            assert_eq!(
                weida_nats_nonce_request_answer(request, c"late".as_ptr(), std::ptr::null()),
                -WEIDA_NATS_ECLOSED
            );
            weida_nats_nonce_request_drop(request);
            weida_nats_nonce_queue_drop(q);
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_empty_queue_gives_up_and_a_dropped_one_is_closed() {
        let q = queue(1_000);
        let mut request = std::ptr::null_mut();
        // SAFETY: a live queue and a writable out-parameter.
        unsafe {
            assert_eq!(
                weida_nats_nonce_queue_recv(q, 0, &mut request),
                -WEIDA_NATS_EAGAIN
            );
            assert!(request.is_null());
            assert_eq!(weida_nats_nonce_queue_set_bound_ms(q, 5), 0);
            let held = borrow(q).expect("live");
            weida_nats_nonce_queue_drop(q);
            // The reference this thread still holds keeps the state, and the
            // queue is closed.
            assert_eq!(held.queue.recv(0).err(), Some(-WEIDA_NATS_ECLOSED));
        }
    }
}
