//! Round trips through the C ABI's exports between sockets of one context,
//! over `inproc`, loopback `tcp`, `ipc` and `tls+tcp`, called the way a C
//! program calls them: raw pointers, status codes, out-parameters and
//! descriptors. The peer is the library's own other end, as in the C smoke:
//! nothing external.

use std::ffi::{CStr, CString, c_char, c_int};
use std::ptr::{null, null_mut};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use weida_nng::*;

/// The expected time of one wait: past it a wait reports and goes on.
const WAIT: Duration = Duration::from_secs(10);

/// A pointer moved to another thread; the ABI makes every handle usable from
/// any thread (R5).
struct Sent<T>(*mut T);
// SAFETY: see above.
unsafe impl<T> Send for Sent<T> {}

fn last_message() -> String {
    // SAFETY: read on the thread that failed, before its next failure.
    let text = unsafe { weida_nng_last_error_message() };
    if text.is_null() {
        return "(no error recorded)".to_owned();
    }
    // SAFETY: a non-NULL message is a NUL-terminated string.
    unsafe { CStr::from_ptr(text) }
        .to_string_lossy()
        .into_owned()
}

#[track_caller]
fn ok(rc: c_int) {
    assert_eq!(rc, 0, "failed with {rc}: {}", last_message());
}

/// Calls `attempt` with a short timeout until it stops answering
/// `-WEIDA_NNG_EAGAIN`, reporting past the expected time.
fn settle(what: &str, mut attempt: impl FnMut(i64) -> c_int) -> c_int {
    let mut rc = -WEIDA_NNG_EAGAIN;
    weida_testkit::poll_until(what, WAIT, || {
        rc = attempt(20);
        rc != -WEIDA_NNG_EAGAIN
    });
    rc
}

fn c(text: &str) -> CString {
    CString::new(text).expect("no NUL")
}

fn text(ptr: *const c_char, len: usize) -> String {
    assert!(!ptr.is_null());
    // SAFETY: a getter's non-NULL result points to `len` bytes.
    String::from_utf8(unsafe { std::slice::from_raw_parts(ptr.cast::<u8>(), len) }.to_vec())
        .expect("UTF-8")
}

fn context() -> *mut weida_nng_context {
    let mut ctx = null_mut();
    // SAFETY: a writable out-parameter.
    ok(unsafe { weida_nng_context_owned(2, &mut ctx) });
    ctx
}

/// The body of a received message, and the message released.
fn body_of(m: *mut weida_nng_message) -> Vec<u8> {
    let mut len = 0;
    // SAFETY: a live message; the bytes are read before it is dropped.
    unsafe {
        let data = weida_nng_message_body(m, &mut len);
        let body = std::slice::from_raw_parts(data, len).to_vec();
        weida_nng_message_drop(m);
        body
    }
}

static NAMES: AtomicUsize = AtomicUsize::new(0);

/// A name no other test of this process uses.
fn unique(kind: &str) -> String {
    format!(
        "{kind}-{}-{}",
        std::process::id(),
        NAMES.fetch_add(1, Ordering::Relaxed)
    )
}

/// The wrappers of one socket type's common surface: made, listening,
/// dialling, dropped.
macro_rules! cooked {
    ($m:ident, $sock:ty, $new:ident, $listen:ident, $listen_wait:ident, $listen_drop:ident,
     $dial:ident, $dial_wait:ident, $dial_drop:ident, $drop:ident) => {
        #[allow(dead_code)]
        mod $m {
            use super::*;

            pub(super) fn new(ctx: *mut weida_nng_context) -> *mut $sock {
                with(ctx, null())
            }

            pub(super) fn with(
                ctx: *mut weida_nng_context,
                options: *const weida_nng_socket_options,
            ) -> *mut $sock {
                let mut h = null_mut();
                // SAFETY: live handles and a writable out-parameter.
                ok(unsafe { $new(ctx, options, &mut h) });
                h
            }

            /// Listens and returns the URL actually bound.
            pub(super) fn listen(h: *mut $sock, url: &str) -> String {
                let url = c(url);
                let (mut op, mut listener) = (null_mut(), null_mut());
                // SAFETY: live handles, a C string and writable out-parameters.
                unsafe {
                    ok($listen(h, url.as_ptr(), &mut op));
                    ok(settle("the listen", |t| $listen_wait(op, t, &mut listener)));
                    $listen_drop(op);
                    let mut len = 0;
                    let bound = weida_nng_listener_url(listener, &mut len);
                    let bound = text(bound, len);
                    weida_nng_listener_drop(listener);
                    bound
                }
            }

            /// Dials and waits for the peer's protocol header.
            pub(super) fn dial(h: *mut $sock, url: &str) -> c_int {
                let url = c(url);
                let (mut op, mut dialer) = (null_mut(), null_mut());
                // SAFETY: live handles, a C string and writable out-parameters.
                unsafe {
                    ok($dial(h, url.as_ptr(), &mut op));
                    let rc = settle("the dial", |t| $dial_wait(op, t, &mut dialer));
                    $dial_drop(op);
                    if rc == 0 {
                        weida_nng_dialer_drop(dialer);
                    }
                    rc
                }
            }

            pub(super) fn drop(h: *mut $sock) {
                // SAFETY: a live socket, dropped once.
                unsafe { $drop(h) };
            }
        }
    };
}

cooked!(
    req,
    weida_nng_req_socket,
    weida_nng_req_socket_new,
    weida_nng_req_socket_listen,
    weida_nng_req_socket_listen_op_wait,
    weida_nng_req_socket_listen_op_drop,
    weida_nng_req_socket_dial,
    weida_nng_req_socket_dial_op_wait,
    weida_nng_req_socket_dial_op_drop,
    weida_nng_req_socket_drop
);
cooked!(
    rep,
    weida_nng_rep_socket,
    weida_nng_rep_socket_new,
    weida_nng_rep_socket_listen,
    weida_nng_rep_socket_listen_op_wait,
    weida_nng_rep_socket_listen_op_drop,
    weida_nng_rep_socket_dial,
    weida_nng_rep_socket_dial_op_wait,
    weida_nng_rep_socket_dial_op_drop,
    weida_nng_rep_socket_drop
);
cooked!(
    push,
    weida_nng_push_socket,
    weida_nng_push_socket_new,
    weida_nng_push_socket_listen,
    weida_nng_push_socket_listen_op_wait,
    weida_nng_push_socket_listen_op_drop,
    weida_nng_push_socket_dial,
    weida_nng_push_socket_dial_op_wait,
    weida_nng_push_socket_dial_op_drop,
    weida_nng_push_socket_drop
);
cooked!(
    pull,
    weida_nng_pull_socket,
    weida_nng_pull_socket_new,
    weida_nng_pull_socket_listen,
    weida_nng_pull_socket_listen_op_wait,
    weida_nng_pull_socket_listen_op_drop,
    weida_nng_pull_socket_dial,
    weida_nng_pull_socket_dial_op_wait,
    weida_nng_pull_socket_dial_op_drop,
    weida_nng_pull_socket_drop
);
cooked!(
    publisher,
    weida_nng_pub_socket,
    weida_nng_pub_socket_new,
    weida_nng_pub_socket_listen,
    weida_nng_pub_socket_listen_op_wait,
    weida_nng_pub_socket_listen_op_drop,
    weida_nng_pub_socket_dial,
    weida_nng_pub_socket_dial_op_wait,
    weida_nng_pub_socket_dial_op_drop,
    weida_nng_pub_socket_drop
);
cooked!(
    subscriber,
    weida_nng_sub_socket,
    weida_nng_sub_socket_new,
    weida_nng_sub_socket_listen,
    weida_nng_sub_socket_listen_op_wait,
    weida_nng_sub_socket_listen_op_drop,
    weida_nng_sub_socket_dial,
    weida_nng_sub_socket_dial_op_wait,
    weida_nng_sub_socket_dial_op_drop,
    weida_nng_sub_socket_drop
);
cooked!(
    pair0,
    weida_nng_pair0_socket,
    weida_nng_pair0_socket_new,
    weida_nng_pair0_socket_listen,
    weida_nng_pair0_socket_listen_op_wait,
    weida_nng_pair0_socket_listen_op_drop,
    weida_nng_pair0_socket_dial,
    weida_nng_pair0_socket_dial_op_wait,
    weida_nng_pair0_socket_dial_op_drop,
    weida_nng_pair0_socket_drop
);
cooked!(
    pair1,
    weida_nng_pair1_socket,
    weida_nng_pair1_socket_new,
    weida_nng_pair1_socket_listen,
    weida_nng_pair1_socket_listen_op_wait,
    weida_nng_pair1_socket_listen_op_drop,
    weida_nng_pair1_socket_dial,
    weida_nng_pair1_socket_dial_op_wait,
    weida_nng_pair1_socket_dial_op_drop,
    weida_nng_pair1_socket_drop
);
cooked!(
    surveyor,
    weida_nng_surveyor_socket,
    weida_nng_surveyor_socket_new,
    weida_nng_surveyor_socket_listen,
    weida_nng_surveyor_socket_listen_op_wait,
    weida_nng_surveyor_socket_listen_op_drop,
    weida_nng_surveyor_socket_dial,
    weida_nng_surveyor_socket_dial_op_wait,
    weida_nng_surveyor_socket_dial_op_drop,
    weida_nng_surveyor_socket_drop
);
cooked!(
    respondent,
    weida_nng_respondent_socket,
    weida_nng_respondent_socket_new,
    weida_nng_respondent_socket_listen,
    weida_nng_respondent_socket_listen_op_wait,
    weida_nng_respondent_socket_listen_op_drop,
    weida_nng_respondent_socket_dial,
    weida_nng_respondent_socket_dial_op_wait,
    weida_nng_respondent_socket_dial_op_drop,
    weida_nng_respondent_socket_drop
);
cooked!(
    bus,
    weida_nng_bus_socket,
    weida_nng_bus_socket_new,
    weida_nng_bus_socket_listen,
    weida_nng_bus_socket_listen_op_wait,
    weida_nng_bus_socket_listen_op_drop,
    weida_nng_bus_socket_dial,
    weida_nng_bus_socket_dial_op_wait,
    weida_nng_bus_socket_dial_op_drop,
    weida_nng_bus_socket_drop
);

/// Sends `data` on a REQ socket and waits for the send.
fn req_send(h: *mut weida_nng_req_socket, data: &[u8]) {
    let mut op = null_mut();
    // SAFETY: live handles and writable out-parameters.
    unsafe {
        ok(weida_nng_req_socket_send(
            h,
            data.as_ptr(),
            data.len(),
            &mut op,
        ));
        ok(settle("the request", |t| {
            weida_nng_req_socket_send_op_wait(op, t)
        }));
        weida_nng_req_socket_send_op_drop(op);
    }
}

fn req_recv(h: *mut weida_nng_req_socket) -> Vec<u8> {
    let mut m = null_mut();
    // SAFETY: a live socket and a writable out-parameter.
    ok(settle("the reply", |t| unsafe {
        weida_nng_req_socket_recv(h, t, &mut m)
    }));
    body_of(m)
}

fn rep_recv(h: *mut weida_nng_rep_socket) -> Vec<u8> {
    let mut m = null_mut();
    // SAFETY: a live socket and a writable out-parameter.
    ok(settle("the request", |t| unsafe {
        weida_nng_rep_socket_recv(h, t, &mut m)
    }));
    body_of(m)
}

fn rep_send(h: *mut weida_nng_rep_socket, data: &[u8]) {
    let mut op = null_mut();
    // SAFETY: live handles and writable out-parameters.
    unsafe {
        ok(weida_nng_rep_socket_send(
            h,
            data.as_ptr(),
            data.len(),
            &mut op,
        ));
        ok(settle("the reply send", |t| {
            weida_nng_rep_socket_send_op_wait(op, t)
        }));
        weida_nng_rep_socket_send_op_drop(op);
    }
}

/// One request and one reply between a REP socket listening on `url` and a
/// REQ socket dialling it.
fn request_and_reply(url: &str) {
    let ctx = context();
    let rep = rep::new(ctx);
    let bound = rep::listen(rep, url);
    let req = req::new(ctx);
    ok(req::dial(req, &bound));

    req_send(req, b"ping");
    assert_eq!(rep_recv(rep), b"ping");
    rep_send(rep, b"pong");
    assert_eq!(req_recv(req), b"pong");

    // SAFETY: live handles, dropped once.
    unsafe {
        assert_eq!(weida_nng_req_socket_pipe_count(req), 1);
        assert_eq!(weida_nng_rep_socket_pipe_count(rep), 1);
    }
    req::drop(req);
    rep::drop(rep);
    // SAFETY: a live context, dropped once.
    unsafe { weida_nng_context_drop(ctx) };
}

#[test]
fn a_request_is_answered_over_inproc() {
    request_and_reply(&format!("inproc://{}", unique("reqrep")));
}

#[test]
fn a_request_is_answered_over_loopback_tcp() {
    request_and_reply("tcp://127.0.0.1:0");
}

#[cfg(unix)]
#[test]
fn a_request_is_answered_over_ipc() {
    let path = std::env::temp_dir().join(unique("weida-nng-c-ipc"));
    request_and_reply(&format!("ipc://{}", path.display()));
    let _ = std::fs::remove_file(path);
}

#[test]
fn a_listener_reports_the_port_behind_a_wildcard() {
    let ctx = context();
    let rep = rep::new(ctx);
    let (mut op, mut listener, mut endpoint) = (null_mut(), null_mut(), null_mut());
    let url = c("tcp://127.0.0.1:0");
    let mut port = 0u16;
    // SAFETY: live handles, a C string and writable out-parameters.
    unsafe {
        ok(weida_nng_rep_socket_listen(rep, url.as_ptr(), &mut op));
        ok(settle("the listen", |t| {
            weida_nng_rep_socket_listen_op_wait(op, t, &mut listener)
        }));
        ok(weida_nng_listener_endpoint(listener, &mut endpoint));
        assert_eq!(weida_nng_endpoint_has_wildcard_port(endpoint), 0);
        assert_eq!(weida_nng_endpoint_port(endpoint, &mut port), 1);
        assert_ne!(port, 0);
        weida_nng_endpoint_drop(endpoint);
        // A second listener on the bound address is refused.
        let (mut again, mut second) = (null_mut(), null_mut());
        let mut len = 0;
        let bound = c(&text(weida_nng_listener_url(listener, &mut len), len));
        ok(weida_nng_rep_socket_listen(rep, bound.as_ptr(), &mut again));
        assert_eq!(
            settle("the second listen", |t| {
                weida_nng_rep_socket_listen_op_wait(again, t, &mut second)
            }),
            -WEIDA_NNG_EADDRINUSE
        );
        weida_nng_rep_socket_listen_op_drop(again);
        ok(weida_nng_listener_close(listener));
        weida_nng_listener_drop(listener);
        weida_nng_rep_socket_listen_op_drop(op);
    }
    rep::drop(rep);
    // SAFETY: a live context, dropped once.
    unsafe { weida_nng_context_drop(ctx) };
}

#[test]
fn a_dial_to_a_port_nobody_listens_on_is_refused() {
    let ctx = context();
    // A port that was just free: bind, read, close.
    let free = {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("a free port");
        listener.local_addr().expect("an address").port()
    };
    let req = req::new(ctx);
    assert_eq!(
        req::dial(req, &format!("tcp://127.0.0.1:{free}")),
        -WEIDA_NNG_ECONNREFUSED
    );
    req::drop(req);
    // SAFETY: a live context, dropped once.
    unsafe { weida_nng_context_drop(ctx) };
}

#[test]
fn contexts_of_one_replier_serve_requests_in_parallel() {
    let ctx = context();
    let rep = rep::new(ctx);
    let bound = rep::listen(rep, &format!("inproc://{}", unique("contexts")));
    let req = req::new(ctx);
    ok(req::dial(req, &bound));

    let (mut first, mut second) = (null_mut(), null_mut());
    let (mut one, mut two) = (null_mut(), null_mut());
    let (mut a, mut b) = (null_mut(), null_mut());
    // SAFETY: live handles and writable out-parameters throughout.
    unsafe {
        ok(weida_nng_req_socket_context(req, &mut first));
        ok(weida_nng_req_socket_context(req, &mut second));
        ok(weida_nng_rep_socket_context(rep, &mut one));
        ok(weida_nng_rep_socket_context(rep, &mut two));
        for (ctx, data) in [(first, b"one"), (second, b"two")] {
            let mut op = null_mut();
            ok(weida_nng_req_ctx_send(ctx, data.as_ptr(), 3, &mut op));
            ok(settle("the request", |t| {
                weida_nng_req_ctx_send_op_wait(op, t)
            }));
            weida_nng_req_ctx_send_op_drop(op);
        }
        // Both requests are in before either is answered.
        ok(settle("the first request", |t| {
            weida_nng_rep_ctx_recv(one, t, &mut a)
        }));
        ok(settle("the second request", |t| {
            weida_nng_rep_ctx_recv(two, t, &mut b)
        }));
        let (a, b) = (body_of(a), body_of(b));
        for (ctx, request) in [(one, a), (two, b)] {
            let mut reply = request.clone();
            reply.extend_from_slice(b"!");
            let mut op = null_mut();
            ok(weida_nng_rep_ctx_send(
                ctx,
                reply.as_ptr(),
                reply.len(),
                &mut op,
            ));
            ok(settle("the reply", |t| {
                weida_nng_rep_ctx_send_op_wait(op, t)
            }));
            weida_nng_rep_ctx_send_op_drop(op);
        }
        let (mut x, mut y) = (null_mut(), null_mut());
        ok(settle("the first reply", |t| {
            weida_nng_req_ctx_recv(first, t, &mut x)
        }));
        ok(settle("the second reply", |t| {
            weida_nng_req_ctx_recv(second, t, &mut y)
        }));
        assert_eq!(body_of(x), b"one!");
        assert_eq!(body_of(y), b"two!");
        weida_nng_req_ctx_drop(first);
        weida_nng_req_ctx_drop(second);
        weida_nng_rep_ctx_drop(one);
        weida_nng_rep_ctx_drop(two);
    }
    req::drop(req);
    rep::drop(rep);
    // SAFETY: a live context, dropped once.
    unsafe { weida_nng_context_drop(ctx) };
}

#[test]
fn a_message_is_pushed_and_pulled() {
    let ctx = context();
    let pull = pull::new(ctx);
    let bound = pull::listen(pull, "tcp://127.0.0.1:0");
    let push = push::new(ctx);
    ok(push::dial(push, &bound));

    for payload in [&b"first"[..], b"second"] {
        let mut op = null_mut();
        // SAFETY: live handles and writable out-parameters.
        unsafe {
            ok(weida_nng_push_socket_send(
                push,
                payload.as_ptr(),
                payload.len(),
                &mut op,
            ));
            ok(settle("the push", |t| {
                weida_nng_push_socket_send_op_wait(op, t)
            }));
            weida_nng_push_socket_send_op_drop(op);
        }
    }
    for expected in [&b"first"[..], b"second"] {
        let mut m = null_mut();
        // SAFETY: a live socket and a writable out-parameter.
        ok(settle("the pull", |t| unsafe {
            weida_nng_pull_socket_recv(pull, t, &mut m)
        }));
        assert_eq!(body_of(m), expected);
    }
    push::drop(push);
    pull::drop(pull);
    // SAFETY: a live context, dropped once.
    unsafe { weida_nng_context_drop(ctx) };
}

#[test]
fn a_subscriber_receives_only_what_matches_its_prefix() {
    let ctx = context();
    let publisher = publisher::new(ctx);
    let bound = publisher::listen(publisher, "tcp://127.0.0.1:0");
    let subscriber = subscriber::new(ctx);
    // SAFETY: live handles throughout.
    unsafe {
        ok(weida_nng_sub_socket_subscribe(
            subscriber,
            b"a.".as_ptr(),
            2,
        ));
    }
    ok(subscriber::dial(subscriber, &bound));
    weida_testkit::poll_until("the publisher sees the subscriber", WAIT, || {
        // SAFETY: a live socket.
        unsafe { weida_nng_pub_socket_pipe_count(publisher) == 1 }
    });

    let (mut queued, mut dropped) = (0usize, 0usize);
    // SAFETY: live handles and writable out-parameters throughout.
    unsafe {
        ok(weida_nng_pub_socket_send(
            publisher,
            b"b.skipped".as_ptr(),
            9,
            &mut queued,
            &mut dropped,
        ));
        assert_eq!((queued, dropped), (1, 0));
        ok(weida_nng_pub_socket_send(
            publisher,
            b"a.wanted".as_ptr(),
            8,
            &mut queued,
            &mut dropped,
        ));
        assert_eq!((queued, dropped), (1, 0));
        let mut m = null_mut();
        ok(settle("the publication", |t| {
            weida_nng_sub_socket_recv(subscriber, t, &mut m)
        }));
        assert_eq!(body_of(m), b"a.wanted");
        assert_eq!(weida_nng_sub_socket_discarded(subscriber), 1);
    }
    subscriber::drop(subscriber);
    publisher::drop(publisher);
    // SAFETY: a live context, dropped once.
    unsafe { weida_nng_context_drop(ctx) };
}

/// Both directions of a pair, over `inproc`.
macro_rules! pair_test {
    ($name:ident, $m:ident, $send:ident, $send_wait:ident, $send_drop:ident, $recv:ident) => {
        #[test]
        fn $name() {
            let ctx = context();
            let one = $m::new(ctx);
            let bound = $m::listen(one, &format!("inproc://{}", unique("pair")));
            let two = $m::new(ctx);
            ok($m::dial(two, &bound));
            for (from, to, payload) in [(one, two, &b"left"[..]), (two, one, b"right")] {
                let mut op = null_mut();
                let mut m = null_mut();
                // SAFETY: live handles and writable out-parameters.
                unsafe {
                    ok($send(from, payload.as_ptr(), payload.len(), &mut op));
                    ok(settle("the send", |t| $send_wait(op, t)));
                    $send_drop(op);
                    ok(settle("the receive", |t| $recv(to, t, &mut m)));
                }
                assert_eq!(body_of(m), payload);
            }
            $m::drop(one);
            $m::drop(two);
            // SAFETY: a live context, dropped once.
            unsafe { weida_nng_context_drop(ctx) };
        }
    };
}

pair_test!(
    pair_v0_carries_a_message_each_way,
    pair0,
    weida_nng_pair0_socket_send,
    weida_nng_pair0_socket_send_op_wait,
    weida_nng_pair0_socket_send_op_drop,
    weida_nng_pair0_socket_recv
);
pair_test!(
    pair_v1_carries_a_message_each_way,
    pair1,
    weida_nng_pair1_socket_send,
    weida_nng_pair1_socket_send_op_wait,
    weida_nng_pair1_socket_send_op_drop,
    weida_nng_pair1_socket_recv
);

#[test]
fn a_survey_is_answered_and_then_ends_at_its_deadline() {
    let ctx = context();
    let mut options = null_mut();
    // SAFETY: a writable out-parameter and a live handle.
    unsafe {
        ok(weida_nng_socket_options_new(&mut options));
        ok(weida_nng_socket_options_set_survey_time_ms(options, 500));
    }
    let surveyor = surveyor::with(ctx, options);
    let bound = surveyor::listen(surveyor, &format!("inproc://{}", unique("survey")));
    let respondent = respondent::new(ctx);
    ok(respondent::dial(respondent, &bound));
    weida_testkit::poll_until("the surveyor sees the respondent", WAIT, || {
        // SAFETY: a live socket.
        unsafe { weida_nng_surveyor_socket_pipe_count(surveyor) == 1 }
    });

    // SAFETY: live handles and writable out-parameters throughout.
    unsafe {
        assert_eq!(weida_nng_surveyor_socket_survey_time_us(surveyor), 500_000);
        let mut op = null_mut();
        ok(weida_nng_surveyor_socket_send(
            surveyor,
            b"who?".as_ptr(),
            4,
            &mut op,
        ));
        ok(settle("the survey", |t| {
            weida_nng_surveyor_socket_send_op_wait(op, t)
        }));
        weida_nng_surveyor_socket_send_op_drop(op);

        let mut m = null_mut();
        ok(settle("the survey at the respondent", |t| {
            weida_nng_respondent_socket_recv(respondent, t, &mut m)
        }));
        assert_eq!(body_of(m), b"who?");
        let mut answer = null_mut();
        ok(weida_nng_respondent_socket_send(
            respondent,
            b"me".as_ptr(),
            2,
            &mut answer,
        ));
        ok(settle("the response", |t| {
            weida_nng_respondent_socket_send_op_wait(answer, t)
        }));
        weida_nng_respondent_socket_send_op_drop(answer);

        ok(settle("the response at the surveyor", |t| {
            weida_nng_surveyor_socket_recv(surveyor, t, &mut m)
        }));
        assert_eq!(body_of(m), b"me");
        // No second response comes: the deadline ends the survey, and a
        // receive after it says so.
        assert_eq!(
            settle("the deadline", |t| weida_nng_surveyor_socket_recv(
                surveyor, t, &mut m
            )),
            -WEIDA_NNG_ETIMEDOUT
        );
        assert_eq!(
            weida_nng_surveyor_socket_recv(surveyor, 0, &mut m),
            -WEIDA_NNG_ESTATE
        );
        weida_nng_socket_options_drop(options);
    }
    surveyor::drop(surveyor);
    respondent::drop(respondent);
    // SAFETY: a live context, dropped once.
    unsafe { weida_nng_context_drop(ctx) };
}

#[test]
fn a_bus_node_hears_its_direct_peer_and_a_rebroadcast_skips_the_sender() {
    let ctx = context();
    let left = bus::new(ctx);
    let bound = bus::listen(left, &format!("inproc://{}", unique("bus")));
    let right = bus::new(ctx);
    ok(bus::dial(right, &bound));
    weida_testkit::poll_until("the bus nodes see each other", WAIT, || {
        // SAFETY: live sockets.
        unsafe {
            weida_nng_bus_socket_pipe_count(left) == 1
                && weida_nng_bus_socket_pipe_count(right) == 1
        }
    });
    let (mut queued, mut dropped) = (0usize, 0usize);
    let mut m = null_mut();
    let mut pipe = 0u32;
    // SAFETY: live handles and writable out-parameters throughout.
    unsafe {
        ok(weida_nng_bus_socket_send(
            left,
            b"hello".as_ptr(),
            5,
            &mut queued,
            &mut dropped,
        ));
        assert_eq!((queued, dropped), (1, 0));
        ok(settle("the bus message", |t| {
            weida_nng_bus_socket_recv(right, t, &mut m)
        }));
        assert_eq!(weida_nng_bus_ingress_of(m, &mut pipe), 1);
        // Re-broadcasting excludes the pipe it arrived on: the only peer.
        ok(weida_nng_bus_socket_rebroadcast(
            right,
            m,
            &mut queued,
            &mut dropped,
        ));
        assert_eq!((queued, dropped), (0, 0));
        assert_eq!(weida_nng_message_equals(m, m), 1);
        weida_nng_message_drop(m);
    }
    bus::drop(left);
    bus::drop(right);
    // SAFETY: a live context, dropped once.
    unsafe { weida_nng_context_drop(ctx) };
}

#[test]
fn a_receive_timeout_option_ends_a_receive_with_etimedout() {
    let ctx = context();
    let mut options = null_mut();
    // SAFETY: a writable out-parameter and live handles.
    unsafe {
        ok(weida_nng_socket_options_new(&mut options));
        ok(weida_nng_socket_options_set_recv_timeout_ms(options, 50));
    }
    let pull = pull::with(ctx, options);
    let mut m = null_mut();
    // SAFETY: live handles and writable out-parameters.
    unsafe {
        // Waits for ever on the call's own timeout: the option decides.
        assert_eq!(
            weida_nng_pull_socket_recv(pull, -1, &mut m),
            -WEIDA_NNG_ETIMEDOUT
        );
        assert_eq!(
            weida_nng_pull_socket_recv(pull, 0, &mut m),
            -WEIDA_NNG_EAGAIN
        );
        weida_nng_socket_options_drop(options);
    }
    pull::drop(pull);
    // SAFETY: a live context, dropped once.
    unsafe { weida_nng_context_drop(ctx) };
}

#[test]
fn descriptors_follow_their_handles_in_one_poll_set() {
    let ctx = context();
    let pull = pull::new(ctx);
    let bound = pull::listen(pull, &format!("inproc://{}", unique("poll")));
    let push = push::new(ctx);
    ok(push::dial(push, &bound));

    let (mut recv_fd, mut send_fd) = (-1i64, -1i64);
    let (mut op, mut m) = (null_mut(), null_mut());
    // SAFETY: live handles and writable out-parameters throughout.
    unsafe {
        ok(weida_nng_pull_socket_recv_fd(pull, &mut recv_fd));
        // The descriptor is raised when first asked for, so the first try may
        // find nothing (R11). Nothing was sent yet: this try finds nothing
        // and starts the take that the arrival wakes.
        assert_eq!(
            weida_nng_pull_socket_recv(pull, 0, &mut m),
            -WEIDA_NNG_EAGAIN
        );
        ok(weida_nng_push_socket_send(push, b"x".as_ptr(), 1, &mut op));
        ok(weida_nng_push_socket_send_op_fd(op, &mut send_fd));
        let mut items = [
            weida_nng_poll_item {
                fd: recv_fd,
                events: WEIDA_NNG_POLLIN,
                revents: 0,
            },
            weida_nng_poll_item {
                fd: send_fd,
                events: WEIDA_NNG_POLLIN,
                revents: 0,
            },
        ];
        // The send finishes and the message arrives: both descriptors turn
        // readable. A readable receive descriptor is tried, and that try may
        // still give up after a wake that turned out stale (R11).
        let (mut sent, mut taken) = (false, -WEIDA_NNG_EAGAIN);
        weida_testkit::poll_until("the send and the message", WAIT, || {
            for item in &mut items {
                item.revents = 0;
            }
            let ready = weida_nng_poll(items.as_mut_ptr(), items.len(), 50);
            assert!(ready >= 0, "poll failed with {ready}: {}", last_message());
            if taken != 0 && items[0].revents == WEIDA_NNG_POLLIN {
                taken = weida_nng_pull_socket_recv(pull, 0, &mut m);
                assert!(
                    taken == 0 || taken == -WEIDA_NNG_EAGAIN,
                    "failed with {taken}: {}",
                    last_message()
                );
            }
            sent |= items[1].revents == WEIDA_NNG_POLLIN;
            sent && taken == 0
        });
        ok(weida_nng_push_socket_send_op_wait(op, 0));
        assert_eq!(body_of(m), b"x");
        weida_nng_push_socket_send_op_drop(op);
    }
    push::drop(push);
    pull::drop(pull);
    // SAFETY: a live context, dropped once.
    unsafe { weida_nng_context_drop(ctx) };
}

#[test]
fn a_shutdown_reports_the_sockets_that_outlive_its_budget() {
    let mut config = null_mut();
    let mut with = null_mut();
    // SAFETY: writable out-parameters and live handles.
    unsafe {
        ok(weida_nng_context_config_new(&mut config));
        ok(weida_nng_context_config_set_worker_threads(config, 1));
        ok(weida_nng_context_config_set_close_budget_ms(config, 100));
        ok(weida_nng_context_owned_with(config, &mut with));
        weida_nng_context_config_drop(config);
    }
    let held = pull::new(with);
    let (mut op, mut outstanding) = (null_mut(), 0usize);
    // SAFETY: live handles and writable out-parameters throughout.
    unsafe {
        assert_eq!(weida_nng_context_socket_count(with), 1);
        ok(weida_nng_context_shutdown(with, &mut op));
        ok(settle("the shutdown", |t| {
            weida_nng_context_shutdown_op_wait(op, t, &mut outstanding)
        }));
        assert_eq!(outstanding, 1, "the socket is still held");
        weida_nng_context_shutdown_op_drop(op);
    }
    pull::drop(held);
}

/// A CA and one identity signed by it, generated for the test so that
/// nothing expires and no private key lives in the repository.
struct Pki {
    ca_pem: Vec<u8>,
    cert_pem: Vec<u8>,
    key_pem: Vec<u8>,
}

fn pki(name: &str) -> Pki {
    let mut ca_params = rcgen::CertificateParams::new(Vec::<String>::new()).expect("ca params");
    ca_params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
    ca_params
        .distinguished_name
        .push(rcgen::DnType::CommonName, "weida-nng-c test CA");
    let ca =
        rcgen::CertifiedIssuer::self_signed(ca_params, rcgen::KeyPair::generate().expect("ca key"))
            .expect("ca");
    let mut leaf_params =
        rcgen::CertificateParams::new(vec![name.to_owned()]).expect("leaf params");
    leaf_params
        .distinguished_name
        .push(rcgen::DnType::CommonName, name);
    let leaf_key = rcgen::KeyPair::generate().expect("leaf key");
    let leaf = leaf_params.signed_by(&leaf_key, &ca).expect("leaf");
    Pki {
        ca_pem: ca.pem().into_bytes(),
        cert_pem: leaf.pem().into_bytes(),
        key_pem: leaf_key.serialize_pem().into_bytes(),
    }
}

/// Socket options holding a TLS configuration: `auth_mode`, the CA to
/// trust, an identity, and the server name to expect.
fn tls_options(
    auth_mode: c_int,
    ca: &[u8],
    identity: Option<&Pki>,
    server_name: Option<&str>,
) -> *mut weida_nng_socket_options {
    let (mut tls, mut options) = (null_mut(), null_mut());
    let server_name = server_name.map(c);
    // SAFETY: writable out-parameters, live handles and readable PEM.
    unsafe {
        ok(weida_nng_tls_config_new(&mut tls));
        ok(weida_nng_tls_config_set_auth_mode(tls, auth_mode));
        ok(weida_nng_tls_config_set_ca_pem(tls, ca.as_ptr(), ca.len()));
        if let Some(identity) = identity {
            ok(weida_nng_tls_config_set_cert_pem(
                tls,
                identity.cert_pem.as_ptr(),
                identity.cert_pem.len(),
            ));
            ok(weida_nng_tls_config_set_key_pem(
                tls,
                identity.key_pem.as_ptr(),
                identity.key_pem.len(),
            ));
        }
        if let Some(name) = &server_name {
            ok(weida_nng_tls_config_set_server_name(tls, name.as_ptr()));
        }
        ok(weida_nng_socket_options_new(&mut options));
        ok(weida_nng_socket_options_set_tls(options, tls));
        weida_nng_tls_config_drop(tls);
    }
    options
}

#[test]
fn a_request_is_answered_over_mutual_tls() {
    let server = pki("server.test");
    let client = pki("client.test");
    let ctx = context();
    // The server trusts the client's CA and presents its own certificate.
    let server_options = tls_options(
        WEIDA_NNG_TLS_AUTH_MODE_REQUIRED,
        &client.ca_pem,
        Some(&server),
        None,
    );
    let client_options = tls_options(
        WEIDA_NNG_TLS_AUTH_MODE_REQUIRED,
        &server.ca_pem,
        Some(&client),
        Some("server.test"),
    );
    let rep = rep::with(ctx, server_options);
    let bound = rep::listen(rep, "tls+tcp://127.0.0.1:0");
    assert!(bound.starts_with("tls+tcp://127.0.0.1:"), "{bound}");
    let req = req::with(ctx, client_options);
    ok(req::dial(req, &bound));

    req_send(req, b"encrypted ping");
    assert_eq!(rep_recv(rep), b"encrypted ping");
    rep_send(rep, b"encrypted pong");
    assert_eq!(req_recv(req), b"encrypted pong");

    // The listener's pipe says what TLS established about the peer.
    let (mut infos, mut info) = (null_mut(), null_mut());
    let (mut verified, mut len) = (0, 0);
    // SAFETY: live handles and writable out-parameters throughout.
    unsafe {
        ok(weida_nng_rep_socket_pipe_infos(rep, &mut infos));
        assert_eq!(weida_nng_pipe_infos_len(infos), 1);
        ok(weida_nng_pipe_infos_at(infos, 0, &mut info));
        assert_eq!(weida_nng_pipe_info_tls_verified(info, &mut verified), 1);
        assert_eq!(verified, 1);
        assert_eq!(
            text(weida_nng_pipe_info_tls_common_name(info, &mut len), len),
            "client.test"
        );
        assert_eq!(weida_nng_pipe_info_tls_alt_name_count(info), 1);
        weida_nng_pipe_info_drop(info);
        weida_nng_pipe_infos_drop(infos);
        weida_nng_socket_options_drop(server_options);
        weida_nng_socket_options_drop(client_options);
    }
    req::drop(req);
    rep::drop(rep);
    // SAFETY: a live context, dropped once.
    unsafe { weida_nng_context_drop(ctx) };
}

#[test]
fn a_tls_peer_the_ca_does_not_vouch_for_is_refused_at_the_dial() {
    let server = pki("server.test");
    let stranger = pki("server.test");
    let ctx = context();
    let server_options = tls_options(
        WEIDA_NNG_TLS_AUTH_MODE_NONE,
        &server.ca_pem,
        Some(&server),
        None,
    );
    // The client trusts another CA than the one that signed the server.
    let client_options = tls_options(
        WEIDA_NNG_TLS_AUTH_MODE_REQUIRED,
        &stranger.ca_pem,
        None,
        Some("server.test"),
    );
    let rep = rep::with(ctx, server_options);
    let bound = rep::listen(rep, "tls+tcp://127.0.0.1:0");
    let req = req::with(ctx, client_options);
    let rc = req::dial(req, &bound);
    assert!(
        rc == -WEIDA_NNG_EPEERAUTH || rc == -WEIDA_NNG_ECONNRESET || rc == -WEIDA_NNG_ECONNABORTED,
        "{rc}: {}",
        last_message()
    );
    // SAFETY: live handles, dropped once.
    unsafe {
        weida_nng_socket_options_drop(server_options);
        weida_nng_socket_options_drop(client_options);
    }
    req::drop(req);
    rep::drop(rep);
    // SAFETY: a live context, dropped once.
    unsafe { weida_nng_context_drop(ctx) };
}

/// Serves a pipe-event queue on another thread: every `AddPre` is answered
/// by `decide`, and what was seen is returned once the queue is dropped.
fn serve_gate(
    queue: *mut weida_nng_pipe_queue,
    decide: impl Fn(c_int) -> Option<&'static str> + Send + 'static,
) -> std::thread::JoinHandle<Vec<c_int>> {
    let queue = Sent(queue);
    std::thread::spawn(move || {
        let queue = queue;
        let mut seen = Vec::new();
        loop {
            let mut event = null_mut();
            // SAFETY: a live queue and a writable out-parameter.
            let rc = unsafe { weida_nng_pipe_queue_recv(queue.0, 100, &mut event) };
            if rc == -WEIDA_NNG_EAGAIN {
                continue;
            }
            if rc < 0 {
                return seen;
            }
            // SAFETY: a live event, dropped once.
            unsafe {
                let kind = weida_nng_pipe_event_kind(event);
                seen.push(kind);
                if kind == WEIDA_NNG_PIPE_EV_ADD_PRE {
                    let mut info = null_mut();
                    assert_eq!(weida_nng_pipe_event_info(event, &mut info), 0);
                    assert_eq!(weida_nng_pipe_info_role(info), WEIDA_NNG_ROLE_LISTEN);
                    weida_nng_pipe_info_drop(info);
                    match decide(kind) {
                        None => assert_eq!(weida_nng_pipe_event_accept(event), 0),
                        Some(cause) => {
                            let cause = c(cause);
                            assert_eq!(weida_nng_pipe_event_reject(event, cause.as_ptr()), 0);
                        }
                    }
                }
                weida_nng_pipe_event_drop(event);
            }
        }
    })
}

#[test]
fn a_pipe_gate_admits_what_it_accepts_and_refuses_what_it_rejects() {
    let ctx = context();
    let mut queue = null_mut();
    let rep = rep::new(ctx);
    // SAFETY: a writable out-parameter and live handles.
    unsafe {
        ok(weida_nng_pipe_queue_new(10_000, &mut queue));
        ok(weida_nng_rep_socket_notify(rep, queue));
    }
    let gate = serve_gate(queue, |_| None);
    let bound = rep::listen(rep, &format!("inproc://{}", unique("gate")));

    let req = req::new(ctx);
    ok(req::dial(req, &bound));
    req_send(req, b"admitted");
    assert_eq!(rep_recv(rep), b"admitted");
    rep_send(rep, b"yes");
    assert_eq!(req_recv(req), b"yes");

    // Closing the pipe is told: `RemPost` follows `AddPre` and `AddPost`.
    req::drop(req);
    weida_testkit::poll_until("the pipe is gone", WAIT, || {
        // SAFETY: a live socket.
        unsafe { weida_nng_rep_socket_pipe_count(rep) == 0 }
    });

    // The gate changes its mind: the next pipe is refused, and never enters
    // the socket.
    // SAFETY: a live queue, replaced by a refusing one.
    unsafe {
        ok(weida_nng_rep_socket_notify(rep, null()));
        weida_nng_pipe_queue_drop(queue);
    }
    let seen = gate.join().expect("the gate thread ends");
    assert_eq!(
        seen,
        vec![
            WEIDA_NNG_PIPE_EV_ADD_PRE,
            WEIDA_NNG_PIPE_EV_ADD_POST,
            WEIDA_NNG_PIPE_EV_REM_POST
        ]
    );

    let mut refusing = null_mut();
    // SAFETY: a writable out-parameter and live handles.
    unsafe {
        ok(weida_nng_pipe_queue_new(10_000, &mut refusing));
        ok(weida_nng_rep_socket_notify(rep, refusing));
    }
    let decisions = std::sync::Arc::new(AtomicUsize::new(0));
    let counted = std::sync::Arc::clone(&decisions);
    let gate = serve_gate(refusing, move |_| {
        counted.fetch_add(1, Ordering::SeqCst);
        Some("not on the allow-list")
    });
    let req = req::new(ctx);
    let (mut dialer, url) = (null_mut(), c(&bound));
    // SAFETY: live handles, a C string and a writable out-parameter.
    unsafe {
        ok(weida_nng_req_socket_dial_nonblocking(
            req,
            url.as_ptr(),
            &mut dialer,
        ));
    }
    weida_testkit::poll_until("the gate is asked", WAIT, || {
        decisions.load(Ordering::SeqCst) >= 1
    });
    // SAFETY: live handles, dropped once.
    unsafe {
        assert_eq!(
            weida_nng_rep_socket_pipe_count(rep),
            0,
            "a rejected pipe is not admitted"
        );
        ok(weida_nng_dialer_close(dialer));
        weida_nng_dialer_drop(dialer);
        ok(weida_nng_rep_socket_notify(rep, null()));
        weida_nng_pipe_queue_drop(refusing);
    }
    gate.join().expect("the gate thread ends");
    req::drop(req);
    rep::drop(rep);
    // SAFETY: a live context, dropped once.
    unsafe { weida_nng_context_drop(ctx) };
}

/// A device between REQ clients and REP servers: a raw REP socket the
/// clients dial, a raw REQ socket the servers dial, and the forwarding
/// between them as an op.
#[test]
fn a_device_forwards_requests_and_replies_between_two_raw_sockets() {
    let ctx = context();
    let (mut front, mut back, mut device_op) = (null_mut(), null_mut(), null_mut());
    let front_url = format!("inproc://{}", unique("device-front"));
    let back_url = format!("inproc://{}", unique("device-back"));
    // SAFETY: live handles, C strings and writable out-parameters throughout.
    unsafe {
        ok(weida_nng_raw_socket_open(
            ctx,
            WEIDA_NNG_PROTOCOL_REP,
            null(),
            &mut front,
        ));
        ok(weida_nng_raw_socket_open(
            ctx,
            WEIDA_NNG_PROTOCOL_REQ,
            null(),
            &mut back,
        ));
        for (socket, url) in [(front, &front_url), (back, &back_url)] {
            let url = c(url);
            let (mut op, mut listener) = (null_mut(), null_mut());
            ok(weida_nng_raw_socket_listen(socket, url.as_ptr(), &mut op));
            ok(settle("the listen", |t| {
                weida_nng_raw_socket_listen_op_wait(op, t, &mut listener)
            }));
            weida_nng_raw_socket_listen_op_drop(op);
            weida_nng_listener_drop(listener);
        }
        ok(weida_nng_device(front, back, &mut device_op));
    }

    let rep = rep::new(ctx);
    ok(rep::dial(rep, &back_url));
    let req = req::new(ctx);
    ok(req::dial(req, &front_url));
    weida_testkit::poll_until("the device sees both peers", WAIT, || {
        // SAFETY: live sockets.
        unsafe {
            weida_nng_raw_socket_pipe_count(front) == 1
                && weida_nng_raw_socket_pipe_count(back) == 1
        }
    });

    req_send(req, b"through the device");
    assert_eq!(rep_recv(rep), b"through the device");
    rep_send(rep, b"and back");
    assert_eq!(req_recv(req), b"and back");

    // Closing either socket ends the device, which reports what it did.
    let (mut forwarded, mut dropped) = (0u64, 0u64);
    // SAFETY: live handles and writable out-parameters throughout.
    unsafe {
        ok(weida_nng_raw_socket_close(front));
        ok(settle("the device ends", |t| {
            weida_nng_device_op_wait(device_op, t, &mut forwarded, &mut dropped)
        }));
        assert_eq!((forwarded, dropped), (2, 0));
        weida_nng_device_op_drop(device_op);
        weida_nng_raw_socket_drop(front);
        weida_nng_raw_socket_drop(back);
    }
    req::drop(req);
    rep::drop(rep);
    // SAFETY: a live context, dropped once.
    unsafe { weida_nng_context_drop(ctx) };
}
