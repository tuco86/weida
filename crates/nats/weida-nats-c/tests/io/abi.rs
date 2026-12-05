//! Round trips through the C ABI's exports against a server on loopback,
//! called the way a C program calls them: raw pointers, status codes,
//! out-parameters and descriptors.

use std::ffi::{CStr, CString, c_char, c_int};
use std::ptr::{null, null_mut};
use std::time::Duration;

use weida_nats::*;

use super::server::{self, Plan, Server};

/// The expected time of one wait: past it a wait reports and goes on.
const WAIT: Duration = Duration::from_secs(10);

/// A pointer moved to another thread; the ABI makes every handle usable from
/// any thread (R5).
struct Sent<T>(*mut T);
// SAFETY: see above.
unsafe impl<T> Send for Sent<T> {}

fn last_message() -> String {
    // SAFETY: read on the thread that failed, before its next failure.
    let text = unsafe { weida_nats_last_error_message() };
    if text.is_null() {
        return "(no error recorded)".to_owned();
    }
    // SAFETY: a non-NULL message is a NUL-terminated string.
    unsafe { CStr::from_ptr(text) }
        .to_string_lossy()
        .into_owned()
}

fn last_condition() -> Option<String> {
    // SAFETY: read on the thread that failed, before its next failure.
    let text = unsafe { weida_nats_last_error_condition() };
    // SAFETY: a non-NULL condition is a NUL-terminated string.
    (!text.is_null()).then(|| {
        unsafe { CStr::from_ptr(text) }
            .to_string_lossy()
            .into_owned()
    })
}

#[track_caller]
fn ok(rc: c_int) {
    assert_eq!(rc, 0, "failed with {rc}: {}", last_message());
}

/// Calls `attempt` with a short timeout until it stops answering
/// `-WEIDA_NATS_EAGAIN`, reporting past the expected time.
fn settle(what: &str, mut attempt: impl FnMut(i64) -> c_int) -> c_int {
    let mut rc = -WEIDA_NATS_EAGAIN;
    weida_testkit::poll_until(what, WAIT, || {
        rc = attempt(20);
        rc != -WEIDA_NATS_EAGAIN
    });
    rc
}

fn c(text: &str) -> CString {
    CString::new(text).expect("no NUL")
}

/// A string getter's result as an owned string; `None` for NULL.
fn text(ptr: *const c_char, len: usize) -> Option<String> {
    bytes(ptr.cast(), len).map(|b| String::from_utf8(b).expect("UTF-8"))
}

fn bytes(ptr: *const u8, len: usize) -> Option<Vec<u8>> {
    if ptr.is_null() {
        return None;
    }
    // SAFETY: a getter's non-NULL result points to `len` bytes.
    Some(unsafe { std::slice::from_raw_parts(ptr, len) }.to_vec())
}

fn context() -> *mut weida_nats_context {
    let mut ctx = null_mut();
    // SAFETY: a writable out-parameter.
    ok(unsafe { weida_nats_context_owned(1, &mut ctx) });
    ctx
}

fn options() -> *mut weida_nats_connection_options {
    let mut o = null_mut();
    // SAFETY: a writable out-parameter.
    ok(unsafe { weida_nats_connection_options_new(&mut o) });
    o
}

/// Starts a connect of `ctx` to `server` and returns the op.
fn start_connect(
    ctx: *mut weida_nats_context,
    server: &Server,
    o: *const weida_nats_connection_options,
    nonce: *const weida_nats_nonce_queue,
) -> *mut weida_nats_connection_connect_op {
    let host = c(&server.host());
    let mut op = null_mut();
    // SAFETY: live handles, a C string and a writable out-parameter.
    ok(unsafe {
        weida_nats_connection_connect(ctx, host.as_ptr(), server.port(), o, nonce, &mut op)
    });
    op
}

/// The result of a connect op: the status, and the connection when it
/// succeeded.
fn finish_connect(
    op: *mut weida_nats_connection_connect_op,
) -> (c_int, *mut weida_nats_connection) {
    let mut connection = null_mut();
    // SAFETY: a live op and a writable out-parameter.
    let rc = settle("the connect", |timeout| unsafe {
        weida_nats_connection_connect_op_wait(op, timeout, &mut connection)
    });
    // SAFETY: a live op, dropped once.
    unsafe { weida_nats_connection_connect_op_drop(op) };
    (rc, connection)
}

fn connect_with(
    ctx: *mut weida_nats_context,
    server: &Server,
    o: *const weida_nats_connection_options,
) -> *mut weida_nats_connection {
    let (rc, connection) = finish_connect(start_connect(ctx, server, o, null()));
    ok(rc);
    connection
}

fn connect(ctx: *mut weida_nats_context, server: &Server) -> *mut weida_nats_connection {
    connect_with(ctx, server, null())
}

fn subscribe(conn: *mut weida_nats_connection, subject: &str) -> *mut weida_nats_subscription {
    let subject = c(subject);
    let (mut op, mut sub) = (null_mut(), null_mut());
    // SAFETY: live handles, a C string and writable out-parameters.
    unsafe {
        ok(weida_nats_connection_subscribe(
            conn,
            subject.as_ptr(),
            &mut op,
        ));
        ok(settle("the subscribe", |t| {
            weida_nats_connection_subscribe_op_wait(op, t, &mut sub)
        }));
        weida_nats_connection_subscribe_op_drop(op);
    }
    sub
}

fn subscribe_in_group(
    conn: *mut weida_nats_connection,
    subject: &str,
    group: &str,
) -> *mut weida_nats_subscription {
    let (subject, group) = (c(subject), c(group));
    let (mut op, mut sub) = (null_mut(), null_mut());
    // SAFETY: live handles, C strings and writable out-parameters.
    unsafe {
        ok(weida_nats_connection_subscribe_with_queue_group(
            conn,
            subject.as_ptr(),
            group.as_ptr(),
            &mut op,
        ));
        ok(settle("the subscribe", |t| {
            weida_nats_connection_subscribe_op_wait(op, t, &mut sub)
        }));
        weida_nats_connection_subscribe_op_drop(op);
    }
    sub
}

/// Publishes and waits for the publish to be queued; the status.
fn publish_status(
    conn: *mut weida_nats_connection,
    subject: &str,
    reply_to: Option<&str>,
    headers: *const weida_nats_headers,
    payload: &[u8],
) -> c_int {
    let subject = c(subject);
    let reply_to = reply_to.map(c);
    let mut op = null_mut();
    // SAFETY: live handles, C strings, readable bytes and a writable
    // out-parameter.
    ok(unsafe {
        weida_nats_connection_publish_with(
            conn,
            subject.as_ptr(),
            reply_to.as_ref().map_or(null(), |r| r.as_ptr()),
            headers,
            payload.as_ptr(),
            payload.len(),
            &mut op,
        )
    });
    // SAFETY: a live op.
    let rc = settle("the publish", |t| unsafe {
        weida_nats_connection_publish_op_wait(op, t)
    });
    // SAFETY: a live op, dropped once.
    unsafe { weida_nats_connection_publish_op_drop(op) };
    rc
}

fn publish(conn: *mut weida_nats_connection, subject: &str, payload: &[u8]) {
    ok(publish_status(conn, subject, None, null(), payload));
}

/// A `PING` and its `PONG`: everything written before it has been read by
/// the server.
fn flush(conn: *mut weida_nats_connection) {
    let mut op = null_mut();
    // SAFETY: a live connection and a writable out-parameter.
    ok(unsafe { weida_nats_connection_flush(conn, &mut op) });
    // SAFETY: a live op.
    ok(settle("the flush", |t| unsafe {
        weida_nats_connection_flush_op_wait(op, t)
    }));
    // SAFETY: a live op, dropped once.
    unsafe { weida_nats_connection_flush_op_drop(op) };
}

/// A message as the getters read it.
#[derive(Debug, PartialEq)]
struct Got {
    subject: String,
    sid: u64,
    reply_to: Option<String>,
    payload: Vec<u8>,
    status: c_int,
}

/// Reads and drops a message handle.
fn read(m: *mut weida_nats_message) -> Got {
    let (mut len, mut sid) = (0usize, 0u64);
    // SAFETY: a live message, writable out-parameters, dropped once.
    unsafe {
        let subject = weida_nats_message_subject(m, &mut len);
        let subject = text(subject, len).expect("a subject");
        ok(weida_nats_message_sid(m, &mut sid));
        let reply_to = weida_nats_message_reply_to(m, &mut len);
        let reply_to = text(reply_to, len);
        let payload = weida_nats_message_payload(m, &mut len);
        let payload = bytes(payload, len).expect("a payload");
        let status = weida_nats_message_status(m);
        weida_nats_message_drop(m);
        Got {
            subject,
            sid,
            reply_to,
            payload,
            status,
        }
    }
}

/// The next message, waiting for it; `None` once the subscription ended.
fn next(sub: *mut weida_nats_subscription) -> Option<Got> {
    let mut m = null_mut();
    // SAFETY: a live subscription and a writable out-parameter.
    ok(settle("a message", |t| unsafe {
        weida_nats_subscription_next(sub, t, &mut m)
    }));
    (!m.is_null()).then(|| read(m))
}

/// Whether a try at timeout 0 finds nothing waiting.
fn nothing_waits(sub: *mut weida_nats_subscription) -> bool {
    let mut m = null_mut();
    // SAFETY: a live subscription and a writable out-parameter.
    let rc = unsafe { weida_nats_subscription_next(sub, 0, &mut m) };
    if rc == 0 && !m.is_null() {
        // SAFETY: a live message, dropped once.
        unsafe { weida_nats_message_drop(m) };
    }
    rc == -WEIDA_NATS_EAGAIN
}

/// Waits until the descriptor is readable.
fn readable(fd: i64) {
    let mut item = weida_nats_poll_item {
        fd,
        events: WEIDA_NATS_POLLIN,
        revents: 0,
    };
    let mut ready = 0;
    weida_testkit::poll_until("a readable descriptor", WAIT, || {
        // SAFETY: one writable item whose descriptor belongs to a live handle.
        ready = unsafe { weida_nats_poll(&mut item, 1, 20) };
        ready != 0
    });
    assert_eq!(ready, 1, "{}", last_message());
    assert_eq!(item.revents, WEIDA_NATS_POLLIN);
}

fn release(conn: *mut weida_nats_connection) {
    // SAFETY: a live connection, dropped once.
    unsafe { weida_nats_connection_drop(conn) };
}

#[test]
fn a_publication_reaches_its_wildcard_subscription_with_its_headers() {
    let server = Server::start(Plan::Serve);
    let ctx = context();
    let conn = connect(ctx, &server);

    // The INFO of the handshake reads back, and the connection says what was
    // negotiated.
    // SAFETY: live handles throughout; every handle is dropped once.
    unsafe {
        let (mut info, mut len, mut max) = (null_mut(), 0usize, 0u64);
        ok(weida_nats_connection_info(conn, &mut info));
        let id = weida_nats_info_server_id(info, &mut len);
        assert_eq!(text(id, len).as_deref(), Some("S1"));
        let version = weida_nats_info_version(info, &mut len);
        assert_eq!(text(version, len).as_deref(), Some("2.14.0"));
        assert_eq!(weida_nats_info_headers(info), 1);
        assert_eq!(weida_nats_info_connect_url_count(info), 1);
        weida_nats_info_drop(info);
        ok(weida_nats_connection_max_payload(conn, &mut max));
        assert_eq!(max, 1_048_576);
        assert_eq!(weida_nats_connection_headers_supported(conn), 1);
        assert_eq!(weida_nats_connection_is_lame_duck(conn), 0);
        let mut state = null_mut();
        ok(weida_nats_connection_state(conn, &mut state));
        assert_eq!(weida_nats_state_kind(state), WEIDA_NATS_STATE_CONNECTED);
        weida_nats_state_drop(state);
    }

    let sub = subscribe(conn, "orders.*");
    // SAFETY: a live subscription and writable out-parameters.
    unsafe {
        let (mut sid, mut len) = (0u64, 0usize);
        ok(weida_nats_subscription_sid(sub, &mut sid));
        assert!(sid > 0);
        let subject = weida_nats_subscription_subject(sub, &mut len);
        assert_eq!(text(subject, len).as_deref(), Some("orders.*"));
        assert!(weida_nats_subscription_queue_group(sub, &mut len).is_null());
    }

    let mut headers = null_mut();
    // SAFETY: a writable out-parameter and C strings.
    unsafe {
        ok(weida_nats_headers_new(&mut headers));
        ok(weida_nats_headers_push(
            headers,
            c"Nats-Msg-Id".as_ptr(),
            c"7".as_ptr(),
        ));
        ok(weida_nats_headers_push(
            headers,
            c"Tag".as_ptr(),
            c"a".as_ptr(),
        ));
        ok(weida_nats_headers_push(
            headers,
            c"Tag".as_ptr(),
            c"b".as_ptr(),
        ));
    }
    ok(publish_status(
        conn,
        "orders.created",
        Some("_INBOX.reply"),
        headers,
        b"a\r\nb",
    ));
    // SAFETY: live headers, dropped once.
    unsafe { weida_nats_headers_drop(headers) };

    let mut m = null_mut();
    // SAFETY: a live subscription and a writable out-parameter.
    ok(settle("the message", |t| unsafe {
        weida_nats_subscription_next(sub, t, &mut m)
    }));
    // SAFETY: a live message and live blocks, dropped once.
    unsafe {
        let mut block = null_mut();
        assert_eq!(weida_nats_message_headers(m, &mut block), 1);
        assert_eq!(weida_nats_header_block_len(block), 3);
        let mut at = 0usize;
        assert_eq!(
            weida_nats_header_block_find(block, c"Nats-Msg-Id".as_ptr(), 0, &mut at),
            1
        );
        let mut len = 0usize;
        let value = weida_nats_header_block_value_at(block, at, &mut len);
        assert_eq!(text(value, len).as_deref(), Some("7"));
        let name = weida_nats_header_block_name_at(block, 2, &mut len);
        assert_eq!(text(name, len).as_deref(), Some("Tag"));
        let value = weida_nats_header_block_value_at(block, 2, &mut len);
        assert_eq!(text(value, len).as_deref(), Some("b"));
        weida_nats_header_block_drop(block);
    }
    let got = read(m);
    assert_eq!(got.subject, "orders.created");
    assert_eq!(got.reply_to.as_deref(), Some("_INBOX.reply"));
    assert_eq!(got.payload, b"a\r\nb");
    assert_eq!(got.status, -1);
    flush(conn);

    // A message the pattern does not match never arrives.
    publish(conn, "orders.eu.created", b"no");
    flush(conn);
    assert!(nothing_waits(sub));

    // An UNSUB ends the stream.
    // SAFETY: a live subscription, dropped once.
    unsafe {
        ok(weida_nats_subscription_unsubscribe(sub, 5_000));
        assert!(next(sub).is_none());
        weida_nats_subscription_drop(sub);
    }
    release(conn);
    // SAFETY: a live context, dropped once.
    unsafe { weida_nats_context_drop(ctx) };
}

#[test]
fn a_subscription_that_reached_its_count_ends_and_what_it_held_is_still_read() {
    let server = Server::start(Plan::Serve);
    let ctx = context();
    let conn = connect(ctx, &server);
    let sub = subscribe(conn, "count.>");
    // SAFETY: a live subscription.
    ok(unsafe { weida_nats_subscription_unsubscribe_after(sub, 2, 5_000) });
    for n in 1..=3 {
        publish(conn, "count.n", format!("{n}").as_bytes());
    }
    flush(conn);
    assert_eq!(next(sub).expect("the first").payload, b"1");
    assert_eq!(next(sub).expect("the second").payload, b"2");
    assert!(next(sub).is_none(), "the third was never delivered");
    // SAFETY: a live subscription, dropped once.
    unsafe { weida_nats_subscription_drop(sub) };
    release(conn);
    // SAFETY: a live context, dropped once.
    unsafe { weida_nats_context_drop(ctx) };
}

#[test]
fn a_queue_group_gets_one_copy_of_a_publication_and_a_plain_subscription_its_own() {
    let server = Server::start(Plan::Serve);
    let ctx = context();
    let conn = connect(ctx, &server);
    let first = subscribe_in_group(conn, "jobs.*", "workers");
    let second = subscribe_in_group(conn, "jobs.*", "workers");
    let plain = subscribe(conn, "jobs.>");
    // SAFETY: a live subscription and a writable length.
    unsafe {
        let mut len = 0usize;
        let group = weida_nats_subscription_queue_group(first, &mut len);
        assert_eq!(text(group, len).as_deref(), Some("workers"));
    }

    publish(conn, "jobs.one", b"x");
    flush(conn);
    assert_eq!(next(plain).expect("the plain copy").payload, b"x");
    let in_group = [next(first), next_if_any(second)];
    assert_eq!(
        in_group.iter().flatten().count(),
        1,
        "one eligible delivery per group: {in_group:?}"
    );

    // A group name the client will not send is its own failure, not the
    // server's.
    let (mut op, mut sub) = (null_mut(), null_mut());
    // SAFETY: live handles, C strings and writable out-parameters.
    unsafe {
        ok(weida_nats_connection_subscribe_with_queue_group(
            conn,
            c"jobs.>".as_ptr(),
            c"two words".as_ptr(),
            &mut op,
        ));
        assert_eq!(
            settle("the subscribe", |t| {
                weida_nats_connection_subscribe_op_wait(op, t, &mut sub)
            }),
            -WEIDA_NATS_EINVALID_SUBJECT
        );
        assert!(last_condition().expect("a rule").contains("whitespace"));
        weida_nats_connection_subscribe_op_drop(op);
        for s in [first, second, plain] {
            weida_nats_subscription_drop(s);
        }
    }
    release(conn);
    // SAFETY: a live context, dropped once.
    unsafe { weida_nats_context_drop(ctx) };
}

/// The next message of a subscription that may have none: a try that finds
/// nothing is `None`.
fn next_if_any(sub: *mut weida_nats_subscription) -> Option<Got> {
    let mut m = null_mut();
    // SAFETY: a live subscription and a writable out-parameter.
    let rc = unsafe { weida_nats_subscription_next(sub, 0, &mut m) };
    match rc {
        0 => (!m.is_null()).then(|| read(m)),
        rc if rc == -WEIDA_NATS_EAGAIN => None,
        rc => panic!("failed with {rc}: {}", last_message()),
    }
}

/// Starts a request and returns its op.
fn request(
    conn: *mut weida_nats_connection,
    subject: &str,
    payload: &[u8],
    window_ms: u64,
) -> *mut weida_nats_connection_request_op {
    let subject = c(subject);
    let mut op = null_mut();
    // SAFETY: live handles, a C string, readable bytes and a writable
    // out-parameter.
    ok(unsafe {
        weida_nats_connection_request(
            conn,
            subject.as_ptr(),
            payload.as_ptr(),
            payload.len(),
            window_ms,
            &mut op,
        )
    });
    op
}

/// The outcome of a request op: the status and the reply.
fn finish_request(op: *mut weida_nats_connection_request_op) -> (c_int, Option<Got>) {
    let mut m = null_mut();
    // SAFETY: a live op and a writable out-parameter.
    let rc = settle("the request", |t| unsafe {
        weida_nats_connection_request_op_wait(op, t, &mut m)
    });
    // SAFETY: a live op, dropped once.
    unsafe { weida_nats_connection_request_op_drop(op) };
    (rc, (rc == 0).then(|| read(m)))
}

#[test]
fn a_request_is_answered_and_its_failures_are_three_different_facts() {
    let server = Server::start(Plan::Serve);
    let ctx = context();
    let requester = connect(ctx, &server);
    let responder = connect(ctx, &server);
    let service = subscribe(responder, "svc.echo");
    let quiet = subscribe(responder, "svc.quiet");
    flush(responder);

    // A reply.
    let op = request(requester, "svc.echo", b"ping", 10_000);
    let asked = next(service).expect("the request");
    assert_eq!(asked.payload, b"ping");
    publish(
        responder,
        &asked.reply_to.expect("a reply subject"),
        b"pong",
    );
    let (rc, reply) = finish_request(op);
    ok(rc);
    assert_eq!(reply.expect("a reply").payload, b"pong");

    // Nobody subscribed: the fast answer, in one round trip.
    let (rc, reply) = finish_request(request(requester, "svc.nobody", b"?", 10_000));
    assert_eq!(rc, -WEIDA_NATS_ENO_RESPONDERS, "{}", last_message());
    assert!(reply.is_none());

    // Somebody subscribed and silent: the window elapses.
    let (rc, _) = finish_request(request(requester, "svc.quiet", b"?", 100));
    assert_eq!(rc, -WEIDA_NATS_EREQUEST_TIMEOUT, "{}", last_message());
    assert!(next(quiet).is_some(), "the request did arrive");

    // A subject the client will not publish on is refused locally.
    let (rc, _) = finish_request(request(requester, "svc..echo", b"?", 100));
    assert_eq!(rc, -WEIDA_NATS_EINVALID_SUBJECT);

    // SAFETY: live handles, dropped once.
    unsafe {
        weida_nats_subscription_drop(service);
        weida_nats_subscription_drop(quiet);
        weida_nats_context_drop(ctx);
    }
    release(requester);
    release(responder);
}

#[test]
fn a_scatter_gather_request_collects_what_arrives_inside_its_window() {
    let server = Server::start(Plan::Serve);
    let ctx = context();
    let requester = connect(ctx, &server);
    let responder = connect(ctx, &server);
    let (a, b) = (
        subscribe(responder, "svc.many"),
        subscribe(responder, "svc.many"),
    );
    flush(responder);

    let subject = c("svc.many");
    let mut op = null_mut();
    // SAFETY: live handles, a C string, readable bytes and a writable
    // out-parameter.
    ok(unsafe {
        weida_nats_connection_request_many(
            requester,
            subject.as_ptr(),
            b"?".as_ptr(),
            1,
            10_000,
            2,
            &mut op,
        )
    });
    for sub in [a, b] {
        let asked = next(sub).expect("the request");
        publish(
            responder,
            &asked.reply_to.expect("a reply subject"),
            format!("from {}", asked.sid).as_bytes(),
        );
    }
    let mut replies = null_mut();
    // SAFETY: a live op, a live list and writable out-parameters.
    unsafe {
        ok(settle("the replies", |t| {
            weida_nats_connection_request_many_op_wait(op, t, &mut replies)
        }));
        assert_eq!(weida_nats_replies_len(replies), 2);
        let mut payloads = Vec::new();
        for i in 0..2 {
            let mut m = null_mut();
            ok(weida_nats_replies_at(replies, i, &mut m));
            payloads.push(read(m).payload);
        }
        payloads.sort();
        assert_eq!(payloads.len(), 2);
        let mut m = null_mut();
        assert_eq!(
            weida_nats_replies_at(replies, 2, &mut m),
            -WEIDA_NATS_EINVAL
        );
        weida_nats_replies_drop(replies);
        weida_nats_connection_request_many_op_drop(op);
    }

    // A window that closes on nobody is an empty collection, not an error.
    let mut op = null_mut();
    // SAFETY: as above.
    ok(unsafe {
        weida_nats_connection_request_many(
            requester,
            subject.as_ptr(),
            b"?".as_ptr(),
            1,
            50,
            2,
            &mut op,
        )
    });
    // The responders see the request and stay silent.
    assert!(next(a).is_some() && next(b).is_some());
    // SAFETY: a live op, a live list and writable out-parameters.
    unsafe {
        ok(settle("the empty window", |t| {
            weida_nats_connection_request_many_op_wait(op, t, &mut replies)
        }));
        assert_eq!(weida_nats_replies_len(replies), 0);
        weida_nats_replies_drop(replies);
        weida_nats_connection_request_many_op_drop(op);
        // At least one response is required.
        ok(weida_nats_connection_request_many(
            requester,
            subject.as_ptr(),
            null(),
            0,
            50,
            0,
            &mut op,
        ));
        assert_eq!(
            settle("the refusal", |t| {
                weida_nats_connection_request_many_op_wait(op, t, &mut replies)
            }),
            -WEIDA_NATS_ECONFIGURATION
        );
        weida_nats_connection_request_many_op_drop(op);
        weida_nats_subscription_drop(a);
        weida_nats_subscription_drop(b);
        weida_nats_context_drop(ctx);
    }
    release(requester);
    release(responder);
}

#[test]
fn what_the_server_refuses_without_ending_the_connection_is_read_on_the_refusals() {
    let server = Server::start(Plan::Permissions);
    let ctx = context();
    let conn = connect(ctx, &server);
    let mut refusals = null_mut();
    // SAFETY: a live connection and a writable out-parameter.
    ok(unsafe { weida_nats_connection_refusals(conn, &mut refusals) });

    // The publish itself succeeds: Core NATS has nothing to say about it
    // until the server answers.
    publish(conn, "denied.x", b"no");
    flush(conn);
    let mut refusal = null_mut();
    // SAFETY: live refusals and a writable out-parameter.
    ok(settle("the refusal", |t| unsafe {
        weida_nats_refusals_next(refusals, t, &mut refusal)
    }));
    // SAFETY: a live refusal, dropped once.
    unsafe {
        let mut len = 0usize;
        assert_eq!(
            weida_nats_refusal_kind(refusal),
            WEIDA_NATS_REFUSAL_PERMISSION_VIOLATION
        );
        let subject = weida_nats_refusal_subject(refusal, &mut len);
        assert_eq!(text(subject, len).as_deref(), Some("denied.x"));
        let reason = weida_nats_refusal_reason(refusal, &mut len);
        assert!(
            text(reason, len)
                .expect("a reason")
                .starts_with("Permissions Violation")
        );
        weida_nats_refusal_drop(refusal);
        let mut lost = 9u64;
        ok(weida_nats_refusals_lost(refusals, &mut lost));
        assert_eq!(lost, 0);
    }

    // A refused subscription ends, and says why.
    let sub = subscribe(conn, "denied.>");
    assert!(next(sub).is_none());
    // SAFETY: a live subscription and a writable out-parameter.
    unsafe {
        let mut why = null_mut();
        assert_eq!(weida_nats_subscription_refusal(sub, &mut why), 1);
        assert_eq!(
            weida_nats_refusal_kind(why),
            WEIDA_NATS_REFUSAL_PERMISSION_VIOLATION
        );
        weida_nats_refusal_drop(why);
        let mut dropped = 9u64;
        ok(weida_nats_subscription_dropped(sub, &mut dropped));
        assert_eq!(dropped, 0);
    }
    // The connection is alive and still serves what was not refused.
    let fine = subscribe(conn, "fine.>");
    publish(conn, "fine.x", b"yes");
    assert_eq!(next(fine).expect("a delivery").payload, b"yes");
    // An empty set of refusals gives up, and a dropped handle is closed.
    // SAFETY: live handles, dropped once.
    unsafe {
        let mut next_refusal = null_mut();
        // The refused subscription's own refusal was also sent here.
        ok(settle("the second refusal", |t| {
            weida_nats_refusals_next(refusals, t, &mut next_refusal)
        }));
        weida_nats_refusal_drop(next_refusal);
        assert_eq!(
            weida_nats_refusals_next(refusals, 0, &mut next_refusal),
            -WEIDA_NATS_EAGAIN
        );
        weida_nats_refusals_drop(refusals);
        for s in [sub, fine] {
            weida_nats_subscription_drop(s);
        }
        weida_nats_context_drop(ctx);
    }
    release(conn);
}

#[test]
fn a_token_is_checked_by_the_server_and_missing_credentials_by_the_client() {
    let server = Server::start(Plan::Token);
    let ctx = context();
    let o = options();

    // Nothing to offer a server that wants something: refused locally.
    let (rc, conn) = finish_connect(start_connect(ctx, &server, o, null()));
    assert_eq!(
        rc,
        -WEIDA_NATS_EAUTHENTICATION_REQUIRED,
        "{}",
        last_message()
    );
    assert!(conn.is_null());

    // A wrong token: the server's own sentence, and it closes.
    // SAFETY: live options and a C string.
    ok(unsafe { weida_nats_connection_options_set_credentials_token(o, c"wrong".as_ptr()) });
    let (rc, _) = finish_connect(start_connect(ctx, &server, o, null()));
    assert_eq!(rc, -WEIDA_NATS_ESERVER, "{}", last_message());
    assert_eq!(last_condition().as_deref(), Some("Authorization Violation"));

    let token = c(server::TOKEN);
    // SAFETY: live options and a C string.
    ok(unsafe { weida_nats_connection_options_set_credentials_token(o, token.as_ptr()) });
    let conn = connect_with(ctx, &server, o);
    release(conn);
    // SAFETY: live handles, dropped once.
    unsafe {
        weida_nats_connection_options_drop(o);
        weida_nats_context_drop(ctx);
    }
}

/// Waits on the connect op and the nonce queue in one poll set and returns
/// the first request the application is asked to sign.
fn serve_nonce(
    op: *mut weida_nats_connection_connect_op,
    queue: *mut weida_nats_nonce_queue,
) -> *mut weida_nats_nonce_request {
    let (mut op_fd, mut queue_fd) = (0i64, 0i64);
    // SAFETY: live handles and writable out-parameters.
    unsafe {
        ok(weida_nats_connection_connect_op_fd(op, &mut op_fd));
        ok(weida_nats_nonce_queue_fd(queue, &mut queue_fd));
    }
    let mut items = [
        weida_nats_poll_item {
            fd: op_fd,
            events: WEIDA_NATS_POLLIN,
            revents: 0,
        },
        weida_nats_poll_item {
            fd: queue_fd,
            events: WEIDA_NATS_POLLIN,
            revents: 0,
        },
    ];
    // A descriptor stays readable after a take (R11), so a try may find the
    // queue empty: a stale wake, after which the poll waits for the request.
    loop {
        weida_testkit::poll_until("the nonce request", WAIT, || {
            // SAFETY: two writable items whose descriptors belong to live
            // handles.
            unsafe { weida_nats_poll(items.as_mut_ptr(), items.len(), 20) > 0 }
        });
        let mut request = null_mut();
        // SAFETY: a live queue and a writable out-parameter.
        let rc = unsafe { weida_nats_nonce_queue_recv(queue, 0, &mut request) };
        if rc == 0 {
            return request;
        }
        assert_eq!(rc, -WEIDA_NATS_EAGAIN, "{}", last_message());
        assert_eq!(
            items[0].revents, 0,
            "the connect finished without asking for a signature"
        );
    }
}

#[test]
fn the_nonce_queue_signs_for_an_nkey_while_the_connect_runs() {
    let server = Server::start(Plan::Nkey);
    let ctx = context();
    let o = options();
    let mut queue = null_mut();
    // SAFETY: live options and writable out-parameters.
    unsafe {
        ok(weida_nats_connection_options_set_credentials_nkey(o));
        ok(weida_nats_nonce_queue_new(30_000, &mut queue));
    }

    // The application serves the request the handshake asks.
    let op = start_connect(ctx, &server, o, queue);
    let request = serve_nonce(op, queue);
    // SAFETY: a live request, dropped once; C strings.
    unsafe {
        let mut len = 0usize;
        let nonce = weida_nats_nonce_request_nonce(request, &mut len);
        assert_eq!(text(nonce, len).as_deref(), Some(server::NONCE));
        let signature = c(server::SIGNATURE);
        let key = c(server::PUBLIC_KEY);
        ok(weida_nats_nonce_request_answer(
            request,
            signature.as_ptr(),
            key.as_ptr(),
        ));
        weida_nats_nonce_request_drop(request);
    }
    let (rc, conn) = finish_connect(op);
    ok(rc);
    let lines = server.seen.connect_lines.lock().expect("lines");
    assert!(
        lines[0].contains(&format!("\"sig\":\"{}\"", server::SIGNATURE)),
        "{}",
        lines[0]
    );
    drop(lines);
    release(conn);

    // An application that refuses fails the connect with a signature error.
    let op = start_connect(ctx, &server, o, queue);
    let request = serve_nonce(op, queue);
    // SAFETY: a live request, dropped once.
    unsafe {
        ok(weida_nats_nonce_request_refuse(request));
        weida_nats_nonce_request_drop(request);
    }
    let (rc, _) = finish_connect(op);
    assert_eq!(rc, -WEIDA_NATS_ESIGNATURE, "{}", last_message());

    // So does an answer an NKey cannot use: it needs its public key.
    let op = start_connect(ctx, &server, o, queue);
    let request = serve_nonce(op, queue);
    // SAFETY: a live request, dropped once.
    unsafe {
        let signature = c(server::SIGNATURE);
        ok(weida_nats_nonce_request_answer(
            request,
            signature.as_ptr(),
            null(),
        ));
        weida_nats_nonce_request_drop(request);
    }
    let (rc, _) = finish_connect(op);
    assert_eq!(rc, -WEIDA_NATS_ESIGNATURE, "{}", last_message());

    // A queue is not optional for the form that needs one, and not welcome
    // for one that does not.
    let (rc, _) = finish_connect(start_connect(ctx, &server, o, null()));
    assert_eq!(rc, -WEIDA_NATS_ECONFIGURATION);
    // SAFETY: live handles, dropped once.
    unsafe {
        ok(weida_nats_connection_options_set_credentials_none(o));
    }
    let (rc, _) = finish_connect(start_connect(ctx, &server, o, queue));
    assert_eq!(rc, -WEIDA_NATS_ECONFIGURATION);
    // SAFETY: live handles, dropped once.
    unsafe {
        weida_nats_nonce_queue_drop(queue);
        weida_nats_connection_options_drop(o);
        weida_nats_context_drop(ctx);
    }
}

/// A certificate for `localhost` and the server configuration that serves
/// it.
fn identity() -> (String, std::sync::Arc<rustls::ServerConfig>) {
    let issued =
        rcgen::generate_simple_self_signed(vec!["localhost".to_owned()]).expect("a certificate");
    let (cert_pem, key_pem) = (issued.cert.pem(), issued.signing_key.serialize_pem());
    let mut server = weida_c_core::tls::ServerTlsBuilder::new();
    server
        .set_identity_pem(cert_pem.as_bytes(), key_pem.as_bytes())
        .expect("an identity");
    (cert_pem, server.build().expect("a server configuration"))
}

/// Starts a TLS connect with terms that trust `anchor_pem`.
fn start_connect_tls(
    ctx: *mut weida_nats_context,
    server: &Server,
    anchor_pem: &str,
) -> *mut weida_nats_connection_connect_op {
    let mut tls = null_mut();
    let host = c(&server.host());
    let mut op = null_mut();
    // SAFETY: live handles, readable bytes, C strings and writable
    // out-parameters.
    unsafe {
        ok(weida_nats_tls_client_new(&mut tls));
        assert_eq!(
            weida_nats_tls_client_add_anchors_pem(tls, anchor_pem.as_ptr(), anchor_pem.len()),
            1
        );
        ok(weida_nats_tls_client_set_server_name(
            tls,
            c"localhost".as_ptr(),
        ));
        ok(weida_nats_connection_connect_tls(
            ctx,
            host.as_ptr(),
            server.port(),
            null(),
            tls,
            null(),
            &mut op,
        ));
        // The terms are copied: dropping them straight after is fine.
        weida_nats_tls_client_drop(tls);
    }
    op
}

#[test]
fn a_connection_over_tls_serves_a_subscription_and_an_untrusted_server_is_refused() {
    let (cert_pem, config) = identity();
    let server = Server::start(Plan::Tls(config));
    let ctx = context();

    // Plain TCP to a server that demands TLS: the connect says so.
    let (rc, _) = finish_connect(start_connect(ctx, &server, null(), null()));
    assert_eq!(rc, -WEIDA_NATS_ETLS_REQUIRED, "{}", last_message());

    let (rc, conn) = finish_connect(start_connect_tls(ctx, &server, &cert_pem));
    ok(rc);
    let sub = subscribe(conn, "tls.>");
    publish(conn, "tls.x", b"sealed");
    assert_eq!(next(sub).expect("a delivery").payload, b"sealed");

    // A server whose certificate the terms do not trust fails the
    // handshake, not the connect's arguments.
    let stranger =
        rcgen::generate_simple_self_signed(vec!["localhost".to_owned()]).expect("a certificate");
    let (rc, _) = finish_connect(start_connect_tls(ctx, &server, &stranger.cert.pem()));
    assert!(
        rc < 0 && rc != -WEIDA_NATS_ECONFIGURATION,
        "{rc}: {}",
        last_message()
    );

    // Verifying with no anchor at all is refused where the terms are built.
    let host = c(&server.host());
    let (mut tls, mut op) = (null_mut(), null_mut());
    // SAFETY: live handles, a C string and writable out-parameters.
    unsafe {
        ok(weida_nats_tls_client_new(&mut tls));
        ok(weida_nats_connection_connect_tls(
            ctx,
            host.as_ptr(),
            server.port(),
            null(),
            tls,
            null(),
            &mut op,
        ));
        weida_nats_tls_client_drop(tls);
    }
    let (rc, _) = finish_connect(op);
    assert_eq!(rc, -WEIDA_NATS_ECONFIGURATION, "{}", last_message());

    // SAFETY: live handles, dropped once.
    unsafe {
        weida_nats_subscription_drop(sub);
        weida_nats_context_drop(ctx);
    }
    release(conn);
}

#[test]
fn a_lame_duck_notice_and_the_end_of_a_connection_are_ops() {
    let server = Server::start(Plan::Serve);
    let ctx = context();
    let conn = connect(ctx, &server);
    let sub = subscribe(conn, "anything");

    let (mut notice, mut closed) = (null_mut(), null_mut());
    // SAFETY: a live connection and writable out-parameters.
    unsafe {
        ok(weida_nats_connection_lame_duck_notice(conn, &mut notice));
        ok(weida_nats_connection_closed(conn, &mut closed));
    }
    publish(conn, "ldm.now", b"");
    let mut heard = 0;
    // SAFETY: live ops and writable out-parameters.
    unsafe {
        ok(settle("the notice", |t| {
            weida_nats_connection_lame_duck_notice_op_wait(notice, t, &mut heard)
        }));
        assert_eq!(heard, 1);
        assert_eq!(weida_nats_connection_is_lame_duck(conn), 1);
        let mut info = null_mut();
        ok(weida_nats_connection_info(conn, &mut info));
        assert_eq!(weida_nats_info_lame_duck(info), 1);
        // The asynchronous INFO merged: it did not revoke the headers.
        assert_eq!(weida_nats_info_headers(info), 1);
        weida_nats_info_drop(info);
        weida_nats_connection_lame_duck_notice_op_drop(notice);
    }

    // The server drops the connection: the state says why, every
    // subscription ends with it, and a publish finds it gone.
    publish(conn, "kill.now", b"");
    let mut state = null_mut();
    // SAFETY: a live op and a writable out-parameter.
    unsafe {
        ok(settle("the end", |t| {
            weida_nats_connection_closed_op_wait(closed, t, &mut state)
        }));
        assert_eq!(weida_nats_state_kind(state), WEIDA_NATS_STATE_FAILED);
        let mut len = 0usize;
        assert!(!weida_nats_state_message(state, &mut len).is_null());
        weida_nats_state_drop(state);
        weida_nats_connection_closed_op_drop(closed);
    }
    assert!(next(sub).is_none());
    assert_eq!(
        publish_status(conn, "after", None, null(), b""),
        -WEIDA_NATS_ECONNECTION_GONE
    );
    // SAFETY: live handles, dropped once.
    unsafe {
        weida_nats_subscription_drop(sub);
        weida_nats_context_drop(ctx);
    }
    release(conn);
}

#[test]
fn closing_ends_the_connection_and_closing_again_is_fine() {
    let server = Server::start(Plan::Serve);
    let ctx = context();
    let conn = connect(ctx, &server);
    for _ in 0..2 {
        let mut op = null_mut();
        // SAFETY: a live connection, a live op and a writable out-parameter.
        unsafe {
            ok(weida_nats_connection_close(conn, &mut op));
            ok(settle("the close", |t| {
                weida_nats_connection_close_op_wait(op, t)
            }));
            weida_nats_connection_close_op_drop(op);
        }
    }
    // SAFETY: a live connection and a writable out-parameter.
    unsafe {
        let mut state = null_mut();
        ok(weida_nats_connection_state(conn, &mut state));
        assert_eq!(weida_nats_state_kind(state), WEIDA_NATS_STATE_CLOSED);
        weida_nats_state_drop(state);
    }
    assert_eq!(
        publish_status(conn, "after", None, null(), b""),
        -WEIDA_NATS_ECONNECTION_GONE
    );
    release(conn);
    // SAFETY: a live context, dropped once.
    unsafe { weida_nats_context_drop(ctx) };
}

#[test]
fn a_connect_to_a_port_nobody_listens_on_fails_with_the_transport() {
    let port = {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("a port");
        listener.local_addr().expect("an address").port()
    };
    let ctx = context();
    let host = c("127.0.0.1");
    let mut op = null_mut();
    // SAFETY: live handles, a C string and a writable out-parameter.
    ok(unsafe { weida_nats_connection_connect(ctx, host.as_ptr(), port, null(), null(), &mut op) });
    let (rc, conn) = finish_connect(op);
    assert_eq!(rc, -WEIDA_NATS_EIO, "{}", last_message());
    assert!(conn.is_null());
    // SAFETY: always safe to call.
    assert_ne!(unsafe { weida_nats_last_error_os_code() }, 0);
    // SAFETY: a live context, dropped once.
    unsafe { weida_nats_context_drop(ctx) };
}

#[test]
fn what_the_server_cannot_take_is_refused_before_the_wire_with_its_bound() {
    let small = Server::start(Plan::SmallPayload(1024));
    let ctx = context();
    let conn = connect(ctx, &small);
    let rc = publish_status(conn, "big", None, null(), &[0u8; 2000]);
    assert_eq!(rc, -WEIDA_NATS_EPAYLOAD_TOO_LARGE, "{}", last_message());
    // SAFETY: always safe to call.
    assert_eq!(unsafe { weida_nats_last_error_max() }, 1024);
    // The connection is still usable: nothing was written.
    publish(conn, "small", b"fits");
    flush(conn);
    release(conn);

    let plain = Server::start(Plan::NoHeaders);
    let conn = connect(ctx, &plain);
    let mut headers = null_mut();
    // SAFETY: a writable out-parameter and C strings.
    unsafe {
        ok(weida_nats_headers_new(&mut headers));
        ok(weida_nats_headers_push(
            headers,
            c"a".as_ptr(),
            c"b".as_ptr(),
        ));
        assert_eq!(weida_nats_connection_headers_supported(conn), 0);
    }
    let rc = publish_status(conn, "headed", None, headers, b"");
    assert_eq!(rc, -WEIDA_NATS_EHEADERS_UNSUPPORTED, "{}", last_message());
    // SAFETY: live handles, dropped once.
    unsafe {
        weida_nats_headers_drop(headers);
        weida_nats_context_drop(ctx);
    }
    release(conn);
}

#[test]
fn descriptors_follow_their_handles_in_one_poll_set() {
    let server = Server::start(Plan::Serve);
    let ctx = context();
    let op = start_connect(ctx, &server, null(), null());
    let mut op_fd = 0i64;
    // SAFETY: a live op and a writable out-parameter.
    ok(unsafe { weida_nats_connection_connect_op_fd(op, &mut op_fd) });
    readable(op_fd);
    let (rc, conn) = finish_connect(op);
    ok(rc);

    let sub = subscribe(conn, "poll.>");
    let mut sub_fd = 0i64;
    // SAFETY: a live subscription and a writable out-parameter.
    ok(unsafe { weida_nats_subscription_fd(sub, &mut sub_fd) });
    let mut items = [weida_nats_poll_item {
        fd: sub_fd,
        events: WEIDA_NATS_POLLIN,
        revents: 0,
    }];
    // Nothing yet, then a publication wakes it.
    // SAFETY: one writable item whose descriptor belongs to a live handle.
    unsafe {
        let mut m = null_mut();
        // The first try may be the stale wake R11 allows.
        let _ = weida_nats_subscription_next(sub, 0, &mut m);
        assert_eq!(weida_nats_poll(items.as_mut_ptr(), 1, 0), 0);
    }
    publish(conn, "poll.x", b"wake");
    readable(sub_fd);
    assert_eq!(next(sub).expect("a delivery").payload, b"wake");
    // SAFETY: live handles, dropped once.
    unsafe {
        weida_nats_subscription_drop(sub);
        weida_nats_context_drop(ctx);
    }
    release(conn);
}

#[test]
fn dropping_a_subscription_ends_a_blocked_next_with_eclosed() {
    let server = Server::start(Plan::Serve);
    let ctx = context();
    let conn = connect(ctx, &server);
    let sub = subscribe(conn, "never");
    let sent = Sent(sub);
    let waiter = std::thread::spawn(move || {
        let sent = sent;
        let mut m = null_mut();
        // SAFETY: a live subscription; the handle outlives the call through
        // the reference the call itself holds.
        unsafe { weida_nats_subscription_next(sent.0, -1, &mut m) }
    });
    // Whether the thread is already waiting or not yet started, the drop
    // ends its wait.
    std::thread::sleep(Duration::from_millis(50));
    // SAFETY: a live subscription, dropped once.
    unsafe { weida_nats_subscription_drop(sub) };
    assert_eq!(waiter.join().expect("the waiter ends"), -WEIDA_NATS_ECLOSED);
    release(conn);
    // SAFETY: a live context, dropped once.
    unsafe { weida_nats_context_drop(ctx) };
}

#[test]
fn an_unsubscribe_ends_a_blocked_next_instead_of_waiting_behind_it() {
    let server = Server::start(Plan::Serve);
    let ctx = context();
    let conn = connect(ctx, &server);
    let sub = subscribe(conn, "quiet");
    let sent = Sent(sub);
    let waiter = std::thread::spawn(move || {
        let sent = sent;
        let mut m = null_mut();
        // SAFETY: a live subscription, which the test drops only after the
        // thread has ended.
        let rc = unsafe { weida_nats_subscription_next(sent.0, -1, &mut m) };
        (rc, m.is_null())
    });
    // Whether the thread is already waiting or not yet started, the
    // unsubscribe is not stuck behind its wait for a message that never
    // comes, and the wait ends with the end of the stream.
    std::thread::sleep(Duration::from_millis(50));
    // SAFETY: a live subscription.
    ok(unsafe { weida_nats_subscription_unsubscribe(sub, 10_000) });
    assert_eq!(waiter.join().expect("the waiter ends"), (0, true));
    // SAFETY: a live subscription, dropped once.
    unsafe { weida_nats_subscription_drop(sub) };
    release(conn);
    // SAFETY: a live context, dropped once.
    unsafe { weida_nats_context_drop(ctx) };
}

#[test]
fn the_reactor_outlives_the_context_handle_while_a_connection_is_in_use() {
    let server = Server::start(Plan::Serve);
    let ctx = context();
    let conn = connect(ctx, &server);
    // SAFETY: a live context, dropped once; the connection holds the reactor.
    unsafe { weida_nats_context_drop(ctx) };
    let sub = subscribe(conn, "after.>");
    publish(conn, "after.x", b"still here");
    assert_eq!(next(sub).expect("a delivery").payload, b"still here");
    // SAFETY: a live subscription, dropped once.
    unsafe { weida_nats_subscription_drop(sub) };
    release(conn);
}
