//! Round trips through the C ABI's exports against a broker on loopback,
//! called the way a C program calls them: raw pointers, status codes,
//! out-parameters and descriptors.

use std::ffi::{CStr, CString, c_char, c_int};
use std::ptr::{null, null_mut};
use std::sync::mpsc;
use std::time::Duration;

use weida_mqtt::*;

use super::broker::{Broker, Plan};

/// The expected time of one wait: past it a wait reports and goes on.
const WAIT: Duration = Duration::from_secs(10);

/// A pointer moved to another thread; the ABI makes every handle usable from
/// any thread (R5).
struct Sent<T>(*mut T);
// SAFETY: see above.
unsafe impl<T> Send for Sent<T> {}

fn last_message() -> String {
    // SAFETY: read on the thread that failed, before its next failure.
    let text = unsafe { weida_mqtt_last_error_message() };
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
/// `-WEIDA_MQTT_EAGAIN`, reporting past the expected time.
fn settle(what: &str, mut attempt: impl FnMut(i64) -> c_int) -> c_int {
    let mut rc = -WEIDA_MQTT_EAGAIN;
    weida_testkit::poll_until(what, WAIT, || {
        rc = attempt(20);
        rc != -WEIDA_MQTT_EAGAIN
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

fn context() -> *mut weida_mqtt_context {
    let mut ctx = null_mut();
    // SAFETY: a writable out-parameter.
    ok(unsafe { weida_mqtt_context_owned(1, &mut ctx) });
    ctx
}

fn options(client_id: &str) -> *mut weida_mqtt_connect_options {
    let mut o = null_mut();
    let id = c(client_id);
    // SAFETY: a C string and a writable out-parameter.
    ok(unsafe { weida_mqtt_connect_options_new(id.as_ptr(), &mut o) });
    o
}

/// A connected client and its events.
struct Link {
    client: *mut weida_mqtt_client,
    events: *mut weida_mqtt_events,
}

/// Starts a connect on `ctx` and returns the op.
fn start_connect(
    ctx: *mut weida_mqtt_context,
    broker: &Broker,
    o: *mut weida_mqtt_connect_options,
) -> *mut weida_mqtt_client_connect_op {
    let address = c(&broker.address());
    let mut op = null_mut();
    // SAFETY: live handles, a C string and a writable out-parameter.
    ok(unsafe { weida_mqtt_client_connect(ctx, address.as_ptr(), o, &mut op) });
    op
}

/// The result of a connect op: the status, and the link when it succeeded.
fn finish_connect(op: *mut weida_mqtt_client_connect_op) -> (c_int, Option<Link>) {
    let (mut client, mut events) = (null_mut(), null_mut());
    // SAFETY: a live op and writable out-parameters.
    let rc = settle("the connect", |timeout| unsafe {
        weida_mqtt_client_connect_op_wait(op, timeout, &mut client, &mut events)
    });
    // SAFETY: a live op, dropped once.
    unsafe { weida_mqtt_client_connect_op_drop(op) };
    (rc, (rc == 0).then_some(Link { client, events }))
}

fn connect(ctx: *mut weida_mqtt_context, broker: &Broker, id: &str) -> Link {
    let o = options(id);
    let (rc, link) = finish_connect(start_connect(ctx, broker, o));
    // SAFETY: live options, dropped once.
    unsafe { weida_mqtt_connect_options_drop(o) };
    ok(rc);
    link.expect("a connected link")
}

fn subscription(filter: &str, qos: c_int) -> *mut weida_mqtt_subscription {
    let mut s = null_mut();
    let filter = c(filter);
    // SAFETY: a C string and a writable out-parameter.
    ok(unsafe { weida_mqtt_subscription_new(filter.as_ptr(), qos, &mut s) });
    s
}

/// Subscribes to `filters` and returns the reason codes.
fn subscribe(link: &Link, filters: &[(&str, c_int)]) -> Vec<c_int> {
    let subs: Vec<_> = filters.iter().map(|(f, q)| subscription(f, *q)).collect();
    let list: Vec<*const weida_mqtt_subscription> = subs.iter().map(|s| s.cast_const()).collect();
    let mut op = null_mut();
    // SAFETY: a live client, `list.len()` live subscriptions and a writable
    // out-parameter.
    ok(unsafe { weida_mqtt_client_subscribe(link.client, list.as_ptr(), list.len(), &mut op) });
    let mut codes = null_mut();
    // SAFETY: a live op and a writable out-parameter.
    ok(settle("the SUBACK", |t| unsafe {
        weida_mqtt_client_subscribe_op_wait(op, t, &mut codes)
    }));
    // SAFETY: live handles, dropped once; the codes are read before.
    unsafe {
        let out = (0..weida_mqtt_reason_codes_len(codes))
            .map(|i| weida_mqtt_reason_codes_at(codes, i))
            .collect();
        weida_mqtt_reason_codes_drop(codes);
        weida_mqtt_client_subscribe_op_drop(op);
        for s in subs {
            weida_mqtt_subscription_drop(s);
        }
        out
    }
}

fn message(topic: &str, payload: &[u8], qos: c_int) -> *mut weida_mqtt_message {
    let mut m = null_mut();
    let topic = c(topic);
    // SAFETY: a C string, readable bytes and a writable out-parameter.
    unsafe {
        ok(weida_mqtt_message_new(
            topic.as_ptr(),
            payload.as_ptr(),
            payload.len(),
            &mut m,
        ));
        ok(weida_mqtt_message_set_qos(m, qos));
    }
    m
}

/// Publishes and waits for the completion: `(kind, reason)`.
fn publish(link: &Link, m: *mut weida_mqtt_message) -> (c_int, c_int) {
    let mut op = null_mut();
    // SAFETY: live handles and a writable out-parameter.
    ok(unsafe { weida_mqtt_client_publish(link.client, m, &mut op) });
    let (mut kind, mut reason) = (0, 0);
    // SAFETY: a live op and writable out-parameters.
    ok(settle("the publish", |t| unsafe {
        weida_mqtt_client_publish_op_wait(op, t, &mut kind, &mut reason)
    }));
    // SAFETY: a live op, dropped once.
    unsafe { weida_mqtt_client_publish_op_drop(op) };
    (kind, reason)
}

/// The next event, waiting for it.
fn next_event(link: &Link) -> *mut weida_mqtt_event {
    let mut event = null_mut();
    // SAFETY: live events and a writable out-parameter.
    ok(settle("an event", |t| unsafe {
        weida_mqtt_events_next(link.events, t, &mut event)
    }));
    event
}

/// The delivery of the next event, which must be one.
fn next_delivery(link: &Link) -> *mut weida_mqtt_delivery {
    let event = next_event(link);
    assert!(!event.is_null(), "the stream ended");
    let mut delivery = null_mut();
    // SAFETY: a live event and a writable out-parameter.
    unsafe {
        assert_eq!(weida_mqtt_event_kind(event), WEIDA_MQTT_EVENT_DELIVERED);
        ok(weida_mqtt_event_take_delivery(event, &mut delivery));
        weida_mqtt_event_drop(event);
    }
    delivery
}

/// Says goodbye and waits for the DISCONNECT to be sent.
fn disconnect(link: &Link) {
    let mut op = null_mut();
    // SAFETY: a live client and a writable out-parameter.
    ok(unsafe {
        weida_mqtt_client_disconnect(
            link.client,
            WEIDA_MQTT_DISCONNECT_NORMAL_DISCONNECTION,
            &mut op,
        )
    });
    // SAFETY: a live op.
    ok(settle("the disconnect", |t| unsafe {
        weida_mqtt_client_disconnect_op_wait(op, t)
    }));
    // SAFETY: a live op, dropped once.
    unsafe { weida_mqtt_client_disconnect_op_drop(op) };
}

fn release(link: Link) {
    // SAFETY: live handles, dropped once.
    unsafe {
        weida_mqtt_events_drop(link.events);
        weida_mqtt_client_drop(link.client);
    }
}

/// Waits until the descriptor is readable.
fn readable(fd: i64) {
    let mut item = weida_mqtt_poll_item {
        fd,
        events: WEIDA_MQTT_POLLIN,
        revents: 0,
    };
    let mut ready = 0;
    weida_testkit::poll_until("a readable descriptor", WAIT, || {
        // SAFETY: one writable item whose descriptor belongs to a live handle.
        ready = unsafe { weida_mqtt_poll(&mut item, 1, 20) };
        ready != 0
    });
    assert_eq!(ready, 1, "{}", last_message());
    assert_eq!(item.revents, WEIDA_MQTT_POLLIN);
}

#[test]
fn a_message_published_at_qos_1_comes_back_through_its_subscription() {
    let broker = Broker::start(Plan::Serve);
    let ctx = context();
    let link = connect(ctx, &broker, "round-trip");

    // SAFETY: live handles throughout; every handle is dropped once.
    unsafe {
        // The CONNACK's declarations read back with the defaults of 3.2.2.3.
        let mut limits = null_mut();
        ok(weida_mqtt_client_server_limits(link.client, &mut limits));
        assert_eq!(
            weida_mqtt_server_limits_maximum_qos(limits),
            WEIDA_MQTT_QOS_EXACTLY_ONCE
        );
        assert_eq!(weida_mqtt_server_limits_retain_available(limits), 1);
        weida_mqtt_server_limits_drop(limits);
        assert_eq!(weida_mqtt_client_session_present(link.client), 0);
        assert_eq!(weida_mqtt_client_is_encrypted(link.client), 0);
        let mut len = 0;
        let id = weida_mqtt_client_client_id(link.client, &mut len);
        assert_eq!(text(id, len).as_deref(), Some("round-trip"));
    }

    assert_eq!(
        subscribe(&link, &[("sensors/+", WEIDA_MQTT_QOS_AT_LEAST_ONCE)]),
        [WEIDA_MQTT_SUBACK_GRANTED_QOS_1]
    );

    let m = message("sensors/1", b"21.5", WEIDA_MQTT_QOS_AT_LEAST_ONCE);
    assert_eq!(
        publish(&link, m),
        (
            WEIDA_MQTT_COMPLETION_ACKNOWLEDGED,
            WEIDA_MQTT_PUBACK_SUCCESS
        )
    );
    // SAFETY: a live message, dropped once.
    unsafe { weida_mqtt_message_drop(m) };

    let d = next_delivery(&link);
    // SAFETY: a live delivery, dropped once.
    unsafe {
        let mut len = 0;
        let topic = weida_mqtt_delivery_topic(d, &mut len);
        assert_eq!(text(topic, len).as_deref(), Some("sensors/1"));
        let payload = weida_mqtt_delivery_payload(d, &mut len);
        assert_eq!(bytes(payload, len).as_deref(), Some(&b"21.5"[..]));
        assert_eq!(weida_mqtt_delivery_qos(d), WEIDA_MQTT_QOS_AT_LEAST_ONCE);
        assert_eq!(weida_mqtt_delivery_retain(d), 0);
        let mut id = 0u16;
        assert_eq!(weida_mqtt_delivery_packet_id(d, &mut id), 1);
        weida_mqtt_delivery_drop(d);
    }

    // The client's mirror holds the subscription as granted.
    // SAFETY: a live client, a live snapshot, dropped once.
    unsafe {
        let mut mirror = null_mut();
        ok(weida_mqtt_client_subscriptions(link.client, &mut mirror));
        assert_eq!(weida_mqtt_subscriptions_len(mirror), 1);
        assert_eq!(
            weida_mqtt_subscriptions_granted(mirror, 0),
            WEIDA_MQTT_SUBACK_GRANTED_QOS_1
        );
        weida_mqtt_subscriptions_drop(mirror);
    }

    // An UNSUBACK per filter: deleted, then "no subscription existed", which
    // is a success.
    for expected in [
        WEIDA_MQTT_UNSUBACK_SUCCESS,
        WEIDA_MQTT_UNSUBACK_NO_SUBSCRIPTION_EXISTED,
    ] {
        let filters = [c("sensors/+")];
        let list = [filters[0].as_ptr()];
        let mut op = null_mut();
        let mut codes = null_mut();
        // SAFETY: a live client, one C string and writable out-parameters.
        unsafe {
            ok(weida_mqtt_client_unsubscribe(
                link.client,
                list.as_ptr(),
                1,
                &mut op,
            ));
            ok(settle("the UNSUBACK", |t| {
                weida_mqtt_client_unsubscribe_op_wait(op, t, &mut codes)
            }));
            assert_eq!(weida_mqtt_reason_codes_at(codes, 0), expected);
            weida_mqtt_reason_codes_drop(codes);
            weida_mqtt_client_unsubscribe_op_drop(op);
        }
    }

    disconnect(&link);
    // The stream ends with the reason the connection ended, and then ends.
    let last = next_event(&link);
    // SAFETY: a live event, dropped once.
    unsafe {
        assert_eq!(weida_mqtt_event_kind(last), WEIDA_MQTT_EVENT_DISCONNECTED);
        weida_mqtt_event_drop(last);
    }
    assert!(next_event(&link).is_null(), "no event follows the last one");

    release(link);
    // SAFETY: a live context, dropped once.
    unsafe { weida_mqtt_context_drop(ctx) };
}

#[test]
fn a_refused_subscription_is_a_code_and_a_bad_filter_is_an_error() {
    let broker = Broker::start(Plan::Serve);
    let ctx = context();
    let link = connect(ctx, &broker, "bad-filter");

    let s = subscription("a/#/b", WEIDA_MQTT_QOS_AT_MOST_ONCE);
    let list = [s.cast_const()];
    let mut op = null_mut();
    let mut codes = null_mut();
    // SAFETY: live handles and writable out-parameters.
    unsafe {
        ok(weida_mqtt_client_subscribe(
            link.client,
            list.as_ptr(),
            1,
            &mut op,
        ));
        let rc = settle("the refusal", |t| {
            weida_mqtt_client_subscribe_op_wait(op, t, &mut codes)
        });
        assert_eq!(rc, -WEIDA_MQTT_EINVALID_TOPIC, "{}", last_message());
        let rule = CStr::from_ptr(weida_mqtt_last_error_condition());
        assert!(rule.to_str().expect("UTF-8").contains("MQTT-4.7.1-1"));
        weida_mqtt_client_subscribe_op_drop(op);
        weida_mqtt_subscription_drop(s);
        // An empty list never reaches the wire either.
        ok(weida_mqtt_client_subscribe(link.client, null(), 0, &mut op));
        let rc = settle("the empty list", |t| {
            weida_mqtt_client_subscribe_op_wait(op, t, &mut codes)
        });
        assert_eq!(rc, -WEIDA_MQTT_ECONFIGURATION);
        weida_mqtt_client_subscribe_op_drop(op);
    }

    release(link);
    // SAFETY: a live context, dropped once.
    unsafe { weida_mqtt_context_drop(ctx) };
}

#[test]
fn descriptors_follow_their_handles_in_one_poll_set() {
    let broker = Broker::start(Plan::Serve);
    let ctx = context();

    // The connect op's descriptor turns readable when the connect finished.
    let o = options("polled");
    let op = start_connect(ctx, &broker, o);
    let mut fd = -1i64;
    // SAFETY: a live op and a writable out-parameter.
    ok(unsafe { weida_mqtt_client_connect_op_fd(op, &mut fd) });
    readable(fd);
    let (rc, link) = finish_connect(op);
    ok(rc);
    let link = link.expect("a link");
    // SAFETY: live options, dropped once.
    unsafe { weida_mqtt_connect_options_drop(o) };

    subscribe(&link, &[("#", WEIDA_MQTT_QOS_AT_MOST_ONCE)]);

    // The events' descriptor is raised when first asked for, so the first
    // try may find nothing: that stale wake is allowed by R11.
    let mut events_fd = -1i64;
    // SAFETY: live events and a writable out-parameter.
    ok(unsafe { weida_mqtt_events_fd(link.events, &mut events_fd) });
    let mut event = null_mut();
    // SAFETY: live events and a writable out-parameter.
    let first = unsafe { weida_mqtt_events_next(link.events, 0, &mut event) };
    assert_eq!(first, -WEIDA_MQTT_EAGAIN, "nothing was delivered yet");

    // A message published afterwards makes it readable again.
    let m = message("a/b", b"x", WEIDA_MQTT_QOS_AT_MOST_ONCE);
    assert_eq!(publish(&link, m), (WEIDA_MQTT_COMPLETION_SENT, -1));
    readable(events_fd);
    let d = next_delivery(&link);
    // SAFETY: live handles, dropped once.
    unsafe {
        weida_mqtt_delivery_drop(d);
        weida_mqtt_message_drop(m);
    }
    // A poll with nothing ready gives up at its timeout.
    let mut item = weida_mqtt_poll_item {
        fd: events_fd,
        events: WEIDA_MQTT_POLLIN,
        revents: 0,
    };
    // SAFETY: one writable item whose descriptor belongs to live events.
    unsafe {
        let mut tried = null_mut();
        assert_eq!(
            weida_mqtt_events_next(link.events, 0, &mut tried),
            -WEIDA_MQTT_EAGAIN
        );
        assert_eq!(weida_mqtt_poll(&mut item, 1, 30), 0);
        assert_eq!(item.revents, 0);
    }

    release(link);
    // SAFETY: a live context, dropped once.
    unsafe { weida_mqtt_context_drop(ctx) };
}

#[test]
fn dropping_the_events_ends_a_blocked_next_with_eclosed() {
    let broker = Broker::start(Plan::Serve);
    let ctx = context();
    let link = connect(ctx, &broker, "blocked");
    let events = Sent(link.events);
    let (tx, rx) = mpsc::channel();
    let waiter = std::thread::spawn(move || {
        let events = events;
        let mut event = null_mut();
        // SAFETY: the events are live when the call starts; the test drops
        // them only while this call holds its own reference.
        let rc = unsafe { weida_mqtt_events_next(events.0, -1, &mut event) };
        tx.send(rc).expect("the test is listening");
    });
    assert!(
        rx.recv_timeout(Duration::from_millis(200)).is_err(),
        "a next with nothing pending blocks"
    );
    // SAFETY: dropped once; the blocked call keeps its own reference.
    unsafe { weida_mqtt_events_drop(link.events) };
    let rc = weida_testkit::recv(&rx, "the blocked next", WAIT).expect("a result");
    assert_eq!(rc, -WEIDA_MQTT_ECLOSED);
    waiter.join().expect("the waiter");
    // SAFETY: live handles, dropped once.
    unsafe {
        weida_mqtt_client_drop(link.client);
        weida_mqtt_context_drop(ctx);
    }
}

#[test]
fn a_refused_connect_reports_the_servers_reason_code() {
    let broker = Broker::start(Plan::Refuse(0x87));
    let ctx = context();
    let o = options("refused");
    let (rc, link) = finish_connect(start_connect(ctx, &broker, o));
    assert!(link.is_none());
    assert_eq!(rc, -WEIDA_MQTT_ECONNECTION_REFUSED, "{}", last_message());
    // SAFETY: always safe to call.
    assert_eq!(
        unsafe { weida_mqtt_last_error_reason() },
        WEIDA_MQTT_CONNECT_NOT_AUTHORIZED
    );
    // SAFETY: live handles, dropped once.
    unsafe {
        weida_mqtt_connect_options_drop(o);
        weida_mqtt_context_drop(ctx);
    }
}

#[test]
fn a_connect_to_a_port_nobody_listens_on_fails_with_the_transport() {
    // Bind and drop to learn a port that is free now.
    let port = std::net::TcpListener::bind("127.0.0.1:0")
        .expect("a port")
        .local_addr()
        .expect("an address")
        .port();
    let ctx = context();
    let o = options("nobody");
    let address = c(&format!("127.0.0.1:{port}"));
    let mut op = null_mut();
    // SAFETY: live handles, a C string and a writable out-parameter.
    ok(unsafe { weida_mqtt_client_connect(ctx, address.as_ptr(), o, &mut op) });
    let (rc, link) = finish_connect(op);
    assert!(link.is_none());
    assert_eq!(rc, -WEIDA_MQTT_EIO, "{}", last_message());
    // SAFETY: always safe to call.
    assert_ne!(unsafe { weida_mqtt_last_error_os_code() }, 0);
    // SAFETY: live handles, dropped once.
    unsafe {
        weida_mqtt_connect_options_drop(o);
        weida_mqtt_context_drop(ctx);
    }
}

/// Serves `queue` until the connect op has finished, in one `poll` set with
/// the op: `answers` is the application's reply to each request, as
/// `(kind, data it saw)` in and `Some(bytes)` to answer or `None` to refuse.
fn serve_auth(
    op: *mut weida_mqtt_client_connect_op,
    queue: *mut weida_mqtt_auth_queue,
    mut answer: impl FnMut(c_int, Option<Vec<u8>>) -> Option<Vec<u8>>,
) {
    let (mut op_fd, mut queue_fd) = (-1i64, -1i64);
    // SAFETY: live handles and writable out-parameters.
    unsafe {
        ok(weida_mqtt_client_connect_op_fd(op, &mut op_fd));
        ok(weida_mqtt_auth_queue_fd(queue, &mut queue_fd));
    }
    weida_testkit::poll_until("the connect to finish", WAIT, || {
        let mut items = [
            weida_mqtt_poll_item {
                fd: op_fd,
                events: WEIDA_MQTT_POLLIN,
                revents: 0,
            },
            weida_mqtt_poll_item {
                fd: queue_fd,
                events: WEIDA_MQTT_POLLIN,
                revents: 0,
            },
        ];
        // SAFETY: two writable items whose descriptors belong to live handles.
        let ready = unsafe { weida_mqtt_poll(items.as_mut_ptr(), 2, 20) };
        assert!(ready >= 0, "{}", last_message());
        if items[1].revents != 0 {
            let mut request = null_mut();
            // SAFETY: a live queue, a writable out-parameter, a live request.
            unsafe {
                // A wake that found no request is the stale one R11 allows.
                if weida_mqtt_auth_queue_recv(queue, 0, &mut request) == 0 {
                    let mut len = 0;
                    let data = weida_mqtt_auth_request_data(request, &mut len);
                    let kind = weida_mqtt_auth_request_kind(request);
                    match answer(kind, bytes(data, len)) {
                        Some(reply) => ok(weida_mqtt_auth_request_answer(
                            request,
                            reply.as_ptr(),
                            reply.len(),
                        )),
                        None => ok(weida_mqtt_auth_request_refuse(request)),
                    }
                    weida_mqtt_auth_request_drop(request);
                }
            }
        }
        items[0].revents != 0
    });
}

fn auth_options(id: &str) -> *mut weida_mqtt_connect_options {
    let o = options(id);
    // SAFETY: live options and a C string.
    ok(unsafe { weida_mqtt_connect_options_set_authentication_method(o, c"X-TEST".as_ptr()) });
    o
}

#[test]
fn the_authentication_queue_answers_the_servers_challenge_and_verifies_its_proof() {
    let broker = Broker::start(Plan::Serve);
    let ctx = context();
    let o = auth_options("authenticated");
    let mut queue = null_mut();
    // SAFETY: a writable out-parameter.
    ok(unsafe { weida_mqtt_auth_queue_new(30_000, &mut queue) });

    let address = c(&broker.address());
    let mut op = null_mut();
    // SAFETY: live handles, a C string and a writable out-parameter.
    ok(unsafe { weida_mqtt_client_connect_with(ctx, address.as_ptr(), o, queue, &mut op) });

    let mut seen = Vec::new();
    serve_auth(op, queue, |kind, data| {
        seen.push((kind, data.clone()));
        match kind {
            WEIDA_MQTT_AUTH_CHALLENGE => Some(b"answer-1".to_vec()),
            // The server's proof: any answer accepts it.
            _ => Some(Vec::new()),
        }
    });
    assert_eq!(
        seen,
        [
            (WEIDA_MQTT_AUTH_CHALLENGE, Some(b"challenge-1".to_vec())),
            (WEIDA_MQTT_AUTH_FINISH, Some(b"proof-1".to_vec())),
        ]
    );
    let (rc, link) = finish_connect(op);
    ok(rc);
    assert_eq!(
        broker.seen.auth_data.lock().expect("unpoisoned").as_deref(),
        Some(&b"answer-1"[..]),
        "the broker received the application's answer"
    );
    release(link.expect("a link"));
    // SAFETY: live handles, dropped once.
    unsafe {
        weida_mqtt_auth_queue_drop(queue);
        weida_mqtt_connect_options_drop(o);
        weida_mqtt_context_drop(ctx);
    }
}

#[test]
fn a_refused_proof_fails_the_connect_with_authentication_failed() {
    let broker = Broker::start(Plan::Serve);
    let ctx = context();
    let o = auth_options("impostor");
    let mut queue = null_mut();
    // SAFETY: a writable out-parameter.
    ok(unsafe { weida_mqtt_auth_queue_new(30_000, &mut queue) });
    let address = c(&broker.address());
    let mut op = null_mut();
    // SAFETY: live handles, a C string and a writable out-parameter.
    ok(unsafe { weida_mqtt_client_connect_with(ctx, address.as_ptr(), o, queue, &mut op) });

    serve_auth(op, queue, |kind, _| match kind {
        WEIDA_MQTT_AUTH_CHALLENGE => Some(b"answer-1".to_vec()),
        // The application does not trust the server's proof.
        _ => None,
    });
    let (rc, link) = finish_connect(op);
    assert!(link.is_none());
    assert_eq!(rc, -WEIDA_MQTT_EAUTHENTICATION_FAILED, "{}", last_message());
    // SAFETY: live handles, dropped once.
    unsafe {
        weida_mqtt_auth_queue_drop(queue);
        weida_mqtt_connect_options_drop(o);
        weida_mqtt_context_drop(ctx);
    }
}

#[test]
fn an_authenticator_without_a_method_is_refused_before_the_wire() {
    let broker = Broker::start(Plan::Serve);
    let ctx = context();
    let o = options("no-method");
    let mut queue = null_mut();
    // SAFETY: a writable out-parameter.
    ok(unsafe { weida_mqtt_auth_queue_new(30_000, &mut queue) });
    let address = c(&broker.address());
    let mut op = null_mut();
    // SAFETY: live handles, a C string and a writable out-parameter.
    ok(unsafe { weida_mqtt_client_connect_with(ctx, address.as_ptr(), o, queue, &mut op) });
    let (rc, link) = finish_connect(op);
    assert!(link.is_none());
    assert_eq!(rc, -WEIDA_MQTT_ECONFIGURATION, "{}", last_message());
    // SAFETY: live handles, dropped once.
    unsafe {
        weida_mqtt_auth_queue_drop(queue);
        weida_mqtt_connect_options_drop(o);
        weida_mqtt_context_drop(ctx);
    }
}

#[test]
fn a_session_outlives_the_connection_and_its_unacknowledged_message_completes_as_an_event() {
    let broker = Broker::start(Plan::LoseFirstAck);
    let ctx = context();
    let mut session = null_mut();
    // SAFETY: a C string, NULL limits (the defaults) and a writable
    // out-parameter.
    ok(unsafe { weida_mqtt_session_new(c"resumer".as_ptr(), null(), &mut session) });
    let o = options("resumer");
    // SAFETY: live options.
    unsafe {
        ok(weida_mqtt_connect_options_set_clean_start(o, 0));
        ok(weida_mqtt_connect_options_set_session_expiry_ms(o, 60_000));
    }
    let address = c(&broker.address());

    // First connection: the broker reads the QoS 1 publish and goes away
    // without acknowledging it.
    let mut op = null_mut();
    // SAFETY: live handles, a C string and a writable out-parameter.
    ok(unsafe { weida_mqtt_client_connect_session(ctx, address.as_ptr(), o, session, &mut op) });
    let (rc, first) = finish_connect(op);
    ok(rc);
    let first = first.expect("a link");
    let m = message("resume/1", b"keep me", WEIDA_MQTT_QOS_AT_LEAST_ONCE);
    let mut pending = null_mut();
    // SAFETY: live handles and a writable out-parameter.
    ok(unsafe { weida_mqtt_client_publish(first.client, m, &mut pending) });
    // The exchange belongs to the connection that carried it, which ended:
    // the op fails, and the session still holds the message.
    let (mut kind, mut reason) = (0, 0);
    // SAFETY: a live op and writable out-parameters.
    let rc = settle("the lost publish", |t| unsafe {
        weida_mqtt_client_publish_op_wait(pending, t, &mut kind, &mut reason)
    });
    assert_eq!(rc, -WEIDA_MQTT_ENOT_CONNECTED, "{}", last_message());
    // SAFETY: a live op and a live session.
    unsafe {
        weida_mqtt_client_publish_op_drop(pending);
        assert_eq!(weida_mqtt_session_in_flight(session), 1);
        assert_eq!(weida_mqtt_session_is_empty(session), 0);
    }
    release(first);

    // Second connection, on the same session: Session Present, the message
    // goes back on the wire with DUP 1, and its completion arrives as an
    // event because no op is left to resolve.
    let mut op = null_mut();
    // SAFETY: live handles, a C string and a writable out-parameter.
    ok(unsafe { weida_mqtt_client_connect_session(ctx, address.as_ptr(), o, session, &mut op) });
    let (rc, second) = finish_connect(op);
    ok(rc);
    let second = second.expect("a link");
    // SAFETY: a live client.
    unsafe {
        assert_eq!(weida_mqtt_client_session_present(second.client), 1);
        assert_eq!(
            weida_mqtt_client_resumption(second.client),
            WEIDA_MQTT_RESUMPTION_RESUMED
        );
    }
    let event = next_event(&second);
    // SAFETY: a live event, dropped once.
    unsafe {
        assert_eq!(weida_mqtt_event_kind(event), WEIDA_MQTT_EVENT_COMPLETED);
        let (mut id, mut kind, mut reason) = (0u16, 0, 0);
        assert_eq!(weida_mqtt_event_packet_id(event, &mut id), 1);
        assert_eq!(
            weida_mqtt_event_completion(event, &mut kind, &mut reason),
            1
        );
        assert_eq!(
            (kind, reason),
            (
                WEIDA_MQTT_COMPLETION_ACKNOWLEDGED,
                WEIDA_MQTT_PUBACK_SUCCESS
            )
        );
        weida_mqtt_event_drop(event);
        assert_eq!(weida_mqtt_session_in_flight(session), 0);
    }
    assert!(
        broker.seen.dup.load(std::sync::atomic::Ordering::SeqCst),
        "the resend carries DUP 1"
    );
    assert_eq!(
        broker
            .seen
            .publishes
            .load(std::sync::atomic::Ordering::SeqCst),
        2
    );

    release(second);
    // SAFETY: live handles, dropped once.
    unsafe {
        weida_mqtt_message_drop(m);
        weida_mqtt_session_drop(session);
        weida_mqtt_connect_options_drop(o);
        weida_mqtt_context_drop(ctx);
    }
}

#[test]
fn the_reactor_outlives_the_context_handle_while_a_client_is_in_use() {
    let broker = Broker::start(Plan::Serve);
    let ctx = context();
    let link = connect(ctx, &broker, "outlives");
    // SAFETY: a live context, dropped once: R13, the reactor lives on.
    unsafe { weida_mqtt_context_drop(ctx) };
    subscribe(&link, &[("x", WEIDA_MQTT_QOS_AT_MOST_ONCE)]);
    disconnect(&link);
    release(link);
}

#[test]
fn the_remaining_operations_and_getters_agree_with_the_connection() {
    let broker = Broker::start(Plan::Serve);
    let ctx = context();
    let o = options("remaining");
    let address = c(&broker.address());
    let mut op = null_mut();
    // `connect_full` with no session and no queue is a plain connect.
    // SAFETY: live handles, NULL on purpose, a C string, a writable
    // out-parameter.
    ok(unsafe {
        weida_mqtt_client_connect_full(ctx, address.as_ptr(), o, null(), null(), &mut op)
    });
    let (rc, link) = finish_connect(op);
    ok(rc);
    let link = link.expect("a link");

    // SAFETY: a live client throughout; every handle is dropped once.
    unsafe {
        // The Keep Alive in force is the options' 60 seconds.
        let mut us = 0u64;
        assert_eq!(weida_mqtt_client_keep_alive_us(link.client, &mut us), 1);
        assert_eq!(us, 60_000_000);
        assert_eq!(
            weida_mqtt_client_resumption(link.client),
            WEIDA_MQTT_RESUMPTION_FRESH
        );

        // The broker offered no Response Information: there is no honest
        // Response Topic to build.
        let mut topic = null_mut();
        assert_eq!(
            weida_mqtt_client_response_topic(link.client, c"reply".as_ptr(), &mut topic),
            0
        );
        assert!(topic.is_null());
        assert!(weida_mqtt_client_response_information(link.client, null_mut()).is_null());

        // The session of the connection is a handle on the same state.
        let mut session = null_mut();
        ok(weida_mqtt_client_session(link.client, &mut session));
        assert_eq!(weida_mqtt_session_is_empty(session), 1);
        let mut len = 0;
        let id = weida_mqtt_session_client_id(session, &mut len);
        assert_eq!(text(id, len).as_deref(), Some("remaining"));
        weida_mqtt_session_drop(session);

        // A PINGREQ now, answered by the broker.
        let mut ping = null_mut();
        ok(weida_mqtt_client_ping(link.client, &mut ping));
        ok(settle("the ping", |t| {
            weida_mqtt_client_ping_op_wait(ping, t)
        }));
        weida_mqtt_client_ping_op_drop(ping);

        // A Subscription Identifier of 7 is granted; 0 is a Protocol Error
        // the library refuses before the wire, and one past `UINT32_MAX`
        // does not fit the argument (R7).
        let s = subscription("ids/#", WEIDA_MQTT_QOS_AT_MOST_ONCE);
        let list = [s.cast_const()];
        let mut sub = null_mut();
        let mut codes = null_mut();
        ok(weida_mqtt_client_subscribe_with(
            link.client,
            list.as_ptr(),
            1,
            7,
            &mut sub,
        ));
        ok(settle("the SUBACK", |t| {
            weida_mqtt_client_subscribe_op_wait(sub, t, &mut codes)
        }));
        assert_eq!(
            weida_mqtt_reason_codes_at(codes, 0),
            WEIDA_MQTT_SUBACK_GRANTED_QOS_0
        );
        weida_mqtt_reason_codes_drop(codes);
        weida_mqtt_client_subscribe_op_drop(sub);
        ok(weida_mqtt_client_subscribe_with(
            link.client,
            list.as_ptr(),
            1,
            0,
            &mut sub,
        ));
        assert_eq!(
            settle("the refusal", |t| weida_mqtt_client_subscribe_op_wait(
                sub, t, &mut codes
            )),
            -WEIDA_MQTT_ECONFIGURATION
        );
        weida_mqtt_client_subscribe_op_drop(sub);
        assert_eq!(
            weida_mqtt_client_subscribe_with(link.client, list.as_ptr(), 1, 1 << 40, &mut sub),
            -WEIDA_MQTT_EINVAL
        );
        weida_mqtt_subscription_drop(s);

        // Re-authentication needs the method the connection was opened
        // with, and this one named none.
        let mut reauth = null_mut();
        ok(weida_mqtt_client_reauthenticate(link.client, &mut reauth));
        assert_eq!(
            settle("the refusal", |t| weida_mqtt_client_reauthenticate_op_wait(
                reauth, t
            )),
            -WEIDA_MQTT_ECONFIGURATION
        );
        weida_mqtt_client_reauthenticate_op_drop(reauth);

        // A DISCONNECT code the specification does not list is refused by
        // the start function, and a Session Expiry Interval on DISCONNECT
        // where CONNECT declared none is the Protocol Error of 3.14.2.2.2.
        let mut bye = null_mut();
        assert_eq!(
            weida_mqtt_client_disconnect(link.client, 0x01, &mut bye),
            -WEIDA_MQTT_EINVAL
        );
        ok(weida_mqtt_client_disconnect_with(
            link.client,
            WEIDA_MQTT_DISCONNECT_NORMAL_DISCONNECTION,
            30_000,
            &mut bye,
        ));
        assert_eq!(
            settle("the refusal", |t| weida_mqtt_client_disconnect_op_wait(
                bye, t
            )),
            -WEIDA_MQTT_ECONFIGURATION
        );
        weida_mqtt_client_disconnect_op_drop(bye);
        // Shortening to zero is always allowed.
        ok(weida_mqtt_client_disconnect_with(
            link.client,
            WEIDA_MQTT_DISCONNECT_NORMAL_DISCONNECTION,
            0,
            &mut bye,
        ));
        ok(settle("the disconnect", |t| {
            weida_mqtt_client_disconnect_op_wait(bye, t)
        }));
        weida_mqtt_client_disconnect_op_drop(bye);
        weida_mqtt_connect_options_drop(o);
    }
    release(link);
    // SAFETY: a live context, dropped once.
    unsafe { weida_mqtt_context_drop(ctx) };
}

#[test]
fn a_connection_over_tls_is_encrypted_and_serves_a_subscription() {
    let issued =
        rcgen::generate_simple_self_signed(vec!["localhost".to_owned()]).expect("a certificate");
    let (cert_pem, key_pem) = (issued.cert.pem(), issued.signing_key.serialize_pem());
    let mut server = weida_c_core::tls::ServerTlsBuilder::new();
    server
        .set_identity_pem(cert_pem.as_bytes(), key_pem.as_bytes())
        .expect("an identity");
    let broker = Broker::start(Plan::Tls(server.build().expect("a server configuration")));
    let ctx = context();

    // The terms are copied by `set_tls`: dropping them straight after is
    // fine, and the name overrides the IP literal that is dialled.
    let o = options("tls");
    let mut tls = null_mut();
    // SAFETY: live handles, readable bytes and a C string.
    unsafe {
        ok(weida_mqtt_tls_client_new(&mut tls));
        assert_eq!(
            weida_mqtt_tls_client_add_anchors_pem(tls, cert_pem.as_ptr(), cert_pem.len()),
            1
        );
        ok(weida_mqtt_tls_client_set_server_name(
            tls,
            c"localhost".as_ptr(),
        ));
        ok(weida_mqtt_connect_options_set_tls(o, tls));
        weida_mqtt_tls_client_drop(tls);
    }
    let (rc, link) = finish_connect(start_connect(ctx, &broker, o));
    ok(rc);
    let link = link.expect("a link");
    // SAFETY: a live client.
    assert_eq!(unsafe { weida_mqtt_client_is_encrypted(link.client) }, 1);
    assert_eq!(
        subscribe(&link, &[("tls/#", WEIDA_MQTT_QOS_AT_MOST_ONCE)]),
        [WEIDA_MQTT_SUBACK_GRANTED_QOS_0]
    );
    let m = message("tls/x", b"sealed", WEIDA_MQTT_QOS_AT_MOST_ONCE);
    assert_eq!(publish(&link, m), (WEIDA_MQTT_COMPLETION_SENT, -1));
    let d = next_delivery(&link);
    // SAFETY: live handles, dropped once.
    unsafe {
        let mut len = 0;
        let payload = weida_mqtt_delivery_payload(d, &mut len);
        assert_eq!(bytes(payload, len).as_deref(), Some(&b"sealed"[..]));
        weida_mqtt_delivery_drop(d);
        weida_mqtt_message_drop(m);
    }
    disconnect(&link);
    release(link);

    // A server whose certificate the terms do not trust fails the handshake,
    // not the connect's arguments.
    let stranger =
        rcgen::generate_simple_self_signed(vec!["localhost".to_owned()]).expect("a certificate");
    let stranger_pem = stranger.cert.pem();
    let mut tls = null_mut();
    // SAFETY: live handles, readable bytes and a C string.
    unsafe {
        ok(weida_mqtt_tls_client_new(&mut tls));
        assert_eq!(
            weida_mqtt_tls_client_add_anchors_pem(tls, stranger_pem.as_ptr(), stranger_pem.len()),
            1
        );
        ok(weida_mqtt_tls_client_set_server_name(
            tls,
            c"localhost".as_ptr(),
        ));
        ok(weida_mqtt_connect_options_set_tls(o, tls));
        weida_mqtt_tls_client_drop(tls);
    }
    let (rc, link) = finish_connect(start_connect(ctx, &broker, o));
    assert!(link.is_none());
    assert!(
        rc < 0 && rc != -WEIDA_MQTT_ECONFIGURATION,
        "{rc}: {}",
        last_message()
    );
    // SAFETY: live handles, dropped once.
    unsafe {
        weida_mqtt_connect_options_drop(o);
        weida_mqtt_context_drop(ctx);
    }
}
