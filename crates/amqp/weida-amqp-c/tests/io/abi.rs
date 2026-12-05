//! Round trips through the C ABI's exports against a loopback peer, called
//! the way a C program calls them: raw pointers, status codes, out-parameters
//! and descriptors.

use std::ffi::{CStr, CString, c_char, c_int};
use std::ptr::{null, null_mut};
use std::time::Duration;

use weida_amqp::*;

use super::peer::{Answer, Peer, Plan};

/// The expected time of one wait: past it a wait reports and goes on.
const WAIT: Duration = Duration::from_secs(10);

fn last_message() -> String {
    // SAFETY: read on the thread that failed, before its next failure.
    let text = unsafe { weida_amqp_last_error_message() };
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
/// `-WEIDA_AMQP_EAGAIN`, reporting past the expected time.
fn settle(what: &str, mut attempt: impl FnMut(i64) -> c_int) -> c_int {
    let mut rc = -WEIDA_AMQP_EAGAIN;
    weida_testkit::poll_until(what, WAIT, || {
        rc = attempt(20);
        rc != -WEIDA_AMQP_EAGAIN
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

fn context() -> *mut weida_amqp_context {
    let mut ctx = null_mut();
    // SAFETY: a writable out-parameter.
    ok(unsafe { weida_amqp_context_owned(1, &mut ctx) });
    ctx
}

fn options() -> *mut weida_amqp_connection_options {
    let mut o = null_mut();
    // SAFETY: a C string and a writable out-parameter.
    unsafe {
        ok(weida_amqp_connection_options_new(
            c"c-test".as_ptr(),
            &mut o,
        ));
        // The peer's acceptor sends no `idle-time-out`, and ours would
        // otherwise start a clock nothing resets.
        ok(weida_amqp_connection_options_set_idle_time_out_ms(o, -1));
    }
    o
}

/// Connects with `o` and returns the status and the connection.
fn finish_connect(
    ctx: *mut weida_amqp_context,
    port: u16,
    o: *const weida_amqp_connection_options,
) -> (c_int, *mut weida_amqp_connection) {
    let mut op = null_mut();
    let mut conn = null_mut();
    // SAFETY: live handles, a C string and writable out-parameters.
    unsafe {
        ok(weida_amqp_connection_connect(
            ctx,
            c"127.0.0.1".as_ptr(),
            port,
            o,
            &mut op,
        ));
        let rc = settle("the connect", |t| {
            weida_amqp_connection_connect_op_wait(op, t, &mut conn)
        });
        weida_amqp_connection_connect_op_drop(op);
        (rc, conn)
    }
}

fn connect(ctx: *mut weida_amqp_context, port: u16) -> *mut weida_amqp_connection {
    let o = options();
    let (rc, conn) = finish_connect(ctx, port, o);
    // SAFETY: live options, dropped once.
    unsafe { weida_amqp_connection_options_drop(o) };
    ok(rc);
    conn
}

fn begin(conn: *mut weida_amqp_connection) -> *mut weida_amqp_session {
    let mut op = null_mut();
    let mut session = null_mut();
    // SAFETY: live handles and writable out-parameters; NULL options are the
    // defaults.
    unsafe {
        ok(weida_amqp_connection_begin(conn, null(), &mut op));
        ok(settle("the begin", |t| {
            weida_amqp_connection_begin_op_wait(op, t, &mut session)
        }));
        weida_amqp_connection_begin_op_drop(op);
    }
    session
}

fn attach(
    session: *mut weida_amqp_session,
    options: *mut weida_amqp_link_options,
) -> *mut weida_amqp_link {
    let mut op = null_mut();
    let mut link = null_mut();
    // SAFETY: live handles and writable out-parameters.
    unsafe {
        ok(weida_amqp_session_attach(session, options, &mut op));
        ok(settle("the attach", |t| {
            weida_amqp_session_attach_op_wait(op, t, &mut link)
        }));
        weida_amqp_session_attach_op_drop(op);
        weida_amqp_link_options_drop(options);
    }
    link
}

fn sender(session: *mut weida_amqp_session, name: &str, address: &str) -> *mut weida_amqp_link {
    let mut target = null_mut();
    let mut o = null_mut();
    // SAFETY: C strings and writable out-parameters.
    unsafe {
        ok(weida_amqp_target_at(c(address).as_ptr(), &mut target));
        ok(weida_amqp_link_options_sender(
            c(name).as_ptr(),
            target,
            &mut o,
        ));
        weida_amqp_target_drop(target);
    }
    attach(session, o)
}

fn receiver(session: *mut weida_amqp_session, name: &str, address: &str) -> *mut weida_amqp_link {
    let mut source = null_mut();
    let mut o = null_mut();
    // SAFETY: C strings and writable out-parameters.
    unsafe {
        ok(weida_amqp_source_at(c(address).as_ptr(), &mut source));
        ok(weida_amqp_link_options_receiver(
            c(name).as_ptr(),
            source,
            &mut o,
        ));
        weida_amqp_source_drop(source);
    }
    attach(session, o)
}

/// An `amqp-value` string message.
fn string_message(body: &str) -> *mut weida_amqp_message {
    let encoded =
        weida_amqp_codec::encode::to_vec(&weida_amqp_codec::Value::String(body)).expect("encodes");
    let mut m = null_mut();
    // SAFETY: readable bytes and a writable out-parameter.
    ok(unsafe { weida_amqp_message_new_value(encoded.as_ptr(), encoded.len(), &mut m) });
    m
}

/// Sends `m` and returns the delivery id.
fn send(link: *mut weida_amqp_link, m: *mut weida_amqp_message) -> u32 {
    let mut op = null_mut();
    let mut sent = null_mut();
    // SAFETY: live handles and writable out-parameters.
    unsafe {
        ok(weida_amqp_link_send(link, m, &mut op));
        ok(settle("the send", |t| {
            weida_amqp_link_send_op_wait(op, t, &mut sent)
        }));
        weida_amqp_link_send_op_drop(op);
        let id = weida_amqp_sent_delivery_id(sent);
        assert_eq!(
            weida_amqp_sent_settled(sent),
            0,
            "a mixed link sends unsettled"
        );
        assert!(weida_amqp_sent_frames(sent) >= 1);
        weida_amqp_sent_drop(sent);
        id
    }
}

/// The outcome of a delivery this end sent, waiting for it.
fn settled(link: *mut weida_amqp_link, id: u32) -> *mut weida_amqp_outcome {
    let mut op = null_mut();
    let mut outcome = null_mut();
    // SAFETY: live handles and writable out-parameters.
    unsafe {
        ok(weida_amqp_link_settled(link, id, &mut op));
        ok(settle("the outcome", |t| {
            weida_amqp_link_settled_op_wait(op, t, &mut outcome)
        }));
        weida_amqp_link_settled_op_drop(op);
    }
    outcome
}

/// Waits for a unit op and drops it; to be used inside an `unsafe` block
/// (the op is live and dropped once).
macro_rules! finish {
    ($what:expr, $op:ident, $wait:ident, $drop:ident) => {{
        ok(settle($what, |t| $wait($op, t)));
        $drop($op);
    }};
}

fn grant(link: *mut weida_amqp_link, credit: u32) {
    let mut op = null_mut();
    // SAFETY: a live link and a writable out-parameter.
    // SAFETY: a live link, and a live op dropped once.
    unsafe {
        ok(weida_amqp_link_grant_credit(link, credit, &mut op));
        finish!(
            "the grant",
            op,
            weida_amqp_link_grant_credit_op_wait,
            weida_amqp_link_grant_credit_op_drop
        );
    }
}

/// Waits for the next event of `kind`, dropping the ones before it.
fn event_of(link: *mut weida_amqp_link, kind: c_int) -> *mut weida_amqp_link_event {
    let mut found = null_mut();
    weida_testkit::poll_until("an event of the kind", WAIT, || {
        let mut event = null_mut();
        // SAFETY: a live link and a writable out-parameter.
        let rc = unsafe { weida_amqp_link_next_event(link, 20, &mut event) };
        if rc == -WEIDA_AMQP_EAGAIN {
            return false;
        }
        ok(rc);
        assert!(!event.is_null(), "the link ended before the event");
        // SAFETY: a live event.
        if unsafe { weida_amqp_link_event_kind(event) } == kind {
            found = event;
            return true;
        }
        // SAFETY: a live event, dropped once.
        unsafe { weida_amqp_link_event_drop(event) };
        false
    });
    found
}

fn condition_name(h: *mut weida_amqp_condition) -> String {
    let mut len = 0;
    // SAFETY: a live condition.
    let name = unsafe { weida_amqp_condition_name(h, &mut len) };
    text(name, len).expect("a name")
}

fn close(conn: *mut weida_amqp_connection) {
    let mut op = null_mut();
    // SAFETY: a live connection and a writable out-parameter.
    // SAFETY: a live connection, and a live op dropped once.
    unsafe {
        ok(weida_amqp_connection_close(conn, null(), null(), &mut op));
        finish!(
            "the close",
            op,
            weida_amqp_connection_close_op_wait,
            weida_amqp_connection_close_op_drop
        );
    }
}

#[test]
fn a_message_goes_out_with_its_sections_and_the_peer_accepts_it() {
    let peer = Peer::start(Plan::serve());
    let ctx = context();
    let conn = connect(ctx, peer.port());
    let session = begin(conn);
    let link = sender(session, "to-q", "q1");

    let m = string_message("hello");
    // SAFETY: a live message and C strings.
    unsafe {
        ok(weida_amqp_message_set_durable(m, 1));
        ok(weida_amqp_message_set_subject(m, c"greeting".as_ptr()));
        ok(weida_amqp_message_set_to(m, c"q1".as_ptr()));
        ok(weida_amqp_message_set_message_id_string(
            m,
            c"id-1".as_ptr(),
        ));
        ok(weida_amqp_message_set_property_string(
            m,
            c"colour".as_ptr(),
            c"red".as_ptr(),
        ));
        ok(weida_amqp_message_set_property_long(m, c"n".as_ptr(), 7));
    }
    let id = send(link, m);
    let outcome = settled(link, id);
    // SAFETY: a live outcome, dropped once.
    unsafe {
        assert_eq!(
            weida_amqp_outcome_kind(outcome),
            WEIDA_AMQP_OUTCOME_ACCEPTED
        );
        weida_amqp_outcome_drop(outcome);
        weida_amqp_message_drop(m);
    }

    let received = peer.record.received.lock().expect("unpoisoned").clone();
    assert_eq!(received.len(), 1);
    assert!(received[0].body.contains("hello"), "{}", received[0].body);
    assert_eq!(received[0].subject.as_deref(), Some("greeting"));
    assert_eq!(received[0].durable, Some(true));
    let message_id = received[0].message_id.as_deref().expect("a message id");
    assert!(message_id.contains("id-1"), "{message_id}");
    let props = received[0]
        .application_properties
        .as_deref()
        .expect("application properties");
    assert!(
        props.contains("colour") && props.contains("red") && props.contains('7'),
        "{props}"
    );
    assert_eq!(
        peer.record.links.lock().expect("unpoisoned")[0],
        ("to-q".to_owned(), "sender")
    );

    // SAFETY: live handles, dropped once.
    unsafe {
        weida_amqp_link_drop(link);
        weida_amqp_session_drop(session);
    }
    close(conn);
    // SAFETY: live handles, dropped once.
    unsafe {
        weida_amqp_connection_drop(conn);
        weida_amqp_context_drop(ctx);
    }
}

fn outcome_of_one_send(answer: Answer) -> *mut weida_amqp_outcome {
    let peer = Peer::start(Plan {
        answer,
        ..Plan::serve()
    });
    let ctx = context();
    let conn = connect(ctx, peer.port());
    let session = begin(conn);
    let link = sender(session, "answers", "q1");
    let m = string_message("x");
    let id = send(link, m);
    let outcome = settled(link, id);
    // SAFETY: live handles, dropped once.
    unsafe {
        weida_amqp_message_drop(m);
        weida_amqp_link_drop(link);
        weida_amqp_session_drop(session);
        weida_amqp_connection_drop(conn);
        weida_amqp_context_drop(ctx);
    }
    drop(peer);
    outcome
}

#[test]
fn every_outcome_a_peer_gives_comes_back_as_its_kind_with_its_fields() {
    // SAFETY: live outcomes, dropped once.
    unsafe {
        let rejected = outcome_of_one_send(Answer::Reject("not here"));
        assert_eq!(
            weida_amqp_outcome_kind(rejected),
            WEIDA_AMQP_OUTCOME_REJECTED
        );
        let mut error = null_mut();
        assert_eq!(weida_amqp_outcome_error(rejected, &mut error), 1);
        assert_eq!(condition_name(error), "amqp:not-allowed");
        let mut len = 0;
        let description = weida_amqp_condition_description(error, &mut len);
        assert_eq!(text(description, len).as_deref(), Some("not here"));
        weida_amqp_condition_drop(error);
        assert_eq!(weida_amqp_outcome_increments_delivery_count(rejected), 1);
        weida_amqp_outcome_drop(rejected);

        let released = outcome_of_one_send(Answer::Release);
        assert_eq!(
            weida_amqp_outcome_kind(released),
            WEIDA_AMQP_OUTCOME_RELEASED
        );
        assert_eq!(weida_amqp_outcome_may_be_redelivered(released), 1);
        weida_amqp_outcome_drop(released);

        let modified = outcome_of_one_send(Answer::Modify {
            delivery_failed: true,
            undeliverable_here: false,
        });
        assert_eq!(
            weida_amqp_outcome_kind(modified),
            WEIDA_AMQP_OUTCOME_MODIFIED
        );
        assert_eq!(weida_amqp_outcome_delivery_failed(modified), 1);
        assert_eq!(weida_amqp_outcome_undeliverable_here(modified), 0);
        weida_amqp_outcome_drop(modified);
    }
}

#[test]
fn a_receiver_reads_what_a_peer_sends_and_settles_it() {
    let peer = Peer::start(Plan {
        to_send: vec!["from the peer".to_owned()],
        ..Plan::serve()
    });
    let ctx = context();
    let conn = connect(ctx, peer.port());
    let session = begin(conn);
    let link = receiver(session, "from-q", "q1");
    grant(link, 4);

    let mut delivery = null_mut();
    // SAFETY: a live link and a writable out-parameter.
    ok(settle("a delivery", |t| unsafe {
        weida_amqp_link_next_delivery(link, t, &mut delivery)
    }));
    assert!(!delivery.is_null());
    // SAFETY: live handles, dropped once.
    unsafe {
        assert_eq!(weida_amqp_delivery_settled(delivery), 0);
        let mut message = null_mut();
        ok(weida_amqp_delivery_message(
            delivery,
            &mut message,
            null_mut(),
            null_mut(),
            null_mut(),
        ));
        assert_eq!(weida_amqp_message_body_kind(message), WEIDA_AMQP_BODY_VALUE);
        assert_eq!(
            weida_amqp_message_body_value_kind(message),
            WEIDA_AMQP_VALUE_STRING
        );
        let mut len = 0;
        let body = weida_amqp_message_body_value_string(message, &mut len);
        assert_eq!(text(body, len).as_deref(), Some("from the peer"));
        weida_amqp_message_drop(message);

        let mut op = null_mut();
        ok(weida_amqp_link_accept(
            link,
            weida_amqp_delivery_id(delivery),
            &mut op,
        ));
        finish!(
            "the accept",
            op,
            weida_amqp_link_accept_op_wait,
            weida_amqp_link_accept_op_drop
        );
        weida_amqp_delivery_drop(delivery);

        // The accepted delivery is no longer held.
        let mut unsettled = null_mut();
        ok(weida_amqp_link_unsettled(link, &mut unsettled));
        assert_eq!(weida_amqp_unsettled_len(unsettled), 0);
        weida_amqp_unsettled_drop(unsettled);
    }
    weida_testkit::poll_until("the peer saw the outcome", WAIT, || {
        !peer.record.outcomes.lock().expect("unpoisoned").is_empty()
    });
    let outcomes = peer.record.outcomes.lock().expect("unpoisoned").clone();
    assert!(
        outcomes[0].to_lowercase().contains("accepted"),
        "{outcomes:?}"
    );
    // SAFETY: live handles, dropped once.
    unsafe {
        weida_amqp_link_drop(link);
        weida_amqp_session_drop(session);
        weida_amqp_connection_drop(conn);
        weida_amqp_context_drop(ctx);
    }
}

#[test]
fn a_take_in_flight_does_not_keep_the_link_from_its_grant() {
    // The deadlock the event take would otherwise have: a receiver that
    // reads before it grants never reads. The first try finds nothing and
    // leaves its take in flight; the grant must still run, and the take
    // must still deliver.
    let peer = Peer::start(Plan {
        to_send: vec!["late".to_owned()],
        ..Plan::serve()
    });
    let ctx = context();
    let conn = connect(ctx, peer.port());
    let session = begin(conn);
    let link = receiver(session, "yield", "q1");

    let mut event = null_mut();
    // SAFETY: a live link and a writable out-parameter.
    assert_eq!(
        unsafe { weida_amqp_link_next_event(link, 0, &mut event) },
        -WEIDA_AMQP_EAGAIN
    );
    grant(link, 1);
    let delivery = event_of(link, WEIDA_AMQP_LINK_EVENT_DELIVERY);
    // SAFETY: live handles, dropped once.
    unsafe {
        let mut d = null_mut();
        assert_eq!(weida_amqp_link_event_delivery(delivery, &mut d), 1);
        let mut len = 0;
        let payload = weida_amqp_delivery_payload(d, &mut len);
        assert!(
            bytes(payload, len)
                .expect("a payload")
                .windows(4)
                .any(|w| w == b"late")
        );
        weida_amqp_delivery_drop(d);
        weida_amqp_link_event_drop(delivery);
        weida_amqp_link_drop(link);
        weida_amqp_session_drop(session);
        weida_amqp_connection_drop(conn);
        weida_amqp_context_drop(ctx);
    }
}

#[test]
fn the_events_descriptor_wakes_a_poll_for_a_delivery() {
    let peer = Peer::start(Plan {
        to_send: vec!["wake".to_owned()],
        ..Plan::serve()
    });
    let ctx = context();
    let conn = connect(ctx, peer.port());
    let session = begin(conn);
    let link = receiver(session, "wakes", "q1");

    let mut fd = -1;
    // SAFETY: a live link and a writable out-parameter.
    ok(unsafe { weida_amqp_link_events_fd(link, &mut fd) });
    grant(link, 1);
    let mut item = weida_amqp_poll_item {
        fd,
        events: WEIDA_AMQP_POLLIN,
        revents: 0,
    };
    let mut seen = false;
    weida_testkit::poll_until("the delivery", WAIT, || {
        // SAFETY: one item whose descriptor came from a live link.
        let ready = unsafe { weida_amqp_poll(&mut item, 1, 20) };
        if ready == 0 {
            return false;
        }
        assert_eq!(ready, 1);
        let mut event = null_mut();
        // SAFETY: a live link and a writable out-parameter.
        let rc = unsafe { weida_amqp_link_next_event(link, 0, &mut event) };
        if rc == -WEIDA_AMQP_EAGAIN {
            return false;
        }
        ok(rc);
        // SAFETY: a live event, dropped once.
        unsafe {
            seen = weida_amqp_link_event_kind(event) == WEIDA_AMQP_LINK_EVENT_DELIVERY;
            weida_amqp_link_event_drop(event);
        }
        seen
    });
    assert!(seen);
    // SAFETY: live handles, dropped once.
    unsafe {
        weida_amqp_link_drop(link);
        weida_amqp_session_drop(session);
        weida_amqp_connection_drop(conn);
        weida_amqp_context_drop(ctx);
    }
}

#[test]
fn a_drain_ends_with_the_credit_at_zero() {
    // A peer with nothing to send that keeps the link open answers a drain
    // with its state: credit reaching zero without a delivery in between is
    // the definite "nothing to get".
    let peer = Peer::start(Plan {
        keep_open: true,
        ..Plan::serve()
    });
    let ctx = context();
    let conn = connect(ctx, peer.port());
    let session = begin(conn);
    let link = receiver(session, "drained", "q1");
    grant(link, 3);
    let mut op = null_mut();
    // SAFETY: a live link, and a live op dropped once.
    unsafe {
        ok(weida_amqp_link_drain(link, &mut op));
        finish!(
            "the drain",
            op,
            weida_amqp_link_drain_op_wait,
            weida_amqp_link_drain_op_drop
        );
    }

    let mut zero = false;
    weida_testkit::poll_until("credit at zero", WAIT, || {
        let event = event_of(link, WEIDA_AMQP_LINK_EVENT_FLOW);
        let mut credit = null_mut();
        // SAFETY: live handles, dropped once.
        unsafe {
            assert_eq!(weida_amqp_link_event_credit(event, &mut credit), 1);
            zero = weida_amqp_credit_link_credit(credit) == 0;
            weida_amqp_credit_drop(credit);
            weida_amqp_link_event_drop(event);
        }
        zero
    });
    assert!(zero);
    // SAFETY: live handles, dropped once.
    unsafe {
        weida_amqp_link_drop(link);
        weida_amqp_session_drop(session);
        weida_amqp_connection_drop(conn);
        weida_amqp_context_drop(ctx);
    }
}

#[test]
fn the_connection_and_the_session_report_what_the_peer_said() {
    let peer = Peer::start(Plan {
        links: 0,
        ..Plan::serve()
    });
    let ctx = context();
    let conn = connect(ctx, peer.port());
    // SAFETY: live handles and writable out-parameters, dropped once.
    unsafe {
        let mut remote = null_mut();
        ok(weida_amqp_connection_remote(conn, &mut remote));
        let mut len = 0;
        let id = weida_amqp_remote_open_container_id(remote, &mut len);
        assert_eq!(text(id, len).as_deref(), Some("weida-amqp-c-peer"));
        assert!(weida_amqp_remote_open_outgoing_frame_size(remote) >= 512);
        weida_amqp_remote_open_drop(remote);

        let mut state = null_mut();
        ok(weida_amqp_connection_state(conn, &mut state));
        assert_eq!(
            weida_amqp_state_kind(state),
            WEIDA_AMQP_CONNECTION_STATE_OPEN
        );
        assert_eq!(weida_amqp_state_is_usable(state), 1);
        assert_eq!(weida_amqp_state_refusal(state), 0);
        weida_amqp_state_drop(state);

        let mut copy = null_mut();
        ok(weida_amqp_connection_get_options(conn, &mut copy));
        let id = weida_amqp_connection_options_container_id(copy, &mut len);
        assert_eq!(text(id, len).as_deref(), Some("c-test"));
        weida_amqp_connection_options_drop(copy);
    }

    let session = begin(conn);
    // SAFETY: live handles and writable out-parameters, dropped once.
    unsafe {
        assert_eq!(weida_amqp_session_outgoing_channel(session), 0);
        let mut channel = 0;
        assert_eq!(
            weida_amqp_session_incoming_channel(session, &mut channel),
            1
        );
        let mut state = null_mut();
        ok(weida_amqp_session_get_state(session, &mut state));
        assert_eq!(
            weida_amqp_session_state_kind(state),
            WEIDA_AMQP_SESSION_STATE_BEGUN
        );
        assert_eq!(weida_amqp_session_state_is_usable(state), 1);
        weida_amqp_session_state_drop(state);
        let mut windows = null_mut();
        ok(weida_amqp_session_windows(session, &mut windows));
        assert_eq!(
            weida_amqp_windows_incoming_window(windows),
            WEIDA_AMQP_DEFAULT_WINDOW
        );
        assert_eq!(weida_amqp_windows_seen_remote_begin(windows), 1);
        weida_amqp_windows_drop(windows);

        // Ending the session is announced as the session's one event.
        let mut end = null_mut();
        ok(weida_amqp_session_end(session, null(), null(), &mut end));
        finish!(
            "the end",
            end,
            weida_amqp_session_end_op_wait,
            weida_amqp_session_end_op_drop
        );
        let mut event = null_mut();
        ok(settle("the end event", |t| {
            weida_amqp_session_next_event(session, t, &mut event)
        }));
        assert!(!event.is_null());
        assert_eq!(
            weida_amqp_session_event_kind(event),
            WEIDA_AMQP_SESSION_EVENT_ENDED
        );
        weida_amqp_session_event_drop(event);
        ok(weida_amqp_session_next_event(session, 0, &mut event));
        assert!(event.is_null(), "and then the stream is over");
        weida_amqp_session_drop(session);
    }

    // A close reaches the closed op as the state it left to.
    let mut closed = null_mut();
    // SAFETY: a live connection and a writable out-parameter.
    ok(unsafe { weida_amqp_connection_closed(conn, &mut closed) });
    close(conn);
    let mut state = null_mut();
    // SAFETY: live handles and writable out-parameters, dropped once.
    unsafe {
        ok(settle("the closed state", |t| {
            weida_amqp_connection_closed_op_wait(closed, t, &mut state)
        }));
        // `closed` answers as soon as the connection leaves `open`: closing
        // or already closed.
        let kind = weida_amqp_state_kind(state);
        assert!(
            kind == WEIDA_AMQP_CONNECTION_STATE_CLOSING
                || kind == WEIDA_AMQP_CONNECTION_STATE_CLOSED,
            "{kind}"
        );
        assert_eq!(weida_amqp_state_is_usable(state), 0);
        assert_eq!(
            weida_amqp_state_refusal(state),
            -WEIDA_AMQP_ECONNECTION_GONE
        );
        weida_amqp_state_drop(state);
        weida_amqp_connection_closed_op_drop(closed);
        weida_amqp_connection_drop(conn);
        weida_amqp_context_drop(ctx);
    }
}

#[test]
fn a_link_reports_what_the_peer_created_and_detaches() {
    let peer = Peer::start(Plan::serve());
    let ctx = context();
    let conn = connect(ctx, peer.port());
    let session = begin(conn);
    let link = sender(session, "detached", "q9");
    // SAFETY: live handles and writable out-parameters, dropped once.
    unsafe {
        let mut state = null_mut();
        ok(weida_amqp_link_get_state(link, &mut state));
        assert_eq!(
            weida_amqp_link_state_kind(state),
            WEIDA_AMQP_LINK_STATE_ATTACHED
        );
        assert_eq!(weida_amqp_link_state_is_usable(state), 1);
        weida_amqp_link_state_drop(state);

        let mut negotiated = null_mut();
        assert_eq!(weida_amqp_link_negotiated(link, &mut negotiated), 1);
        assert_eq!(
            weida_amqp_negotiated_snd_settle_mode(negotiated),
            WEIDA_AMQP_SND_SETTLE_MODE_MIXED
        );
        let mut target = null_mut();
        assert_eq!(
            weida_amqp_negotiated_remote_target(negotiated, &mut target),
            1
        );
        let mut len = 0;
        let address = weida_amqp_target_address(target, &mut len);
        assert_eq!(text(address, len).as_deref(), Some("q9"));
        weida_amqp_target_drop(target);
        weida_amqp_negotiated_drop(negotiated);

        let mut len = 0;
        assert_eq!(
            text(weida_amqp_link_name(link, &mut len), len).as_deref(),
            Some("detached")
        );
        assert_eq!(weida_amqp_link_role(link), WEIDA_AMQP_ROLE_SENDER);
        let mut input = 0;
        assert_eq!(weida_amqp_link_input_handle(link, &mut input), 1);

        let mut op = null_mut();
        ok(weida_amqp_link_detach(link, 1, null(), null(), &mut op));
        finish!(
            "the detach",
            op,
            weida_amqp_link_detach_op_wait,
            weida_amqp_link_detach_op_drop
        );
        let event = event_of(link, WEIDA_AMQP_LINK_EVENT_DETACHED);
        let mut condition = null_mut();
        assert_eq!(
            weida_amqp_link_event_condition(event, &mut condition),
            0,
            "a clean detach"
        );
        weida_amqp_link_event_drop(event);
        let mut end = null_mut();
        ok(weida_amqp_link_next_event(link, 0, &mut end));
        assert!(end.is_null(), "the detach is the last event");
        weida_amqp_link_drop(link);
        weida_amqp_session_drop(session);
        weida_amqp_connection_drop(conn);
        weida_amqp_context_drop(ctx);
    }
}

#[test]
fn what_cannot_be_configured_is_refused_where_it_is_configured() {
    let ctx = context();
    // SAFETY: live handles, C strings and writable out-parameters.
    unsafe {
        // An empty container id fails the connect op, not a start function.
        let mut o = null_mut();
        ok(weida_amqp_connection_options_new(c"".as_ptr(), &mut o));
        assert_eq!(
            weida_amqp_connection_options_validate(o),
            -WEIDA_AMQP_ECONFIGURATION
        );
        let (rc, conn) = finish_connect(ctx, 1, o);
        assert_eq!(rc, -WEIDA_AMQP_ECONFIGURATION, "{}", last_message());
        assert!(conn.is_null());

        // A TLS mode without terms is the Rust library's refusal.
        ok(weida_amqp_connection_options_set_container_id(
            o,
            c"c-test".as_ptr(),
        ));
        ok(weida_amqp_connection_options_set_tls_mode(
            o,
            WEIDA_AMQP_TLS_MODE_DIRECT,
        ));
        let (rc, _) = finish_connect(ctx, 1, o);
        assert_eq!(rc, -WEIDA_AMQP_ECONFIGURATION, "{}", last_message());
        assert_eq!(
            weida_amqp_connection_options_set_tls_mode(o, 9),
            -WEIDA_AMQP_EINVAL
        );
        weida_amqp_connection_options_drop(o);

        // A link needs a name.
        let mut l = null_mut();
        ok(weida_amqp_link_options_sender(c"".as_ptr(), null(), &mut l));
        assert_eq!(
            weida_amqp_link_options_validate(l),
            -WEIDA_AMQP_ECONFIGURATION
        );
        weida_amqp_link_options_drop(l);
        weida_amqp_context_drop(ctx);
    }
}

#[test]
fn a_refused_connection_is_a_transport_failure_with_the_os_code() {
    // A port nothing listens on.
    let free = std::net::TcpListener::bind("127.0.0.1:0").expect("bind");
    let port = free.local_addr().expect("address").port();
    drop(free);
    let ctx = context();
    let o = options();
    let (rc, conn) = finish_connect(ctx, port, o);
    assert_eq!(rc, -WEIDA_AMQP_EIO, "{}", last_message());
    assert!(conn.is_null());
    // SAFETY: always safe to call.
    assert_ne!(unsafe { weida_amqp_last_error_os_code() }, 0);
    // SAFETY: live handles, dropped once.
    unsafe {
        weida_amqp_connection_options_drop(o);
        weida_amqp_context_drop(ctx);
    }
}

#[test]
fn a_connection_over_tls_serves_a_message() {
    let issued =
        rcgen::generate_simple_self_signed(vec!["localhost".to_owned()]).expect("a certificate");
    let (cert_pem, key_pem) = (issued.cert.pem(), issued.signing_key.serialize_pem());
    let mut server = weida_c_core::tls::ServerTlsBuilder::new();
    server
        .set_identity_pem(cert_pem.as_bytes(), key_pem.as_bytes())
        .expect("an identity");
    let peer = Peer::start_tls(
        Plan::serve(),
        server.build().expect("a server configuration"),
    );
    let ctx = context();

    let o = options();
    let mut tls = null_mut();
    // SAFETY: live handles, readable bytes and a C string.
    unsafe {
        ok(weida_amqp_tls_client_new(&mut tls));
        assert_eq!(
            weida_amqp_tls_client_add_anchors_pem(tls, cert_pem.as_ptr(), cert_pem.len()),
            1
        );
        ok(weida_amqp_tls_client_set_server_name(
            tls,
            c"localhost".as_ptr(),
        ));
        ok(weida_amqp_connection_options_set_tls_mode(
            o,
            WEIDA_AMQP_TLS_MODE_DIRECT,
        ));
        ok(weida_amqp_connection_options_set_tls(o, tls));
        assert_eq!(weida_amqp_connection_options_has_tls(o), 1);
        weida_amqp_tls_client_drop(tls);
    }
    let (rc, conn) = finish_connect(ctx, peer.port(), o);
    ok(rc);
    let session = begin(conn);
    let link = sender(session, "sealed", "q1");
    let m = string_message("sealed");
    let id = send(link, m);
    let outcome = settled(link, id);
    // SAFETY: live handles, dropped once.
    unsafe {
        assert_eq!(
            weida_amqp_outcome_kind(outcome),
            WEIDA_AMQP_OUTCOME_ACCEPTED
        );
        weida_amqp_outcome_drop(outcome);
        weida_amqp_message_drop(m);
        weida_amqp_link_drop(link);
        weida_amqp_session_drop(session);
    }
    close(conn);

    // A server whose certificate the terms do not trust fails the handshake,
    // not the connect's arguments.
    let stranger =
        rcgen::generate_simple_self_signed(vec!["localhost".to_owned()]).expect("a certificate");
    let stranger_pem = stranger.cert.pem();
    let peer = Peer::start_tls(Plan::serve(), {
        let mut server = weida_c_core::tls::ServerTlsBuilder::new();
        server
            .set_identity_pem(cert_pem.as_bytes(), key_pem.as_bytes())
            .expect("an identity");
        server.build().expect("a server configuration")
    });
    let mut tls = null_mut();
    // SAFETY: live handles, readable bytes and a C string.
    unsafe {
        ok(weida_amqp_tls_client_new(&mut tls));
        assert_eq!(
            weida_amqp_tls_client_add_anchors_pem(tls, stranger_pem.as_ptr(), stranger_pem.len()),
            1
        );
        ok(weida_amqp_tls_client_set_server_name(
            tls,
            c"localhost".as_ptr(),
        ));
        ok(weida_amqp_connection_options_set_tls(o, tls));
        weida_amqp_tls_client_drop(tls);
    }
    let (rc, conn2) = finish_connect(ctx, peer.port(), o);
    assert!(conn2.is_null());
    assert!(
        rc < 0 && rc != -WEIDA_AMQP_ECONFIGURATION,
        "{rc}: {}",
        last_message()
    );
    // SAFETY: live handles, dropped once.
    unsafe {
        weida_amqp_connection_drop(conn);
        weida_amqp_connection_options_drop(o);
        weida_amqp_context_drop(ctx);
    }
}

#[test]
fn a_receiver_answers_every_kind_of_outcome_and_the_peer_sees_each() {
    let peer = Peer::start(Plan {
        to_send: ["a", "b", "c", "d"].map(str::to_owned).to_vec(),
        ..Plan::serve()
    });
    let ctx = context();
    let conn = connect(ctx, peer.port());
    let session = begin(conn);
    let link = receiver(session, "answers", "q1");
    grant(link, 4);

    // SAFETY: live handles, C strings and writable out-parameters; each op is
    // dropped once.
    unsafe {
        for step in 0..4 {
            let mut delivery = null_mut();
            ok(settle("a delivery", |t| {
                weida_amqp_link_next_delivery(link, t, &mut delivery)
            }));
            let id = weida_amqp_delivery_id(delivery);
            match step {
                0 => {
                    let mut op = null_mut();
                    ok(weida_amqp_link_reject(
                        link,
                        id,
                        c"amqp:not-allowed".as_ptr(),
                        c"no".as_ptr(),
                        &mut op,
                    ));
                    finish!(
                        "the reject",
                        op,
                        weida_amqp_link_reject_op_wait,
                        weida_amqp_link_reject_op_drop
                    );
                }
                1 => {
                    let mut op = null_mut();
                    ok(weida_amqp_link_release(link, id, &mut op));
                    finish!(
                        "the release",
                        op,
                        weida_amqp_link_release_op_wait,
                        weida_amqp_link_release_op_drop
                    );
                }
                2 => {
                    let mut op = null_mut();
                    ok(weida_amqp_link_modify(link, id, 1, 0, &mut op));
                    finish!(
                        "the modify",
                        op,
                        weida_amqp_link_modify_op_wait,
                        weida_amqp_link_modify_op_drop
                    );
                }
                _ => {
                    let mut outcome = null_mut();
                    ok(weida_amqp_outcome_new(
                        WEIDA_AMQP_OUTCOME_ACCEPTED,
                        &mut outcome,
                    ));
                    let mut op = null_mut();
                    ok(weida_amqp_link_settle(link, id, id, outcome, &mut op));
                    finish!(
                        "the settle",
                        op,
                        weida_amqp_link_settle_op_wait,
                        weida_amqp_link_settle_op_drop
                    );
                    weida_amqp_outcome_drop(outcome);
                }
            }
            weida_amqp_delivery_drop(delivery);
        }
    }
    weida_testkit::poll_until("the peer saw four outcomes", WAIT, || {
        peer.record.outcomes.lock().expect("unpoisoned").len() == 4
    });
    let seen: Vec<String> = peer
        .record
        .outcomes
        .lock()
        .expect("unpoisoned")
        .iter()
        .map(|o| o.to_lowercase())
        .collect();
    assert!(seen[0].contains("reject"), "{seen:?}");
    assert!(seen[1].contains("releas"), "{seen:?}");
    assert!(seen[2].contains("modif"), "{seen:?}");
    assert!(seen[3].contains("accept"), "{seen:?}");
    // SAFETY: live handles, dropped once.
    unsafe {
        weida_amqp_link_drop(link);
        weida_amqp_session_drop(session);
        weida_amqp_connection_drop(conn);
        weida_amqp_context_drop(ctx);
    }
}

#[test]
fn encoded_sections_are_sent_as_they_are_and_a_sender_may_send_once_credit_arrives() {
    let peer = Peer::start(Plan::serve());
    let ctx = context();
    let conn = connect(ctx, peer.port());
    let session = begin(conn);
    let link = sender(session, "payload", "q1");
    // SAFETY: live handles and writable out-parameters, dropped once.
    unsafe {
        // The peer's receiver grants credit by itself; the link says so.
        weida_testkit::poll_until("credit and window", WAIT, || {
            weida_amqp_link_may_send(link) == 1
        });

        let m = string_message("raw");
        let mut encoded = null_mut();
        ok(weida_amqp_message_encode(m, &mut encoded));
        let mut len = 0;
        let data = weida_amqp_bytes_data(encoded, &mut len);
        let mut op = null_mut();
        let mut sent = null_mut();
        ok(weida_amqp_link_send_payload(link, data, len, &mut op));
        ok(settle("the send", |t| {
            weida_amqp_link_send_payload_op_wait(op, t, &mut sent)
        }));
        let id = weida_amqp_sent_delivery_id(sent);
        weida_amqp_sent_drop(sent);
        weida_amqp_link_send_payload_op_drop(op);
        let outcome = settled(link, id);
        assert_eq!(
            weida_amqp_outcome_kind(outcome),
            WEIDA_AMQP_OUTCOME_ACCEPTED
        );
        weida_amqp_outcome_drop(outcome);
        weida_amqp_bytes_drop(encoded);
        weida_amqp_message_drop(m);
    }
    let received = peer.record.received.lock().expect("unpoisoned").clone();
    assert_eq!(received.len(), 1);
    assert!(received[0].body.contains("raw"), "{}", received[0].body);
    // SAFETY: live handles, dropped once.
    unsafe {
        weida_amqp_link_drop(link);
        weida_amqp_session_drop(session);
        weida_amqp_connection_drop(conn);
        weida_amqp_context_drop(ctx);
    }
}

#[test]
fn a_stop_leaves_no_credit_and_the_session_flow_and_window_replenish_succeed() {
    let peer = Peer::start(Plan {
        keep_open: true,
        ..Plan::serve()
    });
    let ctx = context();
    let conn = connect(ctx, peer.port());
    let session = begin(conn);
    let link = receiver(session, "stopped", "q1");
    grant(link, 3);
    // SAFETY: live handles and writable out-parameters; each op is dropped once.
    unsafe {
        let mut op = null_mut();
        ok(weida_amqp_link_stop(link, &mut op));
        finish!(
            "the stop",
            op,
            weida_amqp_link_stop_op_wait,
            weida_amqp_link_stop_op_drop
        );
        let mut credit = null_mut();
        ok(weida_amqp_link_credit(link, &mut credit));
        assert_eq!(weida_amqp_credit_link_credit(credit), 0);
        weida_amqp_credit_drop(credit);

        let mut op = null_mut();
        ok(weida_amqp_link_replenish_session_window(link, &mut op));
        finish!(
            "the replenish",
            op,
            weida_amqp_link_replenish_session_window_op_wait,
            weida_amqp_link_replenish_session_window_op_drop
        );
        let mut op = null_mut();
        ok(weida_amqp_session_flow(session, 1, &mut op));
        finish!(
            "the flow",
            op,
            weida_amqp_session_flow_op_wait,
            weida_amqp_session_flow_op_drop
        );
        let mut windows = null_mut();
        ok(weida_amqp_session_windows(session, &mut windows));
        assert_eq!(
            weida_amqp_windows_incoming_window(windows),
            WEIDA_AMQP_DEFAULT_WINDOW
        );
        weida_amqp_windows_drop(windows);
        weida_amqp_link_drop(link);
        weida_amqp_session_drop(session);
        weida_amqp_connection_drop(conn);
        weida_amqp_context_drop(ctx);
    }
}
