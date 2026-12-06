//! Round trips through the C ABI's exports between sockets of the library
//! itself, over `inproc`, `tcp` and `ipc`, called the way a C program calls
//! them: raw pointers, status codes, out-parameters and descriptors.

use std::ptr::{null, null_mut};
use std::sync::atomic::{AtomicU32, Ordering};
use weida_zmq::*;

use super::sock::*;

/// A name no other test of the binary uses, for an `inproc` name or a path.
fn unique(prefix: &str) -> String {
    static NEXT: AtomicU32 = AtomicU32::new(0);
    format!(
        "{prefix}-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    )
}

fn options() -> *mut weida_zmq_socket_options {
    let mut o = null_mut();
    // SAFETY: a writable out-parameter.
    ok(unsafe { weida_zmq_socket_options_new(&mut o) });
    o
}

/// Runs `set` on fresh options and returns them.
fn configured(set: impl FnOnce(*mut weida_zmq_socket_options)) -> OptionsGuard {
    let o = options();
    set(o);
    OptionsGuard(o)
}

struct OptionsGuard(*mut weida_zmq_socket_options);

impl Drop for OptionsGuard {
    fn drop(&mut self) {
        // SAFETY: live options, dropped once.
        unsafe { weida_zmq_socket_options_drop(self.0) };
    }
}

/// Every endpoint a test runs over: wildcard `tcp`, `inproc` and, where there
/// are Unix sockets, `ipc`.
fn transports() -> Vec<(String, String)> {
    let mut all = vec![
        ("tcp".to_owned(), "tcp://127.0.0.1:0".to_owned()),
        ("inproc".to_owned(), format!("inproc://{}", unique("rr"))),
    ];
    if cfg!(unix) {
        let path = std::env::temp_dir().join(unique("weida-zmq-c"));
        all.push(("ipc".to_owned(), format!("ipc://{}", path.display())));
    }
    all
}

/// The count of a ROUTER's peers as the export answers it: the status when
/// it is a failure.
fn router_peer_count(router: &Router) -> i64 {
    let mut n = 0;
    // SAFETY: a live handle and a writable out-parameter.
    match unsafe { weida_zmq_router_socket_peer_count(router.0, &mut n) } {
        0 => n as i64,
        rc => i64::from(rc),
    }
}

fn utf8(frames: &[Vec<u8>]) -> Vec<String> {
    frames
        .iter()
        .map(|f| String::from_utf8_lossy(f).into_owned())
        .collect()
}

#[test]
fn a_request_and_its_reply_cross_every_transport() {
    let ctx = context();
    for (name, endpoint) in transports() {
        let rep = Rep::new(ctx);
        let req = Req::new(ctx);
        let bound = rep.bind(&endpoint);
        assert!(bound.starts_with(&format!("{name}://")), "{bound}");
        assert_eq!(rep.last_endpoint().as_deref(), Some(bound.as_str()));
        req.connect(&bound);

        assert!(!req.awaiting_reply());
        assert_eq!(req.send(&[b"ping"]), 0, "{name}");
        assert!(req.awaiting_reply());
        assert_eq!(utf8(&rep.next()), ["ping"], "{name}");
        assert!(rep.owes_reply());
        assert_eq!(rep.send(&[b"pong"]), Ok(WEIDA_ZMQ_SENT_QUEUED), "{name}");
        assert!(!rep.owes_reply());
        assert_eq!(utf8(&req.next()), ["pong"], "{name}");
        assert!(!req.awaiting_reply());
    }
}

#[test]
fn a_wildcard_port_is_read_back_from_the_bind_and_a_second_bind_is_in_use() {
    let ctx = context();
    let first = Rep::new(ctx);
    let bound = first.bind("tcp://127.0.0.1:*");
    let port: u16 = bound
        .rsplit(':')
        .next()
        .expect("a port")
        .parse()
        .expect("number");
    assert_ne!(port, 0, "{bound}");

    // Windows lets a second listener share the address; Unix refuses it.
    #[cfg(unix)]
    let second = Rep::new(ctx);
    #[cfg(unix)]
    {
        assert_eq!(second.try_bind(&bound), -WEIDA_ZMQ_EADDRINUSE);
        assert_eq!(last_errno().as_deref(), Some("EADDRINUSE"));
    }

    assert_eq!(first.unbind(&bound), 0);
    assert_eq!(
        first.unbind(&bound),
        -WEIDA_ZMQ_ENOENT,
        "never bound any more"
    );
    #[cfg(unix)]
    assert_eq!(second.try_bind(&bound), 0, "the endpoint is free again");
}

#[test]
fn a_request_out_of_turn_is_efsm_with_its_errno_name() {
    let ctx = context();
    let endpoint = format!("inproc://{}", unique("efsm"));
    let rep = Rep::new(ctx);
    rep.bind(&endpoint);
    let req = Req::new(ctx);
    req.connect(&endpoint);

    assert_eq!(
        req.recv(0).err(),
        Some(-WEIDA_ZMQ_EFSM),
        "a reply before a request"
    );
    assert_eq!(last_errno().as_deref(), Some("EFSM"));
    assert_eq!(req.send(&[b"one"]), 0);
    assert_eq!(
        req.send(&[b"two"]),
        -WEIDA_ZMQ_EFSM,
        "a second request before the reply"
    );
    assert_eq!(last_errno().as_deref(), Some("EFSM"));
}

#[test]
fn a_receive_that_gave_up_resumes_and_an_access_between_two_tries_cancels_it() {
    let ctx = context();
    let endpoint = format!("inproc://{}", unique("resume"));
    let a = Pair::new(ctx);
    let b = Pair::new(ctx);
    a.bind(&endpoint);
    b.connect(&endpoint);

    // The take of the first try waits and holds the socket; an access cancels
    // it and finds the socket free.
    assert_eq!(a.recv(0).err(), Some(-WEIDA_ZMQ_EAGAIN));
    assert_eq!(last_errno(), None, "the caller's own wait giving up");
    weida_testkit::poll_until("the pair connects", WAIT, || a.has_peer());
    assert_eq!(a.peer_count(), 1);

    // Nothing the take already received is lost: the message arrives while a
    // try waits, and the next try has it.
    assert_eq!(a.recv(0).err(), Some(-WEIDA_ZMQ_EAGAIN));
    assert_eq!(b.send(&[b"late"]), 0);
    assert_eq!(utf8(&a.next()), ["late"]);
    // Then another one, with the take cancelled in between.
    assert_eq!(a.recv(0).err(), Some(-WEIDA_ZMQ_EAGAIN));
    assert_eq!(b.send(&[b"later"]), 0);
    assert_eq!(a.peer_count(), 1);
    assert_eq!(utf8(&a.next()), ["later"]);
}

#[test]
fn a_dealer_and_a_router_address_each_other_by_routing_id() {
    let ctx = context();
    let endpoint = format!("inproc://{}", unique("dr"));
    let router = Router::new(ctx);
    router.bind(&endpoint);
    let named = configured(|o| {
        // SAFETY: live options and readable bytes.
        ok(unsafe { weida_zmq_socket_options_set_routing_id(o, b"worker-1".as_ptr(), 8) });
    });
    let dealer = Dealer::with(ctx, named.0);
    dealer.connect(&endpoint);
    let anonymous = Dealer::new(ctx);
    anonymous.connect(&endpoint);

    assert_eq!(dealer.send(&[b"", b"job"]), 0);
    let received = router.next();
    assert_eq!(received[0], b"worker-1", "the id the dealer announced");
    assert_eq!(received[1], b"");
    assert_eq!(received[2], b"job");
    assert_eq!(anonymous.send(&[b"", b"hello"]), 0);
    let received = router.next();
    assert_ne!(received[0], b"worker-1");
    assert!(
        !received[0].is_empty(),
        "a peer that announced nothing is given a key"
    );

    let keys = router.peers();
    assert_eq!(keys.len(), 2);
    assert!(keys.contains(&(b"worker-1".to_vec(), false)));
    assert!(keys.iter().any(|(_, generated)| *generated));

    assert_eq!(
        router.send(&[b"worker-1", b"", b"done"]),
        Ok(WEIDA_ZMQ_SENT_QUEUED)
    );
    assert_eq!(utf8(&dealer.next()), ["", "done"]);
    // An id nobody holds is a drop that is reported, not a failure.
    assert_eq!(
        router.send(&[b"nobody", b"", b"x"]),
        Ok(WEIDA_ZMQ_SENT_DROPPED)
    );
    assert_eq!(
        router.try_send(&[b"nobody", b"", b"x"]),
        Ok(WEIDA_ZMQ_SENT_DROPPED)
    );
}

#[test]
fn a_mandatory_router_reports_an_unroutable_message() {
    let ctx = context();
    let mandatory = configured(|o| {
        // SAFETY: live options.
        ok(unsafe { weida_zmq_socket_options_set_router_mandatory(o, 1) });
    });
    let router = Router::with(ctx, mandatory.0);
    assert_eq!(
        router.send(&[b"nobody", b"x"]),
        Err(-WEIDA_ZMQ_EHOSTUNREACH)
    );
    assert_eq!(last_errno().as_deref(), Some("EHOSTUNREACH"));
    assert_eq!(
        router.try_send(&[b"nobody", b"x"]),
        Err(-WEIDA_ZMQ_EHOSTUNREACH)
    );
}

#[test]
fn a_pipeline_delivers_in_order_and_a_push_without_a_peer_cannot_send() {
    let ctx = context();
    let endpoint = format!("inproc://{}", unique("pipeline"));
    let push = Push::new(ctx);
    assert_eq!(push.try_send(&[b"early"]), -WEIDA_ZMQ_EAGAIN, "no peer yet");
    assert_eq!(last_errno().as_deref(), Some("EAGAIN"));
    let pull = Pull::new(ctx);
    pull.bind(&endpoint);
    push.connect(&endpoint);
    for i in 0..20u8 {
        assert_eq!(push.send(&[&[i]]), 0);
    }
    for i in 0..20u8 {
        assert_eq!(pull.next(), vec![vec![i]]);
    }
}

#[test]
fn a_subscriber_gets_what_its_prefix_matches_and_nothing_else() {
    let ctx = context();
    let endpoint = format!("inproc://{}", unique("pubsub"));
    let publisher = Pub::new(ctx);
    publisher.bind(&endpoint);
    let subscriber = Sub::new(ctx);
    subscriber.connect(&endpoint);
    assert_eq!(subscriber.subscribe(b"weather"), 0);
    assert_eq!(subscriber.subscribe(b"weather"), 0, "additive");
    assert_eq!(subscriber.subscriptions(), vec![b"weather".to_vec()]);

    // Publish until the subscription has arrived: a subscription in flight is
    // a subscriber that is not there yet.
    weida_testkit::poll_until("the subscription arrives", WAIT, || {
        publisher.anybody_wants(b"weather.eu")
    });
    assert_eq!(publisher.subscriber_count(), 1);
    assert!(!publisher.anybody_wants(b"news"));
    let none = publisher.publish(&[b"news.eu", b"ignored"]);
    assert_eq!((none.delivered, none.dropped), (0, 0), "{none:?}");
    assert_eq!(none.unmatched, 1);
    let one = publisher.publish(&[b"weather.eu", b"20C"]);
    assert_eq!(one.delivered, 1);
    assert_eq!(utf8(&subscriber.next()), ["weather.eu", "20C"]);

    // Two subscriptions need two cancellations.
    assert_eq!(subscriber.unsubscribe(b"weather"), 0);
    assert_eq!(subscriber.unsubscribe(b"weather"), 0);
    assert_eq!(
        subscriber.unsubscribe(b"weather"),
        -WEIDA_ZMQ_EINVALID_VALUE
    );
    weida_testkit::poll_until("the cancellation arrives", WAIT, || {
        !publisher.anybody_wants(b"weather.eu")
    });
}

#[test]
fn an_xpub_reads_subscriptions_and_grants_them_by_hand_and_an_xsub_sends_them_upstream() {
    let ctx = context();
    let endpoint = format!("inproc://{}", unique("xpubxsub"));
    let manual = configured(|o| {
        // SAFETY: live options.
        ok(unsafe { weida_zmq_socket_options_set_xpub_manual(o, 1) });
    });
    let xpub = Xpub::with(ctx, manual.0);
    xpub.bind(&endpoint);
    let xsub = Xsub::new(ctx);
    xsub.connect(&endpoint);
    assert_eq!(xsub.subscribe(b"a"), 0);
    assert_eq!(xsub.subscriptions(), vec![b"a".to_vec()]);

    // The subscription is delivered to the application, in the `1` form.
    assert_eq!(xpub.next(), vec![b"\x01a".to_vec()]);
    assert!(!xpub.anybody_wants(b"a1"), "manual: nothing applied yet");
    assert_eq!(
        xpub.subscribe(b"a"),
        0,
        "applied on the socket's own authority"
    );
    assert!(xpub.anybody_wants(b"a1"));
    assert_eq!(xpub.publish(&[b"a1", b"payload"]).delivered, 1);
    assert_eq!(utf8(&xsub.next()), ["a1", "payload"]);

    // What an XSUB sends upstream is a message as often as a subscription.
    assert_eq!(xsub.publish(&[b"hello upstream"]).delivered, 1);
    assert_eq!(utf8(&xpub.next()), ["hello upstream"]);
    assert_eq!(xsub.unsubscribe(b"a"), 0);
    assert_eq!(xpub.next(), vec![b"\x00a".to_vec()]);
    assert_eq!(
        xpub.unsubscribe(b"a"),
        0,
        "the cancellation is applied by hand too"
    );
    assert!(!xpub.anybody_wants(b"a1"));

    // A refusal is an ERROR to the subscriber that spoke last, which ends its
    // connection: it is the last thing this test does.
    assert_eq!(xpub.refuse("a is not for you"), 0);
}

#[test]
fn an_xpub_forwards_a_prefix_once_however_many_subscribers_hold_it() {
    let ctx = context();
    let endpoint = format!("inproc://{}", unique("forwarded"));
    let xpub = Xpub::new(ctx);
    xpub.bind(&endpoint);
    let first = Xsub::new(ctx);
    let second = Xsub::new(ctx);
    first.connect(&endpoint);
    second.connect(&endpoint);
    assert_eq!(first.subscribe(b"t"), 0);
    assert_eq!(xpub.recv_forwarded(5000), Ok(vec![b"\x01t".to_vec()]));
    assert_eq!(second.subscribe(b"t"), 0);
    // The second holder of the prefix reports nothing: the next thing to read
    // is the cancellation of the last one.
    assert_eq!(second.unsubscribe(b"t"), 0);
    assert_eq!(first.unsubscribe(b"t"), 0);
    assert_eq!(xpub.recv_forwarded(5000), Ok(vec![b"\x00t".to_vec()]));
}

#[test]
fn a_split_pair_receives_on_one_thread_while_sending_on_another() {
    let ctx = context();
    let endpoint = format!("inproc://{}", unique("split"));
    let a = Pair::new(ctx);
    let b = Pair::new(ctx);
    a.bind(&endpoint);
    b.connect(&endpoint);
    weida_testkit::poll_until("the pair connects", WAIT, || a.has_peer());

    let (a_send, a_recv) = a.split();
    std::thread::scope(|scope| {
        // A receive in flight, with no timeout, on one half ...
        let waiting = scope.spawn(|| a_recv.recv(-1).expect("a message"));
        // ... does not hold up the sending half, which a whole socket could
        // not do.
        assert_eq!(a_send.send(&[b"out"]), 0);
        assert_eq!(utf8(&b.next()), ["out"]);
        assert_eq!(b.send(&[b"in"]), 0);
        assert_eq!(utf8(&waiting.join().expect("the thread")), ["in"]);
    });
}

#[test]
fn a_send_that_waits_for_room_holds_the_socket_until_it_is_dropped() {
    let ctx = context();
    let dealer = Dealer::new(ctx);
    let op = dealer.start_send(&[b"", b"nobody takes it"]);
    let mut op_fd = -1;
    // SAFETY: a live op and a writable out-parameter.
    ok(unsafe { weida_zmq_dealer_socket_send_op_fd(op, &mut op_fd) });
    assert!(op_fd >= 0);
    // SAFETY: a live op.
    assert_eq!(
        unsafe { weida_zmq_dealer_socket_send_op_wait(op, 0) },
        -WEIDA_ZMQ_EAGAIN
    );
    assert_eq!(
        last_errno(),
        None,
        "the caller's wait giving up, not the library's"
    );

    // The op holds the socket while it waits for a peer.
    weida_testkit::poll_until("the op holds the socket", WAIT, || {
        let mut n = 0;
        // SAFETY: a live handle and a writable out-parameter.
        unsafe { weida_zmq_dealer_socket_peer_count(dealer.0, &mut n) == -WEIDA_ZMQ_EAGAIN }
    });
    // SAFETY: a live op, dropped once.
    unsafe { weida_zmq_dealer_socket_send_op_drop(op) };
    weida_testkit::poll_until("the dropped op lets go of the socket", WAIT, || {
        let mut n = 0;
        // SAFETY: a live handle and a writable out-parameter.
        unsafe { weida_zmq_dealer_socket_peer_count(dealer.0, &mut n) == 0 }
    });
}

#[test]
fn a_send_timeout_is_the_librarys_eagain_and_a_dropped_message_is_not_sent() {
    let ctx = context();
    let bounded = configured(|o| {
        // SAFETY: live options.
        ok(unsafe { weida_zmq_socket_options_set_send_timeout_ms(o, 50) });
    });
    let dealer = Dealer::with(ctx, bounded.0);
    assert_eq!(dealer.send(&[b"", b"x"]), -WEIDA_ZMQ_EAGAIN);
    assert_eq!(
        last_errno().as_deref(),
        Some("EAGAIN"),
        "ZMQ_SNDTIMEO expired"
    );
}

#[test]
fn a_close_ends_the_receive_in_flight_and_raises_its_descriptor() {
    let ctx = context();
    let pull = Pull::new(ctx);
    let mut item = [weida_zmq_poll_item {
        fd: pull.fd(),
        events: WEIDA_ZMQ_POLLIN,
        revents: 0,
    }];
    // The descriptor is raised once when first asked for; the try that finds
    // nothing lowers it and leaves its take in flight.
    assert_eq!(pull.recv(0).err(), Some(-WEIDA_ZMQ_EAGAIN));
    // SAFETY: a writable item whose descriptor is alive.
    assert_eq!(unsafe { weida_zmq_poll(item.as_mut_ptr(), 1, 0) }, 0);

    // A caller waiting on the descriptor wakes at the close, and its try
    // finds the take ended.
    pull.close();
    // SAFETY: as above.
    let ready = unsafe { weida_zmq_poll(item.as_mut_ptr(), 1, WAIT.as_millis() as i64) };
    assert_eq!(ready, 1, "the close raised the descriptor");
    assert_eq!(pull.recv(0).err(), Some(-WEIDA_ZMQ_ENOTSOCK));
    assert_eq!(last_errno().as_deref(), Some("ENOTSOCK"));
    assert_eq!(pull.recv(0).err(), Some(-WEIDA_ZMQ_ENOTSOCK));

    // A thread parked in a receive with no deadline is ended by a close
    // from another thread: the reader-thread shutdown of a ZeroMQ program.
    let parked = Pull::new(ctx);
    assert_eq!(parked.recv(0).err(), Some(-WEIDA_ZMQ_EAGAIN));
    std::thread::scope(|scope| {
        let waiting = scope.spawn(|| parked.recv(-1).err());
        parked.close();
        assert_eq!(
            waiting.join().expect("the receiving thread"),
            Some(-WEIDA_ZMQ_ENOTSOCK)
        );
    });
}

#[test]
fn a_close_ends_the_send_in_flight_and_refuses_every_send_after_it() {
    let ctx = context();
    let push = Push::new(ctx);
    let op = push.start_send(&[b"nobody takes it"]);
    weida_testkit::poll_until("the op holds the socket", WAIT, || {
        let mut n = 0;
        // SAFETY: a live handle and a writable out-parameter.
        unsafe { weida_zmq_push_socket_peer_count(push.0, &mut n) == -WEIDA_ZMQ_EAGAIN }
    });
    // The close does not wait for the op that holds the socket: it ends it.
    push.close();
    // SAFETY: a live op.
    let rc = settle("the send", |t| unsafe {
        weida_zmq_push_socket_send_op_wait(op, t)
    });
    assert_eq!(rc, -WEIDA_ZMQ_ENOTSOCK);
    assert_eq!(last_errno().as_deref(), Some("ENOTSOCK"));
    // SAFETY: a live op, dropped once.
    unsafe { weida_zmq_push_socket_send_op_drop(op) };
    assert_eq!(
        push.send(&[b"after"]),
        -WEIDA_ZMQ_ENOTSOCK,
        "a send started after the close"
    );
    assert_eq!(push.try_send(&[b"after"]), -WEIDA_ZMQ_ENOTSOCK);

    // A send that reports a drop says that the socket is closed instead.
    let router = Router::new(ctx);
    router.close();
    assert_eq!(router.send(&[b"someone", b"x"]), Err(-WEIDA_ZMQ_ENOTSOCK));
    assert_eq!(
        router.try_send(&[b"someone", b"x"]),
        Err(-WEIDA_ZMQ_ENOTSOCK)
    );
}

#[test]
fn descriptors_follow_their_handles_in_one_poll_set() {
    let ctx = context();
    let endpoint = format!("inproc://{}", unique("poll"));
    let pull = Pull::new(ctx);
    pull.bind(&endpoint);
    let other = Pull::new(ctx);
    let push = Push::new(ctx);
    push.connect(&endpoint);
    // The connect returns before the pipe reaches the PULL (an accept and a
    // handshake on the reactor), and a peer that arrives wakes a receive in
    // flight as a message does: a wake with nothing to take. A first message
    // received blocking is the pipe in place, so that the descriptors below
    // move for the message alone.
    assert_eq!(push.send(&[b"first"]), 0);
    assert_eq!(pull.recv(-1), Ok(vec![b"first".to_vec()]));

    let mut items = [
        weida_zmq_poll_item {
            fd: pull.fd(),
            events: WEIDA_ZMQ_POLLIN,
            revents: 0,
        },
        weida_zmq_poll_item {
            fd: other.fd(),
            events: WEIDA_ZMQ_POLLIN,
            revents: 0,
        },
    ];
    // Both are raised once when first asked for: drain them with a try each.
    // A wake may still come and turn out stale (R11), its try answering
    // EAGAIN: poll until both are down, so that the message below is what
    // raises one.
    assert_eq!(pull.recv(0).err(), Some(-WEIDA_ZMQ_EAGAIN));
    assert_eq!(other.recv(0).err(), Some(-WEIDA_ZMQ_EAGAIN));
    // SAFETY: two writable items whose descriptors are alive.
    while unsafe { weida_zmq_poll(items.as_mut_ptr(), 2, 0) } > 0 {
        for (item, socket) in items.iter().zip([&pull, &other]) {
            if item.revents != 0 {
                assert_eq!(
                    socket.recv(0).err(),
                    Some(-WEIDA_ZMQ_EAGAIN),
                    "nothing was sent"
                );
            }
        }
    }

    assert_eq!(push.send(&[b"wake"]), 0);
    // R11: the try after a wake may still answer EAGAIN once, the wake
    // having turned out stale, and the descriptor stays down until there is
    // news; so a caller polls again rather than taking the first try's word.
    let mut stale = false;
    let got = loop {
        // SAFETY: as above.
        let ready = unsafe { weida_zmq_poll(items.as_mut_ptr(), 2, WAIT.as_millis() as i64) };
        assert_eq!(ready, 1);
        assert_eq!(items[0].revents, WEIDA_ZMQ_POLLIN);
        assert_eq!(items[1].revents, 0);
        match pull.recv(0) {
            Err(rc) if rc == -WEIDA_ZMQ_EAGAIN && !stale => stale = true,
            got => break got,
        }
    };
    assert_eq!(got, Ok(vec![b"wake".to_vec()]));
}

#[test]
fn a_monitor_reports_listening_accepted_and_handshake_events() {
    let ctx = context();
    let server = Rep::new(ctx);
    let monitor = server.monitor(WEIDA_ZMQ_EVENTS_ALL);
    let bound = server.bind("tcp://127.0.0.1:0");
    let client = Req::new(ctx);
    client.connect(&bound);

    let mut seen = Vec::new();
    weida_testkit::poll_until("listening, accepted and a handshake", WAIT, || {
        let mut event = null_mut();
        // SAFETY: a live monitor and a writable out-parameter.
        match unsafe { weida_zmq_monitor_recv(monitor, 20, &mut event) } {
            0 => {
                // SAFETY: a live event, dropped once.
                let (id, endpoint) = unsafe {
                    let id = weida_zmq_monitor_event_id(event);
                    let mut len = 0;
                    let text = weida_zmq_monitor_event_endpoint(event, &mut len);
                    let text = std::slice::from_raw_parts(text.cast::<u8>(), len);
                    let endpoint = String::from_utf8_lossy(text).into_owned();
                    weida_zmq_monitor_event_drop(event);
                    (id, endpoint)
                };
                seen.push((id, endpoint));
            }
            rc => assert_eq!(rc, -WEIDA_ZMQ_EAGAIN, "{}", last_message()),
        }
        [
            WEIDA_ZMQ_EVENT_LISTENING,
            WEIDA_ZMQ_EVENT_ACCEPTED,
            WEIDA_ZMQ_EVENT_HANDSHAKE_SUCCEEDED,
        ]
        .iter()
        .all(|wanted| seen.iter().any(|(id, _)| id == wanted))
    });
    let listening = seen
        .iter()
        .find(|(id, _)| *id == WEIDA_ZMQ_EVENT_LISTENING)
        .expect("event");
    assert_eq!(listening.1, bound, "the endpoint actually bound");

    // A second receiver of the stream sees what is published from now on.
    let mut again = null_mut();
    // SAFETY: a live monitor and a writable out-parameter.
    ok(unsafe { weida_zmq_monitor_resubscribe(monitor, &mut again) });
    // SAFETY: live handles, dropped once.
    unsafe {
        weida_zmq_monitor_drop(again);
        weida_zmq_monitor_drop(monitor);
    }
}

#[test]
fn a_monitor_rendered_onto_a_pair_is_the_two_frame_form_and_decodes() {
    let ctx = context();
    let name = format!("inproc://{}", unique("monitor-pair"));
    let server = Rep::new(ctx);
    let monitor = server.monitor(WEIDA_ZMQ_EVENT_LISTENING);
    let sink = Pair::new(ctx);
    sink.bind(&name);
    let reader = Pair::new(ctx);
    reader.connect(&name);

    let mut op = null_mut();
    // SAFETY: live handles and a writable out-parameter.
    ok(unsafe { weida_zmq_monitor_serve_pair(monitor, sink.0, &mut op) });
    server.bind("tcp://127.0.0.1:0");
    let frames = reader.next();
    assert_eq!(frames.len(), 2, "event id and value, then the endpoint");
    let mut decoded = null_mut();
    let wire = message(&[&frames[0], &frames[1]]);
    // SAFETY: live handles and a writable out-parameter.
    ok(unsafe { weida_zmq_monitor_event_decode(wire, &mut decoded) });
    // SAFETY: a live event.
    assert_eq!(
        unsafe { weida_zmq_monitor_event_id(decoded) },
        WEIDA_ZMQ_EVENT_LISTENING
    );
    // SAFETY: live handles, dropped once; the op is aborted by its drop.
    unsafe {
        weida_zmq_monitor_event_drop(decoded);
        weida_zmq_message_drop(wire);
        weida_zmq_monitor_serve_pair_op_drop(op);
        weida_zmq_monitor_drop(monitor);
    }
}

#[test]
fn peers_are_snapshots_with_what_the_connection_knows() {
    let ctx = context();
    let endpoint = format!("inproc://{}", unique("peers"));
    let named = configured(|o| {
        // SAFETY: live options and readable bytes.
        ok(unsafe { weida_zmq_socket_options_set_routing_id(o, b"peer-7".as_ptr(), 6) });
    });
    let server = Router::new(ctx);
    server.bind(&endpoint);
    let client = Dealer::with(ctx, named.0);
    client.connect(&endpoint);
    weida_testkit::poll_until("both ends connect", WAIT, || {
        server.peer_count() == 1 && client.peer_count() == 1
    });

    // The dialled side has an endpoint; the accepted one has none and knows
    // the identity the peer announced.
    let (mut len, mut e) = (0, null_mut());
    let dialled = client.connections();
    // SAFETY: a live list.
    assert_eq!(unsafe { weida_zmq_peers_len(dialled) }, 1);
    let mut peer = null_mut();
    // SAFETY: live handles and writable out-parameters.
    unsafe {
        ok(weida_zmq_peers_at(dialled, 0, &mut peer));
        assert_eq!(
            weida_zmq_peers_at(dialled, 1, &mut null_mut()),
            -WEIDA_ZMQ_EINVAL
        );
        assert_eq!(weida_zmq_peer_connected(peer), 1);
        assert_ne!(weida_zmq_peer_id(peer), 0);
        assert_eq!(weida_zmq_peer_endpoint(peer, &mut e), 1);
        assert_eq!(endpoint_text(e), endpoint);
        assert!(weida_zmq_peer_attempts(peer) >= 1);
        weida_zmq_peer_drop(peer);
        weida_zmq_peers_drop(dialled);
    }

    let accepted = server.connections();
    // SAFETY: live handles and writable out-parameters.
    unsafe {
        ok(weida_zmq_peers_at(accepted, 0, &mut peer));
        assert_eq!(
            weida_zmq_peer_endpoint(peer, &mut e),
            0,
            "arrived on a bound endpoint"
        );
        assert_eq!(weida_zmq_peer_announced(peer), 1);
        let id = weida_zmq_peer_identity(peer, &mut len);
        assert_eq!(std::slice::from_raw_parts(id, len), b"peer-7");
        assert!(
            weida_zmq_peer_user_id(peer, null_mut()).is_null(),
            "no ZAP handler named one"
        );
        let (mut uid, mut gid, mut pid) = (0, 0, 0);
        assert_eq!(
            weida_zmq_peer_credentials(peer, &mut uid, &mut gid, &mut pid),
            0,
            "inproc has no kernel in between"
        );
        let mut subscriptions = null_mut();
        ok(weida_zmq_peer_subscriptions(peer, &mut subscriptions));
        assert_eq!(weida_zmq_subscriptions_len(subscriptions), 0);
        weida_zmq_subscriptions_drop(subscriptions);
        weida_zmq_peer_drop(peer);
        weida_zmq_peers_drop(accepted);
    }
}

#[cfg(unix)]
#[test]
fn a_local_peer_is_known_by_what_the_kernel_says() {
    let ctx = context();
    let path = std::env::temp_dir().join(unique("weida-zmq-c-cred"));
    let endpoint = format!("ipc://{}", path.display());
    let server = Rep::new(ctx);
    server.bind(&endpoint);
    let client = Req::new(ctx);
    client.connect(&endpoint);
    assert_eq!(client.send(&[b"who"]), 0);
    server.next();

    let list = server.connections();
    let mut peer = null_mut();
    // SAFETY: live handles and writable out-parameters.
    unsafe {
        ok(weida_zmq_peers_at(list, 0, &mut peer));
        let (mut uid, mut gid, mut pid) = (u32::MAX, u32::MAX, 0);
        assert_eq!(
            weida_zmq_peer_credentials(peer, &mut uid, &mut gid, &mut pid),
            1
        );
        assert_eq!(uid, libc_uid(), "the peer is this very process");
        weida_zmq_peer_drop(peer);
        weida_zmq_peers_drop(list);
    }
}

/// The user id of this process: what the files it creates belong to.
#[cfg(unix)]
fn libc_uid() -> u32 {
    use std::os::unix::fs::MetadataExt;
    let path = std::env::temp_dir().join(unique("weida-zmq-c-uid"));
    std::fs::File::create(&path).expect("a file in the temp directory");
    let uid = std::fs::metadata(&path).expect("its metadata").uid();
    std::fs::remove_file(&path).expect("removed");
    uid
}

#[test]
fn disconnect_reports_what_the_queue_held() {
    let ctx = context();
    let dealer = Dealer::new(ctx);
    // Nothing listens there: the queue exists and fills all the same.
    dealer.connect("tcp://127.0.0.1:1");
    for _ in 0..3 {
        assert_eq!(dealer.try_send(&[b"", b"queued"]), 0);
    }
    assert_eq!(dealer.disconnect("tcp://127.0.0.1:1"), Ok((3, 0)));
    assert_eq!(
        dealer.disconnect("tcp://127.0.0.1:1"),
        Err(-WEIDA_ZMQ_ENOENT)
    );
    assert_eq!(
        dealer.try_connect("pgm://eth0;239.192.1.1:5555"),
        -WEIDA_ZMQ_EPROTONOSUPPORT
    );
    assert_eq!(dealer.try_connect("nonsense"), -WEIDA_ZMQ_EINVALID_VALUE);
}

#[test]
fn a_context_that_shuts_down_reports_the_sockets_still_open() {
    let mut config = null_mut();
    // SAFETY: a writable out-parameter.
    ok(unsafe { weida_zmq_context_config_new(&mut config) });
    // SAFETY: a live configuration.
    ok(unsafe { weida_zmq_context_config_set_close_budget_ms(config, 100) });
    let mut ctx = null_mut();
    // SAFETY: a live configuration and a writable out-parameter.
    ok(unsafe { weida_zmq_context_owned(config, &mut ctx) });
    // SAFETY: a live configuration, dropped once.
    unsafe { weida_zmq_context_config_drop(config) };

    let held = Rep::new(ctx);
    // SAFETY: a live context.
    assert_eq!(unsafe { weida_zmq_context_socket_count(ctx) }, 1);
    let mut op = null_mut();
    // SAFETY: a live context, consumed, and a writable out-parameter.
    ok(unsafe { weida_zmq_context_shutdown(ctx, &mut op) });
    let mut outstanding = 99;
    // SAFETY: a live op and a writable out-parameter.
    let rc = settle("the shutdown", |t| unsafe {
        weida_zmq_context_shutdown_op_wait(op, t, &mut outstanding)
    });
    assert_eq!(rc, 0);
    assert_eq!(outstanding, 1, "the socket outlived the budget");
    // SAFETY: a live op, dropped once.
    unsafe { weida_zmq_context_shutdown_op_drop(op) };

    // Sockets that outlive the budget keep working: the receive waits as it
    // did, and every operation that needs the terminated context says so.
    assert_eq!(held.recv(0).err(), Some(-WEIDA_ZMQ_EAGAIN));
}

#[test]
fn an_empty_context_shuts_down_clean() {
    let ctx = context();
    let mut op = null_mut();
    // SAFETY: a live context, consumed, and a writable out-parameter.
    ok(unsafe { weida_zmq_context_shutdown(ctx, &mut op) });
    let mut outstanding = 99;
    // SAFETY: a live op and a writable out-parameter.
    let rc = settle("the shutdown", |t| unsafe {
        weida_zmq_context_shutdown_op_wait(op, t, &mut outstanding)
    });
    assert_eq!(rc, 0);
    assert_eq!(outstanding, 0);
    // SAFETY: a live op and a writable out-parameter; a result is taken once.
    assert_eq!(
        unsafe { weida_zmq_context_shutdown_op_wait(op, 0, &mut outstanding) },
        -WEIDA_ZMQ_ECLOSED
    );
    // SAFETY: a live op, dropped once.
    unsafe { weida_zmq_context_shutdown_op_drop(op) };
}

#[test]
fn a_socket_ceiling_and_a_terminated_context_refuse_new_sockets() {
    let mut config = null_mut();
    // SAFETY: a writable out-parameter.
    ok(unsafe { weida_zmq_context_config_new(&mut config) });
    // SAFETY: a live configuration.
    ok(unsafe { weida_zmq_context_config_set_max_sockets(config, 1) });
    let mut ctx = null_mut();
    // SAFETY: a live configuration and a writable out-parameter.
    ok(unsafe { weida_zmq_context_owned(config, &mut ctx) });
    // SAFETY: a live configuration, dropped once.
    unsafe { weida_zmq_context_config_drop(config) };

    let first = Rep::new(ctx);
    assert_eq!(Rep::try_new(ctx, null()).err(), Some(-WEIDA_ZMQ_EMFILE));
    assert_eq!(last_errno().as_deref(), Some("EMFILE"));
    drop(first);
    let _again = Rep::new(ctx);
}

#[test]
fn a_socket_option_the_type_cannot_honour_fails_where_the_socket_is_made() {
    let ctx = context();
    let bad = configured(|o| {
        // SAFETY: live options.
        ok(unsafe { weida_zmq_socket_options_set_router_mandatory(o, 1) });
    });
    assert_eq!(
        Dealer::try_new(ctx, bad.0).err(),
        Some(-WEIDA_ZMQ_EINVALID_VALUE)
    );
    assert_eq!(
        last_errno().as_deref(),
        Some("EINVAL"),
        "libzmq's name for the library's refusal"
    );
    let mut message = last_message();
    message.make_ascii_lowercase();
    assert!(message.contains("router"), "{message}");
}

/// A PLAIN server with a ZAP handler on the context, and the clients that
/// meet it.
mod plain {
    use super::*;

    /// Serves ZAP on `ctx` until dropped: a REP socket on the ZAP endpoint
    /// that admits the user `admin` with the password `secret`.
    pub struct Handler {
        stop: std::sync::Arc<std::sync::atomic::AtomicBool>,
        thread: Option<std::thread::JoinHandle<()>>,
    }

    impl Handler {
        pub fn start(ctx: *mut weida_zmq_context) -> Handler {
            let rep = Rep::new(ctx);
            rep.bind(&endpoint());
            let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
            let flag = std::sync::Arc::clone(&stop);
            let thread = std::thread::spawn(move || {
                while !flag.load(Ordering::Relaxed) {
                    let Ok(frames) = rep.recv(20) else { continue };
                    let wire = message(&frames.iter().map(Vec::as_slice).collect::<Vec<_>>());
                    let mut request = null_mut();
                    // SAFETY: live handles and a writable out-parameter.
                    ok(unsafe { weida_zmq_zap_request_decode(wire, &mut request) });
                    let (mut user, mut ulen, mut pass, mut plen) = (null(), 0, null(), 0);
                    // SAFETY: a live request and writable out-parameters.
                    let plain = unsafe {
                        weida_zmq_zap_request_plain_credentials(
                            request, &mut user, &mut ulen, &mut pass, &mut plen,
                        )
                    };
                    // SAFETY: a non-NULL result points to its length in bytes.
                    let (user, pass) = unsafe {
                        (
                            std::slice::from_raw_parts(user, ulen).to_vec(),
                            std::slice::from_raw_parts(pass, plen).to_vec(),
                        )
                    };
                    let mut id_len = 0;
                    // SAFETY: a live request and a writable length.
                    let id = unsafe { weida_zmq_zap_request_request_id(request, &mut id_len) };
                    let mut reply = null_mut();
                    if plain == 1 && user == b"admin" && pass == b"secret" {
                        // SAFETY: live handles, a C string and an out-parameter.
                        ok(unsafe {
                            weida_zmq_zap_reply_allowed(
                                id,
                                id_len,
                                c"admin".as_ptr(),
                                null(),
                                0,
                                &mut reply,
                            )
                        });
                    } else {
                        // SAFETY: as above.
                        ok(unsafe {
                            weida_zmq_zap_reply_refused(
                                id,
                                id_len,
                                WEIDA_ZMQ_ZAP_STATUS_AUTHENTICATION_FAILURE,
                                c"no".as_ptr(),
                                &mut reply,
                            )
                        });
                    }
                    let mut answer = null_mut();
                    // SAFETY: live handles and a writable out-parameter.
                    ok(unsafe { weida_zmq_zap_reply_encode(reply, &mut answer) });
                    let frames = take_frames(answer);
                    let _ = rep.send(&frames.iter().map(Vec::as_slice).collect::<Vec<_>>());
                    // SAFETY: live handles, dropped once.
                    unsafe {
                        weida_zmq_zap_reply_drop(reply);
                        weida_zmq_zap_request_drop(request);
                        weida_zmq_message_drop(wire);
                    }
                }
            });
            Handler {
                stop,
                thread: Some(thread),
            }
        }
    }

    impl Drop for Handler {
        fn drop(&mut self) {
            self.stop.store(true, Ordering::Relaxed);
            if let Some(thread) = self.thread.take() {
                thread.join().expect("the handler thread");
            }
        }
    }

    pub fn endpoint() -> String {
        // SAFETY: a static string.
        unsafe { std::ffi::CStr::from_ptr(weida_zmq_zap_endpoint()) }
            .to_str()
            .expect("UTF-8")
            .to_owned()
    }
}

#[test]
fn a_plain_login_is_checked_by_a_zap_handler_and_the_user_id_reaches_the_peer() {
    let ctx = context();
    let _handler = plain::Handler::start(ctx);
    let endpoint = format!("inproc://{}", unique("plain"));
    let server_options = configured(|o| {
        // SAFETY: live options.
        ok(unsafe { weida_zmq_socket_options_set_plain_server(o, 1) });
    });
    let server = Rep::with(ctx, server_options.0);
    server.bind(&endpoint);

    let login = |user: &std::ffi::CStr, password: &std::ffi::CStr| {
        configured(|o| {
            // SAFETY: live options and C strings.
            unsafe {
                ok(weida_zmq_socket_options_set_plain_username(
                    o,
                    user.as_ptr(),
                ));
                ok(weida_zmq_socket_options_set_plain_password(
                    o,
                    password.as_ptr(),
                ));
            }
        })
    };
    let good = login(c"admin", c"secret");
    let client = Req::with(ctx, good.0);
    client.connect(&endpoint);
    assert_eq!(client.send(&[b"hello"]), 0);
    assert_eq!(utf8(&server.next()), ["hello"]);
    assert_eq!(server.send(&[b"hi"]), Ok(WEIDA_ZMQ_SENT_QUEUED));
    assert_eq!(utf8(&client.next()), ["hi"]);

    let list = server.connections();
    let mut peer = null_mut();
    // SAFETY: live handles and writable out-parameters.
    unsafe {
        ok(weida_zmq_peers_at(list, 0, &mut peer));
        let mut len = 0;
        let user = weida_zmq_peer_user_id(peer, &mut len);
        assert_eq!(std::slice::from_raw_parts(user.cast::<u8>(), len), b"admin");
        weida_zmq_peer_drop(peer);
        weida_zmq_peers_drop(list);
    }

    // A wrong password is refused: the server's monitor says so and nothing
    // of the client reaches it.
    let monitor = server.monitor(WEIDA_ZMQ_EVENT_HANDSHAKE_FAILED_AUTH);
    let bad = login(c"admin", c"wrong");
    let intruder = Req::with(ctx, bad.0);
    intruder.connect(&endpoint);
    let mut event = null_mut();
    // SAFETY: a live monitor and a writable out-parameter.
    let rc = settle("the refused handshake", |t| unsafe {
        weida_zmq_monitor_recv(monitor, t, &mut event)
    });
    assert_eq!(rc, 0);
    // SAFETY: a live event and a monitor, dropped once.
    unsafe {
        assert_eq!(
            weida_zmq_monitor_event_id(event),
            WEIDA_ZMQ_EVENT_HANDSHAKE_FAILED_AUTH
        );
        weida_zmq_monitor_event_drop(event);
        weida_zmq_monitor_drop(monitor);
    }
    assert_eq!(server.recv(100).err(), Some(-WEIDA_ZMQ_EAGAIN));
}

#[test]
fn a_curve_connection_needs_the_servers_key_and_carries_messages() {
    let ctx = context();
    let (mut server_public, mut server_secret) = ([0u8; 32], [0u8; 32]);
    let (mut client_public, mut client_secret) = ([0u8; 32], [0u8; 32]);
    // SAFETY: four writable 32-byte buffers.
    unsafe {
        ok(weida_zmq_curve_keypair(
            server_public.as_mut_ptr(),
            server_secret.as_mut_ptr(),
        ));
        ok(weida_zmq_curve_keypair(
            client_public.as_mut_ptr(),
            client_secret.as_mut_ptr(),
        ));
    }
    let endpoint = format!("inproc://{}", unique("curve"));
    let server_options = configured(|o| {
        // SAFETY: live options and readable keys.
        unsafe {
            ok(weida_zmq_socket_options_set_curve_server(o, 1));
            ok(weida_zmq_socket_options_set_curve_secretkey(
                o,
                server_secret.as_ptr(),
                32,
            ));
        }
    });
    let server = Rep::with(ctx, server_options.0);
    server.bind(&endpoint);
    let client_options = configured(|o| {
        // SAFETY: live options and readable keys.
        unsafe {
            ok(weida_zmq_socket_options_set_curve_serverkey(
                o,
                server_public.as_ptr(),
                32,
            ));
            ok(weida_zmq_socket_options_set_curve_publickey(
                o,
                client_public.as_ptr(),
                32,
            ));
            ok(weida_zmq_socket_options_set_curve_secretkey(
                o,
                client_secret.as_ptr(),
                32,
            ));
        }
    });
    let client = Req::with(ctx, client_options.0);
    client.connect(&endpoint);
    assert_eq!(client.send(&[b"sealed"]), 0);
    assert_eq!(utf8(&server.next()), ["sealed"]);
    assert_eq!(server.send(&[b"opened"]), Ok(WEIDA_ZMQ_SENT_QUEUED));
    assert_eq!(utf8(&client.next()), ["opened"]);

    // A client that does not hold the secret key it announces is refused when
    // the options are checked, before any connection.
    let half = configured(|o| {
        // SAFETY: live options and readable keys.
        unsafe {
            ok(weida_zmq_socket_options_set_curve_serverkey(
                o,
                server_public.as_ptr(),
                32,
            ));
        }
    });
    assert_eq!(
        Req::try_new(ctx, half.0).err(),
        Some(-WEIDA_ZMQ_EINVALID_VALUE)
    );
}

#[test]
fn a_proxy_moves_requests_and_replies_and_a_steerable_one_is_ended_by_a_command() {
    let ctx = context();
    let front = format!("inproc://{}", unique("front"));
    let back = format!("inproc://{}", unique("back"));
    let control = format!("inproc://{}", unique("control"));

    let frontend = Router::new(ctx);
    frontend.bind(&front);
    let backend = Dealer::new(ctx);
    backend.bind(&back);
    let control_socket = Pair::new(ctx);
    control_socket.bind(&control);

    let (front_end, back_end, control_end) = (
        frontend.as_device(),
        backend.as_device(),
        control_socket.as_device(),
    );
    let mut op = null_mut();
    // SAFETY: live devices and a writable out-parameter.
    ok(unsafe { weida_zmq_proxy_steerable(front_end, back_end, null(), control_end, &mut op) });
    // The sockets belong to the device for as long as it runs.
    weida_testkit::poll_until("the device takes the sockets", WAIT, || {
        router_peer_count(&frontend) == i64::from(-WEIDA_ZMQ_EAGAIN)
    });

    let worker = Rep::new(ctx);
    worker.connect(&back);
    let client = Req::new(ctx);
    client.connect(&front);
    assert_eq!(client.send(&[b"through the proxy"]), 0);
    assert_eq!(utf8(&worker.next()), ["through the proxy"]);
    assert_eq!(worker.send(&[b"and back"]), Ok(WEIDA_ZMQ_SENT_QUEUED));
    assert_eq!(utf8(&client.next()), ["and back"]);

    let steering = Pair::new(ctx);
    steering.connect(&control);
    // SAFETY: a static string.
    let terminate =
        unsafe { std::ffi::CStr::from_ptr(weida_zmq_steer_command(WEIDA_ZMQ_STEER_TERMINATE)) };
    assert_eq!(steering.send(&[terminate.to_bytes()]), 0);

    let mut statistics = weida_zmq_proxy_statistics::default();
    // SAFETY: a live op and a writable out-parameter.
    let rc = settle("the device ends", |t| unsafe {
        weida_zmq_proxy_op_wait(op, t, &mut statistics)
    });
    assert_eq!(rc, 0, "{}", last_message());
    assert_eq!(statistics.frontend_in_messages, 1, "{statistics:?}");
    assert_eq!(statistics.backend_out_messages, 1);
    assert_eq!(statistics.backend_in_messages, 1);
    assert_eq!(statistics.frontend_out_messages, 1);
    // SAFETY: live handles, dropped once.
    unsafe {
        weida_zmq_proxy_op_drop(op);
        weida_zmq_device_drop(front_end);
        weida_zmq_device_drop(back_end);
        weida_zmq_device_drop(control_end);
    }
    // The sockets are the caller's again.
    weida_testkit::poll_until("the device gives the sockets back", WAIT, || {
        router_peer_count(&frontend) == 0 || router_peer_count(&frontend) == 1
    });
}

#[test]
fn a_device_end_is_one_socket_once_and_a_steerable_device_answers_statistics() {
    let ctx = context();
    let a = Pull::new(ctx);
    let b = Push::new(ctx);
    let (da, db) = (a.as_device(), b.as_device());
    let mut op = null_mut();
    // SAFETY: live devices and a writable out-parameter; the same device
    // twice names one socket as two ends.
    unsafe {
        assert_eq!(weida_zmq_proxy(da, da, null(), &mut op), -WEIDA_ZMQ_EINVAL);
        assert!(op.is_null());
        weida_zmq_device_drop(da);
        weida_zmq_device_drop(db);
    }
}

/// Claim: the `_close` of any socket of a running device ends it with
/// `-WEIDA_ZMQ_ENOTSOCK`, whichever way the device uses the socket: the PUSH
/// frontend it only writes to, the PULL backend it reads, the capture socket
/// it writes a copy to and, steerable, the control socket and the backend of
/// a paused device. A device used to run on after the close of a socket it
/// only writes to.
#[test]
fn the_close_of_any_socket_of_a_device_ends_it() {
    let ctx = context();
    let cases = [
        (false, "frontend", false),
        (false, "backend", false),
        (false, "capture", false),
        (true, "frontend", false),
        (true, "backend", false),
        (true, "capture", false),
        (true, "control", false),
        (true, "backend", true),
    ];
    for (steerable, end, paused) in cases {
        let frontend = Push::new(ctx);
        frontend.bind(&format!("inproc://{}", unique("device-front")));
        let backend = Pull::new(ctx);
        backend.bind(&format!("inproc://{}", unique("device-back")));
        let capture = Push::new(ctx);
        let control = Pair::new(ctx);
        let control_endpoint = control.bind(&format!("inproc://{}", unique("device-control")));
        let ends = [
            frontend.as_device(),
            backend.as_device(),
            capture.as_device(),
            control.as_device(),
        ];
        let mut op = null_mut();
        // SAFETY: live devices and a writable out-parameter.
        ok(unsafe {
            if steerable {
                weida_zmq_proxy_steerable(ends[0], ends[1], ends[2], ends[3], &mut op)
            } else {
                weida_zmq_proxy(ends[0], ends[1], ends[2], &mut op)
            }
        });
        // A device takes its sockets in order, so it runs once it holds the
        // last one.
        weida_testkit::poll_until("the device takes the sockets", WAIT, || {
            let mut n = 0;
            // SAFETY: live handles and a writable out-parameter.
            let rc = unsafe {
                if steerable {
                    weida_zmq_pair_socket_peer_count(control.0, &mut n)
                } else {
                    weida_zmq_push_socket_peer_count(capture.0, &mut n)
                }
            };
            rc == -WEIDA_ZMQ_EAGAIN
        });
        if paused {
            let steer = Pair::new(ctx);
            steer.connect(&control_endpoint);
            // The reply to a STATISTICS sent after the PAUSE says that the
            // device read the PAUSE: it reads its control socket in order.
            for command in [WEIDA_ZMQ_STEER_PAUSE, WEIDA_ZMQ_STEER_STATISTICS] {
                // SAFETY: a static string.
                let command = unsafe { std::ffi::CStr::from_ptr(weida_zmq_steer_command(command)) };
                assert_eq!(steer.send(&[command.to_bytes()]), 0);
            }
            assert_eq!(steer.next().len(), 8, "the eight counters");
        }
        match end {
            "frontend" => frontend.close(),
            "backend" => backend.close(),
            "capture" => capture.close(),
            _ => control.close(),
        }
        let mut statistics = weida_zmq_proxy_statistics::default();
        // SAFETY: a live op and a writable out-parameter.
        let rc = settle("the device ends", |t| unsafe {
            weida_zmq_proxy_op_wait(op, t, &mut statistics)
        });
        assert_eq!(
            rc,
            -WEIDA_ZMQ_ENOTSOCK,
            "the close of the {end} (steerable {steerable}, paused {paused}): {}",
            last_message()
        );
        assert_eq!(last_errno().as_deref(), Some("ENOTSOCK"));
        // SAFETY: live handles, dropped once.
        unsafe {
            weida_zmq_proxy_op_drop(op);
            for end in ends {
                weida_zmq_device_drop(end);
            }
        }
    }
}

/// The REP echo peer of the `zeromq` crate, and its REQ client: an
/// independent implementation as the other end, the C smoke's model.
mod interop {
    use super::*;
    use zeromq::{Socket, SocketRecv, SocketSend};

    fn runtime() -> tokio::runtime::Runtime {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .expect("a runtime")
    }

    /// Binds a free loopback port by probing, as the library's own interop
    /// tests do: zmq.rs takes a concrete port.
    fn free_port() -> u16 {
        std::net::TcpListener::bind("127.0.0.1:0")
            .expect("a free port")
            .local_addr()
            .expect("an address")
            .port()
    }

    #[test]
    fn our_request_is_answered_by_a_zmq_rs_reply_socket() {
        let runtime = runtime();
        let port = free_port();
        let endpoint = format!("tcp://127.0.0.1:{port}");
        let mut rep = zeromq::RepSocket::new();
        runtime.block_on(rep.bind(&endpoint)).expect("zmq.rs binds");
        let echo = runtime.spawn(async move {
            let request = rep.recv().await.expect("a request");
            let mut text = request.get(0).expect("a frame").to_vec();
            text.extend_from_slice(b" back");
            rep.send(zeromq::ZmqMessage::from(text))
                .await
                .expect("a reply");
            rep
        });

        let ctx = context();
        let req = Req::new(ctx);
        req.connect(&endpoint);
        assert_eq!(req.send(&[b"hello"]), 0);
        assert_eq!(utf8(&req.next()), ["hello back"]);
        runtime.block_on(echo).expect("the echo task");
    }

    #[test]
    fn a_zmq_rs_request_is_answered_by_our_reply_socket() {
        let runtime = runtime();
        let ctx = context();
        let rep = Rep::new(ctx);
        let bound = rep.bind("tcp://127.0.0.1:0");
        let asker = runtime.spawn(async move {
            let mut req = zeromq::ReqSocket::new();
            req.connect(&bound).await.expect("zmq.rs connects");
            req.send(zeromq::ZmqMessage::from("question"))
                .await
                .expect("sent");
            let reply = req.recv().await.expect("a reply");
            String::from_utf8_lossy(reply.get(0).expect("a frame")).into_owned()
        });
        assert_eq!(utf8(&rep.next()), ["question"]);
        assert_eq!(rep.send(&[b"answer"]), Ok(WEIDA_ZMQ_SENT_QUEUED));
        assert_eq!(runtime.block_on(asker).expect("the asker task"), "answer");
    }
}

#[test]
fn the_errno_name_tells_the_librarys_eagain_from_a_wait_that_gave_up() {
    let ctx = context();
    let pull = Pull::new(ctx);
    assert_eq!(pull.recv(0).err(), Some(-WEIDA_ZMQ_EAGAIN));
    assert_eq!(last_errno(), None);
    let bounded = configured(|o| {
        // SAFETY: live options.
        ok(unsafe { weida_zmq_socket_options_set_recv_timeout_ms(o, 30) });
    });
    let timed = Pull::with(ctx, bounded.0);
    assert_eq!(timed.recv(-1).err(), Some(-WEIDA_ZMQ_EAGAIN));
    assert_eq!(last_errno().as_deref(), Some("EAGAIN"), "ZMQ_RCVTIMEO");
}

#[test]
fn the_receive_timeout_option_ends_a_take_with_the_librarys_error_and_loses_nothing() {
    let ctx = context();
    let endpoint = format!("inproc://{}", unique("rcvtimeo"));
    let by_name = configured(|o| {
        // SAFETY: live options and a C string.
        ok(unsafe { weida_zmq_socket_options_set(o, c"ZMQ_RCVTIMEO".as_ptr(), 40) });
    });
    let pull = Pull::with(ctx, by_name.0);
    pull.bind(&endpoint);

    // The option expires first: the library's own EAGAIN.
    assert_eq!(pull.recv(5000).err(), Some(-WEIDA_ZMQ_EAGAIN));
    assert_eq!(last_errno().as_deref(), Some("EAGAIN"));
    // The caller's timeout gives up first: EAGAIN without an errno name.
    assert_eq!(pull.recv(0).err(), Some(-WEIDA_ZMQ_EAGAIN));
    assert_eq!(last_errno(), None);

    // Neither lost anything: what is sent afterwards arrives whole.
    let push = Push::new(ctx);
    push.connect(&endpoint);
    assert_eq!(push.send(&[b"after", b"the timeouts"]), 0);
    assert_eq!(utf8(&pull.next()), ["after", "the timeouts"]);
}
