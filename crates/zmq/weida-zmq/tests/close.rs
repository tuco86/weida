//! A closed socket: every send and receive on it is `ENOTSOCK`, and one
//! parked on it when it closes ends with `ENOTSOCK` at the close; so does a
//! device that holds it, whichever way the device uses it.
//!
//! libzmq's answer for a call on a closed socket, and the one that lets a
//! thread parked in a receive be stopped from another: its `close()` ends
//! the receive. The receives and sends below are one per path the socket
//! types take (fair-queued, REQ's reply from one peer, XPUB's events,
//! round-robin, REP's and ROUTER's addressed sends, the publishing fan-out),
//! over `inproc://`, where nothing but the close can end the wait.

use std::pin::pin;
use std::task::Poll;

use futures::poll;
use weida_zmq::{
    CONTROL_PAUSE, CONTROL_STATISTICS, Context, ContextConfig, DealerSocket, MonitorEvent,
    MonitorEvents, Multipart, PairSocket, PubSocket, PullSocket, PushSocket, RepSocket, ReqSocket,
    Result, RouterSocket, SubSocket, XPubSocket, XSubSocket, proxy, proxy_steerable,
};

fn context() -> Context {
    Context::new(ContextConfig::default()).expect("context")
}

#[track_caller]
fn refused<T: std::fmt::Debug>(result: Result<T>) {
    let err = result.expect_err("a call on a closed socket");
    assert_eq!(err.errno(), "ENOTSOCK", "{err}");
}

/// Claim: a receive parked on a socket with nothing to receive ends with
/// `ENOTSOCK` when the socket is closed through its closer, for the
/// fair-queued receive, REQ's wait for its reply and XPUB's wait for an
/// event. It used to wait for a message that a closed socket can never get.
#[tokio::test]
async fn a_parked_receive_ends_when_the_socket_is_closed() {
    let ctx = context();

    let mut pull = PullSocket::new(&ctx).expect("pull");
    pull.bind("inproc://close-parked-pull").await.expect("bind");
    let closer = pull.closer();
    let mut receive = pin!(pull.recv());
    assert!(
        poll!(receive.as_mut()).is_pending(),
        "nothing to receive yet"
    );
    closer.close();
    let Poll::Ready(ended) = poll!(receive.as_mut()) else {
        panic!("the close must end the parked receive");
    };
    refused(ended);

    // REQ waits for the reply of the one peer it asked.
    let mut rep = RepSocket::new(&ctx).expect("rep");
    rep.bind("inproc://close-parked-req").await.expect("bind");
    let mut req = ReqSocket::new(&ctx).expect("req");
    req.connect("inproc://close-parked-req").expect("connect");
    req.send("question").await.expect("request");
    rep.recv().await.expect("the request arrives");
    let closer = req.closer();
    let mut reply = pin!(req.recv());
    assert!(poll!(reply.as_mut()).is_pending(), "no reply yet");
    closer.close();
    let Poll::Ready(ended) = poll!(reply.as_mut()) else {
        panic!("the close must end the parked receive");
    };
    refused(ended);

    // XPUB waits for an event, and a subscriber the close disconnected is not
    // one: its unsubscribe is owed to an application that is still reading.
    let mut xpub = XPubSocket::new(&ctx).expect("xpub");
    xpub.bind("inproc://close-parked-xpub").await.expect("bind");
    let mut sub = SubSocket::new(&ctx).expect("sub");
    sub.connect("inproc://close-parked-xpub").expect("connect");
    sub.subscribe("topic").expect("subscribe");
    let event = xpub.recv().await.expect("the subscription");
    assert_eq!(event.frames()[0].as_slice(), b"\x01topic");
    let closer = xpub.closer();
    let mut next = pin!(xpub.recv());
    assert!(poll!(next.as_mut()).is_pending(), "no event yet");
    closer.close();
    let Poll::Ready(ended) = poll!(next.as_mut()) else {
        panic!("the close must end the parked receive");
    };
    refused(ended);
}

/// Claim: a send parked on a socket with no peer to take it ends with
/// `ENOTSOCK` when the socket is closed.
#[tokio::test]
async fn a_parked_send_ends_when_the_socket_is_closed() {
    let ctx = context();
    let mut push = PushSocket::new(&ctx).expect("push");
    push.bind("inproc://close-parked-push").await.expect("bind");
    let closer = push.closer();
    let mut send = pin!(push.send("nobody takes this"));
    assert!(poll!(send.as_mut()).is_pending(), "no peer to take it");
    closer.close();
    let Poll::Ready(ended) = poll!(send.as_mut()) else {
        panic!("the close must end the parked send");
    };
    refused(ended);
}

/// Claim: after `close` every send and receive of every socket type is
/// `ENOTSOCK`, the `ZMQ_DONTWAIT` forms too, and so is a call that would be
/// `EFSM` on an open REQ or REP: the closed socket answers first, as libzmq's
/// does. A publisher that used to report a fan-out to nobody, a ROUTER that
/// used to drop and a REP that used to discard all say so.
#[tokio::test]
async fn every_send_and_receive_on_a_closed_socket_is_enotsock() {
    let ctx = context();

    let mut pull = PullSocket::new(&ctx).expect("pull");
    pull.close();
    refused(pull.recv().await);
    refused(pull.try_recv());

    let mut push = PushSocket::new(&ctx).expect("push");
    push.close();
    refused(push.send("x").await);
    refused(push.try_send("x"));

    let mut req = ReqSocket::new(&ctx).expect("req");
    req.close();
    refused(req.recv().await);
    refused(req.try_recv());
    refused(req.send("x").await);
    refused(req.try_send("x"));

    // A REP that holds a request owes the reply, and the close voids it.
    let mut rep = RepSocket::new(&ctx).expect("rep");
    rep.bind("inproc://close-every-rep").await.expect("bind");
    let mut asker = ReqSocket::new(&ctx).expect("req");
    asker.connect("inproc://close-every-rep").expect("connect");
    asker.send("question").await.expect("request");
    rep.recv().await.expect("the request arrives");
    rep.close();
    refused(rep.recv().await);
    refused(rep.try_recv());
    refused(rep.send("answer").await);
    refused(rep.send("answer").await);

    let mut dealer = DealerSocket::new(&ctx).expect("dealer");
    dealer.close();
    refused(dealer.send("x").await);
    refused(dealer.try_send("x"));
    refused(dealer.recv().await);
    refused(dealer.try_recv());

    let mut router = RouterSocket::new(&ctx).expect("router");
    router.close();
    let addressed = || {
        let mut message = Multipart::single("someone");
        message.push("x");
        message
    };
    refused(router.send(addressed()).await);
    refused(router.try_send(addressed()));
    refused(router.recv().await);
    refused(router.try_recv());

    let mut publisher = PubSocket::new(&ctx).expect("pub");
    publisher.close();
    refused(publisher.publish("x"));

    let mut sub = SubSocket::new(&ctx).expect("sub");
    sub.close();
    refused(sub.recv().await);
    refused(sub.try_recv());

    let mut xpub = XPubSocket::new(&ctx).expect("xpub");
    xpub.close();
    refused(xpub.publish("x"));
    refused(xpub.recv().await);
    refused(xpub.try_recv());

    let mut xsub = XSubSocket::new(&ctx).expect("xsub");
    xsub.close();
    refused(xsub.send("x"));
    refused(xsub.recv().await);
    refused(xsub.try_recv());

    let mut pair = PairSocket::new(&ctx).expect("pair");
    pair.close();
    refused(pair.send("x").await);
    refused(pair.try_send("x"));
    refused(pair.recv().await);
    refused(pair.try_recv());
}

/// Claim: the halves of a split socket share its close: a closer taken
/// before the split closes both, and each half then answers `ENOTSOCK`.
#[tokio::test]
async fn the_halves_of_a_closed_socket_are_closed() {
    let ctx = context();
    let dealer = DealerSocket::new(&ctx).expect("dealer");
    let closer = dealer.closer();
    let (mut send, mut recv) = dealer.split();
    closer.close();
    refused(send.send("x").await);
    refused(send.try_send("x"));
    refused(recv.recv().await);
    refused(recv.try_recv());

    let xpub = XPubSocket::new(&ctx).expect("xpub");
    let closer = xpub.closer();
    let (mut publish, mut events) = xpub.split();
    closer.close();
    refused(publish.publish("x"));
    refused(events.try_recv());
}

/// Claim: a monitor of a closed socket ends, whether it was installed before
/// the close or after it: `ZMQ_EVENT_MONITOR_STOPPED`, then `ENOTSOCK`, and
/// never a wait for an event a closed socket cannot have.
#[tokio::test]
async fn a_monitor_of_a_closed_socket_ends() {
    let ctx = context();
    let pull = PullSocket::new(&ctx).expect("pull");
    let mut before = pull.monitor(MonitorEvents::ALL);
    pull.close();
    let mut after = pull.monitor(MonitorEvents::ALL);
    for monitor in [&mut before, &mut after] {
        assert!(matches!(
            monitor.recv().await,
            Ok(MonitorEvent::MonitorStopped { .. })
        ));
        refused(monitor.recv().await);
    }
}

/// Claim: a closer does not keep its socket alive: the socket's slot under
/// `ZMQ_MAX_SOCKETS` comes back when the socket is dropped, and closing
/// through the closer afterwards does nothing.
#[tokio::test]
async fn a_closer_does_not_keep_its_socket_alive() {
    let ctx = context();
    let pull = PullSocket::new(&ctx).expect("pull");
    let closer = pull.closer();
    assert_eq!(ctx.socket_count(), 1);
    drop(pull);
    assert_eq!(ctx.socket_count(), 0);
    closer.close();
}

/// Claim: a wait for the close ends at the close, at once on a socket that
/// is closed already, and at the drop of a socket that is let go instead of
/// closed, without keeping it alive.
#[tokio::test]
async fn a_wait_for_the_close_ends_at_the_close_or_the_drop() {
    let ctx = context();
    let pull = PullSocket::new(&ctx).expect("pull");
    let closer = pull.closer();
    let mut closed = pin!(closer.closed());
    assert!(poll!(closed.as_mut()).is_pending(), "the socket is open");
    pull.close();
    assert!(poll!(closed.as_mut()).is_ready(), "the close ends the wait");
    assert!(
        poll!(pin!(closer.closed())).is_ready(),
        "a wait after the close ends at once"
    );
    drop(pull);

    let push = PushSocket::new(&ctx).expect("push");
    let closer = push.closer();
    let mut closed = pin!(closer.closed());
    assert!(poll!(closed.as_mut()).is_pending(), "the socket is open");
    drop(push);
    assert_eq!(ctx.socket_count(), 0, "the wait keeps nothing alive");
    assert!(poll!(closed.as_mut()).is_ready(), "the drop ends the wait");
}

/// Claim: a running proxy ends with `ENOTSOCK` at the close of any of its
/// sockets, whichever way it uses the socket: the frontend it only writes to
/// (a PUSH), the backend it reads (a PULL) and the capture socket it writes
/// a copy to only when a message passes. The proxy used to wait on the
/// sockets it reads alone, so the close of one it only writes to went
/// unseen and the proxy ran on.
#[tokio::test]
async fn a_proxy_ends_when_any_of_its_sockets_is_closed() {
    let ctx = context();
    for end in ["frontend", "backend", "capture"] {
        let mut frontend = PushSocket::new(&ctx).expect("push");
        frontend
            .bind(&format!("inproc://close-proxy-{end}-front"))
            .await
            .expect("bind");
        let mut backend = PullSocket::new(&ctx).expect("pull");
        backend
            .bind(&format!("inproc://close-proxy-{end}-back"))
            .await
            .expect("bind");
        let mut capture = PushSocket::new(&ctx).expect("push");
        let closer = match end {
            "frontend" => frontend.closer(),
            "backend" => backend.closer(),
            _ => capture.closer(),
        };
        let mut device = pin!(proxy(&mut frontend, &mut backend, Some(&mut capture)));
        assert!(poll!(device.as_mut()).is_pending(), "the device runs");
        closer.close();
        let Poll::Ready(ended) = poll!(device.as_mut()) else {
            panic!("the close of the {end} must end the device");
        };
        refused(ended);
    }
}

/// Claim: a steerable proxy ends with `ENOTSOCK` at the close of any of its
/// four sockets, and a paused one at the close of the backend it reads
/// while running and does not read while paused.
#[tokio::test(start_paused = true)]
async fn a_steerable_proxy_ends_when_any_of_its_sockets_is_closed() {
    let ctx = context();
    let cases = [
        ("frontend", false),
        ("backend", false),
        ("capture", false),
        ("control", false),
        ("backend", true),
    ];
    for (n, (end, paused)) in cases.into_iter().enumerate() {
        let mut frontend = PushSocket::new(&ctx).expect("push");
        let mut backend = PullSocket::new(&ctx).expect("pull");
        let mut capture = PushSocket::new(&ctx).expect("push");
        let mut control = PairSocket::new(&ctx).expect("pair");
        let endpoint = format!("inproc://close-steered-{n}");
        control.bind(&endpoint).await.expect("bind");
        let mut steer = PairSocket::new(&ctx).expect("pair");
        steer.connect(&endpoint).expect("connect");
        let closer = match end {
            "frontend" => frontend.closer(),
            "backend" => backend.closer(),
            "capture" => capture.closer(),
            _ => control.closer(),
        };
        let mut device = pin!(proxy_steerable(
            &mut frontend,
            &mut backend,
            Some(&mut capture),
            &mut control
        ));
        assert!(poll!(device.as_mut()).is_pending(), "the device runs");
        if paused {
            // The reply to a STATISTICS sent after the PAUSE says that the
            // device read the PAUSE: it reads its control socket in order.
            for command in [CONTROL_PAUSE, CONTROL_STATISTICS] {
                steer
                    .send(Multipart::single(command.to_vec()))
                    .await
                    .expect("steer");
            }
            weida_testkit::within(
                "the paused device answers",
                weida_testkit::EXPECTED,
                async {
                    tokio::select! {
                        ended = device.as_mut() => panic!("the device ended: {ended:?}"),
                        reply = steer.recv() => reply.expect("the statistics"),
                    }
                },
            )
            .await;
        }
        closer.close();
        let Poll::Ready(ended) = poll!(device.as_mut()) else {
            panic!("the close of the {end} must end the device (paused: {paused})");
        };
        refused(ended);
    }
}
