package net.doodleshnookie.weida.zmq;

import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static net.doodleshnookie.weida.testing.Waits.UNIT;
import static net.doodleshnookie.weida.testing.Waits.WAIT;
import static net.doodleshnookie.weida.zmq.Messages.assertMessage;
import static net.doodleshnookie.weida.zmq.Messages.bytes;
import static net.doodleshnookie.weida.zmq.Messages.failure;
import static net.doodleshnookie.weida.zmq.Messages.message;
import static net.doodleshnookie.weida.zmq.Messages.parked;
import static net.doodleshnookie.weida.zmq.Messages.publishedOnce;
import static net.doodleshnookie.weida.zmq.Messages.text;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import java.util.Set;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import net.doodleshnookie.weida.testing.Waits;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/**
 * Sending and receiving with all eleven socket types. The Python package's
 * tests/integration/test_messages.py and the JavaScript package's
 * messages.test.js. What is asserted beyond "a message crossed": a
 * {@link Multipart} is sent and received whole; the Nowait calls are
 * {@code ZMQ_DONTWAIT}; a blocking call's timeout is an EAGAIN that says it
 * expired; a cancelled receive leaves the socket usable, proved by the next
 * message on that same socket.
 */
@Tag("io")
class MessagesTest {
    @Test
    void aMessageCrossesACHandleWhole() throws Exception {
        try (Context context = new Context(); PullSocket sink = new PullSocket(context);
                PushSocket source = new PushSocket(context)) {
            source.connect(sink.bind("inproc://whole", WAIT, UNIT), WAIT, UNIT);
            byte[] binary = new byte[2000];
            for (int i = 0; i < binary.length; i++) {
                binary[i] = (byte) (i % 2 == 0 ? 0x00 : 0xff);
            }
            for (Multipart frames : List.of(message("one"), message("one", "", "three"), message(""),
                    new Multipart(binary, bytes("x")))) {
                source.send(frames, WAIT, UNIT);
                assertEquals(frames, sink.recv(WAIT, UNIT));
            }
        }
    }

    @Test
    void aMultipartMessageCrossesWholeOrNotAtAll() throws Exception {
        try (Context context = new Context(); PullSocket sink = new PullSocket(context);
                PushSocket source = new PushSocket(context)) {
            source.connect(sink.bind("inproc://atomic", WAIT, UNIT), WAIT, UNIT);
            source.send(message("header", "", "body"), WAIT, UNIT);
            assertMessage(sink.recv(WAIT, UNIT), "header", "", "body");
            // One receive took the whole message; a second has nothing to take.
            failure("EAGAIN", sink::recvNowait);
        }
    }

    @Test
    void reqRep() throws Exception {
        try (Context context = new Context(); RepSocket server = new RepSocket(context);
                ReqSocket client = new ReqSocket(context)) {
            client.connect(server.bind("inproc://req-rep", WAIT, UNIT), WAIT, UNIT);
            client.send(message("question"), WAIT, UNIT);
            assertMessage(server.recv(WAIT, UNIT), "question");
            Sent report = server.send(message("answer"), WAIT, UNIT);
            assertTrue(report.queued() && !report.dropped());
            assertMessage(client.recv(WAIT, UNIT), "answer");
        }
    }

    @Test
    void dealerRouterCarryTheRoutingId() throws Exception {
        try (Context context = new Context(); RouterSocket router = new RouterSocket(context);
                DealerSocket dealer = new DealerSocket(context)) {
            dealer.connect(router.bind("inproc://dealer-router", WAIT, UNIT), WAIT, UNIT);
            dealer.send(message("work"), WAIT, UNIT);
            Multipart request = router.recv(WAIT, UNIT);
            assertEquals(2, request.size(), "ROUTER prepends the peer's routing id");
            assertArrayEquals(bytes("work"), request.frame(1));
            assertTrue(router.send(new Multipart(request.frame(0), bytes("result")), WAIT, UNIT).queued());
            assertMessage(dealer.recv(WAIT, UNIT), "result");
        }
    }

    @Test
    void pushPull() throws Exception {
        try (Context context = new Context(); PullSocket sink = new PullSocket(context);
                PushSocket source = new PushSocket(context)) {
            source.connect(sink.bind("inproc://pipeline", WAIT, UNIT), WAIT, UNIT);
            source.send(message("task"), WAIT, UNIT);
            assertMessage(sink.recv(WAIT, UNIT), "task");
        }
    }

    @Test
    void pubSubWithPrefixMatching() throws Exception {
        try (Context context = new Context(); PubSocket publisher = new PubSocket(context);
                SubSocket subscriber = new SubSocket(context)) {
            subscriber.connect(publisher.bind("inproc://pub-sub", WAIT, UNIT), WAIT, UNIT);
            subscriber.subscribe(bytes("weather."), WAIT, UNIT);
            Published published = publishedOnce(publisher, message("weather.eu", "rain"));
            assertEquals(0, published.dropped());
            assertMessage(subscriber.recv(WAIT, UNIT), "weather.eu", "rain");
            // A topic nobody subscribed to reaches nobody, rather than being
            // filtered after it crossed.
            assertEquals(0, publisher.send(message("sports.eu", "goal"), WAIT, UNIT).delivered());
        }
    }

    @Test
    void xpubXsubCarryTheSubscriptionItself() throws Exception {
        try (Context context = new Context(); XPubSocket xpub = new XPubSocket(context);
                XSubSocket xsub = new XSubSocket(context)) {
            xsub.connect(xpub.bind("inproc://xpub-xsub", WAIT, UNIT), WAIT, UNIT);
            xsub.subscribe(bytes("topic"), WAIT, UNIT);
            // An XPUB is given its subscribers' subscriptions as messages, in
            // libzmq's 1/0 form: that is what makes a pub/sub proxy possible.
            assertMessage(xpub.recv(WAIT, UNIT), "\u0001topic");
            publishedOnce(xpub, message("topic", "payload"));
            assertMessage(xsub.recv(WAIT, UNIT), "topic", "payload");
        }
    }

    @Test
    void pair() throws Exception {
        try (Context context = new Context(); PairSocket left = new PairSocket(context);
                PairSocket right = new PairSocket(context)) {
            right.connect(left.bind("inproc://pair", WAIT, UNIT), WAIT, UNIT);
            left.send(message("ping"), WAIT, UNIT);
            assertMessage(right.recv(WAIT, UNIT), "ping");
            right.send(message("pong"), WAIT, UNIT);
            assertMessage(left.recv(WAIT, UNIT), "pong");
        }
    }

    @Test
    void theNowaitCallsAreZmqDontwait() throws Exception {
        try (Context context = new Context(); PullSocket sink = new PullSocket(context);
                PushSocket source = new PushSocket(context)) {
            sink.bind("inproc://nowait", WAIT, UNIT);
            ZmqException empty = failure("EAGAIN", sink::recvNowait);
            assertEquals("EAGAIN", empty.zmqErrno());
            // Nowhere to send: no peer yet.
            failure("EAGAIN", () -> source.sendNowait(message("task")));
            source.connect("inproc://nowait", WAIT, UNIT);
            source.send(message("task"), WAIT, UNIT);
            // Nowait takes what is already there, once it is.
            while (true) {
                try {
                    assertMessage(sink.recvNowait(), "task");
                    break;
                } catch (ZmqException e) {
                    assertEquals("EAGAIN", e.kind());
                    Thread.sleep(10);
                }
            }
        }
    }

    @Test
    void aTimeoutExpiresAsEagainAndTheSocketStillWorks() throws Exception {
        try (Context context = new Context(); PullSocket sink = new PullSocket(context);
                PushSocket source = new PushSocket(context)) {
            sink.bind("inproc://timeout", WAIT, UNIT);
            ZmqException e = failure("EAGAIN", () -> sink.recv(50, MILLISECONDS));
            assertTrue(e.expired());
            source.connect("inproc://timeout", WAIT, UNIT);
            source.send(message("late"), WAIT, UNIT);
            assertMessage(sink.recv(WAIT, UNIT), "late");
        }
    }

    @Test
    void aCancelledReceiveLeavesTheSocketUsable() throws Exception {
        // The proof is the next message, not the absence of an error.
        try (Context context = new Context(); RepSocket server = new RepSocket(context);
                ReqSocket client = new ReqSocket(context)) {
            client.connect(server.bind("inproc://cancelled", WAIT, UNIT), WAIT, UNIT);
            CompletableFuture<Multipart> waiting = server.recvAsync();
            parked(waiting);
            assertTrue(waiting.cancel(false));
            assertThrows(CancellationException.class, waiting::join);
            client.send(message("after the cancel"), WAIT, UNIT);
            assertMessage(server.recv(WAIT, UNIT), "after the cancel");
            server.send(message("still working"), WAIT, UNIT);
            assertMessage(client.recv(WAIT, UNIT), "still working");
        }
    }

    @Test
    void aCancelledReceiveDoesNotSwallowTheMessageItDidNotTake() throws Exception {
        try (Context context = new Context(); PullSocket sink = new PullSocket(context);
                PushSocket source = new PushSocket(context)) {
            source.connect(sink.bind("inproc://cancel-queued", WAIT, UNIT), WAIT, UNIT);
            CompletableFuture<Multipart> waiting = sink.recvAsync();
            waiting.cancel(false);
            source.send(message("one"), WAIT, UNIT);
            source.send(message("two"), WAIT, UNIT);
            assertMessage(sink.recv(WAIT, UNIT), "one");
            assertMessage(sink.recv(WAIT, UNIT), "two");
        }
    }

    @Test
    void twoReceivesParkedOnOneSocketShareIt() throws Exception {
        // Queueing on one socket is serialisation, not a deadlock.
        try (Context context = new Context(); PullSocket sink = new PullSocket(context);
                PushSocket source = new PushSocket(context)) {
            source.connect(sink.bind("inproc://two-receivers", WAIT, UNIT), WAIT, UNIT);
            CompletableFuture<Multipart> first = sink.recvAsync();
            CompletableFuture<Multipart> second = sink.recvAsync();
            parked(first);
            source.send(message("one"), WAIT, UNIT);
            source.send(message("two"), WAIT, UNIT);
            Set<String> got = Set.of(text(Waits.within("the first", first).frame(0)),
                    text(Waits.within("the second", second).frame(0)));
            assertEquals(Set.of("one", "two"), got);
            assertFalse(first.isCompletedExceptionally());
        }
    }

    @Test
    void aCancelledReceiveGivesTheMessageBackToAReceiveAlreadyWaiting() throws Exception {
        // weida-mqtt-jvm's aCancelledReceiveGivesTheDeliveryBack: a receive
        // cancelled while the message is on its way loses nothing. A message
        // the waiter took in the instant of the cancel is kept, and a receive
        // already waiting on the socket looks again (the core's give-back),
        // though no descriptor turns readable for what was kept. Many rounds,
        // so that the instant is hit.
        try (Context context = new Context(); PullSocket sink = new PullSocket(context);
                PushSocket source = new PushSocket(context)) {
            source.connect(sink.bind("inproc://given-back", WAIT, UNIT), WAIT, UNIT);
            for (int round = 0; round < 200; round++) {
                CompletableFuture<Multipart> cancelled = sink.recvAsync();
                CompletableFuture<Multipart> waiting = sink.recvAsync();
                source.send(message(String.valueOf(round)), WAIT, UNIT);
                Multipart got;
                if (cancelled.cancel(false)) {
                    got = Waits.within("the receive already waiting", waiting);
                } else {
                    got = cancelled.join();
                    waiting.cancel(false);
                }
                assertMessage(got, String.valueOf(round));
            }
        }
    }
}
