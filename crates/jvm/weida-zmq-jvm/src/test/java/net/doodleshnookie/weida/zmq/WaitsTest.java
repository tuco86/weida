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
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicReference;
import net.doodleshnookie.weida.testing.Waits;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/**
 * What a wait on the C ABI promises a caller of this package: what one call
 * does while another waits on the same socket, what a send that is given up
 * on leaves behind, the timeouts, and close. The Python package's
 * tests/integration/test_waits.py, test_sync.py and test_proactor.py, and
 * the JavaScript package's waits.test.js.
 */
@Tag("io")
class WaitsTest {
    @Test
    void aParkedReceiveDoesNotStopConnectOrSubscribeOnTheSameSocket() throws Exception {
        // The C layer cancels a receive that waits for any other plain call on
        // the socket and the next try resumes it.
        try (Context context = new Context(); PubSocket publisher = new PubSocket(context);
                SubSocket subscriber = new SubSocket(context)) {
            String endpoint = publisher.bind("inproc://parked-then-connected", WAIT, UNIT);
            CompletableFuture<Multipart> waiting = subscriber.recvAsync();
            parked(waiting);
            subscriber.subscribe(bytes("weather."), WAIT, UNIT);
            subscriber.connect(endpoint, WAIT, UNIT);
            publishedOnce(publisher, message("weather.eu", "rain"));
            assertMessage(Waits.within("the parked receive", waiting), "weather.eu", "rain");
        }
    }

    @Test
    void aSendIsNotHeldUpByAReceiveParkedOnTheSameSocket() throws Exception {
        // A receive is a try and holds nothing, so the DEALER that waits for
        // its answer can still send the request (docs/c/zmq.md, "Sockets and
        // threads"); five rounds of a receive parked before the send its
        // answer needs.
        for (int round = 0; round < 5; round++) {
            try (Context context = new Context(); RouterSocket router = new RouterSocket(context);
                    DealerSocket dealer = new DealerSocket(context)) {
                dealer.connect(router.bind("inproc://not-held-up-" + round, WAIT, UNIT), WAIT, UNIT);
                CompletableFuture<Multipart> waiting = dealer.recvAsync();
                parked(waiting);
                dealer.send(message("ask"), WAIT, UNIT);
                Multipart request = router.recv(WAIT, UNIT);
                assertEquals("ask", text(request.frame(1)));
                router.send(new Multipart(request.frame(0), bytes("answer")), WAIT, UNIT);
                assertMessage(Waits.within("the parked receive", waiting), "answer");
            }
        }
    }

    @Test
    void aSendFromAnotherThreadGoesThroughABlockingReceive() throws Exception {
        // The Python package's sync surface: one thread blocked in recv, the
        // other sending on the same socket.
        try (Context context = Context.builder().workerThreads(2).build(); RouterSocket router = new RouterSocket(context);
                DealerSocket dealer = new DealerSocket(context)) {
            dealer.connect(router.bind("tcp://127.0.0.1:0", WAIT, UNIT), WAIT, UNIT);
            AtomicReference<Object> got = new AtomicReference<>();
            Thread receiver = new Thread(() -> {
                try {
                    got.set(dealer.recv(WAIT, UNIT));
                } catch (Throwable e) {
                    got.set(e);
                }
            });
            receiver.start();
            Thread.sleep(50);
            dealer.send(message("ask"), WAIT, UNIT);
            Multipart request = router.recv(WAIT, UNIT);
            router.send(new Multipart(request.frame(0), bytes("answer")), WAIT, UNIT);
            Waits.join("the receiving thread", receiver);
            assertMessage((Multipart) got.get(), "answer");
        }
    }

    @Test
    void aPlainCallWaitsForTheSendThatHoldsTheSocket() throws Exception {
        // A send that waits for room holds the socket; a plain call meanwhile
        // (a peer count) is queued behind it and made once the send is over.
        try (Context context = new Context(); PushSocket source = new PushSocket(context);
                PullSocket sink = new PullSocket(context)) {
            String endpoint = sink.bind("inproc://held-by-a-send", WAIT, UNIT);
            CompletableFuture<Void> sending = source.sendAsync(message("first"));
            parked(sending);
            CompletableFuture<Long> counted = source.peerCountAsync();
            parked(counted);
            // Cancelling the send releases the socket, and the queued call runs.
            assertTrue(sending.cancel(false));
            assertEquals(0L, Waits.within("the queued peer count", counted));
            source.connect(endpoint, WAIT, UNIT);
            source.send(message("second"), WAIT, UNIT);
            assertMessage(sink.recv(WAIT, UNIT), "second");
            failure("EAGAIN", () -> sink.recv(100, MILLISECONDS));
        }
    }

    @Test
    void aTimeoutOnASendThatHasNoRoomIsEagainAndTheMessageIsStillTheCallers() throws Exception {
        try (Context context = new Context(); PushSocket source = new PushSocket(context)) {
            source.bind("inproc://no-room", WAIT, UNIT);
            Multipart mine = message("mine");
            ZmqException e = failure("EAGAIN", () -> source.send(mine, 50, MILLISECONDS));
            assertTrue(e.expired());
            assertMessage(mine, "mine");
        }
    }

    @Test
    void aSendThatWaitedSndtimeoIsTheLibrarysEagain() throws Exception {
        try (Context context = new Context(); SocketOptions options = new SocketOptions()) {
            options.set("ZMQ_SNDTIMEO", 50, MILLISECONDS);
            try (PushSocket source = new PushSocket(context, options)) {
                source.bind("inproc://sndtimeo", WAIT, UNIT);
                ZmqException e = failure("EAGAIN", () -> source.send(message("nowhere"), WAIT, UNIT));
                assertFalse(e.expired());
                assertEquals("EAGAIN", e.zmqErrno());
            }
        }
    }

    @Test
    void aReceivesOwnTimeoutIsAnEagainThatSaysItExpired() throws Exception {
        try (Context context = new Context(); PullSocket sink = new PullSocket(context);
                SocketOptions options = new SocketOptions()) {
            sink.bind("inproc://both-eagain", WAIT, UNIT);
            ZmqException waited = failure("EAGAIN", () -> sink.recv(50, MILLISECONDS));
            assertTrue(waited.expired());
            assertNull(waited.zmqErrno());
            // A timeout of 0 tries once and gives up at once.
            assertTrue(failure("EAGAIN", () -> sink.recv(0, MILLISECONDS)).expired());
            // And ZMQ_RCVTIMEO is the library's, through the same receive.
            options.set("ZMQ_RCVTIMEO", 100, MILLISECONDS);
            try (PullSocket bounded = new PullSocket(context, options)) {
                bounded.bind("inproc://rcvtimeo", WAIT, UNIT);
                assertFalse(failure("EAGAIN", () -> bounded.recv(WAIT, UNIT)).expired());
            }
        }
    }

    @Test
    void aReceiveLoopAndASendLoopRunAtOnce() throws Exception {
        try (Context context = Context.builder().workerThreads(2).build(); PullSocket sink = new PullSocket(context);
                PushSocket source = new PushSocket(context)) {
            source.connect(sink.bind("tcp://127.0.0.1:0", WAIT, UNIT), WAIT, UNIT);
            List<String> received = new ArrayList<>();
            Thread consumer = new Thread(() -> {
                try {
                    for (int n = 0; n < 100; n++) {
                        received.add(text(sink.recv(WAIT, UNIT).frame(0)));
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            });
            consumer.start();
            for (int n = 0; n < 100; n++) {
                source.send(message(String.valueOf(n)), WAIT, UNIT);
            }
            Waits.join("the consumer", consumer);
            List<String> expected = new ArrayList<>();
            for (int n = 0; n < 100; n++) {
                expected.add(String.valueOf(n));
            }
            assertEquals(expected, received);
        }
    }

    @Test
    void anInterruptedReceiveLosesNothing() throws Exception {
        // The Python package's Ctrl-C case: the interrupt ends the wait, and
        // the message that had not come stays where it was.
        try (Context context = new Context(); PullSocket sink = new PullSocket(context);
                PushSocket source = new PushSocket(context)) {
            source.connect(sink.bind("inproc://interrupted", WAIT, UNIT), WAIT, UNIT);
            AtomicReference<Throwable> ended = new AtomicReference<>();
            Thread receiver = new Thread(() -> {
                try {
                    sink.recv(WAIT, UNIT);
                } catch (Throwable e) {
                    ended.set(e);
                }
            });
            receiver.start();
            Thread.sleep(50);
            receiver.interrupt();
            Waits.join("the interrupted receiver", receiver);
            assertInstanceOf(InterruptedException.class, ended.get());
            source.send(message("after the interrupt"), WAIT, UNIT);
            assertMessage(sink.recv(WAIT, UNIT), "after the interrupt");
        }
    }

    @Test
    void aCancelledSendIsNotSent() throws Exception {
        // Cancelling a send that waits for room drops its op, which withdraws it.
        try (Context context = new Context(); PushSocket source = new PushSocket(context);
                PullSocket sink = new PullSocket(context)) {
            source.bind("inproc://cancelled-send", WAIT, UNIT); // no worker yet: nowhere to send
            CompletableFuture<Void> sending = source.sendAsync(message("never sent"));
            parked(sending);
            assertTrue(sending.cancel(false));
            assertThrows(CancellationException.class, sending::join);
            sink.connect("inproc://cancelled-send", WAIT, UNIT);
            source.send(message("sent"), WAIT, UNIT);
            assertMessage(sink.recv(WAIT, UNIT), "sent");
            assertTrue(failure("EAGAIN", () -> sink.recv(200, MILLISECONDS)).expired());
        }
    }

    @Test
    void aReceiveThatTimesOutLosesNothing() throws Exception {
        try (Context context = new Context(); PullSocket sink = new PullSocket(context);
                PushSocket source = new PushSocket(context)) {
            source.connect(sink.bind("inproc://timeouts-lose-nothing", WAIT, UNIT), WAIT, UNIT);
            for (int n = 0; n < 3; n++) {
                failure("EAGAIN", () -> sink.recv(50, MILLISECONDS));
            }
            source.send(message("after the timeouts"), WAIT, UNIT);
            assertMessage(sink.recv(WAIT, UNIT), "after the timeouts");
        }
    }

    /**
     * The zguide's Lazy Pirate client: send, wait with a timeout, and on
     * expiry throw the socket away and open a new one. Each attempt carries
     * its own number, so a reply to an earlier attempt is recognisable as
     * stale. The attempt that got a reply and the reply, or nulls.
     */
    static Object[] lazyPirate(Context context, String endpoint, String request, int retries, long timeoutMs)
            throws InterruptedException {
        ReqSocket client = new ReqSocket(context);
        client.connect(endpoint, WAIT, UNIT);
        try {
            for (int attempt = 1; attempt <= retries; attempt++) {
                String sent = request + "-attempt-" + attempt;
                client.send(message(sent), WAIT, UNIT);
                try {
                    return new Object[] {sent, client.recv(timeoutMs, MILLISECONDS)};
                } catch (ZmqException e) {
                    assertEquals("EAGAIN", e.kind());
                    // A REQ socket that timed out is out of step; the recipe
                    // discards it rather than trying to use it again.
                    client.close();
                    client = new ReqSocket(context);
                    client.connect(endpoint, WAIT, UNIT);
                }
            }
            return new Object[] {null, null};
        } finally {
            client.close();
        }
    }

    @Test
    void lazyPirateGetsTheReplyToItsOwnRequest() throws Exception {
        try (Context context = Context.builder().workerThreads(2).build(); RepSocket server = new RepSocket(context)) {
            String endpoint = server.bind("tcp://127.0.0.1:0", WAIT, UNIT);
            long timeoutMs = 500;
            // The zguide's unreliable server, as one that answers too late: the
            // first reply goes to a socket the client has already thrown away.
            Thread serving = new Thread(() -> {
                try {
                    for (int answer = 0; answer < 2; answer++) {
                        Multipart request = server.recv(WAIT, UNIT);
                        if (answer == 0) {
                            Thread.sleep(timeoutMs * 3 / 2);
                        }
                        server.send(message("reply-to-" + text(request.frame(0))), WAIT, UNIT);
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            });
            serving.start();
            Object[] outcome = lazyPirate(context, endpoint, "request", 3, timeoutMs);
            Waits.join("the server", serving);
            assertNotNull(outcome[1], "three retries against one late answer must succeed");
            // The reply answers the attempt this client last sent.
            assertMessage((Multipart) outcome[1], "reply-to-" + outcome[0]);
            assertEquals("request-attempt-2", outcome[0]);
        }
    }

    @Test
    void lazyPirateAbandonsRatherThanHanging() throws Exception {
        try (Context context = new Context(); RepSocket server = new RepSocket(context)) {
            String endpoint = server.bind("tcp://127.0.0.1:0", WAIT, UNIT); // bound, never answering
            Object[] outcome = lazyPirate(context, endpoint, "into the void", 2, 200);
            assertNull(outcome[1], "a server that never answers is abandoned");
            assertNull(outcome[0]);
        }
    }

    @Test
    void closeEndsAReceiveParkedOnTheSocketWithEnotsock() throws Exception {
        // The reader shutdown pattern: a receive parked on a quiet socket, and
        // close() to stop it, which libzmq answers with ENOTSOCK there.
        try (Context context = new Context()) {
            PullSocket sink = new PullSocket(context);
            sink.bind("inproc://close-parked-recv", WAIT, UNIT);
            CompletableFuture<Multipart> waiting = sink.recvAsync();
            parked(waiting);
            sink.close();
            failure("ENOTSOCK", () -> Waits.within("the parked receive to end", waiting));
            // And the socket stays what it is: closed.
            failure("ENOTSOCK", () -> sink.recv(500, MILLISECONDS));
            failure("ENOTSOCK", sink::recvNowait);
            Waits.until("the socket's slot to come back", () -> context.socketCount() == 0);
        }
    }

    @Test
    void closeEndsASendThatHasNoRoomWithEnotsock() throws Exception {
        try (Context context = new Context()) {
            PushSocket source = new PushSocket(context);
            source.bind("inproc://close-parked-send", WAIT, UNIT); // no worker, so nowhere to send
            CompletableFuture<Void> sending = source.sendAsync(message("nobody takes this"));
            parked(sending);
            source.close();
            failure("ENOTSOCK", () -> Waits.within("the parked send to end", sending));
            failure("ENOTSOCK", () -> source.send(message("after the close"), WAIT, UNIT));
            Waits.until("the socket's slot to come back", () -> context.socketCount() == 0);
        }
    }

    @Test
    void closeFromAnotherThreadEndsABlockingReceive() throws Exception {
        try (Context context = new Context()) {
            PullSocket sink = new PullSocket(context);
            sink.bind("inproc://close-blocking-recv", WAIT, UNIT);
            AtomicReference<Throwable> ended = new AtomicReference<>();
            Thread receiver = new Thread(() -> {
                try {
                    sink.recv(WAIT, UNIT);
                } catch (Throwable e) {
                    ended.set(e);
                }
            });
            receiver.start();
            Thread.sleep(50);
            sink.close();
            Waits.join("the blocked receiver", receiver);
            ZmqException e = assertInstanceOf(ZmqException.class, ended.get());
            assertEquals("ENOTSOCK", e.kind());
        }
    }
}
