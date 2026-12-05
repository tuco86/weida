package net.doodleshnookie.weida.nng;

import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static net.doodleshnookie.weida.nng.Io.UNIT;
import static net.doodleshnookie.weida.nng.Io.WAIT;
import static net.doodleshnookie.weida.nng.Io.bytes;
import static net.doodleshnookie.weida.nng.Io.text;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicReference;
import net.doodleshnookie.weida.testing.Waits;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * The eleven protocols over real connections. The first test is a REQ/REP
 * round trip between two sockets of this package over each of the three
 * transports; the rest assert the sentence each protocol's manual page
 * claims (PUSH never discards, PUB is best effort and says how many copies
 * it lost, SUB filters at the receiver, a surveyor's deadline starts at the
 * send, BUS travels one hop) rather than merely that bytes moved; then the
 * waits: a cancelled receive and one whose caller's own deadline passed
 * lose nothing. The Python package's tests/integration/test_sockets.py and
 * the blocking cases of test_sync.py.
 */
@Tag("io")
class SocketsTest {
    static String endpoint(String transport) throws Exception {
        switch (transport) {
            case "tcp":
                return "tcp://127.0.0.1:0";
            case "ipc":
                return "ipc://" + Files.createTempDirectory("weida-nng-").resolve("round-trip.sock");
            default:
                return "inproc://round-trip-" + UUID.randomUUID();
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"tcp", "ipc", "inproc"})
    void aRequestReachesAReplierAndTheReplyComesBack(String transport) throws Exception {
        try (Context ctx = new Context(); RepSocket server = new RepSocket(ctx); ReqSocket client = new ReqSocket(ctx)) {
            String url = Io.await("the listen", server.listenAsync(endpoint(transport)));
            Io.await("the dial", client.dialAsync(url));

            Io.await("the request", client.sendAsync(bytes("ping")));
            assertEquals("ping", text(Io.await("the request to arrive", server.recvAsync())));
            Io.await("the reply", server.sendAsync(bytes("pong")));
            assertEquals("pong", text(Io.await("the reply to arrive", client.recvAsync())));
        }
    }

    @Test
    void theRoundTripRunsUnchangedInBlockingForm() throws Exception {
        // test_sync.py's first case: the same exchange, every call blocking.
        Context ctx = new Context();
        RepSocket server = new RepSocket(ctx);
        ReqSocket client = new ReqSocket(ctx);
        String url = server.listen("tcp://127.0.0.1:0", WAIT, UNIT);
        client.dial(url, WAIT, UNIT);
        client.send(bytes("Hello"), WAIT, UNIT);
        assertEquals("Hello", text(server.recv(WAIT, UNIT)));
        server.send(bytes("World"), WAIT, UNIT);
        assertEquals("World", text(client.recv(WAIT, UNIT)));
        server.close();
        client.close();
        assertEquals(0, ctx.shutdown(WAIT, UNIT), "both sockets were closed");
    }

    @Test
    void aReplyNobodyAskedForIsRefusedByName() throws Exception {
        try (Context ctx = new Context(); RepSocket server = new RepSocket(ctx)) {
            server.listen("tcp://127.0.0.1:0", WAIT, UNIT);
            Io.failsWith("ESTATE", server.sendAsync(bytes("unasked")));
            Io.fails("ESTATE", () -> server.send(bytes("unasked"), WAIT, UNIT));
        }
    }

    @Test
    void workReachesAPullerAndAPushWithoutOneTimesOut() throws Exception {
        try (Context ctx = new Context(); PullSocket puller = new PullSocket(ctx); PushSocket pusher = new PushSocket(ctx)) {
            String url = puller.listen("tcp://127.0.0.1:0", WAIT, UNIT);
            pusher.dial(url, WAIT, UNIT);
            pusher.send(bytes("task"), WAIT, UNIT);
            assertEquals("task", text(puller.recv(WAIT, UNIT)));

            // A PUSH never discards: with no eligible peer it waits and then says so.
            try (PushSocket alone = new PushSocket(ctx,
                    SocketOptions.builder().sendTimeout(200, MILLISECONDS).build())) {
                Io.failsWith("ETIMEDOUT", alone.sendAsync(bytes("nowhere")));
                Io.fails("ETIMEDOUT", () -> alone.sendNowait(bytes("nowhere")));
            }
        }
    }

    @Test
    void aStalledReceiveBecomesAnErrorRatherThanAHang() throws Exception {
        try (Context ctx = new Context(); PullSocket puller = new PullSocket(ctx,
                SocketOptions.builder().recvTimeout(200, MILLISECONDS).build())) {
            puller.listen("tcp://127.0.0.1:0", WAIT, UNIT);
            NngException failed = Io.fails("ETIMEDOUT", () -> puller.recv(WAIT, UNIT));
            assertEquals(NngException.Code.TIMEDOUT, failed.code(), "the library's bound, not the caller's");
        }
    }

    @Test
    void aStalledSendBecomesAnErrorRatherThanAHang() throws Exception {
        try (Context ctx = new Context(); PushSocket pusher = new PushSocket(ctx,
                SocketOptions.builder().sendTimeout(200, MILLISECONDS).build())) {
            Io.fails("ETIMEDOUT", () -> pusher.send(bytes("nowhere"), WAIT, UNIT));
        }
    }

    @Test
    void aSubscriberIsSentOnlyWhatItAskedFor() throws Exception {
        try (Context ctx = new Context(); PubSocket publisher = new PubSocket(ctx);
                SubSocket subscriber = new SubSocket(ctx,
                        SocketOptions.builder().subscribe(bytes("weather.")).build())) {
            String url = publisher.listen("tcp://127.0.0.1:0", WAIT, UNIT);
            subscriber.dial(url, WAIT, UNIT);
            Io.until("the publisher's pipe", () -> publisher.pipeCount() > 0);

            assertEquals(1, subscriber.subscriptions().size());
            assertArrayEquals(bytes("weather."), subscriber.subscriptions().get(0));

            Broadcast published = publisher.send(bytes("sports.result"));
            assertEquals(1, published.queued(), "the filter is the subscriber's, not the publisher's");
            publisher.send(bytes("weather.rain"));

            assertEquals("weather.rain", text(subscriber.recv(WAIT, UNIT)));
            assertEquals(1, subscriber.discarded(), "the unsubscribed publication was dropped here");

            subscriber.unsubscribe(bytes("weather."));
            assertTrue(subscriber.subscriptions().isEmpty());
            Io.fails("ENOENT", () -> subscriber.unsubscribe(bytes("weather.")));
        }
    }

    @Test
    void aPublicationWithNoSubscriberReachesNobodyAndSucceeds() throws Exception {
        try (Context ctx = new Context(); PubSocket publisher = new PubSocket(ctx)) {
            publisher.listen("tcp://127.0.0.1:0", WAIT, UNIT);
            assertEquals(new Broadcast(0, 0), publisher.send(bytes("nobody is listening")));
            assertEquals(new Broadcast(0, 0), publisher.sendNowait(bytes("still nobody")));
        }
    }

    @Test
    void aPairTalksBothWays() throws Exception {
        try (Context ctx = new Context(); Pair1Socket first = new Pair1Socket(ctx); Pair1Socket second = new Pair1Socket(ctx)) {
            String url = first.listen("tcp://127.0.0.1:0", WAIT, UNIT);
            second.dial(url, WAIT, UNIT);
            second.send(bytes("hello"), WAIT, UNIT);
            assertEquals("hello", text(first.recv(WAIT, UNIT)));
            first.send(bytes("hello back"), WAIT, UNIT);
            assertEquals("hello back", text(second.recv(WAIT, UNIT)));
        }
    }

    @Test
    void aSurveyReachesEveryRespondentAndTheDeadlineEndsIt() throws Exception {
        // The answers must come inside the survey; the window is generous so
        // a slow machine still makes it, and the last collect waits it out.
        try (Context ctx = new Context(); SurveyorSocket surveyor = new SurveyorSocket(ctx,
                SocketOptions.builder().surveyTime(2, SECONDS).build());
                RespondentSocket one = new RespondentSocket(ctx); RespondentSocket two = new RespondentSocket(ctx)) {
            String url = surveyor.listen("tcp://127.0.0.1:0", WAIT, UNIT);
            one.dial(url, WAIT, UNIT);
            two.dial(url, WAIT, UNIT);
            Io.until("both respondents' pipes", () -> surveyor.pipeCount() >= 2);

            surveyor.send(bytes("who is there"), WAIT, UNIT);
            for (RespondentSocket respondent : Arrays.asList(one, two)) {
                assertEquals("who is there", text(respondent.recv(WAIT, UNIT)));
                respondent.send(bytes("here"), WAIT, UNIT);
            }
            assertEquals("here", text(surveyor.recv(WAIT, UNIT)));
            assertEquals("here", text(surveyor.recv(WAIT, UNIT)));
            // The deadline started at the send, so the third collect ends it.
            NngException ended = Io.fails("ETIMEDOUT", () -> surveyor.recv(WAIT, UNIT));
            assertEquals(NngException.Code.TIMEDOUT, ended.code());
        }
    }

    @Test
    void aBusMessageReachesEveryDirectlyConnectedPeer() throws Exception {
        try (Context ctx = new Context(); BusSocket hub = new BusSocket(ctx); BusSocket left = new BusSocket(ctx);
                BusSocket right = new BusSocket(ctx)) {
            String url = hub.listen("tcp://127.0.0.1:0", WAIT, UNIT);
            left.dial(url, WAIT, UNIT);
            right.dial(url, WAIT, UNIT);
            Io.until("both spokes' pipes", () -> hub.pipeCount() >= 2);

            assertEquals(new Broadcast(2, 0), hub.send(bytes("to everyone")));
            assertEquals("to everyone", text(left.recv(WAIT, UNIT)));
            assertEquals("to everyone", text(right.recv(WAIT, UNIT)));
        }
    }

    @Test
    void aClosedSocketSaysSoRatherThanHanging() throws Exception {
        try (Context ctx = new Context(); PullSocket puller = new PullSocket(ctx)) {
            puller.listen("tcp://127.0.0.1:0", WAIT, UNIT);
            puller.closeSocket();
            puller.closeSocket();
            Io.failsWith("ECLOSED", puller.recvAsync());
        }
    }

    @Test
    void aCancelledReceiveLeavesTheSocketUsable() throws Exception {
        try (Context ctx = new Context(); PullSocket puller = new PullSocket(ctx); PushSocket pusher = new PushSocket(ctx)) {
            String url = puller.listen("tcp://127.0.0.1:0", WAIT, UNIT);
            pusher.dial(url, WAIT, UNIT);

            CompletableFuture<byte[]> waiting = puller.recvAsync();
            Thread.sleep(50);
            assertTrue(waiting.cancel(false));
            assertThrows(CancellationException.class, waiting::join);

            pusher.send(bytes("after the cancel"), WAIT, UNIT);
            assertEquals("after the cancel", text(puller.recv(WAIT, UNIT)));
        }
    }

    @Test
    void twoThreadsMayUseOneSocketAtOnce() throws Exception {
        // SP has no thread rule, so a parked receive does not hold the socket.
        try (Context ctx = new Context(); Pair0Socket left = new Pair0Socket(ctx); Pair0Socket right = new Pair0Socket(ctx)) {
            String url = left.listen("tcp://127.0.0.1:0", WAIT, UNIT);
            right.dial(url, WAIT, UNIT);

            AtomicReference<byte[]> received = new AtomicReference<>();
            Thread receiving = new Thread(() -> {
                try {
                    received.set(left.recv(WAIT, UNIT));
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            });
            receiving.start();
            Thread.sleep(50);
            // The receive above is parked on `left`; this send uses that socket.
            left.send(bytes("outbound"), WAIT, UNIT);
            assertEquals("outbound", text(right.recv(WAIT, UNIT)));

            right.send(bytes("inbound"), WAIT, UNIT);
            Waits.join("the parked receive", receiving);
            assertEquals("inbound", text(received.get()));
        }
    }

    @Test
    void aThreadBlockedInAReceiveDoesNotStopAnother() throws Exception {
        // test_sync.py's GIL case: one thread parked in recv while another
        // dials and sends to it.
        try (Context ctx = new Context(); PullSocket puller = new PullSocket(ctx); PushSocket pusher = new PushSocket(ctx)) {
            String url = puller.listen("tcp://127.0.0.1:0", WAIT, UNIT);
            List<String> received = Collections.synchronizedList(new ArrayList<>());
            Thread waiting = new Thread(() -> {
                try {
                    received.add(text(puller.recv(WAIT, UNIT)));
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            });
            waiting.start();
            pusher.dial(url, WAIT, UNIT);
            pusher.send(bytes("from the other thread"), WAIT, UNIT);
            Waits.join("the parked receive to return", waiting);
            assertEquals(Collections.singletonList("from the other thread"), received);
        }
    }

    @Test
    void aWildcardListenReportsThePortItGot() throws Exception {
        try (Context ctx = new Context(); PullSocket socket = new PullSocket(ctx)) {
            String url = socket.listen("tcp://127.0.0.1:0", WAIT, UNIT);
            assertTrue(url.startsWith("tcp://127.0.0.1:"), url);
            assertNotEquals("tcp://127.0.0.1:0", url);
        }
    }

    @Test
    void aMessageTakenByACancelledReceiveIsReadByTheNextOne() throws Exception {
        try (Context ctx = new Context(); PullSocket pull = new PullSocket(ctx); PushSocket push = new PushSocket(ctx)) {
            String url = pull.listen("tcp://127.0.0.1:0", WAIT, UNIT);
            push.dial(url, WAIT, UNIT);

            CompletableFuture<byte[]> waiting = pull.recvAsync();
            Thread.sleep(50);
            waiting.cancel(false);
            push.sendNowait(bytes("m1"));
            Thread.sleep(100);
            assertEquals("m1", text(pull.recv(WAIT, UNIT)));
        }
    }

    @Test
    void aReceiveWhoseCallersOwnDeadlinePassedLosesNothing() throws Exception {
        // The caller's own timeout (the ABI's EAGAIN) is kind ETIMEDOUT: the
        // take stays in flight and the next receive gets the message.
        try (Context ctx = new Context(); PullSocket pull = new PullSocket(ctx); PushSocket push = new PushSocket(ctx)) {
            String url = pull.listen("tcp://127.0.0.1:0", WAIT, UNIT);
            push.dial(url, WAIT, UNIT);
            NngException expired = Io.fails("ETIMEDOUT", () -> pull.recv(50, MILLISECONDS));
            assertEquals(NngException.Code.AGAIN, expired.code(), "the caller's wait, not the library's bound");
            push.send(bytes("after the deadline"), WAIT, UNIT);
            assertEquals("after the deadline", text(pull.recv(WAIT, UNIT)));
        }
    }

    @Test
    void aTimeoutOfZeroTriesOnceAndDoesNotWait() throws Exception {
        try (Context ctx = new Context(); PullSocket pull = new PullSocket(ctx); PushSocket push = new PushSocket(ctx)) {
            String url = pull.listen("tcp://127.0.0.1:0", WAIT, UNIT);
            Io.fails("ETIMEDOUT", () -> pull.recv(0, MILLISECONDS));
            push.dial(url, WAIT, UNIT);
            push.send(bytes("now"), WAIT, UNIT);
            assertEquals("now", text(pull.recv(WAIT, UNIT)));
            assertFalse(Thread.currentThread().isInterrupted());
        }
    }
}
