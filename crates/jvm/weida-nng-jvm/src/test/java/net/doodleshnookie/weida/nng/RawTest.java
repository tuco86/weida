package net.doodleshnookie.weida.nng;

import static net.doodleshnookie.weida.nng.Io.UNIT;
import static net.doodleshnookie.weida.nng.Io.WAIT;
import static net.doodleshnookie.weida.nng.Io.bytes;
import static net.doodleshnookie.weida.nng.Io.text;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicReference;
import net.doodleshnookie.weida.testing.Waits;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/**
 * Raw sockets and the device: the protocol header is the application's,
 * and a forwarder is two raw sockets and one call. A raw REP hands out the
 * request with the tag stack the protocol put in front of it (the request
 * id, its high bit set), and an answer goes back with that header on it, to
 * the pipe the request came in on. The Python package's
 * tests/integration/test_raw.py and test_values.py's message round trip.
 */
@Tag("io")
class RawTest {
    @Test
    void aRawRepSeesTheRequestIdACookedReqPutInFrontOfTheBody() throws Exception {
        try (Context ctx = new Context(); RawSocket raw = new RawSocket(ctx, "rep"); ReqSocket client = new ReqSocket(ctx)) {
            client.dial(raw.listen("tcp://127.0.0.1:0", WAIT, UNIT), WAIT, UNIT);
            client.send(bytes("ping"), WAIT, UNIT);
            Received received = raw.recv(WAIT, UNIT);
            byte[] body = received.message().body();
            // The body exactly as it arrived: the request id, one 32-bit
            // word with its high bit set (the end of the tag stack), and the
            // payload behind it.
            assertEquals(4 + 4, body.length);
            assertEquals("ping", text(Arrays.copyOfRange(body, 4, 8)));
            assertTrue((body[0] & 0x80) != 0);
            assertEquals(0, received.message().header().length);

            // The answer carries the id back, to the pipe the request came in on.
            byte[] answer = new byte[8];
            System.arraycopy(body, 0, answer, 0, 4);
            System.arraycopy(bytes("pong"), 0, answer, 4, 4);
            raw.sendTo(received.pipe(), new Message(answer), WAIT, UNIT);
            assertEquals("pong", text(client.recv(WAIT, UNIT)));
            assertTrue(raw.pipes().stream().anyMatch(pipe -> pipe.id() == received.pipe()));
        }
    }

    @Test
    void aRawSendNamesThePipeItChose() throws Exception {
        try (Context ctx = new Context(); RawSocket raw = new RawSocket(ctx, "push"); PullSocket pull = new PullSocket(ctx)) {
            raw.dial(pull.listen("tcp://127.0.0.1:0", WAIT, UNIT), WAIT, UNIT);
            long chosen = raw.send(new Message(bytes("task")), WAIT, UNIT);
            assertEquals(raw.pipes().get(0).id(), chosen);
            assertEquals("task", text(pull.recv(WAIT, UNIT)));
        }
    }

    @Test
    void aRawPubSendsToEveryPipeOrAllButOne() throws Exception {
        SocketOptions everything = SocketOptions.builder().subscribe(new byte[0]).build();
        try (Context ctx = new Context(); RawSocket raw = new RawSocket(ctx, "pub");
                SubSocket first = new SubSocket(ctx, everything); SubSocket second = new SubSocket(ctx, everything)) {
            String url = raw.listen("tcp://127.0.0.1:0", WAIT, UNIT);
            first.dial(url, WAIT, UNIT);
            second.dial(url, WAIT, UNIT);
            Io.until("both pipes", () -> raw.pipeCount() >= 2);

            assertEquals(new Broadcast(2, 0), raw.sendToAll(new Message(bytes("all"))));
            long excluded = raw.pipes().get(0).id();
            assertEquals(new Broadcast(1, 0), raw.sendToAllExcluding(excluded, new Message(bytes("not the first"))));
            for (SubSocket subscriber : Arrays.asList(first, second)) {
                assertEquals("all", text(subscriber.recv(WAIT, UNIT)));
            }
            // Exactly one of the two got the second publication.
            List<String> arrived = new ArrayList<>();
            for (int round = 0; round < 2; round++) {
                for (SubSocket subscriber : Arrays.asList(first, second)) {
                    try {
                        arrived.add(text(subscriber.recvNowait()));
                    } catch (NngException e) {
                        assertEquals("EAGAIN", e.kind());
                    }
                }
                Thread.sleep(50);
            }
            assertEquals(Arrays.asList("not the first"), arrived);
        }
    }

    @Test
    void aDeviceForwardsARequestAndItsAnswerBetweenTwoRawSockets() throws Exception {
        try (Context ctx = new Context(); RawSocket front = new RawSocket(ctx, "rep"); RawSocket back = new RawSocket(ctx, "req");
                ReqSocket client = new ReqSocket(ctx); RepSocket worker = new RepSocket(ctx)) {
            String frontUrl = front.listen("tcp://127.0.0.1:0", WAIT, UNIT);
            String backUrl = back.listen("tcp://127.0.0.1:0", WAIT, UNIT);
            CompletableFuture<Forwarding> forwarding = Nng.deviceAsync(front, back);
            client.dial(frontUrl, WAIT, UNIT);
            worker.dial(backUrl, WAIT, UNIT);
            Io.until("both pipes", () -> front.pipeCount() > 0 && back.pipeCount() > 0);

            client.send(bytes("through the broker"), WAIT, UNIT);
            assertEquals("through the broker", text(worker.recv(WAIT, UNIT)));
            worker.send(bytes("and back"), WAIT, UNIT);
            assertEquals("and back", text(client.recv(WAIT, UNIT)));

            front.closeSocket();
            Forwarding done = Io.await("the device to end when a socket closes", forwarding);
            assertTrue(done.forwarded() >= 2, done.toString());
            assertEquals(0, done.dropped());
        }
    }

    @Test
    void theBlockingDeviceDoesTheSameJob() throws Exception {
        try (Context ctx = new Context(); RawSocket front = new RawSocket(ctx, "rep"); RawSocket back = new RawSocket(ctx, "req");
                ReqSocket client = new ReqSocket(ctx); RepSocket worker = new RepSocket(ctx)) {
            String frontUrl = front.listen("tcp://127.0.0.1:0", WAIT, UNIT);
            String backUrl = back.listen("tcp://127.0.0.1:0", WAIT, UNIT);
            AtomicReference<Forwarding> outcome = new AtomicReference<>();
            Thread forwarding = new Thread(() -> {
                try {
                    outcome.set(Nng.device(front, back, WAIT, UNIT));
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            });
            forwarding.start();
            client.dial(frontUrl, WAIT, UNIT);
            worker.dial(backUrl, WAIT, UNIT);
            client.send(bytes("blocking broker"), WAIT, UNIT);
            assertEquals("blocking broker", text(worker.recv(WAIT, UNIT)));
            worker.send(bytes("served"), WAIT, UNIT);
            assertEquals("served", text(client.recv(WAIT, UNIT)));

            front.closeSocket();
            Waits.join("the device to end when a socket closes", forwarding);
            assertTrue(outcome.get().forwarded() >= 2, outcome.get().toString());
            assertEquals(0, outcome.get().dropped());
        }
    }

    @Test
    void aDeviceRefusesProtocolsThatDoNotPair() throws Exception {
        try (Context ctx = new Context(); RawSocket first = new RawSocket(ctx, "req"); RawSocket second = new RawSocket(ctx, "req")) {
            Io.failsWith("ENOTSUP", Nng.deviceAsync(first, second));
        }
    }

    @Test
    void aDeviceStopsWhenItIsCancelled() throws Exception {
        try (Context ctx = new Context(); RawSocket front = new RawSocket(ctx, "rep"); RawSocket back = new RawSocket(ctx, "req")) {
            CompletableFuture<Forwarding> forwarding = Nng.deviceAsync(front, back);
            Thread.sleep(50);
            assertTrue(forwarding.cancel(false));
            assertThrows(CancellationException.class, forwarding::join);
            // Both sockets are usable after the device stopped.
            assertEquals(0, front.pipeCount());
            assertEquals(0, back.pipeCount());
        }
    }

    @Test
    void aRawSocketIsMadeOfAProtocolTheLibraryHas() throws Exception {
        try (Context ctx = new Context()) {
            IllegalArgumentException byName = assertThrows(IllegalArgumentException.class,
                    () -> new RawSocket(ctx, "no-such-protocol"));
            assertTrue(byName.getMessage().contains("protocol"), byName.getMessage());
            IllegalArgumentException byNumber = assertThrows(IllegalArgumentException.class,
                    () -> new RawSocket(ctx, 12345));
            assertTrue(byNumber.getMessage().contains("protocol"), byNumber.getMessage());
            try (RawSocket bus = new RawSocket(ctx, Nng.PROTOCOLS.get("bus"))) {
                assertEquals("bus", bus.protocol());
            }
        }
    }

    @Test
    void aMessageGoesOutHeaderFirstAndComesBackAsItArrived() throws Exception {
        // Over inproc between two raw PAIR v0 sockets, which add no header of
        // their own: the receive is the wire form, header words in front of
        // the body.
        try (Context ctx = new Context(); RawSocket first = new RawSocket(ctx, "pair0"); RawSocket second = new RawSocket(ctx, "pair0")) {
            second.dial(first.listen("inproc://a-message-round-trip-" + UUID.randomUUID(), WAIT, UNIT), WAIT, UNIT);
            second.send(new Message(bytes("body"), new byte[] {0, 0, 0, 7}), WAIT, UNIT);
            Message arrived = first.recv(WAIT, UNIT).message();
            assertEquals(new Message(new byte[] {0, 0, 0, 7, 'b', 'o', 'd', 'y'}), arrived);
            second.send(new Message(), WAIT, UNIT);
            assertEquals(new Message(), first.recv(WAIT, UNIT).message());
        }
    }
}
