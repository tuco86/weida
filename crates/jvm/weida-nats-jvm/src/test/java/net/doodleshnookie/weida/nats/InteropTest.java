package net.doodleshnookie.weida.nats;

import static java.nio.charset.StandardCharsets.UTF_8;
import static net.doodleshnookie.weida.testing.Waits.UNIT;
import static net.doodleshnookie.weida.testing.Waits.WAIT;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.concurrent.CompletableFuture;
import net.doodleshnookie.weida.testing.Waits;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/**
 * Interop: this client against a real nats-server (the Python package's
 * tests/integration/test_interop.py, the JavaScript package's
 * interop.test.js). {@link Scripted} proves the sequence, what this client
 * puts on the wire and in what order; it cannot prove interoperability,
 * since a server this repository wrote agrees with a client this repository
 * wrote by construction. Only the real binary can. Every test starts its own
 * server ({@link NatsServer}) and stops it on every path; where none is
 * installed, the tests are aborted naming the ways to install one.
 */
@Tag("io")
class InteropTest {
    static Connection connected(NatsServer server) throws InterruptedException {
        return Nats.connect("127.0.0.1", server.port, null, WAIT, UNIT);
    }

    static byte[] bytes(String text) {
        return text.getBytes(UTF_8);
    }

    static String payloadOf(Message message) {
        return new String(message.payload(), UTF_8);
    }

    /** Answers the first request on {@code responder} with {@code answer}, on the common pool. */
    static CompletableFuture<Void> answering(Connection conn, Subscription responder, String answer) {
        return responder.nextAsync().thenCompose(request -> conn.publishAsync(request.replyToStr(), bytes(answer)));
    }

    @Test
    void theRoundTripAgainstNatsServer() throws Exception {
        try (NatsServer server = NatsServer.start(); Connection conn = connected(server)) {
            assertTrue(conn.headersSupported());
            RemoteInfo info = conn.info();
            assertNotNull(info.serverId());
            assertEquals(1, info.proto());
            assertEquals(info.maxPayload(), conn.maxPayload());

            Subscription orders = conn.subscribe("orders.>", WAIT, UNIT);
            conn.publish("orders.created", bytes("one"), WAIT, UNIT);
            assertEquals("one", payloadOf(orders.next(WAIT, UNIT)));

            Subscription echo = conn.subscribe("service.echo", WAIT, UNIT);
            CompletableFuture<Void> answered = answering(conn, echo, "pong");
            assertEquals("pong",
                    payloadOf(conn.request("service.echo", bytes("ping"), Scripted.PATIENT, Scripted.PATIENT_UNIT)));
            Waits.within("the answer", answered);

            NatsException e = assertThrows(NatsException.class, () -> conn.request("nobody.listening", bytes("?"),
                    Scripted.PATIENT, Scripted.PATIENT_UNIT));
            assertEquals("NoResponders", e.kind());
            conn.close(WAIT, UNIT);
            assertEquals(State.Kind.CLOSED, conn.state().kind());
        }
    }

    @Test
    void theFutureFormsAgainstNatsServer() throws Exception {
        // The Python package's asyncio surface; theRoundTripAgainstNatsServer
        // is its synchronous one.
        try (NatsServer server = NatsServer.start();
                Connection conn = Waits.within("the connect", Nats.connectAsync("127.0.0.1", server.port))) {
            Subscription echo = Waits.within("the subscribe", conn.subscribeAsync("service.echo"));
            Waits.within("the flush", conn.flushAsync());
            CompletableFuture<Void> answered = answering(conn, echo, "pong");
            Message reply = Waits.within("the reply",
                    conn.requestAsync("service.echo", bytes("ping"), Scripted.PATIENT, Scripted.PATIENT_UNIT));
            assertEquals("pong", payloadOf(reply));
            Waits.within("the answer", answered);
            NatsException e = assertThrows(NatsException.class, () -> Waits.within("the 503",
                    conn.requestAsync("nobody.listening", bytes("?"), Scripted.PATIENT, Scripted.PATIENT_UNIT)));
            assertEquals("NoResponders", e.kind());
            Waits.within("the close", conn.closeAsync());
        }
    }

    @Test
    void aResponderOnOneConnectionAnswersARequesterOnAnother() throws Exception {
        try (NatsServer server = NatsServer.start(); Connection responder = connected(server)) {
            Subscription echo = responder.subscribe("service.echo", WAIT, UNIT);
            responder.flush(WAIT, UNIT);
            CompletableFuture<Void> answered = answering(responder, echo, "pong");
            try (Connection client = Connection.connectSharing(responder, "127.0.0.1", server.port, null, WAIT,
                    UNIT)) {
                assertEquals("pong", payloadOf(
                        client.request("service.echo", bytes("ping"), Scripted.PATIENT, Scripted.PATIENT_UNIT)));
                Waits.within("the answer", answered);
                assertEquals("NoResponders", assertThrows(NatsException.class, () -> client
                        .request("nobody.listening", bytes("?"), Scripted.PATIENT, Scripted.PATIENT_UNIT)).kind());
                client.close(WAIT, UNIT);
            }
            responder.close(WAIT, UNIT);
        }
    }

    @Test
    void headersAndAReplySubjectCrossNatsServer() throws Exception {
        try (NatsServer server = NatsServer.start(); Connection conn = connected(server)) {
            Subscription traced = conn.subscribe("orders.>", WAIT, UNIT);
            List<Map.Entry<String, String>> headers =
                    List.of(Map.entry("Trace-Id", "abc"), Map.entry("Link", "a"), Map.entry("Link", "b"));
            conn.publishWith("orders.created", "replies.here", headers, bytes("body"), WAIT, UNIT);
            Message message = traced.next(WAIT, UNIT);
            assertEquals(headers, message.headers());
            assertArrayEquals(bytes("replies.here"), message.replyTo());
            assertEquals("body", payloadOf(message));
            conn.close(WAIT, UNIT);
        }
    }

    @Test
    void aQueueGroupGetsOneCopyPerPublicationFromNatsServer() throws Exception {
        try (NatsServer server = NatsServer.start(); Connection conn = connected(server)) {
            Subscription first = conn.subscribeWithQueueGroup("work.>", "builders", WAIT, UNIT);
            Subscription second = conn.subscribeWithQueueGroup("work.>", "builders", WAIT, UNIT);
            Subscription loner = conn.subscribe("work.>", WAIT, UNIT);
            for (int i = 0; i < 4; i++) {
                conn.publish("work." + i, bytes(String.valueOf(i)), WAIT, UNIT);
            }
            conn.flush(WAIT, UNIT);
            List<String> lonerSeen = new ArrayList<>();
            for (int i = 0; i < 4; i++) {
                lonerSeen.add(payloadOf(loner.next(WAIT, UNIT)));
            }
            assertEquals(List.of("0", "1", "2", "3"), lonerSeen);
            int grouped = 0;
            for (Subscription member : List.of(first, second)) {
                while (member.tryNext() != null) {
                    grouped++;
                }
            }
            assertEquals(4, grouped, "each publication reached exactly one member of the group");
            conn.close(WAIT, UNIT);
        }
    }

    @Test
    void unsubscribeAfterACountIsHonouredByNatsServerAndTheClient() throws Exception {
        try (NatsServer server = NatsServer.start(); Connection conn = connected(server)) {
            Subscription orders = conn.subscribe("orders.>", WAIT, UNIT);
            orders.unsubscribeAfter(2, WAIT, UNIT);
            conn.flush(WAIT, UNIT);
            for (int i = 0; i < 3; i++) {
                conn.publish("orders." + i, bytes(String.valueOf(i)), WAIT, UNIT);
            }
            assertEquals("0", payloadOf(orders.next(WAIT, UNIT)));
            assertEquals("1", payloadOf(orders.next(WAIT, UNIT)));
            assertNull(orders.next(WAIT, UNIT));
            conn.close(WAIT, UNIT);
        }
    }

    @Test
    void requestManyCollectsEveryResponderOfNatsServer() throws Exception {
        try (NatsServer server = NatsServer.start(); Connection conn = connected(server)) {
            List<CompletableFuture<Void>> answers = new ArrayList<>();
            for (String name : List.of("a", "b")) {
                answers.add(answering(conn, conn.subscribe("service.fan", WAIT, UNIT), name));
            }
            conn.flush(WAIT, UNIT);
            List<Message> replies =
                    conn.requestMany("service.fan", bytes("ping"), 2, Scripted.PATIENT, Scripted.PATIENT_UNIT);
            for (CompletableFuture<Void> answer : answers) {
                Waits.within("an answer", answer);
            }
            List<String> payloads = new ArrayList<>();
            for (Message reply : replies) {
                payloads.add(payloadOf(reply));
            }
            Collections.sort(payloads);
            assertEquals(List.of("a", "b"), payloads);
            conn.close(WAIT, UNIT);
        }
    }

    @Test
    void aPayloadAboveNatsServersMaxPayloadIsRefusedBeforeTheWire() throws Exception {
        try (NatsServer server = NatsServer.start(); Connection conn = connected(server)) {
            long max = conn.maxPayload();
            NatsException e = assertThrows(NatsException.class,
                    () -> conn.publish("orders.big", new byte[(int) max + 1], WAIT, UNIT));
            assertEquals("PayloadTooLarge", e.kind());
            assertEquals(OptionalLong.of(max), e.max());
            conn.flush(WAIT, UNIT);
            assertTrue(conn.state().isUsable());
            conn.close(WAIT, UNIT);
        }
    }

    @Test
    void theConnectionEndsWhenNatsServerGoesAway() throws Exception {
        Connection conn;
        CompletableFuture<State> ending;
        try (NatsServer server = NatsServer.start()) {
            conn = connected(server);
            ending = conn.closedAsync();
            conn.flush(WAIT, UNIT);
        }
        try (Connection gone = conn) {
            State state = Waits.within("the end of the connection", ending);
            assertFalse(state.isUsable());
            assertTrue(state.kind() == State.Kind.CLOSED || state.kind() == State.Kind.FAILED, state.toString());
            assertThrows(NatsException.class, () -> gone.publish("orders.late", bytes("late"), WAIT, UNIT));
        }
    }
}
