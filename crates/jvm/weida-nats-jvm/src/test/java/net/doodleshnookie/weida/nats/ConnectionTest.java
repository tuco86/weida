package net.doodleshnookie.weida.nats;

import static java.nio.charset.StandardCharsets.UTF_8;
import static net.doodleshnookie.weida.testing.Waits.UNIT;
import static net.doodleshnookie.weida.testing.Waits.WAIT;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.OptionalInt;
import java.util.OptionalLong;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import net.doodleshnookie.weida.testing.Waits;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/**
 * The connection against the scripted server of {@link Scripted}: the
 * Python package's tests/integration/test_asyncio.py and test_sync.py (here
 * one surface: each waiting method as a future and as its blocking twin),
 * and the two cases of test_proactor.py about what a cancelled wait leaves
 * behind; the JavaScript package's connection.test.js.
 *
 * <p>What is asserted beyond "a message crossed": the two wildcards reach
 * the subscription that asked for them, delivered by a server that routes;
 * a queue group's name is on the wire, in the SUB line; a request has three
 * outcomes and they are three kinds (a reply, {@code "NoResponders"} for the
 * 503 that says nobody was listening now, {@code "RequestTimeout"} for a
 * window that closed on a subject somebody was listening to);
 * {@code unsubscribeAfter(1)} ends the subscription; headers cross in both
 * directions, names and order kept; a cancelled receive leaves the
 * subscription usable and loses nothing.
 */
@Tag("io")
class ConnectionTest {
    static Connection connected(Scripted server) throws InterruptedException {
        return Nats.connect("127.0.0.1", server.port, null, WAIT, UNIT);
    }

    static Connection connected(Scripted server, ConnectOptions options) throws InterruptedException {
        return Nats.connect("127.0.0.1", server.port, options, WAIT, UNIT);
    }

    static byte[] bytes(String text) {
        return text.getBytes(UTF_8);
    }

    static String text(byte[] octets) {
        return new String(octets, UTF_8);
    }

    static String payloadOf(Message message) {
        return text(message.payload());
    }

    static List<Map.Entry<String, String>> pairs(String... flat) {
        List<Map.Entry<String, String>> out = new ArrayList<>();
        for (int i = 0; i + 1 < flat.length; i += 2) {
            out.add(Map.entry(flat[i], flat[i + 1]));
        }
        return out;
    }

    // ---- publish and subscribe ----

    @Test
    void aPublishReachesASubscription() throws Exception {
        try (Scripted server = Scripted.start(); Connection conn = connected(server)) {
            assertEquals(State.Kind.CONNECTED, conn.state().kind());
            assertTrue(conn.headersSupported());
            assertEquals(1048576, conn.maxPayload());
            assertEquals("scripted", conn.info().serverName());

            Subscription orders = conn.subscribe("orders.created", WAIT, UNIT);
            conn.publish("orders.created", bytes("one"), WAIT, UNIT);
            Message message = orders.next(WAIT, UNIT);

            assertArrayEquals(bytes("orders.created"), message.subject());
            assertEquals("orders.created", message.subjectStr());
            assertEquals("one", payloadOf(message));
            assertEquals(orders.sid(), message.sid());
            assertNull(message.replyTo());
            assertNull(message.headers());
            assertEquals(OptionalInt.empty(), message.status());
            assertFalse(message.isNoResponders());
            conn.close(WAIT, UNIT);
            assertEquals(State.Kind.CLOSED, conn.state().kind());
            assertEquals(List.of("CONNECT", "PING", "SUB orders.created - 1", "PUB orders.created - one"),
                    server.renderedUntil("PUB"));
        }
    }

    @Test
    void theTwoWildcardsReachTheRightSubscription() throws Exception {
        try (Scripted server = Scripted.start(); Connection conn = connected(server)) {
            Subscription oneToken = conn.subscribe("orders.*", WAIT, UNIT);
            Subscription theRest = conn.subscribe("orders.>", WAIT, UNIT);
            Subscription exact = conn.subscribe("orders.created", WAIT, UNIT);

            conn.publish("orders.created", bytes("shallow"), WAIT, UNIT);
            conn.publish("orders.eu.created", bytes("deep"), WAIT, UNIT);

            // `*` is exactly one token, so only the shallow subject reaches it.
            assertEquals("shallow", payloadOf(oneToken.next(WAIT, UNIT)));
            // `>` is one or more, so both do, in the order they were published.
            assertEquals("shallow", payloadOf(theRest.next(WAIT, UNIT)));
            assertEquals("deep", payloadOf(theRest.next(WAIT, UNIT)));
            // A literal subject is not a pattern at all.
            assertEquals("shallow", payloadOf(exact.next(WAIT, UNIT)));
            conn.flush(WAIT, UNIT);
            assertNull(oneToken.tryNext());
            assertNull(exact.tryNext());
            conn.close(WAIT, UNIT);
            List<String> lines = server.renderedUntil("SUB");
            assertEquals("SUB orders.* - 1", lines.get(lines.size() - 1));
        }
    }

    @Test
    void aQueueGroupTravelsInTheSubLine() throws Exception {
        try (Scripted server = Scripted.start(); Connection conn = connected(server)) {
            Subscription workers = conn.subscribeWithQueueGroup("work.>", "builders", WAIT, UNIT);
            assertArrayEquals(bytes("builders"), workers.queueGroup());
            assertArrayEquals(bytes("work.>"), workers.subject());
            // A second member of the same group: the server sends one copy
            // between them, which is what a queue group is.
            Subscription second = conn.subscribeWithQueueGroup("work.>", "builders", WAIT, UNIT);
            Subscription loner = conn.subscribe("work.>", WAIT, UNIT);
            assertNull(loner.queueGroup());

            conn.publish("work.item", bytes("job"), WAIT, UNIT);
            assertEquals("job", payloadOf(workers.next(WAIT, UNIT)));
            // An ordinary subscription beside a group still gets its own copy.
            assertEquals("job", payloadOf(loner.next(WAIT, UNIT)));
            conn.flush(WAIT, UNIT);
            assertNull(second.tryNext());
            conn.close(WAIT, UNIT);
            List<String> subs = new ArrayList<>();
            for (Scripted.Op op : server.opsUntil("PUB")) {
                if (op.verb.equals("SUB")) {
                    subs.add(op.render());
                }
            }
            assertEquals(List.of("SUB work.> builders 1", "SUB work.> builders 2", "SUB work.> - 3"), subs);
        }
    }

    @Test
    void aSubscriptionIsAnIterationThatEndsWithIt() throws Exception {
        try (Scripted server = Scripted.start(); Connection conn = connected(server)) {
            Subscription orders = conn.subscribe("orders.>", WAIT, UNIT);
            conn.publish("orders.a", bytes("1"), WAIT, UNIT);
            conn.publish("orders.b", bytes("2"), WAIT, UNIT);
            conn.flush(WAIT, UNIT);

            List<String> seen = new ArrayList<>();
            for (Message message : orders) {
                seen.add(payloadOf(message));
                if (seen.size() == 2) {
                    orders.unsubscribe(WAIT, UNIT);
                }
            }
            // The loop ends by itself once the subscription does: an ended
            // subscription is not a failure.
            assertEquals(List.of("1", "2"), seen);
            conn.close(WAIT, UNIT);
        }
    }

    @Test
    void unsubscribeAfterOneEndsTheSubscription() throws Exception {
        try (Scripted server = Scripted.start(); Connection conn = connected(server)) {
            Subscription orders = conn.subscribe("orders.>", WAIT, UNIT);
            orders.unsubscribeAfter(1, WAIT, UNIT);
            // The flush makes the UNSUB a fact on the server before anything is
            // published: PING/PONG is the protocol's only round trip.
            conn.flush(WAIT, UNIT);

            conn.publish("orders.a", bytes("1"), WAIT, UNIT);
            assertEquals("1", payloadOf(orders.next(WAIT, UNIT)));
            // The count is the client's too, so the subscription is over whether
            // or not the server sends more; the end is a value, not the timeout.
            assertNull(orders.next(WAIT, UNIT));
            assertFalse(orders.iterator().hasNext());
            conn.close(WAIT, UNIT);
            assertTrue(server.renderedUntil("PUB").contains("UNSUB 1 1"));
        }
    }

    @Test
    void anUnsubscribeDoesNotWaitBehindAPendingReceive() throws Exception {
        try (Scripted server = Scripted.start(); Connection conn = connected(server)) {
            Subscription orders = conn.subscribe("orders.>", WAIT, UNIT);
            CompletableFuture<Message> waiting = orders.nextAsync();
            orders.unsubscribe(WAIT, UNIT);
            // The pending receive is the end of the stream, not a failure.
            assertNull(Waits.within("the end of the subscription", waiting));
            conn.close(WAIT, UNIT);
        }
    }

    // ---- request and reply ----

    @Test
    void aRequestIsAnswered() throws Exception {
        try (Scripted server = Scripted.start(); Connection conn = connected(server)) {
            Subscription echo = conn.subscribe("service.echo", WAIT, UNIT);
            CompletableFuture<Void> answering = echo.nextAsync().thenCompose(request -> {
                assertNotNull(request.replyTo());
                return conn.publishAsync(request.replyToStr(), bytes("pong:" + payloadOf(request)));
            });
            Message reply = conn.request("service.echo", bytes("ping"), Scripted.PATIENT, Scripted.PATIENT_UNIT);
            Waits.within("the answer", answering);
            assertEquals("pong:ping", payloadOf(reply));
            assertTrue(reply.subjectStr().startsWith("_INBOX."), reply.subjectStr());
            conn.close(WAIT, UNIT);
        }
    }

    @Test
    void aRequestAnsweredByTheServersOwnResponder() throws Exception {
        try (Scripted server = Scripted.start()) {
            // The responder is the server here: a blocking request parks the
            // calling thread, so the answer cannot come from this one.
            server.respondTo("service.echo", bytes("pong"));
            try (Connection conn = connected(server)) {
                Message reply = Waits.within("the reply",
                        conn.requestAsync("service.echo", bytes("ping"), Scripted.PATIENT, Scripted.PATIENT_UNIT));
                assertEquals("pong", payloadOf(reply));
                assertTrue(reply.subjectStr().startsWith(Nats.INBOX_PREFIX), reply.subjectStr());
                conn.close(WAIT, UNIT);
            }
        }
    }

    @Test
    void aRequestWithoutAResponderTimesOut() throws Exception {
        try (Scripted server = Scripted.start(); Connection conn = connected(server)) {
            // Somebody is subscribed, so there is no 503: the window simply
            // closes, which is the other fact entirely. The subscription is
            // kept: closing it unsubscribes.
            Subscription listening = conn.subscribe("service.slow", WAIT, UNIT);
            conn.flush(WAIT, UNIT);
            NatsException e = assertThrows(NatsException.class,
                    () -> conn.request("service.slow", bytes("ping"), 200, TimeUnit.MILLISECONDS));
            assertEquals("RequestTimeout", e.kind());
            assertEquals(NatsException.Code.REQUEST_TIMEOUT, e.code());
            assertEquals(1, listening.sid());
            conn.close(WAIT, UNIT);
        }
    }

    @Test
    void a503IsNoRespondersAndNotTheTimeoutKind() throws Exception {
        try (Scripted server = Scripted.start(); Connection conn = connected(server)) {
            // A window nobody reaches: the answer does not wait for it. 503
            // means "nobody was listening, now".
            NatsException e = assertThrows(NatsException.class, () -> conn.request("nobody.listening",
                    bytes("ping"), Scripted.PATIENT, Scripted.PATIENT_UNIT));
            assertEquals("NoResponders", e.kind());
            assertEquals(NatsException.Code.NO_RESPONDERS, e.code());
            conn.close(WAIT, UNIT);
        }
    }

    @Test
    void requestManyCollectsWhatArrivedInTheWindow() throws Exception {
        try (Scripted server = Scripted.start(); Connection conn = connected(server)) {
            Subscription fan = conn.subscribe("service.fan", WAIT, UNIT);
            CompletableFuture<Void> answering = fan.nextAsync().thenCompose(request -> conn
                    .publishAsync(request.replyToStr(), bytes("first"))
                    .thenCompose(done -> conn.publishAsync(request.replyToStr(), bytes("second"))));
            List<Message> replies = conn.requestMany("service.fan", bytes("ping"), 2, Scripted.PATIENT,
                    Scripted.PATIENT_UNIT);
            Waits.within("the answers", answering);
            assertEquals(List.of("first", "second"), List.of(payloadOf(replies.get(0)), payloadOf(replies.get(1))));
            assertThrows(UnsupportedOperationException.class, () -> replies.add(replies.get(0)));
            conn.close(WAIT, UNIT);
        }
    }

    @Test
    void requestManyCollectsTheServersRespondersReplies() throws Exception {
        try (Scripted server = Scripted.start()) {
            server.respondTo("service.fan", bytes("one"));
            server.respondTo("service.fan", bytes("two"));
            try (Connection conn = connected(server)) {
                List<Message> replies = Waits.within("the replies", conn.requestManyAsync("service.fan",
                        bytes("ping"), 2, Scripted.PATIENT, Scripted.PATIENT_UNIT));
                assertEquals(2, replies.size());
                assertEquals("one", payloadOf(replies.get(0)));
                assertEquals("two", payloadOf(replies.get(1)));
                conn.close(WAIT, UNIT);
            }
        }
    }

    // ---- headers ----

    @Test
    void headersCrossInBothDirections() throws Exception {
        try (Scripted server = Scripted.start(); Connection conn = connected(server)) {
            Subscription traced = conn.subscribe("orders.>", WAIT, UNIT);
            conn.publishWith("orders.created", null, pairs("Trace-Id", "abc", "Link", "a", "Link", "b"),
                    bytes("body"), WAIT, UNIT);
            Message message = traced.next(WAIT, UNIT);
            // Order and duplicates survive, because the block is a list of pairs
            // and not a mapping: names may repeat with different values.
            assertEquals(pairs("Trace-Id", "abc", "Link", "a", "Link", "b"), message.headers());
            assertEquals("body", payloadOf(message));
            assertEquals(OptionalInt.empty(), message.status());

            // A map's entries are the convenience spelling of the same thing.
            Map<String, String> one = new LinkedHashMap<>();
            one.put("X", "1");
            conn.publishWith("orders.created", null, one.entrySet(), null, WAIT, UNIT);
            assertEquals(pairs("X", "1"), traced.next(WAIT, UNIT).headers());
            conn.close(WAIT, UNIT);
            List<Scripted.Op> written = new ArrayList<>();
            for (Scripted.Op op : server.opsUntil("HPUB")) {
                if (op.verb.equals("HPUB")) {
                    written.add(op);
                }
            }
            List<String> sent = new ArrayList<>();
            for (String[] pair : written.get(0).headers) {
                sent.add(pair[0] + ": " + pair[1]);
            }
            assertEquals(List.of("Trace-Id: abc", "Link: a", "Link: b"), sent);
            assertEquals("body", text(written.get(0).payload));
        }
    }

    // ---- one reader at a time, and a cancel gives the subscription back ----

    @Test
    void aCancelledNextLeavesTheSubscriptionUsable() throws Exception {
        try (Scripted server = Scripted.start(); Connection conn = connected(server)) {
            Subscription orders = conn.subscribe("orders.>", WAIT, UNIT);
            CompletableFuture<Message> waiting = orders.nextAsync();
            // While one receive holds the subscription, a call that was told
            // not to wait says so rather than reporting "no message".
            assertThrows(IllegalStateException.class, orders::tryNext);
            assertTrue(waiting.cancel(false));
            assertThrows(CancellationException.class, waiting::join);

            // The subscription came back: the next receive gets it, and the
            // message that arrives afterwards is delivered to it.
            conn.publish("orders.a", bytes("after"), WAIT, UNIT);
            assertEquals("after", payloadOf(orders.next(WAIT, UNIT)));
            conn.close(WAIT, UNIT);
        }
    }

    @Test
    void aMessageTakenByACancelledNextIsNotLost() throws Exception {
        try (Scripted server = Scripted.start(); Connection conn = connected(server)) {
            Subscription orders = conn.subscribe("orders.created", WAIT, UNIT);
            CompletableFuture<Message> waiting = orders.nextAsync();
            // The take stays in flight in the library: the message that arrives
            // after the cancel is taken by it and kept for the next receive.
            waiting.cancel(false);
            server.sendMsg("orders.created", orders.sid(), bytes("kept"));
            assertEquals("kept", payloadOf(orders.next(WAIT, UNIT)));
            conn.close(WAIT, UNIT);
        }
    }

    @Test
    void aReceiveWithATimeoutThrowsRatherThanBlockingForever() throws Exception {
        try (Scripted server = Scripted.start(); Connection conn = connected(server)) {
            Subscription quiet = conn.subscribe("orders.>", WAIT, UNIT);
            NatsException e = assertThrows(NatsException.class, () -> quiet.next(250, TimeUnit.MILLISECONDS));
            // The caller's own wait giving up: the kind a blocking receive that
            // ran out has always had in the Python package.
            assertEquals("RequestTimeout", e.kind());
            assertEquals(NatsException.Code.AGAIN, e.code());
            conn.close(WAIT, UNIT);
        }
    }

    @Test
    void anInterruptEndsABlockingNextAndLeavesTheSubscriptionUsable() throws Exception {
        // test_sync.py's Ctrl-C ending a blocking next_msg: what the JVM sends a
        // blocked thread is its interrupt.
        try (Scripted server = Scripted.start(); Connection conn = connected(server)) {
            Subscription quiet = conn.subscribe("never.published", WAIT, UNIT);
            CompletableFuture<Throwable> ended = new CompletableFuture<>();
            Thread reader = new Thread(() -> {
                try {
                    quiet.next(WAIT, UNIT);
                    ended.complete(null);
                } catch (Throwable thrown) {
                    ended.complete(thrown);
                }
            }, "blocked reader");
            reader.start();
            Waits.until("the reader to block in next", () -> reader.getState() == Thread.State.TIMED_WAITING);
            reader.interrupt();
            assertInstanceOf(InterruptedException.class, Waits.within("the interrupted reader to end", ended));
            Waits.join("the interrupted reader", reader);
            conn.publish("never.published", bytes("after the interrupt"), WAIT, UNIT);
            assertEquals("after the interrupt", payloadOf(quiet.next(WAIT, UNIT)));
            conn.close(WAIT, UNIT);
        }
    }

    @Test
    void aReceiveThatTimesOutLosesNothing() throws Exception {
        try (Scripted server = Scripted.start(); Connection conn = connected(server)) {
            Subscription orders = conn.subscribe("orders.created", WAIT, UNIT);
            for (int i = 0; i < 3; i++) {
                assertThrows(NatsException.class, () -> orders.next(150, TimeUnit.MILLISECONDS));
            }
            conn.publish("orders.created", bytes("after the timeouts"), WAIT, UNIT);
            assertEquals("after the timeouts", payloadOf(orders.next(WAIT, UNIT)));
            conn.close(WAIT, UNIT);
        }
    }

    @Test
    void aTimeoutOfZeroTriesOnceAndDoesNotWait() throws Exception {
        try (Scripted server = Scripted.start(); Connection conn = connected(server)) {
            Subscription orders = conn.subscribe("orders.created", WAIT, UNIT);
            assertEquals(NatsException.Code.AGAIN,
                    assertThrows(NatsException.class, () -> orders.next(0, TimeUnit.SECONDS)).code());
            conn.publish("orders.created", bytes("now"), WAIT, UNIT);
            conn.flush(WAIT, UNIT);
            assertEquals("now", payloadOf(orders.next(WAIT, UNIT)));
            conn.close(WAIT, UNIT);
        }
    }

    @Test
    void aCancelledRequestLeavesTheConnectionUsable() throws Exception {
        try (Scripted server = Scripted.start(); Connection conn = connected(server)) {
            Subscription listening = conn.subscribe("service.slow", WAIT, UNIT);
            CompletableFuture<Message> asking = conn.requestAsync("service.slow", bytes("x"), Scripted.PATIENT,
                    Scripted.PATIENT_UNIT);
            // Withdrawn after its PUB reached the server, so the listener has it.
            List<Scripted.Op> ops = server.opsUntil("PUB");
            Scripted.Op published = ops.get(ops.size() - 1);
            assertEquals("service.slow", text(published.subject));
            assertTrue(text(published.replyTo).startsWith(Nats.INBOX_PREFIX));
            assertTrue(asking.cancel(false));
            conn.flush(WAIT, UNIT);
            conn.publish("service.slow", bytes("y"), WAIT, UNIT);
            assertEquals("x", payloadOf(listening.next(WAIT, UNIT)));
            assertEquals("y", payloadOf(listening.next(WAIT, UNIT)));
            conn.close(WAIT, UNIT);
        }
    }

    @Test
    void closingAConnectionEndsItsPendingWaitsWithClosed() throws Exception {
        try (Scripted server = Scripted.start()) {
            Connection conn = connected(server);
            CompletableFuture<Boolean> notice = conn.lameDuckNoticeAsync();
            conn.close();
            conn.close();
            assertEquals("Closed",
                    assertThrows(NatsException.class, () -> Waits.within("the closed wait", notice)).kind());
            NatsException e = assertThrows(NatsException.class, conn::state);
            assertEquals("Closed", e.kind());
            assertEquals(NatsException.Code.CLOSED, e.code());
            assertEquals("Connection(released)", conn.toString());
        }
    }

    // ---- bounds and refusals, all of them the library's ----

    @Test
    void aPayloadAboveMaxPayloadIsRefusedBeforeTheWire() throws Exception {
        try (Scripted small = Scripted.start("max_payload", "16"); Connection conn = connected(small)) {
            assertEquals(16, conn.maxPayload());
            NatsException e = assertThrows(NatsException.class,
                    () -> conn.publish("orders.created", new byte[17], WAIT, UNIT));
            assertEquals("PayloadTooLarge", e.kind());
            assertTrue(e.getMessage().contains("17"), e.getMessage());
            assertEquals(OptionalLong.of(16), e.max());
            // The connection is still usable, which is the point of checking
            // locally: the server would have answered -ERR and closed.
            conn.publish("orders.created", new byte[16], WAIT, UNIT);
            conn.close(WAIT, UNIT);
        }
    }

    @Test
    void aSubjectThisClientWillNotSendIsRefused() throws Exception {
        try (Scripted server = Scripted.start(); Connection conn = connected(server)) {
            for (String subject : List.of("", "a..b", "orders.*", "orders.>.created")) {
                NatsException e = assertThrows(NatsException.class,
                        () -> conn.publish(subject, bytes("x"), WAIT, UNIT), subject);
                assertEquals("InvalidSubject", e.kind(), subject);
            }
            assertEquals("InvalidSubject", assertThrows(NatsException.class,
                    () -> conn.subscribe("orders.>.created", WAIT, UNIT)).kind());
            assertThrows(IllegalArgumentException.class, () -> conn.publishAsync("a\0b", bytes("x")));
            assertThrows(NullPointerException.class, () -> conn.publishAsync(null, bytes("x")));
            conn.close(WAIT, UNIT);
        }
    }

    @Test
    void aConnectionOptionReachesTheConnectLine() throws Exception {
        try (Scripted server = Scripted.start(); Connection conn = connected(server,
                ConnectOptions.builder().name("java").echo(false).verbose(false).build())) {
            conn.flush(WAIT, UNIT);
            conn.close(WAIT, UNIT);
            assertEquals("java", server.connect().get("name"));
            assertEquals(Boolean.FALSE, server.connect().get("echo"));
        }
    }

    @Test
    void aLaterInfoCarriesTheLameDuckNotice() throws Exception {
        try (Scripted server = Scripted.start(); Connection conn = connected(server)) {
            assertFalse(conn.isLameDuck());
            CompletableFuture<Boolean> notified = conn.lameDuckNoticeAsync();
            // An asynchronous INFO, which is how a draining server says so. It
            // mentions nothing else, and nothing else changes: a topology
            // notice that omitted `headers` must not revoke header support.
            server.sendInfo("\"ldm\":true");
            assertTrue(Waits.within("the lame duck notice", notified));
            assertTrue(conn.isLameDuck());
            assertTrue(conn.headersSupported());
            assertEquals(1048576, conn.maxPayload());
            assertTrue(conn.info().lameDuck());
            conn.close(WAIT, UNIT);
        }
    }

    @Test
    void aBadWindowIsAConfigurationError() throws Exception {
        try (Scripted server = Scripted.start(); Connection conn = connected(server)) {
            assertEquals("Configuration", assertThrows(NatsException.class,
                    () -> conn.requestAsync("service.echo", new byte[0], -1, TimeUnit.SECONDS)).kind());
            assertEquals("Configuration", assertThrows(NatsException.class,
                    () -> conn.requestManyAsync("service.echo", new byte[0], 2, -1, TimeUnit.SECONDS)).kind());
            assertThrows(NullPointerException.class, () -> conn.requestAsync("service.echo", new byte[0], 1, null));
            Subscription quiet = conn.subscribe("orders.>", WAIT, UNIT);
            assertEquals("Configuration",
                    assertThrows(NatsException.class, () -> quiet.next(-1, TimeUnit.SECONDS)).kind());
            conn.close(WAIT, UNIT);
        }
    }

    @Test
    void anUnboundedQueueIsAConfigurationError() throws Exception {
        try (Scripted server = Scripted.start(); Connection conn = connected(server)) {
            assertEquals("Configuration", assertThrows(NatsException.class,
                    () -> conn.requestManyAsync("service.echo", new byte[0], 1L << 62, 100, TimeUnit.MILLISECONDS))
                    .kind());
            conn.close(WAIT, UNIT);
        }
    }

    // ---- the reactor ----

    @Test
    void aSecondConnectionCanShareTheFirstOnesReactor() throws Exception {
        try (Scripted server = Scripted.start(); Scripted other = Scripted.start()) {
            Connection first = connected(server);
            Connection second = Connection.connectSharing(first, "127.0.0.1", other.port, null, WAIT, UNIT);
            Subscription subscription = second.subscribe("orders.>", WAIT, UNIT);
            second.publish("orders.a", bytes("shared"), WAIT, UNIT);
            assertEquals("shared", payloadOf(subscription.next(WAIT, UNIT)));
            second.close(WAIT, UNIT);
            first.close(WAIT, UNIT);
            // A shared reactor has the threads it was made with.
            ConnectOptions threads = ConnectOptions.builder().workerThreads(2).build();
            assertEquals("Configuration", assertThrows(NatsException.class,
                    () -> Connection.connectSharingAsync(first, "127.0.0.1", other.port, threads)).kind());
            // Released, the reactor is gone with its last connection.
            subscription.close();
            second.close();
            first.close();
            assertEquals("Closed", assertThrows(NatsException.class,
                    () -> Connection.connectSharingAsync(first, "127.0.0.1", other.port, null)).kind());
        }
    }

    // ---- the end of a connection ----

    @Test
    void theConnectionEndsWhenTheServerGoesAway() throws Exception {
        Scripted server = Scripted.start();
        try (Connection conn = connected(server)) {
            CompletableFuture<State> ending = conn.closedAsync();
            server.close();
            State state = Waits.within("the end of the connection", ending);
            assertFalse(state.isUsable());
            assertTrue(state.kind() == State.Kind.CLOSED || state.kind() == State.Kind.FAILED, state.toString());
            // Nothing further can be sent on it, and saying so is not a hang.
            assertThrows(NatsException.class, () -> conn.publish("orders.a", bytes("late"), WAIT, UNIT));
        }
    }

    @Test
    void aFailedConnectionKeepsTheReasonInItsState() throws Exception {
        try (Scripted server = Scripted.start(); Connection conn = connected(server)) {
            CompletableFuture<State> ending = conn.closedAsync();
            conn.flush(WAIT, UNIT);
            server.send("-ERR 'Authorization Violation'\r\n");
            State state = Waits.within("the failure", ending);
            assertEquals(State.Kind.FAILED, state.kind());
            assertNotNull(state.why());
            assertFalse(state.isUsable());
            assertEquals(state.why(), conn.state().why());
            assertTrue(state.toString().startsWith("State(failed: "), state.toString());
        }
    }

    @Test
    void closingTwiceIsNotAFailure() throws Exception {
        try (Scripted server = Scripted.start(); Connection conn = connected(server)) {
            conn.close(WAIT, UNIT);
            conn.close(WAIT, UNIT);
            assertEquals(State.Kind.CLOSED, conn.state().kind());
            assertThrows(NatsException.class, () -> conn.publish("orders.a", bytes("late"), WAIT, UNIT));
        }
    }

    // ---- what the connection reads off the server, and how long things live ----

    @Test
    void infoIsASnapshotOfEveryFieldTheServerSent() throws Exception {
        try (Scripted full = Scripted.start("host", "\"0.0.0.0\"", "port", "4222", "auth_required", "true",
                "tls_available", "true", "connect_urls", "[\"10.0.0.2:4222\",\"10.0.0.3:4222\"]");
                Connection conn = connected(full, ConnectOptions.builder().token("t").build())) {
            RemoteInfo info = conn.info();
            assertEquals(List.of("SCRIPTED", "scripted", "2.14.0"),
                    List.of(info.serverId(), info.serverName(), info.version()));
            assertEquals(1, info.proto());
            assertEquals("0.0.0.0", info.host());
            assertEquals(OptionalLong.of(4222), info.port());
            assertEquals(1048576, info.maxPayload());
            assertTrue(info.headers());
            assertTrue(info.authRequired());
            assertTrue(info.tlsAvailable());
            assertFalse(info.tlsRequired());
            assertFalse(info.tlsVerify());
            assertNull(info.nonce());
            assertEquals(List.of("10.0.0.2:4222", "10.0.0.3:4222"), info.connectUrls());
            assertFalse(info.lameDuck());
            // A later INFO merges into it: the snapshot taken before does not move.
            full.sendInfo("\"connect_urls\":[\"10.0.0.4:4222\"]");
            conn.flush(WAIT, UNIT);
            assertEquals(List.of("10.0.0.2:4222", "10.0.0.3:4222"), info.connectUrls());
            assertEquals(List.of("10.0.0.4:4222"), conn.info().connectUrls());
            assertThrows(UnsupportedOperationException.class, () -> info.connectUrls().add("x"));
            conn.close(WAIT, UNIT);
        }
    }

    @Test
    void aSubscriptionOutlivesTheCallersConnectionObject() throws Exception {
        try (Scripted server = Scripted.start()) {
            Subscription orders = subscribedAndForgotten(server);
            System.gc();
            server.sendMsg("orders.a", orders.sid(), bytes("still here"));
            assertEquals("still here", payloadOf(orders.next(WAIT, UNIT)));
            orders.close();
        }
    }

    private static Subscription subscribedAndForgotten(Scripted server) throws InterruptedException {
        return connected(server).subscribe("orders.>", WAIT, UNIT);
    }

    @Test
    void messageBytesAreOneArrayPerMessage() throws Exception {
        try (Scripted server = Scripted.start(); Connection conn = connected(server)) {
            Subscription orders = conn.subscribe("orders.created", WAIT, UNIT);
            conn.publish("orders.created", bytes("one"), WAIT, UNIT);
            Message message = orders.next(WAIT, UNIT);
            assertSame(message.payload(), message.payload());
            assertSame(message.subject(), message.subject());
            assertEquals("one", payloadOf(message));
            conn.close(WAIT, UNIT);
        }
    }

    @Test
    void emptyBytesArriveAsEmptyBytes() throws Exception {
        try (Scripted server = Scripted.start(); Connection conn = connected(server)) {
            Subscription orders = conn.subscribe("orders.created", WAIT, UNIT);
            conn.publish("orders.created", new byte[0], WAIT, UNIT);
            Message message = orders.next(WAIT, UNIT);
            assertNotNull(message.payload());
            assertEquals(0, message.payload().length);
            conn.close(WAIT, UNIT);
            List<String> lines = server.renderedUntil("PUB");
            assertEquals("PUB orders.created - ", lines.get(lines.size() - 1));
        }
    }

    @Test
    void aPublishWithAReplySubjectCarriesIt() throws Exception {
        try (Scripted server = Scripted.start(); Connection conn = connected(server)) {
            Subscription listening = conn.subscribe("service.echo", WAIT, UNIT);
            conn.publishWith("service.echo", "replies.here", null, bytes("ask"), WAIT, UNIT);
            Message message = listening.next(WAIT, UNIT);
            assertArrayEquals(bytes("replies.here"), message.replyTo());
            assertEquals("replies.here", message.replyToStr());
            assertEquals("ask", payloadOf(message));
            conn.close(WAIT, UNIT);
        }
    }

    @Test
    void aSubjectThatIsNotUtf8ReadsBackUnchanged() throws Exception {
        try (Scripted server = Scripted.start(); Connection conn = connected(server)) {
            Subscription orders = conn.subscribe("orders.>", WAIT, UNIT);
            byte[] subject = {'o', 'r', 'd', 'e', 'r', 's', '.', (byte) 0xff};
            server.send(Scripted.concat("MSG ".getBytes(UTF_8), subject, (" " + orders.sid() + " 1\r\nx\r\n")
                    .getBytes(UTF_8)));
            Message message = orders.next(WAIT, UNIT);
            assertArrayEquals(subject, message.subject());
            // A decode that cannot fail is a decode that lies.
            assertNull(message.subjectStr());
            assertEquals("x", payloadOf(message));
            conn.close(WAIT, UNIT);
        }
    }

    @Test
    void theBlockingAndTheFutureFormsAgree() throws Exception {
        // The Python package's two surfaces agree because both call the same
        // library; here each waiting method has both forms over one
        // operation, and the same three outcomes of a request reach both.
        try (Scripted server = Scripted.start()) {
            server.respondTo("service.echo", bytes("pong"));
            try (Connection conn = Waits.within("the connect", Nats.connectAsync("127.0.0.1", server.port))) {
                NatsException blocking = assertThrows(NatsException.class, () -> conn.request("nobody.listening",
                        bytes("?"), Scripted.PATIENT, Scripted.PATIENT_UNIT));
                NatsException awaited = assertThrows(NatsException.class, () -> Waits.within("the 503", conn
                        .requestAsync("nobody.listening", bytes("?"), Scripted.PATIENT, Scripted.PATIENT_UNIT)));
                assertEquals(blocking.kind(), awaited.kind());
                Message one = conn.request("service.echo", bytes("ping"), Scripted.PATIENT, Scripted.PATIENT_UNIT);
                Message two = Waits.within("the reply", conn.requestAsync("service.echo", bytes("ping"),
                        Scripted.PATIENT, Scripted.PATIENT_UNIT));
                assertInstanceOf(Message.class, one);
                assertEquals(payloadOf(one), payloadOf(two));
                assertEquals(one.status(), two.status());
                Waits.within("the close", conn.closeAsync());
            }
        }
    }
}
