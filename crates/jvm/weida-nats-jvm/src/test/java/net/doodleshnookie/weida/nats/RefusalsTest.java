package net.doodleshnookie.weida.nats;

import static java.nio.charset.StandardCharsets.UTF_8;
import static net.doodleshnookie.weida.testing.Waits.UNIT;
import static net.doodleshnookie.weida.testing.Waits.WAIT;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/**
 * What the server refuses after the call returned: the connection's
 * refusals, the refusal that ends a subscription, and what a full queue
 * drops. The Python package's tests/integration/test_refusals.py, the
 * JavaScript package's refusals.test.js.
 *
 * <p>Publishing succeeds when the operation was queued for the driver, and
 * nothing more, so an {@code -ERR} that leaves the connection alone arrives
 * later and elsewhere: on a reader made by {@code refusals()}, and on the
 * subscription it ended.
 */
@Tag("io")
class RefusalsTest {
    static final String PUBLISH_DENIED = "-ERR 'Permissions Violation for Publish to \"secret.x\"'\r\n";
    static final String SUBSCRIBE_DENIED =
            "-ERR 'Permissions Violation for Subscription to \"secret.>\" (sid \"1\")'\r\n";

    static Connection connected(Scripted server, ConnectOptions options) throws InterruptedException {
        return Nats.connect("127.0.0.1", server.port, options, WAIT, UNIT);
    }

    @Test
    void aRefusedPublishArrivesOnTheReader() throws Exception {
        try (Scripted server = Scripted.start(); Connection conn = connected(server, null)) {
            Refusals refusals = conn.refusals();
            assertNull(refusals.tryNext());
            conn.publish("secret.x", "nope".getBytes(UTF_8), WAIT, UNIT);
            server.send(PUBLISH_DENIED);
            Refusal refusal = refusals.next(WAIT, UNIT);
            assertEquals(RefusalKind.PERMISSION_VIOLATION, refusal.kind());
            assertEquals("secret.x", refusal.subject());
            assertTrue(refusal.reason().startsWith("Permissions Violation for Publish"), refusal.reason());
            assertTrue(refusal.toString().contains("secret.x"), refusal.toString());
            // The connection is left alone: nothing ended.
            assertTrue(conn.state().isUsable());
            conn.close(WAIT, UNIT);
        }
    }

    @Test
    void anInvalidSubjectNamesNoSubject() throws Exception {
        try (Scripted server = Scripted.start(); Connection conn = connected(server, null)) {
            Refusals refusals = conn.refusals();
            server.send("-ERR 'Invalid Subject'\r\n");
            Refusal refusal = refusals.next(WAIT, UNIT);
            assertEquals(RefusalKind.INVALID_SUBJECT, refusal.kind());
            assertNull(refusal.subject());
            conn.close(WAIT, UNIT);
        }
    }

    @Test
    void theSubscriptionLimitIsItsOwnKind() throws Exception {
        try (Scripted server = Scripted.start(); Connection conn = connected(server, null)) {
            Refusals refusals = conn.refusals();
            server.send("-ERR 'Maximum Subscriptions Exceeded'\r\n");
            assertEquals(RefusalKind.SUBSCRIPTION_LIMIT, refusals.next(WAIT, UNIT).kind());
            conn.close(WAIT, UNIT);
        }
    }

    @Test
    void theReaderIsAnIterationThatEndsWithTheConnection() throws Exception {
        try (Scripted server = Scripted.start(); Connection conn = connected(server, null)) {
            Refusals refusals = conn.refusals();
            server.send(PUBLISH_DENIED);
            List<RefusalKind> seen = new ArrayList<>();
            for (Refusal refusal : refusals) {
                seen.add(refusal.kind());
                conn.close(WAIT, UNIT);
            }
            assertEquals(List.of(RefusalKind.PERMISSION_VIOLATION), seen);
        }
    }

    @Test
    void theReaderWaitsWithATimeoutAndEndsWithTheConnection() throws Exception {
        try (Scripted server = Scripted.start(); Connection conn = connected(server, null)) {
            Refusals refusals = conn.refusals();
            assertNull(refusals.tryNext());
            NatsException e = assertThrows(NatsException.class, () -> refusals.next(100, TimeUnit.MILLISECONDS));
            assertEquals("RequestTimeout", e.kind());
            server.send(PUBLISH_DENIED);
            assertEquals("secret.x", refusals.next(WAIT, UNIT).subject());
            conn.close(WAIT, UNIT);
            assertNull(refusals.next(WAIT, UNIT));
        }
    }

    @Test
    void aRefusalThatEndsASubscriptionIsOnTheSubscription() throws Exception {
        try (Scripted server = Scripted.start(); Connection conn = connected(server, null)) {
            Refusals refusals = conn.refusals();
            Subscription secret = conn.subscribe("secret.>", WAIT, UNIT);
            assertEquals(1, secret.sid());
            assertNull(secret.refusal());
            server.send(SUBSCRIBE_DENIED);

            // The subscription ended, and says why.
            assertNull(secret.next(WAIT, UNIT));
            Refusal refusal = secret.refusal();
            assertEquals(RefusalKind.PERMISSION_VIOLATION, refusal.kind());
            assertEquals("secret.>", refusal.subject());
            // The connection's reader saw it too.
            assertEquals("secret.>", refusals.next(WAIT, UNIT).subject());
            conn.close(WAIT, UNIT);
        }
    }

    @Test
    void aReaderThatFallsBehindCountsWhatItLost() throws Exception {
        try (Scripted server = Scripted.start();
                Connection conn = connected(server, ConnectOptions.builder().refusalQueue(1).build())) {
            Refusals refusals = conn.refusals();
            assertEquals(0, refusals.lost());
            for (int i = 0; i < 3; i++) {
                server.send(PUBLISH_DENIED);
            }
            conn.flush(WAIT, UNIT);
            assertEquals("secret.x", refusals.next(WAIT, UNIT).subject());
            assertEquals(2, refusals.lost());
            conn.close(WAIT, UNIT);
        }
    }

    @Test
    void aFullQueueDropsACopyAndCountsIt() throws Exception {
        try (Scripted server = Scripted.start();
                Connection conn = connected(server, ConnectOptions.builder().subscriptionQueue(1).build())) {
            Subscription orders = conn.subscribe("orders.>", WAIT, UNIT);
            assertEquals(0, orders.dropped());
            for (int i = 0; i < 3; i++) {
                server.sendMsg("orders.a", orders.sid(), String.valueOf(i).getBytes(UTF_8));
            }
            conn.flush(WAIT, UNIT);
            // Core NATS is at-most-once: the first copy fit, the others are gone.
            assertEquals(2, orders.dropped());
            assertEquals("0", new String(orders.next(WAIT, UNIT).payload(), UTF_8));
            assertNull(orders.tryNext());
            conn.close(WAIT, UNIT);
        }
    }
}
