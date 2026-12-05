package net.doodleshnookie.weida.mqtt;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * A session before any connection: what it holds, and that it is the
 * caller's to close. The Python package's tests/unit/test_session.py.
 */
class SessionTest {
    @Test
    void aFreshSessionIsEmpty() {
        try (Session session = new Session("c")) {
            assertEquals("c", session.clientId());
            assertEquals(0, session.inFlight());
            assertEquals(0, session.awaitingPubrel());
            assertTrue(session.isEmpty());
            assertEquals(List.of(), session.subscriptions());
            assertEquals(List.of(), session.matching("a/b"));
        }
    }

    @Test
    void theLimitsComeFromTheOptions() {
        ConnectOptions options = ConnectOptions.builder("c").receiveMaximum(7).build();
        try (Session session = new Session("c", options)) {
            assertEquals(7, session.receiveMaximum());
            assertEquals(7, session.sendQuota(), "until a CONNACK declares the server's own");
        }
    }

    @Test
    void theDefaultsAreTheLibrarysLimits() {
        try (Session session = new Session("c", null)) {
            assertTrue(session.receiveMaximum() > 0);
            assertEquals(session.receiveMaximum(), session.sendQuota(), "nothing is in flight");
        }
    }

    @Test
    void aSessionCanBeCleared() {
        try (Session session = new Session("c")) {
            session.clear();
            assertTrue(session.isEmpty());
        }
    }

    @Test
    void aClosedSessionIsRefusedWithClosed() {
        Session session = new Session("c");
        session.close();
        MqttException e = assertThrows(MqttException.class, session::inFlight);
        assertEquals("Closed", e.kind());
        assertEquals(MqttException.Code.CLOSED, e.code());
        session.close();
    }

    @Test
    void aSessionIsAutoCloseable() {
        Session held;
        try (Session session = new Session("c")) {
            held = session;
            assertEquals("c", session.clientId());
        }
        assertEquals("Closed", assertThrows(MqttException.class, held::clientId).kind());
    }

    @Test
    void theClientIdentifierIsAString() {
        assertThrows(NullPointerException.class, () -> new Session(null));
        assertThrows(IllegalArgumentException.class, () -> new Session("a\0b"));
    }
}
