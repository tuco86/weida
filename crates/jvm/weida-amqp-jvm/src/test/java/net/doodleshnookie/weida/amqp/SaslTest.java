package net.doodleshnookie.weida.amqp;

import static net.doodleshnookie.weida.amqp.Scripted.connected;
import static net.doodleshnookie.weida.amqp.Scripted.utf8;
import static net.doodleshnookie.weida.testing.Waits.UNIT;
import static net.doodleshnookie.weida.testing.Waits.WAIT;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/**
 * The SASL layer (Part 5 section 5.3) against a scripted peer that offers
 * one mechanism and reports what the client sent (the Python package's
 * tests/integration/test_sasl.py, the JavaScript package's
 * test/integration/sasl.test.js). EXTERNAL, which needs TLS to mean
 * anything, is in {@link TlsTest}.
 */
@Tag("io")
class SaslTest {
    static Peer serving(String mechanism, List<List<Object>> seen) throws Exception {
        return Peer.start(p -> {
            seen.add(p.sasl(mechanism));
            p.handshake();
            p.expectClose();
        });
    }

    @Test
    void plainSendsTheUserAndThePassword() throws Exception {
        List<List<Object>> seen = Collections.synchronizedList(new ArrayList<>());
        try (Peer server = serving("PLAIN", seen)) {
            try (Connection connection = connected(server, ConnectOptions.builder().containerId("test")
                    .saslUser("guest").saslPassword("s3cret").build())) {
                assertEquals("PLAIN", connection.options().saslMechanism());
                assertEquals("guest", connection.options().saslUser());
                connection.close(WAIT, UNIT);
            }
            assertEquals(List.of(), server.failures);
        }
        assertEquals("PLAIN", seen.get(0).get(0));
        assertArrayEquals(utf8("\0guest\0s3cret"), (byte[]) seen.get(0).get(1));
    }

    @Test
    void anonymousSendsNoCredentials() throws Exception {
        List<List<Object>> seen = Collections.synchronizedList(new ArrayList<>());
        try (Peer server = serving("ANONYMOUS", seen)) {
            try (Connection connection = connected(server,
                    ConnectOptions.builder().containerId("test").saslAnonymous(true).build())) {
                assertEquals("ANONYMOUS", connection.options().saslMechanism());
                connection.close(WAIT, UNIT);
            }
            assertEquals(List.of(), server.failures);
        }
        assertEquals("ANONYMOUS", seen.get(0).get(0));
    }

    @Test
    void aPeerThatOffersAnotherMechanismIsANamedFailure() throws Exception {
        try (Peer server = serving("SCRAM-SHA-256", Collections.synchronizedList(new ArrayList<>()))) {
            AmqpException e = assertThrows(AmqpException.class, () -> connected(server, ConnectOptions.builder()
                    .containerId("test").saslUser("guest").saslPassword("x").build()));
            assertEquals("NoSharedSaslMechanism", e.kind());
        }
    }
}
