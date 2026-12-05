package net.doodleshnookie.weida.mqtt;

import static java.nio.charset.StandardCharsets.UTF_8;
import static net.doodleshnookie.weida.testing.Waits.UNIT;
import static net.doodleshnookie.weida.testing.Waits.WAIT;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import net.doodleshnookie.weida.testing.Waits;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/**
 * A publish that is never acknowledged, and arguments refused before
 * anything starts. The scripted broker answers the CONNECT with a CONNACK
 * and then reads and ignores everything: it never acknowledges a PUBLISH,
 * which is the state a stalled publish is in. The Python package's
 * tests/integration/test_hardening.py (its cancelled receive is in
 * InteropTest, against the broker).
 */
@Tag("io")
class HardeningTest {
    static Peer scripted() throws IOException {
        return Peer.start(link -> {
            link.read();
            link.send(Peer.connack());
            link.drain();
        });
    }

    @Test
    void gettersAndDisconnectDoNotWaitForAStalledPublish() throws Exception {
        try (Peer server = scripted(); Context context = new Context();
                Connection connection = context.connect(server.address, ConnectOptions.builder("blocked-1").build(),
                        WAIT, UNIT)) {
            Client client = connection.client();
            CompletableFuture<Completion> stalled = client.publishAsync(
                    Message.builder("t", "x".getBytes(UTF_8)).qos(1).build());
            // If a getter or the disconnect waited for the stalled publish
            // this would hang, and the CI job's budget is the guard.
            assertEquals("blocked-1", client.clientId());
            assertTrue(client.toString().contains("blocked-1"), client.toString());
            assertFalse(client.sessionPresent());
            assertFalse(client.isEncrypted());
            assertEquals("blocked-1", client.session().clientId());
            client.disconnect(WAIT, UNIT);
            assertThrows(MqttException.class, () -> Waits.within("the publish the disconnect ends", stalled));
            assertNull(connection.events().receive(WAIT, UNIT));
            client.session().close();
        }
    }

    @Test
    void badArgumentsAreRefusedBeforeAnythingStarts() throws Exception {
        try (Peer server = scripted(); Context context = new Context();
                Connection connection = context.connect(server.address, ConnectOptions.builder("seconds-1").build(),
                        WAIT, UNIT)) {
            Client client = connection.client();
            assertThrows(IllegalArgumentException.class,
                    () -> client.disconnectAsync(Mqtt.NORMAL_DISCONNECTION, -1, TimeUnit.SECONDS));
            assertThrows(NullPointerException.class,
                    () -> client.disconnectAsync(Mqtt.NORMAL_DISCONNECTION, 1, null));
            IllegalArgumentException code = assertThrows(IllegalArgumentException.class,
                    () -> client.disconnectAsync(0x05));
            assertTrue(code.getMessage().contains("0x05 is not a DISCONNECT reason code"), code.getMessage());
            assertThrows(NullPointerException.class, () -> client.publishAsync(null));
            assertThrows(NullPointerException.class, () -> client.subscribeAsync(java.util.Arrays.asList(
                    (Subscription) null)));
            assertThrows(IllegalArgumentException.class, () -> client.subscribeAsync(List.of(), -1));
            assertThrows(IllegalArgumentException.class, () -> client.unsubscribeAsync(List.of("a\0b")));
            // Still connected: nothing was started.
            client.disconnect(WAIT, UNIT);
        }
    }
}
