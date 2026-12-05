package net.doodleshnookie.weida.mqtt;

import static net.doodleshnookie.weida.testing.Waits.UNIT;
import static net.doodleshnookie.weida.testing.Waits.WAIT;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

import java.io.IOException;
import java.util.List;
import java.util.OptionalInt;
import java.util.OptionalLong;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;
import net.doodleshnookie.weida.testing.Waits;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/**
 * What an acknowledgement, a delivery and the CONNACK carry, read back from
 * a scripted broker, so every platform's job checks them with no broker
 * installed: the codes of a SUBACK and an UNSUBACK, the packet identifier of
 * a QoS 1 delivery and the server's Maximum Packet Size. Each is a value
 * the JNI glue reads through an out-pointer; read in the same argument list
 * as the call that writes it, gcc on x86-64 reads it before the call, which
 * the JavaScript wave's addons showed only on linux-amd64 (the JavaScript
 * package's test/integration/acks.test.js).
 */
@Tag("io")
class AcksTest {
    @Test
    void theCodesOfAnAcknowledgementAndTheIdentifiersOfADeliveryReachJava() throws Exception {
        CompletableFuture<Void> finished = new CompletableFuture<>();
        AtomicInteger puback = new AtomicInteger(-1);
        try (Peer server = Peer.start(link -> {
            try {
                link.read();
                // Maximum Packet Size (3.2.2.3.6), 4096.
                link.send(Peer.connack(false, 0, Peer.properties(Peer.property(0x27, Peer.bytes(0, 0, 0x10, 0)))));
                while (true) {
                    Peer.Packet p;
                    try {
                        p = link.read();
                    } catch (IOException gone) {
                        return;
                    }
                    if (p.kind == Peer.SUBSCRIBE) {
                        link.send(Peer.suback(p.u16(0), 1, 0x87));
                        link.send(Peer.publish("a/b", "one".getBytes(java.nio.charset.StandardCharsets.UTF_8), 1, 7));
                    } else if (p.kind == Peer.PUBACK) {
                        puback.set(p.u16(0));
                    } else if (p.kind == Peer.UNSUBSCRIBE) {
                        link.send(Peer.unsuback(p.u16(0), 0, 0x11));
                    }
                }
            } finally {
                finished.complete(null);
            }
        }); Context context = new Context();
                Connection connection = context.connect(server.address, ConnectOptions.builder("acks-1").build(),
                        WAIT, UNIT)) {
            Client client = connection.client();
            assertEquals(OptionalLong.of(4096), client.server().maximumPacketSize());
            List<Integer> granted = client.subscribe(List.of(new Subscription("a/+", 1), new Subscription("b", 1)),
                    WAIT, UNIT);
            assertEquals(List.of(1, 0x87), granted, "one code per filter, a refusal among them");
            Delivery delivery = connection.events().receive(WAIT, UNIT);
            assertEquals("a/b", delivery.topic());
            assertEquals(1, delivery.qos());
            assertEquals(OptionalInt.of(7), delivery.packetId());
            assertEquals(List.of(0, 0x11), client.unsubscribe(List.of("a/+", "b"), WAIT, UNIT));
            client.disconnect(WAIT, UNIT);
            assertNull(connection.events().receive(WAIT, UNIT));
            Waits.within("the peer to see the client go", finished);
            assertEquals(7, puback.get(), "the delivery was acknowledged with its identifier");
            assertEquals(List.of(), server.failures);
        }
    }
}
