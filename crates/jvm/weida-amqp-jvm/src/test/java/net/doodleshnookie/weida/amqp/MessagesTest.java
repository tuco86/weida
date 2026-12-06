package net.doodleshnookie.weida.amqp;

import static java.util.concurrent.TimeUnit.SECONDS;
import static net.doodleshnookie.weida.amqp.Scripted.attached;
import static net.doodleshnookie.weida.amqp.Scripted.connected;
import static net.doodleshnookie.weida.amqp.Scripted.text;
import static net.doodleshnookie.weida.amqp.Scripted.utf8;
import static net.doodleshnookie.weida.testing.Waits.UNIT;
import static net.doodleshnookie.weida.testing.Waits.WAIT;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/**
 * What a send puts on the wire and what a delivery makes of what arrives,
 * against the scripted peer: the sections of a message written by this
 * package and read by the library's decoder, and the sections a peer wrote
 * by hand read by this package (the Python package's
 * tests/integration/test_messages.py, the JavaScript package's
 * test/integration/messages.test.js).
 */
@Tag("io")
class MessagesTest {
    /** A peer that grants two credits, hands over the first transfer's payload and accepts it. */
    static Peer aReceiverThatHandsOverTheTransfer(List<byte[]> received) throws Exception {
        return Peer.start(p -> {
            p.handshake();
            p.answerBegin();
            p.answerAttach(false);
            p.grantCredit(2);
            received.add(p.readTransfer());
            p.settle(Peer.ACCEPTED);
            p.expectClose();
        });
    }

    @Test
    void everyFieldOfASendReachesTheWire() throws Exception {
        List<byte[]> received = Collections.synchronizedList(new ArrayList<>());
        try (Peer server = aReceiverThatHandsOverTheTransfer(received)) {
            try (Scripted.Attached a = attached(server, Role.SENDER, "orders", "/queues/orders")) {
                Message message = Message.data(utf8("payload")).durable(true).priority(6).subject("order")
                        .messageId("m-1").correlationId(5L).replyTo("/queues/replies").to("/queues/orders")
                        .contentType("application/octet-stream").groupId("g").groupSequence(1)
                        .applicationProperty("tenant", "a").applicationProperty("retries", 2L)
                        .messageAnnotations(Map.of("x-opt-route", "eu")).build();
                assertEquals("accepted", a.link.send(message, WAIT, UNIT).name());
            }
            assertEquals(List.of(), server.failures);
        }
        Sections read = Sections.decode(received.get(0));
        assertEquals("payload", text(read.body()));
        assertTrue(read.header().durable());
        assertEquals(6, read.header().priority());
        assertEquals("order", read.properties().subject());
        assertEquals("m-1", read.properties().messageId());
        assertEquals(5L, read.properties().correlationId());
        assertEquals("/queues/replies", read.properties().replyTo());
        assertEquals("/queues/orders", read.properties().to());
        assertEquals("g", read.properties().groupId());
        assertEquals(1L, read.properties().groupSequence());
        assertEquals(Map.of("tenant", "a", "retries", 2L), read.applicationProperties());
        assertEquals(Map.of("x-opt-route", "eu"), read.messageAnnotations());
    }

    @Test
    void aMessageBuiltOnceIsSentAsItIs() throws Exception {
        List<byte[]> received = Collections.synchronizedList(new ArrayList<>());
        Message message = Message.text("text").subject("s").build();
        try (Peer server = aReceiverThatHandsOverTheTransfer(received)) {
            try (Scripted.Attached a = attached(server, Role.SENDER, "orders", "/queues/orders")) {
                assertEquals("accepted", a.link.send(message, WAIT, UNIT).name());
            }
            assertEquals(List.of(), server.failures);
        }
        Sections read = Sections.decode(received.get(0));
        assertEquals("text", read.body());
        assertEquals("s", read.properties().subject());
        assertArrayEquals(message.encode(), received.get(0), "the octets the message encodes to");
    }

    @Test
    void aRefusedMessageLeavesTheLinkAsItWas() throws Exception {
        try (Peer server = aReceiverThatHandsOverTheTransfer(Collections.synchronizedList(new ArrayList<>()))) {
            try (Scripted.Attached a = attached(server, Role.SENDER, "orders", "/queues/orders")) {
                // Refused where it is built, before anything reaches the link.
                assertThrows(IllegalArgumentException.class, () -> Message.data(utf8("x")).subject("nul\0"));
                assertThrows(IllegalArgumentException.class, () -> Message.value(new Object()));
                assertEquals("accepted", a.link.send(utf8("fine"), WAIT, UNIT).name());
            }
            assertEquals(List.of(), server.failures);
        }
    }

    @Test
    void sendNowaitReturnsTheDeliveryAndSettledWaitsForItsOutcome() throws Exception {
        try (Peer server = aReceiverThatHandsOverTheTransfer(Collections.synchronizedList(new ArrayList<>()))) {
            try (Scripted.Attached a = attached(server, Role.SENDER, "orders", "/queues/orders")) {
                Sent sent = a.link.sendNowait(new Message(utf8("x")), WAIT, UNIT);
                assertEquals(0, sent.deliveryId());
                assertEquals(1, sent.frames());
                assertTrue(sent.deliveryTag().length > 0);
                assertEquals("accepted", a.link.settled(sent.deliveryId(), WAIT, UNIT).name());
                assertEquals(List.of(), a.link.unsettled());
                // A delivery this end no longer holds has no outcome to wait for.
                AmqpException e = assertThrows(AmqpException.class,
                        () -> a.link.settled(sent.deliveryId(), WAIT, UNIT));
                assertEquals("Configuration", e.kind());
            }
            assertEquals(List.of(), server.failures);
        }
    }

    @Test
    void anEncodedMessageIsSentAsItsOctets() throws Exception {
        List<byte[]> received = Collections.synchronizedList(new ArrayList<>());
        byte[] octets = Message.data(utf8("forwarded")).subject("as it was").build().encode();
        try (Peer server = aReceiverThatHandsOverTheTransfer(received)) {
            try (Scripted.Attached a = attached(server, Role.SENDER, "orders", "/queues/orders")) {
                assertEquals("accepted", a.link.sendPayload(octets, WAIT, UNIT).name());
            }
            assertEquals(List.of(), server.failures);
        }
        assertArrayEquals(octets, received.get(0));
    }

    @Test
    void aSenderInSettledModeHasNoOutcomeToWaitFor() throws Exception {
        try (Peer server = Peer.start(p -> {
            p.handshake();
            p.answerBegin();
            p.answerAttach(false);
            p.grantCredit(1);
            p.readTransfer();
            p.expectClose();
        })) {
            // The scripted peer answers "mixed", under which a sender may
            // settle on send; asking for "settled" is what makes this send
            // settle as it goes.
            AttachOptions options = AttachOptions.builder().sndSettleMode(SenderSettleMode.SETTLED).build();
            try (Scripted.Attached a = attached(server, Role.SENDER, "orders", "/queues/orders", options)) {
                assertNull(a.link.send(utf8("fire and forget"), WAIT, UNIT));
            }
            assertEquals(List.of(), server.failures);
        }
    }

    static byte[] headerSection(boolean durable) {
        return Peer.described(0x70, Peer.bool(durable));
    }

    static byte[] propertiesSection(String messageId, String subject) {
        return Peer.described(0x73, Peer.string(messageId), Peer.NULL, Peer.NULL, Peer.string(subject));
    }

    static byte[] applicationPropertiesSection() {
        byte[] entries = Peer.concat(Peer.string("tenant"), Peer.string("a"), Peer.string("retries"), Peer.uint(3));
        return Peer.concat(Peer.bytes(0x00, 0x53, 0x74, 0xc1, entries.length + 1, 4), entries);
    }

    static byte[] annotationsSection(int code, String symbol, String value) {
        byte[] entries = Peer.concat(Peer.symbol(symbol), Peer.string(value));
        return Peer.concat(Peer.bytes(0x00, 0x53, code, 0xc1, entries.length + 1, 2), entries);
    }

    @Test
    void theSectionsAPeerWroteAreReadOnceAndKept() throws Exception {
        byte[] bare = Peer.concat(propertiesSection("id-7", "greeting"), applicationPropertiesSection(),
                Peer.dataSection(utf8("first ")), Peer.dataSection(utf8("second")));
        byte[] payload = Peer.concat(headerSection(true), annotationsSection(0x71, "x-opt-hop", "one"),
                annotationsSection(0x72, "x-opt-msg", "two"), bare);
        try (Peer server = Peer.start(p -> {
            p.handshake();
            p.answerBegin();
            p.answerAttach(true);
            p.expect(Peer.FLOW);
            p.sendTransfer(payload, true);
            p.expectClose();
        })) {
            try (Scripted.Attached a = attached(server, Role.RECEIVER, "invoices", "/queues/invoices")) {
                a.link.grantCredit(1, WAIT, UNIT);
                Delivery delivery = a.link.nextDelivery(WAIT, UNIT);
                assertArrayEquals(payload, delivery.payload());
                assertEquals("first second", text(delivery.body()), "data sections are joined");
                assertTrue(delivery.header().durable());
                assertEquals(Map.of("messageId", "id-7", "subject", "greeting"), delivery.properties().asMap());
                assertEquals(Map.of("tenant", "a", "retries", 3L), delivery.applicationProperties());
                assertEquals(Map.of("x-opt-hop", "one"), delivery.deliveryAnnotations());
                // A symbol key is its text.
                assertEquals("two", delivery.messageAnnotations().get("x-opt-msg"));
                assertNull(delivery.footer());
                assertSame(delivery.properties(), delivery.properties());
                assertSame(delivery.applicationProperties(), delivery.applicationProperties());
                assertSame(delivery.messageAnnotations(), delivery.messageAnnotations());
                // The bare message starts at the properties section.
                assertArrayEquals(bare, delivery.bareMessage(), "what a signature covers");
                assertArrayEquals(utf8("t-0"), delivery.deliveryTag());
                assertTrue(delivery.settled());
                assertEquals(0, delivery.messageFormat());
                assertEquals(0, delivery.handle());
            }
            assertEquals(List.of(), server.failures);
        }
    }

    @Test
    void aMessageThatDoesNotDecodeIsADecodeFailureAndStaysSettleable() throws Exception {
        try (Peer server = Peer.start(p -> {
            p.handshake();
            p.answerBegin();
            p.answerAttach(true);
            p.expect(Peer.FLOW);
            p.sendTransfer(Peer.bytes(0x00, 0x53, 0x75, 0xa0, 0xff), false); // a data section cut short
            p.expect(Peer.DISPOSITION);
            p.expectClose();
        })) {
            try (Scripted.Attached a = attached(server, Role.RECEIVER, "invoices", "/queues/invoices")) {
                a.link.grantCredit(1, WAIT, UNIT);
                Delivery delivery = a.link.nextDelivery(WAIT, UNIT);
                assertEquals("Decode", assertThrows(AmqpException.class, delivery::body).kind());
                // Not cached: the failure is thrown again.
                assertEquals("Decode", assertThrows(AmqpException.class, delivery::properties).kind());
                a.link.accept(delivery.deliveryId(), WAIT, UNIT);
            }
            assertEquals(List.of(), server.failures);
        }
    }

    @Test
    void theConnectionReportsWhatThePeerOpenedWith() throws Exception {
        try (Peer server = Peer.start(p -> {
            p.handshake();
            p.expectClose();
        })) {
            try (Connection connection = connected(server)) {
                RemoteOpen remote = connection.remote();
                assertEquals("scripted-peer", remote.containerId());
                assertEquals(65536, remote.maxFrameSize());
                assertEquals(15, remote.channelMax());
                assertEquals(OptionalLong.empty(), remote.idleTimeOutMillis());
                assertEquals(ConnectionState.OPEN, connection.state());
                assertTrue(connection.isUsable());
                connection.close(WAIT, UNIT);
                assertEquals("closed", connection.closed(WAIT, UNIT));
                assertEquals(ConnectionState.CLOSED, connection.state());
                assertTrue(!connection.isUsable());
            }
            assertEquals(List.of(), server.failures);
        }
    }

    @Test
    void theConnectionReadsBackTheOptionsItWasMadeWith() throws Exception {
        try (Peer server = Peer.start(p -> {
            p.handshake();
            p.expectClose();
        })) {
            ConnectOptions options = ConnectOptions.builder().hostname("broker.example").maxFrameSize(4096)
                    .channelMax(7).idleTimeOut(30, SECONDS).offeredCapabilities("a").desiredCapabilities("b")
                    .handshakeTimeout(5, SECONDS).closeBudget(2, SECONDS).writeTimeout(3, SECONDS)
                    .maxResolvedAddresses(2).build();
            try (Connection connection = connected(server, options)) {
                ConnectionSettings settings = connection.options();
                assertEquals("weida-amqp-jvm", settings.containerId(), "this package's default");
                assertEquals("broker.example", settings.hostname());
                assertEquals(4096, settings.maxFrameSize());
                assertEquals(7, settings.channelMax());
                assertEquals(OptionalLong.of(30_000), settings.idleTimeOutMillis());
                assertEquals(List.of("a"), settings.offeredCapabilities());
                assertEquals(List.of("b"), settings.desiredCapabilities());
                assertEquals(5000, settings.handshakeTimeoutMillis());
                assertEquals(2000, settings.closeBudgetMillis());
                assertEquals(3000, settings.writeTimeoutMillis());
                assertEquals(2, settings.maxResolvedAddresses());
                assertNull(settings.tlsMode());
                connection.close(WAIT, UNIT);
            }
            assertEquals(List.of(), server.failures);
        }
    }
}
