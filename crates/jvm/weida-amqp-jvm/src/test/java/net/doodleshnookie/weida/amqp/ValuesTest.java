package net.doodleshnookie.weida.amqp;

import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static net.doodleshnookie.weida.amqp.Scripted.contains;
import static net.doodleshnookie.weida.amqp.Scripted.text;
import static net.doodleshnookie.weida.amqp.Scripted.utf8;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.math.BigInteger;
import java.util.Arrays;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;

/**
 * The values that cross the boundary, built and read back through the C
 * library in this process: a message encoded and decoded, a terminus
 * encoded and decoded, an outcome made and read. No socket is involved: the
 * library's builders are the ones a send would use, and a message's octets
 * are what a delivery's payload is. The Python package's
 * tests/unit/test_values.py, the JavaScript package's
 * test/unit/values.test.js.
 */
class ValuesTest {
    static Sections sections(Message message) {
        return Sections.decode(message.encode());
    }

    static void assertKind(String kind, Executable body) {
        assertEquals(kind, assertThrows(AmqpException.class, body).kind());
    }

    // ---- the message ----

    @Test
    void bytesAreOneDataSection() {
        Sections read = sections(new Message(utf8("an order")));
        assertEquals("an order", text(read.body()));
        assertNull(read.header());
        assertNull(read.properties());
    }

    @Test
    void aTextBodyIsAnAmqpValueString() {
        assertEquals("an order", sections(Message.text("an order").build()).body());
    }

    @Test
    void aValueBodyIsAnyValue() {
        assertEquals(List.of(1L, "two"), sections(Message.value(List.of(1L, "two")).build()).body());
        assertNull(sections(Message.value(null).build()).body(), "AMQP null");
    }

    @Test
    void durableIsAHeader() {
        Sections.Header header = sections(Message.data(utf8("x")).durable(true).build()).header();
        assertTrue(header.durable());
    }

    @Test
    void everyHeaderField() {
        Message message = Message.data(utf8("x")).priority(7).ttl(1500, MILLISECONDS).firstAcquirer(true)
                .deliveryCount(2).build();
        Map<String, Object> expected = new LinkedHashMap<>();
        expected.put("durable", false);
        expected.put("priority", 7);
        expected.put("ttlMs", 1500L);
        expected.put("firstAcquirer", true);
        expected.put("deliveryCount", 2L);
        assertEquals(expected, sections(message).header().asMap());
        assertEquals(OptionalLong.of(1500), sections(message).header().ttlMillis());
    }

    @Test
    void everyProperty() {
        Message message = Message.data(utf8("x")).messageId("m-1").correlationId(7L).userId(utf8("guest"))
                .to("/queues/in").subject("order").replyTo("/queues/out").contentType("text/plain")
                .contentEncoding("gzip").groupId("g").replyToGroupId("rg").groupSequence(3)
                .absoluteExpiryTime(2_000).creationTime(1_000).build();
        Sections.Properties read = sections(message).properties();
        assertEquals("m-1", read.messageId());
        assertEquals(7L, read.correlationId());
        assertArrayEquals(utf8("guest"), read.userId());
        assertEquals("/queues/in", read.to());
        assertEquals("order", read.subject());
        assertEquals("/queues/out", read.replyTo());
        assertEquals("text/plain", read.contentType());
        assertEquals("gzip", read.contentEncoding());
        assertEquals("g", read.groupId());
        assertEquals("rg", read.replyToGroupId());
        assertEquals(3L, read.groupSequence());
        assertEquals(2_000L, read.absoluteExpiryTime());
        assertEquals(1_000L, read.creationTime());
        assertEquals(13, read.asMap().size());
    }

    @Test
    void anIdentifierIsOneOfFourTypes() {
        UUID uuid = UUID.fromString("00000000-0000-0000-0000-000000001234");
        BigInteger greatest = BigInteger.ONE.shiftLeft(64).subtract(BigInteger.ONE);
        for (Object id : new Object[] {"s", 5L, greatest, uuid}) {
            assertEquals(id, sections(Message.data(new byte[0]).messageId(id).build()).properties().messageId());
        }
        assertArrayEquals(utf8("b"),
                (byte[]) sections(Message.data(new byte[0]).correlationId(utf8("b")).build()).properties()
                        .correlationId());
        assertThrows(IllegalArgumentException.class, () -> Message.data(new byte[0]).messageId(1.5));
        assertThrows(IllegalArgumentException.class, () -> Message.data(new byte[0]).correlationId(true));
        assertThrows(IllegalArgumentException.class, () -> Message.data(new byte[0]).correlationId(-1L));
        assertThrows(IllegalArgumentException.class,
                () -> Message.data(new byte[0]).correlationId(greatest.add(BigInteger.ONE)));
    }

    @Test
    void aTimeIsMillisecondsOrADate() {
        Date moment = new Date(1_767_323_045_000L);
        assertEquals(moment.getTime(),
                sections(Message.data(new byte[0]).creationTime(moment).build()).properties().creationTime());
        assertEquals(-5L,
                sections(Message.data(new byte[0]).absoluteExpiryTime(-5).build()).properties().absoluteExpiryTime(),
                "before the epoch");
    }

    @Test
    void applicationPropertiesKeepTheirOrderAndTypes() {
        Map<String, Object> properties = new LinkedHashMap<>();
        properties.put("none", null);
        properties.put("flag", true);
        properties.put("count", -3L);
        properties.put("big", BigInteger.ONE.shiftLeft(64).subtract(BigInteger.ONE));
        properties.put("ratio", 0.5);
        properties.put("text", "t");
        properties.put("sym", Symbol.of("s"));
        properties.put("bytes", utf8("b"));
        properties.put("id", UUID.fromString("00000000-0000-0000-0000-000000000009"));
        Map<String, Object> read = sections(Message.data(new byte[0]).applicationProperties(properties).build())
                .applicationProperties();
        assertEquals(List.copyOf(properties.keySet()), List.copyOf(read.keySet()));
        assertTrue(AmqpValue.same(properties, read), String.valueOf(read));
    }

    @Test
    void aPropertyTheSectionCannotHoldIsRefused() {
        // Part 3 section 3.2.5: simple values only; the library refuses a list.
        Message message = Message.data(new byte[0]).applicationProperty("k", List.of(1L)).build();
        assertThrows(AmqpException.class, message::encode);
        assertThrows(IllegalArgumentException.class, () -> Message.data(new byte[0]).applicationProperty("k\0", 1L));
    }

    @Test
    void annotationsAndTheFooterAreMapsWithSymbolKeys() {
        Message message = Message.data(new byte[0]).messageAnnotations(Map.of("x-opt-a", 1L))
                .deliveryAnnotations(Map.of("x-opt-b", "two")).footer(Map.of("x-opt-c", utf8("sig"))).build();
        Sections read = sections(message);
        assertEquals(Map.of("x-opt-a", 1L), read.messageAnnotations());
        assertEquals(Map.of("x-opt-b", "two"), read.deliveryAnnotations());
        assertArrayEquals(utf8("sig"), (byte[]) read.footer().get("x-opt-c"));
        // The keys went on the wire as symbols: the encoding says so.
        assertTrue(contains(message.encode(), Peer.concat(Peer.bytes(0xa3, 7), utf8("x-opt-a"))));
    }

    @Test
    void aMessageKeepsWhatItWasBuiltWith() {
        Message message = Message.data(utf8("x")).subject("s").build();
        assertEquals(Message.BodyKind.DATA, message.bodyKind());
        assertEquals("s", message.subject());
        assertEquals(Message.BodyKind.TEXT, Message.text("t").build().bodyKind());
        assertThrows(UnsupportedOperationException.class,
                () -> Message.data(utf8("x")).applicationProperty("k", 1L).build().applicationProperties().put("j", 2L));
    }

    @Test
    void theBareMessageIsTheOctetsAfterTheHeaderAndTheAnnotations() {
        Message message = Message.data(utf8("x")).durable(true).subject("s")
                .deliveryAnnotations(Map.of("x-opt", 1L)).build();
        byte[] octets = message.encode();
        byte[] bare = Sections.decode(octets).bareMessage();
        // The bare message starts with the properties section (0x73) and runs to the end.
        assertArrayEquals(Peer.bytes(0x00, 0x53, 0x73), Arrays.copyOf(bare, 3));
        assertArrayEquals(Arrays.copyOfRange(octets, octets.length - bare.length, octets.length), bare);
    }

    @Test
    void octetsThatAreNotAMessageAreADecodeFailure() {
        assertKind("Decode", () -> Sections.decode(Peer.bytes(0x00, 0x53, 0x75, 0xa0, 0xff)));
    }

    @Test
    void emptyBytesAreNotNone() {
        assertArrayEquals(new byte[0], (byte[]) sections(new Message(new byte[0])).body());
    }

    // ---- termini ----

    @Test
    void aSourceWithEverythingSet() {
        Described selector = new Described(Symbol.of("apache.org:selector-filter:string"), "color = 'red'");
        Source source = Source.builder("/queues/in").durable(Durability.UNSETTLED_STATE).expiryPolicy(ExpiryPolicy.NEVER)
                .timeoutSeconds(60).distributionMode(DistributionMode.COPY).filter(Map.of("selector", selector))
                .defaultOutcome(new Described(Symbol.of("amqp:released:list"), List.of()))
                .outcomes("amqp:accepted:list", "amqp:released:list").capabilities("queue").build();
        Source back = Source.decode(source.encode());
        assertEquals("/queues/in", back.address());
        assertEquals(Durability.UNSETTLED_STATE, back.durable());
        assertEquals(ExpiryPolicy.NEVER, back.expiryPolicy());
        assertEquals(OptionalLong.of(60), back.timeoutSeconds());
        assertEquals(DistributionMode.COPY, back.distributionMode());
        assertEquals(Map.of("selector", selector), back.filter());
        assertEquals(new Described(Symbol.of("amqp:released:list"), List.of()), back.defaultOutcome());
        assertEquals(List.of("amqp:accepted:list", "amqp:released:list"), back.outcomes());
        assertEquals(List.of("queue"), back.capabilities());
        assertFalse(back.dynamic());
        assertEquals(back, Source.decode(back.encode()), "a source read back encodes to itself");
    }

    @Test
    void aDynamicTarget() {
        Target target = Target.builder().dynamic(true).dynamicNodeProperties(Map.of("lifetime-policy", 1L))
                .capabilities("temporary-queue").build();
        Target back = Target.decode(target.encode());
        assertTrue(back.dynamic());
        assertNull(back.address());
        assertEquals(Map.of("lifetime-policy", 1L), back.dynamicNodeProperties());
        assertEquals(List.of("temporary-queue"), back.capabilities());
    }

    @Test
    void whatIsNotSetReadsAsTheLibrarysDefault() {
        Source back = Source.decode(new Source("q").encode());
        assertEquals(Durability.NONE, back.durable());
        assertEquals(ExpiryPolicy.SESSION_END, back.expiryPolicy());
        assertNull(back.distributionMode());
        assertNull(back.filter());
    }

    @Test
    void aNameOutsideTheSetIsRefusedWithTheNames() {
        for (Executable build : List.<Executable>of(() -> Durability.named("forever"),
                () -> ExpiryPolicy.named("whenever"), () -> DistributionMode.named("split"))) {
            AmqpException e = assertThrows(AmqpException.class, build);
            assertEquals("Configuration", e.kind());
            assertTrue(e.getMessage().contains("the names are"), e.getMessage());
        }
        assertEquals(Durability.UNSETTLED_STATE, Durability.named("unsettled-state"));
        assertEquals(ExpiryPolicy.CONNECTION_CLOSE, ExpiryPolicy.named("connection-close"));
    }

    @Test
    void aTerminusIsAValue() {
        assertEquals(Source.builder("q").durable(Durability.NONE).build(),
                Source.builder("q").durable(Durability.NONE).build());
        assertNotEquals(new Source("q"), new Source("r"));
        assertNotEquals(new Source("q"), (Object) new Target("q"));
    }

    // ---- outcomes ----

    static Outcome settleAs(Disposition disposition) {
        return Outcome.take(disposition.build());
    }

    @Test
    void theFourStates() {
        Object[][] states = {
            {Disposition.accepted(), "accepted", false, false},
            {Disposition.rejected(), "rejected", false, true},
            {Disposition.released(), "released", true, false},
            {Disposition.modified(null, null), "modified", true, false},
        };
        for (Object[] state : states) {
            Outcome outcome = settleAs((Disposition) state[0]);
            assertEquals(state[1], outcome.name());
            assertEquals(state[1], outcome.toString());
            assertEquals(state[2], outcome.mayBeRedelivered(), (String) state[1]);
            assertEquals(state[3], outcome.incrementsDeliveryCount(), (String) state[1]);
        }
        for (Outcome.Type type : Outcome.Type.values()) {
            assertEquals(type, settleAs(Disposition.of(type)).type());
        }
    }

    @Test
    void aRejectionCarriesItsReason() {
        assertEquals(new ErrorCondition("amqp:not-allowed", "no"),
                settleAs(Disposition.rejected("amqp:not-allowed", "no")).error());
        assertEquals(new ErrorCondition("amqp:not-allowed", null),
                settleAs(Disposition.rejected("amqp:not-allowed", null)).error());
        assertNull(settleAs(Disposition.rejected()).error());
    }

    @Test
    void aModificationsFlagsAreTriState() {
        Outcome unset = settleAs(Disposition.modified(null, null));
        assertNull(unset.deliveryFailed());
        assertNull(unset.undeliverableHere());
        Outcome flagged = settleAs(Disposition.modified(true, false));
        assertEquals(true, flagged.deliveryFailed());
        assertEquals(false, flagged.undeliverableHere());
        assertTrue(flagged.incrementsDeliveryCount(), "a failed delivery counts against a redelivery limit");
    }

    @Test
    void aModificationCarriesAnnotations() {
        assertEquals(Map.of("x-opt", 1L),
                settleAs(Disposition.modified(null, null, Map.of("x-opt", 1L))).messageAnnotations());
    }

    @Test
    void receivedIsNotAnOutcome() {
        AmqpException e = assertThrows(AmqpException.class, () -> Outcome.Type.named("received"));
        assertEquals("Configuration", e.kind());
        assertTrue(e.getMessage().contains("non-terminal"), e.getMessage());
    }

    @Test
    void aMisspelledNameIsRefusedNotDefaulted() {
        AmqpException e = assertThrows(AmqpException.class, () -> Outcome.Type.named("acccepted"));
        assertEquals("Configuration", e.kind());
        assertTrue(e.getMessage().contains("accepted, rejected, released, modified"), e.getMessage());
        assertEquals(Outcome.Type.MODIFIED, Outcome.Type.named("modified"));
    }

    @Test
    void anOutcomeIsItsNameAndEqualByItsFields() {
        Outcome released = settleAs(Disposition.released());
        assertEquals("released", "" + released);
        assertEquals(released, settleAs(Disposition.released()));
        assertNotEquals(released, settleAs(Disposition.accepted()));
    }

    // ---- TLS ----

    @Test
    void aTlsClientBuildsTheLibrarysTerms() {
        TlsClient terms = TlsClient.builder().verify(false).serverName("example.org").build();
        Native.release(Kind.TLS_CLIENT, terms.build());
        assertEquals("example.org", terms.serverName());
        assertFalse(terms.verify());
    }

    @Test
    void anAuthorityIsBytesAPathOrSeveral() {
        TlsClient tls = TlsClient.builder().ca(utf8("pem")).caFile("ca.pem").build();
        assertEquals(2, tls.ca().size());
        assertThrows(NullPointerException.class, () -> TlsClient.builder().ca((byte[]) null));
        assertThrows(IllegalArgumentException.class, () -> TlsClient.builder().caFile("ca\0.pem"));
    }

    @Test
    void whatIsNotPemIsRefusedWhereTheConnectionIsConfigured() {
        // Refused where the connect configures the connection, before any
        // socket: port 1 is never dialled.
        ConnectOptions options = ConnectOptions.builder()
                .tls(TlsClient.builder().ca(utf8("not a certificate")).build()).build();
        assertKind("Configuration",
                () -> Amqp.connect("127.0.0.1", 1, options, net.doodleshnookie.weida.testing.Waits.WAIT,
                        net.doodleshnookie.weida.testing.Waits.UNIT));
    }
}
