package net.doodleshnookie.weida.nats;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.reflect.Constructor;
import java.lang.reflect.Modifier;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.OptionalInt;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

/**
 * The values that cross, the signers' answers, the TLS terms and the subject
 * helpers the library answers; no socket. The Python package's
 * tests/unit/test_values.py and test_convert.py, the JavaScript package's
 * values.test.js and convert.test.js.
 */
class ValuesTest {
    static byte[] bytes(String text) {
        return text.getBytes(UTF_8);
    }

    // ---- headers ----

    @Test
    void aListOfPairsCanRepeatANameAndKeepsItsOrder() {
        assertEquals(List.of("Link", "a", "Link", "b"),
                Arrays.asList(Values.flat(List.of(Map.entry("Link", "a"), Map.entry("Link", "b")))));
    }

    @Test
    void aMapsEntriesKeepTheMapsOrder() {
        Map<String, String> map = new LinkedHashMap<>();
        map.put("Trace-Id", "abc");
        map.put("X", "1");
        assertEquals(List.of("Trace-Id", "abc", "X", "1"), Arrays.asList(Values.flat(map.entrySet())));
    }

    @Test
    void aMissingPairOrAHalfWithANulIsRefused() {
        List<Map.Entry<String, String>> withNull = new ArrayList<>();
        withNull.add(null);
        assertThrows(NullPointerException.class, () -> Values.flat(withNull));
        IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                () -> Values.flat(List.of(Map.entry("a\0b", "x"))));
        assertTrue(e.getMessage().contains("header name"), e.getMessage());
        Map<String, String> nullValue = new LinkedHashMap<>();
        nullValue.put("a", null);
        assertThrows(NullPointerException.class, () -> Values.flat(nullValue.entrySet()));
    }

    @Test
    void aBlockIsBuiltFromThePairs() {
        long block = Native.headersNew(new String[] {"Link", "a", "Link", "b"});
        try {
            assertEquals(2, Native.headersLen(block));
        } finally {
            Native.release(Kind.HEADERS, block);
        }
    }

    // ---- values a caller reads ----

    @Test
    void whatArrivesIsNotBuilt() {
        for (Class<?> type : new Class<?>[] {Message.class, RemoteInfo.class, State.class, Refusal.class,
            Connection.class, Subscription.class, Refusals.class, SignedNonce.class}) {
            for (Constructor<?> constructor : type.getDeclaredConstructors()) {
                assertFalse(Modifier.isPublic(constructor.getModifiers()), constructor.toString());
            }
        }
    }

    @Test
    void aMessageIsWhatItCarried() {
        Message m = new Message(bytes("orders.created"), 7, bytes("_INBOX.x"), bytes("body"),
                new String[] {"Link", "a", "Link", "b"}, -1, false);
        assertEquals("orders.created", m.subjectStr());
        assertEquals(7, m.sid());
        assertEquals("_INBOX.x", m.replyToStr());
        assertEquals(List.of(Map.entry("Link", "a"), Map.entry("Link", "b")), m.headers());
        assertThrows(UnsupportedOperationException.class, () -> m.headers().add(Map.entry("X", "1")));
        assertEquals(OptionalInt.empty(), m.status());
        assertFalse(m.isNoResponders());
        assertTrue(m.toString().contains("orders.created"), m.toString());
        Message bare = new Message(bytes("a"), 1, null, new byte[0], null, Nats.NO_RESPONDERS, true);
        assertNull(bare.replyTo());
        assertNull(bare.replyToStr());
        assertNull(bare.headers());
        assertEquals(OptionalInt.of(503), bare.status());
        assertTrue(bare.isNoResponders());
    }

    @Test
    void aSubjectThatIsNotUtf8HasNoText() {
        byte[] octets = {'a', '.', (byte) 0xff};
        Message m = new Message(octets, 1, octets, new byte[0], null, -1, false);
        assertArrayEquals(octets, m.subject());
        assertNull(m.subjectStr(), "a decode that cannot fail is a decode that lies");
        assertNull(m.replyToStr());
    }

    @Test
    void aStateIsOneOfThree() {
        State connected = new State((int) Nats.constant("WEIDA_NATS_STATE_CONNECTED"), null);
        assertEquals(State.Kind.CONNECTED, connected.kind());
        assertTrue(connected.isUsable());
        assertEquals("State(connected)", connected.toString());
        State closed = new State((int) Nats.constant("WEIDA_NATS_STATE_CLOSED"), null);
        assertEquals(State.Kind.CLOSED, closed.kind());
        assertFalse(closed.isUsable());
        State failed = new State((int) Nats.constant("WEIDA_NATS_STATE_FAILED"), "Authorization Violation");
        assertEquals(State.Kind.FAILED, failed.kind());
        assertEquals("Authorization Violation", failed.why());
        assertTrue(failed.toString().contains("failed: Authorization Violation"), failed.toString());
    }

    @Test
    void aRefusalKindThePackageDoesNotKnowIsUnknown() {
        assertEquals(RefusalKind.PERMISSION_VIOLATION, RefusalKind.of(0));
        assertEquals(RefusalKind.INVALID_SUBJECT, RefusalKind.of(1));
        assertEquals(RefusalKind.SUBSCRIPTION_LIMIT, RefusalKind.of(2));
        assertEquals(RefusalKind.UNKNOWN, RefusalKind.of(-1));
        assertEquals(RefusalKind.UNKNOWN, RefusalKind.of(99));
        Refusal refusal = new Refusal(99, null, "a sentence from a newer server");
        assertEquals(RefusalKind.UNKNOWN, refusal.kind());
        assertNull(refusal.subject());
    }

    @Test
    void everyRefusalKindOfTheHeaderHasAMember() {
        List<String> constants = new ArrayList<>();
        for (String name : Nats.CONSTANTS.keySet()) {
            if (name.startsWith("WEIDA_NATS_REFUSAL_")) {
                constants.add(name.substring("WEIDA_NATS_REFUSAL_".length()));
            }
        }
        List<String> members = new ArrayList<>();
        for (RefusalKind kind : RefusalKind.values()) {
            members.add(kind.name());
            assertEquals(kind, RefusalKind.of(kind.code()));
        }
        constants.sort(null);
        members.sort(null);
        assertEquals(constants, members);
    }

    // ---- the TLS terms ----

    @Test
    void anchorsAreBytesOrAPathInOrder() {
        byte[] pem = bytes("-----BEGIN CERTIFICATE-----\n");
        TlsConfig terms = TlsConfig.builder().ca(pem).caFile("ca.pem").build();
        assertEquals(2, terms.ca().size());
        assertTrue(terms.ca().get(0) == pem, "the array is kept");
        assertEquals("ca.pem", terms.ca().get(1));
        assertThrows(UnsupportedOperationException.class, () -> terms.ca().add("other.pem"));
        assertEquals(List.of(), TlsConfig.builder().build().ca());
        assertTrue(TlsConfig.builder().build().verify());
        assertNull(TlsConfig.builder().build().serverName());
    }

    @Test
    void otherAnchorsAndIdentitiesAreRefused() {
        assertThrows(NullPointerException.class, () -> TlsConfig.builder().ca((byte[]) null));
        assertThrows(IllegalArgumentException.class, () -> TlsConfig.builder().caFile("a\0b"));
        assertThrows(NullPointerException.class, () -> TlsConfig.builder().identity(bytes("chain"), null));
        assertThrows(NullPointerException.class,
                () -> TlsConfig.builder().ca(new java.security.cert.X509Certificate[] {null}));
    }

    @Test
    void anIdentityIsAChainAndAKey() {
        TlsConfig terms = TlsConfig.builder().ca(bytes("x")).identity(bytes("chain"), bytes("key")).build();
        assertArrayEquals(bytes("chain"), terms.identityChain());
    }

    @Test
    void verifyingWithNoAnchorIsRefusedByTheConnectNotByTheBuilder() {
        // The library builds the terms inside the connect op and refuses
        // there (kind "Configuration"); building them alone is legal.
        TlsConfig terms = TlsConfig.builder().build();
        Native.release(Kind.TLS_CLIENT, terms.build());
        assertNotNull(ConnectOptions.builder().tls(terms).build());
    }

    @Test
    void anchorsThatAreNotPemCertificatesAreRefusedWhereTheOptionsAreBuilt() {
        for (String bad : List.of("-----BEGIN CERTIFICATE-----\nAAAA\n-----END CERTIFICATE-----\n",
                "-----BEGIN CERTIFICATE-----\n!!!!\n-----END CERTIFICATE-----\n")) {
            TlsConfig terms = TlsConfig.builder().ca(bytes(bad)).build();
            NatsException e = assertThrows(NatsException.class, () -> ConnectOptions.builder().tls(terms).build());
            assertEquals("Configuration", e.kind());
        }
    }

    @Test
    void aServerNameThatIsNeitherADnsNameNorAnAddressIsRefused() {
        TlsConfig terms = TlsConfig.builder().verify(false).serverName("not a name!").build();
        assertEquals("Configuration",
                assertThrows(NatsException.class, () -> ConnectOptions.builder().tls(terms).build()).kind());
    }

    // ---- subjects ----

    @Test
    void matchesFollowsTheServersRule() {
        Object[][] table = {
            {"orders.*", "orders.created", true}, {"orders.*", "orders.eu.created", false},
            {"orders.>", "orders.eu.created", true}, {"orders.>", "orders", false},
            {"orders.created", "orders.created", true}, {"orders.created", "orders.cancelled", false},
        };
        for (Object[] row : table) {
            assertEquals(row[2], Nats.matches((String) row[0], (String) row[1]), row[0] + " " + row[1]);
        }
    }

    @Test
    void aPublishSubjectHasNoWildcardAndNoEmptyToken() {
        Nats.checkPublishSubject("orders.created");
        for (String bad : List.of("", "a..b", "orders.*", "orders.>.created")) {
            assertEquals("InvalidSubject",
                    assertThrows(NatsException.class, () -> Nats.checkPublishSubject(bad), bad).kind());
        }
    }

    @Test
    void aSubscribeSubjectMayHaveWildcardsInTheirPlace() {
        for (String good : List.of("orders.*", "orders.>", "*.created")) {
            Nats.checkSubscribeSubject(good);
        }
        assertEquals("InvalidSubject",
                assertThrows(NatsException.class, () -> Nats.checkSubscribeSubject("orders.>.created")).kind());
    }

    @Test
    void aQueueGroupIsAName() {
        Nats.checkQueueGroup("builders");
        assertEquals("InvalidSubject", assertThrows(NatsException.class, () -> Nats.checkQueueGroup("")).kind());
    }

    @Test
    void aRefusalNamesTheRuleItBroke() {
        NatsException e = assertThrows(NatsException.class, () -> Nats.checkPublishSubject("a..b"));
        assertFalse(e.getMessage().isEmpty());
        assertNotNull(e.condition());
    }

    // ---- signers ----

    @Test
    void aSignatureIsBareOrWithItsPublicKey() {
        SignedNonce bare = SignedNonce.of("sig");
        assertEquals("sig", bare.signature());
        assertNull(bare.publicKey());
        SignedNonce pair = SignedNonce.of("sig", "UKEY");
        assertEquals("UKEY", pair.publicKey());
        assertThrows(NullPointerException.class, () -> SignedNonce.of(null));
        assertThrows(NullPointerException.class, () -> SignedNonce.of("sig", null));
        assertThrows(IllegalArgumentException.class, () -> SignedNonce.of("s\0g"));
    }

    // ---- conversions ----

    @Test
    void durationsAreWholeMillisecondsOfTheirUnit() {
        assertEquals(0, Values.millis("x", 999, TimeUnit.MICROSECONDS));
        assertEquals(1, Values.millis("x", 1999, TimeUnit.MICROSECONDS));
        assertEquals(1500, Values.millis("x", 1500, TimeUnit.MILLISECONDS));
        assertEquals(3_600_000, Values.millis("x", 1, TimeUnit.HOURS));
        assertEquals(Long.MAX_VALUE, Values.millis("x", Long.MAX_VALUE, TimeUnit.DAYS), "saturated, as TimeUnit does");
        NatsException e = assertThrows(NatsException.class, () -> Values.millis("timeout", -1, TimeUnit.SECONDS));
        assertEquals(NatsException.Code.CONFIGURATION, e.code());
        assertTrue(e.getMessage().contains("timeout"), e.getMessage());
    }

    @Test
    void integersAreHeldToTheirCType() {
        assertEquals(65535, Values.count("port", 65535, 65535));
        assertEquals("Configuration", assertThrows(NatsException.class, () -> Values.count("x", 65536, 65535)).kind());
        assertEquals("Configuration", assertThrows(NatsException.class, () -> Values.count("x", -1, 65535)).kind());
    }

    @Test
    void theQueueBoundIsTheLargestAChannelCanTake() {
        assertEquals((1L << 61) - 1, Values.MAX_QUEUE);
        assertEquals(Values.MAX_QUEUE, Values.count("subscriptionQueue", Values.MAX_QUEUE, Values.MAX_QUEUE));
        assertThrows(NatsException.class, () -> Values.count("subscriptionQueue", 1L << 62, Values.MAX_QUEUE));
    }

    @Test
    void aNulCharacterIsRefusedNotTruncated() {
        IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> Values.text("subject", "a\0b"));
        assertTrue(e.getMessage().contains("subject"), e.getMessage());
        assertThrows(NullPointerException.class, () -> Values.text("subject", null));
    }
}
