package net.doodleshnookie.weida.nng;

import static java.nio.charset.StandardCharsets.US_ASCII;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayInputStream;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.security.cert.CertificateFactory;
import java.security.cert.X509Certificate;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import org.junit.jupiter.api.Test;

/**
 * The values a caller builds and reads: TLS terms, messages, broadcasts, the
 * protocol names. The Python package's tests/unit/test_values.py; a path
 * read at construction is in TlsTest (it touches the filesystem), a message
 * round trip in RawTest.
 */
class ValuesTest {
    /**
     * A self-signed EC certificate made once for these tests (valid for a
     * century), the Python and JavaScript packages' own: the library checks
     * that a CA holds PEM certificates, and this is one.
     */
    static final byte[] CERTIFICATE = ("-----BEGIN CERTIFICATE-----\n"
            + "MIIBczCCARigAwIBAgIUJxxy9F2cEc/t87YwZ1egYU1gPdUwCgYIKoZIzj0EAwIw\n"
            + "HjEcMBoGA1UEAwwTd2VpZGEgbm5nIHVuaXQgdGVzdDAgFw0yNjEyMDUwNTI4MzBa\n"
            + "GA8yMTI2MTExMTA1MjgzMFowHjEcMBoGA1UEAwwTd2VpZGEgbm5nIHVuaXQgdGVz\n"
            + "dDBZMBMGByqGSM49AgEGCCqGSM49AwEHA0IABFnP6KVdVIGEjIaKM5Tj5Be+Gcgf\n"
            + "aBHsm9i9G9DTPP/Ij5W0BJGl5qOt15XauXQK9pi4GMzt1JYQtzHL1b6iPYmjMjAw\n"
            + "MB0GA1UdDgQWBBQ/brxWRsOV8jI84OwjJf9BW4T5+jAPBgNVHRMBAf8EBTADAQH/\n"
            + "MAoGCCqGSM49BAMCA0kAMEYCIQCPiN4OUfV9jpH+IMD8xXPA3y/DQibdoXY5ndwO\n"
            + "KStVWwIhAMgxBl7SGVJnH/5+q34KFiRNuwU8GFBZYyvsMRYwIq4D\n"
            + "-----END CERTIFICATE-----\n").getBytes(US_ASCII);

    static int count(byte[] pem, String what) {
        String text = new String(pem, US_ASCII);
        int n = 0;
        for (int i = text.indexOf(what); i >= 0; i = text.indexOf(what, i + 1)) {
            n++;
        }
        return n;
    }

    @Test
    void tlsDefaultsToRequiredAuthenticationAndNothingElse() {
        Tls tls = Tls.builder().build();
        assertEquals(AuthMode.REQUIRED, tls.authMode());
        assertNull(tls.ca());
        assertNull(tls.cert());
        assertNull(tls.serverName());
        assertFalse(tls.hasKey());
    }

    @Test
    void theModesAreTheLibrarysConstants() {
        assertEquals(Nng.constant("WEIDA_NNG_TLS_AUTH_MODE_NONE"), AuthMode.NONE.value());
        assertEquals(Nng.constant("WEIDA_NNG_TLS_AUTH_MODE_OPTIONAL"), AuthMode.OPTIONAL.value());
        assertEquals(Nng.constant("WEIDA_NNG_TLS_AUTH_MODE_REQUIRED"), AuthMode.REQUIRED.value());
        assertEquals(AuthMode.NONE, AuthMode.of(0));
        IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> AuthMode.of(7));
        assertTrue(e.getMessage().contains("authMode"), e.getMessage());
    }

    @Test
    void aCaThatHoldsNoPemCertificateIsRefusedWhereItIsWritten() {
        Io.fails("EINVAL", () -> Tls.builder().ca(Io.bytes("this is not a certificate")).build());
    }

    @Test
    void aCaAsPemBytesACertificateObjectOrSeveralIsAccepted() throws Exception {
        assertArrayEquals(CERTIFICATE, Tls.builder().ca(CERTIFICATE).build().ca());
        assertEquals(2, count(Tls.builder().ca(CERTIFICATE).ca(CERTIFICATE).build().ca(), "BEGIN CERTIFICATE"));
        X509Certificate certificate = (X509Certificate) CertificateFactory.getInstance("X.509")
                .generateCertificate(new ByteArrayInputStream(CERTIFICATE));
        Tls fromObjects = Tls.builder().ca(certificate, certificate).build();
        assertEquals(2, count(fromObjects.ca(), "BEGIN CERTIFICATE"));
    }

    @Test
    void theKeyIsWriteOnly() {
        Tls tls = Tls.builder().cert(CERTIFICATE).key(Io.bytes("-----BEGIN PRIVATE KEY-----\n")).build();
        assertTrue(tls.hasKey());
        for (Method method : Tls.class.getMethods()) {
            assertFalse(method.getName().toLowerCase(java.util.Locale.ROOT).equals("key"),
                    "nothing reads the key back: " + method);
        }
        assertFalse(tls.toString().contains("PRIVATE"), tls.toString());
    }

    @Test
    void theServerNameIsAStringWithoutANul() {
        assertEquals("localhost", Tls.builder().serverName("localhost").build().serverName());
        IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                () -> Tls.builder().serverName("local\0host"));
        assertTrue(e.getMessage().contains("serverName"), e.getMessage());
    }

    @Test
    void aTlsIsAnImmutableValue() {
        for (Method method : Tls.class.getDeclaredMethods()) {
            if (Modifier.isPublic(method.getModifiers())) {
                assertFalse(method.getName().startsWith("set"), method.toString());
            }
        }
        Tls tls = Tls.builder().ca(CERTIFICATE).build();
        tls.ca()[0] = 'X';
        assertArrayEquals(CERTIFICATE, tls.ca(), "a reader's copy is its own");
    }

    @Test
    void optionsCarryTheTlsTheyWereGiven() {
        Tls tls = Tls.builder().ca(CERTIFICATE).serverName("localhost").build();
        assertSame(tls, SocketOptions.builder().tls(tls).build().tls());
    }

    @Test
    void aMessageIsAHeaderAndABody() {
        Message message = new Message(Io.bytes("body"), new byte[] {0, 0, 0, 1});
        assertArrayEquals(new byte[] {0, 0, 0, 1}, message.header());
        assertArrayEquals(Io.bytes("body"), message.body());
        assertEquals(0, new Message().body().length);
        assertEquals(0, new Message().header().length);
        assertEquals(0, new Message(Io.bytes("x")).header().length);
    }

    @Test
    void messagesCompareByValue() {
        assertEquals(new Message(Io.bytes("a"), Io.bytes("h")), new Message(Io.bytes("a"), Io.bytes("h")));
        assertEquals(new Message(Io.bytes("a"), Io.bytes("h")).hashCode(),
                new Message(Io.bytes("a"), Io.bytes("h")).hashCode());
        assertNotEquals(new Message(Io.bytes("a")), new Message(Io.bytes("a"), Io.bytes("h")));
    }

    @Test
    void aBroadcastCountsBothNumbers() {
        Broadcast broadcast = new Broadcast(2, 1);
        assertEquals(2, broadcast.queued());
        assertEquals(1, broadcast.dropped());
        assertEquals(new Broadcast(2, 1), broadcast);
        assertEquals(new Broadcast(2, 1).hashCode(), broadcast.hashCode());
        assertTrue(broadcast.toString().contains("queued=2"), broadcast.toString());
    }

    @Test
    void aBroadcastIsImmutable() {
        for (java.lang.reflect.Field field : Broadcast.class.getDeclaredFields()) {
            assertTrue(Modifier.isFinal(field.getModifiers()), field.toString());
        }
        assertThrows(IllegalArgumentException.class, () -> new Broadcast(-1, 0));
    }

    @Test
    void theProtocolNamesAreTheElevenTheLibraryHas() {
        assertEquals(new TreeSet<>(Arrays.asList("bus", "pair0", "pair1", "pub", "pull", "push", "rep", "req",
                "respondent", "sub", "surveyor")), new TreeSet<>(Nng.PROTOCOLS.keySet()));
        Set<Long> constants = new HashSet<>();
        for (Map.Entry<String, Long> constant : Nng.CONSTANTS.entrySet()) {
            if (constant.getKey().startsWith("WEIDA_NNG_PROTOCOL_")) {
                constants.add(constant.getValue());
            }
        }
        Set<Long> named = new HashSet<>();
        for (int protocol : Nng.PROTOCOLS.values()) {
            named.add((long) protocol);
        }
        assertEquals(constants, named);
        List<Integer> table = new ArrayList<>();
        for (int protocol : Native.protocols()) {
            table.add(protocol);
        }
        assertEquals(table, new ArrayList<>(Nng.PROTOCOLS.values()), "in the library's table's order");
        assertThrows(UnsupportedOperationException.class, () -> Nng.PROTOCOLS.put("x", 1));
    }

    @Test
    void theProtocolConstantsAreTheWireValues() {
        assertEquals(0x30, Nng.PROTOCOLS.get("req"));
        assertEquals(0x31, Nng.PROTOCOLS.get("rep"));
        assertEquals(0x11, Nng.PROTOCOLS.get("pair1"));
        assertEquals(0x70, Nng.PROTOCOLS.get("bus"));
    }
}
