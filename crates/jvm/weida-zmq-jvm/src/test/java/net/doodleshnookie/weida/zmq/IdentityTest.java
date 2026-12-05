package net.doodleshnookie.weida.zmq;

import static net.doodleshnookie.weida.zmq.Messages.bytes;
import static net.doodleshnookie.weida.zmq.Messages.failure;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.HexFormat;
import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * The three ZeroMQ identities, as three types that convert to nothing. The
 * Python package's tests/unit/test_identity.py.
 */
class IdentityTest {
    @Test
    void curveKeysAreTakenAs32BytesOr40CharactersOfZ85() {
        CurveKey.Pair pair = Zmq.curveKeypair();
        CurveKey publicKey = pair.publicKey();
        assertEquals(32, publicKey.bytes().length);
        assertEquals(40, publicKey.z85().length());
        // Both forms name the same key.
        assertEquals(publicKey, new CurveKey(publicKey.bytes()));
        assertEquals(publicKey, new CurveKey(publicKey.z85()));
        assertEquals(publicKey, new CurveKey(bytes(publicKey.z85())));
        assertEquals(publicKey, new CurveKey(publicKey));
        assertEquals(publicKey.hashCode(), new CurveKey(publicKey.z85()).hashCode());
        // X25519 derives the public key from the secret one, which is why a
        // CURVE server need not be told its own.
        assertEquals(publicKey, pair.secretKey().publicKey());
        assertNotEquals(publicKey, pair.secretKey());
        for (byte[] wrong : List.of(new byte[0], bytes("too short"), new byte[31], bytes("Z".repeat(39)))) {
            failure("EINVAL", () -> new CurveKey(wrong));
        }
        failure("EINVAL", () -> new CurveKey("Z".repeat(39)));
        assertThrows(NullPointerException.class, () -> new CurveKey((byte[]) null));
    }

    @Test
    void aCurveKeyNeverShowsItsOctets() {
        // CurveKey is one type for the public and the secret half, so none may
        // print: a log line, a stack trace or an assertion message holding the
        // secret half would be the secret on a disk.
        CurveKey.Pair pair = Zmq.curveKeypair();
        for (CurveKey key : List.of(pair.publicKey(), pair.secretKey(), new CurveKey(pair.secretKey().z85()))) {
            for (String text : List.of(String.valueOf(key), List.of(key).toString(), pair.toString())) {
                assertFalse(text.contains(key.z85()), text);
                assertFalse(text.toLowerCase().contains(HexFormat.of().formatHex(key.bytes())), text);
                assertFalse(text.contains(key.z85().substring(0, 8)), text);
                assertTrue(text.contains("CurveKey"), "it still says what it is: " + text);
            }
        }
    }

    @Test
    void curveKeysCompareByEveryOctet() {
        byte[] octets = new byte[32];
        for (int i = 0; i < 32; i++) {
            octets[i] = (byte) i;
        }
        CurveKey key = new CurveKey(octets);
        assertEquals(key, new CurveKey(octets.clone()));
        for (int position = 0; position < 32; position++) {
            byte[] other = octets.clone();
            other[position] ^= 1;
            assertNotEquals(key, new CurveKey(other), String.valueOf(position));
        }
        assertFalse(key.equals(octets), "bytes are not a key");
        assertFalse(key.equals(key.z85()), "nor is its text");
        // The octets handed out are a copy: changing them changes no key.
        byte[] copy = key.bytes();
        copy[0] ^= 1;
        assertEquals(key, new CurveKey(octets));
        // And so are the octets taken in.
        byte[] given = octets.clone();
        CurveKey taken = new CurveKey(given);
        given[0] ^= 1;
        assertEquals(key, taken);
    }

    @Test
    void theThreeIdentitiesAreThreeTypesThatConvertToNothingElse() {
        byte[] k = new byte[32];
        java.util.Arrays.fill(k, (byte) 0x6b);
        CurveKey key = new CurveKey(k);
        RoutingId routingId = new RoutingId(bytes("worker-3"));
        ZapUserId user = new ZapUserId("admin");

        // None of them is any of the others, whatever their octets say.
        assertFalse(key.equals(routingId));
        assertFalse(routingId.equals(user));
        assertFalse(user.equals(key));
        // A routing id is octets a peer asserts about itself, checked here.
        assertArrayEquals(bytes("worker-3"), routingId.bytes());
        assertEquals(routingId, new RoutingId(bytes("worker-3")));
        assertEquals("RoutingId(worker-3)", routingId.toString());
        for (byte[] wrong : List.of(new byte[0], new byte[] {0, 0x6c}, new byte[256])) {
            if (wrong.length == 256) {
                java.util.Arrays.fill(wrong, (byte) 0x78);
            }
            failure("EINVAL", () -> new RoutingId(wrong));
        }
        byte[] longest = new byte[255];
        java.util.Arrays.fill(longest, (byte) 0x78);
        assertEquals(255, new RoutingId(longest).bytes().length);
        // A ZAP user id is a string a handler chose.
        assertEquals(new ZapUserId("admin"), user);
        assertEquals("admin", user.toString());
        assertEquals("admin", user.text());
        assertThrows(NullPointerException.class, () -> new ZapUserId(null));
    }
}
