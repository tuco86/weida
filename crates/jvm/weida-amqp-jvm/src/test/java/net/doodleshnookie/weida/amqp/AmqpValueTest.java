package net.doodleshnookie.weida.amqp;

import static java.nio.charset.StandardCharsets.US_ASCII;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.junit.jupiter.api.Test;

/**
 * The small AMQP codec the Java side needs for the sections the library
 * carries as bytes: exact encodings, a round trip of every shape, and what a
 * value this codec cannot spell does. The Python package's
 * tests/unit/test_amqp_value.py, the JavaScript package's
 * test/unit/amqp-value.test.js.
 */
class AmqpValueTest {
    static byte[] hex(String s) {
        return HexFormat.of().parseHex(s);
    }

    static byte[] be64(long n) {
        return ByteBuffer.allocate(8).putLong(n).array();
    }

    static byte[] cat(byte[]... parts) {
        return Peer.concat(parts);
    }

    @Test
    void theScalarsEncodeAsTheSpecificationHasThem() {
        assertArrayEquals(hex("40"), AmqpValue.encode(null));
        assertArrayEquals(hex("41"), AmqpValue.encode(true));
        assertArrayEquals(hex("42"), AmqpValue.encode(false));
        assertArrayEquals(cat(hex("81"), be64(-2)), AmqpValue.encode(-2L));
        assertArrayEquals(cat(hex("81"), be64(7)), AmqpValue.encode(7), "an int is a long");
        assertArrayEquals(cat(hex("80"), be64(Long.MIN_VALUE)), AmqpValue.encode(BigInteger.ONE.shiftLeft(63)));
        assertArrayEquals(cat(hex("82"), be64(Double.doubleToLongBits(1.5))), AmqpValue.encode(1.5));
        assertArrayEquals(hex("a10161"), AmqpValue.encode("a"));
        assertArrayEquals(hex("a30161"), AmqpValue.encode(Symbol.of("a")));
        assertArrayEquals(hex("a0026162"), AmqpValue.encode(new byte[] {0x61, 0x62}));
        assertArrayEquals(hex("9800000000000000000000000000000001"),
                AmqpValue.encode(UUID.fromString("00000000-0000-0000-0000-000000000001")));
        assertArrayEquals(hex("45"), AmqpValue.encode(List.of()));
    }

    @Test
    void aLongStringTakesTheFourOctetLength() {
        String text = "x".repeat(300);
        assertArrayEquals(cat(hex("b10000012c"), text.getBytes(US_ASCII)), AmqpValue.encode(text));
        assertEquals(text, AmqpValue.decode(AmqpValue.encode(text)));
    }

    @Test
    void aMapOfAnnotationsHasSymbolKeys() {
        // String keys are symbols in an annotation-like section, strings elsewhere.
        byte[] symbols = AmqpValue.encode(Map.of("x-opt", 1L), true);
        assertEquals((byte) 0xd1, symbols[0]);
        assertTrue(Scripted.contains(symbols, hex("a305782d6f7074")));
        assertTrue(Scripted.contains(AmqpValue.encode(Map.of("x-opt", 1L)), hex("a105782d6f7074")));
    }

    static Map<Object, Object> ordered(Object... pairs) {
        Map<Object, Object> map = new LinkedHashMap<>();
        for (int i = 0; i < pairs.length; i += 2) {
            map.put(pairs[i], pairs[i + 1]);
        }
        return map;
    }

    static List<Object> list(Object... items) {
        return new ArrayList<>(Arrays.asList(items));
    }

    static List<Arguments> roundTrips() {
        return List.of(
                Arguments.of("null", null),
                Arguments.of("true", true),
                Arguments.of("false", false),
                Arguments.of("zero", 0L),
                Arguments.of("the least long", Long.MIN_VALUE),
                Arguments.of("the greatest ulong", BigInteger.ONE.shiftLeft(64).subtract(BigInteger.ONE)),
                Arguments.of("a double", 3.25),
                Arguments.of("a string", "text"),
                Arguments.of("a string past ASCII", "ünïcode"),
                Arguments.of("a symbol", Symbol.of("sym")),
                Arguments.of("binary", new byte[] {0x00, (byte) 0xff}),
                Arguments.of("a nested list", list(1L, "two", list(3.5, null))),
                Arguments.of("a map", ordered("a", 1L, "b", list(true))),
                Arguments.of("a map of a described value",
                        ordered("k", new Described(Symbol.of("d"), list(1L, 2L)))),
                Arguments.of("a described value with a numeric descriptor", new Described(7L, "x")),
                Arguments.of("a uuid", UUID.fromString("6ba7b810-9dad-11d1-80b4-00c04fd430c8")),
                Arguments.of("a map with integer keys", ordered(1L, "one", 2L, "two")));
    }

    @ParameterizedTest(name = "a value survives a round trip: {0}")
    @MethodSource("roundTrips")
    void aValueSurvivesARoundTrip(String name, Object value) {
        Object back = AmqpValue.decode(AmqpValue.encode(value, true));
        assertTrue(AmqpValue.same(value, back), name + ": " + back);
    }

    @Test
    void theCompactEncodingsAPeerSendsAreRead() {
        assertEquals(0L, AmqpValue.decode(hex("43")));
        assertEquals(0L, AmqpValue.decode(hex("44")));
        assertEquals(5L, AmqpValue.decode(hex("5205")));
        assertEquals(-2L, AmqpValue.decode(hex("55fe")));
        assertEquals(true, AmqpValue.decode(hex("5601")));
        assertEquals(0x24L, AmqpValue.decode(hex("5324")));
        assertEquals(List.of(7L), AmqpValue.decode(hex("c003015207")));
        assertEquals(Map.of(1L, 2L), AmqpValue.decode(hex("c1050252015202")));
        assertEquals(1700000000000L, AmqpValue.decode(cat(hex("83"), be64(1700000000000L))), "a timestamp");
        assertEquals("\u263a", AmqpValue.decode(hex("730000263a")), "a char");
        assertEquals(1.5, AmqpValue.decode(cat(hex("72"), ByteBuffer.allocate(4).putFloat(1.5f).array())));
    }

    @Test
    void anArrayIsAList() {
        // array8 of three smalluints: size 5 (count, constructor, three elements).
        assertEquals(List.of(1L, 2L, 3L), AmqpValue.decode(hex("e0050352010203")));
    }

    @Test
    void aSymbolIsItsOwnTypeAndAMapKeyIsItsText() {
        Object back = AmqpValue.decode(AmqpValue.encode(Symbol.of("x")));
        assertInstanceOf(Symbol.class, back);
        assertEquals("x", back.toString());
        assertNotEquals("x", back, "a symbol is not a string");
        // A symbol key is read by its text, as an annotation is looked up.
        assertEquals(Map.of("x", 1L), AmqpValue.decode(AmqpValue.encode(Map.of(Symbol.of("x"), 1L))));
    }

    @Test
    void aUlongPastTheLongsIsABigInteger() {
        BigInteger big = BigInteger.ONE.shiftLeft(63);
        assertEquals(big, AmqpValue.decode(AmqpValue.encode(big)));
        assertEquals(1L << 60, AmqpValue.decode(AmqpValue.encode(BigInteger.ONE.shiftLeft(60))), "a long fits");
    }

    @ParameterizedTest(name = "octets that are not one value are refused: {0}")
    @ValueSource(strings = {"", "a1056162", "8100", "d00000001000000001", "4040", "01", "c106035201520240"})
    void octetsThatAreNotOneValueAreRefused(String octets) {
        assertThrows(IllegalArgumentException.class, () -> AmqpValue.decode(hex(octets)));
    }

    @Test
    void whatHasNoEncodingIsRefusedNamingTheType() {
        final class Thing {}
        IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                () -> AmqpValue.encode(new Thing()));
        assertTrue(e.getMessage().contains("Thing"), e.getMessage());
        assertThrows(IllegalArgumentException.class, () -> AmqpValue.encode(BigInteger.ONE.shiftLeft(64)));
        assertThrows(IllegalArgumentException.class, () -> AmqpValue.encode(BigInteger.valueOf(-1).shiftLeft(64)));
    }

    @Test
    void aSymbolIsAscii() {
        assertThrows(IllegalArgumentException.class, () -> Symbol.of("ü"));
        assertEquals(Symbol.of("a"), Symbol.of("a"));
        assertEquals(Symbol.of("a").hashCode(), Symbol.of("a").hashCode());
    }

    @Test
    void aDescribedValueIsEqualByItsParts() {
        assertEquals(new Described(Symbol.of("d"), new byte[] {1}), new Described(Symbol.of("d"), new byte[] {1}));
        assertEquals(new Described(1L, new byte[] {1}).hashCode(), new Described(1L, new byte[] {1}).hashCode());
        assertNotEquals(new Described(1L, "x"), new Described(2L, "x"));
    }
}
