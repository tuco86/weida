package net.doodleshnookie.weida.amqp;

import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;

/**
 * AMQP values at the C ABI's boundary: Java values to the canonical encoding
 * the library takes, and the encoding it returns back to Java values (the
 * Python package's {@code _amqp_value}, the JavaScript package's
 * {@code amqp-value.js}).
 *
 * <p>The library carries every value that is not a scalar of the message
 * builder (annotations, the footer, terminus filters and node properties, a
 * default outcome, a body that is not {@code data}) as encoded bytes and
 * interprets none of them (docs/c/amqp.md, "Decisions"). This is the small
 * codec the Java side needs for those bytes: the shapes a program writes and
 * reads, not the type system of weida-amqp-codec.
 *
 * <table>
 * <caption>The shapes</caption>
 * <tr><th>Java</th><th>AMQP</th></tr>
 * <tr><td>{@code null}</td><td>null</td></tr>
 * <tr><td>{@link Boolean}</td><td>boolean</td></tr>
 * <tr><td>{@link Long}, {@link Integer}, {@link Short}, {@link Byte}; a
 * {@link BigInteger}</td><td>long (a {@code BigInteger} above the long range: ulong)</td></tr>
 * <tr><td>{@link Double}, {@link Float}</td><td>double</td></tr>
 * <tr><td>{@link String}</td><td>string (a map key of an annotation-like section: symbol)</td></tr>
 * <tr><td>{@link Symbol}</td><td>symbol</td></tr>
 * <tr><td>{@code byte[]}</td><td>binary</td></tr>
 * <tr><td>{@link UUID}</td><td>uuid</td></tr>
 * <tr><td>{@link List}</td><td>list</td></tr>
 * <tr><td>{@link Map}</td><td>map</td></tr>
 * <tr><td>{@link Described}</td><td>a described value</td></tr>
 * </table>
 *
 * <p>Decoding returns the same shapes, unmodifiable: every integer type and
 * a timestamp (its milliseconds) as a {@code Long}, a ulong past
 * {@code Long.MAX_VALUE} as a {@code BigInteger}, a float or double as a
 * {@code Double}, a char as a one-character {@code String} (a supplementary
 * character two {@code char}s), an array as a {@code List}, a decimal as its
 * octets, a map as a {@code Map} in the order of the encoding. A map key
 * that is a symbol is its text, a {@code String}, so that an annotation is
 * read as {@code annotations.get("x-opt-route")}: what the Python package's
 * {@code str}-derived {@code Symbol} and the JavaScript package's objects
 * allow; encoding such a map with {@code symbolKeys} spells the keys as
 * symbols again.
 */
public final class AmqpValue {
    private AmqpValue() {}

    private static final BigInteger LONG_MIN = BigInteger.valueOf(Long.MIN_VALUE);
    private static final BigInteger LONG_MAX = BigInteger.valueOf(Long.MAX_VALUE);
    private static final BigInteger ULONG_MAX = BigInteger.ONE.shiftLeft(64).subtract(BigInteger.ONE);

    /** The encoding of {@code value}. */
    public static byte[] encode(Object value) {
        return encode(value, false);
    }

    /**
     * The encoding of {@code value}; {@code symbolKeys} makes the
     * {@code String} keys of every map symbols, which is what annotations,
     * footers and filters have.
     *
     * @throws IllegalArgumentException for a value with no AMQP encoding,
     *     naming its type, or an integer outside long and ulong
     */
    public static byte[] encode(Object value, boolean symbolKeys) {
        Writer out = new Writer();
        encodeInto(out, value, symbolKeys);
        return out.result();
    }

    /** The encoding of a map-valued argument (annotations, the footer, a filter, node properties), its string keys symbols. */
    static byte[] encodeMap(String name, Map<?, ?> value) {
        return encode(Objects.requireNonNull(value, name), true);
    }

    /** A growable buffer of octets. */
    private static final class Writer {
        byte[] buffer = new byte[64];
        int length;

        void reserve(int n) {
            if (length + n > buffer.length) {
                buffer = Arrays.copyOf(buffer, Math.max(buffer.length * 2, length + n));
            }
        }

        void put(int b) {
            reserve(1);
            buffer[length++] = (byte) b;
        }

        void put(byte[] data, int from, int n) {
            reserve(n);
            System.arraycopy(data, from, buffer, length, n);
            length += n;
        }

        void u32(long n) {
            reserve(4);
            for (int shift = 24; shift >= 0; shift -= 8) {
                buffer[length++] = (byte) (n >>> shift);
            }
        }

        void u64(long n) {
            reserve(8);
            for (int shift = 56; shift >= 0; shift -= 8) {
                buffer[length++] = (byte) (n >>> shift);
            }
        }

        byte[] result() {
            return Arrays.copyOf(buffer, length);
        }
    }

    private static void variable(Writer out, int small, int large, byte[] data) {
        if (data.length < 256) {
            out.put(small);
            out.put(data.length);
        } else {
            out.put(large);
            out.u32(data.length);
        }
        out.put(data, 0, data.length);
    }

    private static void encodeInto(Writer out, Object value, boolean symbolKeys) {
        if (value == null) {
            out.put(0x40);
        } else if (value instanceof Boolean) {
            out.put((Boolean) value ? 0x41 : 0x42);
        } else if (value instanceof Symbol) {
            variable(out, 0xa3, 0xb3, ((Symbol) value).value().getBytes(StandardCharsets.US_ASCII));
        } else if (value instanceof Long || value instanceof Integer || value instanceof Short
                || value instanceof Byte) {
            out.put(0x81);
            out.u64(((Number) value).longValue());
        } else if (value instanceof BigInteger) {
            BigInteger n = (BigInteger) value;
            if (n.compareTo(LONG_MIN) >= 0 && n.compareTo(LONG_MAX) <= 0) {
                out.put(0x81);
            } else if (n.signum() >= 0 && n.compareTo(ULONG_MAX) <= 0) {
                out.put(0x80);
            } else {
                throw new IllegalArgumentException(n + " does not fit an AMQP long or ulong");
            }
            out.u64(n.longValue());
        } else if (value instanceof Double || value instanceof Float) {
            out.put(0x82);
            out.u64(Double.doubleToRawLongBits(((Number) value).doubleValue()));
        } else if (value instanceof String) {
            variable(out, 0xa1, 0xb1, ((String) value).getBytes(StandardCharsets.UTF_8));
        } else if (value instanceof byte[]) {
            variable(out, 0xa0, 0xb0, (byte[]) value);
        } else if (value instanceof UUID) {
            UUID uuid = (UUID) value;
            out.put(0x98);
            out.u64(uuid.getMostSignificantBits());
            out.u64(uuid.getLeastSignificantBits());
        } else if (value instanceof List) {
            List<?> list = (List<?>) value;
            if (list.isEmpty()) {
                out.put(0x45);
                return;
            }
            Writer items = new Writer();
            for (Object item : list) {
                encodeInto(items, item, symbolKeys);
            }
            out.put(0xd0);
            out.u32(items.length + 4L);
            out.u32(list.size());
            out.put(items.buffer, 0, items.length);
        } else if (value instanceof Map) {
            Writer body = new Writer();
            int count = 0;
            for (Map.Entry<?, ?> entry : ((Map<?, ?>) value).entrySet()) {
                Object key = entry.getKey();
                encodeInto(body, symbolKeys && key instanceof String ? Symbol.of((String) key) : key, symbolKeys);
                encodeInto(body, entry.getValue(), symbolKeys);
                count += 2;
            }
            out.put(0xd1);
            out.u32(body.length + 4L);
            out.u32(count);
            out.put(body.buffer, 0, body.length);
        } else if (value instanceof Described) {
            out.put(0x00);
            encodeInto(out, ((Described) value).descriptor(), symbolKeys);
            encodeInto(out, ((Described) value).value(), symbolKeys);
        } else {
            throw new IllegalArgumentException(value.getClass().getName() + " has no AMQP encoding");
        }
    }

    // ---- decoding ----

    /**
     * The one value {@code data} encodes.
     *
     * @throws IllegalArgumentException where the octets are not exactly one
     *     value: cut short, followed by more, or of a constructor that is no
     *     AMQP type
     */
    public static Object decode(byte[] data) {
        Objects.requireNonNull(data, "data");
        int[] at = {0};
        Object value = decodeAt(data, at);
        if (at[0] != data.length) {
            throw new IllegalArgumentException("octets follow the value");
        }
        return value;
    }

    private static IllegalArgumentException cutShort() {
        return new IllegalArgumentException("a value is cut short");
    }

    private static void need(byte[] data, int at, int n) {
        if (n < 0 || at + (long) n > data.length) {
            throw cutShort();
        }
    }

    private static long u64(byte[] data, int at) {
        long v = 0;
        for (int i = 0; i < 8; i++) {
            v = (v << 8) | (data[at + i] & 0xFF);
        }
        return v;
    }

    private static long u32(byte[] data, int at) {
        return ((long) (data[at] & 0xFF) << 24) | ((data[at + 1] & 0xFF) << 16) | ((data[at + 2] & 0xFF) << 8)
                | (data[at + 3] & 0xFF);
    }

    /** The width of a fixed-width constructor's value, -1 for another constructor. */
    private static int fixed(int code) {
        switch (code) {
            case 0x50: case 0x51: case 0x52: case 0x53: case 0x54: case 0x55: case 0x56:
                return 1;
            case 0x60: case 0x61:
                return 2;
            case 0x70: case 0x71: case 0x72: case 0x73: case 0x74:
                return 4;
            case 0x80: case 0x81: case 0x82: case 0x83: case 0x84:
                return 8;
            case 0x94: case 0x98:
                return 16;
            default:
                return -1;
        }
    }

    /** The value of the scalar constructor {@code code} at {@code at[0]}, which is moved past it. */
    private static Object scalar(int code, byte[] data, int[] at) {
        switch (code) {
            case 0x40:
                return null;
            case 0x41:
                return Boolean.TRUE;
            case 0x42:
                return Boolean.FALSE;
            case 0x43:
            case 0x44:
                return 0L;
            case 0x45:
                return Collections.emptyList();
            default:
                break;
        }
        int i = at[0];
        int width = fixed(code);
        if (width > 0) {
            need(data, i, width);
            at[0] = i + width;
            switch (code) {
                case 0x56:
                    return data[i] != 0;
                case 0x50:
                case 0x52:
                case 0x53:
                    return (long) (data[i] & 0xFF);
                case 0x51:
                case 0x54:
                case 0x55:
                    return (long) data[i];
                case 0x60:
                    return (long) (((data[i] & 0xFF) << 8) | (data[i + 1] & 0xFF));
                case 0x61:
                    return (long) (short) (((data[i] & 0xFF) << 8) | (data[i + 1] & 0xFF));
                case 0x70:
                    return u32(data, i);
                case 0x71:
                    return (long) (int) u32(data, i);
                case 0x72:
                    return (double) Float.intBitsToFloat((int) u32(data, i));
                case 0x73:
                    return new String(Character.toChars((int) u32(data, i)));
                case 0x80: {
                    long v = u64(data, i);
                    return v >= 0 ? (Object) v : BigInteger.valueOf(v).add(BigInteger.ONE.shiftLeft(64));
                }
                case 0x81:
                case 0x83:
                    return u64(data, i);
                case 0x82:
                    return Double.longBitsToDouble(u64(data, i));
                case 0x98:
                    return new UUID(u64(data, i), u64(data, i + 8));
                default:
                    // decimal32, decimal64, decimal128: their octets
                    return Arrays.copyOfRange(data, i, i + width);
            }
        }
        if (code == 0xa0 || code == 0xa1 || code == 0xa3 || code == 0xb0 || code == 0xb1 || code == 0xb3) {
            boolean four = code >= 0xb0;
            need(data, i, four ? 4 : 1);
            long length = four ? u32(data, i) : data[i] & 0xFF;
            int start = i + (four ? 4 : 1);
            if (start + length > data.length) {
                throw cutShort();
            }
            int end = start + (int) length;
            at[0] = end;
            if (code == 0xa0 || code == 0xb0) {
                return Arrays.copyOfRange(data, start, end);
            }
            String text;
            try {
                text = StandardCharsets.UTF_8.newDecoder().onMalformedInput(CodingErrorAction.REPORT)
                        .onUnmappableCharacter(CodingErrorAction.REPORT)
                        .decode(ByteBuffer.wrap(data, start, end - start)).toString();
            } catch (CharacterCodingException e) {
                throw new IllegalArgumentException("a string is not UTF-8");
            }
            return code == 0xa1 || code == 0xb1 ? text : Symbol.of(text);
        }
        throw new IllegalArgumentException(String.format("constructor 0x%02x is not an AMQP type", code));
    }

    private static Object decodeAt(byte[] data, int[] at) {
        if (at[0] >= data.length) {
            throw cutShort();
        }
        int code = data[at[0]] & 0xFF;
        at[0]++;
        if (code == 0x00) {
            Object descriptor = decodeAt(data, at);
            return new Described(descriptor, decodeAt(data, at));
        }
        if (code == 0xc0 || code == 0xd0 || code == 0xc1 || code == 0xd1 || code == 0xe0 || code == 0xf0) {
            int width = code == 0xc0 || code == 0xc1 || code == 0xe0 ? 1 : 4;
            int i = at[0];
            need(data, i, 2 * width);
            long size = width == 1 ? data[i] & 0xFF : u32(data, i);
            long count = width == 1 ? data[i + width] & 0xFF : u32(data, i + width);
            if (i + width + size > data.length) {
                throw cutShort();
            }
            int end = i + width + (int) size;
            at[0] = i + 2 * width;
            List<Object> items = new ArrayList<Object>();
            if (code == 0xe0 || code == 0xf0) {
                if (at[0] >= data.length) {
                    throw cutShort();
                }
                int element = data[at[0]++] & 0xFF;
                Object descriptor = null;
                boolean described = false;
                if (element == 0x00) {
                    // A described array: the descriptor, then the element constructor.
                    descriptor = decodeAt(data, at);
                    if (at[0] >= data.length) {
                        throw cutShort();
                    }
                    element = data[at[0]++] & 0xFF;
                    described = true;
                }
                for (long n = 0; n < count; n++) {
                    Object item = scalar(element, data, at);
                    items.add(described ? new Described(descriptor, item) : item);
                }
                at[0] = end;
                return Collections.unmodifiableList(items);
            }
            // Every item of a list or a map takes at least its constructor's
            // octet: a count past the octets left is a value cut short.
            if (count > end - at[0]) {
                throw cutShort();
            }
            for (long n = 0; n < count; n++) {
                items.add(decodeAt(data, at));
            }
            at[0] = end;
            if (code == 0xc0 || code == 0xd0) {
                return Collections.unmodifiableList(items);
            }
            if (count % 2 != 0) {
                throw new IllegalArgumentException("a map holds an odd number of values");
            }
            Map<Object, Object> map = new LinkedHashMap<Object, Object>();
            for (int n = 0; n < items.size(); n += 2) {
                Object key = items.get(n);
                map.put(key instanceof Symbol ? key.toString() : key, items.get(n + 1));
            }
            return Collections.unmodifiableMap(map);
        }
        return scalar(code, data, at);
    }

    // ---- what the values of this package share ----

    /** Equality of two decoded or encodable values, byte arrays by their content, at any depth. */
    static boolean same(Object a, Object b) {
        if (a instanceof byte[] && b instanceof byte[]) {
            return Arrays.equals((byte[]) a, (byte[]) b);
        }
        if (a instanceof List && b instanceof List) {
            List<?> x = (List<?>) a;
            List<?> y = (List<?>) b;
            if (x.size() != y.size()) {
                return false;
            }
            Iterator<?> i = x.iterator();
            Iterator<?> j = y.iterator();
            while (i.hasNext()) {
                if (!same(i.next(), j.next())) {
                    return false;
                }
            }
            return true;
        }
        if (a instanceof Map && b instanceof Map) {
            Map<?, ?> x = (Map<?, ?>) a;
            Map<?, ?> y = (Map<?, ?>) b;
            if (x.size() != y.size()) {
                return false;
            }
            for (Map.Entry<?, ?> entry : x.entrySet()) {
                if (!y.containsKey(entry.getKey()) || !same(entry.getValue(), y.get(entry.getKey()))) {
                    return false;
                }
            }
            return true;
        }
        return Objects.equals(a, b);
    }

    /** A hash consistent with {@link #same}. */
    static int hash(Object value) {
        if (value instanceof byte[]) {
            return Arrays.hashCode((byte[]) value);
        }
        if (value instanceof List) {
            int h = 1;
            for (Object item : (List<?>) value) {
                h = 31 * h + hash(item);
            }
            return h;
        }
        if (value instanceof Map) {
            int h = 0;
            for (Map.Entry<?, ?> entry : ((Map<?, ?>) value).entrySet()) {
                h += Objects.hashCode(entry.getKey()) ^ hash(entry.getValue());
            }
            return h;
        }
        return Objects.hashCode(value);
    }

    /** A value as a {@code toString} shows it, bytes by their count. */
    static String show(Object value) {
        if (value instanceof byte[]) {
            return "bytes[" + ((byte[]) value).length + "]";
        }
        if (value instanceof String) {
            return "\"" + value + "\"";
        }
        if (value instanceof Symbol) {
            return "Symbol(" + value + ")";
        }
        return String.valueOf(value);
    }

    static String typeOf(Object value) {
        return value == null ? "null" : value.getClass().getName();
    }
}
