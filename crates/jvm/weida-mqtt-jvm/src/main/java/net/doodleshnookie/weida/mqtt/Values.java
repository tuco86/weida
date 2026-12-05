package net.doodleshnookie.weida.mqtt;

import java.util.AbstractMap;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.OptionalInt;
import java.util.OptionalLong;
import java.util.concurrent.TimeUnit;
import net.doodleshnookie.weida.core.Args;

/**
 * The argument checks of this package's values, each refusing what C cannot
 * take or the protocol forbids where the value is written and naming the
 * argument: a {@link NullPointerException} for a missing one, an
 * {@link IllegalArgumentException} for one the C type or the protocol
 * cannot hold (the Python package's TypeError and ValueError).
 */
final class Values {
    private Values() {}

    static final byte[] EMPTY = new byte[0];

    /** {@code value}, refusing {@code null} and a NUL character, which a C string cannot carry. */
    static String text(String name, String value) {
        Objects.requireNonNull(value, name);
        if (value.indexOf('\0') >= 0) {
            throw new IllegalArgumentException(name + " holds a NUL character, which a C string cannot carry");
        }
        return value;
    }

    /** {@link #text}, with {@code null} for none. */
    static String optionalText(String name, String value) {
        return value == null ? null : text(name, value);
    }

    /** {@code qos}, refusing what is not 0, 1 or 2. */
    static int qos(int qos) {
        if (qos < 0 || qos > 2) {
            throw new IllegalArgumentException("QoS is 0, 1 or 2; " + qos + " is not one ([MQTT-3.3.1-4])");
        }
        return qos;
    }

    /** A duration in whole milliseconds, refusing a negative one. */
    static long millis(String name, long duration, TimeUnit unit) {
        return Args.millis(name, duration, unit);
    }

    /** {@code value} within 0 and {@code max}. */
    static long bounded(String name, long value, long max) {
        if (value < 0 || value > max) {
            throw new IllegalArgumentException(name + " is 0 to " + max + ", not " + value);
        }
        return value;
    }

    /** One User Property, both halves checked. */
    static Map.Entry<String, String> pair(String name, String key, String value) {
        return new AbstractMap.SimpleImmutableEntry<String, String>(text(name + " name", key),
                text(name + " value", value));
    }

    /** {@code pairs} as name, value, name, value, as the natives take them. */
    static String[] flat(List<Map.Entry<String, String>> pairs) {
        String[] out = new String[pairs.size() * 2];
        int i = 0;
        for (Map.Entry<String, String> pair : pairs) {
            out[i++] = pair.getKey();
            out[i++] = pair.getValue();
        }
        return out;
    }

    /** name, value, name, value as unmodifiable pairs. */
    static List<Map.Entry<String, String>> pairs(String[] flat) {
        List<Map.Entry<String, String>> out = new ArrayList<Map.Entry<String, String>>(flat.length / 2);
        for (int i = 0; i + 1 < flat.length; i += 2) {
            out.add(new AbstractMap.SimpleImmutableEntry<String, String>(flat[i], flat[i + 1]));
        }
        return Collections.unmodifiableList(out);
    }

    /** A copy of a builder's list, unmodifiable. */
    static <T> List<T> frozen(List<T> list) {
        return Collections.unmodifiableList(new ArrayList<T>(list));
    }

    /** -1, the natives' none, as empty. */
    static OptionalLong optional(long value) {
        return value < 0 ? OptionalLong.empty() : OptionalLong.of(value);
    }

    /** -1, the natives' none, as empty. */
    static OptionalInt optional(int value) {
        return value < 0 ? OptionalInt.empty() : OptionalInt.of(value);
    }
}
