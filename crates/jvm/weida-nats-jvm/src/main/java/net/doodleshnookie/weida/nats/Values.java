package net.doodleshnookie.weida.nats;

import java.util.AbstractMap;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.OptionalLong;
import java.util.concurrent.TimeUnit;

/**
 * The argument checks of this package, each refusing where the value is
 * given and naming the argument, as the Python package's {@code _convert}
 * does: a {@link NullPointerException} for a missing value, an
 * {@link IllegalArgumentException} for a string holding a NUL (Python's
 * {@code TypeError} and {@code ValueError}), and a {@link NatsException} of
 * kind {@code "Configuration"} for a number the library would not accept as
 * a duration or a bound: the class an unusable configuration raises in every
 * nats package.
 */
final class Values {
    private Values() {}

    static final byte[] EMPTY = new byte[0];

    /** The largest unsigned 32-bit value, for the options of that C type. */
    static final long U32 = 0xFFFFFFFFL;

    /**
     * The largest queue length handed to the library:
     * {@code subscriptionQueue}, {@code outgoingQueue} and
     * {@code requestMany}'s {@code maxReplies}. The library builds bounded
     * channels of that capacity and a channel cannot hold more than
     * {@code usize::MAX >> 3}; it refuses a larger one itself, and this
     * refuses it where it is given.
     */
    static final long MAX_QUEUE = (1L << 61) - 1;

    /** The {@code "Configuration"} failure of a value this package refuses. */
    static NatsException refused(String message) {
        return NatsException.of(NatsException.Code.CONFIGURATION, message);
    }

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

    /**
     * A duration in whole milliseconds of {@code unit} (truncated), refusing
     * a negative one with {@code "Configuration"}; one past
     * {@code Long.MAX_VALUE} ms is that.
     */
    static long millis(String name, long duration, TimeUnit unit) {
        Objects.requireNonNull(unit, "unit");
        if (duration < 0) {
            throw refused(name + " must be a non-negative duration, not " + duration + " " + unit);
        }
        return unit.toMillis(duration);
    }

    /** {@code value} within 0 and {@code max}, else {@code "Configuration"}. */
    static long count(String name, long value, long max) {
        if (value < 0 || value > max) {
            throw refused(name + " is 0 to " + max + ", not " + value);
        }
        return value;
    }

    /**
     * A header argument as name, value, name, value, in order: the pairs of
     * a list (which can repeat a name) or of a map's entry set (whose order
     * is the map's), each half checked.
     */
    static String[] flat(Iterable<? extends Map.Entry<String, String>> headers) {
        List<String> out = new ArrayList<String>();
        int i = 0;
        for (Map.Entry<String, String> pair : headers) {
            Objects.requireNonNull(pair, "headers[" + i + "]");
            out.add(text("header name", pair.getKey()));
            out.add(text("header value", pair.getValue()));
            i++;
        }
        return out.toArray(new String[0]);
    }

    /** name, value, name, value as unmodifiable pairs. */
    static List<Map.Entry<String, String>> pairs(String[] flat) {
        List<Map.Entry<String, String>> out = new ArrayList<Map.Entry<String, String>>(flat.length / 2);
        for (int i = 0; i + 1 < flat.length; i += 2) {
            out.add(new AbstractMap.SimpleImmutableEntry<String, String>(flat[i], flat[i + 1]));
        }
        return Collections.unmodifiableList(out);
    }

    /** -1, the natives' none, as empty. */
    static OptionalLong optional(long value) {
        return value < 0 ? OptionalLong.empty() : OptionalLong.of(value);
    }
}
