package net.doodleshnookie.weida.amqp;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.OptionalLong;
import java.util.concurrent.TimeUnit;
import net.doodleshnookie.weida.core.Args;

/**
 * The argument checks of this package's values, each refusing what C cannot
 * take where the value is written and naming the argument: a
 * {@link NullPointerException} for a missing one, an
 * {@link IllegalArgumentException} for one the C type cannot hold (the Python
 * package's TypeError and ValueError); and the conversions between the
 * enumerations' names and the library's constants.
 */
final class Values {
    private Values() {}

    static final long U32 = 0xFFFFFFFFL;
    static final int U16 = 0xFFFF;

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

    /** {@code value} within 0 and {@code max}. */
    static long bounded(String name, long value, long max) {
        if (value < 0 || value > max) {
            throw new IllegalArgumentException(name + " is 0 to " + max + ", not " + value);
        }
        return value;
    }

    /** An unsigned 32-bit value: a delivery-id, a credit, a window. */
    static long u32(String name, long value) {
        return bounded(name, value, U32);
    }

    /** A duration in whole milliseconds, refusing a negative one. */
    static long millis(String name, long duration, TimeUnit unit) {
        return Args.millis(name, duration, unit);
    }

    /** The strings of {@code values}, each checked, as an unmodifiable list. */
    static List<String> strings(String name, String... values) {
        Objects.requireNonNull(values, name);
        List<String> out = new ArrayList<String>(values.length);
        for (int i = 0; i < values.length; i++) {
            out.add(text(name + "[" + i + "]", values[i]));
        }
        return Collections.unmodifiableList(out);
    }

    /** What the library handed out (a fresh array no one else holds), unmodifiable. */
    static List<String> listed(String[] values) {
        return Collections.unmodifiableList(Arrays.asList(values));
    }

    /** -1, the natives' none, as empty. */
    static OptionalLong optional(long value) {
        return value < 0 ? OptionalLong.empty() : OptionalLong.of(value);
    }

    /** A tri-state as the ABI takes it: {@code null} is none (-1), not false. */
    static int tristate(Boolean value) {
        return value == null ? -1 : value ? 1 : 0;
    }

    /** A tri-state the ABI returns (1, 0, negative for none). */
    static Boolean tristate(int value) {
        return value < 0 ? null : Boolean.valueOf(value == 1);
    }

    /**
     * The constant of {@code values} named {@code name} in the
     * specification; a name outside the set is refused (kind
     * {@code "Configuration"}, {@code refusal} after the name), never
     * defaulted.
     */
    static <E extends Named> E named(E[] values, String name, String refusal) {
        Objects.requireNonNull(name, "name");
        for (E value : values) {
            if (value.specName().equals(name)) {
                return value;
            }
        }
        throw AmqpException.of(AmqpException.Code.CONFIGURATION, "\"" + name + "\" " + refusal);
    }

    /** "the names are: a, b, c" of {@code values}. */
    static String names(Named[] values) {
        StringBuilder out = new StringBuilder("the names are: ");
        for (int i = 0; i < values.length; i++) {
            out.append(i == 0 ? "" : ", ").append(values[i].specName());
        }
        return out.toString();
    }

    /**
     * The constant of {@code values} the library's {@code value} stands for;
     * one this package does not know is reported as such (kind
     * {@code "Configuration"}) rather than mapped onto one it knows, because
     * guessing is what a caller would then have to un-guess.
     */
    static <E extends Named> E of(E[] values, int value, String what) {
        for (E known : values) {
            if (known.value() == value) {
                return known;
            }
        }
        throw AmqpException.of(AmqpException.Code.CONFIGURATION, "this package does not know the " + what + " "
                + value + "; weida-amqp-jvm is older than libweida_amqp");
    }
}
