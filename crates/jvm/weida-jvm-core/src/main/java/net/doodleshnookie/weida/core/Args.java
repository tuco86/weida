package net.doodleshnookie.weida.core;

import java.util.Objects;
import java.util.concurrent.TimeUnit;

/**
 * The argument checks of the packages' APIs, each refusing what C cannot take
 * before C sees it and naming the argument.
 *
 * <p>Not API: public only for the weida packages built on this core.
 */
public final class Args {
    private Args() {}

    /** {@code buf[off, off + len)} lies inside {@code buf}, which is not {@code null}. */
    public static void checkRange(byte[] buf, int off, int len) {
        Objects.requireNonNull(buf, "buf");
        if (off < 0 || len < 0 || len > buf.length - off) {
            throw new IndexOutOfBoundsException("off " + off + ", len " + len + ", length " + buf.length);
        }
    }

    /** {@code value}, refusing a negative one. */
    public static int nonNegative(String name, int value) {
        if (value < 0) {
            throw new IllegalArgumentException(name + " must not be negative: " + value);
        }
        return value;
    }

    /** A duration in whole milliseconds, refusing a negative one; one past {@code Long.MAX_VALUE} ms is that. */
    public static long millis(String name, long duration, TimeUnit unit) {
        Objects.requireNonNull(unit, "unit");
        if (duration < 0) {
            throw new IllegalArgumentException(name + " must not be negative: " + duration);
        }
        return unit.toMillis(duration);
    }

    /** {@code values}, refusing a {@code null} array or element and naming it {@code name[i]}. */
    public static <T> T[] elements(String name, T[] values) {
        Objects.requireNonNull(values, name);
        for (int i = 0; i < values.length; i++) {
            if (values[i] == null) {
                throw new NullPointerException(name + "[" + i + "]");
            }
        }
        return values;
    }
}
