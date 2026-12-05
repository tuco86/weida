package net.doodleshnookie.weida.http;

import java.util.Objects;
import java.util.OptionalLong;
import java.util.concurrent.TimeUnit;
import net.doodleshnookie.weida.core.Args;

/**
 * The argument checks of this package's values, each refusing what C cannot
 * take where the value is written and naming the argument: a
 * {@link NullPointerException} for a missing one, an
 * {@link IllegalArgumentException} for one the C type cannot hold (the
 * Python package's TypeError and ValueError).
 */
final class Values {
    private Values() {}

    /** How long a wait with no timeout waits: 146 years. */
    static final long FOREVER_NANOS = Long.MAX_VALUE >> 1;

    /** The largest unsigned 32-bit value, a window's or a frame size's type. */
    static final long U32 = 0xFFFFFFFFL;

    /** {@code value}, refusing {@code null} and a NUL character, which a C string cannot carry. */
    static String text(String name, String value) {
        Objects.requireNonNull(value, name);
        if (value.indexOf('\0') >= 0) {
            throw new IllegalArgumentException(name + " holds a NUL character, which a C string cannot carry");
        }
        return value;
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

    /** -1, the natives' none, as empty. */
    static OptionalLong optional(long value) {
        return value < 0 ? OptionalLong.empty() : OptionalLong.of(value);
    }

    /** A status as the 16 bits the ABI takes: the library judges 100 to 999. */
    static int status(int status) {
        if (status < 0 || status > 0xFFFF) {
            throw new IllegalArgumentException("a status is 0 to 65535 before the library judges it, not " + status);
        }
        return status;
    }

    /** "http" or "https" of a {@code WEIDA_HTTP_SCHEME_*} code. */
    static String scheme(int code) {
        return code == Http.constant("WEIDA_HTTP_SCHEME_HTTPS") ? "https" : "http";
    }
}
