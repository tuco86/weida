package net.doodleshnookie.weida.nng;

import java.io.ByteArrayOutputStream;
import java.io.FileInputStream;
import java.io.IOException;
import java.io.InputStream;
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

    /** Bytes, refusing {@code null}. */
    static byte[] bytes(String name, byte[] value) {
        return Objects.requireNonNull(value, name);
    }

    /** A count the library takes as an unsigned integer, refusing a negative one. */
    static long count(String name, long value) {
        if (value < 0) {
            throw new IllegalArgumentException(name + " must not be negative: " + value);
        }
        return value;
    }

    /** A duration in whole milliseconds, refusing a negative one. */
    static long millis(String name, long duration, TimeUnit unit) {
        return Args.millis(name, duration, unit);
    }

    /** -1, the natives' none, as empty. */
    static OptionalLong optional(long value) {
        return value < 0 ? OptionalLong.empty() : OptionalLong.of(value);
    }

    /** Microseconds as whole milliseconds; -1 stays -1. */
    static long millisOfMicros(long micros) {
        return micros < 0 ? -1 : micros / 1000;
    }

    /** The whole file at {@code path}, read now. */
    static byte[] read(String path) throws IOException {
        InputStream in = new FileInputStream(text("path", path));
        try {
            ByteArrayOutputStream out = new ByteArrayOutputStream();
            byte[] buffer = new byte[8192];
            for (int n; (n = in.read(buffer)) > 0; ) {
                out.write(buffer, 0, n);
            }
            return out.toByteArray();
        } finally {
            in.close();
        }
    }
}
