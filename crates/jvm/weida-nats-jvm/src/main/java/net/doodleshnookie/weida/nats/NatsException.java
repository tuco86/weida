package net.doodleshnookie.weida.nats;

import java.util.Locale;
import java.util.OptionalInt;
import java.util.OptionalLong;
import net.doodleshnookie.weida.core.NativeException;

/**
 * A failed call of libweida_nats (docs/c/README.md R9), the one exception
 * class of this package, a {@link NativeException} like every weida
 * package's. A failure is told apart by {@link #kind()}: the name of the
 * Python package's exception class for it, which is the CamelCase of the
 * library's constant ({@code WEIDA_NATS_ENO_RESPONDERS} is
 * {@code "NoResponders"}, {@code WEIDA_NATS_EREQUEST_TIMEOUT}
 * {@code "RequestTimeout"}), and for the C ABI's own codes
 * {@code "RequestTimeout"} (the caller's own wait giving up),
 * {@code "Interrupted"}, {@code "InvalidArgument"}, {@code "Closed"} and
 * {@code "Panic"}; {@code "NatsError"} for a code this package does not know.
 *
 * <p>The two failures of request-reply are two kinds on purpose:
 * {@code "NoResponders"} is the 503 that says nobody was subscribed, now;
 * {@code "RequestTimeout"} is a window that closed on a subject somebody may
 * well have been listening to. A caller that retries needs to tell them
 * apart.
 */
public final class NatsException extends NativeException {
    private static final long serialVersionUID = 1L;

    /** One constant per status code of libweida_nats (R9), the {@code WEIDA_NATS_E*} name without its prefix and E. */
    public enum Code {
        IO(1),
        RUNTIME(2),
        DECODE(3),
        ENCODE(4),
        PROTOCOL(5),
        SERVER(6),
        AUTHENTICATION_REQUIRED(7),
        NONCE_MISSING(8),
        SIGNATURE(9),
        TLS_REQUIRED(10),
        TLS_UNSUPPORTED(11),
        TLS(12),
        PAYLOAD_TOO_LARGE(13),
        CONTROL_LINE_TOO_LONG(14),
        HEADERS_UNSUPPORTED(15),
        NO_RESPONDERS(16),
        REQUEST_TIMEOUT(17),
        STALE_CONNECTION(18),
        HANDSHAKE_TIMEOUT(19),
        WRITE_TIMEOUT(20),
        CONNECTION_GONE(21),
        TOO_MANY_SUBSCRIPTIONS(22),
        TOO_MANY_PENDING_REQUESTS(23),
        INVALID_SUBJECT(24),
        CONFIGURATION(25),
        /** The wait gave up: nothing was ready within the timeout. */
        AGAIN(NativeException.EAGAIN, "RequestTimeout"),
        /** A signal reached the waiting thread. */
        INTR(NativeException.EINTR, "Interrupted"),
        /** A NULL, an invalid string or an out-of-range argument. */
        INVAL(NativeException.EINVAL, "InvalidArgument"),
        /** The object was closed, spent or consumed. */
        CLOSED(NativeException.ECLOSED, "Closed"),
        /** The library caught a panic. */
        PANIC(NativeException.EPANIC, "Panic");

        private final int errno;
        private final String kind;

        /** A code of the library itself: its kind is the CamelCase of its name. */
        Code(int errno) {
            this.errno = errno;
            StringBuilder camel = new StringBuilder();
            for (String word : name().split("_")) {
                camel.append(word.charAt(0)).append(word.substring(1).toLowerCase(Locale.ROOT));
            }
            this.kind = camel.toString();
        }

        Code(int errno, String kind) {
            this.errno = errno;
            this.kind = kind;
        }

        /** The positive {@code WEIDA_NATS_E*} value. */
        public int errno() {
            return errno;
        }

        /** The R9 constant's name, e.g. {@code WEIDA_NATS_ENO_RESPONDERS}. */
        public String constantName() {
            return "WEIDA_NATS_E" + name();
        }

        /** The {@link NatsException#kind()} of a failure of this code. */
        public String kind() {
            return kind;
        }

        /** The constant of a positive {@code WEIDA_NATS_E*} value, or {@code null} for one this package does not know. */
        public static Code of(int errno) {
            for (Code code : values()) {
                if (code.errno == errno) {
                    return code;
                }
            }
            return null;
        }
    }

    private final String condition;
    private final long max;
    private final int osCode;

    /**
     * The failure {@code errno} with what its record said: {@code condition}
     * the rule or step that failed ({@code null} for none), {@code max} the
     * bound that was exceeded (negative for none), {@code osCode} the OS
     * error (0 for none). Called by the JNI glue; the signature is cached in
     * its glue_init.
     */
    NatsException(int errno, String message, String condition, long max, int osCode) {
        super(errno, message);
        this.condition = condition;
        this.max = max;
        this.osCode = errno == Code.IO.errno && osCode != 0 ? osCode : 0;
    }

    /** A failure no C call recorded: its text is libweida_nats's. */
    static NatsException of(int errno) {
        return new NatsException(errno, Native.strerror(errno), null, -1, 0);
    }

    /** A failure no C call recorded, with its own text. */
    static NatsException of(Code code, String message) {
        return new NatsException(code.errno, message, null, -1, 0);
    }

    /** The code, or {@code null} for a value this package does not know ({@link #errno()} has it). */
    public Code code() {
        return Code.of(errno());
    }

    /**
     * What failed: the name of the Python package's exception class for it,
     * e.g. {@code "NoResponders"}; {@code "NatsError"} for a code this
     * package does not know.
     */
    public String kind() {
        Code code = code();
        return code == null ? "NatsError" : code.kind;
    }

    /**
     * The rule or step that failed, where the library names one: a subject's
     * broken rule, the server's {@code -ERR} sentence, the handshake step
     * that was waiting; otherwise {@code null}.
     */
    public String condition() {
        return condition;
    }

    /** The bound that was exceeded, where there is one: the server's {@code max_payload}, a table's size. */
    public OptionalLong max() {
        return max < 0 ? OptionalLong.empty() : OptionalLong.of(max);
    }

    /** The raw OS error of an {@code Io} failure, when there was one. */
    public OptionalInt osCode() {
        return osCode != 0 ? OptionalInt.of(osCode) : OptionalInt.empty();
    }
}
