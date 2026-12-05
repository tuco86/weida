package net.doodleshnookie.weida.http;

import java.util.OptionalInt;
import java.util.OptionalLong;
import net.doodleshnookie.weida.core.NativeException;

/**
 * A failed call of libweida_http (docs/c/README.md R9), the one exception
 * class of this package, a {@link NativeException} like every weida
 * package's. The Rust library's {@code Error} has 14 variants; a failure is
 * told apart by {@link #kind()}, the name of the Python package's exception
 * class for it: {@code "Io"}, {@code "Runtime"}, {@code "DecodeError"},
 * {@code "EncodeError"}, {@code "Tls"}, {@code "Timeout"},
 * {@code "ProtocolError"}, {@code "Reset"}, {@code "GoingAway"},
 * {@code "ConnectionClosed"}, {@code "TooLarge"}, {@code "Unsupported"},
 * {@code "Configuration"}, {@code "InvalidUrl"}, and for the C ABI's own
 * codes {@code "Timeout"} (the caller's own wait giving up),
 * {@code "Interrupted"}, {@code "InvalidArgument"}, {@code "Closed"} and
 * {@code "Panic"}; {@code "HttpError"} for a code this package does not
 * know.
 *
 * <p>What the library names beyond its text is a field, each only on the
 * kind that carries it: {@link #condition()} (the step of a
 * {@code "Timeout"}, the feature of an {@code "Unsupported"}),
 * {@link #osCode()} (an {@code "Io"}), {@link #reasonCode()} (a
 * {@code "Reset"}'s stream reset code) and {@link #max()} (a
 * {@code "TooLarge"}'s cap).
 */
public final class HttpException extends NativeException {
    private static final long serialVersionUID = 1L;

    /** One constant per status code of libweida_http (R9), the {@code WEIDA_HTTP_E*} name without its prefix and E. */
    public enum Code {
        /** The transport failed; {@link HttpException#osCode()} is the OS error when there was one. */
        IO(1),
        /** The reactor, the resolver or a task failed, or the context could not be created. */
        RUNTIME(2),
        /** The peer sent octets the codec refused. */
        DECODE(3),
        /** A value this side was asked to send cannot be encoded: a method or field name that is not a token, a field value the wire cannot carry. */
        ENCODE(4),
        /** The TLS handshake or configuration failed, including TLS material the library refuses. */
        TLS(5),
        /** A step of a request ran out; {@link HttpException#condition()} names it. */
        TIMEOUT(6),
        /** The peer broke HTTP, or this side was asked to send what the protocol forbids. */
        PROTOCOL(7),
        /** The peer reset the stream; {@link HttpException#reasonCode()} is the error code. */
        RESET(8),
        /** The request was not processed (GOAWAY or a refused stream): it is safe to send again. */
        GOING_AWAY(9),
        /** The connection or the server is closed, or a body writer or open request was already finished. */
        CONNECTION_CLOSED(10),
        /** A body is longer than the caller's cap; {@link HttpException#max()} is the cap. */
        TOO_LARGE(11),
        /** A feature this library does not offer; {@link HttpException#condition()} names it. */
        UNSUPPORTED(12),
        /** A value is unusable: an option the library refuses, a connection-specific field, {@code https} without TLS terms. */
        CONFIGURATION(13),
        /** A URL this client cannot request. */
        INVALID_URL(14),
        /** The wait gave up: nothing was ready within the timeout. */
        AGAIN(NativeException.EAGAIN),
        /** A signal reached the waiting thread. */
        INTR(NativeException.EINTR),
        /** A NULL, an invalid string or an out-of-range argument. */
        INVAL(NativeException.EINVAL),
        /** The object was closed, spent or consumed. */
        CLOSED(NativeException.ECLOSED),
        /** The library caught a panic. */
        PANIC(NativeException.EPANIC);

        private final int errno;

        Code(int errno) {
            this.errno = errno;
        }

        /** The positive {@code WEIDA_HTTP_E*} value. */
        public int errno() {
            return errno;
        }

        /** The R9 constant's name, e.g. {@code WEIDA_HTTP_ETOO_LARGE}. */
        public String constantName() {
            return "WEIDA_HTTP_E" + name();
        }

        /** The constant of a positive {@code WEIDA_HTTP_E*} value, or {@code null} for one this package does not know. */
        public static Code of(int errno) {
            for (Code code : values()) {
                if (code.errno == errno) {
                    return code;
                }
            }
            return null;
        }

        /** The name of the Python package's exception class for this code. */
        String kind() {
            switch (this) {
                case IO:
                    return "Io";
                case RUNTIME:
                    return "Runtime";
                case DECODE:
                    return "DecodeError";
                case ENCODE:
                    return "EncodeError";
                case TLS:
                    return "Tls";
                case TIMEOUT:
                case AGAIN:
                    // The caller's own wait giving up is what Timeout means
                    // to the caller of a wait with a deadline.
                    return "Timeout";
                case PROTOCOL:
                    return "ProtocolError";
                case RESET:
                    return "Reset";
                case GOING_AWAY:
                    return "GoingAway";
                case CONNECTION_CLOSED:
                    return "ConnectionClosed";
                case TOO_LARGE:
                    return "TooLarge";
                case UNSUPPORTED:
                    return "Unsupported";
                case CONFIGURATION:
                    return "Configuration";
                case INVALID_URL:
                    return "InvalidUrl";
                case INTR:
                    return "Interrupted";
                case INVAL:
                    return "InvalidArgument";
                case CLOSED:
                    return "Closed";
                case PANIC:
                    return "Panic";
                default:
                    return "HttpError";
            }
        }
    }

    private final String kind;
    private final String condition;
    private final int osCode;
    private final int reasonCode;
    private final long max;

    /**
     * The failure {@code errno} with what its record said: {@code condition}
     * the step or feature the library names ({@code null} for none),
     * {@code osCode} the OS error (0 for none), {@code reason} the stream
     * reset code (negative for none) and {@code max} the cap (negative for
     * none), each kept only on the kind that carries it, as the Python
     * package's {@code _errors.build}. Called by the JNI glue; the signature
     * is cached in its glue_init.
     */
    HttpException(int errno, String message, String condition, int osCode, int reason, long max) {
        super(errno, message);
        Code code = Code.of(errno);
        this.kind = code != null ? code.kind() : "HttpError";
        this.condition = condition;
        this.osCode = code == Code.IO ? osCode : 0;
        this.reasonCode = code == Code.RESET && reason >= 0 ? reason : -1;
        this.max = code == Code.TOO_LARGE && max >= 0 ? max : -1;
    }

    /** A failure no C call recorded: its text is libweida_http's. */
    static HttpException of(int errno) {
        return new HttpException(errno, Native.strerror(errno), null, 0, -1, -1);
    }

    /** A failure no C call recorded, with its own text. */
    static HttpException of(Code code, String message) {
        return new HttpException(code.errno, message, null, 0, -1, -1);
    }

    /** A {@code "TooLarge"} with {@code max} the caller's cap. */
    static HttpException tooLarge(String message, long max) {
        return new HttpException(Code.TOO_LARGE.errno, message, null, 0, -1, max);
    }

    /** {@code e} with {@code max} the cap the caller named, where the library applied what was left of it. */
    static HttpException capped(HttpException e, long max) {
        if (e.code() != Code.TOO_LARGE) {
            return e;
        }
        HttpException capped = new HttpException(e.errno(), e.getMessage(), e.condition, 0, -1, max);
        capped.setStackTrace(e.getStackTrace());
        return capped;
    }

    /** The code, or {@code null} for a value this package does not know ({@link #errno()} has it). */
    public Code code() {
        return Code.of(errno());
    }

    /**
     * What failed: the name of the Python package's exception class for it,
     * e.g. {@code "TooLarge"}; {@code "HttpError"} for a code this package
     * does not know.
     */
    public String kind() {
        return kind;
    }

    /** The step of a {@code "Timeout"} or the feature of an {@code "Unsupported"}, when the library names one; otherwise {@code null}. */
    public String condition() {
        return condition;
    }

    /** The raw OS error of an {@code "Io"} failure, when there was one. */
    public OptionalInt osCode() {
        return osCode != 0 ? OptionalInt.of(osCode) : OptionalInt.empty();
    }

    /** The stream reset code of a {@code "Reset"} (HTTP/2's RST_STREAM or HTTP/3's stream reset, saturated to an int). */
    public OptionalInt reasonCode() {
        return reasonCode >= 0 ? OptionalInt.of(reasonCode) : OptionalInt.empty();
    }

    /** The cap of a {@code "TooLarge"}, in bytes: the one the caller named. */
    public OptionalLong max() {
        return max >= 0 ? OptionalLong.of(max) : OptionalLong.empty();
    }
}
