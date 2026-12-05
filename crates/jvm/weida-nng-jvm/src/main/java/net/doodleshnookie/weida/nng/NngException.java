package net.doodleshnookie.weida.nng;

import net.doodleshnookie.weida.core.NativeException;

/**
 * A failed call of libweida_nng (docs/c/README.md R9), the one exception
 * class of this package, a {@link NativeException} like every weida
 * package's. A failure is told apart by {@link #kind()}: NNG's errno, the
 * name of the Python package's exception class for it ({@code "ESTATE"},
 * {@code "ETIMEDOUT"}, {@code "EPEERAUTH"}, ...), and three names for the C
 * ABI's own codes that NNG has none for: {@code "InvalidArgument"} (a value
 * the ABI refuses before the library sees it), {@code "Closed"} (the object
 * was closed in Java, or dropped) and {@code "Panic"}; {@code "NngError"}
 * for a code this package does not know.
 *
 * <p>Four of the library's codes are named like codes of the ABI and mean
 * something else (docs/c/nng.md, "Errors"); the kinds are NNG's names, so
 * {@link Code#OBJECT_CLOSED} is {@code "ECLOSED"} (the socket was closed by
 * its {@code closeSocket()} or a shutdown), {@link Code#INVALID_VALUE}
 * {@code "EINVAL"}, {@link Code#WOULD_BLOCK} {@code "EAGAIN"} (a
 * {@code recvNowait} with nothing queued) and {@link Code#INTERRUPTED}
 * {@code "EINTR"}. The caller's own wait giving up, the ABI's
 * {@link Code#AGAIN}, is {@code "ETIMEDOUT"}, as the library's bounds are.
 */
public final class NngException extends NativeException {
    private static final long serialVersionUID = 1L;

    /**
     * One constant per status code of libweida_nng (R9), the
     * {@code WEIDA_NNG_E*} name without its prefix and E: the 23 variants of
     * the library, then the ABI's five.
     */
    public enum Code {
        /** The object is in the wrong state for the call: a reply nobody asked for. */
        STATE(1, "ESTATE"),
        /** A bound the library kept ran out: {@code sendTimeout}, {@code recvTimeout}, a survey's deadline. */
        TIMEDOUT(2, "ETIMEDOUT"),
        /** The socket, pipe, context or dialler was closed by its close or a shutdown. */
        OBJECT_CLOSED(3, "ECLOSED"),
        /** A message is larger than {@code recvMaxSize} allows. */
        MSGSIZE(4, "EMSGSIZE"),
        /** Nothing listens at the address. */
        CONNREFUSED(5, "ECONNREFUSED"),
        /** The connection was aborted. */
        CONNABORTED(6, "ECONNABORTED"),
        /** The peer reset the connection. */
        CONNRESET(7, "ECONNRESET"),
        /** The address cannot be reached. */
        UNREACHABLE(8, "EUNREACHABLE"),
        /** The address is already bound. */
        ADDRINUSE(9, "EADDRINUSE"),
        /** The address is not one this library accepts. */
        ADDRINVAL(10, "EADDRINVAL"),
        /** A transport, an option or a call this library refuses, the reason in the message. */
        NOTSUP(11, "ENOTSUP"),
        /** A value the library refuses where it is configured. */
        INVALID_VALUE(12, "EINVAL"),
        /** The operation would have blocked and the caller asked it not to. */
        WOULD_BLOCK(13, "EAGAIN"),
        /** A protocol error: a peer that may not pair, or a malformed header. */
        PROTO(14, "EPROTO"),
        /** The peer failed authentication: its certificate, or a rejected pipe event. */
        PEERAUTH(15, "EPEERAUTH"),
        /** The operating system refused permission. */
        PERM(16, "EPERM"),
        /** There is no such entry: an unsubscribe of a prefix not held. */
        NOENT(17, "ENOENT"),
        /** The option can be read and not written. */
        READONLY(18, "EREADONLY"),
        /** The option can be written and not read: a TLS key. */
        WRITEONLY(19, "EWRITEONLY"),
        /** The operation was aborted because its object was closed under it. */
        CANCELED(20, "ECANCELED"),
        /** The operation was interrupted. */
        INTERRUPTED(21, "EINTR"),
        /** A resource ceiling was reached: the context's sockets, the OS's descriptors or threads. */
        NOFILES(22, "ENOFILES"),
        /** The operating system failed in a way no other name describes. */
        SYSERR(23, "ESYSERR"),
        /** The caller's own wait gave up: nothing was ready within the timeout. */
        AGAIN(NativeException.EAGAIN, "ETIMEDOUT"),
        /** A signal reached the waiting thread. */
        INTR(NativeException.EINTR, "EINTR"),
        /** A NULL, an invalid string or an out-of-range argument, refused by the ABI. */
        INVAL(NativeException.EINVAL, "InvalidArgument"),
        /** The object was closed, spent or consumed. */
        CLOSED(NativeException.ECLOSED, "Closed"),
        /** The library caught a panic. */
        PANIC(NativeException.EPANIC, "Panic");

        private final int errno;
        private final String kind;

        Code(int errno, String kind) {
            this.errno = errno;
            this.kind = kind;
        }

        /** The positive {@code WEIDA_NNG_E*} value. */
        public int errno() {
            return errno;
        }

        /** The R9 constant's name, e.g. {@code WEIDA_NNG_ESTATE}. */
        public String constantName() {
            return "WEIDA_NNG_E" + name();
        }

        /** The constant of a positive {@code WEIDA_NNG_E*} value, or {@code null} for one this package does not know. */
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

    /**
     * The failure {@code errno} with what its record said: {@code message}
     * the library's text, which starts with {@code condition}
     * ({@code "NNG_ESTATE: ..."}), and {@code condition} NNG's name for the
     * failure ({@code null} for none). The message keeps what follows the
     * condition. Called by the JNI glue; the signature is cached in its
     * glue_init.
     */
    NngException(int errno, String message, String condition) {
        super(errno, withoutCondition(message, condition));
        this.condition = condition;
    }

    private static String withoutCondition(String message, String condition) {
        if (message == null) {
            return "";
        }
        if (condition != null && message.startsWith(condition + ": ")) {
            return message.substring(condition.length() + 2);
        }
        return message;
    }

    /** A failure no C call recorded: its text is libweida_nng's. */
    static NngException of(int errno) {
        return new NngException(errno, Native.strerror(errno), null);
    }

    /** A failure no C call recorded, with its own text. */
    static NngException of(Code code, String message) {
        return new NngException(code.errno, message, null);
    }

    /**
     * {@code "EAGAIN"} as NNG says it, for a {@code recvNowait} with nothing
     * to take (the ABI's own EAGAIN is the caller's wait giving up, and is
     * {@code "ETIMEDOUT"}).
     */
    static NngException wouldBlock() {
        return new NngException(Code.WOULD_BLOCK.errno, "the operation would block", "NNG_EAGAIN");
    }

    /** The code, or {@code null} for a value this package does not know ({@link #errno()} has it). */
    public Code code() {
        return Code.of(errno());
    }

    /**
     * What failed: the name of the Python package's exception class for it,
     * NNG's errno ({@code "ESTATE"}) or the ABI's ({@code "Closed"});
     * {@code "NngError"} for a code this package does not know.
     */
    public String kind() {
        Code code = code();
        return code == null ? "NngError" : code.kind;
    }

    /** NNG's name for the failure ({@code "NNG_ESTATE"}) when the library names one; otherwise {@code null}. */
    public String condition() {
        return condition;
    }
}
