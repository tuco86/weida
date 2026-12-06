package net.doodleshnookie.weida.zmq;

import net.doodleshnookie.weida.core.NativeException;

/**
 * A failed call of libweida_zmq (docs/c/README.md R9), the one exception
 * class of this package, a {@link NativeException} like every weida
 * package's. libzmq's errno vocabulary is {@link #kind()}: the name of the
 * Python package's exception class for the failure ({@code "EFSM"},
 * {@code "EAGAIN"}, {@code "ENOTSOCK"}, ...; {@code "InvalidArgument"},
 * {@code "Closed"}, {@code "Panic"} and {@code "Interrupted"} for the C
 * ABI's own codes; {@code "ZmqError"} for a code this package does not
 * know), so {@code except weida_zmq.EFSM} is
 * {@code if ("EFSM".equals(e.kind()))}.
 *
 * <p>Two EAGAINs, one kind: {@link #expired()} is true for the caller's own
 * wait giving up (the timeout of a blocking call), false for the library's
 * ({@code ZMQ_SNDTIMEO} or {@code ZMQ_RCVTIMEO} that ran out, a call told not
 * to wait that would have, a monitor that dropped events), which names its
 * errno in {@link #zmqErrno()}.
 */
public final class ZmqException extends NativeException {
    private static final long serialVersionUID = 1L;

    /** One constant per status code of libweida_zmq (R9), the {@code WEIDA_ZMQ_*} name without its prefix. */
    public enum Code {
        /** The socket is out of step with its pattern (a REQ that must receive). */
        EFSM(1, "EFSM"),
        /** The context was shut down. */
        ETERM(2, "ETERM"),
        /** A message cannot be routed: a ROUTER with {@code ZMQ_ROUTER_MANDATORY} and no such peer. */
        EHOSTUNREACH(3, "EHOSTUNREACH"),
        /** The context's socket ceiling ({@code ZMQ_MAX_SOCKETS}) is reached. */
        EMFILE(4, "EMFILE"),
        /** An endpoint, an option or a value the library refuses: libzmq's EINVAL. */
        EINVALID_VALUE(5, "EINVAL"),
        /** A transport this library does not implement. */
        EPROTONOSUPPORT(6, "EPROTONOSUPPORT"),
        /** The peer speaks something this socket cannot pair with; not a ZAP message. */
        ENOCOMPATPROTO(7, "ENOCOMPATPROTO"),
        /** A ZAP handler refused the connection. */
        EACCES(8, "EACCES"),
        /** The endpoint is bound already. */
        EADDRINUSE(9, "EADDRINUSE"),
        /** The address cannot be bound on this host. */
        EADDRNOTAVAIL(10, "EADDRNOTAVAIL"),
        /** The socket is closed or split. */
        ENOTSOCK(11, "ENOTSOCK"),
        /** A call of the library that the operating system interrupted: libzmq's EINTR. */
        EINTERRUPTED(12, "EINTR"),
        /** No reactor thread could be made, or none is ambient. */
        EMTHREAD(13, "EMTHREAD"),
        /** A message exceeds {@code ZMQ_MAXMSGSIZE}. */
        EMSGSIZE(14, "EMSGSIZE"),
        /** The operation is not supported by this socket type. */
        ENOTSUP(15, "ENOTSUP"),
        /** A connect or a handshake ran out its bound. */
        ETIMEDOUT(16, "ETIMEDOUT"),
        /** The endpoint named is not one this socket bound or connected. */
        ENOENT(17, "ENOENT"),
        /** The operating system reported something else; the text carries it. */
        EIO(18, "EIO"),
        /** Would have blocked: the caller's wait gave up, or the library's own EAGAIN. */
        EAGAIN(NativeException.EAGAIN, "EAGAIN"),
        /** A signal reached the waiting thread. */
        EINTR(NativeException.EINTR, "Interrupted"),
        /** A NULL, an invalid string or an out-of-range argument. */
        EINVAL(NativeException.EINVAL, "InvalidArgument"),
        /** The object was closed, spent or consumed. */
        ECLOSED(NativeException.ECLOSED, "Closed"),
        /** The library caught a panic. */
        EPANIC(NativeException.EPANIC, "Panic");

        private final int errno;
        private final String kind;

        Code(int errno, String kind) {
            this.errno = errno;
            this.kind = kind;
        }

        /** The positive {@code WEIDA_ZMQ_E*} value. */
        public int errno() {
            return errno;
        }

        /** The R9 constant's name, e.g. {@code WEIDA_ZMQ_EFSM}. */
        public String constantName() {
            return "WEIDA_ZMQ_" + name();
        }

        /** The kind of a failure of this code: the Python package's class name. */
        public String kind() {
            return kind;
        }

        /** The constant of a positive {@code WEIDA_ZMQ_E*} value, or {@code null} for one this package does not know. */
        public static Code of(int errno) {
            for (Code code : values()) {
                if (code.errno == errno) {
                    return code;
                }
            }
            return null;
        }
    }

    private final String zmqErrno;

    /**
     * The failure {@code errno} with what its record said: the library's
     * text, which loses its leading errno name ({@code "EFSM: a REQ socket
     * must ..."}) that {@link #kind()} carries already, and libzmq's errno
     * name of the failure, {@code null} for one of the ABI's own and for a
     * caller's wait giving up. Called by the JNI glue; the signature is
     * cached in its glue_init.
     */
    ZmqException(int errno, String message, String zmqErrno) {
        super(errno, words(message, zmqErrno));
        this.zmqErrno = zmqErrno;
    }

    private static String words(String message, String zmqErrno) {
        if (message != null && zmqErrno != null && message.startsWith(zmqErrno + ": ")) {
            return message.substring(zmqErrno.length() + 2);
        }
        return message;
    }

    /** A failure no C call recorded: its text is libweida_zmq's, and no errno name. */
    static ZmqException of(int errno) {
        return new ZmqException(errno, Native.strerror(errno), null);
    }

    /** A failure this package found itself, with libzmq's errno name {@code zmqErrno} ({@code null} for none). */
    static ZmqException failure(Code code, String zmqErrno, String message) {
        return new ZmqException(code.errno, message, zmqErrno);
    }

    /** libzmq's EINVAL of a value this package refuses where it is given, the library's rule. */
    static ZmqException invalid(String message) {
        return failure(Code.EINVALID_VALUE, "EINVAL", message);
    }

    /** The code, or {@code null} for a value this package does not know ({@link #errno()} has it). */
    public Code code() {
        return Code.of(errno());
    }

    /**
     * What failed: the name of the Python package's exception class for it,
     * libzmq's errno name for the library's codes ({@code "EINVAL"} for
     * {@link Code#EINVALID_VALUE}, {@code "EINTR"} for
     * {@link Code#EINTERRUPTED}), {@code "ZmqError"} for a code this package
     * does not know.
     */
    public String kind() {
        Code code = code();
        return code == null ? "ZmqError" : code.kind;
    }

    /**
     * libzmq's errno name the library recorded for the failure
     * ({@code weida_zmq_last_error_errno}), {@code null} for a failure of the
     * ABI's own and for a caller's wait giving up.
     */
    public String zmqErrno() {
        return zmqErrno;
    }

    /** Whether this is the EAGAIN of the caller's own wait giving up, not the library's. */
    public boolean expired() {
        return errno() == Code.EAGAIN.errno && zmqErrno == null;
    }

    /**
     * Whether a plain call found its socket held by an op in flight: the
     * library's nameless EAGAIN, which a native of a plain call throws and
     * the package answers by calling again ({@link Busy}).
     */
    boolean busy() {
        return expired();
    }
}
