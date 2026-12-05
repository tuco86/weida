package net.doodleshnookie.weida.amqp;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.OptionalInt;
import net.doodleshnookie.weida.core.NativeException;

/**
 * A failed call of libweida_amqp (docs/c/README.md R9), the one exception
 * class of this package, a {@link NativeException} like every weida
 * package's. Two vocabularies are its {@link #kind() kinds}, each the name of
 * the Python package's exception class for it: what this client did, one
 * kind per code of the library ({@code "Io"}, {@code "Configuration"},
 * {@code "HandshakeTimeout"}, ...) and of the C ABI ({@code "Timeout"},
 * {@code "HandleClosed"}, ...); and what the peer said, one kind per error
 * condition of Part 2 sections 2.8.15 to 2.8.18 and Part 4 section 4.5.8
 * ({@code "LinkStolen"}, {@code "ResourceLimitExceeded"}, ...).
 *
 * <p><b>A condition wins</b> where the failure is how a condition reaches the
 * caller ({@link Code#CONNECTION_CLOSED}, the peer closing; {@link Code#LOCAL},
 * this client closing with one) and the condition is one of the
 * specification's 28: it is the part a program can branch on. A symbol
 * outside the table (a broker's own {@code com.example:...}) leaves the kind
 * of the code, the symbol in {@link #condition()}. {@link #CONDITIONS} maps
 * each condition kind to its symbol.
 *
 * <p>Plain Java and no library call in its static initializer: the JNI glue
 * resolves its constructor while the library loads.
 */
public final class AmqpException extends NativeException {
    private static final long serialVersionUID = 1L;

    /** One constant per status code of libweida_amqp (R9), the {@code WEIDA_AMQP_E*} name without its prefix and E. */
    public enum Code {
        /** The transport failed; {@link AmqpException#osCode()} is the OS error where there was one. */
        IO(1),
        /** The reactor or the resolver failed. */
        RUNTIME(2),
        /** A peer's octets, or a payload, could not be decoded. */
        DECODE(3),
        /** A message or a value could not be encoded. */
        ENCODE(4),
        /** The peer answered the protocol header with another one. */
        BAD_PROTOCOL_HEADER(5),
        /** The peer requires a security layer this client did not offer. */
        SECURITY_LAYER_REQUIRED(6),
        /** The peer speaks another protocol version. */
        VERSION_MISMATCH(7),
        /** The SASL exchange failed; {@link AmqpException#reasonCode()} is the SASL code. */
        SASL(8),
        /** The peer offers no SASL mechanism this client's options allow. */
        NO_SHARED_SASL_MECHANISM(9),
        /** The TLS handshake failed. */
        TLS(10),
        /** The peer closed the connection. */
        CONNECTION_CLOSED(11),
        /** This client closed the connection with a condition. */
        LOCAL(12),
        /** The peer sent nothing within its idle timeout. */
        IDLE_TIMEOUT(13),
        /** The peer stopped reading and the connection failed. */
        WRITE_TIMEOUT(14),
        /** A step of the handshake ran out of time; {@link AmqpException#condition()} names the step. */
        HANDSHAKE_TIMEOUT(15),
        /** The connection's driver ended, so nothing can be asked of it. */
        CONNECTION_GONE(16),
        /** The library refuses a value where it is configured, naming it. */
        CONFIGURATION(17),
        /** The wait gave up: nothing was ready within the timeout. */
        AGAIN(NativeException.EAGAIN),
        /** A signal or an interrupt reached the waiting thread. */
        INTR(NativeException.EINTR),
        /** A NULL, an invalid string or an out-of-range argument. */
        INVAL(NativeException.EINVAL),
        /** The object was closed (dropped), spent or consumed; not the peer closing. */
        CLOSED(NativeException.ECLOSED),
        /** The library caught a panic. */
        PANIC(NativeException.EPANIC);

        private final int errno;

        Code(int errno) {
            this.errno = errno;
        }

        /** The positive {@code WEIDA_AMQP_E*} value. */
        public int errno() {
            return errno;
        }

        /** The R9 constant's name, e.g. {@code WEIDA_AMQP_ECONNECTION_CLOSED}. */
        public String constantName() {
            return "WEIDA_AMQP_E" + name();
        }

        /** The constant of a positive {@code WEIDA_AMQP_E*} value, or {@code null} for one this package does not know. */
        public static Code of(int errno) {
            for (Code code : values()) {
                if (code.errno == errno) {
                    return code;
                }
            }
            return null;
        }
    }

    /**
     * The 28 error conditions of Part 2 sections 2.8.15 to 2.8.18 and Part 4
     * section 4.5.8 by kind, each with its symbol, in the specification's
     * order; unmodifiable (the Python package's {@code CONDITIONS}). The
     * connection, session and link prefixes are kept in the kinds, because
     * {@code amqp:connection:forced} and {@code amqp:link:detach-forced} are
     * different conditions with the same English word in them.
     */
    public static final Map<String, String> CONDITIONS = conditions();

    private static Map<String, String> conditions() {
        String[][] table = {
            {"InternalError", "amqp:internal-error"},
            {"NotFound", "amqp:not-found"},
            {"UnauthorizedAccess", "amqp:unauthorized-access"},
            {"DecodeError", "amqp:decode-error"},
            {"ResourceLimitExceeded", "amqp:resource-limit-exceeded"},
            {"NotAllowed", "amqp:not-allowed"},
            {"InvalidField", "amqp:invalid-field"},
            {"NotImplemented", "amqp:not-implemented"},
            {"ResourceLocked", "amqp:resource-locked"},
            {"PreconditionFailed", "amqp:precondition-failed"},
            {"ResourceDeleted", "amqp:resource-deleted"},
            {"IllegalState", "amqp:illegal-state"},
            {"FrameSizeTooSmall", "amqp:frame-size-too-small"},
            {"ConnectionForced", "amqp:connection:forced"},
            {"ConnectionFramingError", "amqp:connection:framing-error"},
            {"ConnectionRedirect", "amqp:connection:redirect"},
            {"SessionWindowViolation", "amqp:session:window-violation"},
            {"SessionErrantLink", "amqp:session:errant-link"},
            {"SessionHandleInUse", "amqp:session:handle-in-use"},
            {"SessionUnattachedHandle", "amqp:session:unattached-handle"},
            {"LinkDetachForced", "amqp:link:detach-forced"},
            {"LinkTransferLimitExceeded", "amqp:link:transfer-limit-exceeded"},
            {"LinkMessageSizeExceeded", "amqp:link:message-size-exceeded"},
            {"LinkRedirect", "amqp:link:redirect"},
            {"LinkStolen", "amqp:link:stolen"},
            {"TransactionUnknownId", "amqp:transaction:unknown-id"},
            {"TransactionRollback", "amqp:transaction:rollback"},
            {"TransactionTimeout", "amqp:transaction:timeout"},
        };
        Map<String, String> map = new LinkedHashMap<String, String>();
        for (String[] row : table) {
            map.put(row[0], row[1]);
        }
        return Collections.unmodifiableMap(map);
    }

    private final String kind;
    private final String condition;
    private final int reasonCode;
    private final int osCode;

    /**
     * The failure {@code errno} with what its record said: {@code reason} the
     * SASL code (negative for none), {@code condition} the AMQP condition
     * symbol or the handshake step ({@code null} for none), {@code osCode}
     * the OS error (0 for none). Called by the JNI glue; the signature is
     * cached in its glue_init.
     */
    AmqpException(int errno, String message, int reason, String condition, int osCode) {
        super(errno, message);
        this.kind = classify(errno, condition);
        this.condition = condition;
        this.reasonCode = errno == Code.SASL.errno && reason >= 0 ? reason : -1;
        this.osCode = errno == Code.IO.errno ? osCode : 0;
    }

    /** A failure no C call recorded: its text is libweida_amqp's. */
    static AmqpException of(int errno) {
        return new AmqpException(errno, Native.strerror(errno), -1, null, 0);
    }

    /** A failure no C call recorded, with its own text. */
    static AmqpException of(Code code, String message) {
        return new AmqpException(code.errno, message, -1, null, 0);
    }

    /** The code, or {@code null} for a value this package does not know ({@link #errno()} has it). */
    public Code code() {
        return Code.of(errno());
    }

    /**
     * What failed: the name of the Python package's exception class for it,
     * e.g. {@code "LinkStolen"} or {@code "Configuration"};
     * {@code "AmqpError"} for a code this package does not know.
     */
    public String kind() {
        return kind;
    }

    /**
     * The AMQP condition symbol as it appeared on the wire (the peer's, or
     * the one this client closed with), or the step a handshake timed out in;
     * {@code null} where there is none.
     */
    public String condition() {
        return condition;
    }

    /** The SASL code of a refused authentication ({@code "Sasl"}), {@code WEIDA_AMQP_SASL_CODE_*}. */
    public OptionalInt reasonCode() {
        return reasonCode < 0 ? OptionalInt.empty() : OptionalInt.of(reasonCode);
    }

    /** The raw OS error of an {@code "Io"} failure, when there was one. */
    public OptionalInt osCode() {
        return osCode != 0 ? OptionalInt.of(osCode) : OptionalInt.empty();
    }

    // ---- the classification (the Python package's _errors.class_of) ----

    /**
     * The kind of the failure {@code errno} that came with {@code condition}:
     * a condition of the specification's table wins where the code is how a
     * condition reaches a caller; any other symbol leaves the kind of the
     * code.
     */
    private static String classify(int errno, String condition) {
        Code code = Code.of(errno);
        if (code == null) {
            return "AmqpError";
        }
        if (condition != null && (code == Code.CONNECTION_CLOSED || code == Code.LOCAL)) {
            for (Map.Entry<String, String> known : CONDITIONS.entrySet()) {
                if (known.getValue().equals(condition)) {
                    return known.getKey();
                }
            }
        }
        switch (code) {
            case IO:
                return "Io";
            case RUNTIME:
                return "Runtime";
            case DECODE:
                return "Decode";
            case ENCODE:
                return "Encode";
            case BAD_PROTOCOL_HEADER:
                return "BadProtocolHeader";
            case SECURITY_LAYER_REQUIRED:
                return "SecurityLayerRequired";
            case VERSION_MISMATCH:
                return "VersionMismatch";
            case SASL:
                return "Sasl";
            case NO_SHARED_SASL_MECHANISM:
                return "NoSharedSaslMechanism";
            case TLS:
                return "Tls";
            case CONNECTION_CLOSED:
                return "Closed";
            case LOCAL:
                return "Local";
            case IDLE_TIMEOUT:
                return "IdleTimeout";
            case WRITE_TIMEOUT:
                return "WriteTimeout";
            case HANDSHAKE_TIMEOUT:
                return "HandshakeTimeout";
            case CONNECTION_GONE:
                return "ConnectionGone";
            case CONFIGURATION:
                return "Configuration";
            case AGAIN:
                // The caller's own wait giving up.
                return "Timeout";
            case INTR:
                return "Interrupted";
            case INVAL:
                return "InvalidArgument";
            case CLOSED:
                // A handle that was dropped: not Closed, the peer closing.
                return "HandleClosed";
            case PANIC:
                return "Panic";
            default:
                return "AmqpError";
        }
    }
}
