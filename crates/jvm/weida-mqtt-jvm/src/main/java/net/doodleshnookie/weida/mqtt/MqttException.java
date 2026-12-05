package net.doodleshnookie.weida.mqtt;

import java.util.HashMap;
import java.util.Locale;
import java.util.Map;
import java.util.OptionalInt;
import net.doodleshnookie.weida.core.NativeException;

/**
 * A failed call of libweida_mqtt (docs/c/README.md R9), the one exception
 * class of this package, a {@link NativeException} like every weida
 * package's. Every MQTT 5.0 acknowledgement carries a reason code, and a
 * failure is told apart by {@link #kind()}: the name of the Python package's
 * exception class for it ({@code "NotAuthorized"}, {@code "RetainNotSupported"},
 * {@code "Timeout"}, {@code "InvalidTopic"}, ...; {@code "MqttError"} for a
 * code this package does not know), chosen from the library's code and the
 * reason byte it recorded: a refused connect is the kind of its CONNACK code,
 * a server DISCONNECT the kind of its DISCONNECT code, a refused feature the
 * kind of the code the server would have sent, a protocol failure the code
 * this client would send. One kind per name and not per packet:
 * {@code NotAuthorized} is 0x87 in CONNACK, PUBACK, SUBACK, UNSUBACK and
 * DISCONNECT alike. {@link #reasonCode()} is that kind's byte, which a caller
 * logs; {@link #kind()} is what a caller branches on.
 *
 * <p>The CONNECT and DISCONNECT kinds are derived from the
 * {@code WEIDA_MQTT_CONNECT_*} and {@code WEIDA_MQTT_DISCONNECT_*} constants of
 * the library ({@link Mqtt#CONSTANTS}), the CamelCase of each name, so a code
 * the library adds arrives under its own name.
 */
public final class MqttException extends NativeException {
    private static final long serialVersionUID = 1L;

    /** One constant per status code of libweida_mqtt (R9), the {@code WEIDA_MQTT_E*} name without its prefix and E. */
    public enum Code {
        CONNECTION_REFUSED(1),
        SERVER_DISCONNECTED(2),
        CONNECTION_CLOSED(3),
        UNAVAILABLE(4),
        UNEXPECTED_PACKET(5),
        AUTHENTICATION_METHOD_MISMATCH(6),
        AUTHENTICATION_FAILED(7),
        SESSION_PRESENT_WITHOUT_STATE(8),
        QUOTA_EXHAUSTED(9),
        RECEIVE_MAXIMUM_EXCEEDED(10),
        INVALID_TOPIC(11),
        ACKNOWLEDGEMENT_LENGTH_MISMATCH(12),
        PROTOCOL(13),
        ENCODE(14),
        CONFIGURATION(15),
        TIMEOUT(16),
        NOT_CONNECTED(17),
        IO(18),
        RUNTIME(19),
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

        /** The positive {@code WEIDA_MQTT_E*} value. */
        public int errno() {
            return errno;
        }

        /** The R9 constant's name, e.g. {@code WEIDA_MQTT_ECONNECTION_REFUSED}. */
        public String constantName() {
            return "WEIDA_MQTT_E" + name();
        }

        /** The constant of a positive {@code WEIDA_MQTT_E*} value, or {@code null} for one this package does not know. */
        public static Code of(int errno) {
            for (Code code : values()) {
                if (code.errno == errno) {
                    return code;
                }
            }
            return null;
        }
    }

    private final String kind;
    private final int reasonCode;
    private final String condition;
    private final int osCode;

    /**
     * The failure {@code errno} with what its record or event said:
     * {@code reason} the MQTT reason byte it came with (negative for none),
     * {@code condition} the rule or wait that failed ({@code null} for none),
     * {@code osCode} the OS error (0 for none). Called by the JNI glue; the
     * signature is cached in its glue_init.
     */
    MqttException(int errno, String message, int reason, String condition, int osCode) {
        super(errno, message);
        Classified classified = classify(errno, reason);
        this.kind = classified.kind;
        this.reasonCode = classified.reasonCode;
        this.condition = condition;
        this.osCode = errno == Code.IO.errno && osCode != 0 ? osCode : 0;
    }

    /** A failure no C call recorded: its text is libweida_mqtt's. */
    static MqttException of(int errno) {
        return new MqttException(errno, Native.strerror(errno), -1, null, 0);
    }

    /** A failure no C call recorded, with its own text. */
    static MqttException of(Code code, String message) {
        return new MqttException(code.errno, message, -1, null, 0);
    }

    /** The code, or {@code null} for a value this package does not know ({@link #errno()} has it). */
    public Code code() {
        return Code.of(errno());
    }

    /**
     * What failed: the name of the Python package's exception class for it,
     * e.g. {@code "NotAuthorized"}; {@code "MqttError"} for a code this
     * package does not know.
     */
    public String kind() {
        return kind;
    }

    /** The MQTT reason code byte of {@link #kind()}, e.g. 0x87 for {@code NotAuthorized}; empty where MQTT gives the failure none. */
    public OptionalInt reasonCode() {
        return reasonCode < 0 ? OptionalInt.empty() : OptionalInt.of(reasonCode);
    }

    /** The rule or wait that failed, when the library names one; otherwise {@code null}. */
    public String condition() {
        return condition;
    }

    /** The raw OS error of an {@code Io} failure, when there was one. */
    public OptionalInt osCode() {
        return osCode != 0 ? OptionalInt.of(osCode) : OptionalInt.empty();
    }

    // ---- the classification (the Python package's _errors.class_of) ----

    private static final class Classified {
        final String kind;
        final int reasonCode;

        Classified(String kind, int reasonCode) {
            this.kind = kind;
            this.reasonCode = reasonCode;
        }
    }

    /** The kinds of the CONNACK and DISCONNECT codes by byte, from the library's constants. */
    private static final class Tables {
        static final Map<Integer, Classified> CONNECT = byByte("WEIDA_MQTT_CONNECT_");
        static final Map<Integer, Classified> DISCONNECT = byByte("WEIDA_MQTT_DISCONNECT_");
        static final Classified UNSPECIFIED = new Classified("UnspecifiedError", 0x80);
        static final Classified PROTOCOL = new Classified("ProtocolError", 0x82);
        /** What a refused feature earns: the code the server would have sent. */
        static final int[] UNAVAILABLE = {
            disconnect("RETAIN_NOT_SUPPORTED"),
            disconnect("QOS_NOT_SUPPORTED"),
            disconnect("SHARED_SUBSCRIPTIONS_NOT_SUPPORTED"),
            disconnect("SUBSCRIPTION_IDENTIFIERS_NOT_SUPPORTED"),
            disconnect("WILDCARD_SUBSCRIPTIONS_NOT_SUPPORTED"),
            disconnect("TOPIC_ALIAS_INVALID"),
        };

        private static int disconnect(String name) {
            return (int) Mqtt.constant("WEIDA_MQTT_DISCONNECT_" + name);
        }

        private static Map<Integer, Classified> byByte(String prefix) {
            Map<Integer, Classified> table = new HashMap<Integer, Classified>();
            for (Map.Entry<String, Long> constant : Mqtt.CONSTANTS.entrySet()) {
                String name = constant.getKey();
                if (name.startsWith(prefix)) {
                    int value = constant.getValue().intValue();
                    table.put(value, new Classified(camel(name.substring(prefix.length())), value));
                }
            }
            return table;
        }

        /** NOT_AUTHORIZED is NotAuthorized. */
        static String camel(String suffix) {
            StringBuilder out = new StringBuilder();
            for (String word : suffix.split("_")) {
                out.append(word.charAt(0)).append(word.substring(1).toLowerCase(Locale.ROOT));
            }
            return out.toString();
        }
    }

    private static Classified byByte(Map<Integer, Classified> table, int reason, Classified fallback) {
        Classified found = table.get(reason);
        return found != null ? found : fallback;
    }

    private static Classified classify(int errno, int reason) {
        Code code = Code.of(errno);
        if (code == null) {
            return new Classified("MqttError", -1);
        }
        switch (code) {
            case CONNECTION_REFUSED:
                return byByte(Tables.CONNECT, reason, Tables.UNSPECIFIED);
            case SERVER_DISCONNECTED:
                return byByte(Tables.DISCONNECT, reason, Tables.UNSPECIFIED);
            case UNAVAILABLE:
                for (int feature : Tables.UNAVAILABLE) {
                    if (feature == reason) {
                        return Tables.DISCONNECT.get(reason);
                    }
                }
                return new Classified("Configuration", -1);
            case PROTOCOL:
                // The code this client would send in its DISCONNECT, which the
                // decoder chose; 0 is no code here, not a normal disconnection.
                return reason > 0 ? byByte(Tables.DISCONNECT, reason, Tables.PROTOCOL) : Tables.PROTOCOL;
            case RECEIVE_MAXIMUM_EXCEEDED:
                return new Classified("ReceiveMaximumExceeded", (int) Mqtt.constant(
                        "WEIDA_MQTT_DISCONNECT_RECEIVE_MAXIMUM_EXCEEDED"));
            case CONNECTION_CLOSED:
                return new Classified("ConnectionClosed", -1);
            case UNEXPECTED_PACKET:
                return new Classified("UnexpectedPacket", -1);
            case AUTHENTICATION_METHOD_MISMATCH:
                return new Classified("AuthenticationMethodMismatch", -1);
            case AUTHENTICATION_FAILED:
                return new Classified("AuthenticationFailed", -1);
            case SESSION_PRESENT_WITHOUT_STATE:
                return new Classified("SessionPresentWithoutState", -1);
            case QUOTA_EXHAUSTED:
                return new Classified("QuotaExhausted", -1);
            case INVALID_TOPIC:
                return new Classified("InvalidTopic", -1);
            case ACKNOWLEDGEMENT_LENGTH_MISMATCH:
                return new Classified("AcknowledgementLengthMismatch", -1);
            case ENCODE:
                return new Classified("EncodeError", -1);
            case CONFIGURATION:
                return new Classified("Configuration", -1);
            case TIMEOUT:
            case AGAIN:
                // The caller's own wait giving up is what Timeout means to the
                // caller of a receive with a deadline.
                return new Classified("Timeout", -1);
            case NOT_CONNECTED:
                return new Classified("NotConnected", -1);
            case IO:
                return new Classified("Io", -1);
            case RUNTIME:
                return new Classified("Runtime", -1);
            case INTR:
                return new Classified("Interrupted", -1);
            case INVAL:
                return new Classified("InvalidArgument", -1);
            case CLOSED:
                return new Classified("Closed", -1);
            case PANIC:
                return new Classified("Panic", -1);
            default:
                return new Classified("MqttError", -1);
        }
    }
}
