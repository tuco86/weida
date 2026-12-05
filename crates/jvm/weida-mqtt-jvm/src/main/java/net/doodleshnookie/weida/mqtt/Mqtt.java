package net.doodleshnookie.weida.mqtt;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * MQTT 5.0 for the JVM and Android: a Java client over libweida_mqtt, the C
 * ABI of the weida-mqtt client, through one JNI library
 * (docs/libraries/mqtt-jvm.md). A {@link Context} owns a reactor and
 * connects; a connection is a {@link Client} and its {@link Events}; a
 * {@link Session} is the caller's across connections; the values a caller
 * builds ({@link Message}, {@link Subscription}, {@link Will}, {@link Tls},
 * {@link ConnectOptions}) are immutable, built with a builder, and refused
 * where they are built; the ones it reads ({@link Delivery},
 * {@link Completion}, {@link ServerLimits}) are copied out when they arrive.
 * Every failure is an {@link MqttException}, told apart by its
 * {@link MqttException#kind() kind}.
 *
 * <p>Every class that holds a C handle is {@link AutoCloseable}; a closed
 * object throws {@link MqttException.Code#CLOSED} without calling C. Every
 * waiting operation exists twice: {@code xAsync(..)} returns a
 * {@link java.util.concurrent.CompletableFuture}, whose {@code cancel}
 * cancels the operation, and {@code x(.., timeout, unit)} blocks for it,
 * throwing kind {@code "Timeout"} ({@link MqttException.Code#AGAIN}) when the
 * timeout passes.
 *
 * <p>The jar carries the JNI library and libweida_mqtt for each platform it
 * was built on, extracted to a cache directory at first use; on Android the
 * APK carries them. When weida-native-full is on the class path at this
 * package's version, its libweida_full is opened in place of libweida_mqtt,
 * the one weida-jvm opens too. The system properties
 * {@code weida.mqtt.jni.path} and {@code weida.mqtt.native.path} override
 * both (docs/libraries/weida-jvm.md section 6).
 *
 * <p>This is a client, and MQTT's topology is asymmetric: there is no
 * broker here.
 */
public final class Mqtt {
    private Mqtt() {}

    /**
     * Every constant of {@code weida_mqtt.h} by name ({@code
     * WEIDA_MQTT_PUBACK_NO_MATCHING_SUBSCRIBERS}, ...), in the header's order,
     * unmodifiable: the reason codes a SUBACK, UNSUBACK or completion carries
     * are compared against these.
     */
    public static final Map<String, Long> CONSTANTS = constants();

    /** DISCONNECT 0x00: the server discards the Will ([MQTT-3.14.4-3]). */
    public static final int NORMAL_DISCONNECTION = (int) constant("WEIDA_MQTT_DISCONNECT_NORMAL_DISCONNECTION");
    /** DISCONNECT 0x04: the one way a client has the server publish its own Will. */
    public static final int DISCONNECT_WITH_WILL_MESSAGE =
            (int) constant("WEIDA_MQTT_DISCONNECT_DISCONNECT_WITH_WILL_MESSAGE");
    /** {@code Receive Maximum} when the property is absent. */
    public static final int DEFAULT_RECEIVE_MAXIMUM = (int) constant("WEIDA_MQTT_DEFAULT_RECEIVE_MAXIMUM");
    /** {@code Topic Alias Maximum} when the property is absent. */
    public static final int DEFAULT_TOPIC_ALIAS_MAXIMUM = (int) constant("WEIDA_MQTT_DEFAULT_TOPIC_ALIAS_MAXIMUM");
    /** The longest a Topic Name or Filter may encode to, in bytes. */
    public static final int MAX_TOPIC_BYTES = (int) constant("WEIDA_MQTT_MAX_TOPIC_BYTES");
    /** The largest packet the encoding can express, in bytes. */
    public static final long MAX_PACKET_SIZE = constant("WEIDA_MQTT_MAX_PACKET_SIZE");
    /** Keep Alive's ceiling, in milliseconds. */
    public static final long MAX_KEEP_ALIVE_MS = constant("WEIDA_MQTT_MAX_KEEP_ALIVE_MS");
    /** The ceiling of a Session Expiry and a Will Delay Interval, in milliseconds. */
    public static final long MAX_INTERVAL_MS = constant("WEIDA_MQTT_MAX_INTERVAL_MS");
    /** The longest connect, ping or write timeout (one year), in milliseconds. */
    public static final long MAX_TIMEOUT_MS = constant("WEIDA_MQTT_MAX_TIMEOUT_MS");
    /** The prefix of a Shared Subscription's filter (the library has no constant for it). */
    public static final String SHARE_PREFIX = "$share/";

    private static Map<String, Long> constants() {
        String[] names = Native.constantNames();
        long[] values = Native.constantValues();
        Map<String, Long> map = new LinkedHashMap<String, Long>();
        for (int i = 0; i < names.length; i++) {
            map.put(names[i], values[i]);
        }
        return Collections.unmodifiableMap(map);
    }

    /**
     * The value of the constant {@code name} of {@code weida_mqtt.h}, e.g.
     * {@code constant("WEIDA_MQTT_SUBACK_NOT_AUTHORIZED")}.
     *
     * @throws IllegalArgumentException for a name the header does not define
     */
    public static long constant(String name) {
        Long value = CONSTANTS.get(name);
        if (value == null) {
            throw new IllegalArgumentException("weida_mqtt.h defines no constant " + name);
        }
        return value;
    }

    /** The version of the native library this package opened, which is the package's own (the loader refuses another). */
    public static String version() {
        return Native.version();
    }

    /**
     * The native library this package opened: the path of
     * weida-native-full's libweida_full (then the same file weida-jvm opened),
     * or of this package's libweida_mqtt (on Android its file name).
     */
    public static String libraryPath() {
        return Native.LIBRARY.libraryPath();
    }

    /** The description of a status code, either sign; {@code "unknown error"} for one libweida_mqtt does not define. */
    public static String strerror(int code) {
        return Native.strerror(code);
    }

    /**
     * Whether {@code filter} selects {@code topic}, by MQTT's own rules:
     * {@code +} matches exactly one level and {@code #} the parent level and
     * every level below it, so {@code sport/#} matches bare {@code sport}; a
     * filter beginning with a wildcard never matches a {@code $} topic
     * ([MQTT-4.7.2-1]); {@code $share/} and a ShareName are not considered.
     * Matching is the server's job; this tells which of a client's own
     * filters caused a delivery where the server sends no Subscription
     * Identifier.
     */
    public static boolean matches(String filter, String topic) {
        return Native.matches(Values.text("filter", filter), Values.text("topic", topic));
    }

    /**
     * Throws {@link MqttException} of kind {@code "InvalidTopic"}, its
     * {@link MqttException#condition() condition} the rule, where
     * {@code filter} is not a legal Topic Filter by the grammar of 4.7.1,
     * {@code $share/} split off first.
     */
    public static void checkTopicFilter(String filter) {
        Native.checkTopicFilter(Values.text("filter", filter));
    }

    /**
     * Throws {@link MqttException} of kind {@code "InvalidTopic"} where
     * {@code topic} is not a legal Topic Name: a name is not a pattern
     * ([MQTT-3.3.2-2]), and a zero-length name is legal only with an
     * established Topic Alias (3.3.2.1).
     */
    public static void checkTopicName(String topic) {
        checkTopicName(topic, false);
    }

    /** {@link #checkTopicName(String)}, where {@code allowEmpty} says a Topic Alias is established. */
    public static void checkTopicName(String topic, boolean allowEmpty) {
        Native.checkTopicName(Values.text("topic", topic), allowEmpty);
    }

    /** The parts of a Shared Subscription's filter, or {@code null} for a filter that is not shared. */
    public static Shared splitShared(String filter) {
        String[] parts = Native.splitShared(Values.text("filter", filter));
        return parts == null ? null : new Shared(parts[0], parts[1]);
    }

    /** A Shared Subscription's filter, {@code $share/{name}/{filter}}, in its parts. */
    public static final class Shared {
        private final String name;
        private final String filter;

        Shared(String name, String filter) {
            this.name = name;
            this.filter = filter;
        }

        /** The ShareName. */
        public String name() {
            return name;
        }

        /** The filter the subscription shares. */
        public String filter() {
            return filter;
        }

        @Override
        public String toString() {
            return "Shared(name=" + name + ", filter=" + filter + ")";
        }
    }
}
