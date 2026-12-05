package net.doodleshnookie.weida.mqtt;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.OptionalInt;
import java.util.OptionalLong;
import java.util.concurrent.TimeUnit;

/**
 * Everything a CONNECT declares, immutable; every option is read back. An
 * empty client identifier asks the server to assign one ([MQTT-3.1.3-6]),
 * readable afterwards as {@link Client#clientId()}. A keep alive of 0
 * disables the mechanism, and with it the server's liveness detection
 * (3.1.2.10). The receive maximum is what the server may have in flight
 * toward this client, a different number from the server's own, which
 * bounds this client's publishes. The other limits ({@code
 * maxSubscriptionIds}, {@code maxUserProperties}, {@code incomingQueue},
 * {@code incomingQueueBytes}, {@code maxInflight}, {@code maxInflightBytes},
 * {@code maxAliasBytes}, {@code maxAddresses}) are the bounds the protocol
 * does not supply; unset is the library's default.
 *
 * <p>Every refusal happens at construction ({@link Builder#build()}): the C
 * options are built (every setter, the Will and the TLS terms included) and
 * the library's own validation runs, and its refusal is the
 * {@link MqttException} thrown there (kind {@code "Configuration"} or
 * {@code "InvalidTopic"}, its text naming the option); a value the package
 * refuses itself is an {@link IllegalArgumentException} where it is set.
 */
public final class ConnectOptions {
    /** The limits in the order {@link Native#limitsNew} takes them. */
    private static final int RECEIVE_MAXIMUM = 0;
    private static final int MAXIMUM_PACKET_SIZE = 1;
    private static final int TOPIC_ALIAS_MAXIMUM = 2;
    private static final int MAX_SUBSCRIPTION_IDS = 3;
    private static final int MAX_USER_PROPERTIES = 4;
    private static final int INCOMING_QUEUE = 5;
    private static final int INCOMING_QUEUE_BYTES = 6;
    private static final int MAX_INFLIGHT = 7;
    private static final int MAX_INFLIGHT_BYTES = 8;
    private static final int MAX_ALIAS_BYTES = 9;
    private static final int MAX_ADDRESSES = 10;

    private final String clientId;
    private final boolean cleanStart;
    private final long keepAliveMs;
    private final long sessionExpiryMs;
    private final String userName;
    private final byte[] password;
    private final Will will;
    private final List<Map.Entry<String, String>> userProperties;
    private final long[] limits;
    private final long connectTimeoutMs;
    private final long pingTimeoutMs;
    private final long writeTimeoutMs;
    private final boolean requestResponseInformation;
    private final boolean requestProblemInformation;
    private final String authenticationMethod;
    private final byte[] authenticationData;
    private final Tls tls;

    private ConnectOptions(Builder b) {
        this.clientId = b.clientId;
        this.cleanStart = b.cleanStart;
        this.keepAliveMs = b.keepAliveMs;
        this.sessionExpiryMs = b.sessionExpiryMs;
        this.userName = b.userName;
        this.password = b.password;
        this.will = b.will;
        this.userProperties = Values.frozen(b.userProperties);
        this.limits = b.limits.clone();
        this.connectTimeoutMs = b.connectTimeoutMs;
        this.pingTimeoutMs = b.pingTimeoutMs;
        this.writeTimeoutMs = b.writeTimeoutMs;
        this.requestResponseInformation = b.requestResponseInformation;
        this.requestProblemInformation = b.requestProblemInformation;
        this.authenticationMethod = b.authenticationMethod;
        this.authenticationData = b.authenticationData;
        this.tls = b.tls;
        long options = build();
        try {
            Native.connectOptionsValidate(options);
        } finally {
            Native.release(Kind.CONNECT_OPTIONS, options);
        }
    }

    /** A builder of the options of {@code clientId}; empty asks the server to assign one. */
    public static Builder builder(String clientId) {
        return new Builder(clientId);
    }

    /** A builder with an empty client identifier, which asks the server to assign one. */
    public static Builder builder() {
        return new Builder("");
    }

    public String clientId() {
        return clientId;
    }

    public boolean cleanStart() {
        return cleanStart;
    }

    /** The Keep Alive in milliseconds; 0 is off. */
    public long keepAliveMillis() {
        return keepAliveMs;
    }

    /** The Session Expiry Interval in milliseconds, empty for none (the session ends with the connection). */
    public OptionalLong sessionExpiryMillis() {
        return Values.optional(sessionExpiryMs);
    }

    /** The User Name, or {@code null}. */
    public String userName() {
        return userName;
    }

    /** The Password (the array given), or {@code null}. */
    public byte[] password() {
        return password;
    }

    /** The Will, or {@code null}. */
    public Will will() {
        return will;
    }

    /** The CONNECT's User Properties in order, repeats kept. */
    public List<Map.Entry<String, String>> userProperties() {
        return userProperties;
    }

    /** This client's Receive Maximum, empty for the library's default. */
    public OptionalInt receiveMaximum() {
        return Values.optional((int) limits[RECEIVE_MAXIMUM]);
    }

    /** The largest packet this client accepts, empty for the library's default. */
    public OptionalLong maximumPacketSize() {
        return Values.optional(limits[MAXIMUM_PACKET_SIZE]);
    }

    /** This client's Topic Alias Maximum, empty for the library's default. */
    public OptionalInt topicAliasMaximum() {
        return Values.optional((int) limits[TOPIC_ALIAS_MAXIMUM]);
    }

    /** The most Subscription Identifiers a delivery keeps, empty for the library's default. */
    public OptionalLong maxSubscriptionIds() {
        return Values.optional(limits[MAX_SUBSCRIPTION_IDS]);
    }

    /** The most User Properties a delivery keeps, empty for the library's default. */
    public OptionalLong maxUserProperties() {
        return Values.optional(limits[MAX_USER_PROPERTIES]);
    }

    /** The most deliveries queued for {@link Events}, empty for the library's default. */
    public OptionalLong incomingQueue() {
        return Values.optional(limits[INCOMING_QUEUE]);
    }

    /** The byte budget of that queue, empty for the library's default. */
    public OptionalLong incomingQueueBytes() {
        return Values.optional(limits[INCOMING_QUEUE_BYTES]);
    }

    /** The most unacknowledged QoS 1 and 2 publishes, empty for the library's default. */
    public OptionalLong maxInflight() {
        return Values.optional(limits[MAX_INFLIGHT]);
    }

    /** Their byte budget, empty for the library's default. */
    public OptionalLong maxInflightBytes() {
        return Values.optional(limits[MAX_INFLIGHT_BYTES]);
    }

    /** The byte budget of the Topic Alias tables, empty for the library's default. */
    public OptionalLong maxAliasBytes() {
        return Values.optional(limits[MAX_ALIAS_BYTES]);
    }

    /** The most addresses a resolver's answer is tried for, empty for the library's default. */
    public OptionalLong maxAddresses() {
        return Values.optional(limits[MAX_ADDRESSES]);
    }

    /** How long the connect waits for its CONNACK, empty for the library's default. */
    public OptionalLong connectTimeoutMillis() {
        return Values.optional(connectTimeoutMs);
    }

    /** How long a PINGREQ waits for its PINGRESP, empty for none (the Keep Alive). */
    public OptionalLong pingTimeoutMillis() {
        return Values.optional(pingTimeoutMs);
    }

    /** How long a write may make no progress, empty for the library's default. */
    public OptionalLong writeTimeoutMillis() {
        return Values.optional(writeTimeoutMs);
    }

    public boolean requestResponseInformation() {
        return requestResponseInformation;
    }

    public boolean requestProblemInformation() {
        return requestProblemInformation;
    }

    /** The Authentication Method of enhanced authentication (4.12), or {@code null}. */
    public String authenticationMethod() {
        return authenticationMethod;
    }

    /** The initial Authentication Data (the array given), or {@code null}. */
    public byte[] authenticationData() {
        return authenticationData;
    }

    /** The TLS terms, or {@code null} for a plain connection. */
    public Tls tls() {
        return tls;
    }

    /** The C limits of these options, for one call; the caller drops them. */
    long buildLimits() {
        return Native.limitsNew(limits);
    }

    /** The C options, for one connect; the caller drops them. */
    long build() {
        long w = 0, t = 0, l = 0;
        try {
            if (will != null) {
                w = will.build();
            }
            if (tls != null) {
                t = tls.build();
            }
            l = buildLimits();
            return Native.connectOptionsNew(clientId, cleanStart, keepAliveMs, sessionExpiryMs,
                    requestResponseInformation, requestProblemInformation, userName, password, authenticationMethod,
                    authenticationData, Values.flat(userProperties), w, t, l, connectTimeoutMs, pingTimeoutMs,
                    writeTimeoutMs);
        } finally {
            if (l != 0) {
                Native.release(Kind.LIMITS, l);
            }
            if (t != 0) {
                Native.release(Kind.TLS_CLIENT, t);
            }
            if (w != 0) {
                Native.release(Kind.WILL, w);
            }
        }
    }

    @Override
    public String toString() {
        return "ConnectOptions(clientId=" + clientId + ", cleanStart=" + cleanStart + ", keepAliveMillis="
                + keepAliveMs + ")";
    }

    /** The options of a CONNECT; the defaults are the protocol's. */
    public static final class Builder {
        private final String clientId;
        private boolean cleanStart = true;
        private long keepAliveMs = 60_000;
        private long sessionExpiryMs = -1;
        private String userName;
        private byte[] password;
        private Will will;
        private final List<Map.Entry<String, String>> userProperties = new ArrayList<Map.Entry<String, String>>();
        private final long[] limits = {-1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1};
        private long connectTimeoutMs = -1;
        private long pingTimeoutMs = -1;
        private long writeTimeoutMs = -1;
        private boolean requestResponseInformation;
        private boolean requestProblemInformation = true;
        private String authenticationMethod;
        private byte[] authenticationData;
        private Tls tls;

        Builder(String clientId) {
            this.clientId = Values.text("clientId", clientId);
        }

        /** {@code true} (the default) discards any session the server holds for this client. */
        public Builder cleanStart(boolean cleanStart) {
            this.cleanStart = cleanStart;
            return this;
        }

        /** The Keep Alive, 60 s by default, in whole milliseconds of {@code unit}; 0 disables the mechanism. */
        public Builder keepAlive(long duration, TimeUnit unit) {
            this.keepAliveMs = Values.millis("keepAlive", duration, unit);
            return this;
        }

        /** The Session Expiry Interval, in whole milliseconds of {@code unit}. */
        public Builder sessionExpiry(long duration, TimeUnit unit) {
            this.sessionExpiryMs = Values.millis("sessionExpiry", duration, unit);
            return this;
        }

        /** {@code null} for none. */
        public Builder userName(String userName) {
            this.userName = Values.optionalText("userName", userName);
            return this;
        }

        /** Kept, not copied; {@code null} for none. MQTT 5.0 permits a password without a user name. */
        public Builder password(byte[] password) {
            this.password = password;
            return this;
        }

        /** {@code null} for none. */
        public Builder will(Will will) {
            this.will = will;
            return this;
        }

        /** Adds one User Property of the CONNECT; a name may repeat, and order is kept. */
        public Builder userProperty(String name, String value) {
            userProperties.add(Values.pair("userProperty", name, value));
            return this;
        }

        /** This client's Receive Maximum, 1 to 65,535 (0 is refused by the library). */
        public Builder receiveMaximum(int value) {
            limits[RECEIVE_MAXIMUM] = Values.bounded("receiveMaximum", value, 0xFFFF);
            return this;
        }

        public Builder maximumPacketSize(long value) {
            limits[MAXIMUM_PACKET_SIZE] = Values.bounded("maximumPacketSize", value, 0xFFFFFFFFL);
            return this;
        }

        public Builder topicAliasMaximum(int value) {
            limits[TOPIC_ALIAS_MAXIMUM] = Values.bounded("topicAliasMaximum", value, 0xFFFF);
            return this;
        }

        public Builder maxSubscriptionIds(long value) {
            limits[MAX_SUBSCRIPTION_IDS] = Values.bounded("maxSubscriptionIds", value, Long.MAX_VALUE);
            return this;
        }

        public Builder maxUserProperties(long value) {
            limits[MAX_USER_PROPERTIES] = Values.bounded("maxUserProperties", value, Long.MAX_VALUE);
            return this;
        }

        public Builder incomingQueue(long value) {
            limits[INCOMING_QUEUE] = Values.bounded("incomingQueue", value, Long.MAX_VALUE);
            return this;
        }

        public Builder incomingQueueBytes(long value) {
            limits[INCOMING_QUEUE_BYTES] = Values.bounded("incomingQueueBytes", value, Long.MAX_VALUE);
            return this;
        }

        public Builder maxInflight(long value) {
            limits[MAX_INFLIGHT] = Values.bounded("maxInflight", value, Long.MAX_VALUE);
            return this;
        }

        public Builder maxInflightBytes(long value) {
            limits[MAX_INFLIGHT_BYTES] = Values.bounded("maxInflightBytes", value, Long.MAX_VALUE);
            return this;
        }

        public Builder maxAliasBytes(long value) {
            limits[MAX_ALIAS_BYTES] = Values.bounded("maxAliasBytes", value, Long.MAX_VALUE);
            return this;
        }

        public Builder maxAddresses(long value) {
            limits[MAX_ADDRESSES] = Values.bounded("maxAddresses", value, Long.MAX_VALUE);
            return this;
        }

        /** How long the connect waits for its CONNACK, in whole milliseconds of {@code unit}. */
        public Builder connectTimeout(long duration, TimeUnit unit) {
            this.connectTimeoutMs = Values.millis("connectTimeout", duration, unit);
            return this;
        }

        /** How long a PINGREQ waits for its PINGRESP, in whole milliseconds of {@code unit}. */
        public Builder pingTimeout(long duration, TimeUnit unit) {
            this.pingTimeoutMs = Values.millis("pingTimeout", duration, unit);
            return this;
        }

        /** How long a write may make no progress, in whole milliseconds of {@code unit}. */
        public Builder writeTimeout(long duration, TimeUnit unit) {
            this.writeTimeoutMs = Values.millis("writeTimeout", duration, unit);
            return this;
        }

        public Builder requestResponseInformation(boolean request) {
            this.requestResponseInformation = request;
            return this;
        }

        public Builder requestProblemInformation(boolean request) {
            this.requestProblemInformation = request;
            return this;
        }

        /** The Authentication Method of enhanced authentication (4.12); {@code null} for none. */
        public Builder authenticationMethod(String method) {
            this.authenticationMethod = Values.optionalText("authenticationMethod", method);
            return this;
        }

        /** Kept, not copied; {@code null} for none. Data without a method is refused ([MQTT-3.1.2-33]). */
        public Builder authenticationData(byte[] data) {
            this.authenticationData = data;
            return this;
        }

        /** {@code null} for a plain connection. */
        public Builder tls(Tls tls) {
            this.tls = tls;
            return this;
        }

        /**
         * The options, validated by the library.
         *
         * @throws MqttException where the library refuses them, naming the option
         */
        public ConnectOptions build() {
            return new ConnectOptions(this);
        }
    }
}
