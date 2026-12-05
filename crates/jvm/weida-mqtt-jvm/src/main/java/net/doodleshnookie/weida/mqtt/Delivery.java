package net.doodleshnookie.weida.mqtt;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.OptionalInt;
import java.util.OptionalLong;

/**
 * One Application Message the server delivered, copied out when it arrived,
 * so holding one pins nothing of the connection; immutable but for its
 * arrays, which are its own and not copied again when read. The topic is
 * always the Topic Name: a Topic Alias is resolved before a delivery reaches
 * here, so it is never empty. The QoS is the one it was delivered at. Only
 * a connection's {@link Events} make one.
 */
public final class Delivery {
    /** Where a delivery came from, as far as the protocol can say. */
    public enum Origin {
        /** From the server's cache: sent because a subscription was made. */
        RETAINED,
        /** Forwarded as it was published. */
        LIVE,
        /** Retain As Published 1 keeps the publisher's flag, so a cached copy cannot be told from a live one. */
        UNKNOWABLE
    }

    /**
     * The library's constants this class reads, in a holder of their own: the
     * JNI glue resolves this class's constructor while the library loads,
     * which initializes the class, and the constants need the loaded library.
     */
    private static final class Tables {
        static final long UTF8 = Mqtt.constant("WEIDA_MQTT_PAYLOAD_FORMAT_UTF8");
        /** The origins by their {@code WEIDA_MQTT_ORIGIN_*} value. */
        static final Origin[] ORIGINS = origins();

        private static Origin[] origins() {
            Origin[] table = new Origin[Origin.values().length];
            for (Origin origin : Origin.values()) {
                table[(int) Mqtt.constant("WEIDA_MQTT_ORIGIN_" + origin.name())] = origin;
            }
            return table;
        }
    }

    private final String topic;
    private final byte[] payload;
    private final int qos;
    private final boolean retain;
    private final boolean dup;
    private final int packetId;
    private final Origin origin;
    private final Origin originAsPublished;
    private final List<Integer> subscriptionIds;
    private final Properties properties;

    /** Called by the JNI glue; the signature is cached in its glue_init. */
    Delivery(String topic, byte[] payload, int qos, boolean retain, boolean dup, int packetId, int origin,
            int originAsPublished, int payloadFormat, long messageExpiryUs, String contentType, String responseTopic,
            byte[] correlationData, String[] userProperties, int[] subscriptionIds, boolean truncated) {
        this.topic = topic;
        this.payload = payload;
        this.qos = qos;
        this.retain = retain;
        this.dup = dup;
        this.packetId = packetId;
        this.origin = Tables.ORIGINS[origin];
        this.originAsPublished = Tables.ORIGINS[originAsPublished];
        List<Integer> ids = new ArrayList<Integer>(subscriptionIds.length);
        for (int id : subscriptionIds) {
            ids.add(id);
        }
        this.subscriptionIds = Collections.unmodifiableList(ids);
        this.properties = new Properties(payloadFormat == Tables.UTF8,
                messageExpiryUs < 0 ? -1 : messageExpiryUs / 1000, contentType, responseTopic, correlationData,
                Values.pairs(userProperties), this.subscriptionIds, truncated);
    }

    public String topic() {
        return topic;
    }

    /** The payload, empty and never {@code null} for a zero-length one; the delivery's own array. */
    public byte[] payload() {
        return payload;
    }

    /** The QoS it was delivered at, at or below the publish's and the subscription's. */
    public int qos() {
        return qos;
    }

    public boolean retain() {
        return retain;
    }

    public boolean dup() {
        return dup;
    }

    /** The Packet Identifier, present at QoS 1 and 2. */
    public OptionalInt packetId() {
        return Values.optional(packetId);
    }

    /**
     * The Subscription Identifiers this delivery was caused by
     * ([MQTT-3.3.4-4]); more than one where overlapping subscriptions each
     * contributed, none where the server sent none. Against a server that
     * declares Subscription Identifiers unavailable, the answer is
     * {@link Mqtt#matches} over the client's own filters.
     */
    public List<Integer> subscriptionIds() {
        return subscriptionIds;
    }

    /** {@link #origin(boolean)} under Retain As Published 0, the default. */
    public Origin origin() {
        return origin;
    }

    /**
     * Where this delivery came from. {@code retainAsPublished} is the option
     * of the subscription that matched: under {@code false} the server sets
     * RETAIN only on a message sent because a subscription was made
     * ([MQTT-3.3.1-8]) and clears it on every forwarded one
     * ([MQTT-3.3.1-12]), so the flag is the answer; under {@code true} the
     * flag is the publisher's ([MQTT-3.3.1-13]) and a cached copy is
     * {@link Origin#UNKNOWABLE}.
     */
    public Origin origin(boolean retainAsPublished) {
        return retainAsPublished ? originAsPublished : origin;
    }

    /** Every property the PUBLISH carried. */
    public Properties properties() {
        return properties;
    }

    @Override
    public String toString() {
        return "Delivery(topic=" + topic + ", " + payload.length + " bytes, qos=" + qos + ", retain=" + retain
                + ", subscriptionIds=" + subscriptionIds + ")";
    }

    /** The properties of a delivered PUBLISH: the eight of the Python package's {@code properties} dict. */
    public static final class Properties {
        private final boolean payloadFormatUtf8;
        private final long messageExpiryMs;
        private final String contentType;
        private final String responseTopic;
        private final byte[] correlationData;
        private final List<Map.Entry<String, String>> userProperties;
        private final List<Integer> subscriptionIds;
        private final boolean truncated;

        Properties(boolean payloadFormatUtf8, long messageExpiryMs, String contentType, String responseTopic,
                byte[] correlationData, List<Map.Entry<String, String>> userProperties, List<Integer> subscriptionIds,
                boolean truncated) {
            this.payloadFormatUtf8 = payloadFormatUtf8;
            this.messageExpiryMs = messageExpiryMs;
            this.contentType = contentType;
            this.responseTopic = responseTopic;
            this.correlationData = correlationData;
            this.userProperties = userProperties;
            this.subscriptionIds = subscriptionIds;
            this.truncated = truncated;
        }

        /** Whether the Payload Format Indicator says UTF-8. */
        public boolean payloadFormatUtf8() {
            return payloadFormatUtf8;
        }

        /** What is left of the Message Expiry Interval, in whole milliseconds; empty for none. */
        public OptionalLong messageExpiryMillis() {
            return Values.optional(messageExpiryMs);
        }

        /** The Content Type, or {@code null}. */
        public String contentType() {
            return contentType;
        }

        /** The Response Topic, or {@code null}. */
        public String responseTopic() {
            return responseTopic;
        }

        /** The Correlation Data, or {@code null}; empty data is an empty array. */
        public byte[] correlationData() {
            return correlationData;
        }

        /** The User Properties in order, repeats kept. */
        public List<Map.Entry<String, String>> userProperties() {
            return userProperties;
        }

        /** {@link Delivery#subscriptionIds()}. */
        public List<Integer> subscriptionIds() {
            return subscriptionIds;
        }

        /**
         * Whether the PUBLISH carried more User Properties or Subscription
         * Identifiers than the library keeps ({@link ConnectOptions.Builder#maxUserProperties},
         * {@link ConnectOptions.Builder#maxSubscriptionIds}); the first are kept.
         */
        public boolean truncated() {
            return truncated;
        }
    }
}
