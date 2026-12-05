package net.doodleshnookie.weida.mqtt;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.concurrent.TimeUnit;

/**
 * One Application Message to publish, immutable. {@code topic} is a Topic
 * Name and never a filter: {@code +} and {@code #} are refused when the
 * message is published, because a name is not a pattern ([MQTT-3.3.2-2]).
 * The payload is bytes, empty by default; the array given is kept, not
 * copied, and read when the message is published, so a caller that changes
 * it before then publishes the change. A {@link Delivery} is what a
 * subscriber reads; the two differ ({@code dup} and the packet identifier
 * are on no publish, and {@code retain} is an instruction here and an
 * observation there).
 */
public final class Message {
    private final String topic;
    private final byte[] payload;
    private final int qos;
    private final boolean retain;
    private final String contentType;
    private final String responseTopic;
    private final byte[] correlationData;
    private final long messageExpiryMs;
    private final boolean payloadFormatUtf8;
    private final List<Map.Entry<String, String>> userProperties;

    /** A message of QoS 0 with no properties; {@code payload} {@code null} is empty. */
    public Message(String topic, byte[] payload) {
        this(builder(topic, payload));
    }

    private Message(Builder b) {
        this.topic = b.topic;
        this.payload = b.payload;
        this.qos = b.qos;
        this.retain = b.retain;
        this.contentType = b.contentType;
        this.responseTopic = b.responseTopic;
        this.correlationData = b.correlationData;
        this.messageExpiryMs = b.messageExpiryMs;
        this.payloadFormatUtf8 = b.payloadFormatUtf8;
        this.userProperties = Values.frozen(b.userProperties);
    }

    /** A builder of a message to {@code topic}; {@code payload} {@code null} is empty. */
    public static Builder builder(String topic, byte[] payload) {
        return new Builder(topic, payload);
    }

    /**
     * The delete of a topic's retained message: RETAIN 1 and an empty
     * payload, which removes the retained message, is delivered to current
     * subscribers as a normal message, and is itself not stored
     * ([MQTT-3.3.1-6]).
     */
    public static Message deleteRetained(String topic, int qos) {
        return builder(topic, null).qos(qos).retain(true).build();
    }

    /** {@link #deleteRetained(String, int)} at QoS 0. */
    public static Message deleteRetained(String topic) {
        return deleteRetained(topic, 0);
    }

    public String topic() {
        return topic;
    }

    /** The payload: the array given, not a copy. */
    public byte[] payload() {
        return payload;
    }

    public int qos() {
        return qos;
    }

    public boolean retain() {
        return retain;
    }

    /** The Content Type, or {@code null}. */
    public String contentType() {
        return contentType;
    }

    /** The Response Topic, or {@code null}. */
    public String responseTopic() {
        return responseTopic;
    }

    /** The Correlation Data (the array given), or {@code null}. */
    public byte[] correlationData() {
        return correlationData;
    }

    /** The Message Expiry Interval in milliseconds, empty for none. */
    public OptionalLong messageExpiryMillis() {
        return Values.optional(messageExpiryMs);
    }

    /** Whether the Payload Format Indicator says UTF-8: a hint the publisher sets, not an encoding (3.3.2.3.2). */
    public boolean payloadFormatUtf8() {
        return payloadFormatUtf8;
    }

    /** The User Properties in order, repeats kept ([MQTT-3.3.2-17]). */
    public List<Map.Entry<String, String>> userProperties() {
        return userProperties;
    }

    /** The C message, for one publish; the caller drops it ({@link Kind#MESSAGE}). */
    long build() {
        return Native.messageNew(topic, payload, qos, retain, payloadFormatUtf8, messageExpiryMs, contentType,
                responseTopic, correlationData, Values.flat(userProperties));
    }

    @Override
    public String toString() {
        return "Message(topic=" + topic + ", " + payload.length + " bytes, qos=" + qos + ", retain=" + retain + ")";
    }

    /** The fields of a {@link Message}, each checked where it is set. */
    public static final class Builder {
        private final String topic;
        private final byte[] payload;
        private int qos;
        private boolean retain;
        private String contentType;
        private String responseTopic;
        private byte[] correlationData;
        private long messageExpiryMs = -1;
        private boolean payloadFormatUtf8;
        private final List<Map.Entry<String, String>> userProperties = new ArrayList<Map.Entry<String, String>>();

        Builder(String topic, byte[] payload) {
            this.topic = Values.text("topic", topic);
            this.payload = payload == null ? Values.EMPTY : payload;
        }

        /** 0, 1 or 2. */
        public Builder qos(int qos) {
            this.qos = Values.qos(qos);
            return this;
        }

        public Builder retain(boolean retain) {
            this.retain = retain;
            return this;
        }

        /** {@code null} for none. */
        public Builder contentType(String contentType) {
            this.contentType = Values.optionalText("contentType", contentType);
            return this;
        }

        /** {@code null} for none. */
        public Builder responseTopic(String responseTopic) {
            this.responseTopic = Values.optionalText("responseTopic", responseTopic);
            return this;
        }

        /** Kept, not copied; {@code null} for none, an empty array is empty data. */
        public Builder correlationData(byte[] correlationData) {
            this.correlationData = correlationData;
            return this;
        }

        /** The Message Expiry Interval, in whole milliseconds of {@code unit}. */
        public Builder messageExpiry(long duration, TimeUnit unit) {
            this.messageExpiryMs = Values.millis("messageExpiry", duration, unit);
            return this;
        }

        public Builder payloadFormatUtf8(boolean utf8) {
            this.payloadFormatUtf8 = utf8;
            return this;
        }

        /** Adds one User Property; a name may repeat, and order is kept. */
        public Builder userProperty(String name, String value) {
            userProperties.add(Values.pair("userProperty", name, value));
            return this;
        }

        public Message build() {
            return new Message(this);
        }
    }
}
