package net.doodleshnookie.weida.mqtt;

import java.util.OptionalLong;
import java.util.concurrent.TimeUnit;

/**
 * The message the server publishes when a connection ends abnormally
 * (3.1.2.5), immutable. It is declared in CONNECT and kept by the server,
 * which is why it is configuration ({@link ConnectOptions.Builder#will})
 * rather than a call. Its topic is a Topic Name, refused where the options
 * are built when it is not one ([MQTT-3.1.3-10]). The delay is the Will
 * Delay Interval: the server publishes the Will after it or at session end,
 * whichever is first, and not at all if a new connection to that session
 * arrives first ([MQTT-3.1.3-9]); none means at once.
 */
public final class Will {
    private final String topic;
    private final byte[] payload;
    private final int qos;
    private final boolean retain;
    private final long delayMs;
    private final long messageExpiryMs;
    private final String contentType;
    private final String responseTopic;
    private final byte[] correlationData;

    /** A Will of QoS 0 with no properties; {@code payload} {@code null} is empty. */
    public Will(String topic, byte[] payload) {
        this(builder(topic, payload));
    }

    private Will(Builder b) {
        this.topic = b.topic;
        this.payload = b.payload;
        this.qos = b.qos;
        this.retain = b.retain;
        this.delayMs = b.delayMs;
        this.messageExpiryMs = b.messageExpiryMs;
        this.contentType = b.contentType;
        this.responseTopic = b.responseTopic;
        this.correlationData = b.correlationData;
    }

    /** A builder of a Will to {@code topic}; {@code payload} {@code null} is empty. */
    public static Builder builder(String topic, byte[] payload) {
        return new Builder(topic, payload);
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

    /** The Will Delay Interval in milliseconds, empty for none (at once). */
    public OptionalLong delayMillis() {
        return Values.optional(delayMs);
    }

    /** The Message Expiry Interval in milliseconds, empty for none. */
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

    /** The Correlation Data (the array given), or {@code null}. */
    public byte[] correlationData() {
        return correlationData;
    }

    /** The C Will, for one options build; the caller drops it. */
    long build() {
        return Native.willNew(topic, payload, qos, retain, delayMs, messageExpiryMs, contentType, responseTopic,
                correlationData);
    }

    @Override
    public String toString() {
        return "Will(topic=" + topic + ", " + payload.length + " bytes, qos=" + qos + ", retain=" + retain + ")";
    }

    /** The fields of a {@link Will}, each checked where it is set. */
    public static final class Builder {
        private final String topic;
        private final byte[] payload;
        private int qos;
        private boolean retain;
        private long delayMs = -1;
        private long messageExpiryMs = -1;
        private String contentType;
        private String responseTopic;
        private byte[] correlationData;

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

        /** The Will Delay Interval, in whole milliseconds of {@code unit}. */
        public Builder delay(long duration, TimeUnit unit) {
            this.delayMs = Values.millis("delay", duration, unit);
            return this;
        }

        /** The Message Expiry Interval, in whole milliseconds of {@code unit}. */
        public Builder messageExpiry(long duration, TimeUnit unit) {
            this.messageExpiryMs = Values.millis("messageExpiry", duration, unit);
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

        /** Kept, not copied; {@code null} for none. */
        public Builder correlationData(byte[] correlationData) {
            this.correlationData = correlationData;
            return this;
        }

        public Will build() {
            return new Will(this);
        }
    }
}
