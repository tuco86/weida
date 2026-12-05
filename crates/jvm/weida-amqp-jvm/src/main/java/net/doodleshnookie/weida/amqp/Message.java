package net.doodleshnookie.weida.amqp;

import java.math.BigInteger;
import java.util.Collections;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.OptionalLong;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

/**
 * One message to send, immutable: the body, and the sections around it
 * (Part 3 section 3.2).
 *
 * <p>The body is chosen by the factory: {@link #data(byte[])} sends octets
 * as one {@code data} section, which is what a payload is;
 * {@link #text(String)} sends a string as an {@code amqp-value} (what every
 * broker's own example sends); {@link #value(Object)} sends any value
 * {@link AmqpValue#encode} can spell as an {@code amqp-value}. Choosing a
 * section for somebody else's wire format is not this library's to choose,
 * so there is no default between octets and text.
 *
 * <p>The fields are those of the sections: the header's {@code durable} (a
 * demand, not a hint: a target that cannot honour it MUST refuse the
 * message), {@code priority}, {@code ttl}, {@code firstAcquirer} and
 * {@code deliveryCount}; the properties ({@code messageId} and
 * {@code correlationId} a {@link String}, a {@link Long} or
 * {@link BigInteger} as ulong, a {@code byte[]} or a {@link UUID}; times in
 * milliseconds since the epoch); {@code applicationProperties} (string keys,
 * simple values); {@code messageAnnotations}, {@code deliveryAnnotations} and
 * {@code footer} (maps, string keys as symbols). Every value is checked, and
 * every map encoded, where it is set; the arrays and maps given are kept,
 * not copied.
 */
public final class Message {
    /** Which section the body is. */
    public enum BodyKind {
        /** One {@code data} section: {@link #body()} is the {@code byte[]}. */
        DATA,
        /** An {@code amqp-value} of a string: {@link #body()} is the {@code String}. */
        TEXT,
        /** An {@code amqp-value}: {@link #body()} is the value. */
        VALUE
    }

    private final BodyKind bodyKind;
    private final Object body;
    private final byte[] bodyEncoded;
    private final boolean durable;
    private final int priority;
    private final long ttlMs;
    private final Boolean firstAcquirer;
    private final long deliveryCount;
    private final Object messageId;
    private final Object correlationId;
    private final byte[] userId;
    private final String to;
    private final String subject;
    private final String replyTo;
    private final String contentType;
    private final String contentEncoding;
    private final String groupId;
    private final String replyToGroupId;
    private final long groupSequence;
    private final Long absoluteExpiryTime;
    private final Long creationTime;
    private final Map<String, Object> applicationProperties;
    private final Map<String, byte[]> applicationPropertiesEncoded;
    private final Map<?, ?> messageAnnotations;
    private final byte[] messageAnnotationsEncoded;
    private final Map<?, ?> deliveryAnnotations;
    private final byte[] deliveryAnnotationsEncoded;
    private final Map<?, ?> footer;
    private final byte[] footerEncoded;

    /** A message of one {@code data} section and nothing else. */
    public Message(byte[] body) {
        this(data(body));
    }

    private Message(Builder b) {
        this.bodyKind = b.bodyKind;
        this.body = b.body;
        this.bodyEncoded = b.bodyEncoded;
        this.durable = b.durable;
        this.priority = b.priority;
        this.ttlMs = b.ttlMs;
        this.firstAcquirer = b.firstAcquirer;
        this.deliveryCount = b.deliveryCount;
        this.messageId = b.messageId;
        this.correlationId = b.correlationId;
        this.userId = b.userId;
        this.to = b.to;
        this.subject = b.subject;
        this.replyTo = b.replyTo;
        this.contentType = b.contentType;
        this.contentEncoding = b.contentEncoding;
        this.groupId = b.groupId;
        this.replyToGroupId = b.replyToGroupId;
        this.groupSequence = b.groupSequence;
        this.absoluteExpiryTime = b.absoluteExpiryTime;
        this.creationTime = b.creationTime;
        if (b.applicationProperties == null) {
            this.applicationProperties = null;
            this.applicationPropertiesEncoded = null;
        } else {
            this.applicationProperties =
                    Collections.unmodifiableMap(new LinkedHashMap<String, Object>(b.applicationProperties));
            this.applicationPropertiesEncoded = new LinkedHashMap<String, byte[]>(b.applicationPropertiesEncoded);
        }
        this.messageAnnotations = b.messageAnnotations;
        this.messageAnnotationsEncoded = b.messageAnnotationsEncoded;
        this.deliveryAnnotations = b.deliveryAnnotations;
        this.deliveryAnnotationsEncoded = b.deliveryAnnotationsEncoded;
        this.footer = b.footer;
        this.footerEncoded = b.footerEncoded;
    }

    /** A builder of a message whose body is {@code body} as one {@code data} section (kept, not copied). */
    public static Builder data(byte[] body) {
        return new Builder(BodyKind.DATA, Objects.requireNonNull(body, "body"), null);
    }

    /** A builder of a message whose body is {@code body} as an {@code amqp-value} of a string. */
    public static Builder text(String body) {
        return new Builder(BodyKind.TEXT, body, AmqpValue.encode(Objects.requireNonNull(body, "body")));
    }

    /** A builder of a message whose body is {@code value} as an {@code amqp-value}; {@code null} is AMQP null. */
    public static Builder value(Object value) {
        return new Builder(BodyKind.VALUE, value, AmqpValue.encode(value));
    }

    public BodyKind bodyKind() {
        return bodyKind;
    }

    /** The body as given: a {@code byte[]}, a {@code String} or the value, by {@link #bodyKind()}. */
    public Object body() {
        return body;
    }

    public boolean durable() {
        return durable;
    }

    /** The priority, or -1 for none. */
    public int priority() {
        return priority;
    }

    /** The time-to-live in milliseconds, empty for none. */
    public OptionalLong ttlMillis() {
        return Values.optional(ttlMs);
    }

    /** {@code first-acquirer}, or {@code null} for none. */
    public Boolean firstAcquirer() {
        return firstAcquirer;
    }

    /** The delivery count, empty for none. */
    public OptionalLong deliveryCount() {
        return Values.optional(deliveryCount);
    }

    /** The message-id as given, or {@code null}. */
    public Object messageId() {
        return messageId;
    }

    /** The correlation-id as given, or {@code null}. */
    public Object correlationId() {
        return correlationId;
    }

    /** The user-id (the array given), or {@code null}. */
    public byte[] userId() {
        return userId;
    }

    public String to() {
        return to;
    }

    public String subject() {
        return subject;
    }

    public String replyTo() {
        return replyTo;
    }

    public String contentType() {
        return contentType;
    }

    public String contentEncoding() {
        return contentEncoding;
    }

    public String groupId() {
        return groupId;
    }

    public String replyToGroupId() {
        return replyToGroupId;
    }

    /** The group-sequence, empty for none. */
    public OptionalLong groupSequence() {
        return Values.optional(groupSequence);
    }

    /** Milliseconds since the epoch, or {@code null}. */
    public Long absoluteExpiryTime() {
        return absoluteExpiryTime;
    }

    /** Milliseconds since the epoch, or {@code null}. */
    public Long creationTime() {
        return creationTime;
    }

    /** The application properties in order, unmodifiable, or {@code null}. */
    public Map<String, Object> applicationProperties() {
        return applicationProperties;
    }

    /** The map given, or {@code null}. */
    public Map<?, ?> messageAnnotations() {
        return messageAnnotations;
    }

    /** The map given, or {@code null}. */
    public Map<?, ?> deliveryAnnotations() {
        return deliveryAnnotations;
    }

    /** The map given, or {@code null}. */
    public Map<?, ?> footer() {
        return footer;
    }

    /**
     * The message's encoding: every section, as a send writes it and
     * {@link Link#sendPayloadAsync} takes it.
     */
    public byte[] encode() {
        long m = build();
        try {
            return Native.messageEncode(m);
        } finally {
            Native.release(Kind.MESSAGE, m);
        }
    }

    /** The C message, for one send; the caller drops it. */
    long build() {
        long m = bodyKind == BodyKind.DATA ? Native.messageNewData((byte[]) body) : Native.messageNewValue(bodyEncoded);
        try {
            if (durable || priority >= 0 || ttlMs >= 0 || firstAcquirer != null || deliveryCount >= 0) {
                Native.messageSetDurable(m, durable);
            }
            if (priority >= 0) {
                Native.messageSetPriority(m, priority);
            }
            if (ttlMs >= 0) {
                Native.messageSetTtlMs(m, ttlMs);
            }
            if (firstAcquirer != null) {
                Native.messageSetFirstAcquirer(m, firstAcquirer);
            }
            if (deliveryCount >= 0) {
                Native.messageSetDeliveryCount(m, deliveryCount);
            }
            if (to != null) {
                Native.messageSetTo(m, to);
            }
            if (subject != null) {
                Native.messageSetSubject(m, subject);
            }
            if (replyTo != null) {
                Native.messageSetReplyTo(m, replyTo);
            }
            if (contentType != null) {
                Native.messageSetContentType(m, contentType);
            }
            if (contentEncoding != null) {
                Native.messageSetContentEncoding(m, contentEncoding);
            }
            if (groupId != null) {
                Native.messageSetGroupId(m, groupId);
            }
            if (replyToGroupId != null) {
                Native.messageSetReplyToGroupId(m, replyToGroupId);
            }
            if (messageId != null) {
                setIdentifier(m, messageId, true);
            }
            if (correlationId != null) {
                setIdentifier(m, correlationId, false);
            }
            if (userId != null) {
                Native.messageSetUserId(m, userId);
            }
            if (groupSequence >= 0) {
                Native.messageSetGroupSequence(m, groupSequence);
            }
            if (absoluteExpiryTime != null) {
                Native.messageSetAbsoluteExpiryTime(m, absoluteExpiryTime);
            }
            if (creationTime != null) {
                Native.messageSetCreationTime(m, creationTime);
            }
            if (applicationPropertiesEncoded != null) {
                for (Map.Entry<String, byte[]> property : applicationPropertiesEncoded.entrySet()) {
                    Native.messageSetPropertyEncoded(m, property.getKey(), property.getValue());
                }
            }
            if (messageAnnotationsEncoded != null) {
                Native.messageSetMessageAnnotations(m, messageAnnotationsEncoded);
            }
            if (deliveryAnnotationsEncoded != null) {
                Native.messageSetDeliveryAnnotations(m, deliveryAnnotationsEncoded);
            }
            if (footerEncoded != null) {
                Native.messageSetFooter(m, footerEncoded);
            }
            return m;
        } catch (RuntimeException | Error e) {
            Native.release(Kind.MESSAGE, m);
            throw e;
        }
    }

    private static void setIdentifier(long m, Object id, boolean messageId) {
        if (id instanceof String) {
            if (messageId) {
                Native.messageSetMessageIdString(m, (String) id);
            } else {
                Native.messageSetCorrelationIdString(m, (String) id);
            }
        } else if (id instanceof UUID) {
            byte[] octets = uuid((UUID) id);
            if (messageId) {
                Native.messageSetMessageIdUuid(m, octets);
            } else {
                Native.messageSetCorrelationIdUuid(m, octets);
            }
        } else if (id instanceof byte[]) {
            if (messageId) {
                Native.messageSetMessageIdBinary(m, (byte[]) id);
            } else {
                Native.messageSetCorrelationIdBinary(m, (byte[]) id);
            }
        } else {
            // A ulong's 64 bits: BigInteger.longValue keeps the low 64.
            long bits = ((Number) id).longValue();
            if (messageId) {
                Native.messageSetMessageIdUlong(m, bits);
            } else {
                Native.messageSetCorrelationIdUlong(m, bits);
            }
        }
    }

    private static byte[] uuid(UUID id) {
        byte[] out = new byte[16];
        long high = id.getMostSignificantBits();
        long low = id.getLeastSignificantBits();
        for (int i = 0; i < 8; i++) {
            out[i] = (byte) (high >>> (56 - 8 * i));
            out[8 + i] = (byte) (low >>> (56 - 8 * i));
        }
        return out;
    }

    private static final BigInteger ULONG_MAX = BigInteger.ONE.shiftLeft(64).subtract(BigInteger.ONE);

    /** {@code id} as an identifier: checked, the kept value. */
    static Object identifier(String name, Object id) {
        Objects.requireNonNull(id, name);
        if (id instanceof String) {
            return Values.text(name, (String) id);
        }
        if (id instanceof Long || id instanceof Integer || id instanceof Short || id instanceof Byte) {
            long v = ((Number) id).longValue();
            if (v < 0) {
                throw new IllegalArgumentException(name + " as a ulong is 0 to 2^64-1, not " + v);
            }
            return v;
        }
        if (id instanceof BigInteger) {
            BigInteger v = (BigInteger) id;
            if (v.signum() < 0 || v.compareTo(ULONG_MAX) > 0) {
                throw new IllegalArgumentException(name + " as a ulong is 0 to 2^64-1, not " + v);
            }
            return v;
        }
        if (id instanceof byte[] || id instanceof UUID) {
            return id;
        }
        throw new IllegalArgumentException(
                name + " is a String, a Long or BigInteger (ulong), a byte[] or a UUID, not " + AmqpValue.typeOf(id));
    }

    @Override
    public String toString() {
        return "Message(" + bodyKind.name().toLowerCase(java.util.Locale.ROOT) + ", subject=" + subject + ")";
    }

    /** The fields of a {@link Message}, each checked where it is set. */
    public static final class Builder {
        private final BodyKind bodyKind;
        private final Object body;
        private final byte[] bodyEncoded;
        private boolean durable;
        private int priority = -1;
        private long ttlMs = -1;
        private Boolean firstAcquirer;
        private long deliveryCount = -1;
        private Object messageId;
        private Object correlationId;
        private byte[] userId;
        private String to;
        private String subject;
        private String replyTo;
        private String contentType;
        private String contentEncoding;
        private String groupId;
        private String replyToGroupId;
        private long groupSequence = -1;
        private Long absoluteExpiryTime;
        private Long creationTime;
        private Map<String, Object> applicationProperties;
        private Map<String, byte[]> applicationPropertiesEncoded;
        private Map<?, ?> messageAnnotations;
        private byte[] messageAnnotationsEncoded;
        private Map<?, ?> deliveryAnnotations;
        private byte[] deliveryAnnotationsEncoded;
        private Map<?, ?> footer;
        private byte[] footerEncoded;

        Builder(BodyKind bodyKind, Object body, byte[] bodyEncoded) {
            this.bodyKind = bodyKind;
            this.body = bodyKind == BodyKind.TEXT ? Values.text("body", (String) body) : body;
            this.bodyEncoded = bodyEncoded;
        }

        /** The header's {@code durable}: a demand the target must honour or refuse the message for. */
        public Builder durable(boolean durable) {
            this.durable = durable;
            return this;
        }

        /** 0 to 255. */
        public Builder priority(int priority) {
            this.priority = (int) Values.bounded("priority", priority, 255);
            return this;
        }

        /** The time-to-live, in whole milliseconds of {@code unit}. */
        public Builder ttl(long duration, TimeUnit unit) {
            this.ttlMs = Values.millis("ttl", duration, unit);
            return this;
        }

        public Builder firstAcquirer(boolean firstAcquirer) {
            this.firstAcquirer = firstAcquirer;
            return this;
        }

        /** An unsigned 32-bit value. */
        public Builder deliveryCount(long count) {
            this.deliveryCount = Values.u32("deliveryCount", count);
            return this;
        }

        /** A {@code String}, a {@code Long} or {@code BigInteger} (ulong), a {@code byte[]} or a {@code UUID}. */
        public Builder messageId(Object id) {
            this.messageId = identifier("messageId", id);
            return this;
        }

        /** As {@link #messageId}. */
        public Builder correlationId(Object id) {
            this.correlationId = identifier("correlationId", id);
            return this;
        }

        /** Kept, not copied. */
        public Builder userId(byte[] userId) {
            this.userId = Objects.requireNonNull(userId, "userId");
            return this;
        }

        public Builder to(String to) {
            this.to = Values.text("to", to);
            return this;
        }

        public Builder subject(String subject) {
            this.subject = Values.text("subject", subject);
            return this;
        }

        public Builder replyTo(String replyTo) {
            this.replyTo = Values.text("replyTo", replyTo);
            return this;
        }

        public Builder contentType(String contentType) {
            this.contentType = Values.text("contentType", contentType);
            return this;
        }

        public Builder contentEncoding(String contentEncoding) {
            this.contentEncoding = Values.text("contentEncoding", contentEncoding);
            return this;
        }

        public Builder groupId(String groupId) {
            this.groupId = Values.text("groupId", groupId);
            return this;
        }

        public Builder replyToGroupId(String replyToGroupId) {
            this.replyToGroupId = Values.text("replyToGroupId", replyToGroupId);
            return this;
        }

        /** An unsigned 32-bit value. */
        public Builder groupSequence(long sequence) {
            this.groupSequence = Values.u32("groupSequence", sequence);
            return this;
        }

        /** Milliseconds since the epoch, either sign. */
        public Builder absoluteExpiryTime(long epochMillis) {
            this.absoluteExpiryTime = epochMillis;
            return this;
        }

        public Builder absoluteExpiryTime(Date time) {
            return absoluteExpiryTime(Objects.requireNonNull(time, "time").getTime());
        }

        /** Milliseconds since the epoch, either sign. */
        public Builder creationTime(long epochMillis) {
            this.creationTime = epochMillis;
            return this;
        }

        public Builder creationTime(Date time) {
            return creationTime(Objects.requireNonNull(time, "time").getTime());
        }

        /** Adds one application property, encoded here; a key given again replaces its value. */
        public Builder applicationProperty(String key, Object value) {
            Values.text("applicationProperties key", key);
            byte[] encoded = AmqpValue.encode(value);
            if (applicationProperties == null) {
                applicationProperties = new LinkedHashMap<String, Object>();
                applicationPropertiesEncoded = new LinkedHashMap<String, byte[]>();
            }
            applicationProperties.put(key, value);
            applicationPropertiesEncoded.put(key, encoded);
            return this;
        }

        /** Adds every entry of {@code properties}, in its order. */
        public Builder applicationProperties(Map<String, ?> properties) {
            Objects.requireNonNull(properties, "applicationProperties");
            if (applicationProperties == null) {
                applicationProperties = new LinkedHashMap<String, Object>();
                applicationPropertiesEncoded = new LinkedHashMap<String, byte[]>();
            }
            for (Map.Entry<String, ?> property : properties.entrySet()) {
                applicationProperty(property.getKey(), property.getValue());
            }
            return this;
        }

        /** {@code message-annotations}: a map, string keys as symbols, encoded here (the map is kept). */
        public Builder messageAnnotations(Map<?, ?> annotations) {
            this.messageAnnotationsEncoded = AmqpValue.encodeMap("messageAnnotations", annotations);
            this.messageAnnotations = annotations;
            return this;
        }

        /** {@code delivery-annotations}: a map, string keys as symbols, encoded here (the map is kept). */
        public Builder deliveryAnnotations(Map<?, ?> annotations) {
            this.deliveryAnnotationsEncoded = AmqpValue.encodeMap("deliveryAnnotations", annotations);
            this.deliveryAnnotations = annotations;
            return this;
        }

        /** {@code footer}: a map, string keys as symbols, encoded here (the map is kept). */
        public Builder footer(Map<?, ?> footer) {
            this.footerEncoded = AmqpValue.encodeMap("footer", footer);
            this.footer = footer;
            return this;
        }

        public Message build() {
            return new Message(this);
        }
    }
}
