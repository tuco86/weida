package net.doodleshnookie.weida.amqp;

import java.io.ByteArrayOutputStream;
import java.math.BigInteger;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.OptionalLong;
import java.util.UUID;

/**
 * The sections of an encoded message (Part 3 section 3.2), decoded,
 * immutable: what a {@link Delivery}'s payload holds, and what
 * {@link Message#encode()} wrote. {@link #decode} reads them; the
 * library's decoder does the work and the encoded maps go through
 * {@link AmqpValue}.
 */
public final class Sections {
    private final Header header;
    private final Properties properties;
    private final Map<String, Object> applicationProperties;
    private final Map<Object, Object> messageAnnotations;
    private final Map<Object, Object> deliveryAnnotations;
    private final Map<Object, Object> footer;
    private final Object body;
    private final byte[] bareMessage;

    private Sections(long m, byte[] payload, long[] bare) {
        this.header = Native.messageHasHeader(m) ? new Header(m) : null;
        Properties read = new Properties(m);
        // The library has no "section present" question for properties: a
        // section with no field set reads as absent, as in Python.
        this.properties = read.asMap().isEmpty() ? null : read;
        this.applicationProperties = Native.messageHasApplicationProperties(m) ? applicationProperties(m) : null;
        this.messageAnnotations = map(Native.messageMessageAnnotations(m));
        this.deliveryAnnotations = map(Native.messageDeliveryAnnotations(m));
        this.footer = map(Native.messageFooter(m));
        this.body = body(m);
        this.bareMessage = Arrays.copyOfRange(payload, (int) bare[0], (int) (bare[0] + bare[1]));
    }

    /**
     * The sections of the message {@code payload} encodes.
     *
     * @throws AmqpException of kind {@code "Decode"} where the octets are not a message
     */
    public static Sections decode(byte[] payload) {
        Objects.requireNonNull(payload, "payload");
        long[] bare = new long[2];
        long m = Native.messageDecode(payload, bare);
        try {
            return new Sections(m, payload, bare);
        } finally {
            Native.release(Kind.MESSAGE, m);
        }
    }

    /** An encoded map the library returned, decoded, or {@code null} for none. */
    @SuppressWarnings("unchecked")
    static Map<Object, Object> map(byte[] encoded) {
        if (encoded == null) {
            return null;
        }
        Object value = AmqpValue.decode(encoded);
        if (!(value instanceof Map)) {
            throw AmqpException.of(AmqpException.Code.DECODE, "an annotation-like section is not a map");
        }
        return (Map<Object, Object>) value;
    }

    private static Map<String, Object> applicationProperties(long m) {
        Map<String, Object> out = new LinkedHashMap<String, Object>();
        int n = Native.messagePropertyCount(m);
        for (int i = 0; i < n; i++) {
            byte[] encoded = Native.messagePropertyEncoded(m, i);
            out.put(Native.messagePropertyKey(m, i), encoded == null ? null : AmqpValue.decode(encoded));
        }
        return Collections.unmodifiableMap(out);
    }

    private static Object body(long m) {
        int kind = Native.messageBodyKind(m);
        int n = Native.messageBodyCount(m);
        if (kind == BODY_DATA) {
            if (n == 1) {
                return Native.messageBodyData(m, 0);
            }
            ByteArrayOutputStream joined = new ByteArrayOutputStream();
            for (int i = 0; i < n; i++) {
                byte[] part = Native.messageBodyData(m, i);
                joined.write(part, 0, part.length);
            }
            return joined.toByteArray();
        }
        if (kind == BODY_VALUE) {
            byte[] encoded = Native.messageBodyEncoded(m, 0);
            return encoded == null ? null : AmqpValue.decode(encoded);
        }
        if (kind == BODY_SEQUENCE) {
            // One entry per amqp-sequence section, each itself a list:
            // flattening them would lose the boundaries the sender chose.
            List<Object> sequences = new ArrayList<Object>(n);
            for (int i = 0; i < n; i++) {
                byte[] encoded = Native.messageBodyEncoded(m, i);
                sequences.add(encoded == null ? Collections.emptyList() : AmqpValue.decode(encoded));
            }
            return Collections.unmodifiableList(sequences);
        }
        return null;
    }

    /** WEIDA_AMQP_BODY_DATA, _SEQUENCE, _VALUE (the wire's, held to the header by the tests). */
    static final int BODY_DATA = 1;
    static final int BODY_SEQUENCE = 2;
    static final int BODY_VALUE = 3;

    /** WEIDA_AMQP_MESSAGE_ID_ULONG, _UUID, _BINARY, _STRING. */
    static final int ID_ULONG = 0;
    static final int ID_UUID = 1;
    static final int ID_BINARY = 2;
    static final int ID_STRING = 3;

    /** The {@code header} section, or {@code null} for a message without one. */
    public Header header() {
        return header;
    }

    /** The {@code properties} section: the fields that were present; {@code null} for none. */
    public Properties properties() {
        return properties;
    }

    /**
     * The {@code application-properties} section by key in order, or
     * {@code null}: the section Part 3 restricts to simple values, which is
     * what makes it the one an intermediary filters on.
     */
    public Map<String, Object> applicationProperties() {
        return applicationProperties;
    }

    /** {@code message-annotations}: what travels with the message indefinitely; {@code null} for none. */
    public Map<Object, Object> messageAnnotations() {
        return messageAnnotations;
    }

    /** {@code delivery-annotations}: one hop only, sender to receiver; {@code null} for none. */
    public Map<Object, Object> deliveryAnnotations() {
        return deliveryAnnotations;
    }

    /** {@code footer}: the values computable only once the whole bare message is seen; {@code null} for none. */
    public Map<Object, Object> footer() {
        return footer;
    }

    /**
     * The body: a {@code byte[]} for one or more {@code data} sections (joined),
     * the value of an {@code amqp-value}, a list of the lists of
     * {@code amqp-sequence} sections, or {@code null} for no body section,
     * which Part 3 does not permit and a peer may still send.
     */
    public Object body() {
        return body;
    }

    /** The octets of the bare message exactly as they arrived: what a signature covers. The object's own array. */
    public byte[] bareMessage() {
        return bareMessage;
    }

    /** The five fields of a {@code header} section. */
    public static final class Header {
        private final boolean durable;
        private final int priority;
        private final long ttlMs;
        private final boolean firstAcquirer;
        private final long deliveryCount;

        Header(long m) {
            this.durable = Native.messageDurable(m);
            this.priority = Native.messagePriority(m);
            this.ttlMs = Native.messageTtlMs(m);
            this.firstAcquirer = Native.messageFirstAcquirer(m);
            this.deliveryCount = Native.messageDeliveryCount(m);
        }

        public boolean durable() {
            return durable;
        }

        public int priority() {
            return priority;
        }

        /** The time-to-live in milliseconds, as on the wire; empty for none. */
        public OptionalLong ttlMillis() {
            return Values.optional(ttlMs);
        }

        public boolean firstAcquirer() {
            return firstAcquirer;
        }

        public long deliveryCount() {
            return deliveryCount;
        }

        /** The five by name ({@code ttlMs} {@code null} for none), as the Python package's dict has them. */
        public Map<String, Object> asMap() {
            Map<String, Object> out = new LinkedHashMap<String, Object>();
            out.put("durable", durable);
            out.put("priority", priority);
            out.put("ttlMs", ttlMs < 0 ? null : ttlMs);
            out.put("firstAcquirer", firstAcquirer);
            out.put("deliveryCount", deliveryCount);
            return Collections.unmodifiableMap(out);
        }

        @Override
        public boolean equals(Object other) {
            return other instanceof Header && ((Header) other).asMap().equals(asMap());
        }

        @Override
        public int hashCode() {
            return asMap().hashCode();
        }

        @Override
        public String toString() {
            return "Header" + asMap();
        }
    }

    /**
     * The fields of a {@code properties} section that were present; every
     * getter returns {@code null} for one that was not. An identifier is a
     * {@code String}, a {@code Long} (a ulong past {@code Long.MAX_VALUE} a
     * {@code BigInteger}), a {@code byte[]} or a {@code UUID}; a time is
     * milliseconds since the epoch.
     */
    public static final class Properties {
        private final Map<String, Object> fields;

        Properties(long m) {
            Map<String, Object> out = new LinkedHashMap<String, Object>();
            present(out, "messageId", identifier(m, Native.messageIdKind(m), true));
            present(out, "correlationId", identifier(m, Native.correlationIdKind(m), false));
            present(out, "userId", Native.messageUserId(m));
            present(out, "to", Native.messageTo(m));
            present(out, "subject", Native.messageSubject(m));
            present(out, "replyTo", Native.messageReplyTo(m));
            present(out, "contentType", Native.messageContentType(m));
            present(out, "contentEncoding", Native.messageContentEncoding(m));
            present(out, "groupId", Native.messageGroupId(m));
            long[] stamp = new long[1];
            if (Native.messageAbsoluteExpiryTime(m, stamp)) {
                out.put("absoluteExpiryTime", stamp[0]);
            }
            if (Native.messageCreationTime(m, stamp)) {
                out.put("creationTime", stamp[0]);
            }
            long sequence = Native.messageGroupSequence(m);
            if (sequence >= 0) {
                out.put("groupSequence", sequence);
            }
            present(out, "replyToGroupId", Native.messageReplyToGroupId(m));
            this.fields = Collections.unmodifiableMap(out);
        }

        private static void present(Map<String, Object> out, String name, Object value) {
            if (value != null) {
                out.put(name, value);
            }
        }

        private static Object identifier(long m, int kind, boolean messageId) {
            if (kind < 0) {
                return null;
            }
            if (kind == ID_ULONG) {
                long v = messageId ? Native.messageIdUlong(m) : Native.correlationIdUlong(m);
                return v >= 0 ? (Object) v : BigInteger.valueOf(v).add(BigInteger.ONE.shiftLeft(64));
            }
            if (kind == ID_UUID) {
                byte[] octets = messageId ? Native.messageIdUuid(m) : Native.correlationIdUuid(m);
                long high = 0;
                long low = 0;
                for (int i = 0; i < 8; i++) {
                    high = (high << 8) | (octets[i] & 0xFF);
                    low = (low << 8) | (octets[i + 8] & 0xFF);
                }
                return new UUID(high, low);
            }
            if (kind == ID_BINARY) {
                byte[] b = messageId ? Native.messageIdBinary(m) : Native.correlationIdBinary(m);
                return b == null ? new byte[0] : b;
            }
            String s = messageId ? Native.messageIdString(m) : Native.correlationIdString(m);
            return s == null ? "" : s;
        }

        /** {@code String}, {@code Long}, {@code BigInteger}, {@code byte[]} or {@code UUID}, or {@code null}. */
        public Object messageId() {
            return fields.get("messageId");
        }

        /** As {@link #messageId()}. */
        public Object correlationId() {
            return fields.get("correlationId");
        }

        /** The array of the section; {@code null} for none. */
        public byte[] userId() {
            return (byte[]) fields.get("userId");
        }

        public String to() {
            return (String) fields.get("to");
        }

        public String subject() {
            return (String) fields.get("subject");
        }

        public String replyTo() {
            return (String) fields.get("replyTo");
        }

        public String contentType() {
            return (String) fields.get("contentType");
        }

        public String contentEncoding() {
            return (String) fields.get("contentEncoding");
        }

        /** Milliseconds since the epoch, or {@code null}. */
        public Long absoluteExpiryTime() {
            return (Long) fields.get("absoluteExpiryTime");
        }

        /** Milliseconds since the epoch, or {@code null}. */
        public Long creationTime() {
            return (Long) fields.get("creationTime");
        }

        public String groupId() {
            return (String) fields.get("groupId");
        }

        public Long groupSequence() {
            return (Long) fields.get("groupSequence");
        }

        public String replyToGroupId() {
            return (String) fields.get("replyToGroupId");
        }

        /** The fields present by their camelCase names, in the section's order. */
        public Map<String, Object> asMap() {
            return fields;
        }

        @Override
        public boolean equals(Object other) {
            return other instanceof Properties && AmqpValue.same(fields, ((Properties) other).fields);
        }

        @Override
        public int hashCode() {
            return AmqpValue.hash(fields);
        }

        @Override
        public String toString() {
            return "Properties" + fields.keySet();
        }
    }
}
