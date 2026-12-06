package net.doodleshnookie.weida.amqp;

import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.OptionalLong;

/**
 * The target terminus of a link: where messages go, immutable (Part 3
 * section 3.5.4). {@link #address()}, {@code durable},
 * {@code expiryPolicy}, {@code timeoutSeconds}, {@code dynamic},
 * {@code dynamicNodeProperties} and {@code capabilities} are those of a
 * {@link Source}; an anonymous target is {@code Target.builder().build()}.
 * Two targets whose fields are equal are equal.
 */
public final class Target {
    private final String address;
    private final Durability durable;
    private final ExpiryPolicy expiryPolicy;
    private final long timeoutSeconds;
    private final boolean dynamic;
    private final Map<?, ?> dynamicNodeProperties;
    private final byte[] dynamicNodePropertiesEncoded;
    private final List<String> capabilities;

    private Target(Builder b) {
        this.address = b.address;
        this.durable = b.durable;
        this.expiryPolicy = b.expiryPolicy;
        this.timeoutSeconds = b.timeoutSeconds;
        this.dynamic = b.dynamic;
        this.dynamicNodeProperties = b.dynamicNodeProperties;
        this.dynamicNodePropertiesEncoded = b.dynamicNodePropertiesEncoded;
        this.capabilities = b.capabilities;
    }

    private Target(long t) {
        this.address = Native.targetAddress(t);
        this.durable = Durability.of(Native.targetDurable(t));
        this.expiryPolicy = ExpiryPolicy.of(Native.targetExpiryPolicy(t));
        this.timeoutSeconds = Native.targetTimeout(t);
        this.dynamic = Native.targetDynamic(t);
        this.dynamicNodePropertiesEncoded = Native.targetDynamicNodeProperties(t);
        this.dynamicNodeProperties = Sections.map(dynamicNodePropertiesEncoded);
        this.capabilities = Values.listed(Native.targetCapabilities(t));
    }

    /** A target of the node at {@code address}, everything else the library's default. */
    public Target(String address) {
        this(builder(address));
    }

    /** A builder with no address: a dynamic target, or the anonymous one. */
    public static Builder builder() {
        return new Builder(null);
    }

    /** A builder of the target of the node at {@code address}. */
    public static Builder builder(String address) {
        return new Builder(Values.text("address", address));
    }

    /** Copies a target handle out and drops it. */
    static Target take(long t) {
        try {
            return new Target(t);
        } finally {
            Native.release(Kind.TARGET, t);
        }
    }

    /** {@link #take} of a handle, 0 or {@link Native#NONE} for none ({@code null}). */
    static Target takeOptional(long t) {
        return t == 0 || t == Native.NONE ? null : take(t);
    }

    /**
     * The target an encoding describes, every field read back.
     *
     * @throws AmqpException of kind {@code "Decode"} where the octets are no target
     */
    public static Target decode(byte[] encoded) {
        return take(Native.targetDecode(Objects.requireNonNull(encoded, "encoded")));
    }

    /** The target's encoding, as an {@code attach} carries it. */
    public byte[] encode() {
        long t = build();
        try {
            return Native.targetEncode(t);
        } finally {
            Native.release(Kind.TARGET, t);
        }
    }

    /** The C target, for one call; the caller drops it. */
    long build() {
        long t = Native.targetNew();
        try {
            if (address != null) {
                Native.targetSetAddress(t, address);
            }
            if (durable != null) {
                Native.targetSetDurable(t, durable.value());
            }
            if (expiryPolicy != null) {
                Native.targetSetExpiryPolicy(t, expiryPolicy.value());
            }
            if (timeoutSeconds >= 0) {
                Native.targetSetTimeout(t, timeoutSeconds);
            }
            if (dynamic) {
                Native.targetSetDynamic(t, true);
            }
            if (dynamicNodePropertiesEncoded != null) {
                Native.targetSetDynamicNodeProperties(t, dynamicNodePropertiesEncoded);
            }
            for (String capability : capabilities) {
                Native.targetAddCapability(t, capability);
            }
            return t;
        } catch (RuntimeException | Error e) {
            Native.release(Kind.TARGET, t);
            throw e;
        }
    }

    /** The address, or {@code null} for none. */
    public String address() {
        return address;
    }

    /** The durability, {@code null} where a built target left it to the library. */
    public Durability durable() {
        return durable;
    }

    /** The expiry policy, {@code null} where a built target left it to the library. */
    public ExpiryPolicy expiryPolicy() {
        return expiryPolicy;
    }

    /** The timeout in whole seconds, empty where a built target left it to the library. */
    public OptionalLong timeoutSeconds() {
        return Values.optional(timeoutSeconds);
    }

    public boolean dynamic() {
        return dynamic;
    }

    /** The properties of a dynamic node, or {@code null}: the map given, or the one decoded. */
    public Map<?, ?> dynamicNodeProperties() {
        return dynamicNodeProperties;
    }

    public List<String> capabilities() {
        return capabilities;
    }

    @Override
    public boolean equals(Object other) {
        if (!(other instanceof Target)) {
            return false;
        }
        Target that = (Target) other;
        return Objects.equals(address, that.address) && durable == that.durable
                && expiryPolicy == that.expiryPolicy && timeoutSeconds == that.timeoutSeconds
                && dynamic == that.dynamic && AmqpValue.same(dynamicNodeProperties, that.dynamicNodeProperties)
                && capabilities.equals(that.capabilities);
    }

    @Override
    public int hashCode() {
        return Objects.hash(address, dynamic);
    }

    @Override
    public String toString() {
        return "Target(address=" + address + ", dynamic=" + dynamic + ")";
    }

    /** The fields of a {@link Target}, each checked where it is set. */
    public static final class Builder {
        private final String address;
        private Durability durable;
        private ExpiryPolicy expiryPolicy;
        private long timeoutSeconds = -1;
        private boolean dynamic;
        private Map<?, ?> dynamicNodeProperties;
        private byte[] dynamicNodePropertiesEncoded;
        private List<String> capabilities = Collections.emptyList();

        Builder(String address) {
            this.address = address;
        }

        public Builder durable(Durability durable) {
            this.durable = Objects.requireNonNull(durable, "durable");
            return this;
        }

        public Builder expiryPolicy(ExpiryPolicy expiryPolicy) {
            this.expiryPolicy = Objects.requireNonNull(expiryPolicy, "expiryPolicy");
            return this;
        }

        /** Whole seconds the terminus outlives its expiry policy, an unsigned 32-bit value. */
        public Builder timeoutSeconds(long seconds) {
            this.timeoutSeconds = Values.u32("timeoutSeconds", seconds);
            return this;
        }

        /** Asks the peer to create the node and report its address. */
        public Builder dynamic(boolean dynamic) {
            this.dynamic = dynamic;
            return this;
        }

        /** The properties of a dynamic node: a map, string keys as symbols, encoded here (the map is kept). */
        public Builder dynamicNodeProperties(Map<?, ?> properties) {
            this.dynamicNodePropertiesEncoded = AmqpValue.encodeMap("dynamicNodeProperties", properties);
            this.dynamicNodeProperties = properties;
            return this;
        }

        public Builder capabilities(String... capabilities) {
            this.capabilities = Values.strings("capabilities", capabilities);
            return this;
        }

        public Target build() {
            return new Target(this);
        }
    }
}
