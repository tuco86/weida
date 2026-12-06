package net.doodleshnookie.weida.amqp;

import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.OptionalLong;

/**
 * The source terminus of a link: where messages come from, immutable (Part 3
 * section 3.5.3). {@link #address()} names the node; {@code dynamic} asks
 * the peer to create one and report its address (read from
 * {@link Negotiated#remoteSource()}). {@code durable} and
 * {@code expiryPolicy} say what of the terminus survives and when its
 * {@code timeoutSeconds} start (the protocol counts whole seconds);
 * {@code distributionMode} whether a message is moved or copied;
 * {@code filter} is a map (string keys are symbols), for instance of a
 * {@link Described} selector; {@code defaultOutcome} one value (a described
 * outcome); {@code outcomes} the outcome symbols the source supports. The
 * library validates and carries these and interprets none of them.
 *
 * <p>Built with {@link #builder()}, every option not set is left to the
 * library's default ({@code null} or empty here); a source the peer sent, or
 * one {@link #decode decoded}, has every field, the library's default where
 * nothing was set, and its maps as {@link AmqpValue#decode} returns them.
 * Two sources whose fields are equal are equal.
 */
public final class Source {
    private final String address;
    private final Durability durable;
    private final ExpiryPolicy expiryPolicy;
    private final long timeoutSeconds;
    private final boolean dynamic;
    private final Map<?, ?> dynamicNodeProperties;
    private final byte[] dynamicNodePropertiesEncoded;
    private final List<String> capabilities;
    private final DistributionMode distributionMode;
    private final Map<?, ?> filter;
    private final byte[] filterEncoded;
    private final Object defaultOutcome;
    private final byte[] defaultOutcomeEncoded;
    private final List<String> outcomes;

    private Source(Builder b) {
        this.address = b.address;
        this.durable = b.durable;
        this.expiryPolicy = b.expiryPolicy;
        this.timeoutSeconds = b.timeoutSeconds;
        this.dynamic = b.dynamic;
        this.dynamicNodeProperties = b.dynamicNodeProperties;
        this.dynamicNodePropertiesEncoded = b.dynamicNodePropertiesEncoded;
        this.capabilities = b.capabilities;
        this.distributionMode = b.distributionMode;
        this.filter = b.filter;
        this.filterEncoded = b.filterEncoded;
        this.defaultOutcome = b.defaultOutcome;
        this.defaultOutcomeEncoded = b.defaultOutcomeEncoded;
        this.outcomes = b.outcomes;
    }

    private Source(long s) {
        this.address = Native.sourceAddress(s);
        this.durable = Durability.of(Native.sourceDurable(s));
        this.expiryPolicy = ExpiryPolicy.of(Native.sourceExpiryPolicy(s));
        this.timeoutSeconds = Native.sourceTimeout(s);
        this.dynamic = Native.sourceDynamic(s);
        this.dynamicNodePropertiesEncoded = Native.sourceDynamicNodeProperties(s);
        this.dynamicNodeProperties = Sections.map(dynamicNodePropertiesEncoded);
        this.capabilities = Values.listed(Native.sourceCapabilities(s));
        int mode = Native.sourceDistributionMode(s);
        this.distributionMode = mode < 0 ? null : DistributionMode.of(mode);
        this.filterEncoded = Native.sourceFilter(s);
        this.filter = Sections.map(filterEncoded);
        this.defaultOutcomeEncoded = Native.sourceDefaultOutcome(s);
        this.defaultOutcome = defaultOutcomeEncoded == null ? null : AmqpValue.decode(defaultOutcomeEncoded);
        this.outcomes = Values.listed(Native.sourceOutcomes(s));
    }

    /** A source of the node at {@code address}, everything else the library's default. */
    public Source(String address) {
        this(builder(address));
    }

    /** A builder with no address: a dynamic source, or the library's default one. */
    public static Builder builder() {
        return new Builder(null);
    }

    /** A builder of the source of the node at {@code address}. */
    public static Builder builder(String address) {
        return new Builder(Values.text("address", address));
    }

    /** Copies a source handle out and drops it. */
    static Source take(long s) {
        try {
            return new Source(s);
        } finally {
            Native.release(Kind.SOURCE, s);
        }
    }

    /** {@link #take} of a handle, 0 or {@link Native#NONE} for none ({@code null}). */
    static Source takeOptional(long s) {
        return s == 0 || s == Native.NONE ? null : take(s);
    }

    /**
     * The source an encoding describes, every field read back.
     *
     * @throws AmqpException of kind {@code "Decode"} where the octets are no source
     */
    public static Source decode(byte[] encoded) {
        return take(Native.sourceDecode(Objects.requireNonNull(encoded, "encoded")));
    }

    /** The source's encoding, as an {@code attach} carries it. */
    public byte[] encode() {
        long s = build();
        try {
            return Native.sourceEncode(s);
        } finally {
            Native.release(Kind.SOURCE, s);
        }
    }

    /** The C source, for one call; the caller drops it. */
    long build() {
        long s = Native.sourceNew();
        try {
            if (address != null) {
                Native.sourceSetAddress(s, address);
            }
            if (durable != null) {
                Native.sourceSetDurable(s, durable.value());
            }
            if (expiryPolicy != null) {
                Native.sourceSetExpiryPolicy(s, expiryPolicy.value());
            }
            if (timeoutSeconds >= 0) {
                Native.sourceSetTimeout(s, timeoutSeconds);
            }
            if (dynamic) {
                Native.sourceSetDynamic(s, true);
            }
            if (dynamicNodePropertiesEncoded != null) {
                Native.sourceSetDynamicNodeProperties(s, dynamicNodePropertiesEncoded);
            }
            for (String capability : capabilities) {
                Native.sourceAddCapability(s, capability);
            }
            if (distributionMode != null) {
                Native.sourceSetDistributionMode(s, distributionMode.value());
            }
            if (filterEncoded != null) {
                Native.sourceSetFilter(s, filterEncoded);
            }
            if (defaultOutcomeEncoded != null) {
                Native.sourceSetDefaultOutcome(s, defaultOutcomeEncoded);
            }
            for (String outcome : outcomes) {
                Native.sourceAddOutcome(s, outcome);
            }
            return s;
        } catch (RuntimeException | Error e) {
            Native.release(Kind.SOURCE, s);
            throw e;
        }
    }

    /** The address, or {@code null} for none. */
    public String address() {
        return address;
    }

    /** The durability, {@code null} where a built source left it to the library. */
    public Durability durable() {
        return durable;
    }

    /** The expiry policy, {@code null} where a built source left it to the library. */
    public ExpiryPolicy expiryPolicy() {
        return expiryPolicy;
    }

    /** The timeout in whole seconds, empty where a built source left it to the library. */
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

    /** The distribution mode, or {@code null} for none. */
    public DistributionMode distributionMode() {
        return distributionMode;
    }

    /** The filter set, or {@code null} for none: the map given, or the one decoded. */
    public Map<?, ?> filter() {
        return filter;
    }

    /** The default outcome, or {@code null} for none. */
    public Object defaultOutcome() {
        return defaultOutcome;
    }

    public List<String> outcomes() {
        return outcomes;
    }

    @Override
    public boolean equals(Object other) {
        if (!(other instanceof Source)) {
            return false;
        }
        Source that = (Source) other;
        return Objects.equals(address, that.address) && durable == that.durable
                && expiryPolicy == that.expiryPolicy && timeoutSeconds == that.timeoutSeconds
                && dynamic == that.dynamic && AmqpValue.same(dynamicNodeProperties, that.dynamicNodeProperties)
                && capabilities.equals(that.capabilities) && distributionMode == that.distributionMode
                && AmqpValue.same(filter, that.filter) && AmqpValue.same(defaultOutcome, that.defaultOutcome)
                && outcomes.equals(that.outcomes);
    }

    @Override
    public int hashCode() {
        return Objects.hash(address, dynamic);
    }

    @Override
    public String toString() {
        return "Source(address=" + address + ", dynamic=" + dynamic + ")";
    }

    /** The fields of a {@link Source}, each checked where it is set. */
    public static final class Builder {
        private final String address;
        private Durability durable;
        private ExpiryPolicy expiryPolicy;
        private long timeoutSeconds = -1;
        private boolean dynamic;
        private Map<?, ?> dynamicNodeProperties;
        private byte[] dynamicNodePropertiesEncoded;
        private List<String> capabilities = Collections.emptyList();
        private DistributionMode distributionMode;
        private Map<?, ?> filter;
        private byte[] filterEncoded;
        private Object defaultOutcome;
        private byte[] defaultOutcomeEncoded;
        private List<String> outcomes = Collections.emptyList();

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

        public Builder distributionMode(DistributionMode mode) {
            this.distributionMode = Objects.requireNonNull(mode, "mode");
            return this;
        }

        /** The filter set: a map, string keys as symbols, encoded here (the map is kept). */
        public Builder filter(Map<?, ?> filter) {
            this.filterEncoded = AmqpValue.encodeMap("filter", filter);
            this.filter = filter;
            return this;
        }

        /** The outcome of a delivery the link's peer leaves unsettled: one value, a described outcome. */
        public Builder defaultOutcome(Object outcome) {
            this.defaultOutcomeEncoded = AmqpValue.encode(Objects.requireNonNull(outcome, "outcome"));
            this.defaultOutcome = outcome;
            return this;
        }

        /** The outcome symbols the source supports, e.g. {@code "amqp:accepted:list"}. */
        public Builder outcomes(String... outcomes) {
            this.outcomes = Values.strings("outcomes", outcomes);
            return this;
        }

        public Source build() {
            return new Source(this);
        }
    }
}
