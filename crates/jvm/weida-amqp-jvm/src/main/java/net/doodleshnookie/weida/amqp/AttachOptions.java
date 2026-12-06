package net.doodleshnookie.weida.amqp;

import java.util.Collections;
import java.util.List;
import java.util.OptionalLong;

/**
 * What an {@code attach} declares beyond its name, role and address,
 * immutable ({@link Session#attachAsync}): the settle modes this end asks
 * for (read what the peer granted from {@link Link#negotiated()}), the
 * largest message it accepts, {@code dynamic} (ask the peer to create the
 * node and report its address), whole termini in place of the address
 * ({@link Source}, {@link Target}: durability, filters, ...), the initial
 * delivery-count and the link's capabilities. Each is the library's default
 * where unset.
 */
public final class AttachOptions {
    private static final AttachOptions DEFAULTS = builder().build();

    private final SenderSettleMode sndSettleMode;
    private final ReceiverSettleMode rcvSettleMode;
    private final long maxMessageSize;
    private final boolean dynamic;
    private final Source source;
    private final Target target;
    private final long initialDeliveryCount;
    private final List<String> offeredCapabilities;
    private final List<String> desiredCapabilities;

    private AttachOptions(Builder b) {
        this.sndSettleMode = b.sndSettleMode;
        this.rcvSettleMode = b.rcvSettleMode;
        this.maxMessageSize = b.maxMessageSize;
        this.dynamic = b.dynamic;
        this.source = b.source;
        this.target = b.target;
        this.initialDeliveryCount = b.initialDeliveryCount;
        this.offeredCapabilities = b.offeredCapabilities;
        this.desiredCapabilities = b.desiredCapabilities;
    }

    public static Builder builder() {
        return new Builder();
    }

    /** The options of an attach that sets nothing. */
    public static AttachOptions defaults() {
        return DEFAULTS;
    }

    /** {@code null} where the library's default applies. */
    public SenderSettleMode sndSettleMode() {
        return sndSettleMode;
    }

    /** {@code null} where the library's default applies. */
    public ReceiverSettleMode rcvSettleMode() {
        return rcvSettleMode;
    }

    /** Empty where the library's default applies. */
    public OptionalLong maxMessageSize() {
        return Values.optional(maxMessageSize);
    }

    public boolean dynamic() {
        return dynamic;
    }

    /** The source given, or {@code null}. */
    public Source source() {
        return source;
    }

    /** The target given, or {@code null}. */
    public Target target() {
        return target;
    }

    /** Empty where the library's default applies. */
    public OptionalLong initialDeliveryCount() {
        return Values.optional(initialDeliveryCount);
    }

    public List<String> offeredCapabilities() {
        return offeredCapabilities;
    }

    public List<String> desiredCapabilities() {
        return desiredCapabilities;
    }

    /**
     * Refuses {@code address} or {@code dynamic} next to a terminus of this
     * end: both would name the same terminus. {@code role} decides which
     * terminus that is, and that is not a convenience: "the link is always
     * considered to be between the source as described by the sender and
     * the target as described by the receiver", so a sender names a target
     * and a receiver names a source.
     */
    void check(Role role, String address) {
        Object own = role == Role.SENDER ? target : source;
        if (own != null && (address != null || dynamic)) {
            throw new IllegalArgumentException(
                    "address and dynamic name the terminus of this end, which was given as a terminus too");
        }
    }

    /** The C link options of an attach, validated by the library; the caller drops them. */
    long build(String name, Role role, String address) {
        boolean sending = role == Role.SENDER;
        long node;
        if (sending) {
            // A dynamic terminus asks the peer to create a node and report
            // its address, so the address a caller gave is not the one used.
            Target own = target != null ? target
                    : dynamic ? Target.builder().dynamic(true).build()
                    : address != null ? new Target(address) : Target.builder().build();
            node = own.build();
        } else {
            Source own = source != null ? source
                    : dynamic ? Source.builder().dynamic(true).build()
                    : address != null ? new Source(address) : Source.builder().build();
            node = own.build();
        }
        long o;
        try {
            o = sending ? Native.linkOptionsSender(name, node) : Native.linkOptionsReceiver(name, node);
        } finally {
            Native.release(sending ? Kind.TARGET : Kind.SOURCE, node);
        }
        try {
            if (sending && source != null) {
                long s = source.build();
                try {
                    Native.linkOptionsSetSource(o, s);
                } finally {
                    Native.release(Kind.SOURCE, s);
                }
            }
            if (!sending && target != null) {
                long t = target.build();
                try {
                    Native.linkOptionsSetTarget(o, t);
                } finally {
                    Native.release(Kind.TARGET, t);
                }
            }
            if (sndSettleMode != null) {
                Native.linkOptionsSetSndSettleMode(o, sndSettleMode.value());
            }
            if (rcvSettleMode != null) {
                Native.linkOptionsSetRcvSettleMode(o, rcvSettleMode.value());
            }
            if (maxMessageSize >= 0) {
                Native.linkOptionsSetMaxMessageSize(o, maxMessageSize);
            }
            if (initialDeliveryCount >= 0) {
                Native.linkOptionsSetInitialDeliveryCount(o, initialDeliveryCount);
            }
            for (String capability : offeredCapabilities) {
                Native.linkOptionsAddOfferedCapability(o, capability);
            }
            for (String capability : desiredCapabilities) {
                Native.linkOptionsAddDesiredCapability(o, capability);
            }
            Native.linkOptionsValidate(o);
            return o;
        } catch (RuntimeException | Error e) {
            Native.release(Kind.LINK_OPTIONS, o);
            throw e;
        }
    }

    @Override
    public String toString() {
        return "AttachOptions(snd=" + sndSettleMode + ", rcv=" + rcvSettleMode + ", dynamic=" + dynamic + ")";
    }

    /** The fields of {@link AttachOptions}, each checked where it is set. */
    public static final class Builder {
        private SenderSettleMode sndSettleMode;
        private ReceiverSettleMode rcvSettleMode;
        private long maxMessageSize = -1;
        private boolean dynamic;
        private Source source;
        private Target target;
        private long initialDeliveryCount = -1;
        private List<String> offeredCapabilities = Collections.emptyList();
        private List<String> desiredCapabilities = Collections.emptyList();

        Builder() {}

        /** {@code null} for the library's default. */
        public Builder sndSettleMode(SenderSettleMode mode) {
            this.sndSettleMode = mode;
            return this;
        }

        /** {@code null} for the library's default. */
        public Builder rcvSettleMode(ReceiverSettleMode mode) {
            this.rcvSettleMode = mode;
            return this;
        }

        /** The largest message this end accepts, 0 or more. */
        public Builder maxMessageSize(long size) {
            if (size < 0) {
                throw new IllegalArgumentException("maxMessageSize is 0 or more, not " + size);
            }
            this.maxMessageSize = size;
            return this;
        }

        /** Asks the peer to create the node of this end's terminus and report its address. */
        public Builder dynamic(boolean dynamic) {
            this.dynamic = dynamic;
            return this;
        }

        /** The source in place of the default: a receiver's own terminus, a sender's peer's. */
        public Builder source(Source source) {
            this.source = source;
            return this;
        }

        /** The target in place of the default: a sender's own terminus, a receiver's peer's. */
        public Builder target(Target target) {
            this.target = target;
            return this;
        }

        /** The delivery-count a sender starts at, an unsigned 32-bit value. */
        public Builder initialDeliveryCount(long count) {
            this.initialDeliveryCount = Values.u32("initialDeliveryCount", count);
            return this;
        }

        public Builder offeredCapabilities(String... capabilities) {
            this.offeredCapabilities = Values.strings("offeredCapabilities", capabilities);
            return this;
        }

        public Builder desiredCapabilities(String... capabilities) {
            this.desiredCapabilities = Values.strings("desiredCapabilities", capabilities);
            return this;
        }

        public AttachOptions build() {
            return new AttachOptions(this);
        }
    }
}
