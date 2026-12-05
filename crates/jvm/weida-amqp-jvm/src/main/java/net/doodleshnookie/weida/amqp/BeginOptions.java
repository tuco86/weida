package net.doodleshnookie.weida.amqp;

import java.util.Collections;
import java.util.List;
import java.util.OptionalLong;

/**
 * What a {@code begin} declares, immutable ({@link Connection#beginAsync}):
 * the incoming and outgoing windows (transfer frames, unsigned 32-bit) and
 * the handle maximum, each the library's default where unset, and the
 * session's capabilities.
 */
public final class BeginOptions {
    private final long incomingWindow;
    private final long outgoingWindow;
    private final long handleMax;
    private final List<String> offeredCapabilities;
    private final List<String> desiredCapabilities;

    private BeginOptions(Builder b) {
        this.incomingWindow = b.incomingWindow;
        this.outgoingWindow = b.outgoingWindow;
        this.handleMax = b.handleMax;
        this.offeredCapabilities = b.offeredCapabilities;
        this.desiredCapabilities = b.desiredCapabilities;
    }

    public static Builder builder() {
        return new Builder();
    }

    /** Empty where the library's default applies. */
    public OptionalLong incomingWindow() {
        return Values.optional(incomingWindow);
    }

    /** Empty where the library's default applies. */
    public OptionalLong outgoingWindow() {
        return Values.optional(outgoingWindow);
    }

    /** Empty where the library's default applies. */
    public OptionalLong handleMax() {
        return Values.optional(handleMax);
    }

    public List<String> offeredCapabilities() {
        return offeredCapabilities;
    }

    public List<String> desiredCapabilities() {
        return desiredCapabilities;
    }

    /** The C session options, for one begin, or 0 where everything is the library's default; the caller drops them. */
    long build() {
        if (incomingWindow < 0 && outgoingWindow < 0 && handleMax < 0 && offeredCapabilities.isEmpty()
                && desiredCapabilities.isEmpty()) {
            return 0;
        }
        long o = Native.sessionOptionsNew();
        try {
            if (incomingWindow >= 0) {
                Native.sessionOptionsSetIncomingWindow(o, incomingWindow);
            }
            if (outgoingWindow >= 0) {
                Native.sessionOptionsSetOutgoingWindow(o, outgoingWindow);
            }
            if (handleMax >= 0) {
                Native.sessionOptionsSetHandleMax(o, handleMax);
            }
            for (String capability : offeredCapabilities) {
                Native.sessionOptionsAddOfferedCapability(o, capability);
            }
            for (String capability : desiredCapabilities) {
                Native.sessionOptionsAddDesiredCapability(o, capability);
            }
            return o;
        } catch (RuntimeException | Error e) {
            Native.release(Kind.SESSION_OPTIONS, o);
            throw e;
        }
    }

    @Override
    public String toString() {
        return "BeginOptions(incomingWindow=" + incomingWindow + ", outgoingWindow=" + outgoingWindow
                + ", handleMax=" + handleMax + ")";
    }

    /** The fields of {@link BeginOptions}, each checked where it is set. */
    public static final class Builder {
        private long incomingWindow = -1;
        private long outgoingWindow = -1;
        private long handleMax = -1;
        private List<String> offeredCapabilities = Collections.emptyList();
        private List<String> desiredCapabilities = Collections.emptyList();

        Builder() {}

        /** The transfer frames this end accepts before it replenishes, an unsigned 32-bit value. */
        public Builder incomingWindow(long window) {
            this.incomingWindow = Values.u32("incomingWindow", window);
            return this;
        }

        /** The transfer frames this end may send before the peer replenishes, an unsigned 32-bit value. */
        public Builder outgoingWindow(long window) {
            this.outgoingWindow = Values.u32("outgoingWindow", window);
            return this;
        }

        /** The highest link handle this end uses, an unsigned 32-bit value. */
        public Builder handleMax(long handleMax) {
            this.handleMax = Values.u32("handleMax", handleMax);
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

        public BeginOptions build() {
            return new BeginOptions(this);
        }
    }
}
