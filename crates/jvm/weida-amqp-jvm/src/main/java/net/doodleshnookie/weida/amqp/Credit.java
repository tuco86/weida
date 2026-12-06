package net.doodleshnookie.weida.amqp;

/**
 * One link's credit, counted in messages, immutable (Part 2 section 2.6.7):
 * {@link #deliveryCount()} is where the sequence has reached (an RFC 1982
 * serial number, not a count), {@link #linkCredit()} how many more messages
 * may be sent (zero is a stall, not an error), {@link #available()} the
 * sender's backlog and {@link #drain()} whether the receiver asked the
 * sender to drain; beside the four, {@link #role()}, {@link #deliveryLimit()}
 * (the absolute limit both ends agree on) and {@link #maySend()} (one more
 * message may be sent as far as credit goes). Every count is an unsigned
 * 32-bit value.
 */
public final class Credit {
    private final Role role;
    private final long deliveryCount;
    private final long linkCredit;
    private final long available;
    private final boolean drain;
    private final long deliveryLimit;
    private final boolean maySend;

    private Credit(long c) {
        this.role = Role.of(Native.creditRole(c));
        this.deliveryCount = Native.creditDeliveryCount(c);
        this.linkCredit = Native.creditLinkCredit(c);
        this.available = Native.creditAvailable(c);
        this.drain = Native.creditDrain(c);
        this.deliveryLimit = Native.creditDeliveryLimit(c);
        this.maySend = Native.creditMaySend(c);
    }

    /** Copies a credit handle out and drops it. */
    static Credit take(long c) {
        try {
            return new Credit(c);
        } finally {
            Native.release(Kind.CREDIT, c);
        }
    }

    public Role role() {
        return role;
    }

    public long deliveryCount() {
        return deliveryCount;
    }

    public long linkCredit() {
        return linkCredit;
    }

    public long available() {
        return available;
    }

    public boolean drain() {
        return drain;
    }

    public long deliveryLimit() {
        return deliveryLimit;
    }

    public boolean maySend() {
        return maySend;
    }

    @Override
    public String toString() {
        return "Credit(deliveryCount=" + deliveryCount + ", linkCredit=" + linkCredit + ", available=" + available
                + ", drain=" + drain + ")";
    }
}
