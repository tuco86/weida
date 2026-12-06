package net.doodleshnookie.weida.zmq;

/**
 * What a publish reached: a publisher never blocks, so this is the only
 * place the numbers exist. Immutable.
 */
public final class Published {
    private final long delivered;
    private final long dropped;
    private final long unmatched;

    /** {@link #Published(long, long, long)} with no unmatched peer. */
    public Published(long delivered, long dropped) {
        this(delivered, dropped, 0);
    }

    public Published(long delivered, long dropped, long unmatched) {
        this.delivered = delivered;
        this.dropped = dropped;
        this.unmatched = unmatched;
    }

    /** {delivered, dropped, unmatched}, as the native writes them. */
    static Published of(long[] counts) {
        return new Published(counts[0], counts[1], counts[2]);
    }

    /** Subscribers whose queue took a copy. */
    public long delivered() {
        return delivered;
    }

    /** Subscribers that matched but whose queue was full, so their copy was dropped. */
    public long dropped() {
        return dropped;
    }

    /** Peers whose subscriptions did not match. */
    public long unmatched() {
        return unmatched;
    }

    @Override
    public boolean equals(Object other) {
        if (!(other instanceof Published)) {
            return false;
        }
        Published that = (Published) other;
        return that.delivered == delivered && that.dropped == dropped && that.unmatched == unmatched;
    }

    @Override
    public int hashCode() {
        return (int) (delivered * 31 * 31 + dropped * 31 + unmatched);
    }

    @Override
    public String toString() {
        return "Published(delivered=" + delivered + ", dropped=" + dropped + ", unmatched=" + unmatched + ")";
    }
}
