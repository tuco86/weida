package net.doodleshnookie.weida.nng;

/**
 * What a {@link Nng#deviceAsync device} did before it ended: the messages it
 * forwarded and those it dropped (past the hop limit, or to a full queue).
 * Immutable.
 */
public final class Forwarding {
    private final long forwarded;
    private final long dropped;

    Forwarding(long forwarded, long dropped) {
        this.forwarded = forwarded;
        this.dropped = dropped;
    }

    /** Messages forwarded, both directions together. */
    public long forwarded() {
        return forwarded;
    }

    /** Messages dropped. */
    public long dropped() {
        return dropped;
    }

    @Override
    public String toString() {
        return "Forwarding(forwarded=" + forwarded + ", dropped=" + dropped + ")";
    }
}
