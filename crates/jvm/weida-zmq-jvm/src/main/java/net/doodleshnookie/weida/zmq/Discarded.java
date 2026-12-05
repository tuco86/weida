package net.doodleshnookie.weida.zmq;

/** What a {@code disconnect} threw away, in messages, in both directions. Immutable. */
public final class Discarded {
    private final long outgoing;
    private final long incoming;

    public Discarded(long outgoing, long incoming) {
        this.outgoing = outgoing;
        this.incoming = incoming;
    }

    /** Messages queued for the peer and never sent. */
    public long outgoing() {
        return outgoing;
    }

    /** Messages received from the peer and never read. */
    public long incoming() {
        return incoming;
    }

    @Override
    public boolean equals(Object other) {
        return other instanceof Discarded && ((Discarded) other).outgoing == outgoing
                && ((Discarded) other).incoming == incoming;
    }

    @Override
    public int hashCode() {
        return (int) (outgoing * 31 + incoming);
    }

    @Override
    public String toString() {
        return "Discarded(outgoing=" + outgoing + ", incoming=" + incoming + ")";
    }
}
