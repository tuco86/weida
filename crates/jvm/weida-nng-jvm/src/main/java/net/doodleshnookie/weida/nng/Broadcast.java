package net.doodleshnookie.weida.nng;

/**
 * What a broadcast became: how many peers took a copy and how many could
 * not. PUB, BUS and a raw socket's send to all are best effort (delivery may
 * reach some, all or none) and NNG's own send reports success either way;
 * this is the only place the second number exists. Immutable; equal to
 * another with the same counts.
 */
public final class Broadcast {
    private final long queued;
    private final long dropped;

    /** {@code queued} copies taken and {@code dropped} lost. */
    public Broadcast(long queued, long dropped) {
        this.queued = Values.count("queued", queued);
        this.dropped = Values.count("dropped", dropped);
    }

    /** How many peers took a copy. */
    public long queued() {
        return queued;
    }

    /** How many copies were lost to a full queue. */
    public long dropped() {
        return dropped;
    }

    @Override
    public boolean equals(Object other) {
        return other instanceof Broadcast && ((Broadcast) other).queued == queued
                && ((Broadcast) other).dropped == dropped;
    }

    @Override
    public int hashCode() {
        return (int) (queued * 31 + dropped);
    }

    @Override
    public String toString() {
        return "Broadcast(queued=" + queued + ", dropped=" + dropped + ")";
    }
}
