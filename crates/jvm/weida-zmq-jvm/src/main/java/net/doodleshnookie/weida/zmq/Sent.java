package net.doodleshnookie.weida.zmq;

/**
 * What a send did on a socket type that drops rather than blocks (REP,
 * ROUTER and ROUTER's sending half): queued, or dropped because the queue
 * was full, the peer gone or the routing id unknown, which libzmq reports as
 * success. Nothing retries a dropped message; that is what this socket
 * type's mute action means. Immutable.
 */
public final class Sent {
    private final boolean queued;

    public Sent(boolean queued) {
        this.queued = queued;
    }

    /** Whether the message was queued for its peer. */
    public boolean queued() {
        return queued;
    }

    /** Whether the message was thrown away. */
    public boolean dropped() {
        return !queued;
    }

    @Override
    public boolean equals(Object other) {
        return other instanceof Sent && ((Sent) other).queued == queued;
    }

    @Override
    public int hashCode() {
        return queued ? 1 : 0;
    }

    @Override
    public String toString() {
        return queued ? "Sent(queued)" : "Sent(dropped)";
    }
}
