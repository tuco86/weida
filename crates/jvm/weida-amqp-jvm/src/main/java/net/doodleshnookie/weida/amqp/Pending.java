package net.doodleshnookie.weida.amqp;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * One delivery a link's end still holds state for, immutable
 * ({@link Link#unsettled()}): its id and tag, the outcome this end gave it
 * and the one the peer gave it ({@code null} where none yet), and whether
 * each end has settled it.
 */
public final class Pending {
    private final long deliveryId;
    private final byte[] deliveryTag;
    private final Outcome ours;
    private final Outcome theirs;
    private final boolean settledHere;
    private final boolean settledThere;

    private Pending(long p) {
        this.deliveryId = Native.pendingDeliveryId(p);
        this.deliveryTag = Native.pendingDeliveryTag(p);
        this.ours = Outcome.takeOptional(Native.pendingOurs(p));
        this.theirs = Outcome.takeOptional(Native.pendingTheirs(p));
        this.settledHere = Native.pendingSettledHere(p);
        this.settledThere = Native.pendingSettledThere(p);
    }

    /** Copies an unsettled list handle out, every entry, and drops it. */
    static List<Pending> takeAll(long u) {
        try {
            int n = Native.unsettledLen(u);
            List<Pending> out = new ArrayList<Pending>(n);
            for (int i = 0; i < n; i++) {
                long p = Native.unsettledAt(u, i);
                try {
                    out.add(new Pending(p));
                } finally {
                    Native.release(Kind.PENDING, p);
                }
            }
            return Collections.unmodifiableList(out);
        } finally {
            Native.release(Kind.UNSETTLED, u);
        }
    }

    public long deliveryId() {
        return deliveryId;
    }

    /** The tag; the object's own array. */
    public byte[] deliveryTag() {
        return deliveryTag;
    }

    /** The outcome this end gave it, or {@code null}. */
    public Outcome ours() {
        return ours;
    }

    /** The outcome the peer gave it, or {@code null}. */
    public Outcome theirs() {
        return theirs;
    }

    public boolean settledHere() {
        return settledHere;
    }

    public boolean settledThere() {
        return settledThere;
    }

    @Override
    public String toString() {
        return "Pending(deliveryId=" + deliveryId + ", ours=" + ours + ", theirs=" + theirs + ", settledHere="
                + settledHere + ", settledThere=" + settledThere + ")";
    }
}
