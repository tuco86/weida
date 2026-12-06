package net.doodleshnookie.weida.amqp;

/**
 * What a send reported once the message was on the wire, immutable: the
 * delivery-id its outcome is waited for with ({@link Link#settledAsync}), the
 * delivery tag, and the number of transfer frames it took.
 * {@link Link#sendNowaitAsync} completes with one.
 */
public final class Sent {
    private final long deliveryId;
    private final byte[] deliveryTag;
    private final long frames;
    private final boolean settled;

    private Sent(long s) {
        this.deliveryId = Native.sentDeliveryId(s);
        this.deliveryTag = Native.sentDeliveryTag(s);
        this.frames = Native.sentFrames(s);
        this.settled = Native.sentSettled(s);
    }

    /** Copies a sent handle out and drops it. */
    static Sent take(long s) {
        try {
            return new Sent(s);
        } finally {
            Native.release(Kind.SENT, s);
        }
    }

    public long deliveryId() {
        return deliveryId;
    }

    /** The tag; the object's own array. */
    public byte[] deliveryTag() {
        return deliveryTag;
    }

    public long frames() {
        return frames;
    }

    /** Whether this end settled it as it sent it, so that no outcome is coming. */
    boolean settled() {
        return settled;
    }

    @Override
    public String toString() {
        return "Sent(deliveryId=" + deliveryId + ", frames=" + frames + ")";
    }
}
