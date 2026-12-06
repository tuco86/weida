package net.doodleshnookie.weida.amqp;

import java.util.Map;

/**
 * One message the peer sent, however many frames it took; copied out when
 * it arrived. {@link #deliveryId()} is the session-scoped id a
 * {@code disposition} names, and the number every settle call takes;
 * {@link #deliveryTag()} is the sender's tag; {@link #settled()} says whether
 * the <em>sender</em> settled as it sent (no disposition is expected:
 * settling this delivery writes nothing); {@link #handle()} is this end's
 * handle of the link it arrived on; {@link #payload()} is the message's
 * octets, every section, exactly as they arrived.
 *
 * <p>The sections are read through methods and decoded once, on the first
 * one ({@link #sections()}): {@link #body()} is a {@code byte[]} for one or
 * more {@code data} sections, the value for an {@code amqp-value}, a list of
 * lists for {@code amqp-sequence} sections and {@code null} for a message
 * with no body section at all, which Part 3 does not permit and a peer may
 * still send. A payload that does not decode is not cached: the failure
 * (kind {@code "Decode"}) is thrown again on the next access. No public
 * constructor: a link hands deliveries out.
 */
public final class Delivery {
    private final long deliveryId;
    private final byte[] deliveryTag;
    private final long messageFormat;
    private final boolean settled;
    private final long handle;
    private final byte[] payload;
    private volatile Sections sections;

    private Delivery(long d) {
        this.deliveryId = Native.deliveryId(d);
        this.deliveryTag = Native.deliveryTag(d);
        this.messageFormat = Native.deliveryMessageFormat(d);
        this.settled = Native.deliverySettled(d);
        this.handle = Native.deliveryHandle(d);
        this.payload = Native.deliveryPayload(d);
    }

    /** Copies a delivery handle out and drops it. */
    static Delivery take(long d) {
        try {
            return new Delivery(d);
        } finally {
            Native.release(Kind.DELIVERY, d);
        }
    }

    public long deliveryId() {
        return deliveryId;
    }

    /** The tag; the object's own array. */
    public byte[] deliveryTag() {
        return deliveryTag;
    }

    public long messageFormat() {
        return messageFormat;
    }

    /** Whether the sender settled it as it sent it. */
    public boolean settled() {
        return settled;
    }

    /** This end's handle of the link it arrived on. */
    public long handle() {
        return handle;
    }

    /** Every section as it arrived; the object's own array. */
    public byte[] payload() {
        return payload;
    }

    /**
     * The sections, decoded on the first call and kept.
     *
     * @throws AmqpException of kind {@code "Decode"} where the payload is not a message
     */
    public Sections sections() {
        Sections decoded = sections;
        if (decoded == null) {
            decoded = Sections.decode(payload);
            sections = decoded;
        }
        return decoded;
    }

    /** {@link Sections#body()}. */
    public Object body() {
        return sections().body();
    }

    /** {@link Sections#header()}. */
    public Sections.Header header() {
        return sections().header();
    }

    /** {@link Sections#properties()}. */
    public Sections.Properties properties() {
        return sections().properties();
    }

    /** {@link Sections#applicationProperties()}. */
    public Map<String, Object> applicationProperties() {
        return sections().applicationProperties();
    }

    /** {@link Sections#messageAnnotations()}. */
    public Map<Object, Object> messageAnnotations() {
        return sections().messageAnnotations();
    }

    /** {@link Sections#deliveryAnnotations()}. */
    public Map<Object, Object> deliveryAnnotations() {
        return sections().deliveryAnnotations();
    }

    /** {@link Sections#footer()}. */
    public Map<Object, Object> footer() {
        return sections().footer();
    }

    /** {@link Sections#bareMessage()}. */
    public byte[] bareMessage() {
        return sections().bareMessage();
    }

    @Override
    public String toString() {
        return "Delivery(id=" + deliveryId + ", settled=" + settled + ", " + payload.length + " octets)";
    }
}
