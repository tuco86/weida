package net.doodleshnookie.weida.amqp;

/**
 * One event of a link, immutable ({@link Link#nextEventAsync()}): a
 * {@link Type#DELIVERY delivery} the peer sent; an {@link Type#OUTCOME
 * outcome}, the peer's answer to a delivery this end sent
 * ({@link #settled()} false for a provisional one under rcv-settle-mode
 * {@code second}); a {@link Type#FLOW flow}, the peer's credit; or the link
 * having {@link Type#DETACHED detached}, with the error either end detached
 * with. The getters of another type's fields return {@code null} (and
 * {@code -1}, {@code false}).
 */
public final class LinkEvent {
    /** What happened. */
    public enum Type implements Named {
        DELIVERY(0, "delivery"),
        OUTCOME(1, "outcome"),
        FLOW(2, "flow"),
        DETACHED(3, "detached");

        private final int value;
        private final String specName;

        Type(int value, String specName) {
            this.value = value;
            this.specName = specName;
        }

        @Override
        public int value() {
            return value;
        }

        @Override
        public String specName() {
            return specName;
        }

        static Type of(int value) {
            return Values.of(values(), value, "link event");
        }

        @Override
        public String toString() {
            return specName;
        }
    }

    private final Type type;
    private final Delivery delivery;
    private final long deliveryId;
    private final Outcome outcome;
    private final boolean settled;
    private final Credit credit;
    private final ErrorCondition error;

    private LinkEvent(Type type, Delivery delivery, long deliveryId, Outcome outcome, boolean settled, Credit credit,
            ErrorCondition error) {
        this.type = type;
        this.delivery = delivery;
        this.deliveryId = deliveryId;
        this.outcome = outcome;
        this.settled = settled;
        this.credit = credit;
        this.error = error;
    }

    /** A delivery as the event a {@link Link#nextDeliveryAsync()} took it as. */
    static LinkEvent of(Delivery delivery) {
        return new LinkEvent(Type.DELIVERY, delivery, -1, null, false, null, null);
    }

    /** Copies an event handle out and drops it. */
    static LinkEvent take(long e) {
        try {
            Type type = Type.of(Native.linkEventKind(e));
            switch (type) {
                case DELIVERY:
                    return of(Delivery.take(Native.linkEventDelivery(e)));
                case OUTCOME: {
                    long[] out = new long[2];
                    Outcome outcome = Outcome.take(Native.linkEventOutcome(e, out));
                    return new LinkEvent(type, null, out[0], outcome, out[1] == 1, null, null);
                }
                case FLOW:
                    return new LinkEvent(type, null, -1, null, false, Credit.take(Native.linkEventCredit(e)), null);
                default:
                    return new LinkEvent(type, null, -1, null, false, null,
                            ErrorCondition.of(Native.linkEventCondition(e)));
            }
        } finally {
            Native.release(Kind.LINK_EVENT, e);
        }
    }

    public Type type() {
        return type;
    }

    /** The delivery of a {@link Type#DELIVERY} event. */
    public Delivery delivery() {
        return delivery;
    }

    /** The delivery-id an {@link Type#OUTCOME} event answers, -1 for another type. */
    public long deliveryId() {
        return deliveryId;
    }

    /** The outcome of an {@link Type#OUTCOME} event. */
    public Outcome outcome() {
        return outcome;
    }

    /** Whether the peer settled the delivery of an {@link Type#OUTCOME} event. */
    public boolean settled() {
        return settled;
    }

    /** The credit of a {@link Type#FLOW} event. */
    public Credit credit() {
        return credit;
    }

    /** The error a {@link Type#DETACHED} event carried, or {@code null}. */
    public ErrorCondition error() {
        return error;
    }

    @Override
    public String toString() {
        switch (type) {
            case DELIVERY:
                return "LinkEvent(delivery, " + delivery + ")";
            case OUTCOME:
                return "LinkEvent(outcome, deliveryId=" + deliveryId + ", " + outcome + ", settled=" + settled + ")";
            case FLOW:
                return "LinkEvent(flow, " + credit + ")";
            default:
                return "LinkEvent(detached, error=" + error + ")";
        }
    }
}
