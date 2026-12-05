package net.doodleshnookie.weida.mqtt;

import java.util.OptionalInt;

/**
 * One filter a session believes it is subscribed to, as the client's mirror
 * of the server's state holds it ({@link Session#subscriptions()},
 * {@link Client#subscriptions()}), immutable: a mirror and not an authority,
 * because 4.1 lists subscriptions under the server's half of the session.
 */
public final class SubscriptionRecord {
    private final String filter;
    private final int maximumQos;
    private final boolean noLocal;
    private final boolean retainAsPublished;
    private final int retainHandling;
    private final long subscriptionId;
    private final int granted;

    /** Called by the JNI glue; the signature is cached in its glue_init. */
    SubscriptionRecord(String filter, int maximumQos, boolean noLocal, boolean retainAsPublished, int retainHandling,
            long subscriptionId, int granted) {
        this.filter = filter;
        this.maximumQos = maximumQos;
        this.noLocal = noLocal;
        this.retainAsPublished = retainAsPublished;
        this.retainHandling = retainHandling;
        this.subscriptionId = subscriptionId;
        this.granted = granted;
    }

    public String filter() {
        return filter;
    }

    /** The maximum QoS the SUBSCRIBE asked for. */
    public int maximumQos() {
        return maximumQos;
    }

    public boolean noLocal() {
        return noLocal;
    }

    public boolean retainAsPublished() {
        return retainAsPublished;
    }

    public int retainHandling() {
        return retainHandling;
    }

    /** The Subscription Identifier it was sent with, empty for none. */
    public OptionalInt subscriptionId() {
        return subscriptionId < 0 ? OptionalInt.empty() : OptionalInt.of((int) subscriptionId);
    }

    /** What the SUBACK granted: the QoS (which may be lower than asked for) or a refusal code of 0x80 and up. */
    public int granted() {
        return granted;
    }

    @Override
    public String toString() {
        return "SubscriptionRecord(filter=" + filter + ", granted=" + granted + ", subscriptionId="
                + (subscriptionId < 0 ? "none" : String.valueOf(subscriptionId)) + ")";
    }
}
