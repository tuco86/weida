package net.doodleshnookie.weida.mqtt;

/**
 * One Topic Filter and its four options of 3.8.3.1, immutable. The retain
 * handling is 0 (send retained messages at subscribe), 1 (only if the
 * subscription did not already exist) or 2 (never); 3 is a Protocol Error to
 * send and refused here rather than on the wire.
 */
public final class Subscription {
    private final String filter;
    private final int qos;
    private final boolean noLocal;
    private final boolean retainAsPublished;
    private final int retainHandling;

    /** A subscription to {@code filter} at most at {@code qos}, the other options their defaults. */
    public Subscription(String filter, int qos) {
        this(builder(filter).qos(qos));
    }

    private Subscription(Builder b) {
        this.filter = b.filter;
        this.qos = b.qos;
        this.noLocal = b.noLocal;
        this.retainAsPublished = b.retainAsPublished;
        this.retainHandling = b.retainHandling;
    }

    /** A builder of a subscription to {@code filter} at QoS 0. */
    public static Builder builder(String filter) {
        return new Builder(filter);
    }

    public String filter() {
        return filter;
    }

    /** The maximum QoS asked for. */
    public int qos() {
        return qos;
    }

    /** Whether the server leaves out this client's own publishes. */
    public boolean noLocal() {
        return noLocal;
    }

    /** Whether the server keeps the publisher's RETAIN flag on forwarded messages. */
    public boolean retainAsPublished() {
        return retainAsPublished;
    }

    /** 0, 1 or 2 (3.8.3.1). */
    public int retainHandling() {
        return retainHandling;
    }

    /** Whether this is a Shared Subscription ({@code $share/{ShareName}/{filter}}), as the library reads the filter. */
    public boolean shared() {
        long s = build();
        try {
            return Native.subscriptionIsShared(s);
        } finally {
            Native.release(Kind.SUBSCRIPTION, s);
        }
    }

    /** The C subscription, for one call; the caller drops it. */
    long build() {
        return Native.subscriptionNew(filter, qos, noLocal, retainAsPublished, retainHandling);
    }

    @Override
    public String toString() {
        return "Subscription(filter=" + filter + ", qos=" + qos + ", noLocal=" + noLocal + ", retainAsPublished="
                + retainAsPublished + ", retainHandling=" + retainHandling + ")";
    }

    /** The options of a {@link Subscription}, each checked where it is set. */
    public static final class Builder {
        private final String filter;
        private int qos;
        private boolean noLocal;
        private boolean retainAsPublished;
        private int retainHandling;

        Builder(String filter) {
            this.filter = Values.text("filter", filter);
        }

        /** The maximum QoS: 0, 1 or 2. */
        public Builder qos(int qos) {
            this.qos = Values.qos(qos);
            return this;
        }

        public Builder noLocal(boolean noLocal) {
            this.noLocal = noLocal;
            return this;
        }

        public Builder retainAsPublished(boolean retainAsPublished) {
            this.retainAsPublished = retainAsPublished;
            return this;
        }

        /** 0, 1 or 2; 3 is a Protocol Error to send (3.8.3.1) and refused. */
        public Builder retainHandling(int retainHandling) {
            if (retainHandling == 3) {
                throw new IllegalArgumentException(
                        "Retain Handling 3 is a Protocol Error to send (3.8.3.1); the values are 0, 1 and 2");
            }
            if (retainHandling < 0 || retainHandling > 2) {
                throw new IllegalArgumentException(
                        "Retain Handling is 0, 1 or 2; " + retainHandling + " is not one (3.8.3.1)");
            }
            this.retainHandling = retainHandling;
            return this;
        }

        public Subscription build() {
            return new Subscription(this);
        }
    }
}
