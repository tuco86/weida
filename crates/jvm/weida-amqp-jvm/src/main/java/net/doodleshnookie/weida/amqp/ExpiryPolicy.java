package net.doodleshnookie.weida.amqp;

/** A terminus's expiry policy (Part 3 section 3.5.6): when its timeout starts. */
public enum ExpiryPolicy implements Named {
    LINK_DETACH(0, "link-detach"),
    SESSION_END(1, "session-end"),
    CONNECTION_CLOSE(2, "connection-close"),
    NEVER(3, "never");

    private final int value;
    private final String specName;

    ExpiryPolicy(int value, String specName) {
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

    /** The policy {@code name} names; another name is refused with kind {@code "Configuration"}. */
    public static ExpiryPolicy named(String name) {
        return Values.named(values(), name, "is not an expiry policy; " + Values.names(values()));
    }

    static ExpiryPolicy of(int value) {
        return Values.of(values(), value, "expiry policy");
    }

    @Override
    public String toString() {
        return specName;
    }
}
