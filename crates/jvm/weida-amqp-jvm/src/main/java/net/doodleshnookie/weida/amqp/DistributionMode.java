package net.doodleshnookie.weida.amqp;

/** A source's distribution mode (Part 3 section 3.5.7): whether a message is taken or copied. */
public enum DistributionMode implements Named {
    /** A message goes to one link and leaves the node. */
    MOVE(0, "move"),
    /** Each link gets a copy; the node keeps the message. */
    COPY(1, "copy");

    private final int value;
    private final String specName;

    DistributionMode(int value, String specName) {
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

    /** The mode {@code name} names; another name is refused with kind {@code "Configuration"}. */
    public static DistributionMode named(String name) {
        return Values.named(values(), name, "is not a distribution mode; " + Values.names(values()));
    }

    static DistributionMode of(int value) {
        return Values.of(values(), value, "distribution mode");
    }

    @Override
    public String toString() {
        return specName;
    }
}
