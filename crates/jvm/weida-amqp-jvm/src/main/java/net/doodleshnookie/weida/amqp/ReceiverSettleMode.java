package net.doodleshnookie.weida.amqp;

/**
 * A link's rcv-settle-mode (Part 2 section 2.7.3): whether the receiver
 * settles at once or only once the sender settled.
 */
public enum ReceiverSettleMode implements Named {
    /** The receiver settles as it sends its disposition. */
    FIRST(0, "first"),
    /** The receiver settles only after the sender settled its disposition. */
    SECOND(1, "second");

    private final int value;
    private final String specName;

    ReceiverSettleMode(int value, String specName) {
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
    public static ReceiverSettleMode named(String name) {
        return Values.named(values(), name,
                "is not a rcv-settle-mode; Part 2 section 2.7.3 names two: first, second");
    }

    static ReceiverSettleMode of(int value) {
        return Values.of(values(), value, "rcv-settle-mode");
    }

    @Override
    public String toString() {
        return specName;
    }
}
