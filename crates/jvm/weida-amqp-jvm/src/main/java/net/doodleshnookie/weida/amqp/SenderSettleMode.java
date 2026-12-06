package net.doodleshnookie.weida.amqp;

/**
 * A link's snd-settle-mode (Part 2 section 2.7.3): whether the sender sends
 * its deliveries unsettled, settled, or either.
 */
public enum SenderSettleMode implements Named {
    /** Every delivery is sent unsettled: an outcome comes back for each. */
    UNSETTLED(0, "unsettled"),
    /** Every delivery is settled as it is sent: no outcome comes back. */
    SETTLED(1, "settled"),
    /** The sender decides per delivery. */
    MIXED(2, "mixed");

    private final int value;
    private final String specName;

    SenderSettleMode(int value, String specName) {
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
    public static SenderSettleMode named(String name) {
        return Values.named(values(), name,
                "is not a snd-settle-mode; Part 2 section 2.7.3 names three: unsettled, settled, mixed");
    }

    static SenderSettleMode of(int value) {
        return Values.of(values(), value, "snd-settle-mode");
    }

    @Override
    public String toString() {
        return specName;
    }
}
