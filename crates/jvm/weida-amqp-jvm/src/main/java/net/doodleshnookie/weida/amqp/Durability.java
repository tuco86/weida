package net.doodleshnookie.weida.amqp;

/** A terminus's durability (Part 3 section 3.5.5): what of it survives. */
public enum Durability implements Named {
    /** Nothing. */
    NONE(0, "none"),
    /** The configuration, not the unsettled state. */
    CONFIGURATION(1, "configuration"),
    /** The configuration and the unsettled state. */
    UNSETTLED_STATE(2, "unsettled-state");

    private final int value;
    private final String specName;

    Durability(int value, String specName) {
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

    /** The durability {@code name} names; another name is refused with kind {@code "Configuration"}. */
    public static Durability named(String name) {
        return Values.named(values(), name, "is not a terminus durability; " + Values.names(values()));
    }

    static Durability of(int value) {
        return Values.of(values(), value, "terminus durability");
    }

    @Override
    public String toString() {
        return specName;
    }
}
