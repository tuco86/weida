package net.doodleshnookie.weida.amqp;

/**
 * The role of a link's end (Part 2 section 2.7.3): a sender names a target
 * and a receiver names a source, because "the link is always considered to
 * be between the source as described by the sender and the target as
 * described by the receiver".
 */
public enum Role implements Named {
    SENDER(0, "sender"),
    RECEIVER(1, "receiver");

    private final int value;
    private final String specName;

    Role(int value, String specName) {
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

    /** The role {@code name} names; another name is refused with kind {@code "Configuration"}. */
    public static Role named(String name) {
        return Values.named(values(), name, "is not a role; Part 2 section 2.7.3 names two: sender, receiver");
    }

    static Role of(int value) {
        return Values.of(values(), value, "role");
    }

    @Override
    public String toString() {
        return specName;
    }
}
