package net.doodleshnookie.weida.amqp;

/** Where a link is: {@link Link#state()}. */
public enum LinkState implements Named {
    ATTACHING(0, "attaching"),
    ATTACHED(1, "attached"),
    DETACHING(2, "detaching"),
    DETACHED(3, "detached");

    private final int value;
    private final String specName;

    LinkState(int value, String specName) {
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

    static LinkState of(int value) {
        return Values.of(values(), value, "link state");
    }

    @Override
    public String toString() {
        return specName;
    }
}
