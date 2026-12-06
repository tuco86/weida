package net.doodleshnookie.weida.amqp;

/** Where a session is: {@link Session#state()}. */
public enum SessionState implements Named {
    BEGINNING(0, "beginning"),
    BEGUN(1, "begun"),
    ENDING(2, "ending"),
    DISCARDING(3, "discarding"),
    ENDED(4, "ended");

    private final int value;
    private final String specName;

    SessionState(int value, String specName) {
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

    static SessionState of(int value) {
        return Values.of(values(), value, "session state");
    }

    @Override
    public String toString() {
        return specName;
    }
}
