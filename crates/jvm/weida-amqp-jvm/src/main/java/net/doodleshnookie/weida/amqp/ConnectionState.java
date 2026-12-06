package net.doodleshnookie.weida.amqp;

/** Where a connection is: {@link Connection#state()}. */
public enum ConnectionState implements Named {
    OPEN(0, "open"),
    CLOSING(1, "closing"),
    CLOSED(2, "closed"),
    FAILED(3, "failed");

    private final int value;
    private final String specName;

    ConnectionState(int value, String specName) {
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

    static ConnectionState of(int value) {
        return Values.of(values(), value, "connection state");
    }

    @Override
    public String toString() {
        return specName;
    }
}
