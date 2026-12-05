package net.doodleshnookie.weida.mqtt;

/**
 * What a connect yields: the application's end of the connection and the
 * stream of what arrives on it, two objects because their lifetimes and
 * threads differ (one thread publishing, one consuming).
 * {@link #close()} closes both.
 */
public final class Connection implements AutoCloseable {
    private final Client client;
    private final Events events;

    Connection(Client client, Events events) {
        this.client = client;
        this.events = events;
    }

    public Client client() {
        return client;
    }

    public Events events() {
        return events;
    }

    /** Closes the client (with its authentication queue) and the events; say goodbye with {@link Client#disconnectAsync()} first. */
    @Override
    public void close() {
        client.close();
        events.close();
    }

    @Override
    public String toString() {
        return "Connection(" + client + ")";
    }
}
