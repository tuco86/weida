package net.doodleshnookie.weida.zmq;

/**
 * One of a socket's peers, as a snapshot: "application code cannot
 * manipulate individual underlying connections", but it can read what the
 * library knows about one. Immutable; made by a socket's
 * {@link Socket#peersAsync()}.
 */
public final class Peer {
    private final long id;
    private final boolean connected;
    private final boolean announced;
    private final long attempts;
    private final String endpoint;
    private final RoutingId routingId;
    private final ZapUserId userId;
    private final Credentials credentials;

    /**
     * Called by the JNI glue (the signature is cached in its glue_init):
     * {@code endpoint}, {@code identity} and {@code userId} {@code null} for
     * none, {@code uid} negative for no credentials.
     */
    Peer(long id, boolean connected, boolean announced, long attempts, String endpoint, byte[] identity,
            String userId, long uid, long gid, long pid) {
        this.id = id;
        this.connected = connected;
        this.announced = announced;
        this.attempts = attempts;
        this.endpoint = endpoint;
        this.routingId = identity == null ? null : new RoutingId(identity, true);
        this.userId = userId == null ? null : new ZapUserId(userId);
        this.credentials = Credentials.of(uid, gid, pid);
    }

    /** The connection's number within its socket. */
    public long id() {
        return id;
    }

    /** Whether a connection is up right now. */
    public boolean connected() {
        return connected;
    }

    /** Whether the handshake finished, which is when the routing id means anything. */
    public boolean announced() {
        return announced;
    }

    /** Connect attempts made for this peer: a reconnect loop made visible without a monitor. */
    public long attempts() {
        return attempts;
    }

    /** The endpoint this socket dialled, {@code null} for a peer that arrived on a bound one. */
    public String endpoint() {
        return endpoint;
    }

    /** The routing id the peer announced, {@code null} for none. */
    public RoutingId routingId() {
        return routingId;
    }

    /** The user id a ZAP handler returned for this connection, {@code null} when none authorized it. */
    public ZapUserId userId() {
        return userId;
    }

    /** What the kernel says about a local {@code ipc://} peer, {@code null} elsewhere. */
    public Credentials credentials() {
        return credentials;
    }

    @Override
    public String toString() {
        return "Peer(" + id + " " + (connected ? "connected" : "disconnected")
                + (userId != null ? " user=" + userId.text() : "") + ")";
    }
}
