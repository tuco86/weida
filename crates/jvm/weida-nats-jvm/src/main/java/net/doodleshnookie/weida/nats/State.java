package net.doodleshnookie.weida.nats;

/**
 * Where a connection is, a snapshot, immutable. Three states and no fourth:
 * NATS has no CLOSE verb, so ending a connection is ending the transport,
 * and a connection that failed keeps the reason it failed for.
 */
public final class State {
    /** The three states. */
    public enum Kind {
        /** The handshake finished and the connection is usable. */
        CONNECTED,
        /** The transport was closed on purpose. */
        CLOSED,
        /** The connection failed; {@link State#why()} says why. */
        FAILED
    }

    /**
     * The library's constants, in a holder of their own: the JNI glue
     * resolves this class's constructor while the library loads, which
     * initializes the class, and the constants need the loaded library.
     */
    private static final class Kinds {
        static final int CONNECTED = (int) Nats.constant("WEIDA_NATS_STATE_CONNECTED");
        static final int CLOSED = (int) Nats.constant("WEIDA_NATS_STATE_CLOSED");
    }

    private final Kind kind;
    private final String why;

    /** Called by the JNI glue; the signature is cached in its glue_init. */
    State(int kind, String why) {
        this.kind = kind == Kinds.CONNECTED ? Kind.CONNECTED : kind == Kinds.CLOSED ? Kind.CLOSED : Kind.FAILED;
        this.why = why;
    }

    public Kind kind() {
        return kind;
    }

    /** The reason of a {@link Kind#FAILED} state, else {@code null}. */
    public String why() {
        return why;
    }

    /** Whether anything further can be sent: {@link Kind#CONNECTED}. */
    public boolean isUsable() {
        return kind == Kind.CONNECTED;
    }

    @Override
    public String toString() {
        return kind == Kind.FAILED ? "State(failed: " + why + ")"
                : "State(" + kind.name().toLowerCase(java.util.Locale.ROOT) + ")";
    }
}
