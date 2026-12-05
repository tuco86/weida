package net.doodleshnookie.weida.nng;

/**
 * A PUB socket: one copy to every subscriber, best effort, filtered at the
 * subscriber. A send never waits and says what became of the copies.
 */
public final class PubSocket extends NngSocket {
    /** A PUB socket on {@code context} with the default options. */
    public PubSocket(Context context) {
        this(context, null);
    }

    /** A PUB socket on {@code context} with {@code options} ({@code null} for the defaults). */
    public PubSocket(Context context, SocketOptions options) {
        super(context, options, SocketType.PUB, 0);
    }

    /** Sends one copy to every connected subscriber and reports how many were queued and dropped. Never waits. */
    public Broadcast send(byte[] body) {
        return broadcasting(body);
    }

    /** {@link #send}, the Python package's name for the same call. */
    public Broadcast sendNowait(byte[] body) {
        return broadcasting(body);
    }
}
