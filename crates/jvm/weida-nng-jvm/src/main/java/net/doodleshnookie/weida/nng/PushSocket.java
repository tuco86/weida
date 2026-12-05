package net.doodleshnookie.weida.nng;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import net.doodleshnookie.weida.core.Wait;

/**
 * A PUSH socket: round-robin over the peers that can take a message. A PUSH
 * never discards: with no eligible peer a send waits, bounded by
 * {@code sendTimeout}, and then says so.
 */
public final class PushSocket extends NngSocket {
    /** A PUSH socket on {@code context} with the default options. */
    public PushSocket(Context context) {
        this(context, null);
    }

    /** A PUSH socket on {@code context} with {@code options} ({@code null} for the defaults). */
    public PushSocket(Context context, SocketOptions options) {
        super(context, options, SocketType.PUSH, 0);
    }

    /** Sends one message, completing once a peer's queue took it; kind {@code "ETIMEDOUT"} past {@code sendTimeout}. */
    public CompletableFuture<Void> sendAsync(byte[] body) {
        return sending(body);
    }

    /** {@link #sendAsync}, waiting up to {@code timeout}; a timeout withdraws the send as a cancel does. */
    public void send(byte[] body, long timeout, TimeUnit unit) throws InterruptedException {
        Wait.get(Native.LIBRARY, sendAsync(body), timeout, unit);
    }

    /** Queues the message if a peer can take it now, kind {@code "ETIMEDOUT"} if none can (NNG's own answer). */
    public void sendNowait(byte[] body) {
        trySending(body);
    }
}
