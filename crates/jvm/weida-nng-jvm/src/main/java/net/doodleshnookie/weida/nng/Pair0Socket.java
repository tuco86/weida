package net.doodleshnookie.weida.nng;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import net.doodleshnookie.weida.core.Wait;

/** A PAIR v0 socket: one peer at a time, both ways, no protocol header. */
public final class Pair0Socket extends NngSocket {
    /** A PAIR v0 socket on {@code context} with the default options. */
    public Pair0Socket(Context context) {
        this(context, null);
    }

    /** A PAIR v0 socket on {@code context} with {@code options} ({@code null} for the defaults). */
    public Pair0Socket(Context context, SocketOptions options) {
        super(context, options, SocketType.PAIR0, 0);
    }

    /** Sends one message, completing once it is queued; bounded by {@code sendTimeout}. */
    public CompletableFuture<Void> sendAsync(byte[] body) {
        return sending(body);
    }

    /** {@link #sendAsync}, waiting up to {@code timeout}. */
    public void send(byte[] body, long timeout, TimeUnit unit) throws InterruptedException {
        Wait.get(Native.LIBRARY, sendAsync(body), timeout, unit);
    }

    /** Queues the message if the peer can take it now, kind {@code "ETIMEDOUT"} if not. */
    public void sendNowait(byte[] body) {
        trySending(body);
    }

    /** The next message; bounded by {@code recvTimeout}. */
    public CompletableFuture<byte[]> recvAsync() {
        return receiving();
    }

    /** {@link #recvAsync}, waiting up to {@code timeout}: where it passes, kind {@code "ETIMEDOUT"}, losing nothing. */
    public byte[] recv(long timeout, TimeUnit unit) throws InterruptedException {
        return Wait.get(Native.LIBRARY, recvAsync(), timeout, unit);
    }

    /** The message queued now; kind {@code "EAGAIN"} when none is. */
    public byte[] recvNowait() {
        return receivingNow();
    }
}
