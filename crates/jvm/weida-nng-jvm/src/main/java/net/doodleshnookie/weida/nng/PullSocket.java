package net.doodleshnookie.weida.nng;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import net.doodleshnookie.weida.core.Wait;

/** A PULL socket: the fair-queued sink of a pipeline. */
public final class PullSocket extends NngSocket {
    /** A PULL socket on {@code context} with the default options. */
    public PullSocket(Context context) {
        this(context, null);
    }

    /** A PULL socket on {@code context} with {@code options} ({@code null} for the defaults). */
    public PullSocket(Context context, SocketOptions options) {
        super(context, options, SocketType.PULL, 0);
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
