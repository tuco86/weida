package net.doodleshnookie.weida.nng;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import net.doodleshnookie.weida.core.Wait;

/**
 * A BUS socket: one hop, best effort, to every directly connected peer. A
 * send never waits and says what became of the copies.
 */
public final class BusSocket extends NngSocket {
    /** A BUS socket on {@code context} with the default options. */
    public BusSocket(Context context) {
        this(context, null);
    }

    /** A BUS socket on {@code context} with {@code options} ({@code null} for the defaults). */
    public BusSocket(Context context, SocketOptions options) {
        super(context, options, SocketType.BUS, 0);
    }

    /** Sends one copy to every connected peer and reports how many were queued and dropped. Never waits. */
    public Broadcast send(byte[] body) {
        return broadcasting(body);
    }

    /** {@link #send}, the Python package's name for the same call. */
    public Broadcast sendNowait(byte[] body) {
        return broadcasting(body);
    }

    /** The next message from any peer; bounded by {@code recvTimeout}. */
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
