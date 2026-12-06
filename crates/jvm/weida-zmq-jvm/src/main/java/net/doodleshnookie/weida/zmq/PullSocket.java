package net.doodleshnookie.weida.zmq;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

/**
 * A PULL socket: the fair-queued sink of a pipeline.
 */
public final class PullSocket extends Socket implements DeviceEnd {
    /** A PULL socket on {@code context} with the default options. */
    public PullSocket(Context context) {
        this(context, null);
    }

    /** A PULL socket on {@code context} with {@code options} ({@code null} for the defaults). */
    public PullSocket(Context context, SocketOptions options) {
        super(Ports.PULL_SOCKET, Kind.PULL_SOCKET, Kind.PULL_SOCKET_BIND_OP, 0, "PULL", false, context, options);
    }

    /**
     * Receives the next message, whole. Bounded by {@code ZMQ_RCVTIMEO} where
     * set (kind {@code "EAGAIN"}, {@link ZmqException#expired()} false);
     * cancelling it leaves the socket usable and the message unread. It holds
     * nothing while it waits: a send on the same socket goes ahead.
     */
    public CompletableFuture<Multipart> recvAsync() {
        return takeAsync(false);
    }

    /** {@link #recvAsync()}, waiting up to {@code timeout}. */
    public Multipart recv(long timeout, TimeUnit unit) throws InterruptedException {
        return Values.await(Values.nanos(timeout, unit), recvAsync());
    }

    /** {@code ZMQ_DONTWAIT}: the next message if one is queued, kind {@code "EAGAIN"} if not. */
    public Multipart recvNowait() {
        return takeNow(false);
    }
}
