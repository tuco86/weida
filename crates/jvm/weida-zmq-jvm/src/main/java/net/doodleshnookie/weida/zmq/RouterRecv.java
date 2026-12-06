package net.doodleshnookie.weida.zmq;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

/**
 * The receiving half of a split {@link RouterSocket}: every message carries
 * the peer's routing id.
 */
public final class RouterRecv extends Half {
    RouterRecv(long ptr) {
        super(Ports.ROUTER_RECV, Kind.ROUTER_RECV, 0, ptr);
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

    /**
     * The routing keys of the peers, unmodifiable: the bytes a message's
     * first frame names a peer by, and whether the socket generated the key
     * because the peer announced no {@code ZMQ_ROUTING_ID}.
     */
    public CompletableFuture<List<RoutingKey>> routingKeysAsync() {
        return routingTable();
    }

    /** {@link #routingKeysAsync()}, waiting up to {@code timeout}. */
    public List<RoutingKey> routingKeys(long timeout, TimeUnit unit) throws InterruptedException {
        return Values.await(Values.nanos(timeout, unit), routingKeysAsync());
    }
}
