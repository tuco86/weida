package net.doodleshnookie.weida.zmq;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

/**
 * The sending half of a split {@link RouterSocket}: the first frame is the
 * routing id.
 */
public final class RouterSend extends Half {
    RouterSend(long ptr) {
        super(Ports.ROUTER_SEND, Kind.ROUTER_SEND, Kind.ROUTER_SEND_SEND_OP, ptr);
    }

    /**
     * Sends a message, all frames or none, and completes with a {@link Sent}
     * saying what became of it: a full queue, a peer that is gone or an
     * unknown routing id is {@link Sent#dropped()}, where libzmq reports
     * success.
     * With {@code ZMQ_ROUTER_MANDATORY} an unroutable message is kind
     * {@code "EHOSTUNREACH"} instead. The first frame is the routing id.
     */
    public CompletableFuture<Sent> sendAsync(Multipart message) {
        return report(message);
    }

    /** {@link #sendAsync}, waiting up to {@code timeout}. */
    public Sent send(Multipart message, long timeout, TimeUnit unit) throws InterruptedException {
        return Values.await(Values.nanos(timeout, unit), sendAsync(message));
    }

    /** {@code ZMQ_DONTWAIT}: the same report, without waiting for the socket (kind {@code "EAGAIN"} while another call holds it). */
    public Sent sendNowait(Multipart message) {
        return reportNow(message);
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
