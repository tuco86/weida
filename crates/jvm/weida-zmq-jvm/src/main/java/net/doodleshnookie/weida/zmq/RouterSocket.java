package net.doodleshnookie.weida.zmq;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;

/**
 * A ROUTER socket: every message carries the peer's routing id as its
 * first frame.
 */
public final class RouterSocket extends Socket implements DeviceEnd {
    /** A ROUTER socket on {@code context} with the default options. */
    public RouterSocket(Context context) {
        this(context, null);
    }

    /** A ROUTER socket on {@code context} with {@code options} ({@code null} for the defaults). */
    public RouterSocket(Context context, SocketOptions options) {
        super(Ports.ROUTER_SOCKET, Kind.ROUTER_SOCKET, Kind.ROUTER_SOCKET_BIND_OP, Kind.ROUTER_SOCKET_SEND_OP, "ROUTER", false, context, options);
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

    /**
     * Splits the socket into its sending and its receiving half, usable at
     * the same time: a receive waiting on one does not hold up the other.
     * The connections stay while either half lives. The call retires this
     * object: every later method on it throws kind {@code "ENOTSOCK"} naming
     * the split, and a receive waiting on it ends with kind {@code "Closed"}.
     * An op in flight on it (a send waiting for room, a device) runs to its
     * end first. It cannot be undone: cancelling the future does not stop it.
     */
    public CompletableFuture<Halves<RouterSend, RouterRecv>> splitAsync() {
        return splitHandles().thenApply(new Function<long[], Halves<RouterSend, RouterRecv>>() {
            @Override
            public Halves<RouterSend, RouterRecv> apply(long[] halves) {
                return new Halves<RouterSend, RouterRecv>(new RouterSend(halves[0]), new RouterRecv(halves[1]));
            }
        });
    }

    /** {@link #splitAsync()}, waiting for it: an op in flight on the socket runs to its end first. */
    public Halves<RouterSend, RouterRecv> split() throws InterruptedException {
        return Values.join(splitAsync());
    }
}
