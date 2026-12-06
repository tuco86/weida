package net.doodleshnookie.weida.zmq;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

/**
 * A SUB socket: nothing arrives until something is subscribed to.
 */
public final class SubSocket extends Socket implements DeviceEnd {
    /** A SUB socket on {@code context} with the default options. */
    public SubSocket(Context context) {
        this(context, null);
    }

    /** A SUB socket on {@code context} with {@code options} ({@code null} for the defaults). */
    public SubSocket(Context context, SocketOptions options) {
        super(Ports.SUB_SOCKET, Kind.SUB_SOCKET, Kind.SUB_SOCKET_BIND_OP, 0, "SUB", true, context, options);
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
     * Subscribes to a prefix; an empty one matches everything. Subscriptions
     * are additive and not idempotent (29/PUBSUB): two subscriptions to one
     * prefix need two cancellations.
     */
    public CompletableFuture<Void> subscribeAsync(byte[] prefix) {
        return subscription(prefix, false);
    }

    /** {@link #subscribeAsync}, waiting up to {@code timeout}. */
    public void subscribe(byte[] prefix, long timeout, TimeUnit unit) throws InterruptedException {
        Values.await(Values.nanos(timeout, unit), subscribeAsync(prefix));
    }

    /** Cancels one subscription to a prefix. */
    public CompletableFuture<Void> unsubscribeAsync(byte[] prefix) {
        return subscription(prefix, true);
    }

    /** {@link #unsubscribeAsync}, waiting up to {@code timeout}. */
    public void unsubscribe(byte[] prefix, long timeout, TimeUnit unit) throws InterruptedException {
        Values.await(Values.nanos(timeout, unit), unsubscribeAsync(prefix));
    }

    /** The prefixes this socket subscribes to, unmodifiable. */
    public CompletableFuture<List<byte[]>> subscriptionsAsync() {
        return subscriptionList();
    }

    /** {@link #subscriptionsAsync()}, waiting up to {@code timeout}. */
    public List<byte[]> subscriptions(long timeout, TimeUnit unit) throws InterruptedException {
        return Values.await(Values.nanos(timeout, unit), subscriptionsAsync());
    }
}
