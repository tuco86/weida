package net.doodleshnookie.weida.zmq;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;

/**
 * An XSUB socket: SUB, with subscriptions sent upstream as messages.
 */
public final class XSubSocket extends Socket implements DeviceEnd {
    /** A XSUB socket on {@code context} with the default options. */
    public XSubSocket(Context context) {
        this(context, null);
    }

    /** A XSUB socket on {@code context} with {@code options} ({@code null} for the defaults). */
    public XSubSocket(Context context, SocketOptions options) {
        super(Ports.XSUB_SOCKET, Kind.XSUB_SOCKET, Kind.XSUB_SOCKET_BIND_OP, 0, "XSUB", true, context, options);
    }

    /**
     * Sends a message upstream, a subscription ({@code 0x01} or {@code 0x00}
     * and the prefix) or an upstream message, to every publisher. An XSUB
     * never waits for room: the answer is a {@link Published}.
     * It waits only while an op in flight holds the socket.
     */
    public CompletableFuture<Published> sendAsync(Multipart message) {
        return publish(message);
    }

    /** {@link #sendAsync}, waiting up to {@code timeout}. */
    public Published send(Multipart message, long timeout, TimeUnit unit) throws InterruptedException {
        return Values.await(Values.nanos(timeout, unit), sendAsync(message));
    }

    /** The same without waiting for the socket, which another call may hold (kind {@code "EAGAIN"} then). */
    public Published sendNowait(Multipart message) {
        return publishNow(message);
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

    /**
     * Splits the socket into its sending and its receiving half, usable at
     * the same time: a receive waiting on one does not hold up the other.
     * The connections stay while either half lives. The call retires this
     * object: every later method on it throws kind {@code "ENOTSOCK"} naming
     * the split, and a receive waiting on it ends with kind {@code "Closed"}.
     * An op in flight on it (a send waiting for room, a device) runs to its
     * end first. It cannot be undone: cancelling the future does not stop it.
     */
    public CompletableFuture<Halves<XSubSend, XSubRecv>> splitAsync() {
        return splitHandles().thenApply(new Function<long[], Halves<XSubSend, XSubRecv>>() {
            @Override
            public Halves<XSubSend, XSubRecv> apply(long[] halves) {
                return new Halves<XSubSend, XSubRecv>(new XSubSend(halves[0]), new XSubRecv(halves[1]));
            }
        });
    }

    /** {@link #splitAsync()}, waiting for it: an op in flight on the socket runs to its end first. */
    public Halves<XSubSend, XSubRecv> split() throws InterruptedException {
        return Values.join(splitAsync());
    }
}
