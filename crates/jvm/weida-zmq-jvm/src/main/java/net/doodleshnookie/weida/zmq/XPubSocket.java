package net.doodleshnookie.weida.zmq;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;

/**
 * An XPUB socket: PUB, with its subscribers' subscriptions delivered to the
 * application.
 */
public final class XPubSocket extends Socket implements DeviceEnd {
    /** A XPUB socket on {@code context} with the default options. */
    public XPubSocket(Context context) {
        this(context, null);
    }

    /** A XPUB socket on {@code context} with {@code options} ({@code null} for the defaults). */
    public XPubSocket(Context context, SocketOptions options) {
        super(Ports.XPUB_SOCKET, Kind.XPUB_SOCKET, Kind.XPUB_SOCKET_BIND_OP, 0, "XPUB", true, context, options);
    }

    /**
     * Publishes a message to every subscriber whose subscription matches its
     * first frame. A publisher never waits for room: the answer is a
     * {@link Published}, the only place those numbers exist.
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

    /** How many subscribers are connected. */
    public CompletableFuture<Long> subscriberCountAsync() {
        return countSubscribers();
    }

    /** {@link #subscriberCountAsync()}, waiting up to {@code timeout}. */
    public long subscriberCount(long timeout, TimeUnit unit) throws InterruptedException {
        return Values.await(Values.nanos(timeout, unit), subscriberCountAsync());
    }

    /** Whether any subscriber's subscriptions match {@code topic}, so a publisher can skip building a message nobody takes. */
    public CompletableFuture<Boolean> anybodyWantsAsync(byte[] topic) {
        return wants(topic);
    }

    /** {@link #anybodyWantsAsync}, waiting up to {@code timeout}. */
    public boolean anybodyWants(byte[] topic, long timeout, TimeUnit unit) throws InterruptedException {
        return Values.await(Values.nanos(timeout, unit), anybodyWantsAsync(topic));
    }

    /** The receive a forwarding device uses: a subscription as it is to be forwarded upstream. */
    public CompletableFuture<Multipart> recvForwardedAsync() {
        return takeAsync(true);
    }

    /** {@link #recvForwardedAsync()}, waiting up to {@code timeout}. */
    public Multipart recvForwarded(long timeout, TimeUnit unit) throws InterruptedException {
        return Values.await(Values.nanos(timeout, unit), recvForwardedAsync());
    }

    /** Refuses the subscription received last ({@code ZMQ_XPUB_MANUAL}), with {@code reason}. */
    public CompletableFuture<Void> refuseAsync(String reason) {
        return refusal(reason);
    }

    /** {@link #refuseAsync}, waiting up to {@code timeout}. */
    public void refuse(String reason, long timeout, TimeUnit unit) throws InterruptedException {
        Values.await(Values.nanos(timeout, unit), refuseAsync(reason));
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
    public CompletableFuture<Halves<XPubPublish, XPubRecv>> splitAsync() {
        return splitHandles().thenApply(new Function<long[], Halves<XPubPublish, XPubRecv>>() {
            @Override
            public Halves<XPubPublish, XPubRecv> apply(long[] halves) {
                return new Halves<XPubPublish, XPubRecv>(new XPubPublish(halves[0]), new XPubRecv(halves[1]));
            }
        });
    }

    /** {@link #splitAsync()}, waiting for it: an op in flight on the socket runs to its end first. */
    public Halves<XPubPublish, XPubRecv> split() throws InterruptedException {
        return Values.join(splitAsync());
    }
}
