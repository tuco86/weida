package net.doodleshnookie.weida.zmq;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

/**
 * The sending half of a split {@link XSubSocket}: subscriptions and upstream
 * messages.
 */
public final class XSubSend extends Half {
    XSubSend(long ptr) {
        super(Ports.XSUB_SEND, Kind.XSUB_SEND, 0, ptr);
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
