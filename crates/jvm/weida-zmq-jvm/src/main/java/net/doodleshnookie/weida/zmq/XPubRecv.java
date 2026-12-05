package net.doodleshnookie.weida.zmq;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

/**
 * The receiving half of a split {@link XPubSocket}: subscriptions arrive
 * here, and {@code subscribe} and {@code unsubscribe} act on the subscriber
 * that spoke last.
 */
public final class XPubRecv extends Half {
    XPubRecv(long ptr) {
        super(Ports.XPUB_RECV, Kind.XPUB_RECV, 0, ptr);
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
     * {@code ZMQ_XPUB_MANUAL}: subscribes the subscriber that spoke last to a
     * prefix.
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
}
