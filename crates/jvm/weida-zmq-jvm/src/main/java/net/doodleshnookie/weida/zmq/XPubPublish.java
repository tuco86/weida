package net.doodleshnookie.weida.zmq;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

/**
 * The publishing half of a split {@link XPubSocket}.
 */
public final class XPubPublish extends Half {
    XPubPublish(long ptr) {
        super(Ports.XPUB_PUBLISH, Kind.XPUB_PUBLISH, 0, ptr);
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
}
