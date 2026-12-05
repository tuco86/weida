package net.doodleshnookie.weida.zmq;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

/**
 * A PUB socket: publisher-side prefix matching, and a drop rather than a
 * block at the high-water mark.
 */
public final class PubSocket extends Socket implements DeviceEnd {
    /** A PUB socket on {@code context} with the default options. */
    public PubSocket(Context context) {
        this(context, null);
    }

    /** A PUB socket on {@code context} with {@code options} ({@code null} for the defaults). */
    public PubSocket(Context context, SocketOptions options) {
        super(Ports.PUB_SOCKET, Kind.PUB_SOCKET, Kind.PUB_SOCKET_BIND_OP, 0, "PUB", false, context, options);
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
