package net.doodleshnookie.weida.zmq;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;

/**
 * A DEALER socket: request-reply without the lockstep, round-robin out and
 * fair-queued in.
 */
public final class DealerSocket extends Socket implements DeviceEnd {
    /** A DEALER socket on {@code context} with the default options. */
    public DealerSocket(Context context) {
        this(context, null);
    }

    /** A DEALER socket on {@code context} with {@code options} ({@code null} for the defaults). */
    public DealerSocket(Context context, SocketOptions options) {
        super(Ports.DEALER_SOCKET, Kind.DEALER_SOCKET, Kind.DEALER_SOCKET_BIND_OP, Kind.DEALER_SOCKET_SEND_OP, "DEALER", false, context, options);
    }

    /**
     * Sends a message, all frames or none. This socket type waits for room
     * rather than discarding, bounded by {@code ZMQ_SNDTIMEO} where set (kind
     * {@code "EAGAIN"}, the message not sent); cancelling a send that has not
     * left withdraws it.
     */
    public CompletableFuture<Void> sendAsync(Multipart message) {
        return transmit(message);
    }

    /** {@link #sendAsync}, waiting up to {@code timeout}; a message that has not left by then is withdrawn. */
    public void send(Multipart message, long timeout, TimeUnit unit) throws InterruptedException {
        Values.await(Values.nanos(timeout, unit), sendAsync(message));
    }

    /** {@code ZMQ_DONTWAIT}: queues the message or throws kind {@code "EAGAIN"}. */
    public void sendNowait(Multipart message) {
        transmitNow(message);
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
     * Splits the socket into its sending and its receiving half, usable at
     * the same time: a receive waiting on one does not hold up the other.
     * The connections stay while either half lives. The call retires this
     * object: every later method on it throws kind {@code "ENOTSOCK"} naming
     * the split, and a receive waiting on it ends with kind {@code "Closed"}.
     * An op in flight on it (a send waiting for room, a device) runs to its
     * end first. It cannot be undone: cancelling the future does not stop it.
     */
    public CompletableFuture<Halves<DealerSend, DealerRecv>> splitAsync() {
        return splitHandles().thenApply(new Function<long[], Halves<DealerSend, DealerRecv>>() {
            @Override
            public Halves<DealerSend, DealerRecv> apply(long[] halves) {
                return new Halves<DealerSend, DealerRecv>(new DealerSend(halves[0]), new DealerRecv(halves[1]));
            }
        });
    }

    /** {@link #splitAsync()}, waiting for it: an op in flight on the socket runs to its end first. */
    public Halves<DealerSend, DealerRecv> split() throws InterruptedException {
        return Values.join(splitAsync());
    }
}
