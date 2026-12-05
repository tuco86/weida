package net.doodleshnookie.weida.zmq;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;

/**
 * A PAIR socket: exactly one peer, no reconnection, no routing.
 */
public final class PairSocket extends Socket implements DeviceEnd {
    /** A PAIR socket on {@code context} with the default options. */
    public PairSocket(Context context) {
        this(context, null);
    }

    /** A PAIR socket on {@code context} with {@code options} ({@code null} for the defaults). */
    public PairSocket(Context context, SocketOptions options) {
        super(Ports.PAIR_SOCKET, Kind.PAIR_SOCKET, Kind.PAIR_SOCKET_BIND_OP, Kind.PAIR_SOCKET_SEND_OP, "PAIR", false, context, options);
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

    /** Whether the socket's one peer is connected. */
    public CompletableFuture<Boolean> hasPeerAsync() {
        return plain(new Plain<Boolean>() {
            @Override
            Boolean call(long ptr) {
                return Native.pairHasPeer(ptr);
            }
        });
    }

    /** {@link #hasPeerAsync()}, waiting up to {@code timeout}. */
    public boolean hasPeer(long timeout, TimeUnit unit) throws InterruptedException {
        return Values.await(Values.nanos(timeout, unit), hasPeerAsync());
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
    public CompletableFuture<Halves<PairSend, PairRecv>> splitAsync() {
        return splitHandles().thenApply(new Function<long[], Halves<PairSend, PairRecv>>() {
            @Override
            public Halves<PairSend, PairRecv> apply(long[] halves) {
                return new Halves<PairSend, PairRecv>(new PairSend(halves[0]), new PairRecv(halves[1]));
            }
        });
    }

    /** {@link #splitAsync()}, waiting for it: an op in flight on the socket runs to its end first. */
    public Halves<PairSend, PairRecv> split() throws InterruptedException {
        return Values.join(splitAsync());
    }
}
