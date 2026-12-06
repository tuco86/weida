package net.doodleshnookie.weida.zmq;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

/**
 * A REQ socket: one request out, one reply in, in that order (kind {@code "EFSM"}
 * otherwise, unless {@code ZMQ_REQ_RELAXED} lifts it). Not a device end: its
 * alternation is the application's to drive.
 */
public final class ReqSocket extends Socket {
    /** A REQ socket on {@code context} with the default options. */
    public ReqSocket(Context context) {
        this(context, null);
    }

    /** A REQ socket on {@code context} with {@code options} ({@code null} for the defaults). */
    public ReqSocket(Context context, SocketOptions options) {
        super(Ports.REQ_SOCKET, Kind.REQ_SOCKET, Kind.REQ_SOCKET_BIND_OP, Kind.REQ_SOCKET_SEND_OP, "REQ", false, context, options);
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

    /** Whether a request was sent and its reply not yet received: the next call must be a receive (kind {@code "EFSM"} otherwise). */
    public CompletableFuture<Boolean> awaitingReplyAsync() {
        return plain(new Plain<Boolean>() {
            @Override
            Boolean call(long ptr) {
                return Native.reqAwaitingReply(ptr);
            }
        });
    }

    /** {@link #awaitingReplyAsync()}, waiting up to {@code timeout}. */
    public boolean awaitingReply(long timeout, TimeUnit unit) throws InterruptedException {
        return Values.await(Values.nanos(timeout, unit), awaitingReplyAsync());
    }
}
