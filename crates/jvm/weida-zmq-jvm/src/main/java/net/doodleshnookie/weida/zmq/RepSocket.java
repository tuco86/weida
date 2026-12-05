package net.doodleshnookie.weida.zmq;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

/**
 * A REP socket: one request in, one reply out, with the envelope kept
 * between them. A ZAP handler is one, bound to {@link Zmq#ZAP_ENDPOINT}. Not
 * a device end: its alternation is the application's to drive.
 */
public final class RepSocket extends Socket {
    /** A REP socket on {@code context} with the default options. */
    public RepSocket(Context context) {
        this(context, null);
    }

    /** A REP socket on {@code context} with {@code options} ({@code null} for the defaults). */
    public RepSocket(Context context, SocketOptions options) {
        super(Ports.REP_SOCKET, Kind.REP_SOCKET, Kind.REP_SOCKET_BIND_OP, Kind.REP_SOCKET_SEND_OP, "REP", false, context, options);
    }

    /**
     * Sends a message, all frames or none, and completes with a {@link Sent}
     * saying what became of it: a full queue, a peer that is gone or an
     * unknown routing id is {@link Sent#dropped()}, where libzmq reports
     * success.
     * A reply goes to the peer that asked, or is dropped because it is gone.
     */
    public CompletableFuture<Sent> sendAsync(Multipart message) {
        return report(message);
    }

    /** {@link #sendAsync}, waiting up to {@code timeout}. */
    public Sent send(Multipart message, long timeout, TimeUnit unit) throws InterruptedException {
        return Values.await(Values.nanos(timeout, unit), sendAsync(message));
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

    /** Whether a request was received and not yet answered: the next call must be a send (kind {@code "EFSM"} otherwise). */
    public CompletableFuture<Boolean> owesReplyAsync() {
        return plain(new Plain<Boolean>() {
            @Override
            Boolean call(long ptr) {
                return Native.repOwesReply(ptr);
            }
        });
    }

    /** {@link #owesReplyAsync()}, waiting up to {@code timeout}. */
    public boolean owesReply(long timeout, TimeUnit unit) throws InterruptedException {
        return Values.await(Values.nanos(timeout, unit), owesReplyAsync());
    }
}
