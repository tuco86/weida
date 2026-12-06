package net.doodleshnookie.weida.zmq;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

/**
 * A PUSH socket: round-robin over the workers with room, blocking rather
 * than discarding.
 */
public final class PushSocket extends Socket implements DeviceEnd {
    /** A PUSH socket on {@code context} with the default options. */
    public PushSocket(Context context) {
        this(context, null);
    }

    /** A PUSH socket on {@code context} with {@code options} ({@code null} for the defaults). */
    public PushSocket(Context context, SocketOptions options) {
        super(Ports.PUSH_SOCKET, Kind.PUSH_SOCKET, Kind.PUSH_SOCKET_BIND_OP, Kind.PUSH_SOCKET_SEND_OP, "PUSH", false, context, options);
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
}
