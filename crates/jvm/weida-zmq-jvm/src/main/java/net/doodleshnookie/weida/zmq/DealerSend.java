package net.doodleshnookie.weida.zmq;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

/**
 * The sending half of a split {@link DealerSocket}.
 */
public final class DealerSend extends Half {
    DealerSend(long ptr) {
        super(Ports.DEALER_SEND, Kind.DEALER_SEND, Kind.DEALER_SEND_SEND_OP, ptr);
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
