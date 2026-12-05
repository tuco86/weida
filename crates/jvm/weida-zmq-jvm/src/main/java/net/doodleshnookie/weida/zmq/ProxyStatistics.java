package net.doodleshnookie.weida.zmq;

import java.util.Objects;

/**
 * The counters of a device: libzmq's eight of {@code zmq_proxy_steerable}'s
 * STATISTICS, messages and bytes (frame bodies only) in and out of each end,
 * and {@code refused}, the messages a socket refused ({@code EINVAL},
 * {@code EHOSTUNREACH} or {@code EAGAIN}), which are counted and do not end
 * the device. Immutable; made by a device and by {@link #decode}.
 */
public final class ProxyStatistics {
    private final long[] counts;

    /** The nine counters in the order of {@code weida_zmq_proxy_statistics}. */
    ProxyStatistics(long[] counts) {
        this.counts = counts;
    }

    /**
     * The counters of the reply to {@link Zmq#CONTROL_STATISTICS}, the eight
     * frames a steerable proxy answers with ({@code refused} is 0: the wire
     * form does not carry it); a message that is not one is a
     * {@link ZmqException}.
     */
    public static ProxyStatistics decode(Multipart message) {
        return new ProxyStatistics(Native.proxyStatisticsDecode(Objects.requireNonNull(message, "message").raw()));
    }

    /** Messages the frontend received. */
    public long frontendMessagesIn() {
        return counts[0];
    }

    /** Octets in those messages. */
    public long frontendBytesIn() {
        return counts[1];
    }

    /** Messages the frontend accepted for sending. */
    public long frontendMessagesOut() {
        return counts[2];
    }

    public long frontendBytesOut() {
        return counts[3];
    }

    /** Messages the backend received. */
    public long backendMessagesIn() {
        return counts[4];
    }

    public long backendBytesIn() {
        return counts[5];
    }

    /** Messages the backend accepted for sending. */
    public long backendMessagesOut() {
        return counts[6];
    }

    public long backendBytesOut() {
        return counts[7];
    }

    /** Messages a socket refused, which did not end the device. */
    public long refused() {
        return counts[8];
    }

    @Override
    public String toString() {
        return "ProxyStatistics(frontend in " + counts[0] + "/" + counts[1] + " out " + counts[2] + "/" + counts[3]
                + ", backend in " + counts[4] + "/" + counts[5] + " out " + counts[6] + "/" + counts[7] + ", refused "
                + counts[8] + ")";
    }
}
