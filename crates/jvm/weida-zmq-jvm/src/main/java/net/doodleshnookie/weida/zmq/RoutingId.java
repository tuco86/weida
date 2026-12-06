package net.doodleshnookie.weida.zmq;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Objects;

/**
 * {@code ZMQ_ROUTING_ID}: 1 to 255 octets a socket asserts about itself, the
 * first of them not zero (libzmq generates those itself). Self-asserted: a
 * peer picks its own, so it is never authenticated. Immutable.
 */
public final class RoutingId {
    /** The longest routing id, {@code WEIDA_ZMQ_MAX_ROUTING_ID_BYTES}. */
    static final int MAX_BYTES = 255;

    private final byte[] octets;

    /** A routing id of {@code octets}, refused (libzmq's EINVAL) when empty, longer than 255 octets or starting with a zero octet. */
    public RoutingId(byte[] octets) {
        byte[] copy = Objects.requireNonNull(octets, "octets").clone();
        if (copy.length < 1 || copy.length > MAX_BYTES) {
            throw ZmqException.invalid("a routing id is 1 to " + MAX_BYTES + " octets, not " + copy.length);
        }
        if (copy[0] == 0) {
            throw ZmqException.invalid("a routing id may not start with a zero octet: libzmq generates those itself");
        }
        this.octets = copy;
    }

    /** One the library produced, checked already. */
    RoutingId(byte[] octets, boolean announced) {
        this.octets = octets;
    }

    /** The octets as they go on the wire, a copy. */
    public byte[] bytes() {
        return octets.clone();
    }

    /** The octets as the options take them, not copied. */
    byte[] octets() {
        return octets;
    }

    @Override
    public boolean equals(Object other) {
        return other instanceof RoutingId && Arrays.equals(((RoutingId) other).octets, octets);
    }

    @Override
    public int hashCode() {
        return Arrays.hashCode(octets);
    }

    /** {@code RoutingId(worker-3)}: the octets as UTF-8, a malformed sequence replaced. */
    @Override
    public String toString() {
        return "RoutingId(" + new String(octets, StandardCharsets.UTF_8) + ")";
    }
}
