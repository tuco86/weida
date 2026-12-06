package net.doodleshnookie.weida.zmq;

import java.util.Arrays;

/**
 * What a ROUTER addresses a peer by: the routing id the peer announced, or
 * one the socket generated for it. A message's first frame names the peer
 * by {@link #key()}. Immutable; made by a ROUTER's
 * {@code routingKeysAsync()}.
 */
public final class RoutingKey {
    private final byte[] key;
    private final boolean generated;

    /** Called by the JNI glue; the signature is cached in its glue_init. */
    RoutingKey(byte[] key, boolean generated) {
        this.key = key;
        this.generated = generated;
    }

    /** The octets a message's first frame names the peer by, a copy. */
    public byte[] key() {
        return key.clone();
    }

    /** Whether the socket made it up because the peer announced no {@code ZMQ_ROUTING_ID}. */
    public boolean generated() {
        return generated;
    }

    @Override
    public boolean equals(Object other) {
        return other instanceof RoutingKey && ((RoutingKey) other).generated == generated
                && Arrays.equals(((RoutingKey) other).key, key);
    }

    @Override
    public int hashCode() {
        return Arrays.hashCode(key) * 2 + (generated ? 1 : 0);
    }

    @Override
    public String toString() {
        return "RoutingKey(" + key.length + " octets" + (generated ? ", generated" : "") + ")";
    }
}
