package net.doodleshnookie.weida.zmq;

import java.util.HashMap;
import java.util.Map;
import java.util.Objects;

/**
 * One {@code ZMQ_EVENT_*} of a socket's connection lifecycle, typed:
 * {@link #id()} the bit, {@link #name()} libzmq's name without the prefix,
 * {@link #endpoint()} as the application named it, {@link #reason()} why it
 * failed in words for the events that are failures (libzmq's wire form
 * carries a number there), {@link #value()} the retry interval in
 * milliseconds of {@code CONNECT_RETRIED}, zero elsewhere. Immutable.
 */
public final class MonitorEvent {
    private final int id;
    private final String endpoint;
    private final String reason;
    private final long value;

    /** Also called by the JNI glue; the signature is cached in its glue_init. */
    public MonitorEvent(int id, String endpoint, String reason, long value) {
        this.id = id;
        this.endpoint = Objects.requireNonNull(endpoint, "endpoint");
        this.reason = Objects.requireNonNull(reason, "reason");
        this.value = value;
    }

    /** An event read back from libzmq's two-frame form, what {@link Monitor#servePairAsync} writes. */
    public static MonitorEvent decode(Multipart message) {
        return Native.monitorEventDecode(Objects.requireNonNull(message, "message").raw());
    }

    /** The {@code ZMQ_EVENT_*} bit ({@code Zmq.constant("WEIDA_ZMQ_EVENT_CONNECTED")}, ...). */
    public int id() {
        return id;
    }

    /** libzmq's name without the prefix: {@code "CONNECTED"}, {@code "ACCEPTED"}, ...; {@code EVENT_0x...} for a bit it does not name. */
    public String name() {
        String name = Names.BY_ID.get(id);
        return name != null ? name : "EVENT_0x" + Integer.toHexString(id);
    }

    public String endpoint() {
        return endpoint;
    }

    public String reason() {
        return reason;
    }

    public long value() {
        return value;
    }

    @Override
    public boolean equals(Object other) {
        if (!(other instanceof MonitorEvent)) {
            return false;
        }
        MonitorEvent that = (MonitorEvent) other;
        return that.id == id && that.endpoint.equals(endpoint) && that.reason.equals(reason) && that.value == value;
    }

    @Override
    public int hashCode() {
        return Objects.hash(id, endpoint, reason, value);
    }

    @Override
    public String toString() {
        return "MonitorEvent(" + name() + " " + endpoint + (reason.isEmpty() ? "" : ": " + reason) + ")";
    }

    /**
     * The names of the event bits, from the library's constants. A holder:
     * the JNI glue initializes this class while the library loads, before
     * the constants can be read.
     */
    private static final class Names {
        static final Map<Integer, String> BY_ID = byId();

        private static Map<Integer, String> byId() {
            Map<Integer, String> names = new HashMap<Integer, String>();
            String prefix = "WEIDA_ZMQ_EVENT_";
            for (Map.Entry<String, Long> constant : Zmq.CONSTANTS.entrySet()) {
                if (constant.getKey().startsWith(prefix)) {
                    names.put(constant.getValue().intValue(), constant.getKey().substring(prefix.length()));
                }
            }
            return names;
        }
    }
}
