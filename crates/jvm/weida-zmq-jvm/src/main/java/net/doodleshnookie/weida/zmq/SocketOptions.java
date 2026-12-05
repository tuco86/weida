package net.doodleshnookie.weida.zmq;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.TimeUnit;

/**
 * What a socket is configured with, set by libzmq's option names
 * ({@code "ZMQ_SNDHWM"}), and the ceilings libzmq does not have by the
 * library's own field names ({@code "maxMessageFrames"},
 * {@code "maxSubscriptions"}, {@code "maxSubscriptionBytes"},
 * {@code "maxPeers"}, {@code "maxResolvedAddresses"},
 * {@code "outgoingMaxBytes"}, {@code "incomingMaxBytes"},
 * {@code "subscriptionForm"}, {@code "routerBindIdentityToUser"}). Each
 * value is honoured or refused <b>at the {@code set} call</b>, with libzmq's
 * EINVAL ({@link ZmqException}, kind {@code "EINVAL"}): an option this
 * library does not implement (with the table's reason, in the library's
 * words), a context option, a name libzmq does not have, a value the row
 * cannot take.
 *
 * <pre>{@code
 * SocketOptions options = new SocketOptions();
 * options.set("ZMQ_RCVTIMEO", 250, TimeUnit.MILLISECONDS);
 * options.set("ZMQ_ROUTING_ID", new RoutingId("worker-3".getBytes(UTF_8)));
 * DealerSocket worker = new DealerSocket(context, options);
 * }</pre>
 *
 * <p>The values a row takes: a count with {@link #set(String, long)}; a
 * duration with {@link #set(String, long, TimeUnit)} ({@code ZMQ_SNDTIMEO},
 * {@code ZMQ_RCVTIMEO}, the reconnect, handshake, connect and heartbeat
 * intervals in milliseconds, {@code ZMQ_TCP_KEEPALIVE_IDLE} and
 * {@code _INTVL} in whole seconds); libzmq's sentinel of a row (-1, "wait
 * forever" or "the operating system's default", or 0, "no limit") with
 * {@link #setNone(String)}; a flag with {@link #set(String, boolean)}
 * ({@code ZMQ_TCP_KEEPALIVE} also takes -1, 0 or 1); octets with
 * {@link #set(String, byte[])}, {@link #set(String, CurveKey)},
 * {@link #set(String, RoutingId)} or a string's UTF-8 (a 40-character Z85
 * key); text with {@link #set(String, String)}. {@code ZMQ_SUBSCRIBE} and
 * {@code ZMQ_UNSUBSCRIBE} are held here and applied where a socket is made,
 * refused there by a type without subscriptions.
 *
 * <p>The options may be changed after a socket was made from them and used
 * for another one: a socket takes a copy. Closing them releases their C
 * handle; options never closed are released once the garbage collector
 * finds them unreachable.
 */
public final class SocketOptions extends ZmqHandle {
    private final List<Subscription> subscriptions = new ArrayList<Subscription>();

    public SocketOptions() {
        super(Kind.SOCKET_OPTIONS, Native.socketOptionsNew());
    }

    /** A count ({@code ZMQ_SNDHWM}, ...), {@code ZMQ_TCP_KEEPALIVE}'s -1, 0 or 1, or a ceiling of the library's own. */
    public void set(String name, long value) {
        if (Rows.OWN_COUNTS.contains(name)) {
            if (value < 0) {
                throw ZmqException.invalid(name + " takes a non-negative whole number");
            }
            own(name, value);
            return;
        }
        Rows.Takes takes = takes(name);
        switch (takes) {
            case COUNT:
            case COUNT_NONE:
                if (value < 0) {
                    throw Rows.wrongValue(name, takes);
                }
                number(name, value);
                return;
            case SWITCH:
                if (value < -1 || value > 1) {
                    throw Rows.wrongValue(name, takes);
                }
                number(name, value);
                return;
            case SUBSCRIPTION:
            default:
                throw Rows.wrongValue(name, takes);
        }
    }

    /** A duration in whole milliseconds of {@code unit} (whole seconds for {@code ZMQ_TCP_KEEPALIVE_IDLE} and {@code _INTVL}). */
    public void set(String name, long duration, TimeUnit unit) {
        Rows.Takes takes = takes(name);
        long millis = Rows.millis(name, duration, unit);
        switch (takes) {
            case MILLIS_NONE_NEGATIVE:
            case MILLIS_NONE_ZERO:
                number(name, millis);
                return;
            case SECONDS:
                if (millis % 1000 != 0) {
                    throw ZmqException.invalid(name + " takes whole seconds, not " + duration + " " + unit);
                }
                number(name, millis / 1000);
                return;
            default:
                throw Rows.wrongValue(name, takes);
        }
    }

    /**
     * libzmq's sentinel of the row: -1 for {@code ZMQ_SNDTIMEO},
     * {@code ZMQ_RCVTIMEO} (wait forever), {@code ZMQ_RECONNECT_IVL} and the
     * {@code ZMQ_TCP_KEEPALIVE} rows (the operating system's default), 0 for
     * {@code ZMQ_RECONNECT_IVL_MAX}, {@code ZMQ_HANDSHAKE_IVL},
     * {@code ZMQ_CONNECT_TIMEOUT} and the {@code ZMQ_HEARTBEAT_*} rows (none).
     */
    public void setNone(String name) {
        Rows.Takes takes = takes(name);
        switch (takes) {
            case MILLIS_NONE_NEGATIVE:
            case SECONDS:
            case COUNT_NONE:
            case SWITCH:
                number(name, -1);
                return;
            case MILLIS_NONE_ZERO:
                number(name, 0);
                return;
            default:
                throw ZmqException.invalid(name + " has no sentinel; it takes " + Rows.words(takes));
        }
    }

    /** A flag ({@code ZMQ_IMMEDIATE}, ...), {@code ZMQ_TCP_KEEPALIVE}, or {@code "routerBindIdentityToUser"}. */
    public void set(String name, boolean value) {
        if (name != null && name.equals("routerBindIdentityToUser")) {
            own(name, value ? 1 : 0);
            return;
        }
        Rows.Takes takes = takes(name);
        if (takes != Rows.Takes.FLAG && takes != Rows.Takes.SWITCH) {
            throw Rows.wrongValue(name, takes);
        }
        number(name, value ? 1 : 0);
    }

    /** Octets ({@code ZMQ_ROUTING_ID}, the CURVE keys as 32 octets or 40 characters of Z85, ...), or a subscription's prefix. */
    public void set(String name, byte[] value) {
        Objects.requireNonNull(value, "value");
        Rows.Takes takes = takes(name);
        if (takes == Rows.Takes.SUBSCRIPTION) {
            hold(name, value.clone());
        } else if (takes == Rows.Takes.OCTETS) {
            bytes(name, value);
        } else {
            throw Rows.wrongValue(name, takes);
        }
    }

    /**
     * Text ({@code ZMQ_PLAIN_USERNAME}, {@code ZMQ_PLAIN_PASSWORD},
     * {@code ZMQ_ZAP_DOMAIN}), the UTF-8 of a string for an octet row (a Z85
     * key) or a subscription, or {@code "subscriptionForm"}:
     * {@code "commands"} or {@code "legacyMessage"}.
     */
    public void set(String name, String value) {
        Objects.requireNonNull(value, "value");
        if (name != null && name.equals("subscriptionForm")) {
            if (value.equals("commands")) {
                own(name, Zmq.constant("WEIDA_ZMQ_SUBSCRIPTION_FORM_COMMANDS"));
            } else if (value.equals("legacyMessage")) {
                own(name, Zmq.constant("WEIDA_ZMQ_SUBSCRIPTION_FORM_LEGACY_MESSAGE"));
            } else {
                throw ZmqException.invalid("subscriptionForm is \"commands\" or \"legacyMessage\", not \"" + value + "\"");
            }
            return;
        }
        Rows.Takes takes = takes(name);
        byte[] utf8 = Values.text("value", value).getBytes(StandardCharsets.UTF_8);
        if (takes == Rows.Takes.SUBSCRIPTION) {
            hold(name, utf8);
        } else if (takes == Rows.Takes.OCTETS || takes == Rows.Takes.TEXT) {
            bytes(name, utf8);
        } else {
            throw Rows.wrongValue(name, takes);
        }
    }

    /** A CURVE key: {@code ZMQ_CURVE_PUBLICKEY}, {@code _SECRETKEY} or {@code _SERVERKEY}, and no other row. */
    public void set(String name, CurveKey key) {
        Objects.requireNonNull(key, "key");
        octets(name, name != null && name.startsWith("ZMQ_CURVE_") && !name.equals("ZMQ_CURVE_SERVER"), "a CurveKey",
                key.octets());
    }

    /** A routing id: {@code ZMQ_ROUTING_ID} or {@code ZMQ_IDENTITY}, and no other row. */
    public void set(String name, RoutingId id) {
        Objects.requireNonNull(id, "id");
        octets(name, "ZMQ_ROUTING_ID".equals(name) || "ZMQ_IDENTITY".equals(name), "a RoutingId", id.octets());
    }

    /**
     * {@code ZMQ_SUBSCRIBE} and {@code ZMQ_UNSUBSCRIBE} in the order set,
     * unmodifiable: applied when a socket is made, and refused there for a
     * socket type that has no subscriptions, as libzmq refuses them.
     */
    public List<Subscription> subscriptions() {
        synchronized (subscriptions) {
            return Collections.unmodifiableList(new ArrayList<Subscription>(subscriptions));
        }
    }

    /** An identity's octets for the row {@code name}, which is {@code fits} for that identity's type. */
    private void octets(String name, boolean fits, String type, byte[] octets) {
        Rows.Takes takes = takes(name);
        if (takes != Rows.Takes.OCTETS || !fits) {
            throw ZmqException.invalid(name + " takes " + Rows.words(takes) + ", not " + type);
        }
        bytes(name, octets);
    }

    private void hold(String name, byte[] prefix) {
        synchronized (subscriptions) {
            subscriptions.add(new Subscription(prefix, name.equals("ZMQ_SUBSCRIBE")));
        }
    }

    /** The kind of value the honoured socket row {@code name} takes. */
    private static Rows.Takes takes(String name) {
        Rows.verdict(name, ZmqOption.Scope.SOCKET);
        Rows.Takes takes = Rows.SOCKET.get(name);
        if (takes == null) {
            throw ZmqException.invalid(name + " is honoured by this library but not through SocketOptions.set; "
                    + "Zmq.option(\"" + name + "\").binding() names where it lives");
        }
        return takes;
    }

    private void number(String name, long value) {
        long ptr = lease();
        try {
            Native.socketOptionsSet(ptr, name, value);
        } finally {
            unlease();
        }
    }

    private void bytes(String name, byte[] value) {
        long ptr = lease();
        try {
            Native.socketOptionsSetBytes(ptr, name, value);
        } finally {
            unlease();
        }
    }

    private void own(String field, long value) {
        long ptr = lease();
        try {
            Native.socketOptionsSetOwn(ptr, field, value);
        } finally {
            unlease();
        }
    }

    @Override
    public String toString() {
        return "SocketOptions(" + subscriptions().size() + " subscription(s) held)";
    }

    /** A subscription held by the options: its prefix and whether it subscribes or cancels. Immutable. */
    public static final class Subscription {
        private final byte[] prefix;
        private final boolean subscribe;

        Subscription(byte[] prefix, boolean subscribe) {
            this.prefix = prefix;
            this.subscribe = subscribe;
        }

        /** The prefix, a copy. */
        public byte[] prefix() {
            return prefix.clone();
        }

        /** {@code ZMQ_SUBSCRIBE}; false for {@code ZMQ_UNSUBSCRIBE}. */
        public boolean subscribe() {
            return subscribe;
        }

        byte[] raw() {
            return prefix;
        }

        @Override
        public String toString() {
            return (subscribe ? "subscribe(" : "unsubscribe(") + prefix.length + " octets)";
        }
    }
}
