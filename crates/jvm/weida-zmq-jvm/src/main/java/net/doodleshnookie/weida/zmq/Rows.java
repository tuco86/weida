package net.doodleshnookie.weida.zmq;

import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;

/**
 * What {@link SocketOptions} and {@link ContextOptions} share: the verdict
 * of the option table on a name, and the kind of value each honoured row
 * takes. A value a row cannot take is libzmq's EINVAL where it is set, and
 * so is a row of another scope, an unknown name and a refused row (with the
 * library's own words).
 */
final class Rows {
    private Rows() {}

    /** What an honoured row takes. */
    enum Takes {
        /** A non-negative count: {@code set(name, long)}. */
        COUNT,
        /** A duration: {@code set(name, duration, unit)} in milliseconds, {@code setNone} for libzmq's -1. */
        MILLIS_NONE_NEGATIVE,
        /** A duration: {@code set(name, duration, unit)} in milliseconds, {@code setNone} for libzmq's 0. */
        MILLIS_NONE_ZERO,
        /** Whole seconds: {@code set(name, duration, unit)}, {@code setNone} for -1. */
        SECONDS,
        /** A count, {@code setNone} for -1. */
        COUNT_NONE,
        /** libzmq's three-valued switch: a boolean, -1, 0 or 1, {@code setNone} for -1. */
        SWITCH,
        /** {@code true} or {@code false}. */
        FLAG,
        /** Bytes, or a string as its UTF-8, or a {@link CurveKey} or a {@link RoutingId}. */
        OCTETS,
        /** A string. */
        TEXT,
        /** A subscription held by the options, bytes or a string. */
        SUBSCRIPTION
    }

    /** Each honoured socket row: the kind of value it takes. */
    static final Map<String, Takes> SOCKET = socketRows();

    private static Map<String, Takes> socketRows() {
        Map<String, Takes> rows = new HashMap<String, Takes>();
        for (String name : new String[] {"ZMQ_SNDHWM", "ZMQ_RCVHWM", "ZMQ_MAXMSGSIZE", "ZMQ_BACKLOG"}) {
            rows.put(name, Takes.COUNT);
        }
        for (String name : new String[] {"ZMQ_SNDTIMEO", "ZMQ_RCVTIMEO", "ZMQ_RECONNECT_IVL"}) {
            rows.put(name, Takes.MILLIS_NONE_NEGATIVE);
        }
        for (String name : new String[] {"ZMQ_RECONNECT_IVL_MAX", "ZMQ_HANDSHAKE_IVL", "ZMQ_CONNECT_TIMEOUT",
            "ZMQ_HEARTBEAT_IVL", "ZMQ_HEARTBEAT_TIMEOUT", "ZMQ_HEARTBEAT_TTL"}) {
            rows.put(name, Takes.MILLIS_NONE_ZERO);
        }
        rows.put("ZMQ_TCP_KEEPALIVE", Takes.SWITCH);
        rows.put("ZMQ_TCP_KEEPALIVE_IDLE", Takes.SECONDS);
        rows.put("ZMQ_TCP_KEEPALIVE_INTVL", Takes.SECONDS);
        rows.put("ZMQ_TCP_KEEPALIVE_CNT", Takes.COUNT_NONE);
        for (String name : new String[] {"ZMQ_IMMEDIATE", "ZMQ_ROUTER_MANDATORY", "ZMQ_ROUTER_HANDOVER",
            "ZMQ_PROBE_ROUTER", "ZMQ_REQ_CORRELATE", "ZMQ_REQ_RELAXED", "ZMQ_XPUB_VERBOSE", "ZMQ_XPUB_VERBOSER",
            "ZMQ_XPUB_MANUAL", "ZMQ_PLAIN_SERVER", "ZMQ_CURVE_SERVER", "ZMQ_ZAP_ENFORCE_DOMAIN"}) {
            rows.put(name, Takes.FLAG);
        }
        for (String name : new String[] {"ZMQ_ROUTING_ID", "ZMQ_IDENTITY", "ZMQ_XPUB_WELCOME_MSG",
            "ZMQ_CURVE_PUBLICKEY", "ZMQ_CURVE_SECRETKEY", "ZMQ_CURVE_SERVERKEY"}) {
            rows.put(name, Takes.OCTETS);
        }
        for (String name : new String[] {"ZMQ_PLAIN_USERNAME", "ZMQ_PLAIN_PASSWORD", "ZMQ_ZAP_DOMAIN"}) {
            rows.put(name, Takes.TEXT);
        }
        rows.put("ZMQ_SUBSCRIBE", Takes.SUBSCRIPTION);
        rows.put("ZMQ_UNSUBSCRIBE", Takes.SUBSCRIPTION);
        return rows;
    }

    /** The library's own options, which libzmq does not have and so have no ZMQ_ name: the ceilings, counts. */
    static final Set<String> OWN_COUNTS = new HashSet<String>(Arrays.asList("maxMessageFrames", "maxSubscriptions",
            "maxSubscriptionBytes", "maxPeers", "maxResolvedAddresses", "outgoingMaxBytes", "incomingMaxBytes"));

    /**
     * The row of {@code name}, refusing a name the table does not have, a
     * refused row (with the library's own words) and a row of the other
     * scope.
     */
    static ZmqOption verdict(String name, ZmqOption.Scope wanted) {
        Values.text("name", name);
        ZmqOption row = Zmq.option(name);
        if (row == null) {
            throw ZmqException.invalid(name + " is not an option this library records; Zmq.OPTIONS is the whole "
                    + "table, and libzmq's read-only options are not in it because they are not set");
        }
        if (!row.honoured()) {
            // The library's own answer, which names the option and the reason;
            // the table's words where it should give none.
            long scratch = Native.socketOptionsNew();
            try {
                Native.socketOptionsSet(scratch, name, 1);
            } finally {
                Native.release(Kind.SOCKET_OPTIONS, scratch);
            }
            throw ZmqException.invalid(name + ": " + row.refusal());
        }
        // ZMQ_LINGER is the one honoured row whose scope in libzmq is the
        // socket and whose home here is the context: the close budget spans a
        // context's shutdown, which is what it bounds.
        ZmqOption.Scope scope = name.equals("ZMQ_LINGER") ? ZmqOption.Scope.CONTEXT : row.scope();
        if (scope != wanted) {
            throw ZmqException.invalid(scope == ZmqOption.Scope.CONTEXT
                    ? name + " is a context option here; set it on ContextOptions and pass that to the Context"
                    : name + " is a socket option; set it on SocketOptions and pass that to the socket's constructor");
        }
        return row;
    }

    /** The refusal of a value the row {@code name} does not take, saying what it takes. */
    static ZmqException wrongValue(String name, Takes takes) {
        return ZmqException.invalid(name + " takes " + words(takes));
    }

    /** What a row of {@code takes} takes, in words. */
    static String words(Takes takes) {
        switch (takes) {
            case COUNT:
                return "a non-negative whole number: set(name, long)";
            case COUNT_NONE:
                return "a non-negative whole number, or setNone(name) for -1";
            case MILLIS_NONE_NEGATIVE:
                return "a finite, non-negative duration: set(name, duration, unit), or setNone(name) for libzmq's -1";
            case MILLIS_NONE_ZERO:
                return "a finite, non-negative duration: set(name, duration, unit), or setNone(name) for libzmq's 0";
            case SECONDS:
                return "whole seconds: set(name, duration, unit), or setNone(name) for -1";
            case SWITCH:
                return "true or false, -1, 0 or 1, or setNone(name) for -1 (the operating system's default)";
            case FLAG:
                return "true or false";
            case OCTETS:
                return "bytes";
            case TEXT:
                return "a string";
            default:
                return "a prefix, bytes or a string";
        }
    }

    /** A duration in whole milliseconds of {@code unit}, refusing a negative one with libzmq's EINVAL. */
    static long millis(String name, long duration, TimeUnit unit) {
        if (unit == null) {
            throw new NullPointerException("unit");
        }
        if (duration < 0) {
            throw ZmqException.invalid(name + " takes a finite, non-negative duration, not " + duration);
        }
        return unit.toMillis(duration);
    }
}
