package net.doodleshnookie.weida.mqtt;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

/**
 * The client half of an MQTT session, keyed by its client identifier, held
 * by the caller so that it outlives every connection made on it: given to
 * {@link Context#connectSessionAsync} again, a reconnect is a resumption,
 * and the unacknowledged QoS 1 and 2 exchanges (4.1's client-side state)
 * are retransmitted once, just after a CONNACK with Session Present 1
 * ([MQTT-4.4.0-1]). It is in memory: a process that exits loses it, and one
 * that reconnects with clean start off to a server that kept its half fails
 * with kind {@code "SessionPresentWithoutState"}.
 */
public final class Session extends MqttHandle {
    /** A session of {@code clientId} with the library's default limits. */
    public Session(String clientId) {
        this(clientId, null);
    }

    /**
     * A session of {@code clientId} starting from the limits of
     * {@code options} (the receive maximum and the queue sizes): pass the
     * options the connections will use; {@code null} for the defaults.
     */
    public Session(String clientId, ConnectOptions options) {
        super(Kind.SESSION, create(Values.text("clientId", clientId), options));
    }

    /** A handle the library made: a connection's own session. */
    Session(long ptr) {
        super(Kind.SESSION, ptr);
    }

    private static long create(String clientId, ConnectOptions options) {
        long limits = options != null ? options.buildLimits() : Native.limitsNew(NO_LIMITS);
        try {
            return Native.sessionNew(clientId, limits);
        } finally {
            Native.release(Kind.LIMITS, limits);
        }
    }

    private static final long[] NO_LIMITS = {-1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1};

    /** The Client Identifier this session is keyed by. */
    public String clientId() {
        long s = acquire();
        try {
            return Native.sessionClientId(s);
        } finally {
            release();
        }
    }

    /** Unacknowledged QoS 1 and 2 exchanges: the whole of 4.1's client-side session state. */
    public long inFlight() {
        long s = acquire();
        try {
            return Native.sessionInFlight(s);
        } finally {
            release();
        }
    }

    /** Received QoS 2 identifiers awaiting their PUBREL. */
    public long awaitingPubrel() {
        long s = acquire();
        try {
            return Native.sessionAwaitingPubrel(s);
        } finally {
            release();
        }
    }

    /** Whether there is nothing to resume. */
    public boolean isEmpty() {
        long s = acquire();
        try {
            return Native.sessionIsEmpty(s);
        } finally {
            release();
        }
    }

    /** This client's own declared Receive Maximum, a different number from {@link #sendQuota()} (3.1.2.11.3 against 3.2.2.3.3). */
    public int receiveMaximum() {
        long s = acquire();
        try {
            return Native.sessionReceiveMaximum(s);
        } finally {
            release();
        }
    }

    /**
     * How many more QoS 1 or 2 publishes may be in flight before the next one
     * stalls: the smaller of the server's Receive Maximum (this client's own
     * until a CONNACK declared one) and the library's in-flight ceiling
     * ({@link ConnectOptions.Builder#maxInflight}), minus what is outstanding.
     */
    public int sendQuota() {
        long s = acquire();
        try {
            return Native.sessionSendQuota(s);
        } finally {
            release();
        }
    }

    /** The filters this session believes it is subscribed to: a mirror of the server's state, not an authority. */
    public List<SubscriptionRecord> subscriptions() {
        long s = acquire();
        try {
            return Collections.unmodifiableList(Arrays.asList(Native.sessionSubscriptions(s)));
        } finally {
            release();
        }
    }

    /** Which of this session's filters select {@code topic}: MQTT's matcher, run locally, for a server that sends no Subscription Identifiers. */
    public List<String> matching(String topic) {
        Values.text("topic", topic);
        List<String> out = new ArrayList<String>();
        for (SubscriptionRecord record : subscriptions()) {
            if (Mqtt.matches(record.filter(), topic)) {
                out.add(record.filter());
            }
        }
        return Collections.unmodifiableList(out);
    }

    /** Throws the whole session away, as clean start does before connecting. */
    public void clear() {
        long s = acquire();
        try {
            Native.sessionClear(s);
        } finally {
            release();
        }
    }

    @Override
    public String toString() {
        return "Session()";
    }
}
