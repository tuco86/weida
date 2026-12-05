package net.doodleshnookie.weida.mqtt;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import net.doodleshnookie.weida.core.Wait;

/**
 * The application's end of one connection. Every operation exists twice:
 * {@code xAsync(..)} completes when the operation finished, and
 * {@code x(.., timeout, unit)} waits for it. Cancelling a future, or a
 * timeout passing, drops the operation: a publish not yet on the wire is
 * withdrawn, and one on the wire is session state and runs to its end (the
 * caller only stops waiting). The getters never wait for an operation.
 */
public final class Client extends MqttHandle {
    /** What {@code Session Present} obliged the client to do. */
    public enum Resumption {
        /** The session's exchanges went back on the wire. */
        RESUMED,
        /** Neither side had anything. */
        FRESH,
        /** The server had no session and the client's state was discarded. */
        DISCARDED
    }

    private static final Set<Integer> DISCONNECT_CODES = disconnectCodes();

    private final Session given;
    private final Serving serving;
    private Session own;

    Client(long ptr, Session session, Serving serving) {
        super(Kind.CLIENT, ptr);
        this.given = session;
        this.serving = serving;
    }

    private static Set<Integer> disconnectCodes() {
        Set<Integer> codes = new HashSet<Integer>();
        for (Map.Entry<String, Long> constant : Mqtt.CONSTANTS.entrySet()) {
            if (constant.getKey().startsWith("WEIDA_MQTT_DISCONNECT_")) {
                codes.add(constant.getValue().intValue());
            }
        }
        return codes;
    }

    // ---- operations ----

    /**
     * Publishes {@code message}, completing with what the hop certified: QoS
     * 0 at once, QoS 1 on the PUBACK, QoS 2 on the PUBCOMP, or early on a
     * PUBREC of 0x80 or above. A spent send quota stalls this call rather
     * than being exceeded ([MQTT-4.9.0-2]); QoS 0 is never counted.
     */
    public CompletableFuture<Completion> publishAsync(final Message message) {
        Objects.requireNonNull(message, "message");
        return Wait.onOp(Native.LIBRARY, this, Kind.CLIENT_PUBLISH_OP, new Wait.OpAttempt() {
            private final int[] out = new int[2];

            @Override
            protected long start() {
                long m = message.build();
                try {
                    long c = acquire();
                    try {
                        return Native.clientPublish(c, m);
                    } finally {
                        release();
                    }
                } finally {
                    Native.release(Kind.MESSAGE, m);
                }
            }

            @Override
            protected Object attempt(long op) {
                return Native.clientPublishOpWait(op, out) == 0 ? Wait.AGAIN : Completion.of(out[0], out[1]);
            }
        });
    }

    /** {@link #publishAsync}, waiting up to {@code timeout}; a timeout drops the operation as a cancel does. */
    public Completion publish(Message message, long timeout, TimeUnit unit) throws InterruptedException {
        return Wait.get(Native.LIBRARY, publishAsync(message), timeout, unit);
    }

    /** {@link #subscribeAsync(List, long)} with no Subscription Identifier. */
    public CompletableFuture<List<Integer>> subscribeAsync(List<Subscription> subscriptions) {
        return subscribing(subscriptions, -1);
    }

    /**
     * Subscribes, completing on the SUBACK with one granted code per filter,
     * in the order the filters were sent ([MQTT-3.9.3-1]). A failure code for
     * one filter leaves the others granted, so this does not fail when one
     * filter is refused: 0, 1 and 2 are the granted maximum QoS, which may be
     * less than asked for, and 0x80 or above a failure for that filter.
     * {@code subscriptionId} (1 to 268,435,455) comes back on every delivery
     * the subscription causes.
     */
    public CompletableFuture<List<Integer>> subscribeAsync(List<Subscription> subscriptions, long subscriptionId) {
        if (subscriptionId < 0) {
            throw new IllegalArgumentException("subscriptionId must not be negative: " + subscriptionId);
        }
        return subscribing(subscriptions, subscriptionId);
    }

    /** {@link #subscribeAsync(List)}, waiting up to {@code timeout}. */
    public List<Integer> subscribe(List<Subscription> subscriptions, long timeout, TimeUnit unit)
            throws InterruptedException {
        return Wait.get(Native.LIBRARY, subscribeAsync(subscriptions), timeout, unit);
    }

    /** {@link #subscribeAsync(List, long)}, waiting up to {@code timeout}. */
    public List<Integer> subscribe(List<Subscription> subscriptions, long subscriptionId, long timeout, TimeUnit unit)
            throws InterruptedException {
        return Wait.get(Native.LIBRARY, subscribeAsync(subscriptions, subscriptionId), timeout, unit);
    }

    private CompletableFuture<List<Integer>> subscribing(List<Subscription> subscriptions, final long identifier) {
        final Subscription[] list = subscriptions.toArray(new Subscription[0]);
        for (int i = 0; i < list.length; i++) {
            Objects.requireNonNull(list[i], "subscriptions[" + i + "]");
        }
        return Wait.onOp(Native.LIBRARY, this, Kind.CLIENT_SUBSCRIBE_OP, new Wait.OpAttempt() {
            @Override
            protected long start() {
                long[] handles = new long[list.length];
                int built = 0;
                try {
                    for (; built < list.length; built++) {
                        handles[built] = list[built].build();
                    }
                    long c = acquire();
                    try {
                        return Native.clientSubscribeWith(c, handles, identifier);
                    } finally {
                        release();
                    }
                } finally {
                    for (int i = 0; i < built; i++) {
                        Native.release(Kind.SUBSCRIPTION, handles[i]);
                    }
                }
            }

            @Override
            protected Object attempt(long op) {
                int[] codes = Native.clientSubscribeOpWait(op);
                return codes == null ? Wait.AGAIN : codes(codes);
            }
        });
    }

    /**
     * Unsubscribes, completing on the UNSUBACK with one code per filter, in
     * order. 0x11 (No subscription existed) is a success: the end state asked
     * for holds either way. A count of codes that disagrees with the filters
     * fails with kind {@code "AcknowledgementLengthMismatch"} rather than being
     * zipped short.
     */
    public CompletableFuture<List<Integer>> unsubscribeAsync(List<String> filters) {
        final String[] list = filters.toArray(new String[0]);
        for (int i = 0; i < list.length; i++) {
            Values.text("filters[" + i + "]", list[i]);
        }
        return Wait.onOp(Native.LIBRARY, this, Kind.CLIENT_UNSUBSCRIBE_OP, new Wait.OpAttempt() {
            @Override
            protected long start() {
                long c = acquire();
                try {
                    return Native.clientUnsubscribe(c, list);
                } finally {
                    release();
                }
            }

            @Override
            protected Object attempt(long op) {
                int[] codes = Native.clientUnsubscribeOpWait(op);
                return codes == null ? Wait.AGAIN : codes(codes);
            }
        });
    }

    /** {@link #unsubscribeAsync}, waiting up to {@code timeout}. */
    public List<Integer> unsubscribe(List<String> filters, long timeout, TimeUnit unit) throws InterruptedException {
        return Wait.get(Native.LIBRARY, unsubscribeAsync(filters), timeout, unit);
    }

    private static List<Integer> codes(int[] codes) {
        List<Integer> out = new ArrayList<Integer>(codes.length);
        for (int code : codes) {
            out.add(code);
        }
        return Collections.unmodifiableList(out);
    }

    /** {@link #disconnectAsync(int)} with {@link Mqtt#NORMAL_DISCONNECTION}, which discards the Will. */
    public CompletableFuture<Void> disconnectAsync() {
        return disconnecting(Mqtt.NORMAL_DISCONNECTION, -1);
    }

    /**
     * Sends DISCONNECT with {@code reasonCode} and closes the connection.
     * {@link Mqtt#NORMAL_DISCONNECTION} tells the server to discard the Will
     * ([MQTT-3.14.4-3]); {@link Mqtt#DISCONNECT_WITH_WILL_MESSAGE} asks for it
     * anyway. A byte that is not a DISCONNECT code is refused here.
     */
    public CompletableFuture<Void> disconnectAsync(int reasonCode) {
        return disconnecting(reasonCode, -1);
    }

    /**
     * {@link #disconnectAsync(int)}, revising the Session Expiry Interval at
     * close (3.14.2.2.2); 0 is what a client that is finished should say.
     */
    public CompletableFuture<Void> disconnectAsync(int reasonCode, long sessionExpiry, TimeUnit unit) {
        return disconnecting(reasonCode, Values.millis("sessionExpiry", sessionExpiry, unit));
    }

    /** {@link #disconnectAsync()}, waiting up to {@code timeout}. */
    public void disconnect(long timeout, TimeUnit unit) throws InterruptedException {
        Wait.get(Native.LIBRARY, disconnectAsync(), timeout, unit);
    }

    /** {@link #disconnectAsync(int)}, waiting up to {@code timeout}. */
    public void disconnect(int reasonCode, long timeout, TimeUnit unit) throws InterruptedException {
        Wait.get(Native.LIBRARY, disconnectAsync(reasonCode), timeout, unit);
    }

    /** {@link #disconnectAsync(int, long, TimeUnit)}, waiting up to {@code timeout}. */
    public void disconnect(int reasonCode, long sessionExpiry, TimeUnit expiryUnit, long timeout, TimeUnit unit)
            throws InterruptedException {
        Wait.get(Native.LIBRARY, disconnectAsync(reasonCode, sessionExpiry, expiryUnit), timeout, unit);
    }

    private CompletableFuture<Void> disconnecting(final int reasonCode, final long sessionExpiryMs) {
        if (!DISCONNECT_CODES.contains(reasonCode)) {
            throw new IllegalArgumentException(
                    String.format("0x%02X is not a DISCONNECT reason code (3.14.2.1)", reasonCode));
        }
        return Wait.onOp(Native.LIBRARY, this, Kind.CLIENT_DISCONNECT_OP, new Wait.OpAttempt() {
            @Override
            protected long start() {
                long c = acquire();
                try {
                    return Native.clientDisconnectWith(c, reasonCode, sessionExpiryMs);
                } finally {
                    release();
                }
            }

            @Override
            protected Object attempt(long op) {
                return Native.clientDisconnectOpWait(op) == 0 ? Wait.AGAIN : null;
            }
        });
    }

    /** Sends PINGREQ now, whatever the keep-alive timer thinks; completes on the PINGRESP. */
    public CompletableFuture<Void> pingAsync() {
        return Wait.onOp(Native.LIBRARY, this, Kind.CLIENT_PING_OP, new Wait.OpAttempt() {
            @Override
            protected long start() {
                long c = acquire();
                try {
                    return Native.clientPing(c);
                } finally {
                    release();
                }
            }

            @Override
            protected Object attempt(long op) {
                return Native.clientPingOpWait(op) == 0 ? Wait.AGAIN : null;
            }
        });
    }

    /** {@link #pingAsync}, waiting up to {@code timeout}. */
    public void ping(long timeout, TimeUnit unit) throws InterruptedException {
        Wait.get(Native.LIBRARY, pingAsync(), timeout, unit);
    }

    /**
     * Re-authenticates on the live connection ([MQTT-4.12.1-1]), asking the
     * {@link Authenticator} the connection was made with; its failure is the
     * cause of this one's. Fails with kind {@code "Configuration"} where the
     * connection named no authentication method.
     */
    public CompletableFuture<Void> reauthenticateAsync() {
        if (serving != null) {
            serving.reset();
        }
        return Wait.onOp(Native.LIBRARY, this, Kind.CLIENT_REAUTHENTICATE_OP, new Wait.OpAttempt() {
            @Override
            protected long start() {
                long c = acquire();
                try {
                    return Native.clientReauthenticate(c);
                } finally {
                    release();
                }
            }

            @Override
            protected Object attempt(long op) {
                try {
                    return Native.clientReauthenticateOpWait(op) == 0 ? Wait.AGAIN : null;
                } catch (MqttException e) {
                    throw serving != null ? serving.chained(e) : e;
                }
            }
        });
    }

    /** {@link #reauthenticateAsync}, waiting up to {@code timeout}. */
    public void reauthenticate(long timeout, TimeUnit unit) throws InterruptedException {
        Wait.get(Native.LIBRARY, reauthenticateAsync(), timeout, unit);
    }

    // ---- getters ----

    /** The Client Identifier in force: the one sent, or the one the server assigned to an empty one ([MQTT-3.1.3-6]). */
    public String clientId() {
        long c = acquire();
        try {
            return Native.clientClientId(c);
        } finally {
            release();
        }
    }

    /** {@code Session Present} from CONNACK. */
    public boolean sessionPresent() {
        long c = acquire();
        try {
            return Native.clientSessionPresent(c);
        } finally {
            release();
        }
    }

    /** What {@code Session Present} obliged the client to do. */
    public Resumption resumption() {
        long c = acquire();
        try {
            int value = Native.clientResumption(c);
            for (Resumption resumption : Resumption.values()) {
                if (Mqtt.constant("WEIDA_MQTT_RESUMPTION_" + resumption.name()) == value) {
                    return resumption;
                }
            }
            throw new IllegalStateException("libweida_mqtt reported the resumption " + value
                    + ", which this package does not know");
        } finally {
            release();
        }
    }

    /**
     * Whether the transport is encrypted (a {@link Tls} was given): the User
     * Name, the Password and the Authentication Data travel in the CONNECT,
     * and this is what protected them.
     */
    public boolean isEncrypted() {
        long c = acquire();
        try {
            return Native.clientIsEncrypted(c);
        } finally {
            release();
        }
    }

    /**
     * The Keep Alive in force in milliseconds: the client's, or the server's
     * Server Keep Alive where it sent one ([MQTT-3.2.2-21]); empty when the
     * mechanism is off.
     */
    public OptionalLong keepAliveMillis() {
        long c = acquire();
        try {
            long us = Native.clientKeepAliveUs(c);
            return us < 0 ? OptionalLong.empty() : OptionalLong.of(us / 1000);
        } finally {
            release();
        }
    }

    /** Response Information from CONNACK, where the server offered one; otherwise {@code null}. */
    public String responseInformation() {
        long c = acquire();
        try {
            return Native.clientResponseInformation(c);
        } finally {
            release();
        }
    }

    /** {@link #responseTopic(String)} with no suffix. */
    public String responseTopic() {
        return responseTopic("");
    }

    /**
     * A Response Topic under the namespace the server offered, or
     * {@code null} where it offered none: without Response Information there
     * is no protocol-level way to learn which topics this client may reply
     * on, and inventing one would be inventing a namespace the server never
     * granted.
     */
    public String responseTopic(String suffix) {
        Values.text("suffix", suffix);
        long c = acquire();
        try {
            return Native.clientResponseTopic(c, suffix);
        } finally {
            release();
        }
    }

    /** Everything the server declared in CONNACK, with the protocol's defaults applied. */
    public ServerLimits server() {
        long c = acquire();
        try {
            return Native.clientServerLimits(c);
        } finally {
            release();
        }
    }

    /**
     * The Session this connection runs on: the one given to
     * {@link Context#connectSessionAsync}, or for a plain connect the
     * connection's own (a handle sharing its state, which a later
     * {@code connectSessionAsync} resumes), the same object on every read.
     */
    public Session session() {
        if (given != null) {
            return given;
        }
        synchronized (this) {
            if (own == null) {
                long c = acquire();
                try {
                    own = new Session(Native.clientSession(c));
                } finally {
                    release();
                }
            }
            return own;
        }
    }

    /** The client's mirror of what it is subscribed to, as {@link Session#subscriptions()}. */
    public List<SubscriptionRecord> subscriptions() {
        long c = acquire();
        try {
            return Collections.unmodifiableList(Arrays.asList(Native.clientSubscriptions(c)));
        } finally {
            release();
        }
    }

    /**
     * Releases the client and its authentication queue now; pending
     * operations end with kind {@code "Closed"}. Say goodbye with
     * {@link #disconnectAsync()} first. A session the client handed out stays
     * the caller's to close.
     */
    @Override
    public void close() {
        super.close();
        if (serving != null) {
            serving.close();
        }
    }

    @Override
    public String toString() {
        try {
            return "Client(clientId=" + clientId() + ")";
        } catch (MqttException closed) {
            return "Client(closed)";
        }
    }
}
