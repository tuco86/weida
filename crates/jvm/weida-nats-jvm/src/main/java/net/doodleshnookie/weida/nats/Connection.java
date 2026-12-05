package net.doodleshnookie.weida.nats;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BiConsumer;
import net.doodleshnookie.weida.core.Wait;

/**
 * One connection to one server, made by {@link Nats#connectAsync} or
 * {@link #connectSharingAsync}; there is no public constructor, because
 * connecting reads the server's {@code INFO} and answers it. Every operation
 * exists twice: {@code xAsync(..)} completes when the operation finished,
 * and {@code x(.., timeout, unit)} waits for it (a request waits for its
 * window, which bounds it). Cancelling a future, or a timeout passing, drops
 * the operation: a request is withdrawn. The getters never wait.
 *
 * <p>No protocol behaviour lives here: subject validation,
 * {@code INFO.max_payload}, the inbox, the mandatory request window, the
 * 503-versus-timeout distinction, queue groups and every bound are the
 * library's, called and never re-derived.
 *
 * <p>{@link #closeAsync()} ends the connection (NATS has no CLOSE verb: the
 * transport ends), idempotently. {@link #close()} releases this object's
 * handle, as {@link AutoCloseable} does everywhere in weida; the connection
 * ends with its last handle (this one, and every subscription and refusals
 * reader made from it), after writing what was queued.
 */
public final class Connection extends NatsHandle {
    private final Reactor reactor;
    private final boolean holds;
    private final AtomicBoolean released = new AtomicBoolean();

    Connection(long ptr, Reactor reactor) {
        super(Kind.CONNECTION, ptr);
        this.reactor = reactor;
        this.holds = reactor.retain();
    }

    // ---- connecting ----

    /**
     * A second connection on {@code other}'s reactor: two connections over
     * one thread pool, which is what a program that talks to two clusters
     * wants. {@code options} as {@link Nats#connectAsync}'s, without
     * {@link ConnectOptions.Builder#workerThreads}, which is refused kind
     * {@code "Configuration"}; {@code null} for the defaults.
     */
    public static CompletableFuture<Connection> connectSharingAsync(Connection other, String host, int port,
            ConnectOptions options) {
        Objects.requireNonNull(other, "other");
        if (options != null && options.workerThreads().isPresent()) {
            throw Values.refused("workerThreads is not an option of a connection that shares another's reactor");
        }
        if (!other.reactor.retain()) {
            throw NatsException.of(NatsException.Code.CLOSED.errno());
        }
        return connecting(other.reactor, host, port, options);
    }

    /** {@link #connectSharingAsync}, waiting up to {@code timeout}. */
    public static Connection connectSharing(Connection other, String host, int port, ConnectOptions options,
            long timeout, TimeUnit unit) throws InterruptedException {
        return Wait.get(Native.LIBRARY, connectSharingAsync(other, host, port, options), timeout, unit);
    }

    /**
     * Always throws kind {@code "Runtime"}: libweida_nats owns its reactor and
     * has no constructor that joins an ambient one. Kept so that a caller who
     * tried it learns why; {@link #connectSharingAsync} shares a reactor.
     */
    public static Connection connectCurrent() {
        throw NatsException.of(NatsException.Code.RUNTIME,
                "there is no ambient reactor: a connection owns its own, or shares another's");
    }

    /**
     * Connects on {@code reactor}, whose reference the caller took for this
     * connect: released when the connect finished, the connection taking its
     * own. Everything is refused before anything is dialled.
     */
    static CompletableFuture<Connection> connecting(final Reactor reactor, final String host, final int port,
            ConnectOptions options) {
        final Serving serving;
        CompletableFuture<Connection> connecting;
        try {
            Values.text("host", host);
            Values.count("port", port, 65535);
            final ConnectOptions o = options != null ? options : ConnectOptions.builder().build();
            Signer signer = o.nonceSigner();
            // Served from before the connect starts, so the request is never
            // taken on the caller's thread.
            serving = signer != null ? new Serving(signer) : null;
            try {
                if (serving != null) {
                    serving.start();
                }
                connecting = Wait.onOp(Native.LIBRARY, reactor, Kind.CONNECTION_CONNECT_OP, new Wait.OpAttempt() {
                    @Override
                    protected long start() {
                        long built = o.build();
                        long tls = 0;
                        try {
                            if (o.tls() != null) {
                                tls = o.tls().build();
                            }
                            return start(built, tls);
                        } finally {
                            if (tls != 0) {
                                Native.release(Kind.TLS_CLIENT, tls);
                            }
                            Native.release(Kind.CONNECTION_OPTIONS, built);
                        }
                    }

                    private long start(long built, long tls) {
                        long context = reactor.lease();
                        try {
                            long q = serving != null ? serving.queue.lease() : 0;
                            try {
                                return Native.connectionConnect(context, host, port, built, tls, q);
                            } finally {
                                if (serving != null) {
                                    serving.queue.unlease();
                                }
                            }
                        } finally {
                            reactor.unlease();
                        }
                    }

                    @Override
                    protected Object attempt(long op) {
                        long c;
                        try {
                            c = Native.connectionConnectOpWait(op);
                        } catch (NatsException e) {
                            throw serving != null ? serving.chained(e) : e;
                        }
                        return c == 0 ? Wait.AGAIN : new Connection(c, reactor);
                    }
                });
            } catch (RuntimeException | Error e) {
                if (serving != null) {
                    serving.close();
                }
                throw e;
            }
        } catch (RuntimeException | Error e) {
            reactor.unref();
            throw e;
        }
        // The connect's own reference and its queue go when it finished: a
        // queue serves the connects it is given, one request each.
        connecting.whenComplete(new BiConsumer<Connection, Throwable>() {
            @Override
            public void accept(Connection connection, Throwable failed) {
                if (serving != null) {
                    serving.close();
                }
                reactor.unref();
            }
        });
        return connecting;
    }

    // ---- getters ----

    /** The server's {@code INFO} as it now stands. */
    public RemoteInfo info() {
        long c = acquire();
        try {
            return Native.connectionInfo(c);
        } finally {
            release();
        }
    }

    /**
     * {@code INFO.max_payload}: the largest publication this server accepts.
     * The check against it is the library's, before anything is written;
     * this is here to be read, not to be re-applied.
     */
    public long maxPayload() {
        long c = acquire();
        try {
            return Native.connectionMaxPayload(c);
        } finally {
            release();
        }
    }

    /** Whether headers were negotiated, which is what {@code HPUB} needs. */
    public boolean headersSupported() {
        long c = acquire();
        try {
            return Native.connectionHeadersSupported(c);
        } finally {
            release();
        }
    }

    /** Whether the server has said it is draining ({@code INFO.ldm}). */
    public boolean isLameDuck() {
        long c = acquire();
        try {
            return Native.connectionIsLameDuck(c);
        } finally {
            release();
        }
    }

    /** Where this connection is, now. */
    public State state() {
        long c = acquire();
        try {
            return Native.connectionState(c);
        } finally {
            release();
        }
    }

    /**
     * A reader of the refusals the server sends from now on: the
     * {@code -ERR}s that leave the connection alone (a publish or
     * subscription outside the user's permissions, a malformed subject, the
     * subscription limit). Publishing succeeds when the operation was queued,
     * and nothing more: this is where an application learns that a publish
     * was not accepted.
     */
    public Refusals refusals() {
        long c = acquire();
        try {
            return new Refusals(Native.connectionRefusals(c));
        } finally {
            release();
        }
    }

    // ---- operations ----

    /**
     * {@code PUB <subject> <#bytes>}. Completing means the operation was
     * queued for the driver and nothing more: Core NATS has no publish
     * acknowledgement. {@link #flushAsync} is how a caller learns the server
     * read it, {@link #refusals()} how it learns the server did not accept
     * it. A payload above {@link #maxPayload()} is refused before the wire,
     * kind {@code "PayloadTooLarge"} with {@link NatsException#max()} the
     * bound; a subject this client will not publish to is kind
     * {@code "InvalidSubject"}.
     */
    public CompletableFuture<Void> publishAsync(String subject, byte[] payload) {
        return publishing(Values.text("subject", subject), null, null, Objects.requireNonNull(payload, "payload"));
    }

    /** {@link #publishAsync}, waiting up to {@code timeout}. */
    public void publish(String subject, byte[] payload, long timeout, TimeUnit unit) throws InterruptedException {
        Wait.get(Native.LIBRARY, publishAsync(subject, payload), timeout, unit);
    }

    /**
     * {@code PUB} or {@code HPUB} with an optional reply subject (what makes
     * a publication a request) and header block, each {@code null} for none,
     * and a payload ({@code null} for an empty one). The headers are
     * {@code (name, value)} pairs in order: a list, which can repeat a name
     * ({@code List.of(Map.entry("Link", "a"), Map.entry("Link", "b"))}), or a
     * map's {@code entrySet()}, in the map's order. A block needs
     * {@link #headersSupported()}; that refusal is the library's, kind
     * {@code "HeadersUnsupported"}.
     */
    public CompletableFuture<Void> publishWithAsync(String subject, String replyTo,
            Iterable<? extends Map.Entry<String, String>> headers, byte[] payload) {
        return publishing(Values.text("subject", subject), Values.optionalText("replyTo", replyTo),
                headers == null ? null : Values.flat(headers), payload == null ? Values.EMPTY : payload);
    }

    /** {@link #publishWithAsync}, waiting up to {@code timeout}. */
    public void publishWith(String subject, String replyTo, Iterable<? extends Map.Entry<String, String>> headers,
            byte[] payload, long timeout, TimeUnit unit) throws InterruptedException {
        Wait.get(Native.LIBRARY, publishWithAsync(subject, replyTo, headers, payload), timeout, unit);
    }

    private CompletableFuture<Void> publishing(final String subject, final String replyTo, final String[] headers,
            final byte[] payload) {
        return Wait.onOp(Native.LIBRARY, this, Kind.CONNECTION_PUBLISH_OP, new Wait.OpAttempt() {
            @Override
            protected long start() {
                long h = headers == null ? 0 : Native.headersNew(headers);
                try {
                    long c = acquire();
                    try {
                        return Native.connectionPublish(c, subject, replyTo, h, payload);
                    } finally {
                        release();
                    }
                } finally {
                    if (h != 0) {
                        Native.release(Kind.HEADERS, h);
                    }
                }
            }

            @Override
            protected Object attempt(long op) {
                return Native.connectionPublishOpWait(op) == 0 ? Wait.AGAIN : null;
            }
        });
    }

    /** {@code SUB <subject> <sid>}: one copy of every matching publication. */
    public CompletableFuture<Subscription> subscribeAsync(String subject) {
        return subscribing(Values.text("subject", subject), null);
    }

    /** {@link #subscribeAsync}, waiting up to {@code timeout}. */
    public Subscription subscribe(String subject, long timeout, TimeUnit unit) throws InterruptedException {
        return Wait.get(Native.LIBRARY, subscribeAsync(subject), timeout, unit);
    }

    /**
     * {@code SUB <subject> <queue group> <sid>}: one copy per publication
     * between all members of the group. A queue group is not a broker queue:
     * an ordinary subscription beside one still gets its own copy.
     */
    public CompletableFuture<Subscription> subscribeWithQueueGroupAsync(String subject, String queueGroup) {
        return subscribing(Values.text("subject", subject), Values.text("queueGroup", queueGroup));
    }

    /** {@link #subscribeWithQueueGroupAsync}, waiting up to {@code timeout}. */
    public Subscription subscribeWithQueueGroup(String subject, String queueGroup, long timeout, TimeUnit unit)
            throws InterruptedException {
        return Wait.get(Native.LIBRARY, subscribeWithQueueGroupAsync(subject, queueGroup), timeout, unit);
    }

    private CompletableFuture<Subscription> subscribing(final String subject, final String queueGroup) {
        return Wait.onOp(Native.LIBRARY, this, Kind.CONNECTION_SUBSCRIBE_OP, new Wait.OpAttempt() {
            @Override
            protected long start() {
                long c = acquire();
                try {
                    return Native.connectionSubscribe(c, subject, queueGroup);
                } finally {
                    release();
                }
            }

            @Override
            protected Object attempt(long op) {
                long s = Native.connectionSubscribeOpWait(op);
                return s == 0 ? Wait.AGAIN : new Subscription(s);
            }
        });
    }

    /**
     * Publishes a request and completes with the one reply that arrives
     * within {@code window} (mandatory: a request API that can hang is the
     * failure this call exists to prevent). Three outcomes, three facts: a
     * {@link Message}; kind {@code "NoResponders"}, which arrives in one
     * round trip because nobody was subscribed then; and kind
     * {@code "RequestTimeout"}, which means somebody may well have been.
     * Cancelling withdraws the request.
     */
    public CompletableFuture<Message> requestAsync(String subject, byte[] payload, long window, TimeUnit unit) {
        final String s = Values.text("subject", subject);
        final byte[] data = Objects.requireNonNull(payload, "payload");
        final long windowMs = Values.millis("window", window, unit);
        return Wait.onOp(Native.LIBRARY, this, Kind.CONNECTION_REQUEST_OP, new Wait.OpAttempt() {
            @Override
            protected long start() {
                long c = acquire();
                try {
                    return Native.connectionRequest(c, s, data, windowMs);
                } finally {
                    release();
                }
            }

            @Override
            protected Object attempt(long op) {
                Message reply = Native.connectionRequestOpWait(op);
                return reply == null ? Wait.AGAIN : reply;
            }
        });
    }

    /**
     * {@link #requestAsync}, waiting for its outcome, which the window
     * bounds: there is no second timeout to pass. An interrupt withdraws the
     * request and is rethrown.
     */
    public Message request(String subject, byte[] payload, long window, TimeUnit unit) throws InterruptedException {
        return Wait.get(Native.LIBRARY, requestAsync(subject, payload, window, unit), Long.MAX_VALUE >> 1,
                TimeUnit.NANOSECONDS);
    }

    /**
     * Publishes a request and collects every reply that arrives within
     * {@code window}, up to {@code maxReplies} (1 to 2^61 - 1): scatter-gather.
     * It completes with what arrived when the window closed, in arrival
     * order, which may be nothing; a 503 is still kind {@code "NoResponders"}.
     */
    public CompletableFuture<List<Message>> requestManyAsync(String subject, byte[] payload, long maxReplies,
            long window, TimeUnit unit) {
        final String s = Values.text("subject", subject);
        final byte[] data = Objects.requireNonNull(payload, "payload");
        final long most = Values.count("maxReplies", maxReplies, Values.MAX_QUEUE);
        final long windowMs = Values.millis("window", window, unit);
        return Wait.onOp(Native.LIBRARY, this, Kind.CONNECTION_REQUEST_MANY_OP, new Wait.OpAttempt() {
            @Override
            protected long start() {
                long c = acquire();
                try {
                    return Native.connectionRequestMany(c, s, data, windowMs, most);
                } finally {
                    release();
                }
            }

            @Override
            protected Object attempt(long op) {
                Message[] replies = Native.connectionRequestManyOpWait(op);
                return replies == null ? Wait.AGAIN : Collections.unmodifiableList(Arrays.asList(replies));
            }
        });
    }

    /** {@link #requestManyAsync}, waiting for the window to close or the replies to be in. */
    public List<Message> requestMany(String subject, byte[] payload, long maxReplies, long window, TimeUnit unit)
            throws InterruptedException {
        return Wait.get(Native.LIBRARY, requestManyAsync(subject, payload, maxReplies, window, unit),
                Long.MAX_VALUE >> 1, TimeUnit.NANOSECONDS);
    }

    /**
     * {@code PING}, completing when the {@code PONG} comes back: the
     * protocol's only round trip, and the only way to learn that the server
     * has read everything written before it. Not a delivery confirmation.
     */
    public CompletableFuture<Void> flushAsync() {
        return Wait.onOp(Native.LIBRARY, this, Kind.CONNECTION_FLUSH_OP, new Wait.OpAttempt() {
            @Override
            protected long start() {
                long c = acquire();
                try {
                    return Native.connectionFlush(c);
                } finally {
                    release();
                }
            }

            @Override
            protected Object attempt(long op) {
                return Native.connectionFlushOpWait(op) == 0 ? Wait.AGAIN : null;
            }
        });
    }

    /** {@link #flushAsync}, waiting up to {@code timeout}. */
    public void flush(long timeout, TimeUnit unit) throws InterruptedException {
        Wait.get(Native.LIBRARY, flushAsync(), timeout, unit);
    }

    /**
     * Ends the connection, completing when the transport has ended.
     * Idempotent: closing a closed connection is not a failure, and there is
     * no CLOSE verb to be refused.
     */
    public CompletableFuture<Void> closeAsync() {
        return Wait.onOp(Native.LIBRARY, this, Kind.CONNECTION_CLOSE_OP, new Wait.OpAttempt() {
            @Override
            protected long start() {
                long c = acquire();
                try {
                    return Native.connectionClose(c);
                } finally {
                    release();
                }
            }

            @Override
            protected Object attempt(long op) {
                return Native.connectionCloseOpWait(op) == 0 ? Wait.AGAIN : null;
            }
        });
    }

    /** {@link #closeAsync}, waiting up to {@code timeout}. */
    public void close(long timeout, TimeUnit unit) throws InterruptedException {
        Wait.get(Native.LIBRARY, closeAsync(), timeout, unit);
    }

    /**
     * Waits for the server to enter Lame Duck Mode: {@code true} when the
     * notice arrived, {@code false} when the connection ended first.
     * Unbounded, and finite all the same: a connection that never drains
     * ends, and its end is the other answer. Where to redial to is
     * {@link RemoteInfo#connectUrls()}.
     */
    public CompletableFuture<Boolean> lameDuckNoticeAsync() {
        return Wait.onOp(Native.LIBRARY, this, Kind.CONNECTION_LAME_DUCK_NOTICE_OP, new Wait.OpAttempt() {
            @Override
            protected long start() {
                long c = acquire();
                try {
                    return Native.connectionLameDuckNotice(c);
                } finally {
                    release();
                }
            }

            @Override
            protected Object attempt(long op) {
                int notified = Native.connectionLameDuckNoticeOpWait(op);
                return notified < 0 ? Wait.AGAIN : Boolean.valueOf(notified == 1);
            }
        });
    }

    /** {@link #lameDuckNoticeAsync}, waiting up to {@code timeout}. */
    public boolean lameDuckNotice(long timeout, TimeUnit unit) throws InterruptedException {
        return Wait.get(Native.LIBRARY, lameDuckNoticeAsync(), timeout, unit);
    }

    /** Waits for the connection to stop being usable, and says why: the {@link State} it left to. */
    public CompletableFuture<State> closedAsync() {
        return Wait.onOp(Native.LIBRARY, this, Kind.CONNECTION_CLOSED_OP, new Wait.OpAttempt() {
            @Override
            protected long start() {
                long c = acquire();
                try {
                    return Native.connectionClosed(c);
                } finally {
                    release();
                }
            }

            @Override
            protected Object attempt(long op) {
                State state = Native.connectionClosedOpWait(op);
                return state == null ? Wait.AGAIN : state;
            }
        });
    }

    /** {@link #closedAsync}, waiting up to {@code timeout}. */
    public State closed(long timeout, TimeUnit unit) throws InterruptedException {
        return Wait.get(Native.LIBRARY, closedAsync(), timeout, unit);
    }

    /**
     * Releases this object's handle now; its pending operations end with
     * kind {@code "Closed"}, and a call after it throws that without calling
     * C. The connection itself ends with its last handle, after writing what
     * was queued; {@link #closeAsync()} ends it now.
     */
    @Override
    public void close() {
        super.close();
        if (released.compareAndSet(false, true) && holds) {
            reactor.unref();
        }
    }

    @Override
    public String toString() {
        try {
            State state = state();
            return "Connection(" + (state.kind() == State.Kind.FAILED ? "failed: " + state.why()
                    : state.kind().name().toLowerCase(java.util.Locale.ROOT)) + ", maxPayload=" + maxPayload() + ")";
        } catch (NatsException closed) {
            return "Connection(released)";
        }
    }
}
