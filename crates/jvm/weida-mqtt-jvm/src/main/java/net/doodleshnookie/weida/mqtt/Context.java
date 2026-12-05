package net.doodleshnookie.weida.mqtt;

import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.BiConsumer;
import net.doodleshnookie.weida.core.Wait;

/**
 * A context owning a reactor of its worker threads (one per core by
 * default), on which every connection made from it runs. The reactor is the
 * library's: no Java thread drives it. It shuts down in the background once
 * the context and every client, events and operation made from it are gone,
 * so closing the context first is fine; closing it ends a connect still
 * waiting with kind {@code "Closed"}.
 */
public final class Context implements AutoCloseable {
    /** The C context, which {@link #sharing} hands to a second {@link Context}. */
    static final class Core extends MqttHandle {
        Core(long ptr) {
            super(Kind.CONTEXT, ptr);
        }
    }

    private final Core core;

    /** A context with one worker thread per core. */
    public Context() {
        this(Runtime.getRuntime().availableProcessors());
    }

    /** A context with {@code workerThreads} worker threads, at least one. */
    public Context(int workerThreads) {
        if (workerThreads < 1) {
            throw new IllegalArgumentException("workerThreads is at least 1, not " + workerThreads);
        }
        this.core = new Core(Native.contextOwned(workerThreads));
    }

    private Context(Core core) {
        this.core = core;
    }

    /** {@link #Context(int)}, named. */
    public static Context owned(int workerThreads) {
        return new Context(workerThreads);
    }

    /**
     * Always throws kind {@code "Runtime"}: libweida_mqtt owns its reactor
     * and has no constructor that joins an ambient one. Kept so that a caller
     * who tried it learns why.
     */
    public static Context current() {
        throw MqttException.of(MqttException.Code.RUNTIME, "there is no ambient reactor: a Context owns its own");
    }

    /** A second context on {@code other}'s reactor: the same C context, so closing either closes it. */
    public static Context sharing(Context other) {
        return new Context(Objects.requireNonNull(other, "other").core);
    }

    /** {@link #connectAsync(String, ConnectOptions, Authenticator)} with the default options and no authenticator. */
    public CompletableFuture<Connection> connectAsync(String address) {
        return connectAsync(address, null, null);
    }

    /** {@link #connectAsync(String, ConnectOptions, Authenticator)} with no authenticator. */
    public CompletableFuture<Connection> connectAsync(String address, ConnectOptions options) {
        return connectAsync(address, options, null);
    }

    /**
     * Connects to {@code address} ({@code host:port} or {@code [v6]:port})
     * and completes on the CONNACK with the connection's {@link Client} and
     * {@link Events}. The session is created here and dies with the client
     * (it is {@link Client#session()}, which {@link #connectSessionAsync}
     * resumes). {@code options} {@code null} are the defaults;
     * {@code authenticator} answers the server's AUTH rounds when the options
     * name an authentication method, {@code null} for none. Cancelling the
     * future aborts the connect.
     */
    public CompletableFuture<Connection> connectAsync(String address, ConnectOptions options,
            Authenticator authenticator) {
        return connecting(address, null, options, authenticator);
    }

    /** {@link #connectSessionAsync(String, Session, ConnectOptions, Authenticator)} with no authenticator. */
    public CompletableFuture<Connection> connectSessionAsync(String address, Session session,
            ConnectOptions options) {
        return connectSessionAsync(address, session, options, null);
    }

    /**
     * Connects on a {@link Session} the caller holds, which is what makes a
     * later reconnect a resumption: the unacknowledged QoS 1 and 2 exchanges
     * are the session's, so they survive the connection and are retransmitted
     * on the next one, once, just after a CONNACK with Session Present 1
     * ([MQTT-4.4.0-1]). There is no retry timer.
     */
    public CompletableFuture<Connection> connectSessionAsync(String address, Session session,
            ConnectOptions options, Authenticator authenticator) {
        return connecting(address, Objects.requireNonNull(session, "session"), options, authenticator);
    }

    /** {@link #connectAsync(String, ConnectOptions)}, waiting up to {@code timeout}. */
    public Connection connect(String address, ConnectOptions options, long timeout, TimeUnit unit)
            throws InterruptedException {
        return Wait.get(Native.LIBRARY, connectAsync(address, options), timeout, unit);
    }

    /** {@link #connectAsync(String, ConnectOptions, Authenticator)}, waiting up to {@code timeout}. */
    public Connection connect(String address, ConnectOptions options, Authenticator authenticator, long timeout,
            TimeUnit unit) throws InterruptedException {
        return Wait.get(Native.LIBRARY, connectAsync(address, options, authenticator), timeout, unit);
    }

    /** {@link #connectSessionAsync(String, Session, ConnectOptions)}, waiting up to {@code timeout}. */
    public Connection connectSession(String address, Session session, ConnectOptions options, long timeout,
            TimeUnit unit) throws InterruptedException {
        return Wait.get(Native.LIBRARY, connectSessionAsync(address, session, options), timeout, unit);
    }

    /** {@link #connectSessionAsync(String, Session, ConnectOptions, Authenticator)}, waiting up to {@code timeout}. */
    public Connection connectSession(String address, Session session, ConnectOptions options,
            Authenticator authenticator, long timeout, TimeUnit unit) throws InterruptedException {
        return Wait.get(Native.LIBRARY, connectSessionAsync(address, session, options, authenticator), timeout, unit);
    }

    private CompletableFuture<Connection> connecting(final String address, final Session session,
            ConnectOptions options, Authenticator authenticator) {
        Values.text("address", address);
        final ConnectOptions o = options != null ? options : ConnectOptions.builder().build();
        // Served from before the connect starts, so the first request is
        // never taken on the caller's thread.
        final Serving serving = authenticator != null ? new Serving(authenticator) : null;
        CompletableFuture<Connection> connecting;
        try {
            if (serving != null) {
                serving.start();
            }
            connecting = Wait.onOp(Native.LIBRARY, core, Kind.CLIENT_CONNECT_OP, new Wait.OpAttempt() {
                private final long[] out = new long[2];

                @Override
                protected long start() {
                    long built = o.build();
                    try {
                        return start(built);
                    } finally {
                        Native.release(Kind.CONNECT_OPTIONS, built);
                    }
                }

                private long start(long built) {
                    long context = core.lease();
                    try {
                        long s = session != null ? session.lease() : 0;
                        try {
                            long q = serving != null ? serving.queue.lease() : 0;
                            try {
                                return Native.clientConnectFull(context, address, built, s, q);
                            } finally {
                                if (serving != null) {
                                    serving.queue.unlease();
                                }
                            }
                        } finally {
                            if (session != null) {
                                session.unlease();
                            }
                        }
                    } finally {
                        core.unlease();
                    }
                }

                @Override
                protected Object attempt(long op) {
                    int done;
                    try {
                        done = Native.clientConnectOpWait(op, out);
                    } catch (MqttException e) {
                        throw serving != null ? serving.chained(e) : e;
                    }
                    if (done == 0) {
                        return Wait.AGAIN;
                    }
                    return new Connection(new Client(out[0], session, serving), new Events(out[1]));
                }

                @Override
                protected void unclaimed(Object result, Throwable error) {
                    if (result instanceof Connection) {
                        ((Connection) result).close();
                    }
                }
            });
        } catch (RuntimeException | Error e) {
            if (serving != null) {
                serving.close();
            }
            throw e;
        }
        if (serving != null) {
            // A connect that failed or was cancelled takes its queue along.
            connecting.whenComplete(new BiConsumer<Connection, Throwable>() {
                @Override
                public void accept(Connection connection, Throwable failed) {
                    if (failed != null) {
                        serving.close();
                    }
                }
            });
        }
        return connecting;
    }

    /** Releases the context: the reactor ends once nothing made from it is left. */
    @Override
    public void close() {
        core.close();
    }

    @Override
    public String toString() {
        return "Context()";
    }
}
