package net.doodleshnookie.weida.amqp;

import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import net.doodleshnookie.weida.core.Wait;

/**
 * One connection ({@link Amqp#connectAsync}). Every operation exists twice:
 * {@code xAsync(..)} completes once the operation finished, and
 * {@code x(.., timeout, unit)} waits for it. The reactor is the
 * connection's and the caller never sees it: it lives as long as the
 * connection or anything made from it.
 *
 * <p>{@link #close()}, the {@link AutoCloseable} one, releases this end's
 * handle now, as every handle class of the JVM packages does (mqtt's
 * {@code Client.close()}, weida's {@code Runtime.close()}): pending waits
 * end with kind {@code "HandleClosed"}, and sessions and links made from it
 * keep the connection open; the last reference closes it (R13). The AMQP
 * {@code close} with its condition is the goodbye, {@link #closeAsync()} and
 * its blocking twin {@link #close(long, TimeUnit)}: say it first.
 */
public final class Connection extends AmqpHandle {
    Connection(long ptr) {
        super(Kind.CONNECTION, ptr);
    }

    /** {@link #beginAsync(BeginOptions)} with the library's defaults. */
    public CompletableFuture<Session> beginAsync() {
        return beginAsync(BeginOptions.builder().build());
    }

    /**
     * Begins a session, completing once the answering {@code begin} has
     * arrived. A session carries the frame half of AMQP's flow control, and
     * every link on it competes for that window, so a caller that wants two
     * independent windows begins two sessions.
     */
    public CompletableFuture<Session> beginAsync(final BeginOptions options) {
        Objects.requireNonNull(options, "options");
        return Wait.onOp(Native.LIBRARY, this, Kind.CONNECTION_BEGIN_OP, new Wait.OpAttempt() {
            @Override
            protected long start() {
                long o = options.build();
                try {
                    long c = acquire();
                    try {
                        return Native.connectionBegin(c, o);
                    } finally {
                        release();
                    }
                } finally {
                    if (o != 0) {
                        Native.release(Kind.SESSION_OPTIONS, o);
                    }
                }
            }

            @Override
            protected Object attempt(long op) {
                long s = Native.beginOpWait(op);
                return s == 0 ? Wait.AGAIN : new Session(s, Connection.this);
            }
        });
    }

    /** {@link #beginAsync()}, waiting up to {@code timeout}. */
    public Session begin(long timeout, TimeUnit unit) throws InterruptedException {
        return get(beginAsync(), timeout, unit);
    }

    /** {@link #beginAsync(BeginOptions)}, waiting up to {@code timeout}. */
    public Session begin(BeginOptions options, long timeout, TimeUnit unit) throws InterruptedException {
        return get(beginAsync(options), timeout, unit);
    }

    /** {@link #closeAsync(String, String)} without an error. */
    public CompletableFuture<Void> closeAsync() {
        return closeAsync(null, null);
    }

    /**
     * Closes the connection: {@code close} is the last frame ever written,
     * and everything already handed to the driver goes out before it. A
     * {@code condition} (an {@code amqp:...} symbol, {@code null} for none)
     * and its {@code description} close with an error. Idempotent.
     */
    public CompletableFuture<Void> closeAsync(String condition, String description) {
        final String c = Values.optionalText("condition", condition);
        final String d = Values.optionalText("description", description);
        return run(Kind.CONNECTION_CLOSE_OP, new Step() {
            @Override
            long call(long ptr) {
                return Native.connectionClose(ptr, c, d);
            }

            @Override
            int poll(long op) {
                return Native.closeOpWait(op);
            }
        });
    }

    /** {@link #closeAsync()}, waiting up to {@code timeout}. */
    public void close(long timeout, TimeUnit unit) throws InterruptedException {
        get(closeAsync(), timeout, unit);
    }

    /** {@link #closeAsync(String, String)}, waiting up to {@code timeout}. */
    public void close(String condition, String description, long timeout, TimeUnit unit)
            throws InterruptedException {
        get(closeAsync(condition, description), timeout, unit);
    }

    /**
     * Completes once the connection left {@code open}, with why:
     * {@code "closed"}, {@code "closed: <condition>"} or
     * {@code "failed: <reason>"}. What an application does instead of a
     * reconnect loop this package does not have: the reason is here, and
     * redialling is the caller's.
     */
    public CompletableFuture<String> closedAsync() {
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
                long state = Native.closedOpWait(op);
                return state == 0 ? Wait.AGAIN : closedText(state);
            }
        });
    }

    /** {@link #closedAsync()}, waiting up to {@code timeout}. */
    public String closed(long timeout, TimeUnit unit) throws InterruptedException {
        return get(closedAsync(), timeout, unit);
    }

    /** Why a connection left {@code open}, as one line, and the state handle dropped. */
    private static String closedText(long state) {
        try {
            ConnectionState kind = ConnectionState.of(Native.stateKind(state));
            if (kind == ConnectionState.CLOSED) {
                ErrorCondition condition = ErrorCondition.of(Native.stateCondition(state));
                return condition == null ? "closed" : "closed: " + condition;
            }
            if (kind == ConnectionState.FAILED) {
                String failure = Native.stateFailure(state);
                return "failed: " + (failure == null ? "" : failure);
            }
            return kind.specName();
        } finally {
            Native.release(Kind.STATE, state);
        }
    }

    /**
     * What the peer said in its {@code open}: read rather than assumed,
     * because its {@link RemoteOpen#maxFrameSize()} bounds this end's frames
     * and its {@link RemoteOpen#channelMax()} decides how many sessions it
     * may begin.
     */
    public RemoteOpen remote() {
        long c = acquire();
        try {
            return RemoteOpen.take(Native.connectionRemote(c));
        } finally {
            release();
        }
    }

    /** Where the connection is. */
    public ConnectionState state() {
        long state = stateHandle();
        try {
            return ConnectionState.of(Native.stateKind(state));
        } finally {
            Native.release(Kind.STATE, state);
        }
    }

    /** Whether a session may still be begun on this connection. */
    public boolean isUsable() {
        long state = stateHandle();
        try {
            return Native.stateIsUsable(state);
        } finally {
            Native.release(Kind.STATE, state);
        }
    }

    private long stateHandle() {
        long c = acquire();
        try {
            return Native.connectionState(c);
        } finally {
            release();
        }
    }

    /** The options the connection was made with, as the library holds them. */
    public ConnectionSettings options() {
        long c = acquire();
        try {
            return ConnectionSettings.take(Native.connectionGetOptions(c));
        } finally {
            release();
        }
    }

    @Override
    public String toString() {
        return "Connection()";
    }
}
