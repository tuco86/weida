package net.doodleshnookie.weida.zmq;

import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import net.doodleshnookie.weida.core.Wait;

/**
 * A context that owns its reactor: the {@code inproc://} namespace, the
 * socket ceiling ({@code ZMQ_MAX_SOCKETS}) and the threads every socket made
 * on it runs on (the worker threads, in place of {@code ZMQ_IO_THREADS}). No
 * Java thread drives it. Its close budget is {@code ZMQ_LINGER}, <b>finite
 * by default</b> ({@link Zmq#DEFAULT_CLOSE_BUDGET_MS}) where libzmq's is
 * infinite. Every value is refused where it is given: a ceiling of 0 is
 * libzmq's EINVAL, not a context that holds no socket.
 *
 * <p>The reactor shuts down in the background once the context and every
 * socket, monitor and operation made from it are released, so closing the
 * context first is fine. Of decision 0013's three constructors,
 * {@link #owned()} is this one, {@link #current()} has no counterpart in a
 * Java process, and {@link #sharing(Context)} makes a context of its own (the
 * C ABI has no constructor that shares a reactor).
 */
public final class Context extends ZmqHandle {
    /** A context of the defaults: one worker thread, 1023 sockets, a close budget of one second. */
    public Context() {
        this(-1, -1, -1);
    }

    private Context(long maxSockets, long workerThreads, long closeBudgetMs) {
        super(Kind.CONTEXT, Native.contextOwned(maxSockets, workerThreads, closeBudgetMs));
    }

    /** The settings of a context, the ones named here winning over {@link Builder#options}'s. */
    public static Builder builder() {
        return new Builder();
    }

    /** The same as {@link #Context()}, named for a reader who wants to see which of the three constructors is in use. */
    public static Context owned() {
        return new Context();
    }

    /**
     * Always throws kind {@code "EMTHREAD"}: a context on the ambient reactor
     * of a Rust host, which a Java process does not have. Kept so that a
     * caller who tried it learns why.
     */
    public static Context current() {
        throw ZmqException.failure(ZmqException.Code.EMTHREAD, "EMTHREAD",
                "there is no ambient reactor in a Java process; a Context owns its own "
                        + "(use new Context() or Context.sharing(other))");
    }

    /**
     * A second context with its own {@code inproc://} namespace and its own
     * socket ceiling, isolating two subsystems from each other's
     * {@code inproc://} names. It runs on a reactor of its own with
     * {@code other}'s worker threads: the C ABI has no constructor that shares
     * a reactor ({@link Builder#sharing} for one with more settings).
     */
    public static Context sharing(Context other) {
        return builder().sharing(other).build();
    }

    /** {@code ZMQ_MAX_SOCKETS}: how many sockets this context may hold at once. */
    public long maxSockets() {
        long ptr = lease();
        try {
            return Native.contextMaxSockets(ptr);
        } finally {
            unlease();
        }
    }

    /** The reactor's worker threads, which replace {@code ZMQ_IO_THREADS}. */
    public long workerThreads() {
        long ptr = lease();
        try {
            return Native.contextWorkerThreads(ptr);
        } finally {
            unlease();
        }
    }

    /** {@code ZMQ_LINGER} as a finite budget, in milliseconds. */
    public long closeBudgetMillis() {
        long ptr = lease();
        try {
            return Native.contextCloseBudgetMs(ptr);
        } finally {
            unlease();
        }
    }

    /** Sockets currently open on this context: made and not yet released. */
    public long socketCount() {
        long ptr = lease();
        try {
            return Native.contextSocketCount(ptr);
        } finally {
            unlease();
        }
    }

    /** Whether {@code shutdown} has begun. */
    public boolean isTerminated() {
        long ptr = lease();
        try {
            return Native.contextIsTerminated(ptr);
        } finally {
            unlease();
        }
    }

    /**
     * {@code zmq_ctx_term}, with a bound: admits no further socket (kind
     * {@code "ETERM"}), then waits at most the close budget for the open ones
     * to be released, and completes with how many were still open: a number
     * to log or retry against, not a failure. May be called again, to count
     * again, and the context stays readable: the shutdown runs on a clone of
     * the handle, which the C call consumes. Cancelling the future stops
     * waiting; the context stays terminated.
     */
    public CompletableFuture<Long> shutdownAsync() {
        final long clone;
        long ptr;
        try {
            ptr = lease();
        } catch (ZmqException e) {
            return Busy.failed(e);
        }
        try {
            clone = Native.contextClone(ptr);
        } catch (ZmqException e) {
            return Busy.failed(e);
        } finally {
            unlease();
        }
        return Wait.onOp(Native.LIBRARY, this, Kind.CONTEXT_SHUTDOWN_OP, new Wait.OpAttempt() {
            @Override
            protected long start() {
                return Native.contextShutdown(clone);
            }

            @Override
            protected Object attempt(long op) {
                long outstanding = Native.contextShutdownOpWait(op);
                if (outstanding < 0) {
                    return Wait.AGAIN;
                }
                return outstanding;
            }
        });
    }

    /** {@link #shutdownAsync()}, waiting up to {@code timeout}. */
    public long shutdown(long timeout, TimeUnit unit) throws InterruptedException {
        return Values.await(Values.nanos(timeout, unit), shutdownAsync());
    }

    @Override
    public String toString() {
        try {
            return "Context(sockets=" + socketCount() + ", maxSockets=" + maxSockets()
                    + (isTerminated() ? ", terminated" : "") + ")";
        } catch (ZmqException closed) {
            return "Context(closed)";
        }
    }

    /**
     * The settings of a context: {@link #options} first (a
     * {@link ContextOptions}, libzmq's names), the values named here over
     * them (the one written at the call site wins). Each value is refused
     * where it is given: a negative one with an
     * {@link IllegalArgumentException}, one the library refuses (a ceiling or
     * worker count of 0) with libzmq's EINVAL at {@link #build()}.
     */
    public static final class Builder {
        private ContextOptions options;
        private long maxSockets = -1;
        private long workerThreads = -1;
        private long closeBudgetMs = -1;

        Builder() {}

        public Builder options(ContextOptions options) {
            this.options = Objects.requireNonNull(options, "options");
            return this;
        }

        /** {@code ZMQ_MAX_SOCKETS}. */
        public Builder maxSockets(long maxSockets) {
            if (maxSockets < 0) {
                throw new IllegalArgumentException("maxSockets must not be negative: " + maxSockets);
            }
            this.maxSockets = maxSockets;
            return this;
        }

        /** The reactor's worker threads, in place of {@code ZMQ_IO_THREADS}. */
        public Builder workerThreads(long workerThreads) {
            if (workerThreads < 0) {
                throw new IllegalArgumentException("workerThreads must not be negative: " + workerThreads);
            }
            this.workerThreads = workerThreads;
            return this;
        }

        /** {@code ZMQ_LINGER}, in whole milliseconds of {@code unit}. */
        public Builder closeBudget(long duration, TimeUnit unit) {
            this.closeBudgetMs = net.doodleshnookie.weida.core.Args.millis("closeBudget", duration, unit);
            return this;
        }

        /** The worker threads of {@code other}, as {@link Context#sharing(Context)} takes them. */
        public Builder sharing(Context other) {
            return workerThreads(Objects.requireNonNull(other, "other").workerThreads());
        }

        /** The context. */
        public Context build() {
            long sockets = maxSockets;
            long budget = closeBudgetMs;
            if (options != null) {
                if (sockets < 0) {
                    sockets = options.maxSockets().orElse(-1);
                }
                if (budget < 0) {
                    budget = options.closeBudgetMillis().orElse(-1);
                }
            }
            return new Context(sockets, workerThreads, budget);
        }
    }
}
