package net.doodleshnookie.weida.nng;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import net.doodleshnookie.weida.core.Wait;

/**
 * A context owning a reactor, the {@code inproc://} namespace and the socket
 * ceiling, which NNG keeps process-global: every socket is made on one. The
 * reactor is the library's: no Java thread drives it. It shuts down in the
 * background once the context and every socket, context and operation made
 * from it are gone, so closing the context first is fine.
 *
 * <p>{@link #maxSockets()} is how many sockets the context admits at once,
 * {@link #workerThreads()} the reactor's threads and
 * {@link #closeBudgetMillis()} how long {@link #shutdownAsync()} waits for
 * the open sockets (finite by default, where {@code nng_close} waits for its
 * own drain).
 */
public final class Context implements AutoCloseable {
    /** The C context. */
    static final class Core extends NngHandle {
        Core(long ptr) {
            super(Kind.CONTEXT, ptr);
        }
    }

    private final Core core;
    private final long maxSockets;
    private final long workerThreads;
    private final long closeBudgetUs;
    private boolean shut;
    private CompletableFuture<Long> shutdown;

    /** A context with the library's defaults. */
    public Context() {
        this(-1, -1, -1);
    }

    private Context(long maxSockets, long workerThreads, long closeBudgetMs) {
        this.core = new Core(Native.contextNew(maxSockets, workerThreads, closeBudgetMs));
        long c = core.lease();
        try {
            this.maxSockets = Native.contextMaxSockets(c);
            this.workerThreads = Native.contextWorkerThreads(c);
            this.closeBudgetUs = Native.contextCloseBudgetUs(c);
        } finally {
            core.unlease();
        }
    }

    /** A context to configure: what is left out is the library's default. */
    public static Builder builder() {
        return new Builder();
    }

    /** {@link #Context()}, named for a reader who wants to see which of NNG's contexts is in use. */
    public static Context owned() {
        return new Context();
    }

    /**
     * Always throws kind {@code "ESTATE"}: libweida_nng owns its reactor and
     * has no constructor that joins an ambient one. Kept so that a caller who
     * tried it learns why.
     */
    public static Context current() {
        throw NngException.of(NngException.Code.STATE, "there is no ambient reactor: a Context owns its own");
    }

    /**
     * Always throws kind {@code "ENOTSUP"}: a second context on
     * {@code other}'s reactor, with its own {@code inproc://} namespace and
     * ceiling, is a constructor the C ABI does not have (one reactor per
     * context).
     */
    public static Context sharing(Context other) {
        throw NngException.of(NngException.Code.NOTSUP,
                "libweida_nng has no constructor that shares another context's reactor: a Context owns its own");
    }

    /** How many sockets this context may hold at once. */
    public long maxSockets() {
        return maxSockets;
    }

    /** The reactor's worker threads. */
    public long workerThreads() {
        return workerThreads;
    }

    /** How long {@link #shutdownAsync()} waits, in milliseconds. */
    public long closeBudgetMillis() {
        return closeBudgetUs / 1000;
    }

    /** The longest {@code inproc://} name this context takes, in bytes. */
    public long maxInprocNameBytes() {
        long c = core.lease();
        try {
            return Native.contextMaxInprocNameBytes(c);
        } finally {
            core.unlease();
        }
    }

    /** Sockets currently open on this context. Kind {@code "Closed"} once closed or shut down. */
    public long socketCount() {
        long c = core.lease();
        try {
            return Native.contextSocketCount(c);
        } finally {
            core.unlease();
        }
    }

    /** Whether the shutdown has begun. Kind {@code "Closed"} once closed. */
    public boolean isClosed() {
        synchronized (this) {
            if (shut) {
                return true;
            }
        }
        long c = core.lease();
        try {
            return Native.contextIsClosed(c);
        } finally {
            core.unlease();
        }
    }

    /**
     * The C context under a lease, for a socket to be made on; pair with
     * {@link #unlease()}. Kind {@code "ECLOSED"} once shut down, kind
     * {@code "Closed"} once closed.
     */
    long lease() {
        synchronized (this) {
            if (shut) {
                throw NngException.of(NngException.Code.OBJECT_CLOSED, "this context has been shut down");
            }
        }
        return core.lease();
    }

    void unlease() {
        core.unlease();
    }

    /**
     * Admits no further socket, then waits at most {@link #closeBudgetMillis()}
     * for the open ones to be closed, and completes with how many were still
     * open when it ran out: a number to log or retry against, not a failure.
     * The shutdown consumes the context: a socket made before it stays an
     * object, one made afterwards is refused with kind {@code "ECLOSED"}. A
     * second call answers the first one's number, kind {@code "Closed"} while
     * the first is still waiting.
     */
    public CompletableFuture<Long> shutdownAsync() {
        synchronized (this) {
            if (shutdown != null) {
                if (shutdown.isDone() && !shutdown.isCompletedExceptionally()) {
                    return CompletableFuture.completedFuture(shutdown.join());
                }
                return failed(NngException.of(NngException.Code.CLOSED, "the context is shutting down"));
            }
            final long ptr;
            try {
                ptr = core.spend();
            } catch (NngException closed) {
                return failed(closed);
            }
            shut = true;
            shutdown = Wait.onOp(Native.LIBRARY, null, Kind.CONTEXT_SHUTDOWN_OP, new Wait.OpAttempt() {
                @Override
                protected long start() {
                    return Native.contextShutdown(ptr);
                }

                @Override
                protected Object attempt(long op) {
                    long outstanding = Native.contextShutdownOpWait(op);
                    return outstanding < 0 ? Wait.AGAIN : Long.valueOf(outstanding);
                }
            });
            return shutdown;
        }
    }

    private static CompletableFuture<Long> failed(NngException reason) {
        CompletableFuture<Long> failed = new CompletableFuture<Long>();
        failed.completeExceptionally(reason);
        return failed;
    }

    /** {@link #shutdownAsync}, waiting up to {@code timeout}. */
    public long shutdown(long timeout, TimeUnit unit) throws InterruptedException {
        return Wait.get(Native.LIBRARY, shutdownAsync(), timeout, unit);
    }

    /** Releases the context: the reactor ends once nothing made from it is left. */
    @Override
    public void close() {
        core.close();
    }

    @Override
    public String toString() {
        synchronized (this) {
            if (shut) {
                return "Context(closed, maxSockets=" + maxSockets + ")";
            }
        }
        try {
            return "Context(sockets=" + socketCount() + ", maxSockets=" + maxSockets + ")";
        } catch (NngException closed) {
            return "Context(closed, maxSockets=" + maxSockets + ")";
        }
    }

    /** The builder of a {@link Context}: what is left out is the library's default. */
    public static final class Builder {
        private long maxSockets = -1;
        private long workerThreads = -1;
        private long closeBudgetMs = -1;

        private Builder() {}

        /** How many sockets the context admits at once. */
        public Builder maxSockets(long sockets) {
            this.maxSockets = Values.count("maxSockets", sockets);
            return this;
        }

        /** The reactor's worker threads; the library refuses 0 (kind {@code "EINVAL"}). */
        public Builder workerThreads(long threads) {
            this.workerThreads = Values.count("workerThreads", threads);
            return this;
        }

        /** How long a shutdown waits for the open sockets. */
        public Builder closeBudget(long duration, TimeUnit unit) {
            this.closeBudgetMs = Values.millis("closeBudget", duration, unit);
            return this;
        }

        /** The context, its reactor started. */
        public Context build() {
            return new Context(maxSockets, workerThreads, closeBudgetMs);
        }
    }
}
