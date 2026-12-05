package net.doodleshnookie.weida.http;

import java.util.Objects;

/**
 * A context owning a reactor of its worker threads (one per core by
 * default), on which every client and server made from it runs. The reactor
 * is the library's: no Java thread drives it. It shuts down in the
 * background once the context and every client, server and operation made
 * from it are gone, so closing the context first is fine. A {@link Client}
 * or {@link Server} made without one runs on a reactor of its own; pass one
 * to several to share it.
 */
public final class Context implements AutoCloseable {
    /** The C context, which {@link #sharing} hands to a second {@link Context}. */
    static final class Core extends HttpHandle {
        Core(long ptr) {
            super(Kind.CONTEXT, ptr);
        }
    }

    final Core core;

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
     * Always throws kind {@code "Runtime"}: libweida_http owns its reactor
     * and has no constructor that joins an ambient one. Kept so that a caller
     * who tried it learns why.
     */
    public static Context current() {
        throw HttpException.of(HttpException.Code.RUNTIME, "there is no ambient reactor: a Context owns its own");
    }

    /** A second context on {@code other}'s reactor: the same C context, so closing either closes it. */
    public static Context sharing(Context other) {
        return new Context(Objects.requireNonNull(other, "other").core);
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

    /** Something made on a context's pointer, under its lease. */
    interface Make {
        long make(long context);
    }

    /**
     * What {@code make} returns on {@code context} or, for {@code null}, on a
     * reactor of its own: the object made holds the reactor (R13), so the
     * context made here is closed at once.
     */
    static long on(Context context, Make make) {
        Context own = context == null ? new Context() : null;
        Core core = (own != null ? own : context).core;
        try {
            long c = core.lease();
            try {
                return make.make(c);
            } finally {
                core.unlease();
            }
        } finally {
            if (own != null) {
                own.close();
            }
        }
    }
}
