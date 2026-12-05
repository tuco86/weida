package net.doodleshnookie.weida.nats;

/**
 * The refusals the server sent from the moment {@link Connection#refusals()}
 * made this reader on: {@link #nextAsync()}, {@link #next(long,
 * java.util.concurrent.TimeUnit)}, {@link #tryNext()} and the blocking
 * {@link #iterator()}, ending ({@code null}) once the connection has ended
 * and every refusal was taken. {@code refusalQueue} bounds what is kept;
 * {@link #lost()} counts what the reader fell too far behind to have kept.
 */
public final class Refusals extends Stream<Refusal> {
    Refusals(long ptr) {
        super(Kind.REFUSALS, ptr);
    }

    @Override
    int take(long ptr, Object[] out) {
        return Native.refusalsNext(ptr, out);
    }

    @Override
    String what() {
        return "refusals reader";
    }

    /** How many refusals were not kept because the reader was too far behind ({@code refusalQueue}). */
    public long lost() {
        long r = acquire();
        try {
            return Native.refusalsLost(r);
        } finally {
            release();
        }
    }

    @Override
    public String toString() {
        return "Refusals()";
    }
}
