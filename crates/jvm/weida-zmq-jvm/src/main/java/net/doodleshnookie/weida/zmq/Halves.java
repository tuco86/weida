package net.doodleshnookie.weida.zmq;

/**
 * The two halves a split made: the sending one and the receiving one,
 * usable at the same time from different threads (a receive waiting on one
 * does not hold up the other). Closing it closes both. Immutable.
 *
 * @param <S> the sending half's class
 * @param <R> the receiving half's class
 */
public final class Halves<S extends Half, R extends Half> implements AutoCloseable {
    private final S sending;
    private final R receiving;

    Halves(S sending, R receiving) {
        this.sending = sending;
        this.receiving = receiving;
    }

    /** The sending half. */
    public S sending() {
        return sending;
    }

    /** The receiving half. */
    public R receiving() {
        return receiving;
    }

    /** Closes both halves. */
    @Override
    public void close() {
        sending.close();
        receiving.close();
    }

    @Override
    public String toString() {
        return "Halves(" + sending + ", " + receiving + ")";
    }
}
