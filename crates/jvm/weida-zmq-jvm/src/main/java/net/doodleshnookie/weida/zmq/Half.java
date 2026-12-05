package net.doodleshnookie.weida.zmq;

/**
 * A half of a split socket: one direction of its connections, with no
 * endpoint surface, made by a socket's {@code split}. The connections stay
 * while either half lives. A half has no {@code zmq_close} of its own:
 * {@link #close()} releases it, a wait on it then ends with kind
 * {@code "Closed"}, and so does every later call. A half never closed is
 * released once the garbage collector finds it unreachable.
 */
public abstract class Half extends Port {
    Half(int port, int kind, int sendOpKind, long ptr) {
        super(port, kind, sendOpKind, ptr);
    }

    /** Releases the half: a wait on it ends with kind {@code "Closed"}. A second close does nothing. */
    @Override
    public final void close() {
        releaseHandle();
    }

    @Override
    public String toString() {
        return getClass().getSimpleName();
    }
}
