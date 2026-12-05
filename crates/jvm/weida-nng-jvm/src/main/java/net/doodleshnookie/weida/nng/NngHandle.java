package net.doodleshnookie.weida.nng;

import net.doodleshnookie.weida.core.Handle;

/**
 * A handle of libweida_nng: {@link Handle} with its lease reachable from
 * the other classes of this package, which pass one handle to a call on
 * another (a context to a socket's constructor, a queue to its socket, two
 * raw sockets to a device).
 */
abstract class NngHandle extends Handle {
    NngHandle(int kind, long ptr) {
        super(Native.LIBRARY, kind, ptr);
    }

    /** The pointer under a lease; pair with {@link #unlease()} in a {@code finally}. */
    final long lease() {
        return acquire();
    }

    final void unlease() {
        release();
    }

    /** {@link #consume()}: the pointer, for a C function that consumes it (R6). */
    final long spend() {
        return consume();
    }
}
