package net.doodleshnookie.weida.nats;

import net.doodleshnookie.weida.core.Handle;

/**
 * A handle of libweida_nats: {@link Handle} with its lease reachable from
 * the other classes of this package, which pass one handle to a call on
 * another (a reactor and a nonce queue to a connect).
 */
abstract class NatsHandle extends Handle {
    NatsHandle(int kind, long ptr) {
        super(Native.LIBRARY, kind, ptr);
    }

    /** The pointer under a lease; pair with {@link #unlease()} in a {@code finally}. */
    final long lease() {
        return acquire();
    }

    final void unlease() {
        release();
    }
}
