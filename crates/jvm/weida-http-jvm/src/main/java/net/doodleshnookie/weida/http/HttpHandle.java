package net.doodleshnookie.weida.http;

import net.doodleshnookie.weida.core.Handle;

/**
 * A handle of libweida_http: {@link Handle} with its lease reachable from
 * the other classes of this package, which pass one handle to a call on
 * another (a context to a client or a server).
 */
abstract class HttpHandle extends Handle {
    HttpHandle(int kind, long ptr) {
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
