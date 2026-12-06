package net.doodleshnookie.weida.zmq;

import net.doodleshnookie.weida.core.Handle;

/**
 * A handle of libweida_zmq: {@link Handle} with its lease reachable from
 * the other classes of this package, which pass one handle to a call on
 * another (a context and options to a socket's constructor, a PAIR socket
 * to a monitor, the sockets of a device).
 */
abstract class ZmqHandle extends Handle {
    ZmqHandle(int kind, long ptr) {
        super(Native.LIBRARY, kind, ptr);
    }

    /** The pointer under a lease; pair with {@link #unlease()} in a {@code finally}. */
    long lease() {
        return acquire();
    }

    final void unlease() {
        release();
    }
}
