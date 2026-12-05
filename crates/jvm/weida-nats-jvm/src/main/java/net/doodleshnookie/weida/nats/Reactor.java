package net.doodleshnookie.weida.nats;

/**
 * A reactor ({@code weida_nats_context}): the library's own threads, which
 * no Java thread drives, shared by the connections made on it
 * ({@link Connection#connectSharingAsync}). Counted: each connection and each
 * connect in progress holds a reference, and the context handle is released
 * with the last. The reactor itself shuts down in the background once the
 * context and every connection, subscription, refusals reader and operation
 * made from it are gone (R13), so releasing the context first is fine.
 */
final class Reactor extends NatsHandle {
    private int users = 1;

    /** A reactor of {@code workerThreads} threads, held once by its creator. */
    Reactor(long workerThreads) {
        super(Kind.CONTEXT, Native.contextOwned(workerThreads));
    }

    /** Takes one more reference; false where the last was already released. */
    synchronized boolean retain() {
        if (users == 0) {
            return false;
        }
        users++;
        return true;
    }

    /** Releases one reference; the last releases the context handle. */
    void unref() {
        synchronized (this) {
            if (--users > 0) {
                return;
            }
        }
        close();
    }
}
