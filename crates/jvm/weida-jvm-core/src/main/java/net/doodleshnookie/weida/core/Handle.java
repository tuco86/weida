package net.doodleshnookie.weida.core;

import java.lang.ref.PhantomReference;
import java.lang.ref.ReferenceQueue;
import java.util.ArrayList;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * One C handle of a package's library (docs/c/README.md R5, R6), the base of
 * the package's handle classes. Every call takes a lease, reads the pointer,
 * calls the native and releases the lease. {@link #close()} and every
 * consuming method retire the pointer at once, so no call starts afterwards;
 * the C drop runs when the last lease is released, so no call is still on its
 * way into C when it does. Pending waits of a closed or consumed handle
 * complete exceptionally with the library's {@code ECLOSED}
 * ({@link Library#error}). A handle never closed is dropped by the
 * {@code weida-cleaner} thread once the garbage collector finds it
 * unreachable.
 *
 * <p>A lease on another handle (a method of one handle class passing another
 * handle to C) is {@link #acquire(Handle)} and {@link #release(Handle)}:
 * Java's protected access lets a subclass call {@link #acquire()} on itself
 * only.
 */
public abstract class Handle implements AutoCloseable {
    final State state;
    private final Set<Wait<?>> waits = Collections.newSetFromMap(new IdentityHashMap<Wait<?>, Boolean>());

    /** Owns {@code ptr}, a handle of {@code kind} of {@code library}. */
    protected Handle(Library library, int kind, long ptr) {
        state = new State(library, kind, ptr);
        Reaper.track(this, state);
    }

    /**
     * The pointer under a lease; pair with {@link #release()} in a
     * {@code finally}. Throws {@code ECLOSED} once the handle is closed or
     * consumed.
     */
    protected final long acquire() {
        return state.acquire();
    }

    protected final void release() {
        state.release();
    }

    /** {@link #acquire()} of another handle. */
    protected static long acquire(Handle handle) {
        return handle.state.acquire();
    }

    /** {@link #release()} of another handle. */
    protected static void release(Handle handle) {
        handle.state.release();
    }

    /**
     * Retires the pointer for a C function that consumes it (R6): ends the
     * pending waits, waits for the leases of calls in progress, and returns
     * the pointer, which no other call will use.
     */
    protected final long consume() {
        long ptr = state.retire();
        cancelWaits();
        state.awaitNoLeases();
        return ptr;
    }

    /**
     * Releases the handle, with the C drop's effects (R1). Pending waits
     * complete with {@code ECLOSED}. A second close does nothing.
     */
    @Override
    public void close() {
        if (state.close()) {
            cancelWaits();
        }
    }

    /** Registers a pending wait that this handle's close ends; false when closed. */
    final boolean addWait(Wait<?> wait) {
        synchronized (waits) {
            if (state.isClosed()) {
                return false;
            }
            waits.add(wait);
            return true;
        }
    }

    final void removeWait(Wait<?> wait) {
        synchronized (waits) {
            waits.remove(wait);
        }
    }

    /** Runs the attempt of every pending wait again ({@link Wait#nudge}): one of them gave a result back. */
    final void nudgeWaits() {
        List<Wait<?>> pending;
        synchronized (waits) {
            if (waits.isEmpty()) {
                return;
            }
            pending = new ArrayList<Wait<?>>(waits);
        }
        for (Wait<?> wait : pending) {
            wait.nudge();
        }
    }

    private void cancelWaits() {
        List<Wait<?>> pending;
        synchronized (waits) {
            pending = new ArrayList<Wait<?>>(waits);
            waits.clear();
        }
        for (Wait<?> wait : pending) {
            wait.abort(state.library.error(NativeException.ECLOSED));
        }
    }

    /** The pointer and its leases, apart from the handle so that the cleaner can drop it. */
    static final class State {
        final Library library;
        final int kind;
        private long ptr;
        private int leases;
        private boolean closed;
        private Reaper reaper;

        State(Library library, int kind, long ptr) {
            this.library = library;
            this.kind = kind;
            this.ptr = ptr;
        }

        synchronized boolean isClosed() {
            return closed;
        }

        synchronized long acquire() {
            if (closed) {
                throw library.error(NativeException.ECLOSED);
            }
            leases++;
            return ptr;
        }

        void release() {
            long drop;
            synchronized (this) {
                leases--;
                if (leases > 0) {
                    return;
                }
                notifyAll();
                if (!closed || ptr == 0) {
                    return;
                }
                drop = ptr;
                ptr = 0;
            }
            library.drop(kind, drop);
        }

        /**
         * Marks the handle consumed and takes its pointer, so that no release
         * drops it; throws {@code ECLOSED} when it already was closed.
         */
        synchronized long retire() {
            if (closed) {
                throw library.error(NativeException.ECLOSED);
            }
            closed = true;
            untrack();
            long taken = ptr;
            ptr = 0;
            return taken;
        }

        /**
         * Waits until no lease is held: calls in progress are non-blocking,
         * and the waiter releases a cancelled registration's lease right after
         * its poll round.
         */
        void awaitNoLeases() {
            boolean interrupted = false;
            synchronized (this) {
                while (leases > 0) {
                    try {
                        wait();
                    } catch (InterruptedException e) {
                        interrupted = true;
                    }
                }
            }
            if (interrupted) {
                Thread.currentThread().interrupt();
            }
        }

        /** Closes; the C drop runs now or at the last release. False when already closed. */
        boolean close() {
            long drop;
            synchronized (this) {
                if (closed) {
                    return false;
                }
                closed = true;
                untrack();
                if (leases > 0 || ptr == 0) {
                    return true;
                }
                drop = ptr;
                ptr = 0;
            }
            library.drop(kind, drop);
            return true;
        }

        /** Under the lock. */
        private void untrack() {
            if (reaper != null) {
                Reaper.untrack(reaper);
                reaper = null;
            }
        }
    }

    /** The garbage collector's backstop: drops the state of a handle that was never closed. */
    static final class Reaper extends PhantomReference<Handle> {
        private static final ReferenceQueue<Handle> QUEUE = new ReferenceQueue<Handle>();
        private static final Set<Reaper> LIVE = Collections.newSetFromMap(new ConcurrentHashMap<Reaper, Boolean>());

        static {
            // Started once, when the first handle of any package is made.
            Thread thread = new Thread(new Runnable() {
                @Override
                public void run() {
                    reap();
                }
            }, "weida-cleaner");
            thread.setDaemon(true);
            thread.start();
        }

        private final State state;

        private Reaper(Handle handle, State state) {
            super(handle, QUEUE);
            this.state = state;
        }

        static void track(Handle handle, State state) {
            Reaper reaper = new Reaper(handle, state);
            LIVE.add(reaper);
            synchronized (state) {
                state.reaper = reaper;
            }
        }

        static void untrack(Reaper reaper) {
            LIVE.remove(reaper);
            reaper.clear();
        }

        private static void reap() {
            while (true) {
                Reaper reaper;
                try {
                    reaper = (Reaper) QUEUE.remove();
                } catch (InterruptedException e) {
                    continue;
                }
                LIVE.remove(reaper);
                reaper.state.close();
            }
        }
    }
}
