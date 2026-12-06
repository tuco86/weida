package net.doodleshnookie.weida.core;

import java.util.ArrayList;
import java.util.List;

/**
 * The waiter thread of one library, {@code <name>-waiter} (e.g.
 * {@code weida-waiter}), started with its first registration: it polls the
 * readiness descriptors (R11) of every pending wait on the library's handles
 * plus a wake pipe with the library's poll, and runs the action of each
 * registration whose descriptor turned readable or that was fired by hand
 * ({@link Registration#fire}). Registrations are one-shot.
 * Each holds a lease on its handle, released only after a poll round that no
 * longer includes it, so no descriptor is closed while it is polled. Every
 * package runs its own, like each addon of the JavaScript packages
 * (docs/libraries/weida-jvm.md section 4).
 */
final class Waiter {
    /** One pending registration: a descriptor, the lease that keeps it open, and the action. */
    final class Registration {
        final long fd;
        final Handle.State state;
        final Runnable action;
        boolean cancelled;
        boolean forced;

        Registration(long fd, Handle.State state, Runnable action) {
            this.fd = fd;
            this.state = state;
            this.action = action;
        }

        /** Drops the registration unless it fired already; its lease goes after the current poll round. */
        void unregister() {
            long wakeFd;
            synchronized (lock) {
                cancelled = true;
                wakeFd = wakePipe[1];
            }
            library.wake(wakeFd);
        }

        /**
         * Runs the action in the next round as if the descriptor had turned
         * readable, unless the registration fired already or was dropped.
         */
        void fire() {
            long wakeFd;
            synchronized (lock) {
                forced = true;
                wakeFd = wakePipe[1];
            }
            library.wake(wakeFd);
        }
    }

    /** The thread class, so that {@link #onWaiterThread()} knows every library's. */
    private static final class WaiterThread extends Thread {
        WaiterThread(Runnable body, String name) {
            super(body, name);
        }
    }

    private final Library library;
    private final Object lock = new Object();
    private final List<Registration> registrations = new ArrayList<Registration>();
    private long[] wakePipe;
    private Thread thread;

    Waiter(Library library) {
        this.library = library;
    }

    /** Whether the caller runs on a waiter thread, of any library. */
    static boolean onWaiterThread() {
        return Thread.currentThread() instanceof WaiterThread;
    }

    /**
     * Runs {@code action} once on the waiter thread when {@code handle}'s
     * descriptor turns readable. Throws {@code ECLOSED} when the handle is
     * closed.
     */
    Registration register(Handle handle, Runnable action) {
        long ptr = handle.acquire();
        Registration registration;
        try {
            long fd = library.fd(handle.state.kind, ptr);
            registration = new Registration(fd, handle.state, action);
        } catch (RuntimeException | Error e) {
            handle.release();
            throw e;
        }
        long wakeFd;
        synchronized (lock) {
            start();
            registrations.add(registration);
            wakeFd = wakePipe[1];
        }
        library.wake(wakeFd);
        return registration;
    }

    /** Under the lock. */
    private void start() {
        if (thread != null) {
            return;
        }
        wakePipe = library.wakeCreate();
        thread = new WaiterThread(new Runnable() {
            @Override
            public void run() {
                serve();
            }
        }, library.name() + "-waiter");
        thread.setDaemon(true);
        thread.start();
    }

    private void serve() {
        long[] fds = new long[16];
        boolean[] ready = new boolean[16];
        List<Registration> polled = new ArrayList<Registration>();
        List<Registration> done = new ArrayList<Registration>();
        List<Registration> fired = new ArrayList<Registration>();
        while (true) {
            synchronized (lock) {
                for (int i = registrations.size() - 1; i >= 0; i--) {
                    Registration registration = registrations.get(i);
                    if (registration.cancelled) {
                        registrations.remove(i);
                        done.add(registration);
                    } else if (registration.forced) {
                        registrations.remove(i);
                        fired.add(registration);
                    }
                }
                polled.clear();
                polled.addAll(registrations);
            }
            // Out of the lock: a release may drop a handle.
            for (Registration registration : done) {
                registration.state.release();
            }
            done.clear();
            if (!fired.isEmpty()) {
                // Fired by hand: no poll round includes them now. What their
                // actions register is polled in the next round.
                run(fired);
                continue;
            }

            int n = polled.size() + 1;
            if (n > fds.length) {
                fds = new long[n * 2];
                ready = new boolean[n * 2];
            }
            fds[0] = wakePipe[0];
            for (int i = 1; i < n; i++) {
                fds[i] = polled.get(i - 1).fd;
                ready[i] = false;
            }
            ready[0] = false;
            int rc;
            try {
                rc = library.poll(fds, n, -1, ready);
            } catch (NativeException e) {
                // poll(2) itself failed: back off instead of spinning; the next
                // round polls a fresh copy of the registrations.
                pause();
                continue;
            }
            if (rc < 0) {
                continue; // EINTR
            }
            if (ready[0]) {
                library.drain(wakePipe[0]);
            }
            synchronized (lock) {
                for (int i = 1; i < n; i++) {
                    Registration registration = polled.get(i - 1);
                    if (ready[i] && !registration.cancelled && registrations.remove(registration)) {
                        fired.add(registration);
                    }
                }
            }
            run(fired);
        }
    }

    /** Runs the actions of {@code fired}, each after its lease is released, and empties it. */
    private static void run(List<Registration> fired) {
        for (Registration registration : fired) {
            registration.state.release();
            try {
                registration.action.run();
            } catch (RuntimeException e) {
                // An action completes its own future; nothing else is
                // there to report to. The thread must keep serving.
                Thread.UncaughtExceptionHandler handler = Thread.getDefaultUncaughtExceptionHandler();
                if (handler != null) {
                    handler.uncaughtException(Thread.currentThread(), e);
                }
            }
        }
        fired.clear();
    }

    private static void pause() {
        try {
            Thread.sleep(10);
        } catch (InterruptedException e) {
            // The waiter is never interrupted on purpose; keep serving.
        }
    }
}
