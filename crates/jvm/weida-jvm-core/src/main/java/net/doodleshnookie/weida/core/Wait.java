package net.doodleshnookie.weida.core;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * One pending wait behind a {@link CompletableFuture} (docs/c/README.md R3,
 * R4, R11): its attempt, a timeout-0 try or op wait, runs on the caller's
 * thread first; on {@link #AGAIN} the watched handle's descriptor is
 * registered with its library's waiter thread, and the attempt runs again
 * there when it turns readable, or when another wait of the same owner gave
 * a result back ({@link Attempt#unclaimed}). A result reached there
 * completes the future through {@link ForkJoinPool#commonPool()}, so no user
 * stage runs on a waiter thread. Cancelling the future, or closing the owner,
 * unregisters the wait and closes the op it waits on, which aborts the
 * operation (R3b).
 *
 * <p>Not API: public only for the weida packages built on this core.
 */
public final class Wait<T> {
    /** What an attempt returns while nothing is ready. */
    public static final Object AGAIN = new Object();

    /**
     * One timeout-0 try or op wait on the pointer of its handle, taken under a
     * lease: its result, or {@link #AGAIN}. Throws the package's exception on
     * failure. An abstract class rather than a lambda: the sources compile
     * against Android API 24, which has no {@code java.lang.invoke}.
     */
    public abstract static class Attempt {
        protected abstract Object attempt(long ptr);

        /**
         * What becomes of an outcome of {@link #attempt} that no caller
         * receives: the wait ended (cancelled, timed out, its owner closed,
         * the blocking caller interrupted) in the instant the attempt
         * produced {@code result} or threw {@code error}. The default closes a
         * {@link Handle} result and drops the rest; an attempt that takes from
         * a queue overrides it to keep what it took for the next take, so that
         * a receive that gives up loses nothing. Afterwards every other wait
         * of the same owner runs its attempt again: no descriptor turns
         * readable for what was kept, and a take already waiting on one would
         * never look.
         */
        protected void unclaimed(Object result, Throwable error) {
            if (result instanceof Handle) {
                ((Handle) result).close();
            }
        }
    }

    /** An op (R3b): how it starts, and its timeout-0 wait. */
    public abstract static class OpAttempt extends Attempt {
        /** Starts the op and returns its handle; throws the package's exception. */
        protected abstract long start();
    }

    private final Cancellable<T> future = new Cancellable<T>(this);
    private final Handle owner;
    private final Handle watched;
    private final Attempt attempt;
    private final Handle op;
    private final Runnable retry = new Runnable() {
        @Override
        public void run() {
            step();
        }
    };
    private boolean done;
    /** A result went back to an attempt of the owner while this one ran: run it again before watching. */
    private boolean again;
    private Waiter.Registration registration;

    private Wait(Handle owner, Handle watched, Attempt attempt, Handle op) {
        this.owner = owner;
        this.watched = watched;
        this.attempt = attempt;
        this.op = op;
    }

    /** A try on {@code handle} (a queue take, a read or a write), ended by its close. */
    public static <T> CompletableFuture<T> onTry(Handle handle, Attempt attempt) {
        return new Wait<T>(handle, handle, attempt, null).begin();
    }

    /**
     * Starts an op of {@code kind} of {@code library} with {@code call} and
     * waits on it; the op is closed when the wait ends, which aborts it when
     * unfinished. {@code owner} is the handle whose close ends the wait, or
     * {@code null} when the start consumed the handle the op came from. A
     * failure to start completes the future exceptionally.
     */
    public static <T> CompletableFuture<T> onOp(Library library, Handle owner, int kind, OpAttempt call) {
        long started;
        try {
            started = call.start();
        } catch (NativeException e) {
            CompletableFuture<T> failed = new CompletableFuture<T>();
            failed.completeExceptionally(e);
            return failed;
        }
        Op op = new Op(library, kind, started);
        return new Wait<T>(owner, op, call, op).begin();
    }

    /** A pending operation (R3b): only its wait sees it. */
    private static final class Op extends Handle {
        Op(Library library, int kind, long ptr) {
            super(library, kind, ptr);
        }
    }

    private CompletableFuture<T> begin() {
        if (owner != null && !owner.addWait(this)) {
            finish(null, watched.state.library.error(NativeException.ECLOSED));
        } else {
            step();
        }
        return future;
    }

    /** Runs the attempt; on AGAIN, watches the descriptor again. */
    private void step() {
        synchronized (this) {
            if (done) {
                return;
            }
            registration = null;
            again = false;
        }
        Object result;
        Throwable error;
        while (true) {
            result = null;
            error = null;
            try {
                long ptr = watched.acquire();
                try {
                    result = attempt.attempt(ptr);
                } finally {
                    watched.release();
                }
            } catch (RuntimeException | Error e) {
                error = e;
            }
            if (error != null || result != AGAIN) {
                break;
            }
            synchronized (this) {
                if (done) {
                    return;
                }
                if (again) {
                    // Given back after this attempt looked: the descriptor will not say so.
                    again = false;
                    continue;
                }
                try {
                    registration = watched.state.library.waiter().register(watched, retry);
                    return;
                } catch (RuntimeException | Error e) {
                    error = e;
                    result = null;
                }
            }
            break;
        }
        finish(result, error);
    }

    /**
     * Runs the attempt again though the descriptor did not turn readable: on
     * the waiter at once when the wait watches it, before it watches it when
     * the attempt is running.
     */
    void nudge() {
        Waiter.Registration pending;
        synchronized (this) {
            if (done) {
                return;
            }
            pending = registration;
            if (pending == null) {
                again = true;
                return;
            }
        }
        pending.fire();
    }

    /** An outcome no caller receives, to the attempt ({@link Attempt#unclaimed}); then the owner's other waits look again. */
    private void giveBack(Object result, Throwable error) {
        attempt.unclaimed(result, error);
        if (owner != null) {
            owner.nudgeWaits();
        }
    }

    private void finish(final Object result, final Throwable error) {
        boolean ended;
        synchronized (this) {
            ended = done;
            done = true;
        }
        if (ended) {
            giveBack(result, error);
            return;
        }
        if (owner != null) {
            owner.removeWait(this);
        }
        if (op != null) {
            op.close();
        }
        if (Waiter.onWaiterThread()) {
            ForkJoinPool.commonPool().execute(new Runnable() {
                @Override
                public void run() {
                    deliver(result, error);
                }
            });
        } else {
            deliver(result, error);
        }
    }

    @SuppressWarnings("unchecked")
    private void deliver(Object result, Throwable error) {
        boolean delivered = error == null ? future.complete((T) result) : future.completeExceptionally(error);
        if (!delivered) {
            giveBack(result, error);
        }
    }

    /**
     * Ends the wait: unregisters it, closes its op, and completes the future
     * with {@code reason} ({@code null} when the future was cancelled).
     */
    void abort(Throwable reason) {
        Waiter.Registration pending;
        synchronized (this) {
            if (done) {
                return;
            }
            done = true;
            pending = registration;
            registration = null;
        }
        if (pending != null) {
            pending.unregister();
        }
        if (owner != null) {
            owner.removeWait(this);
        }
        if (op != null) {
            op.close();
        }
        if (reason != null) {
            future.completeExceptionally(reason);
        }
    }

    /** The future a waiting method returns: cancelling it aborts the wait. */
    private static final class Cancellable<T> extends CompletableFuture<T> {
        private final Wait<T> wait;

        Cancellable(Wait<T> wait) {
            this.wait = wait;
        }

        @Override
        public boolean cancel(boolean mayInterruptIfRunning) {
            boolean cancelled = super.cancel(mayInterruptIfRunning);
            if (cancelled) {
                wait.abort(null);
            }
            return cancelled;
        }
    }

    /**
     * The blocking twin of a waiting method: waits up to {@code timeout}; a
     * timeout cancels the operation and throws {@code library}'s
     * {@code EAGAIN}, an interrupt cancels it and is rethrown. An outcome that
     * arrives in the same instant wins over the timeout: its result is
     * returned and its failure thrown as any other, and the result goes to its
     * attempt's {@link Attempt#unclaimed} when the interrupt wins.
     */
    public static <T> T get(Library library, CompletableFuture<T> future, long timeout, TimeUnit unit)
            throws InterruptedException {
        try {
            try {
                return future.get(timeout, unit);
            } catch (TimeoutException e) {
                if (future.cancel(false)) {
                    throw library.error(NativeException.EAGAIN);
                }
                // Done in the instant of the timeout, so this returns at once; a failure is unwrapped below.
                return future.get();
            }
        } catch (InterruptedException e) {
            if (!future.cancel(false) && !future.isCompletedExceptionally()) {
                unclaimed(future, future.join());
            }
            throw e;
        } catch (ExecutionException e) {
            throw unwrap(e.getCause());
        }
    }

    /** {@code result} of {@code future}, which its caller will not receive, to its attempt. */
    private static <T> void unclaimed(CompletableFuture<T> future, T result) {
        if (future instanceof Cancellable) {
            ((Cancellable<T>) future).wait.giveBack(result, null);
        } else if (result instanceof Handle) {
            ((Handle) result).close();
        }
    }

    private static RuntimeException unwrap(Throwable cause) {
        if (cause instanceof RuntimeException) {
            return (RuntimeException) cause;
        }
        if (cause instanceof Error) {
            throw (Error) cause;
        }
        return new IllegalStateException(cause);
    }
}
