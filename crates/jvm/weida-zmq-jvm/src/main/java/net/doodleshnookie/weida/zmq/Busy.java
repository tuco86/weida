package net.doodleshnookie.weida.zmq;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.function.BiConsumer;
import net.doodleshnookie.weida.core.Handle;
import net.doodleshnookie.weida.core.Wait;

/**
 * Calls on a socket that an op in flight may hold (docs/c/zmq.md, "Sockets
 * and threads"): a send waiting for room, a device or a monitor's PAIR form
 * holds its socket, and a plain call (a connect, a subscribe, a publish, the
 * start of a bind or a send, ...) answers the nameless EAGAIN meanwhile
 * ({@link ZmqException#busy()}), which nothing signals the end of. Such a
 * call is repeated after a pause growing from 1 to 10 ms, as the Python and
 * JavaScript packages do, on the daemon thread {@code weida-zmq-retry}; its
 * first try runs on the caller's thread, so a socket nobody holds answers
 * at once. Cancelling the future stops the repeating.
 */
final class Busy {
    private Busy() {}

    /** One call that may find its socket held: it throws the busy {@link ZmqException} then. */
    abstract static class Call<T> {
        abstract T call();

        /**
         * What becomes of a result no caller receives, the future cancelled
         * meanwhile: a handle is closed (an op's start drops its op).
         */
        void unclaimed(T value) {
            if (value instanceof Handle) {
                ((Handle) value).close();
            }
        }
    }

    /** The timeout-0 wait of an op, as {@link Wait.Attempt}'s: its result, or {@link Wait#AGAIN}. */
    abstract static class OpWait {
        abstract Object attempt(long op);
    }

    private static ScheduledThreadPoolExecutor scheduler;

    private static synchronized ScheduledThreadPoolExecutor scheduler() {
        if (scheduler == null) {
            ScheduledThreadPoolExecutor executor = new ScheduledThreadPoolExecutor(1, new ThreadFactory() {
                @Override
                public Thread newThread(Runnable task) {
                    Thread thread = new Thread(task, "weida-zmq-retry");
                    thread.setDaemon(true);
                    return thread;
                }
            });
            executor.setRemoveOnCancelPolicy(true);
            scheduler = executor;
        }
        return scheduler;
    }

    /** {@code call}'s result once the socket is free; its first try runs now. */
    static <T> CompletableFuture<T> ready(Call<T> call) {
        Retry<T> retry = new Retry<T>(call);
        retry.run();
        return retry;
    }

    /** The future of {@link #ready}: each try, and the next one scheduled while the socket is held. */
    private static final class Retry<T> extends CompletableFuture<T> implements Runnable {
        private final Call<T> call;
        private long delayMs;
        private ScheduledFuture<?> next;

        Retry(Call<T> call) {
            this.call = call;
        }

        @Override
        public void run() {
            if (isDone()) {
                return;
            }
            try {
                T value = call.call();
                if (!complete(value)) {
                    call.unclaimed(value);
                }
            } catch (ZmqException e) {
                if (!e.busy()) {
                    completeExceptionally(e);
                    return;
                }
                delayMs = Math.min(Math.max(delayMs * 2, 1), 10);
                synchronized (this) {
                    if (!isDone()) {
                        next = scheduler().schedule(this, delayMs, TimeUnit.MILLISECONDS);
                    }
                }
            } catch (RuntimeException | Error e) {
                completeExceptionally(e);
            }
        }

        @Override
        public boolean cancel(boolean mayInterruptIfRunning) {
            boolean cancelled = super.cancel(mayInterruptIfRunning);
            ScheduledFuture<?> pending;
            synchronized (this) {
                pending = next;
            }
            if (cancelled && pending != null) {
                pending.cancel(false);
            }
            return cancelled;
        }
    }

    /**
     * A future made of steps, each a future of its own: cancelling it
     * cancels the step that runs, so a blocking call's timeout reaches the op
     * underneath and drops it.
     */
    static final class Chained<T> extends CompletableFuture<T> {
        private Future<?> step;

        /** Makes {@code next} the step that runs; cancels it at once when this was cancelled already. */
        void follow(Future<?> next) {
            synchronized (this) {
                step = next;
            }
            if (isCancelled()) {
                next.cancel(false);
            }
        }

        /** Completes this as {@code from} completes. */
        void completeWith(CompletableFuture<? extends T> from) {
            from.whenComplete(new BiConsumer<T, Throwable>() {
                @Override
                public void accept(T value, Throwable failed) {
                    if (failed != null) {
                        completeExceptionally(cause(failed));
                    } else {
                        complete(value);
                    }
                }
            });
        }

        @Override
        public boolean cancel(boolean mayInterruptIfRunning) {
            boolean cancelled = super.cancel(mayInterruptIfRunning);
            Future<?> running;
            synchronized (this) {
                running = step;
            }
            if (cancelled && running != null) {
                running.cancel(false);
            }
            return cancelled;
        }
    }

    /**
     * An op of {@code kind} that {@code start} makes once its socket is free
     * ({@link #ready}), awaited through its descriptor ({@link Wait#onOp},
     * {@code owner}'s close ending the wait). Cancelling the future, or the
     * timeout of its blocking twin, stops the starting or drops the op, which
     * aborts it: a send that has not left is not sent.
     */
    static <T> CompletableFuture<T> op(final Handle owner, final Call<Long> start, final int kind,
            final OpWait waiting) {
        final Chained<T> result = new Chained<T>();
        CompletableFuture<Long> starting = ready(new Call<Long>() {
            @Override
            Long call() {
                return start.call();
            }

            @Override
            void unclaimed(Long op) {
                Native.release(kind, op);
            }
        });
        result.follow(starting);
        starting.whenComplete(new BiConsumer<Long, Throwable>() {
            @Override
            public void accept(final Long op, Throwable failed) {
                if (failed != null) {
                    result.completeExceptionally(cause(failed));
                    return;
                }
                CompletableFuture<T> waited = Wait.onOp(Native.LIBRARY, owner, kind, new Wait.OpAttempt() {
                    @Override
                    protected long start() {
                        return op;
                    }

                    @Override
                    protected Object attempt(long ptr) {
                        return waiting.attempt(ptr);
                    }
                });
                result.follow(waited);
                result.completeWith(waited);
            }
        });
        return result;
    }

    /** A future failed with {@code error}. */
    static <T> CompletableFuture<T> failed(Throwable error) {
        CompletableFuture<T> future = new CompletableFuture<T>();
        future.completeExceptionally(error);
        return future;
    }

    /** What a dependent stage saw: the failure itself, not its wrapping. */
    static Throwable cause(Throwable failed) {
        return failed instanceof CompletionException && failed.getCause() != null ? failed.getCause() : failed;
    }
}
