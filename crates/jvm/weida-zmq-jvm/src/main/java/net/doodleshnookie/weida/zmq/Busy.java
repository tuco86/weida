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
 * and threads"): a send waiting for room, a bind, a device or a monitor's
 * PAIR form holds its socket, and a plain call (a connect, a subscribe, a
 * publish, the start of a bind or a send, ...) answers the nameless EAGAIN
 * meanwhile ({@link ZmqException#busy()}). The C ABI signals nothing when
 * the socket is released and has no blocking form of a plain call, so the
 * Python and JavaScript packages call again after a pause of 1 to 10 ms.
 *
 * <p>This package knows the ops that hold a socket: only its own ops
 * can, and every one of them is counted in flight on the {@link Port} it
 * holds. So a call that finds its socket held is queued behind them and
 * made again when one of them completes, on the thread that completed it.
 * Only where the library still answers "held" while no op of the socket is
 * in flight (the instant between an op's completion and the library
 * releasing the socket, or a cancelled op whose drop waits for a running
 * try) is it made again after a pause of 1 to 10 ms on the daemon thread
 * {@code weida-zmq-retry}. The first try runs on the caller's thread, so a
 * socket nobody holds answers at once. Cancelling the future stops it.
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

    /**
     * {@code call}'s result once none of {@code holders} is held; its first
     * try runs now.
     */
    static <T> CompletableFuture<T> ready(Call<T> call, Port... holders) {
        Retry<T> retry = new Retry<T>(call, holders);
        retry.run();
        return retry;
    }

    /** The future of {@link #ready}: each try, and the next one queued while the socket is held. */
    private static final class Retry<T> extends CompletableFuture<T> implements Runnable {
        private final Call<T> call;
        private final Port[] holders;
        private long delayMs;
        private ScheduledFuture<?> next;

        Retry(Call<T> call, Port[] holders) {
            this.call = call;
            this.holders = holders;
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
                again();
            } catch (RuntimeException | Error e) {
                completeExceptionally(e);
            }
        }

        /** Behind the ops in flight on the holders, or after a pause where none is. */
        private void again() {
            CompletableFuture<Object> released = Port.released(holders);
            if (released != null) {
                delayMs = 0;
                final Runnable retry = this;
                released.whenComplete(new BiConsumer<Object, Throwable>() {
                    @Override
                    public void accept(Object value, Throwable failed) {
                        retry.run();
                    }
                });
                return;
            }
            delayMs = Math.min(Math.max(delayMs * 2, 1), 10);
            synchronized (this) {
                if (!isDone()) {
                    next = scheduler().schedule(this, delayMs, TimeUnit.MILLISECONDS);
                }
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
     * An op of {@code kind} that {@code start} makes once none of
     * {@code holders} is held ({@link #ready}), awaited through its
     * descriptor ({@link Wait#onOp}, {@code owner}'s close ending the wait).
     * Cancelling the future, or the timeout of its blocking twin, stops the
     * starting or drops the op, which aborts it: a send that has not left is
     * not sent.
     */
    static <T> CompletableFuture<T> op(final Handle owner, final Call<Long> start, final int kind,
            final OpWait waiting, Port... holders) {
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
        }, holders);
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
