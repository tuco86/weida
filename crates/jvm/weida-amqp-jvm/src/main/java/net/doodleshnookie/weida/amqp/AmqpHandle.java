package net.doodleshnookie.weida.amqp;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.TimeUnit;
import net.doodleshnookie.weida.core.Handle;
import net.doodleshnookie.weida.core.NativeException;
import net.doodleshnookie.weida.core.Wait;

/**
 * A handle of libweida_amqp: {@link Handle} with its lease reachable from
 * the other classes of this package, the operations that yield nothing, and
 * the read of an accessor that answers again while an operation of the same
 * object runs.
 */
abstract class AmqpHandle extends Handle {
    /** How long an iterator waits: no timeout (146 years). */
    static final long FOREVER_NANOS = Long.MAX_VALUE >> 1;

    AmqpHandle(int kind, long ptr) {
        super(Native.LIBRARY, kind, ptr);
    }

    /** The pointer under a lease; pair with {@link #unlease()} in a {@code finally}. */
    final long lease() {
        return acquire();
    }

    final void unlease() {
        release();
    }

    /** One accessor of the library on this handle's pointer. */
    abstract static class Read {
        abstract long call(long ptr);
    }

    /**
     * {@code read} on this handle until it answers something other than
     * {@code again}. A link and a session take their events through one
     * lease, so the library's accessors answer again while an operation of
     * the same object runs (docs/c/amqp.md, "Decisions"), instead of waiting
     * behind it, and there is no descriptor for "the operation ended": the
     * read asks again a millisecond later until it answers, as the Python
     * and JavaScript packages do. Each ask takes its own lease, so closing
     * the handle ends the read with kind {@code "HandleClosed"}; an
     * interrupt ends it with kind {@code "Interrupted"}, the interrupt status
     * set again.
     */
    final long read(Read read, long again) {
        while (true) {
            long ptr = acquire();
            long value;
            try {
                value = read.call(ptr);
            } finally {
                release();
            }
            if (value != again) {
                return value;
            }
            try {
                Thread.sleep(1);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw AmqpException.of(NativeException.EINTR);
            }
        }
    }

    /** An operation of this handle that yields nothing: its start on the pointer, and its timeout-0 wait. */
    abstract class Step extends Wait.OpAttempt {
        /** Starts the operation on the leased pointer and returns the op. */
        abstract long call(long ptr);

        /** The op's timeout-0 wait: 1 once it finished, 0 for again. */
        abstract int poll(long op);

        @Override
        protected final long start() {
            long ptr = acquire();
            try {
                return call(ptr);
            } finally {
                release();
            }
        }

        @Override
        protected final Object attempt(long op) {
            return poll(op) == 0 ? Wait.AGAIN : null;
        }
    }

    /** Starts {@code step}, an op of {@code kind}, and waits for it; this handle's close ends the wait. */
    final CompletableFuture<Void> run(int kind, Step step) {
        return Wait.onOp(Native.LIBRARY, this, kind, step);
    }

    /** The blocking twin of a waiting method: {@link Wait#get} on this package's library. */
    static <T> T get(CompletableFuture<T> future, long timeout, TimeUnit unit) throws InterruptedException {
        return Wait.get(Native.LIBRARY, future, timeout, unit);
    }

    /** The blocking twin with no timeout, for an iterator: an interrupt is kind {@code "Interrupted"}. */
    static <T> T forever(CompletableFuture<T> future) {
        try {
            return Wait.get(Native.LIBRARY, future, FOREVER_NANOS, TimeUnit.NANOSECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw AmqpException.of(NativeException.EINTR);
        }
    }

    /** What failed a stage: the cause a dependent stage wraps. */
    static Throwable cause(Throwable error) {
        return error instanceof CompletionException && error.getCause() != null ? error.getCause() : error;
    }
}
