package net.doodleshnookie.weida.nats;

import java.util.ArrayDeque;
import java.util.Iterator;
import java.util.NoSuchElementException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiConsumer;
import net.doodleshnookie.weida.core.NativeException;
import net.doodleshnookie.weida.core.Wait;

/**
 * A try handle of items (R3a), what {@link Subscription} and
 * {@link Refusals} share: the next item as a future, blocking, without
 * waiting, and as a blocking iteration; {@code null} once the stream has
 * ended and every item was taken. The library's take with timeout 0 leaves
 * a take that gives up in flight, so nothing it received is lost to the
 * library; an item taken on the waiter thread in the instant its caller gave
 * up (a cancel, a timeout, an interrupt) is kept here and handed out first
 * by the next take (the Python package's {@code _stream}).
 *
 * @param <T> the item
 */
abstract class Stream<T> extends NatsHandle implements Iterable<T> {
    /** How long the iterator waits: no timeout (146 years). */
    private static final long FOREVER_NANOS = Long.MAX_VALUE >> 1;

    /** Items taken for a caller that gave up first, handed out before the library is asked again. */
    private final ArrayDeque<T> kept = new ArrayDeque<T>();
    /** The takes waiting, for {@link #tryNext}'s refusal to answer "nothing" about a stream somebody else reads. */
    private final AtomicInteger readers = new AtomicInteger();

    Stream(int kind, long ptr) {
        super(kind, ptr);
    }

    /** The library's take with timeout 0: 1 with the next item in {@code out[0]} ({@code null} at the end), 0 for again. */
    abstract int take(long ptr, Object[] out);

    /** What a stream of this class is called in a message. */
    abstract String what();

    /**
     * The next item, waiting for one, or {@code null} once the stream ended
     * and every item was taken. Cancelling the future loses nothing.
     */
    public CompletableFuture<T> nextAsync() {
        readers.incrementAndGet();
        CompletableFuture<T> next;
        try {
            next = Wait.onTry(this, new Take());
        } catch (RuntimeException | Error e) {
            readers.decrementAndGet();
            throw e;
        }
        next.whenComplete(new BiConsumer<T, Throwable>() {
            @Override
            public void accept(T item, Throwable failed) {
                readers.decrementAndGet();
            }
        });
        return next;
    }

    /**
     * {@link #nextAsync}, waiting up to {@code timeout}: where it passes,
     * kind {@code "RequestTimeout"} ({@link NatsException.Code#AGAIN}), and
     * the stream is left alone. The timeout is mandatory for the reason a
     * request's window is: a blocking drain that can hang forever is the
     * failure it prevents. A timeout of 0 tries once; a negative one is kind
     * {@code "Configuration"}.
     */
    public T next(long timeout, TimeUnit unit) throws InterruptedException {
        Values.millis("timeout", timeout, unit);
        return Wait.get(Native.LIBRARY, nextAsync(), timeout, unit);
    }

    /**
     * The next item if one is already queued, {@code null} if not or once
     * the stream ended.
     *
     * @throws IllegalStateException while another receive of this stream is
     *     waiting: "nothing queued" and "somebody else is reading" are
     *     different facts
     */
    public T tryNext() {
        if (readers.get() > 0) {
            throw new IllegalStateException("another receive is waiting on this " + what()
                    + ", and this call was told not to wait");
        }
        synchronized (kept) {
            T item = kept.poll();
            if (item != null) {
                return item;
            }
        }
        Object[] out = new Object[1];
        long ptr = acquire();
        try {
            return take(ptr, out) == 0 ? null : cast(out[0]);
        } finally {
            release();
        }
    }

    /**
     * The items, each waited for with no timeout, until the stream ends.
     * Leaving the iteration early leaves the stream usable. An interrupt of
     * the waiting thread ends the wait with kind {@code "Interrupted"}, the
     * interrupt status set again.
     */
    @Override
    public Iterator<T> iterator() {
        return new Iterator<T>() {
            private T next;
            private boolean ended;

            @Override
            public boolean hasNext() {
                if (next == null && !ended) {
                    try {
                        next = Wait.get(Native.LIBRARY, nextAsync(), FOREVER_NANOS, TimeUnit.NANOSECONDS);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw NatsException.of(NativeException.EINTR);
                    }
                    ended = next == null;
                }
                return next != null;
            }

            @Override
            public T next() {
                if (!hasNext()) {
                    throw new NoSuchElementException("the " + what() + " ended");
                }
                T item = next;
                next = null;
                return item;
            }

            @Override
            public void remove() {
                throw new UnsupportedOperationException("remove");
            }
        };
    }

    @SuppressWarnings("unchecked")
    private T cast(Object item) {
        return (T) item;
    }

    /** One take: the kept items first, then the library's. */
    private final class Take extends Wait.Attempt {
        private final Object[] out = new Object[1];

        @Override
        protected Object attempt(long ptr) {
            synchronized (kept) {
                T item = kept.poll();
                if (item != null) {
                    return item;
                }
            }
            out[0] = null;
            return take(ptr, out) == 0 ? Wait.AGAIN : out[0];
        }

        @Override
        protected void unclaimed(Object result, Throwable error) {
            if (result != null) {
                synchronized (kept) {
                    kept.addFirst(cast(result));
                }
            }
        }
    }
}
