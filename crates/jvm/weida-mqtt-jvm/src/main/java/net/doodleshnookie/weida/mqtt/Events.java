package net.doodleshnookie.weida.mqtt;

import java.util.ArrayDeque;
import java.util.Iterator;
import java.util.NoSuchElementException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import net.doodleshnookie.weida.core.NativeException;
import net.doodleshnookie.weida.core.Wait;

/**
 * The stream of what arrived on one connection. {@link #receiveAsync()},
 * {@link #receive} and the blocking {@link #iterator()} yield deliveries and
 * nothing else: the connection ending in order ends them ({@code null}, the
 * end of the iteration), and ending because the server said why throws the
 * {@link MqttException} of its reason code. A resumed exchange completing
 * and a stored message the library gave up on are skipped there and
 * returned by {@link #nextEventAsync()}.
 *
 * <p>A receive that is cancelled or times out loses nothing: the take stays
 * in flight in the library, and an event taken in the instant the caller
 * gave up is kept for the next receive. Leaving an iteration early leaves
 * the stream usable.
 */
public final class Events extends MqttHandle implements Iterable<Delivery> {
    /** How long the iterator waits: no timeout (146 years). */
    private static final long FOREVER_NANOS = Long.MAX_VALUE >> 1;

    /** Events taken for a caller that gave up first, handed out before the library is asked again. */
    private final ArrayDeque<Taken> kept = new ArrayDeque<Taken>();

    Events(long ptr) {
        super(Kind.EVENTS, ptr);
    }

    /**
     * The next delivery, or {@code null} once the connection ended in order
     * and every delivery was taken; a server DISCONNECT fails with the kind
     * of its reason code.
     */
    public CompletableFuture<Delivery> receiveAsync() {
        return Wait.onTry(this, new Take() {
            @Override
            Object decide(Taken taken) {
                if (taken.isDelivered()) {
                    return taken.delivery;
                }
                if (taken.isEnd() || taken.isOrderlyEnd()) {
                    return null;
                }
                if (taken.isDisconnected()) {
                    throw taken.error;
                }
                if (taken.isResumed()) {
                    // A completion or an abandoned message: nextEvent's.
                    return SKIP;
                }
                throw taken.unknown();
            }
        });
    }

    /**
     * {@link #receiveAsync}, waiting up to {@code timeout}: where it passes,
     * kind {@code "Timeout"} ({@link MqttException.Code#AGAIN}), and the
     * connection is left alone.
     */
    public Delivery receive(long timeout, TimeUnit unit) throws InterruptedException {
        return Wait.get(Native.LIBRARY, receiveAsync(), timeout, unit);
    }

    /**
     * The next event of any kind: a delivery, an exchange resumed from an
     * earlier connection that completed, or a message the session held from
     * an earlier connection that no longer fits what the server accepts;
     * {@code null} once the connection task finished and every event was
     * taken. The connection ending fails, as in {@link #receiveAsync()},
     * and an orderly end fails with kind {@code "NotConnected"}.
     */
    public CompletableFuture<Event> nextEventAsync() {
        return Wait.onTry(this, new Take() {
            @Override
            Object decide(Taken taken) {
                if (taken.isEnd()) {
                    return null;
                }
                if (taken.isDisconnected()) {
                    throw taken.error;
                }
                return taken.event();
            }
        });
    }

    /** {@link #nextEventAsync}, waiting up to {@code timeout}. */
    public Event nextEvent(long timeout, TimeUnit unit) throws InterruptedException {
        return Wait.get(Native.LIBRARY, nextEventAsync(), timeout, unit);
    }

    /**
     * The deliveries, each waited for with no timeout, until the connection
     * ends in order; a server DISCONNECT is thrown from {@code hasNext()}. An
     * interrupt of the waiting thread ends the wait with kind
     * {@code "Interrupted"}, the interrupt status set again.
     */
    @Override
    public Iterator<Delivery> iterator() {
        return new Iterator<Delivery>() {
            private Delivery next;
            private boolean ended;

            @Override
            public boolean hasNext() {
                if (next == null && !ended) {
                    try {
                        next = Wait.get(Native.LIBRARY, receiveAsync(), FOREVER_NANOS, TimeUnit.NANOSECONDS);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw MqttException.of(NativeException.EINTR);
                    }
                    ended = next == null;
                }
                return next != null;
            }

            @Override
            public Delivery next() {
                if (!hasNext()) {
                    throw new NoSuchElementException("the connection ended");
                }
                Delivery delivery = next;
                next = null;
                return delivery;
            }

            @Override
            public void remove() {
                throw new UnsupportedOperationException("remove");
            }
        };
    }

    /**
     * One take: the kept events first, then the library's, until
     * {@link #decide} returns something other than {@link #SKIP}. What it
     * took for an outcome its caller did not receive goes back to the kept
     * events.
     */
    private abstract class Take extends Wait.Attempt {
        private Taken taken;

        /** The caller's value of {@code taken}, or {@link #SKIP} to take the next; throws the end of the connection. */
        abstract Object decide(Taken taken);

        @Override
        protected Object attempt(long e) {
            while (true) {
                Taken next;
                synchronized (kept) {
                    next = kept.poll();
                }
                if (next == null) {
                    next = Native.eventsNext(e);
                    if (next == null) {
                        taken = null;
                        return Wait.AGAIN;
                    }
                }
                taken = next;
                Object value = decide(next);
                if (value != SKIP) {
                    return value;
                }
            }
        }

        @Override
        protected void unclaimed(Object result, Throwable error) {
            Taken lost = taken;
            if (lost == null || lost.isEnd()) {
                return;
            }
            synchronized (kept) {
                kept.addFirst(lost);
            }
        }
    }

    /** What {@link Take#decide} returns for an event its caller skips. */
    private static final Object SKIP = new Object();

    @Override
    public String toString() {
        return "Events()";
    }
}
