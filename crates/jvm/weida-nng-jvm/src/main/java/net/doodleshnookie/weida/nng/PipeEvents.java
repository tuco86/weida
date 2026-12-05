package net.doodleshnookie.weida.nng;

import java.util.Iterator;
import java.util.NoSuchElementException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import net.doodleshnookie.weida.core.Wait;

/**
 * The stream of a socket's pipe events, from {@link NngSocket#pipeEvents()}:
 * the library's pipe-event queue installed as the socket's gate
 * (docs/c/nng.md, "The pipe-event queue"). A synchronous callback cannot
 * cross a C ABI, so {@link PipeEvent.Kind#ADD_PRE}, the event whose answer
 * decides whether a connection becomes a pipe, is a question the
 * application answers on the event; {@code ADD_POST} and {@code REM_POST}
 * are told.
 *
 * <p><b>The stream is served while the operations that need it are
 * awaited.</b> Every wait of this package is registered with its one waiter
 * thread, so a {@link #nextEventAsync()} (or a thread in the
 * {@link #iterator()}) started before {@code socket.dialAsync(..)} waits on
 * the queue's descriptor while the dial waits on its op's, and the question
 * the dial raises is answered while the dial is awaited. A thread that
 * blocks in a dial or a listen and is also the only one that would answer
 * deadlocks the dial until the question's bound rejects the pipe: iterate
 * the stream on its own thread or with futures. The bound (the handshake
 * timeout's default unless given) makes that a rejected pipe, not a hang.
 *
 * <p>A wait for an event that is cancelled or times out loses nothing: the
 * take stays in flight in the library, and an event taken in the instant the
 * caller gave up is the next one's. {@link #close()} removes the gate from
 * its socket, then drops the queue (a queue dropped while installed would
 * reject every new pipe), and ends a waiting {@link #nextEventAsync()} with
 * kind {@code "Closed"} and a waiting iteration with its end.
 */
public final class PipeEvents extends NngHandle implements Iterable<PipeEvent> {
    /** How long the iterator waits: no timeout (146 years). */
    private static final long FOREVER_NANOS = Long.MAX_VALUE >> 1;

    private final NngSocket socket;
    private final Take.Kept kept = new Take.Kept();
    private boolean detached;

    PipeEvents(NngSocket socket, long queue) {
        super(Kind.PIPE_QUEUE, queue);
        this.socket = socket;
    }

    /** The next event. Kind {@code "Closed"} once the stream was closed. */
    public CompletableFuture<PipeEvent> nextEventAsync() {
        return Wait.onTry(this, new Take(kept) {
            @Override
            Object take(long q) {
                long e = Native.pipeQueueRecv(q);
                return e == 0 ? null : event(e);
            }
        });
    }

    /**
     * {@link #nextEventAsync}, waiting up to {@code timeout}: where it passes,
     * kind {@code "ETIMEDOUT"}, and the queue is left alone (nothing was
     * consumed, and the next call waits again).
     */
    public PipeEvent nextEvent(long timeout, TimeUnit unit) throws InterruptedException {
        return Wait.get(Native.LIBRARY, nextEventAsync(), timeout, unit);
    }

    /** The event of the C handle {@code e}: a question keeps it, a told event drops it. */
    private static PipeEvent event(long e) {
        PipeEvent.Question question = new PipeEvent.Question(e);
        try {
            PipeEvent.Kind kind = PipeEvent.Kind.of(Native.pipeEventKind(e));
            PipeInfo pipe = Native.pipeEventInfo(e);
            if (kind == PipeEvent.Kind.ADD_PRE) {
                return new PipeEvent(kind, pipe, question);
            }
            question.close();
            return new PipeEvent(kind, pipe, null);
        } catch (RuntimeException | Error failed) {
            question.close();
            throw failed;
        }
    }

    /**
     * The events, each waited for with no timeout, until the stream is
     * closed. An interrupt of the waiting thread ends the wait with kind
     * {@code "EINTR"}, the interrupt status set again.
     */
    @Override
    public Iterator<PipeEvent> iterator() {
        return new Iterator<PipeEvent>() {
            private PipeEvent next;
            private boolean ended;

            @Override
            public boolean hasNext() {
                if (next == null && !ended) {
                    try {
                        next = Wait.get(Native.LIBRARY, nextEventAsync(), FOREVER_NANOS, TimeUnit.NANOSECONDS);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw NngException.of(NngException.Code.INTR,
                                "the thread waiting for a pipe event was interrupted");
                    } catch (NngException e) {
                        if (e.code() != NngException.Code.CLOSED) {
                            throw e;
                        }
                        ended = true;
                    }
                }
                return next != null;
            }

            @Override
            public PipeEvent next() {
                if (!hasNext()) {
                    throw new NoSuchElementException("the stream was closed");
                }
                PipeEvent event = next;
                next = null;
                return event;
            }

            @Override
            public void remove() {
                throw new UnsupportedOperationException("remove");
            }
        };
    }

    /**
     * The told events ({@code ADD_POST}, {@code REM_POST}) not queued because
     * the stream held {@link Nng#PIPE_QUEUE_CAPACITY} of them unread.
     */
    public long dropped() {
        long q = lease();
        try {
            return Native.pipeQueueDropped(q);
        } finally {
            unlease();
        }
    }

    /**
     * Removes the gate from its socket, then drops the queue; a waiting
     * {@link #nextEventAsync()} ends with kind {@code "Closed"}. A second
     * close does nothing.
     */
    @Override
    public void close() {
        synchronized (this) {
            if (detached) {
                return;
            }
            detached = true;
        }
        socket.removeGate(this);
        super.close();
    }

    @Override
    public String toString() {
        return "PipeEvents()";
    }
}
