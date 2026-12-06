package net.doodleshnookie.weida.zmq;

import java.util.ArrayDeque;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import net.doodleshnookie.weida.core.Wait;

/**
 * A socket's connection lifecycle as typed events ({@link Socket#monitorAsync}).
 * {@link #recvAsync()} hands out {@link MonitorEvent}s until the monitored
 * socket is gone, which ends the stream: the receive completes with
 * {@code null} rather than failing. A monitor that was not read fast enough
 * holds {@code WEIDA_ZMQ_MONITOR_CAPACITY} events and drops the oldest: the
 * receive that finds that throws kind {@code "EAGAIN"} ({@link
 * ZmqException#expired()} false), and the stream continues. Closing it
 * releases the handle; a monitor never closed is released once the garbage
 * collector finds it unreachable.
 */
public final class Monitor extends ZmqHandle {
    /** Events a receive took and nobody claimed, the next receive's. */
    private final ArrayDeque<MonitorEvent> kept = new ArrayDeque<MonitorEvent>();

    Monitor(long ptr) {
        super(Kind.MONITOR, ptr);
    }

    /** The end of the stream, which the receive answers with {@code null}. */
    private static final Object END = new Object();

    /** The next event, or {@code null} once the monitored socket is gone. */
    public CompletableFuture<MonitorEvent> recvAsync() {
        return Wait.onTry(this, new Wait.Attempt() {
            @Override
            protected Object attempt(long ptr) {
                MonitorEvent event = unkeep();
                if (event != null) {
                    return event;
                }
                Object next = take(ptr);
                if (next == null) {
                    return Wait.AGAIN;
                }
                return next == END ? null : next;
            }

            @Override
            protected void unclaimed(Object result, Throwable error) {
                if (result instanceof MonitorEvent) {
                    keep((MonitorEvent) result);
                }
            }
        });
    }

    /** {@link #recvAsync()}, waiting up to {@code timeout}. */
    public MonitorEvent recv(long timeout, TimeUnit unit) throws InterruptedException {
        return Values.await(Values.nanos(timeout, unit), recvAsync());
    }

    /**
     * {@code ZMQ_DONTWAIT}: the next event if one is queued (kind
     * {@code "EAGAIN"} if not), or {@code null} once the monitored socket is
     * gone.
     */
    public MonitorEvent recvNowait() {
        MonitorEvent event = unkeep();
        if (event != null) {
            return event;
        }
        long ptr = lease();
        Object next;
        try {
            next = take(ptr);
        } finally {
            unlease();
        }
        if (next == null) {
            throw ZmqException.failure(ZmqException.Code.EAGAIN, "EAGAIN", "no event is queued");
        }
        return next == END ? null : (MonitorEvent) next;
    }

    /** One timeout-0 receive: an event, {@link #END}, or {@code null} for nothing yet. */
    private static Object take(long ptr) {
        try {
            return Native.monitorRecv(ptr);
        } catch (ZmqException e) {
            if (e.code() == ZmqException.Code.ENOTSOCK) {
                return END;
            }
            throw e;
        }
    }

    private MonitorEvent unkeep() {
        synchronized (kept) {
            return kept.pollFirst();
        }
    }

    private void keep(MonitorEvent event) {
        synchronized (kept) {
            kept.addFirst(event);
        }
    }

    /** A second receiver of the same stream, which sees the events published from now on. */
    public Monitor resubscribe() {
        long ptr = lease();
        try {
            return new Monitor(Native.monitorResubscribe(ptr));
        } finally {
            unlease();
        }
    }

    /**
     * Renders the same events onto the PAIR socket {@code pair} in libzmq's
     * two-frame {@code inproc://} form, what the zguide's Espresso recipe
     * reads ({@link MonitorEvent#decode} reads it back). Completes when the
     * monitored socket is gone; holds {@code pair} meanwhile. Cancelling it
     * gives {@code pair} back. It serves the events published from this call
     * onwards.
     */
    public CompletableFuture<Void> servePairAsync(final PairSocket pair) {
        Objects.requireNonNull(pair, "pair");
        pair.begin();
        return pair.track(Busy.<Void>op(this, new Busy.Call<Long>() {
            @Override
            Long call() {
                long m = lease();
                try {
                    long p = pair.lease();
                    try {
                        return Native.monitorServePair(m, p);
                    } finally {
                        pair.unlease();
                    }
                } finally {
                    unlease();
                }
            }
        }, Kind.MONITOR_SERVE_PAIR_OP, new Busy.OpWait() {
            @Override
            Object attempt(long op) {
                return Native.monitorServePairOpWait(op) == 1 ? null : Wait.AGAIN;
            }
        }, pair), true);
    }

    /** {@link #servePairAsync}, waiting up to {@code timeout}, which gives {@code pair} back. */
    public void servePair(PairSocket pair, long timeout, TimeUnit unit) throws InterruptedException {
        Values.await(Values.nanos(timeout, unit), servePairAsync(pair));
    }

    @Override
    public String toString() {
        return "Monitor";
    }
}
