package net.doodleshnookie.weida.zmq;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ForkJoinPool;
import java.util.function.BiConsumer;
import java.util.function.Supplier;
import net.doodleshnookie.weida.core.Wait;

/**
 * What a socket and a half have in common: the operations of the shapes
 * (a receive, three kinds of send, subscriptions, a split, ...), each
 * calling the glue's native of that shape with this port's index. The
 * public classes expose the ones their type has.
 *
 * <p>Every operation counts as in flight until its future completes. A
 * socket's {@link Socket#close()} is libzmq's {@code zmq_close}: it ends
 * what is in flight with kind {@code "ENOTSOCK"}, refuses every later call
 * with the same kind, and releases the handle once nothing is in flight any
 * more. A split retires the object the same way, with its own words.
 */
abstract class Port extends ZmqHandle {
    /** The index of the type in {@link Native#ports()}. */
    final int port;
    private final int sendOpKind;
    private final Object lock = new Object();
    /** Why the object takes no call any more, {@code null} while it does. */
    private String retired;
    /** Whether the handle is released once {@link #inflight} is 0: a {@code zmq_close} happened. */
    private boolean closing;
    private int inflight;
    /** The ops in flight (sends, binds, devices), which a split lets run to their end. */
    private final Set<CompletableFuture<?>> ops =
            Collections.newSetFromMap(new IdentityHashMap<CompletableFuture<?>, Boolean>());
    /** Messages a receive took and nobody claimed, the next receive's: one queue per receive. */
    private final ArrayDeque<Multipart> kept = new ArrayDeque<Multipart>();
    private final ArrayDeque<Multipart> keptForwarded = new ArrayDeque<Multipart>();

    Port(int port, int kind, int sendOpKind, long ptr) {
        super(kind, ptr);
        this.port = port;
        this.sendOpKind = sendOpKind;
    }

    // ---- in flight ----

    /** The ENOTSOCK of a retired object. */
    static ZmqException notSocket(String why) {
        return ZmqException.failure(ZmqException.Code.ENOTSOCK, "ENOTSOCK", why);
    }

    /** Counts one operation in flight; throws kind {@code "ENOTSOCK"} once the object is retired. */
    final void begin() {
        synchronized (lock) {
            if (retired != null) {
                throw notSocket(retired);
            }
            inflight++;
        }
    }

    /** Counts {@code future}, begun with {@link #begin()}, as in flight until it completes. */
    final <T> CompletableFuture<T> track(final CompletableFuture<T> future, boolean op) {
        if (op) {
            synchronized (lock) {
                ops.add(future);
            }
        }
        future.whenComplete(new BiConsumer<T, Throwable>() {
            @Override
            public void accept(T value, Throwable failed) {
                end(future);
            }
        });
        return future;
    }

    /** One operation less in flight: the handle is released when it was the last one after a close. */
    final void end(CompletableFuture<?> future) {
        boolean release;
        synchronized (lock) {
            if (future != null) {
                ops.remove(future);
            }
            inflight--;
            release = closing && inflight == 0;
        }
        if (release) {
            releaseHandle();
        }
    }

    /**
     * Retires the object with {@code why} and, when {@code close}, releases
     * the handle as soon as nothing is in flight; false when it was retired
     * already.
     */
    final boolean retire(String why, boolean close) {
        synchronized (lock) {
            if (retired != null) {
                return false;
            }
            retired = why;
            closing = close;
            return true;
        }
    }

    /** After a {@code zmq_close}: releases the handle if nothing is in flight. */
    final void closed() {
        boolean release;
        synchronized (lock) {
            release = inflight == 0;
        }
        if (release) {
            releaseHandle();
        }
    }

    /** {@link net.doodleshnookie.weida.core.Handle#close()}, whatever the subclass made of {@code close()}. */
    final void releaseHandle() {
        super.close();
    }

    /**
     * A future that completes when one of the ops in flight on {@code ports}
     * completes, {@code null} when none is: what a call that found one of
     * them held waits for.
     */
    static CompletableFuture<Object> released(Port... ports) {
        List<CompletableFuture<?>> pending = new ArrayList<CompletableFuture<?>>();
        for (Port port : ports) {
            if (port == null) {
                continue;
            }
            synchronized (port.lock) {
                for (CompletableFuture<?> op : port.ops) {
                    if (!op.isDone()) {
                        pending.add(op);
                    }
                }
            }
        }
        return pending.isEmpty() ? null : CompletableFuture.anyOf(pending.toArray(new CompletableFuture<?>[0]));
    }

    // ---- plain calls ----

    /** A plain call on the pointer, under a lease. */
    abstract static class Plain<T> {
        abstract T call(long ptr);
    }

    /** {@code plain} once no op in flight holds the socket ({@link Busy#ready}), counted in flight. */
    final <T> CompletableFuture<T> plain(final Plain<T> plain) {
        begin();
        return track(Busy.ready(new Busy.Call<T>() {
            @Override
            T call() {
                long ptr = lease();
                try {
                    return plain.call(ptr);
                } finally {
                    unlease();
                }
            }
        }, this), false);
    }

    /**
     * {@code plain} now, {@code ZMQ_DONTWAIT}'s way: a socket an op in flight
     * holds is the library's EAGAIN with {@code busy} as its words.
     */
    final <T> T now(Plain<T> plain, String busy) {
        begin();
        try {
            long ptr = lease();
            try {
                return plain.call(ptr);
            } finally {
                unlease();
            }
        } catch (ZmqException e) {
            if (e.busy()) {
                throw ZmqException.failure(ZmqException.Code.EAGAIN, "EAGAIN", busy);
            }
            throw e;
        } finally {
            end(null);
        }
    }

    // ---- receiving ----

    /**
     * The next message: one this object's receives kept, else a timeout-0
     * try of the native, watched on the descriptor while nothing is queued.
     * Holds nothing while it waits, so a send on the same socket proceeds.
     * A message taken in the instant the wait ends (cancelled, timed out) is
     * kept for the next receive.
     */
    final CompletableFuture<Multipart> takeAsync(final boolean forwarded) {
        begin();
        return track(Wait.<Multipart>onTry(this, new Wait.Attempt() {
            @Override
            protected Object attempt(long ptr) {
                Multipart message = unkeep(forwarded);
                if (message != null) {
                    return message;
                }
                byte[][] frames = forwarded ? Native.portRecvForwarded(port, ptr) : Native.portRecv(port, ptr);
                return frames == null ? Wait.AGAIN : new Multipart(frames, true);
            }

            @Override
            protected void unclaimed(Object result, Throwable error) {
                if (result instanceof Multipart) {
                    keep((Multipart) result, forwarded);
                }
            }
        }), false);
    }

    /** {@code ZMQ_DONTWAIT}'s receive: the next message, or the library's EAGAIN. */
    final Multipart takeNow(final boolean forwarded) {
        return now(new Plain<Multipart>() {
            @Override
            Multipart call(long ptr) {
                Multipart message = unkeep(forwarded);
                if (message != null) {
                    return message;
                }
                byte[][] frames = forwarded ? Native.portRecvForwarded(port, ptr) : Native.portRecv(port, ptr);
                if (frames == null) {
                    throw ZmqException.failure(ZmqException.Code.EAGAIN, "EAGAIN", "no message is queued");
                }
                return new Multipart(frames, true);
            }
        }, "another call holds the socket");
    }

    private Multipart unkeep(boolean forwarded) {
        synchronized (kept) {
            return (forwarded ? keptForwarded : kept).pollFirst();
        }
    }

    private void keep(Multipart message, boolean forwarded) {
        synchronized (kept) {
            (forwarded ? keptForwarded : kept).addFirst(message);
        }
    }

    // ---- sending ----

    /** The send op of a transmitting port: completes once the message is queued. */
    final CompletableFuture<Void> transmit(Multipart message) {
        return sendOp(message, new Busy.OpWait() {
            @Override
            Object attempt(long op) {
                return Native.portSendOpWait(port, op) < 0 ? Wait.AGAIN : null;
            }
        });
    }

    /** The send op of a reporting port: what became of the message. */
    final CompletableFuture<Sent> report(Multipart message) {
        return sendOp(message, new Busy.OpWait() {
            @Override
            Object attempt(long op) {
                int sent = Native.portSendOpWait(port, op);
                if (sent < 0) {
                    return Wait.AGAIN;
                }
                return new Sent(sent == Ports.SENT_QUEUED);
            }
        });
    }

    private <T> CompletableFuture<T> sendOp(Multipart message, Busy.OpWait waiting) {
        final byte[][] frames = Values.frames(message);
        begin();
        return track(Busy.<T>op(this, new Busy.Call<Long>() {
            @Override
            Long call() {
                long ptr = lease();
                try {
                    return Native.portSend(port, ptr, frames);
                } finally {
                    unlease();
                }
            }
        }, sendOpKind, waiting, this), true);
    }

    /** {@code ZMQ_DONTWAIT}'s send of a transmitting port. */
    final void transmitNow(Multipart message) {
        final byte[][] frames = Values.frames(message);
        now(new Plain<Void>() {
            @Override
            Void call(long ptr) {
                Native.portTrySend(port, ptr, frames);
                return null;
            }
        }, "another call holds the socket");
    }

    /** {@code ZMQ_DONTWAIT}'s send of a reporting port. */
    final Sent reportNow(Multipart message) {
        final byte[][] frames = Values.frames(message);
        return now(new Plain<Sent>() {
            @Override
            Sent call(long ptr) {
                return new Sent(Native.portTrySend(port, ptr, frames) == Ports.SENT_QUEUED);
            }
        }, "another call holds the socket");
    }

    private Plain<Published> publishing(Multipart message) {
        final byte[][] frames = Values.frames(message);
        return new Plain<Published>() {
            @Override
            Published call(long ptr) {
                return Published.of(Native.portPublish(port, ptr, frames));
            }
        };
    }

    /** A publish, which never waits for room: only for a socket an op in flight holds. */
    final CompletableFuture<Published> publish(Multipart message) {
        return plain(publishing(message));
    }

    final Published publishNow(Multipart message) {
        return now(publishing(message), "another call holds the socket");
    }

    // ---- subscriptions, routing, flags ----

    final CompletableFuture<Void> subscription(byte[] prefix, final boolean cancel) {
        final byte[] p = Values.bytes("prefix", prefix);
        return plain(new Plain<Void>() {
            @Override
            Void call(long ptr) {
                Native.portSubscribe(port, ptr, p, cancel);
                return null;
            }
        });
    }

    final CompletableFuture<List<byte[]>> subscriptionList() {
        return plain(new Plain<List<byte[]>>() {
            @Override
            List<byte[]> call(long ptr) {
                return Collections.unmodifiableList(Arrays.asList(Native.portSubscriptions(port, ptr)));
            }
        });
    }

    final CompletableFuture<Long> countSubscribers() {
        return plain(new Plain<Long>() {
            @Override
            Long call(long ptr) {
                return Native.portSubscriberCount(port, ptr);
            }
        });
    }

    final CompletableFuture<Boolean> wants(byte[] topic) {
        final byte[] t = Values.bytes("topic", topic);
        return plain(new Plain<Boolean>() {
            @Override
            Boolean call(long ptr) {
                return Native.portAnybodyWants(port, ptr, t);
            }
        });
    }

    final CompletableFuture<List<RoutingKey>> routingTable() {
        return plain(new Plain<List<RoutingKey>>() {
            @Override
            List<RoutingKey> call(long ptr) {
                return Collections.unmodifiableList(Arrays.asList(Native.portRoutingKeys(port, ptr)));
            }
        });
    }

    final CompletableFuture<Void> refusal(String reason) {
        final String why = Values.text("reason", reason);
        return plain(new Plain<Void>() {
            @Override
            Void call(long ptr) {
                Native.portRefuse(port, ptr, why);
                return null;
            }
        });
    }

    // ---- the split ----

    static final String SPLIT =
            "this socket was split into a sending and a receiving half; use the halves split returned";

    /**
     * The handles of the two halves: retires this object at once (every
     * later call is kind {@code "ENOTSOCK"} naming the split), lets the ops
     * in flight on it run to their end, then consumes the handle (a receive
     * waiting on it ends with kind {@code "Closed"}) and splits it off the
     * caller's thread, since the library's split waits for an op in flight.
     */
    final CompletableFuture<long[]> splitHandles() {
        final List<CompletableFuture<?>> pending;
        synchronized (lock) {
            if (retired != null) {
                return Busy.failed(notSocket(retired));
            }
            retired = SPLIT;
            pending = new ArrayList<CompletableFuture<?>>(ops);
        }
        final CompletableFuture<long[]> halves = new CompletableFuture<long[]>();
        CompletableFuture.allOf(pending.toArray(new CompletableFuture<?>[0])).whenComplete(
                new BiConsumer<Void, Throwable>() {
                    @Override
                    public void accept(Void value, Throwable failed) {
                        CompletableFuture.supplyAsync(new Supplier<long[]>() {
                            @Override
                            public long[] get() {
                                return Native.portSplit(port, consume());
                            }
                        }, ForkJoinPool.commonPool()).whenComplete(new BiConsumer<long[], Throwable>() {
                            @Override
                            public void accept(long[] made, Throwable error) {
                                if (error != null) {
                                    halves.completeExceptionally(Busy.cause(error));
                                } else {
                                    halves.complete(made);
                                }
                            }
                        });
                    }
                });
        return halves;
    }
}
