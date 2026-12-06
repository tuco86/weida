package net.doodleshnookie.weida.amqp;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.BiConsumer;
import net.doodleshnookie.weida.core.NativeException;
import net.doodleshnookie.weida.core.Wait;

/**
 * One link ({@link Session#attachAsync}), and the stream of its deliveries:
 * {@code for (Delivery d : link)} is the receive loop, and it ends when the
 * link detaches; leaving it early leaves the link usable. Every operation
 * exists twice, as on a {@link Connection}. The reads wait, a millisecond at
 * a time, while an operation of the link runs: the library answers them
 * again rather than waiting behind it.
 *
 * <p>A receive ({@link #nextDeliveryAsync()}, {@link #nextEventAsync()})
 * that is cancelled or times out loses nothing: the take stays in flight in
 * the library, and what was taken in the instant the caller gave up is kept
 * for the next receive. An outcome a cancelled {@link #settledAsync} took
 * is kept for the next {@code settled} of that delivery.
 */
public final class Link extends AmqpHandle implements Iterable<Delivery> {
    /** The session it was attached on, kept as long as the link is. */
    private final Session session;
    /** Events taken for a caller that gave up first, handed out before the library is asked again. */
    private final ArrayDeque<LinkEvent> kept = new ArrayDeque<LinkEvent>();
    /** Outcomes a given-up {@code settled} took, by delivery-id, for the next {@code settled} of it. */
    private final Map<Long, Outcome> restored = new HashMap<Long, Outcome>();
    /** The ops of the {@code settled} waits in flight, closed with the link; guarded by itself. */
    private final Set<SettledOp> settling = new HashSet<SettledOp>();
    /** Set once {@link #close()} ran; guarded by {@link #settling}. */
    private boolean closing;

    Link(long ptr, Session session) {
        super(Kind.LINK, ptr);
        this.session = session;
    }

    /** The session the link was attached on. */
    public Session session() {
        return session;
    }

    // ---- reads ----

    /** The link's name, which is its identity between the two containers. */
    public String name() {
        long l = acquire();
        try {
            return Native.linkName(l);
        } finally {
            release();
        }
    }

    public Role role() {
        long l = acquire();
        try {
            return Role.of(Native.linkRole(l));
        } finally {
            release();
        }
    }

    /** This end's handle: the number it writes into every frame it sends. */
    public long outputHandle() {
        long l = acquire();
        try {
            return Native.linkOutputHandle(l);
        } finally {
            release();
        }
    }

    /**
     * The peer's handle, empty before the answering {@code attach}: a
     * different number in general, which is why the answer is correlated by
     * name.
     */
    public OptionalLong inputHandle() {
        return Values.optional(read(new Read() {
            @Override
            long call(long ptr) {
                return Native.linkInputHandle(ptr);
            }
        }, Native.AGAIN_NUMBER));
    }

    /** What the answering {@code attach} said, or {@code null} before it. */
    public Negotiated negotiated() {
        long n = read(new Read() {
            @Override
            long call(long ptr) {
                return Native.linkNegotiated(ptr);
            }
        }, 0);
        return n == Native.NONE ? null : Negotiated.take(n);
    }

    /** The source the peer says is in place, or {@code null} before the answering attach or where it gave none. */
    public Source remoteSource() {
        return Source.takeOptional(read(new Read() {
            @Override
            long call(long ptr) {
                return Native.linkRemoteSource(ptr);
            }
        }, 0));
    }

    /** The target the peer says is in place, as {@link #remoteSource()}. */
    public Target remoteTarget() {
        return Target.takeOptional(read(new Read() {
            @Override
            long call(long ptr) {
                return Native.linkRemoteTarget(ptr);
            }
        }, 0));
    }

    /** This link's credit. */
    public Credit credit() {
        return Credit.take(read(new Read() {
            @Override
            long call(long ptr) {
                return Native.linkCredit(ptr);
            }
        }, 0));
    }

    /** Where the link is. */
    public LinkState state() {
        long state = read(new Read() {
            @Override
            long call(long ptr) {
                return Native.linkGetState(ptr);
            }
        }, 0);
        try {
            return LinkState.of(Native.linkStateKind(state));
        } finally {
            Native.release(Kind.LINK_STATE, state);
        }
    }

    /**
     * Whether a message could go out right now. Three conditions because the
     * protocol has three: attached, link credit, and room in the session
     * window; a generous grant with a full window sends nothing.
     */
    public boolean maySend() {
        return read(new Read() {
            @Override
            long call(long ptr) {
                return Native.linkMaySend(ptr);
            }
        }, -1) == 1;
    }

    /**
     * The deliveries this end still holds state for, in delivery-id order.
     * Empty is the answer an application usually wants: nothing outstanding
     * in either direction.
     */
    public List<Pending> unsettled() {
        return Pending.takeAll(read(new Read() {
            @Override
            long call(long ptr) {
                return Native.linkUnsettled(ptr);
            }
        }, 0));
    }

    // ---- credit ----

    /**
     * A receiver: grants credit for {@code credit} more messages, an
     * unsigned 32-bit value. Sets rather than adds: what goes on the wire is
     * the absolute limit, so granting 10 twice grants 10.
     */
    public CompletableFuture<Void> grantCreditAsync(long credit) {
        final long n = Values.u32("credit", credit);
        return run(Kind.LINK_GRANT_CREDIT_OP, new Step() {
            @Override
            long call(long ptr) {
                return Native.linkGrantCredit(ptr, n);
            }

            @Override
            int poll(long op) {
                return Native.grantCreditOpWait(op);
            }
        });
    }

    /** {@link #grantCreditAsync}, waiting up to {@code timeout}. */
    public void grantCredit(long credit, long timeout, TimeUnit unit) throws InterruptedException {
        get(grantCreditAsync(credit), timeout, unit);
    }

    /**
     * A receiver: asks the sender to drain: consume the credit that is left
     * and report, which turns "wait for a message" into "wait for a definite
     * answer".
     */
    public CompletableFuture<Void> drainAsync() {
        return run(Kind.LINK_DRAIN_OP, new Step() {
            @Override
            long call(long ptr) {
                return Native.linkDrain(ptr);
            }

            @Override
            int poll(long op) {
                return Native.drainOpWait(op);
            }
        });
    }

    /** {@link #drainAsync}, waiting up to {@code timeout}. */
    public void drain(long timeout, TimeUnit unit) throws InterruptedException {
        get(drainAsync(), timeout, unit);
    }

    /**
     * A receiver: stops the link with {@code flow(link-credit=0, echo=true)}.
     * Transfers already in flight may still arrive; the echoed flow is the
     * marker after which no further transfer will come.
     */
    public CompletableFuture<Void> stopAsync() {
        return run(Kind.LINK_STOP_OP, new Step() {
            @Override
            long call(long ptr) {
                return Native.linkStop(ptr);
            }

            @Override
            int poll(long op) {
                return Native.stopOpWait(op);
            }
        });
    }

    /** {@link #stopAsync}, waiting up to {@code timeout}. */
    public void stop(long timeout, TimeUnit unit) throws InterruptedException {
        get(stopAsync(), timeout, unit);
    }

    /**
     * A receiver: grows the session's incoming window back and tells the
     * peer ({@link Session#flowAsync} for the link that holds the credit).
     */
    public CompletableFuture<Void> replenishSessionWindowAsync() {
        return run(Kind.LINK_REPLENISH_SESSION_WINDOW_OP, new Step() {
            @Override
            long call(long ptr) {
                return Native.linkReplenishSessionWindow(ptr);
            }

            @Override
            int poll(long op) {
                return Native.replenishSessionWindowOpWait(op);
            }
        });
    }

    /** {@link #replenishSessionWindowAsync}, waiting up to {@code timeout}. */
    public void replenishSessionWindow(long timeout, TimeUnit unit) throws InterruptedException {
        get(replenishSessionWindowAsync(), timeout, unit);
    }

    // ---- sending ----

    /**
     * A sender: sends one message and completes with its terminal state: an
     * {@link Outcome}, or {@code null} on a link whose snd-settle-mode is
     * {@code settled}, where the sender forgets the delivery as it sends it
     * and no answer is coming. Cancelling the future cancels the send, or,
     * once the message is on the wire, the wait for its outcome, which is
     * then kept for {@link #settledAsync}.
     */
    public CompletableFuture<Outcome> sendAsync(Message message) {
        return settling(sendNowaitAsync(message));
    }

    /** {@link #sendAsync(Message)} of {@code new Message(body)}: one {@code data} section. */
    public CompletableFuture<Outcome> sendAsync(byte[] body) {
        return sendAsync(new Message(body));
    }

    /** {@link #sendAsync(Message)}, waiting up to {@code timeout}. */
    public Outcome send(Message message, long timeout, TimeUnit unit) throws InterruptedException {
        return get(sendAsync(message), timeout, unit);
    }

    /** {@link #sendAsync(byte[])}, waiting up to {@code timeout}. */
    public Outcome send(byte[] body, long timeout, TimeUnit unit) throws InterruptedException {
        return get(sendAsync(body), timeout, unit);
    }

    /**
     * A sender: sends one message without waiting for its outcome,
     * completing once it is on the wire with its delivery-id, tag and
     * frames, for a caller that wants many in flight and waits for each with
     * {@link #settledAsync}. The credit and the window still bound how many
     * are in flight.
     */
    public CompletableFuture<Sent> sendNowaitAsync(final Message message) {
        Objects.requireNonNull(message, "message");
        return Wait.onOp(Native.LIBRARY, this, Kind.LINK_SEND_OP, new Wait.OpAttempt() {
            @Override
            protected long start() {
                long m = message.build();
                try {
                    long l = acquire();
                    try {
                        return Native.linkSend(l, m);
                    } finally {
                        release();
                    }
                } finally {
                    Native.release(Kind.MESSAGE, m);
                }
            }

            @Override
            protected Object attempt(long op) {
                long s = Native.sendOpWait(op);
                return s == 0 ? Wait.AGAIN : Sent.take(s);
            }
        });
    }

    /** {@link #sendNowaitAsync}, waiting up to {@code timeout}. */
    public Sent sendNowait(Message message, long timeout, TimeUnit unit) throws InterruptedException {
        return get(sendNowaitAsync(message), timeout, unit);
    }

    /**
     * A sender: sends the octets of an encoded message as they are (a
     * forwarder's send: the bare message is not re-encoded; the array is
     * read when the send starts), and completes with its terminal state as
     * {@link #sendAsync(Message)} does.
     */
    public CompletableFuture<Outcome> sendPayloadAsync(final byte[] payload) {
        Objects.requireNonNull(payload, "payload");
        return settling(Wait.<Sent>onOp(Native.LIBRARY, this, Kind.LINK_SEND_PAYLOAD_OP, new Wait.OpAttempt() {
            @Override
            protected long start() {
                long l = acquire();
                try {
                    return Native.linkSendPayload(l, payload);
                } finally {
                    release();
                }
            }

            @Override
            protected Object attempt(long op) {
                long s = Native.sendPayloadOpWait(op);
                return s == 0 ? Wait.AGAIN : Sent.take(s);
            }
        }));
    }

    /** {@link #sendPayloadAsync}, waiting up to {@code timeout}. */
    public Outcome sendPayload(byte[] payload, long timeout, TimeUnit unit) throws InterruptedException {
        return get(sendPayloadAsync(payload), timeout, unit);
    }

    /** {@code sending}, and then the wait for its outcome unless it was sent settled. */
    private CompletableFuture<Outcome> settling(final CompletableFuture<Sent> sending) {
        final Chained<Outcome> out = new Chained<Outcome>();
        out.running(sending);
        sending.whenComplete(new BiConsumer<Sent, Throwable>() {
            @Override
            public void accept(Sent sent, Throwable error) {
                if (error != null) {
                    out.completeExceptionally(cause(error));
                    return;
                }
                if (sent.settled()) {
                    out.complete(null);
                    return;
                }
                if (out.isDone()) {
                    return;
                }
                final long id = sent.deliveryId();
                CompletableFuture<Outcome> outcome = settledAsync(id);
                out.running(outcome);
                outcome.whenComplete(new BiConsumer<Outcome, Throwable>() {
                    @Override
                    public void accept(Outcome result, Throwable failure) {
                        if (failure != null) {
                            out.completeExceptionally(cause(failure));
                        } else if (!out.complete(result)) {
                            restore(id, result);
                        }
                    }
                });
            }
        });
        return out;
    }

    /** A future of waits in a row: cancelling it cancels the one that runs. */
    private static final class Chained<T> extends CompletableFuture<T> {
        private CompletableFuture<?> current;

        void running(CompletableFuture<?> step) {
            synchronized (this) {
                current = step;
            }
            if (isCancelled()) {
                step.cancel(false);
            }
        }

        @Override
        public boolean cancel(boolean mayInterruptIfRunning) {
            boolean cancelled = super.cancel(mayInterruptIfRunning);
            if (cancelled) {
                CompletableFuture<?> step;
                synchronized (this) {
                    step = current;
                }
                step.cancel(mayInterruptIfRunning);
            }
            return cancelled;
        }
    }

    /** The op of one {@code settled} wait: a handle of its own, so that what it took can be salvaged. */
    private static final class SettledOp extends AmqpHandle {
        SettledOp(long ptr) {
            super(Kind.LINK_SETTLED_OP, ptr);
        }
    }

    /**
     * Waits for one delivery's terminal state. Fails with kind
     * {@code "Configuration"} for a delivery this end is not holding
     * (settled on send, already settled, or never sent from here), because
     * waiting for an answer that cannot arrive is the one thing a request
     * API must not let a caller do. An outcome that arrived as a cancelled
     * or timed-out wait gave up is kept for the next {@code settled} of that
     * delivery.
     */
    public CompletableFuture<Outcome> settledAsync(long deliveryId) {
        final long id = Values.u32("deliveryId", deliveryId);
        synchronized (restored) {
            Outcome kept = restored.remove(id);
            if (kept != null) {
                return CompletableFuture.completedFuture(kept);
            }
        }
        final SettledOp op;
        try {
            long l = acquire();
            try {
                op = new SettledOp(Native.linkSettled(l, id));
            } finally {
                release();
            }
        } catch (NativeException e) {
            CompletableFuture<Outcome> failed = new CompletableFuture<Outcome>();
            failed.completeExceptionally(e);
            return failed;
        }
        synchronized (settling) {
            if (closing) {
                op.close();
                CompletableFuture<Outcome> failed = new CompletableFuture<Outcome>();
                failed.completeExceptionally(AmqpException.of(NativeException.ECLOSED));
                return failed;
            }
            settling.add(op);
        }
        CompletableFuture<Outcome> future = Wait.onTry(op, new Wait.Attempt() {
            @Override
            protected Object attempt(long p) {
                long o = Native.settledOpWait(p);
                return o == 0 ? Wait.AGAIN : Outcome.take(o);
            }

            @Override
            protected void unclaimed(Object result, Throwable error) {
                if (result instanceof Outcome) {
                    restore(id, (Outcome) result);
                }
            }
        });
        future.whenComplete(new BiConsumer<Outcome, Throwable>() {
            @Override
            public void accept(Outcome outcome, Throwable error) {
                if (error != null) {
                    salvage(op, id);
                }
                synchronized (settling) {
                    settling.remove(op);
                }
                op.close();
            }
        });
        return future;
    }

    /** {@link #settledAsync}, waiting up to {@code timeout}. */
    public Outcome settled(long deliveryId, long timeout, TimeUnit unit) throws InterruptedException {
        return get(settledAsync(deliveryId), timeout, unit);
    }

    /** The outcome a given-up {@code settled} op holds, if any, kept for the next {@code settled}. */
    private void salvage(SettledOp op, long id) {
        try {
            long p = op.lease();
            try {
                long o = Native.settledOpWait(p);
                if (o != 0) {
                    restore(id, Outcome.take(o));
                }
            } finally {
                op.unlease();
            }
        } catch (NativeException e) {
            // Closed with the link, or the op's own failure: it holds nothing.
        }
    }

    private void restore(long id, Outcome outcome) {
        synchronized (restored) {
            restored.put(id, outcome);
        }
    }

    // ---- receiving ----

    /**
     * A receiver: the next delivery, or {@code null} once the link has
     * detached and every delivery was taken. A wait that is cancelled or
     * times out loses nothing: the take stays in flight in the library and
     * the next call gets the delivery.
     */
    public CompletableFuture<Delivery> nextDeliveryAsync() {
        return Wait.onTry(this, new Wait.Attempt() {
            @Override
            protected Object attempt(long l) {
                synchronized (kept) {
                    for (Iterator<LinkEvent> i = kept.iterator(); i.hasNext();) {
                        LinkEvent event = i.next();
                        if (event.type() == LinkEvent.Type.DELIVERY) {
                            i.remove();
                            return event.delivery();
                        }
                    }
                }
                long d = Native.linkNextDelivery(l);
                if (d == 0) {
                    return Wait.AGAIN;
                }
                return d == Native.NONE ? null : Delivery.take(d);
            }

            @Override
            protected void unclaimed(Object result, Throwable error) {
                if (result instanceof Delivery) {
                    synchronized (kept) {
                        kept.addFirst(LinkEvent.of((Delivery) result));
                    }
                }
            }
        });
    }

    /** {@link #nextDeliveryAsync()}, waiting up to {@code timeout}: where it passes, kind {@code "Timeout"}. */
    public Delivery nextDelivery(long timeout, TimeUnit unit) throws InterruptedException {
        return get(nextDeliveryAsync(), timeout, unit);
    }

    /**
     * The deliveries, each waited for with no timeout, until the link has
     * detached. An interrupt of the waiting thread ends the wait with kind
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
                    next = forever(nextDeliveryAsync());
                    ended = next == null;
                }
                return next != null;
            }

            @Override
            public Delivery next() {
                if (!hasNext()) {
                    throw new NoSuchElementException("the link detached");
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
     * The next event of any type: a delivery, an outcome (the peer's answer
     * to a delivery this end sent), a flow (the peer's credit) or the link
     * having detached; {@code null} once the link has detached and every
     * event was taken. Reading an outcome here is what takes it: a send or
     * {@code settled} waiting for the same delivery then has nothing to wait
     * for, so one link is read either way, not both.
     */
    public CompletableFuture<LinkEvent> nextEventAsync() {
        return Wait.onTry(this, new Wait.Attempt() {
            @Override
            protected Object attempt(long l) {
                synchronized (kept) {
                    LinkEvent event = kept.poll();
                    if (event != null) {
                        return event;
                    }
                }
                long e = Native.linkNextEvent(l);
                if (e == 0) {
                    return Wait.AGAIN;
                }
                return e == Native.NONE ? null : LinkEvent.take(e);
            }

            @Override
            protected void unclaimed(Object result, Throwable error) {
                if (result instanceof LinkEvent) {
                    synchronized (kept) {
                        kept.addFirst((LinkEvent) result);
                    }
                }
            }
        });
    }

    /** {@link #nextEventAsync()}, waiting up to {@code timeout}: where it passes, kind {@code "Timeout"}. */
    public LinkEvent nextEvent(long timeout, TimeUnit unit) throws InterruptedException {
        return get(nextEventAsync(), timeout, unit);
    }

    /** The link's events, each waited for with no timeout, until it has detached. */
    public Iterable<LinkEvent> events() {
        return new Iterable<LinkEvent>() {
            @Override
            public Iterator<LinkEvent> iterator() {
                return new Iterator<LinkEvent>() {
                    private LinkEvent next;
                    private boolean ended;

                    @Override
                    public boolean hasNext() {
                        if (next == null && !ended) {
                            next = forever(nextEventAsync());
                            ended = next == null;
                        }
                        return next != null;
                    }

                    @Override
                    public LinkEvent next() {
                        if (!hasNext()) {
                            throw new NoSuchElementException("the link detached");
                        }
                        LinkEvent event = next;
                        next = null;
                        return event;
                    }

                    @Override
                    public void remove() {
                        throw new UnsupportedOperationException("remove");
                    }
                };
            }
        };
    }

    // ---- settling ----

    /** A receiver: accepts a delivery: the message was processed and the sender may retire it. */
    public CompletableFuture<Void> acceptAsync(long deliveryId) {
        final long id = Values.u32("deliveryId", deliveryId);
        return run(Kind.LINK_ACCEPT_OP, new Step() {
            @Override
            long call(long ptr) {
                return Native.linkAccept(ptr, id);
            }

            @Override
            int poll(long op) {
                return Native.acceptOpWait(op);
            }
        });
    }

    /** {@link #acceptAsync}, waiting up to {@code timeout}. */
    public void accept(long deliveryId, long timeout, TimeUnit unit) throws InterruptedException {
        get(acceptAsync(deliveryId), timeout, unit);
    }

    /** {@link #rejectAsync(long, String, String)} with no error. */
    public CompletableFuture<Void> rejectAsync(long deliveryId) {
        return rejectAsync(deliveryId, null, null);
    }

    /**
     * A receiver: rejects a delivery as invalid and unprocessable, with a
     * {@code condition} and {@code description} when given. Not redelivered
     * by this node, and it increments delivery-count, which a redelivery
     * limit counts.
     */
    public CompletableFuture<Void> rejectAsync(long deliveryId, String condition, String description) {
        final long id = Values.u32("deliveryId", deliveryId);
        final String c = Values.optionalText("condition", condition);
        final String d = Values.optionalText("description", description);
        return run(Kind.LINK_REJECT_OP, new Step() {
            @Override
            long call(long ptr) {
                return Native.linkReject(ptr, id, c, d);
            }

            @Override
            int poll(long op) {
                return Native.rejectOpWait(op);
            }
        });
    }

    /** {@link #rejectAsync(long)}, waiting up to {@code timeout}. */
    public void reject(long deliveryId, long timeout, TimeUnit unit) throws InterruptedException {
        get(rejectAsync(deliveryId), timeout, unit);
    }

    /** {@link #rejectAsync(long, String, String)}, waiting up to {@code timeout}. */
    public void reject(long deliveryId, String condition, String description, long timeout, TimeUnit unit)
            throws InterruptedException {
        get(rejectAsync(deliveryId, condition, description), timeout, unit);
    }

    /** A receiver: releases a delivery, unchanged and available again; delivery-count is not incremented. */
    public CompletableFuture<Void> releaseAsync(long deliveryId) {
        final long id = Values.u32("deliveryId", deliveryId);
        return run(Kind.LINK_RELEASE_OP, new Step() {
            @Override
            long call(long ptr) {
                return Native.linkRelease(ptr, id);
            }

            @Override
            int poll(long op) {
                return Native.releaseOpWait(op);
            }
        });
    }

    /** {@link #releaseAsync}, waiting up to {@code timeout}. */
    public void release(long deliveryId, long timeout, TimeUnit unit) throws InterruptedException {
        get(releaseAsync(deliveryId), timeout, unit);
    }

    /**
     * A receiver: makes a delivery available again, with a note. Both flags
     * are tri-state because the specification gives them no default:
     * {@code null} leaves the node's own policy in charge, which is not
     * false.
     */
    public CompletableFuture<Void> modifyAsync(long deliveryId, Boolean deliveryFailed, Boolean undeliverableHere) {
        final long id = Values.u32("deliveryId", deliveryId);
        final int failed = Values.tristate(deliveryFailed);
        final int undeliverable = Values.tristate(undeliverableHere);
        return run(Kind.LINK_MODIFY_OP, new Step() {
            @Override
            long call(long ptr) {
                return Native.linkModify(ptr, id, failed, undeliverable);
            }

            @Override
            int poll(long op) {
                return Native.modifyOpWait(op);
            }
        });
    }

    /** {@link #modifyAsync}, waiting up to {@code timeout}. */
    public void modify(long deliveryId, Boolean deliveryFailed, Boolean undeliverableHere, long timeout,
            TimeUnit unit) throws InterruptedException {
        get(modifyAsync(deliveryId, deliveryFailed, undeliverableHere), timeout, unit);
    }

    /**
     * Settles every delivery this end holds in {@code first..last} with one
     * {@code disposition} of {@code outcome}. Deliveries in the range this
     * end no longer holds are simply not there, which is idempotence rather
     * than an error.
     */
    public CompletableFuture<Void> settleRangeAsync(long first, long last, final Disposition outcome) {
        final long from = Values.u32("first", first);
        final long to = Values.u32("last", last);
        Objects.requireNonNull(outcome, "outcome");
        return run(Kind.LINK_SETTLE_OP, new Step() {
            @Override
            long call(long ptr) {
                long o = outcome.build();
                try {
                    return Native.linkSettle(ptr, from, to, o);
                } finally {
                    Native.release(Kind.OUTCOME, o);
                }
            }

            @Override
            int poll(long op) {
                return Native.settleOpWait(op);
            }
        });
    }

    /** {@link #settleRangeAsync}, waiting up to {@code timeout}. */
    public void settleRange(long first, long last, Disposition outcome, long timeout, TimeUnit unit)
            throws InterruptedException {
        get(settleRangeAsync(first, last, outcome), timeout, unit);
    }

    // ---- detaching ----

    /** {@link #detachAsync(boolean, String, String)}: closed, no error. */
    public CompletableFuture<Void> detachAsync() {
        return detachAsync(true, null, null);
    }

    /**
     * Detaches the link; {@code closed} destroys the terminus at both ends,
     * {@code false} keeps it (Part 2 section 2.6.4's distinction). A
     * {@code condition} and {@code description} detach with an error.
     * Idempotent.
     */
    public CompletableFuture<Void> detachAsync(final boolean closed, String condition, String description) {
        final String c = Values.optionalText("condition", condition);
        final String d = Values.optionalText("description", description);
        return run(Kind.LINK_DETACH_OP, new Step() {
            @Override
            long call(long ptr) {
                return Native.linkDetach(ptr, closed, c, d);
            }

            @Override
            int poll(long op) {
                return Native.detachOpWait(op);
            }
        });
    }

    /** {@link #detachAsync()}, waiting up to {@code timeout}. */
    public void detach(long timeout, TimeUnit unit) throws InterruptedException {
        get(detachAsync(), timeout, unit);
    }

    /** {@link #detachAsync(boolean, String, String)}, waiting up to {@code timeout}. */
    public void detach(boolean closed, String condition, String description, long timeout, TimeUnit unit)
            throws InterruptedException {
        get(detachAsync(closed, condition, description), timeout, unit);
    }

    /** Drops this end's handle, ending every wait on the link (kind {@code "HandleClosed"}); idempotent. */
    @Override
    public void close() {
        List<SettledOp> ops;
        synchronized (settling) {
            closing = true;
            ops = new ArrayList<SettledOp>(settling);
            settling.clear();
        }
        for (SettledOp op : ops) {
            op.close();
        }
        super.close();
    }

    @Override
    public String toString() {
        return "Link()";
    }
}
