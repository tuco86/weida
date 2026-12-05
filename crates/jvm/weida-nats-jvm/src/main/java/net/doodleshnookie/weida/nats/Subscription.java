package net.doodleshnookie.weida.nats;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import net.doodleshnookie.weida.core.Wait;

/**
 * One {@code SUB} and what it receives: {@link #nextAsync()},
 * {@link #next(long, TimeUnit)}, {@link #tryNext()} and the blocking
 * {@link #iterator()}. A subscription ends when it is unsubscribed, when its
 * auto-unsubscribe count is reached, when the server refuses it, or when the
 * connection goes away; a receive then returns {@code null} and an iteration
 * ends: an ended subscription is a value, not a failure. A receive that is
 * cancelled or times out loses nothing. {@link #close()} unsubscribes, as
 * dropping the library's {@code Subscription} does.
 *
 * <p>A subscription keeps its connection alive in the library, so a program
 * that keeps a subscription and lets go of the {@link Connection} object
 * still has its messages.
 */
public final class Subscription extends Stream<Message> {
    Subscription(long ptr) {
        super(Kind.SUBSCRIPTION, ptr);
    }

    @Override
    int take(long ptr, Object[] out) {
        return Native.subscriptionNext(ptr, out);
    }

    @Override
    String what() {
        return "subscription";
    }

    /**
     * {@code UNSUB <sid>}: removes the subscription now. It does not wait
     * behind a pending receive, which completes with {@code null}; messages
     * the server had already written stay readable.
     */
    public CompletableFuture<Void> unsubscribeAsync() {
        return Wait.onTry(this, new Wait.Attempt() {
            @Override
            protected Object attempt(long s) {
                return Native.subscriptionUnsubscribe(s) == 0 ? Wait.AGAIN : null;
            }
        });
    }

    /** {@link #unsubscribeAsync}, waiting up to {@code timeout}. */
    public void unsubscribe(long timeout, TimeUnit unit) throws InterruptedException {
        Wait.get(Native.LIBRARY, unsubscribeAsync(), timeout, unit);
    }

    /**
     * {@code UNSUB <sid> <maxMsgs>}: removes the subscription once it has
     * received {@code maxMsgs} messages in total, as the server counts them
     * (a copy this client had no room for counts too), so one that has had
     * that many ends at once. The count is honoured by this client and not
     * only by the server.
     */
    public CompletableFuture<Void> unsubscribeAfterAsync(long maxMsgs) {
        final long most = Values.count("maxMsgs", maxMsgs, Long.MAX_VALUE);
        return Wait.onTry(this, new Wait.Attempt() {
            @Override
            protected Object attempt(long s) {
                return Native.subscriptionUnsubscribeAfter(s, most) == 0 ? Wait.AGAIN : null;
            }
        });
    }

    /** {@link #unsubscribeAfterAsync}, waiting up to {@code timeout}. */
    public void unsubscribeAfter(long maxMsgs, long timeout, TimeUnit unit) throws InterruptedException {
        Wait.get(Native.LIBRARY, unsubscribeAfterAsync(maxMsgs), timeout, unit);
    }

    /** The subject or pattern this subscription asked for, as octets. */
    public byte[] subject() {
        long s = acquire();
        try {
            return Native.subscriptionSubject(s);
        } finally {
            release();
        }
    }

    /** The queue group this subscription joined as octets, or {@code null} where it joined none. */
    public byte[] queueGroup() {
        long s = acquire();
        try {
            return Native.subscriptionQueueGroup(s);
        } finally {
            release();
        }
    }

    /** The {@code sid} this client chose, which every {@code MSG} for this subscription carries. */
    public long sid() {
        long s = acquire();
        try {
            return Native.subscriptionSid(s);
        } finally {
            release();
        }
    }

    /**
     * How many copies were dropped because the queue for this subscription
     * ({@code subscriptionQueue} messages, or {@code maxQueuedBytes} over the
     * connection) was full: Core NATS is at-most-once, and blocking would
     * stall every other subscription. Exact when no receive is in flight;
     * while one is, the value as of the last one that began or finished.
     */
    public long dropped() {
        long s = acquire();
        try {
            return Native.subscriptionDropped(s);
        } finally {
            release();
        }
    }

    /** The refusal that ended this subscription (the server's {@code -ERR}), or {@code null} where it did not end so. */
    public Refusal refusal() {
        long s = acquire();
        try {
            return Native.subscriptionRefusal(s);
        } finally {
            release();
        }
    }

    @Override
    public String toString() {
        try {
            byte[] group = queueGroup();
            return "Subscription(" + new String(subject(), java.nio.charset.StandardCharsets.UTF_8) + ", sid="
                    + sid() + (group == null ? "" : ", queueGroup="
                    + new String(group, java.nio.charset.StandardCharsets.UTF_8)) + ")";
        } catch (NatsException closed) {
            return "Subscription(closed)";
        }
    }
}
