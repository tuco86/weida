package net.doodleshnookie.weida.nng;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import net.doodleshnookie.weida.core.Wait;

/**
 * A SUB socket: receives only what matches a subscription. The match
 * happens here, at the receiver, which is where SP puts it: a publisher
 * sends every publication to every subscriber, and this socket drops what it
 * did not ask for ({@link #discarded()}).
 */
public final class SubSocket extends NngSocket {
    /** A SUB socket on {@code context} with the default options: subscribed to nothing. */
    public SubSocket(Context context) {
        this(context, null);
    }

    /**
     * A SUB socket on {@code context} with {@code options} ({@code null} for
     * the defaults), subscribed to every prefix of
     * {@link SocketOptions#subscribe()}.
     */
    public SubSocket(Context context, SocketOptions options) {
        super(context, options, SocketType.SUB, 0);
        if (options != null) {
            try {
                for (byte[] prefix : options.subscribe()) {
                    subscribe(prefix);
                }
            } catch (RuntimeException | Error e) {
                close();
                throw e;
            }
        }
    }

    /** The next message that matched; bounded by {@code recvTimeout}. */
    public CompletableFuture<byte[]> recvAsync() {
        return receiving();
    }

    /** {@link #recvAsync}, waiting up to {@code timeout}: where it passes, kind {@code "ETIMEDOUT"}, losing nothing. */
    public byte[] recv(long timeout, TimeUnit unit) throws InterruptedException {
        return Wait.get(Native.LIBRARY, recvAsync(), timeout, unit);
    }

    /** The message queued now; kind {@code "EAGAIN"} when none is. */
    public byte[] recvNowait() {
        return receivingNow();
    }

    /** Subscribes to a byte prefix; the empty prefix admits everything. */
    public void subscribe(byte[] prefix) {
        Values.bytes("prefix", prefix);
        long s = acquire();
        try {
            Native.subSubscribe(s, prefix);
        } finally {
            release();
        }
    }

    /** Cancels one subscription; kind {@code "ENOENT"} for a prefix not held. */
    public void unsubscribe(byte[] prefix) {
        Values.bytes("prefix", prefix);
        long s = acquire();
        try {
            Native.subUnsubscribe(s, prefix);
        } finally {
            release();
        }
    }

    /** Every prefix this socket holds, a snapshot; unmodifiable. */
    public List<byte[]> subscriptions() {
        long s = acquire();
        try {
            return Collections.unmodifiableList(Arrays.asList(Native.subSubscriptions(s)));
        } finally {
            release();
        }
    }

    /** Publications this socket threw away: filtered out, or dropped because its queue was full. */
    public long discarded() {
        long s = acquire();
        try {
            return Native.subDiscarded(s);
        } finally {
            release();
        }
    }
}
