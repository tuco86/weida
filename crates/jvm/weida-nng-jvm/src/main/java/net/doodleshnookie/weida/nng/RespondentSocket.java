package net.doodleshnookie.weida.nng;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import net.doodleshnookie.weida.core.Wait;

/**
 * A RESPONDENT socket: receive a survey, then answer it, or not.
 * {@link #context()} answers surveys side by side.
 */
public final class RespondentSocket extends NngSocket {
    /** A RESPONDENT socket on {@code context} with the default options. */
    public RespondentSocket(Context context) {
        this(context, null);
    }

    /** A RESPONDENT socket on {@code context} with {@code options} ({@code null} for the defaults). */
    public RespondentSocket(Context context, SocketOptions options) {
        super(context, options, SocketType.RESPONDENT, 0);
    }

    /** The next survey; bounded by {@code recvTimeout}. */
    public CompletableFuture<byte[]> recvAsync() {
        return receiving();
    }

    /** {@link #recvAsync}, waiting up to {@code timeout}: where it passes, kind {@code "ETIMEDOUT"}, losing nothing. */
    public byte[] recv(long timeout, TimeUnit unit) throws InterruptedException {
        return Wait.get(Native.LIBRARY, recvAsync(), timeout, unit);
    }

    /** Answers the survey received last, completing once the answer is queued. */
    public CompletableFuture<Void> sendAsync(byte[] body) {
        return sending(body);
    }

    /** {@link #sendAsync}, waiting up to {@code timeout}. */
    public void send(byte[] body, long timeout, TimeUnit unit) throws InterruptedException {
        Wait.get(Native.LIBRARY, sendAsync(body), timeout, unit);
    }

    /** A transaction of its own on this socket ({@code nng_ctx_open}). */
    public ReplyContext context() {
        return new ReplyContext(this, contextOf(false));
    }

    /** The context this socket's own send and receive use. */
    public ReplyContext implicitContext() {
        return new ReplyContext(this, contextOf(true));
    }

    /** Surveys this socket received and had to discard. */
    public long dropped() {
        long s = acquire();
        try {
            return Native.socketDropped(type.dispatch, s);
        } finally {
            release();
        }
    }
}
