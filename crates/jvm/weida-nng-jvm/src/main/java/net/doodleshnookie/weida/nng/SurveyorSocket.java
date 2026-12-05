package net.doodleshnookie.weida.nng;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import net.doodleshnookie.weida.core.Wait;

/**
 * A SURVEYOR socket: broadcast a survey, then collect the responses until
 * its deadline ({@code surveyTime}, started at the send): a receive past it
 * is kind {@code "ETIMEDOUT"}, and kind {@code "ESTATE"} after that.
 * {@link #context()} runs a survey with a deadline of its own.
 */
public final class SurveyorSocket extends NngSocket {
    /** A SURVEYOR socket on {@code context} with the default options. */
    public SurveyorSocket(Context context) {
        this(context, null);
    }

    /** A SURVEYOR socket on {@code context} with {@code options} ({@code null} for the defaults). */
    public SurveyorSocket(Context context, SocketOptions options) {
        super(context, options, SocketType.SURVEYOR, 0);
    }

    /** Sends a survey and starts its deadline, completing once it is queued. */
    public CompletableFuture<Void> sendAsync(byte[] body) {
        return sending(body);
    }

    /** {@link #sendAsync}, waiting up to {@code timeout}. */
    public void send(byte[] body, long timeout, TimeUnit unit) throws InterruptedException {
        Wait.get(Native.LIBRARY, sendAsync(body), timeout, unit);
    }

    /** The next response to the survey sent last. */
    public CompletableFuture<byte[]> recvAsync() {
        return receiving();
    }

    /** {@link #recvAsync}, waiting up to {@code timeout}: where it passes, kind {@code "ETIMEDOUT"}, losing nothing. */
    public byte[] recv(long timeout, TimeUnit unit) throws InterruptedException {
        return Wait.get(Native.LIBRARY, recvAsync(), timeout, unit);
    }

    /** A survey of its own on this socket ({@code nng_ctx_open}). */
    public SurveyContext context() {
        return new SurveyContext(this, contextOf(false));
    }

    /** The context this socket's own send and receive use. */
    public SurveyContext implicitContext() {
        return new SurveyContext(this, contextOf(true));
    }

    /** A survey's deadline in force, in milliseconds. */
    public long surveyTimeMillis() {
        long s = acquire();
        try {
            return Native.surveyorSurveyTimeUs(s) / 1000;
        } finally {
            release();
        }
    }

    /** Responses discarded because their survey's deadline had passed. */
    public long discardedLate() {
        long s = acquire();
        try {
            return Native.surveyorDiscardedLate(s);
        } finally {
            release();
        }
    }
}
