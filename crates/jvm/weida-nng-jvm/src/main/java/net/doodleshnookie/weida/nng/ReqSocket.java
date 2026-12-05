package net.doodleshnookie.weida.nng;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import net.doodleshnookie.weida.core.Wait;

/**
 * A REQ socket: send a request, then receive its reply. The socket's own
 * send and receive are one implicit context, as NNG's are (a second send
 * cancels interest in the first reply); {@link #context()} opens another,
 * which is how two requests are outstanding at once. A request without a
 * reply within {@code resendTime} is sent again.
 */
public final class ReqSocket extends NngSocket {
    /** A REQ socket on {@code context} with the default options. */
    public ReqSocket(Context context) {
        this(context, null);
    }

    /**
     * A REQ socket on {@code context} with {@code options} ({@code null} for
     * the defaults); an option REQ does not have is refused here (kind
     * {@code "ENOTSUP"}, naming it).
     */
    public ReqSocket(Context context, SocketOptions options) {
        super(context, options, SocketType.REQ, 0);
    }

    /** Sends a request, completing once it is queued; bounded by {@code sendTimeout}. */
    public CompletableFuture<Void> sendAsync(byte[] body) {
        return sending(body);
    }

    /** {@link #sendAsync}, waiting up to {@code timeout}. */
    public void send(byte[] body, long timeout, TimeUnit unit) throws InterruptedException {
        Wait.get(Native.LIBRARY, sendAsync(body), timeout, unit);
    }

    /** The reply to the request sent last (kind {@code "ESTATE"} with none outstanding); bounded by {@code recvTimeout}. */
    public CompletableFuture<byte[]> recvAsync() {
        return receiving();
    }

    /** {@link #recvAsync}, waiting up to {@code timeout}: where it passes, kind {@code "ETIMEDOUT"}, losing nothing. */
    public byte[] recv(long timeout, TimeUnit unit) throws InterruptedException {
        return Wait.get(Native.LIBRARY, recvAsync(), timeout, unit);
    }

    /** A transaction of its own on this socket ({@code nng_ctx_open}). */
    public ReqContext context() {
        return new ReqContext(this, contextOf(false));
    }

    /** The context this socket's own send and receive use. */
    public ReqContext implicitContext() {
        return new ReqContext(this, contextOf(true));
    }

    /** How long a request waits for its reply before it is sent again, in milliseconds. */
    public long resendTimeMillis() {
        long s = acquire();
        try {
            return Native.reqResendTimeUs(s) / 1000;
        } finally {
            release();
        }
    }
}
