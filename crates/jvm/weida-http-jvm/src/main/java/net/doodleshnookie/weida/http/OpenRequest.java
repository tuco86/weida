package net.doodleshnookie.weida.http;

import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import net.doodleshnookie.weida.core.Wait;

/**
 * A request whose body the caller writes, in parts, then finishes, made by
 * {@link Client#openAsync}. Writes run in the order they were started.
 * Closing it unfinished abandons the request; a write or a finish that
 * fails, is cancelled or times out leaves the request unusable.
 */
public final class OpenRequest extends HttpHandle {
    OpenRequest(long ptr) {
        super(Kind.OPEN_REQUEST, ptr);
    }

    /**
     * Sends {@code data} as the next part of the body (read now: the array
     * may be reused once this returned), completing once it reached the
     * connection, which waits while the connection has no room: the
     * backpressure. An empty part sends nothing. Past a declared
     * {@code content-length} it fails with kind {@code "ProtocolError"}.
     */
    public CompletableFuture<Void> writeAsync(final byte[] data) {
        Objects.requireNonNull(data, "data");
        return Wait.onOp(Native.LIBRARY, this, Kind.OPEN_REQUEST_WRITE_OP, new Wait.OpAttempt() {
            @Override
            protected long start() {
                long o = acquire();
                try {
                    return Native.openRequestWrite(o, data);
                } finally {
                    release();
                }
            }

            @Override
            protected Object attempt(long op) {
                return Native.openRequestWriteOpWait(op) ? null : Wait.AGAIN;
            }
        });
    }

    /** {@link #writeAsync}, waiting up to {@code timeout}. */
    public void write(byte[] data, long timeout, TimeUnit unit) throws InterruptedException {
        Wait.get(Native.LIBRARY, writeAsync(data), timeout, unit);
    }

    /** Ends the body and completes with the response once its head arrived; the request is spent. */
    public CompletableFuture<Response> finishAsync() {
        return finishAsync(null);
    }

    /**
     * Ends the body with {@code trailers} ({@code null} for none) and
     * completes with the response. On HTTP/1.1 only a chunked body (no
     * {@code content-length}) can carry trailers: kind {@code "Unsupported"}
     * otherwise.
     */
    public CompletableFuture<Response> finishAsync(final Fields trailers) {
        return Wait.onOp(Native.LIBRARY, this, Kind.OPEN_REQUEST_FINISH_OP, new Wait.OpAttempt() {
            @Override
            protected long start() {
                long t = Fields.build(trailers);
                try {
                    long o = acquire();
                    try {
                        return Native.openRequestFinish(o, t);
                    } finally {
                        release();
                    }
                } finally {
                    Native.release(Kind.FIELDS, t);
                }
            }

            @Override
            protected Object attempt(long op) {
                long response = Native.openRequestFinishOpWait(op);
                return response == 0 ? Wait.AGAIN : new Response(response);
            }
        });
    }

    /** {@link #finishAsync()}, waiting up to {@code timeout}. */
    public Response finish(long timeout, TimeUnit unit) throws InterruptedException {
        return Wait.get(Native.LIBRARY, finishAsync(), timeout, unit);
    }

    /** {@link #finishAsync(Fields)}, waiting up to {@code timeout}. */
    public Response finish(Fields trailers, long timeout, TimeUnit unit) throws InterruptedException {
        return Wait.get(Native.LIBRARY, finishAsync(trailers), timeout, unit);
    }

    @Override
    public String toString() {
        return "OpenRequest()";
    }
}
