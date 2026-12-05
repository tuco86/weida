package net.doodleshnookie.weida.http;

import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import net.doodleshnookie.weida.core.Wait;

/**
 * The body of a response being sent, in parts, then finished, made by
 * {@link Exchange#respondStreamAsync}. Its operations run in the order they
 * were started. Writing more than a declared {@code content-length},
 * finishing short of it, or closing the writer unfinished aborts the
 * message: on HTTP/1.1 the connection is closed, on HTTP/2 and HTTP/3 the
 * stream is reset, so the peer sees an incomplete message rather than a
 * complete wrong one. A write or a finish that fails, is cancelled or times
 * out leaves the writer unusable.
 */
public final class BodyWriter extends HttpHandle {
    BodyWriter(long ptr) {
        super(Kind.BODY_WRITER, ptr);
    }

    /**
     * Sends {@code data} as the next part of the body (read now: the array
     * may be reused once this returned), completing once it reached the
     * connection, which waits while the connection has no room or, on HTTP/2
     * and HTTP/3, no flow-control credit: the backpressure. An empty part
     * sends nothing.
     */
    public CompletableFuture<Void> writeAsync(final byte[] data) {
        Objects.requireNonNull(data, "data");
        return Wait.onOp(Native.LIBRARY, this, Kind.BODY_WRITER_WRITE_OP, new Wait.OpAttempt() {
            @Override
            protected long start() {
                long w = acquire();
                try {
                    return Native.bodyWriterWrite(w, data);
                } finally {
                    release();
                }
            }

            @Override
            protected Object attempt(long op) {
                return Native.bodyWriterWriteOpWait(op) ? null : Wait.AGAIN;
            }
        });
    }

    /** {@link #writeAsync}, waiting up to {@code timeout}. */
    public void write(byte[] data, long timeout, TimeUnit unit) throws InterruptedException {
        Wait.get(Native.LIBRARY, writeAsync(data), timeout, unit);
    }

    /** Ends the body; the writer is spent: a later write or finish fails with kind {@code "ConnectionClosed"}. */
    public CompletableFuture<Void> finishAsync() {
        return finishAsync(null);
    }

    /**
     * Ends the body with {@code trailers} ({@code null} for none). On
     * HTTP/1.1 only a chunked body (no {@code content-length}) can carry
     * trailers: kind {@code "Unsupported"} otherwise.
     */
    public CompletableFuture<Void> finishAsync(final Fields trailers) {
        return Wait.onOp(Native.LIBRARY, this, Kind.BODY_WRITER_FINISH_OP, new Wait.OpAttempt() {
            @Override
            protected long start() {
                long t = Fields.build(trailers);
                try {
                    long w = acquire();
                    try {
                        return Native.bodyWriterFinish(w, t);
                    } finally {
                        release();
                    }
                } finally {
                    Native.release(Kind.FIELDS, t);
                }
            }

            @Override
            protected Object attempt(long op) {
                return Native.bodyWriterFinishOpWait(op) ? null : Wait.AGAIN;
            }
        });
    }

    /** {@link #finishAsync()}, waiting up to {@code timeout}. */
    public void finish(long timeout, TimeUnit unit) throws InterruptedException {
        Wait.get(Native.LIBRARY, finishAsync(), timeout, unit);
    }

    /** {@link #finishAsync(Fields)}, waiting up to {@code timeout}. */
    public void finish(Fields trailers, long timeout, TimeUnit unit) throws InterruptedException {
        Wait.get(Native.LIBRARY, finishAsync(trailers), timeout, unit);
    }

    @Override
    public String toString() {
        return "BodyWriter()";
    }
}
