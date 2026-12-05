package net.doodleshnookie.weida.http;

import java.io.IOException;
import java.io.InputStream;
import java.io.InterruptedIOException;
import java.util.ArrayDeque;
import java.util.Iterator;
import java.util.NoSuchElementException;
import java.util.OptionalLong;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import net.doodleshnookie.weida.core.Args;
import net.doodleshnookie.weida.core.NativeException;
import net.doodleshnookie.weida.core.Wait;

/**
 * A body that arrives, the body of a {@link Response} or an
 * {@link Exchange}: a stream of chunks, each a {@code byte[]} copy of what
 * arrived. {@link #recvAsync()} takes the next chunk ({@code null} once the
 * body ended), {@link #readAsync(int)} the rest under a cap,
 * {@link #readAllAsync()} the rest under the largest Java array;
 * {@link #iterator()} and {@link #inputStream()} are blocking views of the
 * chunks. A failure of the transport or the peer is the
 * {@link HttpException} of it.
 *
 * <p>A receive that is cancelled or times out loses nothing: the take stays
 * in flight in the library, and a chunk taken in the instant the caller gave
 * up is kept for the next receive or read. A read that fails, is cancelled
 * or times out leaves the body unusable. Closing the body tells the
 * connection the caller is not reading it.
 */
public final class Body extends HttpHandle implements Iterable<byte[]> {
    /** The cap of {@link #readAllAsync()}: the largest array a JVM makes, in bytes. */
    public static final int MAX_ARRAY = Integer.MAX_VALUE - 8;

    /** Chunks taken for a caller that gave up first, handed out before the library is asked again. */
    private final ArrayDeque<byte[]> kept = new ArrayDeque<byte[]>();

    Body(long ptr) {
        super(Kind.BODY_READER, ptr);
    }

    /** The next chunk, never empty, or {@code null} once the body ended. */
    public CompletableFuture<byte[]> recvAsync() {
        return Wait.onTry(this, new Wait.Attempt() {
            private final byte[][] out = new byte[1][];

            @Override
            protected Object attempt(long r) {
                byte[] chunk;
                synchronized (kept) {
                    chunk = kept.poll();
                }
                if (chunk != null) {
                    return chunk;
                }
                int got = Native.bodyReaderChunk(r, out);
                if (got == Native.CHUNK_AGAIN) {
                    return Wait.AGAIN;
                }
                if (got == Native.CHUNK_END) {
                    return null;
                }
                chunk = out[0];
                out[0] = null;
                return chunk;
            }

            @Override
            protected void unclaimed(Object result, Throwable error) {
                if (result instanceof byte[]) {
                    synchronized (kept) {
                        kept.addFirst((byte[]) result);
                    }
                }
            }
        });
    }

    /**
     * {@link #recvAsync}, waiting up to {@code timeout}: where it passes,
     * kind {@code "Timeout"} ({@link HttpException.Code#AGAIN}), and the body
     * is left alone.
     */
    public byte[] recv(long timeout, TimeUnit unit) throws InterruptedException {
        return Wait.get(Native.LIBRARY, recvAsync(), timeout, unit);
    }

    /**
     * The rest of the body, collected under the cap {@code max} bytes: a body
     * that is, or turns out to be, longer fails with kind {@code "TooLarge"},
     * {@link HttpException#max()} the cap, from a declared length before
     * anything is read. The chunks already handed out are not part of it,
     * but count against the cap where a receive gave them back.
     */
    public CompletableFuture<byte[]> readAsync(int max) {
        return reading(Args.nonNegative("max", max));
    }

    /** {@link #readAsync}, waiting up to {@code timeout}; a timeout leaves the body unusable. */
    public byte[] read(int max, long timeout, TimeUnit unit) throws InterruptedException {
        return Wait.get(Native.LIBRARY, readAsync(max), timeout, unit);
    }

    /**
     * The rest of the body with no cap of the caller's, by name (the
     * Python package's {@code read(None)}, {@code InputStream.readAllBytes}):
     * under the cap of the largest Java array, {@link #MAX_ARRAY}, past which
     * it fails with kind {@code "TooLarge"} rather than run out of memory.
     */
    public CompletableFuture<byte[]> readAllAsync() {
        return reading(MAX_ARRAY);
    }

    /** {@link #readAllAsync}, waiting up to {@code timeout}; a timeout leaves the body unusable. */
    public byte[] readAll(long timeout, TimeUnit unit) throws InterruptedException {
        return Wait.get(Native.LIBRARY, readAllAsync(), timeout, unit);
    }

    private CompletableFuture<byte[]> reading(final long cap) {
        return Wait.onOp(Native.LIBRARY, this, Kind.BODY_READER_COLLECT_OP, new Wait.OpAttempt() {
            @Override
            protected long start() {
                long prefix = keptLength();
                if (prefix > cap) {
                    throw HttpException.tooLarge("the body is longer than " + cap + " bytes", cap);
                }
                long r = acquire();
                try {
                    return Native.bodyReaderCollect(r, cap - prefix);
                } finally {
                    release();
                }
            }

            @Override
            protected Object attempt(long op) {
                byte[] rest;
                try {
                    rest = Native.bodyReaderCollectOpWait(op);
                } catch (HttpException e) {
                    throw HttpException.capped(e, cap);
                }
                if (rest == null) {
                    return Wait.AGAIN;
                }
                return withKept(rest, cap);
            }
        });
    }

    /** The bytes of the kept chunks. */
    private long keptLength() {
        long n = 0;
        synchronized (kept) {
            for (byte[] chunk : kept) {
                n += chunk.length;
            }
        }
        return n;
    }

    /**
     * {@code rest} after the kept chunks, which a receive took before the
     * collect began (one that gave up while the collect started is kept by
     * now too), and which the collect does not know of.
     */
    private byte[] withKept(byte[] rest, long cap) {
        byte[][] prefix;
        synchronized (kept) {
            prefix = kept.toArray(new byte[0][]);
            kept.clear();
        }
        if (prefix.length == 0) {
            return rest;
        }
        long total = rest.length;
        for (byte[] chunk : prefix) {
            total += chunk.length;
        }
        if (total > cap) {
            throw HttpException.tooLarge("the body is longer than " + cap + " bytes", cap);
        }
        byte[] whole = new byte[(int) total];
        int at = 0;
        for (byte[] chunk : prefix) {
            System.arraycopy(chunk, 0, whole, at, chunk.length);
            at += chunk.length;
        }
        System.arraycopy(rest, 0, whole, at, rest.length);
        return whole;
    }

    /** The length the sender declared, empty where it declared none; one past {@code Long.MAX_VALUE} is that. */
    public OptionalLong contentLength() {
        long r = acquire();
        try {
            return Values.optional(Native.bodyReaderContentLength(r));
        } finally {
            release();
        }
    }

    /**
     * The trailer fields once the body ended, {@code null} before that; a
     * body that ended with none has empty {@link Fields}.
     */
    public Fields trailers() {
        long r = acquire();
        try {
            Object[] pairs = Native.bodyReaderTrailers(r);
            return pairs == null ? null : Fields.received(pairs);
        } finally {
            release();
        }
    }

    /**
     * The chunks, each waited for with no timeout, until the body ended. An
     * interrupt of the waiting thread ends the wait with kind
     * {@code "Interrupted"}, the interrupt status set again. Leaving the
     * iteration early leaves the body usable.
     */
    @Override
    public Iterator<byte[]> iterator() {
        return new Iterator<byte[]>() {
            private byte[] next;
            private boolean ended;

            @Override
            public boolean hasNext() {
                if (next == null && !ended) {
                    next = take();
                    ended = next == null;
                }
                return next != null;
            }

            @Override
            public byte[] next() {
                if (!hasNext()) {
                    throw new NoSuchElementException("the body ended");
                }
                byte[] chunk = next;
                next = null;
                return chunk;
            }

            @Override
            public void remove() {
                throw new UnsupportedOperationException("remove");
            }
        };
    }

    /** The next chunk or {@code null}, waited for with no timeout. */
    private byte[] take() {
        try {
            return Wait.get(Native.LIBRARY, recvAsync(), Values.FOREVER_NANOS, TimeUnit.NANOSECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw HttpException.of(NativeException.EINTR);
        }
    }

    /**
     * The body as an {@link InputStream}, as {@code java.net.http}'s
     * {@code BodyHandlers.ofInputStream()} gives one: each read waits for the
     * next chunk with no timeout; a failure is an {@link IOException} whose
     * cause is the {@link HttpException}, an interrupt an
     * {@link InterruptedIOException} with the interrupt status set again.
     * The stream holds the part of a chunk it has not handed out yet;
     * closing it closes the body.
     */
    public InputStream inputStream() {
        return new InputStream() {
            private byte[] chunk;
            private int at;
            private boolean ended;

            @Override
            public int read() throws IOException {
                byte[] one = new byte[1];
                return read(one, 0, 1) < 0 ? -1 : one[0] & 0xFF;
            }

            @Override
            public int read(byte[] b, int off, int len) throws IOException {
                Args.checkRange(b, off, len);
                if (len == 0) {
                    return 0;
                }
                while (chunk == null || at == chunk.length) {
                    if (ended) {
                        return -1;
                    }
                    chunk = next();
                    at = 0;
                    ended = chunk == null;
                }
                int n = Math.min(len, chunk.length - at);
                System.arraycopy(chunk, at, b, off, n);
                at += n;
                return n;
            }

            private byte[] next() throws IOException {
                try {
                    return Wait.get(Native.LIBRARY, recvAsync(), Values.FOREVER_NANOS, TimeUnit.NANOSECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new InterruptedIOException("interrupted while waiting for the body");
                } catch (HttpException e) {
                    throw new IOException(e.getMessage(), e);
                }
            }

            @Override
            public int available() {
                return chunk == null ? 0 : chunk.length - at;
            }

            @Override
            public void close() {
                Body.this.close();
            }
        };
    }

    @Override
    public String toString() {
        return "Body()";
    }
}
