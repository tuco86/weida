package net.doodleshnookie.weida.http;

import java.util.Iterator;
import java.util.OptionalLong;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

/**
 * What a request yields: {@link #status()}, {@link #version()} and
 * {@link #headers()}, copied out when the response arrived, and the
 * {@link #body()}, taken on first use, which streams: iterate the response,
 * or {@link #readAsync(int)} it under a cap. {@link #contentLength()} and
 * {@link #trailers()} are the body's. A 3xx or a 4xx is a response, not a
 * failure. Closing a response closes its body; closing one whose body was
 * not taken drops the body, which tells the connection the caller is not
 * reading it.
 */
public final class Response extends HttpHandle implements Iterable<byte[]> {
    private final int status;
    private final Version version;
    private final Fields headers;
    private Body body;

    Response(long ptr) {
        super(Kind.RESPONSE, ptr);
        long r = acquire();
        try {
            status = Native.responseStatus(r);
            version = Version.of(Native.responseVersion(r));
            headers = Fields.received(Native.responseFields(r));
        } catch (RuntimeException | Error e) {
            release();
            close();
            throw e;
        }
        release();
    }

    /** The status code, 100 to 999 ({@link Status} classifies it). */
    public int status() {
        return status;
    }

    public Version version() {
        return version;
    }

    /** The response's fields, in the order they arrived. */
    public Fields headers() {
        return headers;
    }

    /** The body, a stream of chunks; taken on first use. */
    public Body body() {
        synchronized (this) {
            if (body == null) {
                long r = acquire();
                try {
                    body = new Body(Native.responseTakeBody(r));
                } finally {
                    release();
                }
            }
            return body;
        }
    }

    /** The declared length of the body; see {@link Body#contentLength()}. */
    public OptionalLong contentLength() {
        return body().contentLength();
    }

    /** The trailer fields of the body; see {@link Body#trailers()}. */
    public Fields trailers() {
        return body().trailers();
    }

    /** The whole body under the cap {@code max}; see {@link Body#readAsync(int)}. */
    public CompletableFuture<byte[]> readAsync(int max) {
        return body().readAsync(max);
    }

    /** {@link #readAsync}, waiting up to {@code timeout}. */
    public byte[] read(int max, long timeout, TimeUnit unit) throws InterruptedException {
        return body().read(max, timeout, unit);
    }

    /** The whole body with no cap of the caller's; see {@link Body#readAllAsync()}. */
    public CompletableFuture<byte[]> readAllAsync() {
        return body().readAllAsync();
    }

    /** {@link #readAllAsync}, waiting up to {@code timeout}. */
    public byte[] readAll(long timeout, TimeUnit unit) throws InterruptedException {
        return body().readAll(timeout, unit);
    }

    /** The chunks of the body; see {@link Body#iterator()}. */
    @Override
    public Iterator<byte[]> iterator() {
        return body().iterator();
    }

    /** Releases the response and the body taken from it. */
    @Override
    public void close() {
        super.close();
        Body taken;
        synchronized (this) {
            taken = body;
        }
        if (taken != null) {
            taken.close();
        }
    }

    @Override
    public String toString() {
        return "Response(status=" + status + ", version=" + version + ")";
    }
}
