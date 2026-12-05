package net.doodleshnookie.weida.http;

import java.util.Iterator;
import java.util.OptionalLong;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import net.doodleshnookie.weida.core.Wait;

/**
 * One request a server accepted, its head copied out when it arrived:
 * {@link #method()}, {@link #scheme()} ({@code "http"} or {@code "https"}),
 * {@link #authority()}, {@link #path()} (the path and query, starting with
 * {@code /}), {@link #version()}, {@link #peer()} (the client's address as
 * {@code ip:port} text) and {@link #headers()} (no pseudo-fields, no
 * {@code host}). Its {@link #body()} is taken once, on first use, and
 * streams; it is answered once, by {@link #respondAsync} or
 * {@link #respondStreamAsync}: a second answer fails with kind
 * {@code "Closed"}. Closing an exchange closes its body; closing one that
 * was not answered answers {@code 500 Internal Server Error} and, on
 * HTTP/1.1, closes the connection.
 */
public final class Exchange extends HttpHandle implements Iterable<byte[]> {
    private final String method;
    private final String scheme;
    private final String authority;
    private final String path;
    private final Version version;
    private final String peer;
    private final Fields headers;
    private Body body;

    Exchange(long ptr) {
        super(Kind.EXCHANGE, ptr);
        long e = acquire();
        try {
            method = Native.exchangeMethod(e);
            scheme = Values.scheme(Native.exchangeScheme(e));
            authority = Native.exchangeAuthority(e);
            path = Native.exchangePath(e);
            version = Version.of(Native.exchangeVersion(e));
            peer = Native.exchangePeer(e);
            headers = Fields.received(Native.exchangeFields(e));
        } catch (RuntimeException | Error failed) {
            release();
            close();
            throw failed;
        }
        release();
    }

    /** The method as written on the wire, e.g. {@code "GET"}. */
    public String method() {
        return method;
    }

    /** {@code "http"} or {@code "https"}: the connection's. */
    public String scheme() {
        return scheme;
    }

    /** The host and, when not the default, the port: HTTP/1.1's {@code host}, HTTP/2's and HTTP/3's {@code :authority}. */
    public String authority() {
        return authority;
    }

    /** The path and query, starting with {@code /}. */
    public String path() {
        return path;
    }

    /** The version the request came over. */
    public Version version() {
        return version;
    }

    /** The client's address as {@code ip:port} text. */
    public String peer() {
        return peer;
    }

    /** The request's fields, in the order they arrived: no pseudo-fields, no {@code host}. */
    public Fields headers() {
        return headers;
    }

    /** The request body, a stream of chunks; taken on first use. */
    public Body body() {
        synchronized (this) {
            if (body == null) {
                long e = acquire();
                try {
                    body = new Body(Native.exchangeTakeBody(e));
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

    /** {@link #respondAsync(int, Fields, byte[])} with no fields and no body. */
    public CompletableFuture<Void> respondAsync(int status) {
        return respondAsync(status, null, null);
    }

    /**
     * Answers with a whole response, completing once it reached the
     * connection: {@code content-length} is set from {@code body}
     * ({@code null} or empty for none), {@code headers} {@code null} for
     * none. A status the library refuses (outside 100 to 999, or interim)
     * fails with kind {@code "ProtocolError"} and spends the exchange, as
     * does a body on a 204 or 304; one outside 0 to 65535 is an
     * {@link IllegalArgumentException} before anything is taken.
     */
    public CompletableFuture<Void> respondAsync(int status, final Fields headers, final byte[] body) {
        final int code = Values.status(status);
        return Wait.onOp(Native.LIBRARY, this, Kind.RESPONDER_RESPOND_BYTES_OP, new Wait.OpAttempt() {
            @Override
            protected long start() {
                long f = Fields.build(headers);
                try {
                    long e = acquire();
                    try {
                        return Native.exchangeRespondBytes(e, code, f, body);
                    } finally {
                        release();
                    }
                } finally {
                    Native.release(Kind.FIELDS, f);
                }
            }

            @Override
            protected Object attempt(long op) {
                return Native.responderRespondBytesOpWait(op) ? null : Wait.AGAIN;
            }
        });
    }

    /** {@link #respondAsync(int)}, waiting up to {@code timeout}. */
    public void respond(int status, long timeout, TimeUnit unit) throws InterruptedException {
        Wait.get(Native.LIBRARY, respondAsync(status), timeout, unit);
    }

    /** {@link #respondAsync(int, Fields, byte[])}, waiting up to {@code timeout}. */
    public void respond(int status, Fields headers, byte[] body, long timeout, TimeUnit unit)
            throws InterruptedException {
        Wait.get(Native.LIBRARY, respondAsync(status, headers, body), timeout, unit);
    }

    /** {@link #respondStreamAsync(int, Fields)} with no fields. */
    public CompletableFuture<BodyWriter> respondStreamAsync(int status) {
        return respondStreamAsync(status, null);
    }

    /**
     * Sends the response head and completes with a {@link BodyWriter} for the
     * body. With a {@code content-length} field the body must be exactly that
     * long; without one it is chunked on HTTP/1.1, and may end with
     * trailers. The status as {@link #respondAsync(int, Fields, byte[])}.
     */
    public CompletableFuture<BodyWriter> respondStreamAsync(int status, final Fields headers) {
        final int code = Values.status(status);
        return Wait.onOp(Native.LIBRARY, this, Kind.RESPONDER_RESPOND_OP, new Wait.OpAttempt() {
            @Override
            protected long start() {
                long f = Fields.build(headers);
                try {
                    long e = acquire();
                    try {
                        return Native.exchangeRespond(e, code, f);
                    } finally {
                        release();
                    }
                } finally {
                    Native.release(Kind.FIELDS, f);
                }
            }

            @Override
            protected Object attempt(long op) {
                long writer = Native.responderRespondOpWait(op);
                return writer == 0 ? Wait.AGAIN : new BodyWriter(writer);
            }
        });
    }

    /** {@link #respondStreamAsync(int)}, waiting up to {@code timeout}. */
    public BodyWriter respondStream(int status, long timeout, TimeUnit unit) throws InterruptedException {
        return Wait.get(Native.LIBRARY, respondStreamAsync(status), timeout, unit);
    }

    /** {@link #respondStreamAsync(int, Fields)}, waiting up to {@code timeout}. */
    public BodyWriter respondStream(int status, Fields headers, long timeout, TimeUnit unit)
            throws InterruptedException {
        return Wait.get(Native.LIBRARY, respondStreamAsync(status, headers), timeout, unit);
    }

    /** Releases the exchange and the body taken from it; one not answered is answered 500. */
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
        return "Exchange(" + method + " " + path + ", " + version + ")";
    }
}
