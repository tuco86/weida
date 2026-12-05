package net.doodleshnookie.weida.http;

import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import net.doodleshnookie.weida.core.Wait;

/**
 * An HTTP client: requests to any origin over pooled connections, HTTP/1.1,
 * HTTP/2 over TLS by ALPN, or HTTP/3 over QUIC ({@link ClientOptions}). It
 * follows no redirects and stores no cookies: a 3xx is returned to the
 * caller. Every call on it is thread-safe, and one client serves every
 * thread.
 *
 * <p>Every operation exists twice: {@code xAsync(..)} completes when the
 * operation did, and {@code x(.., timeout, unit)} waits for it. Cancelling a
 * future, or a timeout passing, abandons the request; the client serves on.
 * Closing the client ends its pending requests with kind {@code "Closed"}.
 */
public final class Client extends HttpHandle {
    /** A client with the default options, on a reactor of its own. */
    public Client() {
        this(null, null);
    }

    /** A client with {@code options} ({@code null} for the defaults), on a reactor of its own. */
    public Client(ClientOptions options) {
        this(options, null);
    }

    /** A client with {@code options} on {@code context}'s reactor ({@code null}: one of its own). */
    public Client(ClientOptions options, Context context) {
        super(Kind.CLIENT, made(options, context));
    }

    private static long made(ClientOptions options, Context context) {
        final long o = ClientOptions.build(options);
        try {
            return Context.on(context, new Context.Make() {
                @Override
                public long make(long c) {
                    return Native.clientNew(c, o);
                }
            });
        } finally {
            Native.release(Kind.CLIENT_OPTIONS, o);
        }
    }

    /** {@link #requestAsync(String, String, Fields, byte[])} with no fields and no body. */
    public CompletableFuture<Response> requestAsync(String method, String url) {
        return requestAsync(method, url, null, null);
    }

    /**
     * Sends a request with a complete body and completes with the response
     * once its head arrived. {@code method} is a token ({@code "GET"},
     * {@link Method#POST}, any other), {@code url} an absolute {@code http}
     * or {@code https} URL, {@code headers} the request's fields
     * ({@code null} for none), {@code body} its bytes ({@code null} for
     * none), both read when this returns. The body goes with a
     * {@code content-length}.
     *
     * <p>A 3xx or a 4xx is a response, not a failure. A method that is not
     * a token is kind {@code "EncodeError"}, a URL the client cannot request
     * {@code "InvalidUrl"}, {@code https} with no TLS terms in the options
     * {@code "Configuration"}, {@code CONNECT} {@code "Unsupported"}, and a
     * connection that cannot be made {@code "Io"}, {@code "Tls"} or
     * {@code "Timeout"}.
     */
    public CompletableFuture<Response> requestAsync(final String method, final String url, final Fields headers,
            final byte[] body) {
        Values.text("method", method);
        Values.text("url", url);
        return Wait.onOp(Native.LIBRARY, this, Kind.CLIENT_REQUEST_OP, new Wait.OpAttempt() {
            @Override
            protected long start() {
                long f = Fields.build(headers);
                try {
                    long c = acquire();
                    try {
                        return Native.clientRequest(c, method, url, f, body);
                    } finally {
                        release();
                    }
                } finally {
                    Native.release(Kind.FIELDS, f);
                }
            }

            @Override
            protected Object attempt(long op) {
                long response = Native.clientRequestOpWait(op);
                return response == 0 ? Wait.AGAIN : new Response(response);
            }
        });
    }

    /** {@link #requestAsync(String, String, Fields, byte[])} of a parsed {@link Url}. */
    public CompletableFuture<Response> requestAsync(String method, Url url, Fields headers, byte[] body) {
        return requestAsync(method, Objects.requireNonNull(url, "url").toString(), headers, body);
    }

    /** {@link #requestAsync(String, String)}, waiting up to {@code timeout}; a timeout abandons the request. */
    public Response request(String method, String url, long timeout, TimeUnit unit) throws InterruptedException {
        return Wait.get(Native.LIBRARY, requestAsync(method, url), timeout, unit);
    }

    /** {@link #requestAsync(String, String, Fields, byte[])}, waiting up to {@code timeout}. */
    public Response request(String method, String url, Fields headers, byte[] body, long timeout, TimeUnit unit)
            throws InterruptedException {
        return Wait.get(Native.LIBRARY, requestAsync(method, url, headers, body), timeout, unit);
    }

    /** {@link #requestAsync(String, Url, Fields, byte[])}, waiting up to {@code timeout}. */
    public Response request(String method, Url url, Fields headers, byte[] body, long timeout, TimeUnit unit)
            throws InterruptedException {
        return Wait.get(Native.LIBRARY, requestAsync(method, url, headers, body), timeout, unit);
    }

    /** {@link #openAsync(String, String, Fields)} with no fields. */
    public CompletableFuture<OpenRequest> openAsync(String method, String url) {
        return openAsync(method, url, null);
    }

    /**
     * Starts a request whose body the caller writes and completes with an
     * {@link OpenRequest} once the connection is there. Without a
     * {@code content-length} field the body is chunked on HTTP/1.1. The
     * arguments and refusals are {@link #requestAsync}'s; an open request is
     * never sent twice.
     */
    public CompletableFuture<OpenRequest> openAsync(final String method, final String url, final Fields headers) {
        Values.text("method", method);
        Values.text("url", url);
        return Wait.onOp(Native.LIBRARY, this, Kind.CLIENT_OPEN_OP, new Wait.OpAttempt() {
            @Override
            protected long start() {
                long f = Fields.build(headers);
                try {
                    long c = acquire();
                    try {
                        return Native.clientOpen(c, method, url, f);
                    } finally {
                        release();
                    }
                } finally {
                    Native.release(Kind.FIELDS, f);
                }
            }

            @Override
            protected Object attempt(long op) {
                long request = Native.clientOpenOpWait(op);
                return request == 0 ? Wait.AGAIN : new OpenRequest(request);
            }
        });
    }

    /** {@link #openAsync(String, String, Fields)} of a parsed {@link Url}. */
    public CompletableFuture<OpenRequest> openAsync(String method, Url url, Fields headers) {
        return openAsync(method, Objects.requireNonNull(url, "url").toString(), headers);
    }

    /** {@link #openAsync(String, String)}, waiting up to {@code timeout}. */
    public OpenRequest open(String method, String url, long timeout, TimeUnit unit) throws InterruptedException {
        return Wait.get(Native.LIBRARY, openAsync(method, url), timeout, unit);
    }

    /** {@link #openAsync(String, String, Fields)}, waiting up to {@code timeout}. */
    public OpenRequest open(String method, String url, Fields headers, long timeout, TimeUnit unit)
            throws InterruptedException {
        return Wait.get(Native.LIBRARY, openAsync(method, url, headers), timeout, unit);
    }

    /** {@link #openAsync(String, Url, Fields)}, waiting up to {@code timeout}. */
    public OpenRequest open(String method, Url url, Fields headers, long timeout, TimeUnit unit)
            throws InterruptedException {
        return Wait.get(Native.LIBRARY, openAsync(method, url, headers), timeout, unit);
    }

    @Override
    public String toString() {
        return "Client()";
    }
}
