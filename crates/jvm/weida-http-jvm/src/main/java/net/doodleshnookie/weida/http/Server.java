package net.doodleshnookie.weida.http;

import java.util.ArrayDeque;
import java.util.Iterator;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import net.doodleshnookie.weida.core.NativeException;
import net.doodleshnookie.weida.core.Wait;

/**
 * An HTTP server: bound to listeners (plain HTTP/1.1 over TCP, HTTP/1.1 and
 * HTTP/2 over TLS by ALPN, HTTP/3 over QUIC), it hands out one
 * {@link Exchange} per request, pulled with {@link #acceptAsync()} or the
 * blocking {@link #iterator()}, which ends once {@link #shutdownAsync()}
 * began. There is no router and no handler registry: an application is one
 * loop over the exchanges. Every call on it is thread-safe.
 *
 * <p>An accept that is cancelled or times out loses nothing: the take stays
 * in flight in the library, and an exchange taken in the instant the caller
 * gave up is kept for the next accept. {@link #shutdownAsync()} stops
 * accepting and lets the exchanges in flight finish; {@link #close()}
 * releases this handle, and the listeners and connections end with the last
 * reference, so shut down first to let exchanges in flight finish.
 */
public final class Server extends HttpHandle implements Iterable<Exchange> {
    /** Exchanges taken for a caller that gave up first, handed out before the library is asked again. */
    private final ArrayDeque<Exchange> kept = new ArrayDeque<Exchange>();

    /** A server with the default options, on a reactor of its own, bound to nothing yet. */
    public Server() {
        this(null, null);
    }

    /** A server with {@code options} ({@code null} for the defaults), on a reactor of its own. */
    public Server(ServerOptions options) {
        this(options, null);
    }

    /** A server with {@code options} on {@code context}'s reactor ({@code null}: one of its own). */
    public Server(ServerOptions options, Context context) {
        super(Kind.SERVER, made(options, context));
    }

    private static long made(ServerOptions options, Context context) {
        final long o = ServerOptions.build(options);
        try {
            return Context.on(context, new Context.Make() {
                @Override
                public long make(long c) {
                    return Native.serverNew(c, o);
                }
            });
        } finally {
            Native.release(Kind.SERVER_OPTIONS, o);
        }
    }

    // ---- binding ----

    /** How each listener starts and reports where it bound. */
    private abstract class Bind extends Wait.OpAttempt {
        final String address;
        final ServerTls tls;
        private final String[] where = new String[1];

        Bind(String address, ServerTls tls) {
            this.address = address;
            this.tls = tls;
        }

        abstract long start(long server, long terms);

        abstract int bound(long op, String[] where);

        @Override
        protected long start() {
            long t = tls != null ? tls.build() : 0;
            try {
                long s = acquire();
                try {
                    return start(s, t);
                } finally {
                    release();
                }
            } finally {
                Native.release(Kind.TLS_SERVER, t);
            }
        }

        @Override
        protected Object attempt(long op) {
            int port = bound(op, where);
            if (port < 0) {
                return Wait.AGAIN;
            }
            return new Address(where[0] == null ? "" : Address.parse(where[0]).host(), port);
        }
    }

    /**
     * Serves plain HTTP/1.1 on {@code address}, {@code ip:port} or
     * {@code [v6]:port} text (port 0 picks one), and completes with the
     * {@link Address} bound. A name that is not an IP address is kind
     * {@code "InvalidArgument"}; an address the OS refuses {@code "Io"}.
     */
    public CompletableFuture<Address> bindTcpAsync(String address) {
        return Wait.onOp(Native.LIBRARY, this, Kind.SERVER_BIND_TCP_OP,
                new Bind(Values.text("address", address), null) {
                    @Override
                    long start(long server, long terms) {
                        return Native.serverBindTcp(server, this.address);
                    }

                    @Override
                    int bound(long op, String[] where) {
                        return Native.serverBindTcpOpWait(op, where);
                    }
                });
    }

    /** {@link #bindTcpAsync(String)} of an {@link Address}. */
    public CompletableFuture<Address> bindTcpAsync(Address address) {
        return bindTcpAsync(Objects.requireNonNull(address, "address").toString());
    }

    /** {@link #bindTcpAsync(String)}, waiting up to {@code timeout}. */
    public Address bindTcp(String address, long timeout, TimeUnit unit) throws InterruptedException {
        return Wait.get(Native.LIBRARY, bindTcpAsync(address), timeout, unit);
    }

    /** {@link #bindTcpAsync(Address)}, waiting up to {@code timeout}. */
    public Address bindTcp(Address address, long timeout, TimeUnit unit) throws InterruptedException {
        return Wait.get(Native.LIBRARY, bindTcpAsync(address), timeout, unit);
    }

    /**
     * Serves HTTPS on {@code address}: HTTP/1.1 and HTTP/2 by ALPN, with
     * {@code tls}, built here; identity material the library cannot use is
     * kind {@code "Tls"}.
     */
    public CompletableFuture<Address> bindTlsAsync(String address, ServerTls tls) {
        return Wait.onOp(Native.LIBRARY, this, Kind.SERVER_BIND_TLS_OP,
                new Bind(Values.text("address", address), Objects.requireNonNull(tls, "tls")) {
                    @Override
                    long start(long server, long terms) {
                        return Native.serverBindTls(server, this.address, terms);
                    }

                    @Override
                    int bound(long op, String[] where) {
                        return Native.serverBindTlsOpWait(op, where);
                    }
                });
    }

    /** {@link #bindTlsAsync(String, ServerTls)} of an {@link Address}. */
    public CompletableFuture<Address> bindTlsAsync(Address address, ServerTls tls) {
        return bindTlsAsync(Objects.requireNonNull(address, "address").toString(), tls);
    }

    /** {@link #bindTlsAsync(String, ServerTls)}, waiting up to {@code timeout}. */
    public Address bindTls(String address, ServerTls tls, long timeout, TimeUnit unit) throws InterruptedException {
        return Wait.get(Native.LIBRARY, bindTlsAsync(address, tls), timeout, unit);
    }

    /** {@link #bindTlsAsync(Address, ServerTls)}, waiting up to {@code timeout}. */
    public Address bindTls(Address address, ServerTls tls, long timeout, TimeUnit unit) throws InterruptedException {
        return Wait.get(Native.LIBRARY, bindTlsAsync(address, tls), timeout, unit);
    }

    /** Serves HTTP/3 on UDP {@code address} with {@code tls} (TLS 1.3 only), built here. */
    public CompletableFuture<Address> bindQuicAsync(String address, ServerTls tls) {
        return Wait.onOp(Native.LIBRARY, this, Kind.SERVER_BIND_QUIC_OP,
                new Bind(Values.text("address", address), Objects.requireNonNull(tls, "tls")) {
                    @Override
                    long start(long server, long terms) {
                        return Native.serverBindQuic(server, this.address, terms);
                    }

                    @Override
                    int bound(long op, String[] where) {
                        return Native.serverBindQuicOpWait(op, where);
                    }
                });
    }

    /** {@link #bindQuicAsync(String, ServerTls)} of an {@link Address}. */
    public CompletableFuture<Address> bindQuicAsync(Address address, ServerTls tls) {
        return bindQuicAsync(Objects.requireNonNull(address, "address").toString(), tls);
    }

    /** {@link #bindQuicAsync(String, ServerTls)}, waiting up to {@code timeout}. */
    public Address bindQuic(String address, ServerTls tls, long timeout, TimeUnit unit) throws InterruptedException {
        return Wait.get(Native.LIBRARY, bindQuicAsync(address, tls), timeout, unit);
    }

    /** {@link #bindQuicAsync(Address, ServerTls)}, waiting up to {@code timeout}. */
    public Address bindQuic(Address address, ServerTls tls, long timeout, TimeUnit unit) throws InterruptedException {
        return Wait.get(Native.LIBRARY, bindQuicAsync(address, tls), timeout, unit);
    }

    // ---- exchanges ----

    /**
     * The next exchange; fails with kind {@code "ConnectionClosed"} once
     * {@link #shutdownAsync()} began. Cancelling it loses nothing.
     */
    public CompletableFuture<Exchange> acceptAsync() {
        return Wait.onTry(this, new Wait.Attempt() {
            @Override
            protected Object attempt(long s) {
                Exchange exchange;
                synchronized (kept) {
                    exchange = kept.poll();
                }
                if (exchange != null) {
                    return exchange;
                }
                long e = Native.serverAccept(s);
                return e == 0 ? Wait.AGAIN : new Exchange(e);
            }

            @Override
            protected void unclaimed(Object result, Throwable error) {
                if (result instanceof Exchange) {
                    synchronized (kept) {
                        kept.addFirst((Exchange) result);
                    }
                }
            }
        });
    }

    /**
     * {@link #acceptAsync}, waiting up to {@code timeout}: where it passes,
     * kind {@code "Timeout"} ({@link HttpException.Code#AGAIN}), and no
     * exchange is lost.
     */
    public Exchange accept(long timeout, TimeUnit unit) throws InterruptedException {
        return Wait.get(Native.LIBRARY, acceptAsync(), timeout, unit);
    }

    /**
     * The exchanges, each waited for with no timeout, until
     * {@link #shutdownAsync()} began. An interrupt of the waiting thread ends
     * the wait with kind {@code "Interrupted"}, the interrupt status set
     * again. Leaving the iteration early leaves the server usable.
     */
    @Override
    public Iterator<Exchange> iterator() {
        return new Iterator<Exchange>() {
            private Exchange next;
            private boolean ended;

            @Override
            public boolean hasNext() {
                if (next == null && !ended) {
                    try {
                        next = Wait.get(Native.LIBRARY, acceptAsync(), Values.FOREVER_NANOS, TimeUnit.NANOSECONDS);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw HttpException.of(NativeException.EINTR);
                    } catch (HttpException e) {
                        if (e.code() != HttpException.Code.CONNECTION_CLOSED) {
                            throw e;
                        }
                        ended = true;
                    }
                }
                return next != null;
            }

            @Override
            public Exchange next() {
                if (!hasNext()) {
                    throw new NoSuchElementException("the server is shut down");
                }
                Exchange exchange = next;
                next = null;
                return exchange;
            }

            @Override
            public void remove() {
                throw new UnsupportedOperationException("remove");
            }
        };
    }

    /**
     * Stops accepting, lets the exchanges in flight finish within the
     * options' {@code closeTimeout}, then drops the rest; an accept after it
     * fails with kind {@code "ConnectionClosed"}. The Python package's
     * {@code Server.close()}: here {@link #close()} is
     * {@link AutoCloseable}'s, which releases the handle.
     */
    public CompletableFuture<Void> shutdownAsync() {
        return Wait.onOp(Native.LIBRARY, this, Kind.SERVER_CLOSE_OP, new Wait.OpAttempt() {
            @Override
            protected long start() {
                long s = acquire();
                try {
                    return Native.serverClose(s);
                } finally {
                    release();
                }
            }

            @Override
            protected Object attempt(long op) {
                return Native.serverCloseOpWait(op) ? null : Wait.AGAIN;
            }
        });
    }

    /** {@link #shutdownAsync}, waiting up to {@code timeout}. */
    public void shutdown(long timeout, TimeUnit unit) throws InterruptedException {
        Wait.get(Native.LIBRARY, shutdownAsync(), timeout, unit);
    }

    /**
     * Releases this reference to the server, and the exchanges a cancelled
     * accept kept (each answered 500); its pending waits end with kind
     * {@code "Closed"}.
     */
    @Override
    public void close() {
        super.close();
        while (true) {
            Exchange exchange;
            synchronized (kept) {
                exchange = kept.poll();
            }
            if (exchange == null) {
                return;
            }
            exchange.close();
        }
    }

    @Override
    public String toString() {
        return "Server()";
    }
}
