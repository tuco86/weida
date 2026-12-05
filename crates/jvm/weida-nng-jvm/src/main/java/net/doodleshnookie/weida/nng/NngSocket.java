package net.doodleshnookie.weida.nng;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import net.doodleshnookie.weida.core.Wait;

/**
 * The surface every socket has, the eleven protocols' and the raw socket's:
 * dialling and listening, its pipes, its pipe-event stream, its
 * {@code nng_close} and its release. The classes of the protocols add only
 * what their protocol can do (a PUB has no receive, a PULL no send), so
 * {@code nng(7)}'s direction table is the compiler's.
 *
 * <p>Two threads may use one socket at once: a receive parked on a socket
 * does not hold it against a send. {@link #close()} releases the handle now
 * (dropping it closes the socket once the messages already queued are
 * written, as the Rust socket does); pending waits end with kind
 * {@code "Closed"}, and the socket's pipe-event stream is closed first.
 * {@link #closeSocket()} is {@code nng_close}.
 */
public abstract class NngSocket extends NngHandle {
    final SocketType type;
    final Take.Kept kept = new Take.Kept();
    private PipeEvents gate;

    NngSocket(Context context, SocketOptions options, SocketType type, int rawProtocol) {
        super(type.socketKind, open(context, options, type, rawProtocol));
        this.type = type;
    }

    /** The C socket of {@code type} on {@code context}, refusing a subscription on a type without them first. */
    private static long open(Context context, SocketOptions options, SocketType type, int rawProtocol) {
        Objects.requireNonNull(context, "context");
        if (options != null && !options.subscribe().isEmpty() && type != SocketType.SUB) {
            // Before the socket opens, so that the refusal holds no place in the context.
            throw NngException.of(NngException.Code.NOTSUP,
                    "NNG_OPT_SUB_SUBSCRIBE is a SUB option and this socket has no subscriptions");
        }
        long o = options != null ? options.build() : 0;
        try {
            long c = context.lease();
            try {
                return type == SocketType.RAW ? Native.rawSocketOpen(c, rawProtocol, o)
                        : Native.socketNew(type.dispatch, c, o);
            } finally {
                context.unlease();
            }
        } finally {
            if (o != 0) {
                Native.release(Kind.SOCKET_OPTIONS, o);
            }
        }
    }

    /** The SP protocol this socket speaks, as this package names it ({@code "req"}, {@code "pair0"}, ...). */
    public String protocol() {
        long s = acquire();
        try {
            return Nng.protocolName(Native.socketProtocol(type.dispatch, s));
        } finally {
            release();
        }
    }

    /** Pipes this socket can talk to right now. */
    public long pipeCount() {
        long s = acquire();
        try {
            return Native.socketPipeCount(type.dispatch, s);
        } finally {
            release();
        }
    }

    /** A snapshot of this socket's pipes, in id order; unmodifiable. */
    public List<PipeInfo> pipes() {
        long s = acquire();
        try {
            return Collections.unmodifiableList(Arrays.asList(Native.socketPipeInfos(type.dispatch, s)));
        } finally {
            release();
        }
    }

    /** {@link #dialAsync(String, EndpointOptions)} with the socket's own endpoint options. */
    public CompletableFuture<String> dialAsync(String url) {
        return dialAsync(url, null);
    }

    /**
     * {@code nng_dial()}: completes with the URL once the peer's protocol
     * header has arrived, bounded by the handshake timeout. {@code options}
     * configure this dialler only ({@code null} for the socket's own). The
     * dialler itself is not handed out: it keeps redialling with the
     * reconnect backoff until the socket closes. Cancelling the future stops
     * the dial.
     */
    public CompletableFuture<String> dialAsync(final String url, final EndpointOptions options) {
        Values.text("url", url);
        return Wait.onOp(Native.LIBRARY, this, type.dialOpKind, new Wait.OpAttempt() {
            @Override
            protected long start() {
                long o = options != null ? options.build() : 0;
                try {
                    long s = acquire();
                    try {
                        return Native.socketDial(type.dispatch, s, url, o);
                    } finally {
                        release();
                    }
                } finally {
                    if (o != 0) {
                        Native.release(Kind.ENDPOINT_OPTIONS, o);
                    }
                }
            }

            @Override
            protected Object attempt(long op) {
                String dialled = Native.socketDialOpWait(type.dispatch, op);
                return dialled == null ? Wait.AGAIN : dialled;
            }
        });
    }

    /** {@link #dialAsync(String)}, waiting up to {@code timeout}. */
    public String dial(String url, long timeout, TimeUnit unit) throws InterruptedException {
        return Wait.get(Native.LIBRARY, dialAsync(url), timeout, unit);
    }

    /** {@link #dialAsync(String, EndpointOptions)}, waiting up to {@code timeout}. */
    public String dial(String url, EndpointOptions options, long timeout, TimeUnit unit) throws InterruptedException {
        return Wait.get(Native.LIBRARY, dialAsync(url, options), timeout, unit);
    }

    /** {@link #listenAsync(String, EndpointOptions)} with the socket's own endpoint options. */
    public CompletableFuture<String> listenAsync(String url) {
        return listenAsync(url, null);
    }

    /**
     * {@code nng_listen()}: completes with the endpoint actually bound, the
     * only way to learn the port behind a {@code :0}. {@code options}
     * configure this listener only ({@code null} for the socket's own).
     */
    public CompletableFuture<String> listenAsync(final String url, final EndpointOptions options) {
        Values.text("url", url);
        return Wait.onOp(Native.LIBRARY, this, type.listenOpKind, new Wait.OpAttempt() {
            @Override
            protected long start() {
                long o = options != null ? options.build() : 0;
                try {
                    long s = acquire();
                    try {
                        return Native.socketListen(type.dispatch, s, url, o);
                    } finally {
                        release();
                    }
                } finally {
                    if (o != 0) {
                        Native.release(Kind.ENDPOINT_OPTIONS, o);
                    }
                }
            }

            @Override
            protected Object attempt(long op) {
                String bound = Native.socketListenOpWait(type.dispatch, op);
                return bound == null ? Wait.AGAIN : bound;
            }
        });
    }

    /** {@link #listenAsync(String)}, waiting up to {@code timeout}. */
    public String listen(String url, long timeout, TimeUnit unit) throws InterruptedException {
        return Wait.get(Native.LIBRARY, listenAsync(url), timeout, unit);
    }

    /** {@link #listenAsync(String, EndpointOptions)}, waiting up to {@code timeout}. */
    public String listen(String url, EndpointOptions options, long timeout, TimeUnit unit)
            throws InterruptedException {
        return Wait.get(Native.LIBRARY, listenAsync(url, options), timeout, unit);
    }

    /**
     * {@code NNG_FLAG_NONBLOCK}: creates the dialler, returns its URL at once,
     * and retries in the background with the reconnect backoff; the pipe
     * appears whenever the peer does.
     */
    public String dialNowait(String url) {
        Values.text("url", url);
        long s = acquire();
        try {
            return Native.socketDialNonblocking(type.dispatch, s, url);
        } finally {
            release();
        }
    }

    /** {@link #pipeEvents(long, TimeUnit)} with the bound of the handshake timeout's default. */
    public PipeEvents pipeEvents() {
        return pipeEvents(Nng.DEFAULT_HANDSHAKE_TIMEOUT_MS, TimeUnit.MILLISECONDS);
    }

    /**
     * Installs a pipe-event stream as this socket's gate and returns it: the
     * {@link PipeEvent}s of this socket's pipes, where an
     * {@link PipeEvent.Kind#ADD_PRE} is a question the application answers.
     * {@code bound} is how long an unanswered question waits before the
     * library rejects the pipe. Serve the stream while a dial or listen is
     * awaited ({@link PipeEvents}). Kind {@code "ESTATE"} where this socket
     * has a stream already: close it first.
     */
    public PipeEvents pipeEvents(long bound, TimeUnit unit) {
        long boundMs = Values.millis("bound", bound, unit);
        synchronized (this) {
            if (gate != null) {
                throw NngException.of(NngException.Code.STATE,
                        "this socket has a pipe-event stream already: close() it first");
            }
            PipeEvents events = new PipeEvents(this, Native.pipeQueueNew(boundMs));
            try {
                long s = acquire();
                try {
                    long q = events.lease();
                    try {
                        Native.socketNotify(type.dispatch, s, q);
                    } finally {
                        events.unlease();
                    }
                } finally {
                    release();
                }
            } catch (RuntimeException | Error e) {
                events.close();
                throw e;
            }
            gate = events;
            return events;
        }
    }

    /** Removes {@code events} as this socket's gate, where it still is one and the socket is open. */
    void removeGate(PipeEvents events) {
        synchronized (this) {
            if (gate != events) {
                return;
            }
            gate = null;
        }
        long s;
        try {
            s = acquire();
        } catch (NngException closed) {
            return;
        }
        try {
            Native.socketNotify(type.dispatch, s, 0);
        } finally {
            release();
        }
    }

    /**
     * {@code nng_close}: stops dialling and accepting, closes every pipe and
     * discards what is queued. The object stays: every call that waits ends
     * with kind {@code "ECLOSED"}. A second call does nothing. The Python
     * package's {@code close()}.
     */
    public void closeSocket() {
        long s = acquire();
        try {
            Native.socketClose(type.dispatch, s);
        } finally {
            release();
        }
    }

    /**
     * Releases the handle now, its pipe-event stream first: pending waits end
     * with kind {@code "Closed"}, and the socket closes once the messages
     * already queued are written. A second close does nothing.
     */
    @Override
    public void close() {
        PipeEvents events;
        synchronized (this) {
            events = gate;
        }
        if (events != null) {
            events.close();
        }
        super.close();
    }

    // ---- what the protocols' classes use ----

    /** The send of a type whose send waits for room. */
    final CompletableFuture<Void> sending(final byte[] body) {
        Values.bytes("body", body);
        return Wait.onOp(Native.LIBRARY, this, type.sendOpKind, new Wait.OpAttempt() {
            @Override
            protected long start() {
                long s = acquire();
                try {
                    return Native.socketSend(type.dispatch, s, body);
                } finally {
                    release();
                }
            }

            @Override
            protected Object attempt(long op) {
                return Native.socketSendOpWait(type.dispatch, op) ? null : Wait.AGAIN;
            }
        });
    }

    /** {@code try_send}: queued now, or kind {@code "ETIMEDOUT"} when no peer can take a message now. */
    final void trySending(byte[] body) {
        Values.bytes("body", body);
        long s = acquire();
        try {
            Native.socketTrySend(type.dispatch, s, body);
        } finally {
            release();
        }
    }

    /** PUB's and BUS's send, which never waits. */
    final Broadcast broadcasting(byte[] body) {
        Values.bytes("body", body);
        long[] out = new long[2];
        long s = acquire();
        try {
            Native.socketBroadcast(type.dispatch, s, body, out);
        } finally {
            release();
        }
        return new Broadcast(out[0], out[1]);
    }

    /** The receive of a type that receives: the next body. */
    final CompletableFuture<byte[]> receiving() {
        return Wait.onTry(this, new Take(kept) {
            @Override
            Object take(long s) {
                return Native.socketRecv(type.dispatch, s);
            }
        });
    }

    /** The body queued now, kind {@code "EAGAIN"} when none is. */
    final byte[] receivingNow() {
        Object item = kept.poll();
        if (item != null) {
            return (byte[]) item;
        }
        long s = acquire();
        byte[] body;
        try {
            body = Native.socketRecv(type.dispatch, s);
        } finally {
            release();
        }
        if (body == null) {
            throw NngException.wouldBlock();
        }
        return body;
    }

    /** A context of the socket's own ({@code implicit} false) or the one its own send and receive use. */
    final long contextOf(boolean implicit) {
        long s = acquire();
        try {
            return Native.socketContext(type.dispatch, s, implicit);
        } finally {
            release();
        }
    }

    @Override
    public String toString() {
        String name = getClass().getSimpleName();
        try {
            return name + "(" + protocol() + ", pipes=" + pipeCount() + ")";
        } catch (NngException closed) {
            return name + "(closed)";
        }
    }
}
