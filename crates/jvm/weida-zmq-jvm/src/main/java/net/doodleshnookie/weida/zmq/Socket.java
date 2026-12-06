package net.doodleshnookie.weida.zmq;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import net.doodleshnookie.weida.core.Wait;

/**
 * A socket of one of the eleven types, with the endpoint surface every
 * socket has: bind, connect, unbind, disconnect, the last endpoint, the
 * peers and a monitor. {@code new ReqSocket(context)} and its siblings open
 * one on a {@link Context}, against its {@code ZMQ_MAX_SOCKETS} ceiling;
 * every option is honoured or refused where it is set, and the
 * subscriptions a {@link SocketOptions} holds are applied here (refused
 * with kind {@code "EINVAL"} by a type without subscriptions).
 *
 * <p>Every method that may wait exists twice: {@code xAsync(..)} returns a
 * future, whose {@code cancel} cancels the call, and {@code x(.., timeout,
 * unit)} blocks for it. A plain call (a connect, an unbind, a subscribe,
 * ...) waits only while an op in flight holds the socket (a send waiting
 * for room, a device): libzmq's thread rules made into a wait.
 *
 * <p>{@link #close()} is {@code zmq_close}: it stops accepting and
 * dialling, destroys every queue, ends whatever waits on the socket (a
 * receive, a send, a device) with kind {@code "ENOTSOCK"}, which is what
 * every later call throws too, and releases the handle, returning the
 * socket's slot under {@code ZMQ_MAX_SOCKETS}, once those waits have ended.
 * It does not wait for them. A socket never closed is closed once the
 * garbage collector finds it unreachable.
 */
public abstract class Socket extends Port {
    private final int bindOpKind;
    private final String socketType;

    Socket(int port, int kind, int bindOpKind, int sendOpKind, String socketType, boolean subscribes,
            Context context, SocketOptions options) {
        super(port, kind, sendOpKind, open(port, kind, socketType, subscribes, context, options));
        this.bindOpKind = bindOpKind;
        this.socketType = socketType;
    }

    /** The new socket's handle, with the subscriptions {@code options} hold applied. */
    private static long open(int port, int kind, String socketType, boolean subscribes, Context context,
            SocketOptions options) {
        Objects.requireNonNull(context, "context");
        List<SocketOptions.Subscription> wanted = options == null
                ? Collections.<SocketOptions.Subscription>emptyList() : options.subscriptions();
        if (!wanted.isEmpty() && !subscribes) {
            throw ZmqException.invalid("ZMQ_SUBSCRIBE and ZMQ_UNSUBSCRIBE belong to a subscribing socket; a "
                    + socketType + " socket has no subscriptions, and libzmq refuses them here too");
        }
        long ptr;
        long c = context.lease();
        try {
            long o = options == null ? 0 : options.lease();
            try {
                ptr = Native.socketNew(port, c, o);
            } finally {
                if (options != null) {
                    options.unlease();
                }
            }
        } finally {
            context.unlease();
        }
        try {
            for (SocketOptions.Subscription subscription : wanted) {
                Native.portSubscribe(port, ptr, subscription.raw(), !subscription.subscribe());
            }
        } catch (RuntimeException | Error e) {
            Native.release(kind, ptr);
            throw e;
        }
        return ptr;
    }

    /** The socket type it announces in its ZMTP READY: {@code "REQ"}, {@code "PUB"}, ... */
    public final String socketType() {
        return socketType;
    }

    /**
     * Binds an endpoint and completes with the one actually bound:
     * {@code tcp://127.0.0.1:0} comes back with the port the kernel chose
     * ({@code ZMQ_LAST_ENDPOINT}).
     */
    public final CompletableFuture<String> bindAsync(String endpoint) {
        final String where = Values.text("endpoint", endpoint);
        begin();
        return track(Busy.<String>op(this, new Busy.Call<Long>() {
            @Override
            Long call() {
                long ptr = lease();
                try {
                    return Native.socketBind(port, ptr, where);
                } finally {
                    unlease();
                }
            }
        }, bindOpKind, new Busy.OpWait() {
            @Override
            Object attempt(long op) {
                String bound = Native.socketBindOpWait(port, op);
                return bound == null ? Wait.AGAIN : bound;
            }
        }, this), true);
    }

    /** {@link #bindAsync}, waiting up to {@code timeout}. */
    public final String bind(String endpoint, long timeout, TimeUnit unit) throws InterruptedException {
        return Values.await(Values.nanos(timeout, unit), bindAsync(endpoint));
    }

    /**
     * Connects an endpoint; completes as soon as the peer exists, like
     * {@code zmq_connect}: the queue is there and the dialling happens behind
     * it.
     */
    public final CompletableFuture<Void> connectAsync(String endpoint) {
        final String where = Values.text("endpoint", endpoint);
        return plain(new Plain<Void>() {
            @Override
            Void call(long ptr) {
                Native.socketConnect(port, ptr, where);
                return null;
            }
        });
    }

    /** {@link #connectAsync}, waiting up to {@code timeout}. */
    public final void connect(String endpoint, long timeout, TimeUnit unit) throws InterruptedException {
        Values.await(Values.nanos(timeout, unit), connectAsync(endpoint));
    }

    /** Stops accepting on an endpoint; peers already accepted there keep their connections. */
    public final CompletableFuture<Void> unbindAsync(String endpoint) {
        final String where = Values.text("endpoint", endpoint);
        return plain(new Plain<Void>() {
            @Override
            Void call(long ptr) {
                Native.socketUnbind(port, ptr, where);
                return null;
            }
        });
    }

    /** {@link #unbindAsync}, waiting up to {@code timeout}. */
    public final void unbind(String endpoint, long timeout, TimeUnit unit) throws InterruptedException {
        Values.await(Values.nanos(timeout, unit), unbindAsync(endpoint));
    }

    /** Disconnects an endpoint and completes with what its queues held. */
    public final CompletableFuture<Discarded> disconnectAsync(String endpoint) {
        final String where = Values.text("endpoint", endpoint);
        return plain(new Plain<Discarded>() {
            @Override
            Discarded call(long ptr) {
                long[] counts = Native.socketDisconnect(port, ptr, where);
                return new Discarded(counts[0], counts[1]);
            }
        });
    }

    /** {@link #disconnectAsync}, waiting up to {@code timeout}. */
    public final Discarded disconnect(String endpoint, long timeout, TimeUnit unit) throws InterruptedException {
        return Values.await(Values.nanos(timeout, unit), disconnectAsync(endpoint));
    }

    /** {@code ZMQ_LAST_ENDPOINT}: the last endpoint bound or connected, {@code null} when there has been neither. */
    public final CompletableFuture<String> lastEndpointAsync() {
        return plain(new Plain<String>() {
            @Override
            String call(long ptr) {
                return Native.socketLastEndpoint(port, ptr);
            }
        });
    }

    /** {@link #lastEndpointAsync}, waiting up to {@code timeout}. */
    public final String lastEndpoint(long timeout, TimeUnit unit) throws InterruptedException {
        return Values.await(Values.nanos(timeout, unit), lastEndpointAsync());
    }

    /** Peers this socket may send to right now. */
    public final CompletableFuture<Long> peerCountAsync() {
        return plain(new Plain<Long>() {
            @Override
            Long call(long ptr) {
                return Native.socketPeerCount(port, ptr);
            }
        });
    }

    /** {@link #peerCountAsync}, waiting up to {@code timeout}. */
    public final long peerCount(long timeout, TimeUnit unit) throws InterruptedException {
        return Values.await(Values.nanos(timeout, unit), peerCountAsync());
    }

    /** Every connection this socket has, connected or not, as {@link Peer} snapshots; unmodifiable. */
    public final CompletableFuture<List<Peer>> peersAsync() {
        return plain(new Plain<List<Peer>>() {
            @Override
            List<Peer> call(long ptr) {
                return Collections.unmodifiableList(Arrays.asList(Native.socketConnections(port, ptr)));
            }
        });
    }

    /** {@link #peersAsync}, waiting up to {@code timeout}. */
    public final List<Peer> peers(long timeout, TimeUnit unit) throws InterruptedException {
        return Values.await(Values.nanos(timeout, unit), peersAsync());
    }

    /** {@link #monitorAsync(int)} of every event. */
    public final CompletableFuture<Monitor> monitorAsync() {
        return monitorAsync((int) Zmq.constant("WEIDA_ZMQ_EVENTS_ALL"));
    }

    /**
     * {@code zmq_socket_monitor}: this socket's connection lifecycle as a
     * {@link Monitor} of typed events, replacing any monitor installed
     * before. {@code events} is libzmq's bit mask of {@code ZMQ_EVENT_*}
     * ({@code Zmq.constant("WEIDA_ZMQ_EVENT_CONNECTED")}, ...), 0 to 0xFFFF.
     */
    public final CompletableFuture<Monitor> monitorAsync(final int events) {
        if (events < 0 || events > 0xFFFF) {
            throw new IllegalArgumentException("events is a 16-bit mask of ZMQ_EVENT_* values, not " + events);
        }
        return plain(new Plain<Monitor>() {
            @Override
            Monitor call(long ptr) {
                return new Monitor(Native.socketMonitor(port, ptr, events));
            }
        });
    }

    /** {@link #monitorAsync()}, waiting up to {@code timeout}. */
    public final Monitor monitor(long timeout, TimeUnit unit) throws InterruptedException {
        return Values.await(Values.nanos(timeout, unit), monitorAsync());
    }

    /** {@link #monitorAsync(int)}, waiting up to {@code timeout}. */
    public final Monitor monitor(int events, long timeout, TimeUnit unit) throws InterruptedException {
        return Values.await(Values.nanos(timeout, unit), monitorAsync(events));
    }

    /**
     * {@code zmq_close}, as the class comment says: ends what waits on the
     * socket with kind {@code "ENOTSOCK"}, refuses every later call with it,
     * and releases the handle once those waits have ended. Does nothing on a
     * socket closed or split already.
     */
    @Override
    public final void close() {
        if (!retire("the socket was closed", true)) {
            return;
        }
        try {
            long ptr = lease();
            try {
                Native.socketClose(port, ptr);
            } finally {
                unlease();
            }
        } finally {
            closed();
        }
    }

    @Override
    public String toString() {
        return getClass().getSimpleName();
    }
}
