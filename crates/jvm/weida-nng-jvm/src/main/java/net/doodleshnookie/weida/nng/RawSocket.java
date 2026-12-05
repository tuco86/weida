package net.doodleshnookie.weida.nng;

import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import net.doodleshnookie.weida.core.Wait;

/**
 * A raw socket of one protocol ({@code NNG_OPT_RAW}): the protocol header is
 * the application's. It takes and gives {@link Message}s and names a pipe by
 * its id: a receive answers the message exactly as it arrived (a request id,
 * a tag stack, a hop count in front of the body) and the pipe it came in on;
 * a send takes the header words in front of the body or as the message's
 * header. No protocol state, so no contexts. Two raw sockets of protocols
 * that pair forward to each other through {@link Nng#deviceAsync}.
 */
public final class RawSocket extends NngSocket {
    /** A raw socket of the protocol {@code protocol} names ({@link Nng#PROTOCOLS}) with the default options. */
    public RawSocket(Context context, String protocol) {
        this(context, protocol, null);
    }

    /** A raw socket of the protocol {@code protocol} names, with {@code options} ({@code null} for the defaults). */
    public RawSocket(Context context, String protocol, SocketOptions options) {
        super(context, options, SocketType.RAW, constant(protocol));
    }

    /** A raw socket of the protocol constant {@code protocol} ({@link Nng#PROTOCOLS}' values). */
    public RawSocket(Context context, int protocol) {
        this(context, protocol, null);
    }

    /** A raw socket of the protocol constant {@code protocol}, with {@code options} ({@code null} for the defaults). */
    public RawSocket(Context context, int protocol, SocketOptions options) {
        super(context, options, SocketType.RAW, checked(protocol));
    }

    private static int constant(String protocol) {
        Integer value = Nng.PROTOCOLS.get(Objects.requireNonNull(protocol, "protocol"));
        if (value == null) {
            throw new IllegalArgumentException("protocol is one of " + Nng.PROTOCOLS.keySet() + ", not " + protocol);
        }
        return value;
    }

    private static int checked(int protocol) {
        if (Nng.protocolName(protocol) == null) {
            throw new IllegalArgumentException("protocol is one of " + Nng.PROTOCOLS.values() + ", not " + protocol);
        }
        return protocol;
    }

    private static long pipe(long pipe) {
        if (pipe < 0 || pipe > 0xFFFFFFFFL) {
            throw new IllegalArgumentException("pipe is 0 to 4294967295, not " + pipe);
        }
        return pipe;
    }

    /**
     * Sends {@code message} to whichever pipe the protocol picks and
     * completes with that pipe's id once it is queued.
     */
    public CompletableFuture<Long> sendAsync(final Message message) {
        Objects.requireNonNull(message, "message");
        return Wait.onOp(Native.LIBRARY, this, Kind.RAW_SOCKET_SEND_OP, new Wait.OpAttempt() {
            @Override
            protected long start() {
                long s = acquire();
                try {
                    return Native.rawSocketSend(s, message.header(), message.body());
                } finally {
                    release();
                }
            }

            @Override
            protected Object attempt(long op) {
                long pipe = Native.rawSocketSendOpWait(op);
                return pipe < 0 ? Wait.AGAIN : Long.valueOf(pipe);
            }
        });
    }

    /** {@link #sendAsync}, waiting up to {@code timeout}. */
    public long send(Message message, long timeout, TimeUnit unit) throws InterruptedException {
        return Wait.get(Native.LIBRARY, sendAsync(message), timeout, unit);
    }

    /** Sends {@code message} to the pipe {@code pipe}, completing once it is queued. */
    public CompletableFuture<Void> sendToAsync(long pipe, final Message message) {
        final long to = pipe(pipe);
        Objects.requireNonNull(message, "message");
        return Wait.onOp(Native.LIBRARY, this, Kind.RAW_SOCKET_SEND_TO_OP, new Wait.OpAttempt() {
            @Override
            protected long start() {
                long s = acquire();
                try {
                    return Native.rawSocketSendTo(s, to, message.header(), message.body());
                } finally {
                    release();
                }
            }

            @Override
            protected Object attempt(long op) {
                return Native.rawSocketSendToOpWait(op) ? null : Wait.AGAIN;
            }
        });
    }

    /** {@link #sendToAsync}, waiting up to {@code timeout}. */
    public void sendTo(long pipe, Message message, long timeout, TimeUnit unit) throws InterruptedException {
        Wait.get(Native.LIBRARY, sendToAsync(pipe, message), timeout, unit);
    }

    /** Sends a copy to every pipe and reports what became of them. Never waits. */
    public Broadcast sendToAll(Message message) {
        return toAll(false, 0, message);
    }

    /** {@link #sendToAll} to every pipe but {@code pipe}: what a forwarder wants for a message it just received on it. */
    public Broadcast sendToAllExcluding(long pipe, Message message) {
        return toAll(true, pipe(pipe), message);
    }

    private Broadcast toAll(boolean excluding, long pipe, Message message) {
        Objects.requireNonNull(message, "message");
        long[] out = new long[2];
        long s = acquire();
        try {
            Native.rawSocketSendToAll(s, excluding, pipe, message.header(), message.body(), out);
        } finally {
            release();
        }
        return new Broadcast(out[0], out[1]);
    }

    /** The next message, whole, with the pipe it came in on; bounded by {@code recvTimeout}. */
    public CompletableFuture<Received> recvAsync() {
        return Wait.onTry(this, new Take(kept) {
            @Override
            Object take(long s) {
                return Native.rawSocketRecv(s);
            }
        });
    }

    /** {@link #recvAsync}, waiting up to {@code timeout}: where it passes, kind {@code "ETIMEDOUT"}, losing nothing. */
    public Received recv(long timeout, TimeUnit unit) throws InterruptedException {
        return Wait.get(Native.LIBRARY, recvAsync(), timeout, unit);
    }
}
