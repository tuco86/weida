package net.doodleshnookie.weida.nng;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import net.doodleshnookie.weida.core.Wait;

/**
 * One {@code nng_ctx}: a transaction of its own on a REQ, REP, SURVEYOR or
 * RESPONDENT socket (a request with its own resend deadline, a received
 * request to answer, a survey with its own deadline), so that several run
 * over one socket at once. Made by the socket's {@code context()};
 * {@link #close()} is {@code nng_ctx_close}. A context keeps the socket it
 * was made from reachable. A receive that is cancelled or times out loses
 * nothing, as a socket's.
 */
public abstract class SocketContext extends NngHandle {
    private final NngSocket socket;
    private final int dispatch;
    private final int sendOpKind;
    private final Take.Kept kept = new Take.Kept();

    SocketContext(NngSocket socket, long ptr) {
        super(socket.type.ctxKind, ptr);
        this.socket = socket;
        this.dispatch = socket.type.dispatch;
        this.sendOpKind = socket.type.ctxSendOpKind;
    }

    /** The socket this context runs on. */
    public NngSocket socket() {
        return socket;
    }

    /** {@code nng_ctx_id()}: this context's number within its socket. */
    public long id() {
        long c = acquire();
        try {
            return Native.ctxId(dispatch, c);
        } finally {
            release();
        }
    }

    /**
     * Sends {@code body} on this context, completing once it is queued
     * (bounded by the socket's {@code sendTimeout}); a request or survey
     * starts this context's transaction, a reply answers the one it
     * received (kind {@code "ESTATE"} with none). Cancelling the future
     * withdraws a message not yet queued.
     */
    public CompletableFuture<Void> sendAsync(final byte[] body) {
        Values.bytes("body", body);
        return Wait.onOp(Native.LIBRARY, this, sendOpKind, new Wait.OpAttempt() {
            @Override
            protected long start() {
                long c = acquire();
                try {
                    return Native.ctxSend(dispatch, c, body);
                } finally {
                    release();
                }
            }

            @Override
            protected Object attempt(long op) {
                return Native.ctxSendOpWait(dispatch, op) ? null : Wait.AGAIN;
            }
        });
    }

    /** {@link #sendAsync}, waiting up to {@code timeout}; a timeout withdraws the send as a cancel does. */
    public void send(byte[] body, long timeout, TimeUnit unit) throws InterruptedException {
        Wait.get(Native.LIBRARY, sendAsync(body), timeout, unit);
    }

    /** The next body this context receives (bounded by the socket's {@code recvTimeout}). */
    public CompletableFuture<byte[]> recvAsync() {
        return Wait.onTry(this, new Take(kept) {
            @Override
            Object take(long c) {
                return Native.ctxRecv(dispatch, c);
            }
        });
    }

    /** {@link #recvAsync}, waiting up to {@code timeout}: where it passes, kind {@code "ETIMEDOUT"}, losing nothing. */
    public byte[] recv(long timeout, TimeUnit unit) throws InterruptedException {
        return Wait.get(Native.LIBRARY, recvAsync(), timeout, unit);
    }

    @Override
    public String toString() {
        String name = getClass().getSimpleName();
        try {
            return name + "(id=" + id() + ")";
        } catch (NngException closed) {
            return name + "(closed)";
        }
    }
}
