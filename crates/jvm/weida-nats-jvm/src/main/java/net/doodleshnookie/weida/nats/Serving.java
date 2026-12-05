package net.doodleshnookie.weida.nats;

import java.util.Objects;
import java.util.function.BiConsumer;
import net.doodleshnookie.weida.core.Wait;

/**
 * The nonce queue of one connect and the {@link Signer} that answers it
 * (docs/c/nats.md, "The nonce queue"). The Rust library calls a signer
 * synchronously on the handshake; a C ABI takes no callback, so the request
 * arrives on a queue, which must be served while the connect that needs it
 * is awaited: a connect that only waited on its own descriptor would hang
 * until the queue's bound refused the request. So the queue is served from
 * before the connect starts, its descriptor registered with this package's
 * waiter thread beside the connect op's, one poll over both, and closed once
 * the connect finished (a queue serves the connects it is given, one request
 * each).
 */
final class Serving implements AutoCloseable {
    /**
     * How long a request waits for its answer before the library refuses it.
     * The connect itself is bounded by its handshake timeout, which ends the
     * exchange first unless it was raised.
     */
    static final long BOUND_MS = 30_000;

    /** The C queue. */
    static final class Queue extends NatsHandle {
        Queue(long ptr) {
            super(Kind.NONCE_QUEUE, ptr);
        }
    }

    /** One request of the queue: the server's nonce, answered once; closing it refuses it when unanswered. */
    static final class Request extends NatsHandle {
        Request(long ptr) {
            super(Kind.NONCE_REQUEST, ptr);
        }
    }

    final Queue queue;
    private final Signer signer;
    /** What the signer threw or answered wrongly, which the connect's failure is chained to. */
    private volatile Throwable failure;

    Serving(Signer signer) {
        this.signer = Objects.requireNonNull(signer, "signer");
        this.queue = new Queue(Native.nonceQueueNew(BOUND_MS));
    }

    /** Takes and answers the queue's requests until the queue is closed. */
    void start() {
        take();
    }

    /** {@code failed}, with what the signer threw as its cause. */
    NatsException chained(NatsException failed) {
        Throwable thrown = failure;
        if (thrown != null && failed.getCause() == null) {
            failed.initCause(thrown);
        }
        return failed;
    }

    private void take() {
        Wait.<Request>onTry(queue, new Wait.Attempt() {
            @Override
            protected Object attempt(long q) {
                long request = Native.nonceQueueRecv(q);
                return request == 0 ? Wait.AGAIN : new Request(request);
            }
        }).whenComplete(new BiConsumer<Request, Throwable>() {
            @Override
            public void accept(Request request, Throwable closed) {
                // The queue closed: nothing more comes.
                if (request != null) {
                    answer(request);
                    take();
                }
            }
        });
    }

    /**
     * Answers {@code request} with what the signer returned; a throw or a
     * {@code null} refuses it, and is the cause of the connect's failure.
     */
    private void answer(Request request) {
        try {
            byte[] nonce;
            long r = request.lease();
            try {
                nonce = Native.nonceRequestNonce(r);
            } finally {
                request.unlease();
            }
            SignedNonce signed = signer.sign(nonce);
            if (signed == null) {
                throw new NullPointerException("a signer returns a SignedNonce; it returned null");
            }
            r = request.lease();
            try {
                Native.nonceRequestAnswer(r, signed.signature(), signed.publicKey());
            } finally {
                request.unlease();
            }
        } catch (Throwable thrown) {
            failure = thrown;
            try {
                long r = request.lease();
                try {
                    Native.nonceRequestRefuse(r);
                } finally {
                    request.unlease();
                }
            } catch (NatsException expired) {
                // The bound expired first: the library refused it already.
            }
        } finally {
            request.close();
        }
    }

    @Override
    public void close() {
        queue.close();
    }
}
