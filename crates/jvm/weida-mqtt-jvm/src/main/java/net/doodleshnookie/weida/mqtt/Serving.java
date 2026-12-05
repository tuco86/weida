package net.doodleshnookie.weida.mqtt;

import java.util.Objects;
import java.util.function.BiConsumer;
import net.doodleshnookie.weida.core.Wait;

/**
 * The authentication queue of one connection and the {@link Authenticator}
 * that answers it (docs/c/mqtt.md, "The authentication queue"). The library
 * asks its AUTH rounds through the queue, and a connect (or a
 * re-authentication) that only waited on its own descriptor would deadlock
 * until the queue's bound refused the request; so the queue is served from
 * the connect on, its descriptor registered with this package's waiter
 * thread beside the op's, one poll over both. It serves its connection for
 * as long as the connection lives, because a re-authentication asks it
 * again; the {@link Client} closes it, and a connect that failed.
 */
final class Serving implements AutoCloseable {
    /**
     * How long a request waits for its answer before the library refuses it.
     * The connect itself is bounded by its connect timeout, which ends the
     * exchange first unless it was raised.
     */
    static final long BOUND_MS = 30_000;

    /** The C queue. */
    static final class Queue extends MqttHandle {
        Queue(long ptr) {
            super(Kind.AUTH_QUEUE, ptr);
        }
    }

    final Queue queue;
    private final Authenticator authenticator;
    /** What the authenticator threw in the current operation, which its failure is chained to. */
    private volatile Throwable failure;

    Serving(Authenticator authenticator) {
        this.authenticator = Objects.requireNonNull(authenticator, "authenticator");
        this.queue = new Queue(Native.authQueueNew(BOUND_MS));
    }

    /** Takes and answers the queue's requests until the queue is closed. */
    void start() {
        take();
    }

    /** Forgets the failure of an earlier operation, before one that may ask again. */
    void reset() {
        failure = null;
    }

    /** {@code failed}, with what the authenticator threw in this operation as its cause. */
    MqttException chained(MqttException failed) {
        Throwable thrown = failure;
        if (thrown != null && failed.getCause() == null) {
            failed.initCause(thrown);
        }
        return failed;
    }

    private void take() {
        Wait.<AuthRequest>onTry(queue, new Wait.Attempt() {
            @Override
            protected Object attempt(long q) {
                long request = Native.authQueueRecv(q);
                return request == 0 ? Wait.AGAIN : new AuthRequest(request);
            }
        }).whenComplete(new BiConsumer<AuthRequest, Throwable>() {
            @Override
            public void accept(AuthRequest request, Throwable closed) {
                // The queue closed: nothing more comes.
                if (request != null) {
                    answer(request);
                    take();
                }
            }
        });
    }

    /**
     * Answers {@code request} with what the authenticator returned, unless it
     * answered itself; a throw refuses, and is the cause of the operation's
     * failure.
     */
    private void answer(AuthRequest request) {
        try {
            byte[] result = authenticator.authenticate(request);
            if (!request.answered()) {
                if (result != null) {
                    request.respond(result);
                } else {
                    request.refuse();
                }
            }
        } catch (Throwable thrown) {
            failure = thrown;
            if (!request.answered()) {
                try {
                    request.refuse();
                } catch (MqttException expired) {
                    // The bound expired first: the library refused it already.
                }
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
