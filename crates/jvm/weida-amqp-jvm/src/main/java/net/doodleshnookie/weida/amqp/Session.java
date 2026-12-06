package net.doodleshnookie.weida.amqp;

import java.util.ArrayDeque;
import java.util.Iterator;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.OptionalInt;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import net.doodleshnookie.weida.core.Wait;

/**
 * One session ({@link Connection#beginAsync}): the two channel numberings and
 * the window its links ride on. Every operation exists twice, as on a
 * {@link Connection}. The reads ({@link #incomingChannel()},
 * {@link #windows()}, {@link #state()}, {@link #maySend()}) wait, a
 * millisecond at a time, while an operation of the session runs: the
 * library answers them again rather than waiting behind it.
 */
public final class Session extends AmqpHandle {
    /** The connection it was begun on, kept as long as the session is. */
    private final Connection connection;
    /** Events taken for a caller that gave up first, handed out before the library is asked again. */
    private final ArrayDeque<SessionEvent> kept = new ArrayDeque<SessionEvent>();

    Session(long ptr, Connection connection) {
        super(Kind.SESSION, ptr);
        this.connection = connection;
    }

    /** The connection the session was begun on. */
    public Connection connection() {
        return connection;
    }

    /** {@link #attachAsync(String, Role, String, AttachOptions)} with the library's defaults. */
    public CompletableFuture<Link> attachAsync(String name, Role role, String address) {
        return attachAsync(name, role, address, AttachOptions.defaults());
    }

    /**
     * Attaches a link, completing once the answering {@code attach} has
     * arrived: until then nothing is known about what the peer actually
     * created. {@code name} is the link's identity between the two
     * containers; {@code address} ({@code null} for none) names the
     * terminus of this end, a sender's target or a receiver's source;
     * {@code options} may give whole termini in its place.
     *
     * @throws IllegalArgumentException for an address or {@code dynamic}
     *     beside a terminus of this end
     */
    public CompletableFuture<Link> attachAsync(final String name, final Role role, final String address,
            final AttachOptions options) {
        Values.text("name", name);
        Objects.requireNonNull(role, "role");
        Values.optionalText("address", address);
        Objects.requireNonNull(options, "options");
        options.check(role, address);
        return Wait.onOp(Native.LIBRARY, this, Kind.SESSION_ATTACH_OP, new Wait.OpAttempt() {
            @Override
            protected long start() {
                long o = options.build(name, role, address);
                try {
                    long s = acquire();
                    try {
                        return Native.sessionAttach(s, o);
                    } finally {
                        release();
                    }
                } finally {
                    Native.release(Kind.LINK_OPTIONS, o);
                }
            }

            @Override
            protected Object attempt(long op) {
                long l = Native.attachOpWait(op);
                return l == 0 ? Wait.AGAIN : new Link(l, Session.this);
            }
        });
    }

    /** {@link #attachAsync(String, Role, String)}, waiting up to {@code timeout}. */
    public Link attach(String name, Role role, String address, long timeout, TimeUnit unit)
            throws InterruptedException {
        return get(attachAsync(name, role, address), timeout, unit);
    }

    /** {@link #attachAsync(String, Role, String, AttachOptions)}, waiting up to {@code timeout}. */
    public Link attach(String name, Role role, String address, AttachOptions options, long timeout, TimeUnit unit)
            throws InterruptedException {
        return get(attachAsync(name, role, address, options), timeout, unit);
    }

    /**
     * Replenishes this session's incoming window and tells the peer;
     * {@code echo} asks it to answer with its own flow. The window shrinks
     * as transfers arrive and grows again only when the receiver says so;
     * this is the saying so.
     */
    public CompletableFuture<Void> flowAsync(final boolean echo) {
        return run(Kind.SESSION_FLOW_OP, new Step() {
            @Override
            long call(long ptr) {
                return Native.sessionFlow(ptr, echo);
            }

            @Override
            int poll(long op) {
                return Native.flowOpWait(op);
            }
        });
    }

    /** {@link #flowAsync}, waiting up to {@code timeout}. */
    public void flow(boolean echo, long timeout, TimeUnit unit) throws InterruptedException {
        get(flowAsync(echo), timeout, unit);
    }

    /** {@link #endAsync(String, String)} without an error. */
    public CompletableFuture<Void> endAsync() {
        return endAsync(null, null);
    }

    /** Ends the session, with a {@code condition} and {@code description} when given. Idempotent. */
    public CompletableFuture<Void> endAsync(String condition, String description) {
        final String c = Values.optionalText("condition", condition);
        final String d = Values.optionalText("description", description);
        return run(Kind.SESSION_END_OP, new Step() {
            @Override
            long call(long ptr) {
                return Native.sessionEnd(ptr, c, d);
            }

            @Override
            int poll(long op) {
                return Native.endOpWait(op);
            }
        });
    }

    /** {@link #endAsync()}, waiting up to {@code timeout}. */
    public void end(long timeout, TimeUnit unit) throws InterruptedException {
        get(endAsync(), timeout, unit);
    }

    /** {@link #endAsync(String, String)}, waiting up to {@code timeout}. */
    public void end(String condition, String description, long timeout, TimeUnit unit) throws InterruptedException {
        get(endAsync(condition, description), timeout, unit);
    }

    /** The channel this session writes into every frame it sends. */
    public int outgoingChannel() {
        long s = acquire();
        try {
            return Native.sessionOutgoingChannel(s);
        } finally {
            release();
        }
    }

    /**
     * The channel the peer writes into every frame it sends, a different
     * number in general; empty before the answering {@code begin}.
     */
    public OptionalInt incomingChannel() {
        long channel = read(new Read() {
            @Override
            long call(long ptr) {
                return Native.sessionIncomingChannel(ptr);
            }
        }, Native.AGAIN_NUMBER);
        return channel < 0 ? OptionalInt.empty() : OptionalInt.of((int) channel);
    }

    /** The flow-control variables. */
    public Windows windows() {
        return Windows.take(read(new Read() {
            @Override
            long call(long ptr) {
                return Native.sessionWindows(ptr);
            }
        }, 0));
    }

    /** Where the session is. */
    public SessionState state() {
        long state = read(new Read() {
            @Override
            long call(long ptr) {
                return Native.sessionGetState(ptr);
            }
        }, 0);
        try {
            return SessionState.of(Native.sessionStateKind(state));
        } finally {
            Native.release(Kind.SESSION_STATE, state);
        }
    }

    /** Whether the session window has room for one more transfer frame. */
    public boolean maySend() {
        return read(new Read() {
            @Override
            long call(long ptr) {
                return Native.sessionMaySend(ptr);
            }
        }, -1) == 1;
    }

    /**
     * The next session event: {@link SessionEvent.Type#ENDED} with the error
     * either end ended with; {@code null} once the session has ended and
     * every event was taken. A wait that is cancelled or times out loses
     * nothing.
     */
    public CompletableFuture<SessionEvent> nextEventAsync() {
        return Wait.onTry(this, new Wait.Attempt() {
            @Override
            protected Object attempt(long s) {
                synchronized (kept) {
                    SessionEvent event = kept.poll();
                    if (event != null) {
                        return event;
                    }
                }
                long e = Native.sessionNextEvent(s);
                if (e == 0) {
                    return Wait.AGAIN;
                }
                return e == Native.NONE ? null : SessionEvent.take(e);
            }

            @Override
            protected void unclaimed(Object result, Throwable error) {
                if (result instanceof SessionEvent) {
                    synchronized (kept) {
                        kept.addFirst((SessionEvent) result);
                    }
                }
            }
        });
    }

    /** {@link #nextEventAsync()}, waiting up to {@code timeout}: where it passes, kind {@code "Timeout"}. */
    public SessionEvent nextEvent(long timeout, TimeUnit unit) throws InterruptedException {
        return get(nextEventAsync(), timeout, unit);
    }

    /**
     * The session's events, each waited for with no timeout, until it has
     * ended. An interrupt of the waiting thread ends the wait with kind
     * {@code "Interrupted"}, the interrupt status set again; leaving the
     * iteration early leaves the session usable.
     */
    public Iterable<SessionEvent> events() {
        return new Iterable<SessionEvent>() {
            @Override
            public Iterator<SessionEvent> iterator() {
                return new Iterator<SessionEvent>() {
                    private SessionEvent next;
                    private boolean ended;

                    @Override
                    public boolean hasNext() {
                        if (next == null && !ended) {
                            next = forever(nextEventAsync());
                            ended = next == null;
                        }
                        return next != null;
                    }

                    @Override
                    public SessionEvent next() {
                        if (!hasNext()) {
                            throw new NoSuchElementException("the session ended");
                        }
                        SessionEvent event = next;
                        next = null;
                        return event;
                    }

                    @Override
                    public void remove() {
                        throw new UnsupportedOperationException("remove");
                    }
                };
            }
        };
    }

    @Override
    public String toString() {
        return "Session()";
    }
}
