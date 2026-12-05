package net.doodleshnookie.weida.nng;

/**
 * One event of a socket's pipes, from its {@link PipeEvents}. {@link #kind()}
 * is {@link Kind#ADD_PRE} (a connection wants to become a pipe: <b>answer
 * it</b>), {@link Kind#ADD_POST} (the pipe is in the socket) or
 * {@link Kind#REM_POST} (it is gone, for a pipe that was admitted);
 * {@link #pipe()} is its {@link PipeInfo}.
 *
 * <p>An {@code ADD_PRE} event is answered once, by {@link #accept()} or
 * {@link #reject(String)}. Leaving it unanswered (the object collected, or
 * its stream's bound running out) rejects the pipe: a gate that cannot
 * answer fails closed. A rejected pipe never becomes one, and the dial or
 * listen that made it fails kind {@code "EPEERAUTH"} with the cause.
 */
public final class PipeEvent {
    /** What happened to a pipe. */
    public enum Kind {
        /** A connection wants to become a pipe: a question the application answers. */
        ADD_PRE,
        /** The pipe is in the socket. */
        ADD_POST,
        /** The pipe is gone (only for a pipe that was admitted). */
        REM_POST,
        /** An event this package does not know (a newer library). */
        UNKNOWN;

        static Kind of(int kind) {
            for (Kind k : new Kind[] {ADD_PRE, ADD_POST, REM_POST}) {
                if (Nng.constant("WEIDA_NNG_PIPE_EV_" + k.name()) == kind) {
                    return k;
                }
            }
            return UNKNOWN;
        }
    }

    /** The C event of an unanswered question: what answers it, and rejects it when dropped. */
    static final class Question extends NngHandle {
        Question(long ptr) {
            super(net.doodleshnookie.weida.nng.Kind.PIPE_EVENT, ptr);
        }
    }

    private final Kind kind;
    private final PipeInfo pipe;
    private Question question;

    PipeEvent(Kind kind, PipeInfo pipe, Question question) {
        this.kind = kind;
        this.pipe = pipe;
        this.question = question;
    }

    /** What happened. */
    public Kind kind() {
        return kind;
    }

    /** The pipe it happened to. */
    public PipeInfo pipe() {
        return pipe;
    }

    /** Whether this event needs no more answer: not an {@code ADD_PRE}, or answered. */
    public synchronized boolean answered() {
        return question == null;
    }

    /**
     * Lets the pipe into the socket. Kind {@code "Closed"} where the event
     * was answered already, asks no question, or its bound expired.
     */
    public void accept() {
        Question q = take();
        try {
            long e = q.lease();
            try {
                Native.pipeEventAccept(e);
            } finally {
                q.unlease();
            }
        } finally {
            q.close();
        }
    }

    /** {@link #reject(String)} with no cause. */
    public void reject() {
        reject(null);
    }

    /**
     * Closes the connection, telling the peer nothing (SP has no way to say
     * more). {@code cause} ({@code null} for none) becomes the text of the
     * {@code "EPEERAUTH"} the failed dial or listen reports. Kind
     * {@code "Closed"} as for {@link #accept()}.
     */
    public void reject(String cause) {
        Values.optionalText("cause", cause);
        Question q = take();
        try {
            long e = q.lease();
            try {
                Native.pipeEventReject(e, cause);
            } finally {
                q.unlease();
            }
        } finally {
            q.close();
        }
    }

    private synchronized Question take() {
        Question q = question;
        if (q == null) {
            throw NngException.of(NngException.Code.CLOSED, "the event was answered already, or asks no question");
        }
        question = null;
        return q;
    }

    @Override
    public String toString() {
        return "PipeEvent(" + kind + ", pipe=" + pipe.id() + ")";
    }
}
