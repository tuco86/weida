package net.doodleshnookie.weida.amqp;

/**
 * One event of a session, immutable ({@link Session#nextEventAsync()}): the
 * session having {@link Type#ENDED ended}, with the error either end ended
 * it with.
 */
public final class SessionEvent {
    /** What happened. */
    public enum Type implements Named {
        ENDED(0, "ended");

        private final int value;
        private final String specName;

        Type(int value, String specName) {
            this.value = value;
            this.specName = specName;
        }

        @Override
        public int value() {
            return value;
        }

        @Override
        public String specName() {
            return specName;
        }

        static Type of(int value) {
            return Values.of(values(), value, "session event");
        }

        @Override
        public String toString() {
            return specName;
        }
    }

    private final Type type;
    private final ErrorCondition error;

    private SessionEvent(long e) {
        this.type = Type.of(Native.sessionEventKind(e));
        this.error = ErrorCondition.of(Native.sessionEventCondition(e));
    }

    /** Copies an event handle out and drops it. */
    static SessionEvent take(long e) {
        try {
            return new SessionEvent(e);
        } finally {
            Native.release(Kind.SESSION_EVENT, e);
        }
    }

    public Type type() {
        return type;
    }

    /** The error the session ended with, or {@code null}. */
    public ErrorCondition error() {
        return error;
    }

    @Override
    public String toString() {
        return "SessionEvent(" + type + ", error=" + error + ")";
    }
}
