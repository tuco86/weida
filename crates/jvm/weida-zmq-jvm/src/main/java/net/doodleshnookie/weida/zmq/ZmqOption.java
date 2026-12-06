package net.doodleshnookie.weida.zmq;

/**
 * One row of libzmq's option table and what this library does with it:
 * honoured under a binding it names, or refused for one of five reasons,
 * never silently ignored. Immutable; the rows are {@link Zmq#OPTIONS}.
 */
public final class ZmqOption {
    /** Where libzmq sets the option: {@code zmq_setsockopt} or {@code zmq_ctx_set}. */
    public enum Scope {
        SOCKET,
        CONTEXT
    }

    /** Why a row is refused, the five reasons of the library's table. */
    public enum Reason {
        /** The transport it configures is not implemented. */
        NO_TRANSPORT("no transport"),
        /** A libzmq DRAFT option, absent from stable libzmq builds too. */
        DRAFT_ONLY("draft only"),
        /** Deprecated by libzmq in favour of ZAP. */
        ZAP_INSTEAD("deprecated in favour of ZAP"),
        /** Replaced by a weida-runtime construct (the context's worker threads, ...). */
        RUNTIME_INSTEAD("replaced by a weida-runtime construct"),
        /** Not implemented. */
        ABSENT("absent");

        private final String words;

        Reason(String words) {
            this.words = words;
        }

        /** The reason as the Python package's tag says it: {@code "no transport"}, ... */
        public String words() {
            return words;
        }

        /** The {@code WEIDA_ZMQ_REFUSAL_*} value's reason. */
        static Reason of(int refusal) {
            return values()[refusal];
        }
    }

    private final String name;
    private final Scope scope;
    private final boolean honoured;
    private final String binding;
    private final Reason reason;
    private final String refusal;

    /** Row {@code index} of the library's table. */
    ZmqOption(int index) {
        this.name = Native.optionName(index);
        this.scope = Native.optionScope(index) == (int) Zmq.constant("WEIDA_ZMQ_SCOPE_CONTEXT") ? Scope.CONTEXT
                : Scope.SOCKET;
        this.honoured = Native.optionHonoured(index);
        this.binding = honoured ? Native.optionBinding(index) : null;
        this.reason = honoured ? null : Reason.of(Native.optionRefusalKind(index));
        this.refusal = honoured ? null : Native.optionRefusal(index);
    }

    /** libzmq's own name, {@code ZMQ_SNDHWM} and the like. */
    public String name() {
        return name;
    }

    public Scope scope() {
        return scope;
    }

    /** Whether this library implements the option. */
    public boolean honoured() {
        return honoured;
    }

    /** What an honoured option is bound to here, {@code null} for a refused one. */
    public String binding() {
        return binding;
    }

    /** Which of the five reasons a refusal is, {@code null} for an honoured option. */
    public Reason reason() {
        return reason;
    }

    /** The whole refusal in words, which is what the exception carries; {@code null} for an honoured option. */
    public String refusal() {
        return refusal;
    }

    @Override
    public String toString() {
        return honoured ? "ZmqOption(" + name + " honoured: " + binding + ")"
                : "ZmqOption(" + name + " refused: " + refusal + ")";
    }
}
