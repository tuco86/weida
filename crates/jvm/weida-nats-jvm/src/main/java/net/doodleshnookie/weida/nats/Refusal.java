package net.doodleshnookie.weida.nats;

/**
 * An {@code -ERR} that leaves the connection alone, immutable, with no
 * public constructor: a publish or subscription outside the user's
 * permissions, a malformed subject, the subscription limit. The call that
 * caused it returned long ago, which is why this is where an application
 * learns that a publish was not accepted ({@link Connection#refusals()}).
 */
public final class Refusal {
    private final RefusalKind kind;
    private final String subject;
    private final String reason;

    /** Called by the JNI glue; the signature is cached in its glue_init. */
    Refusal(int kind, String subject, String reason) {
        this.kind = RefusalKind.of(kind);
        this.subject = subject;
        this.reason = reason;
    }

    public RefusalKind kind() {
        return kind;
    }

    /** The subject the sentence names, or {@code null} where it names none. */
    public String subject() {
        return subject;
    }

    /** The server's own sentence. */
    public String reason() {
        return reason;
    }

    @Override
    public String toString() {
        return "Refusal(" + kind + ", subject=" + subject + ", reason=" + reason + ")";
    }
}
