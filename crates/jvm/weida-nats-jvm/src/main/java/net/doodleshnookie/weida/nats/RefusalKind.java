package net.doodleshnookie.weida.nats;

/**
 * What a refused operation was refused for. {@link #UNKNOWN} is a sentence
 * this package has no name for (the library's kind is non-exhaustive).
 */
public enum RefusalKind {
    /** The user may not publish to or subscribe to a subject. */
    PERMISSION_VIOLATION,
    /** The server found a subject malformed. */
    INVALID_SUBJECT,
    /** The server's subscription limit. */
    SUBSCRIPTION_LIMIT,
    /** A sentence this package has no name for. */
    UNKNOWN;

    /** The {@code WEIDA_NATS_REFUSAL_*} constant of this kind. */
    public int code() {
        return (int) Nats.constant("WEIDA_NATS_REFUSAL_" + name());
    }

    /** The kind of a {@code WEIDA_NATS_REFUSAL_*} constant, {@link #UNKNOWN} for one this package does not know. */
    public static RefusalKind of(int code) {
        for (RefusalKind kind : values()) {
            if (kind.code() == code) {
                return kind;
            }
        }
        return UNKNOWN;
    }
}
