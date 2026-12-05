package net.doodleshnookie.weida.amqp;

import java.util.Objects;

/**
 * An AMQP {@code error} (Part 2 section 2.8.14) as the peer or this end sent
 * it: the condition's symbol and an optional description; immutable. A
 * rejection carries one ({@link Outcome#error()}), and so do a detach and an
 * end ({@link LinkEvent#error()}, {@link SessionEvent#error()}).
 */
public final class ErrorCondition {
    private final String condition;
    private final String description;

    public ErrorCondition(String condition, String description) {
        this.condition = Objects.requireNonNull(condition, "condition");
        this.description = description;
    }

    /** {name, description} as the glue copies it out, or {@code null}. */
    static ErrorCondition of(String[] pair) {
        return pair == null ? null : new ErrorCondition(pair[0], pair[1]);
    }

    /** The condition's symbol, e.g. {@code "amqp:not-allowed"}. */
    public String condition() {
        return condition;
    }

    /** The description, or {@code null} for none. */
    public String description() {
        return description;
    }

    @Override
    public boolean equals(Object other) {
        return other instanceof ErrorCondition && ((ErrorCondition) other).condition.equals(condition)
                && Objects.equals(((ErrorCondition) other).description, description);
    }

    @Override
    public int hashCode() {
        return Objects.hash(condition, description);
    }

    /** {@code condition} or {@code condition: description}, as the library's text has it. */
    @Override
    public String toString() {
        return description == null ? condition : condition + ": " + description;
    }
}
