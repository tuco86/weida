package net.doodleshnookie.weida.zmq;

import java.util.Objects;

/**
 * The user id a ZAP handler returned with a 200: a string the handler
 * chose. It proves that that handler said yes, and nothing else: it is not a
 * key, not a routing id and not a weida principal. Immutable.
 */
public final class ZapUserId {
    private final String text;

    /** A user id, for comparing with what a handler issued. */
    public ZapUserId(String text) {
        this.text = Objects.requireNonNull(text, "text");
    }

    /** The string itself. */
    public String text() {
        return text;
    }

    @Override
    public boolean equals(Object other) {
        return other instanceof ZapUserId && ((ZapUserId) other).text.equals(text);
    }

    @Override
    public int hashCode() {
        return text.hashCode();
    }

    /** The string itself. */
    @Override
    public String toString() {
        return text;
    }
}
