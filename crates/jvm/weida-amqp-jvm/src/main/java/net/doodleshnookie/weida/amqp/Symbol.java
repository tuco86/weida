package net.doodleshnookie.weida.amqp;

import java.util.Objects;

/**
 * An AMQP {@code symbol}: ASCII text that encodes as a symbol, not as a
 * string, immutable. A decoded map's symbol keys are {@code Symbol}s, so an
 * annotation is read as {@code annotations.get(Symbol.of("x-opt-route"))};
 * equal to another {@code Symbol} of the same text, never to a
 * {@link String}.
 */
public final class Symbol implements Comparable<Symbol> {
    private final String value;

    private Symbol(String value) {
        this.value = value;
    }

    /** The symbol of {@code value}, which is ASCII. */
    public static Symbol of(String value) {
        Objects.requireNonNull(value, "value");
        for (int i = 0; i < value.length(); i++) {
            if (value.charAt(i) > 0x7f) {
                throw new IllegalArgumentException("a symbol is ASCII: \"" + value + "\" is not");
            }
        }
        return new Symbol(value);
    }

    /** The text. */
    public String value() {
        return value;
    }

    @Override
    public boolean equals(Object other) {
        return other instanceof Symbol && ((Symbol) other).value.equals(value);
    }

    @Override
    public int hashCode() {
        return value.hashCode();
    }

    @Override
    public int compareTo(Symbol other) {
        return value.compareTo(other.value);
    }

    /** The text, as the symbol is written. */
    @Override
    public String toString() {
        return value;
    }
}
