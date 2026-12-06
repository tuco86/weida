package net.doodleshnookie.weida.amqp;

/**
 * A described value: a descriptor (a {@link Symbol} or an integer) and the
 * value it describes, as filters and outcomes are; immutable. Two are equal
 * where their descriptors and values are, byte arrays by their content.
 */
public final class Described {
    private final Object descriptor;
    private final Object value;

    public Described(Object descriptor, Object value) {
        this.descriptor = descriptor;
        this.value = value;
    }

    public Object descriptor() {
        return descriptor;
    }

    public Object value() {
        return value;
    }

    @Override
    public boolean equals(Object other) {
        if (!(other instanceof Described)) {
            return false;
        }
        Described that = (Described) other;
        return AmqpValue.same(descriptor, that.descriptor) && AmqpValue.same(value, that.value);
    }

    @Override
    public int hashCode() {
        return 31 * AmqpValue.hash(descriptor) + AmqpValue.hash(value);
    }

    @Override
    public String toString() {
        return "Described(" + AmqpValue.show(descriptor) + ", " + AmqpValue.show(value) + ")";
    }
}
