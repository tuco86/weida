package net.doodleshnookie.weida.amqp;

import java.util.Map;
import java.util.Objects;

/**
 * The terminal state this end settles deliveries with
 * ({@link Link#settleRangeAsync}), immutable: one of the four outcomes of
 * Part 3 section 3.4 and what that outcome carries. A rejection carries an
 * error ({@code condition} an {@code amqp:...} symbol, and a description); a
 * modification its two flags, each {@code null} for unset (unset is not
 * false: the specification gives them no default, and unset leaves the
 * node's own policy in charge), and annotations to merge into the
 * message's.
 */
public final class Disposition {
    private static final Disposition ACCEPTED = new Disposition(Outcome.Type.ACCEPTED, null, null, null, null, null);
    private static final Disposition RELEASED = new Disposition(Outcome.Type.RELEASED, null, null, null, null, null);

    private final Outcome.Type type;
    private final String condition;
    private final String description;
    private final Boolean deliveryFailed;
    private final Boolean undeliverableHere;
    private final byte[] messageAnnotations;

    private Disposition(Outcome.Type type, String condition, String description, Boolean deliveryFailed,
            Boolean undeliverableHere, byte[] messageAnnotations) {
        this.type = type;
        this.condition = condition;
        this.description = description;
        this.deliveryFailed = deliveryFailed;
        this.undeliverableHere = undeliverableHere;
        this.messageAnnotations = messageAnnotations;
    }

    /** The message was processed and the sender may retire it. */
    public static Disposition accepted() {
        return ACCEPTED;
    }

    /** Invalid and unprocessable, with no error. */
    public static Disposition rejected() {
        return rejected(null, null);
    }

    /** Invalid and unprocessable: {@code condition} {@code null} for no error (a description then goes nowhere). */
    public static Disposition rejected(String condition, String description) {
        return new Disposition(Outcome.Type.REJECTED, Values.optionalText("condition", condition),
                Values.optionalText("description", description), null, null, null);
    }

    /** Unchanged and available again; the delivery-count is not incremented. */
    public static Disposition released() {
        return RELEASED;
    }

    /** Available again, with a note: each flag {@code null} for unset. */
    public static Disposition modified(Boolean deliveryFailed, Boolean undeliverableHere) {
        return new Disposition(Outcome.Type.MODIFIED, null, null, deliveryFailed, undeliverableHere, null);
    }

    /** {@link #modified(Boolean, Boolean)} with annotations: a map, string keys as symbols, encoded here. */
    public static Disposition modified(Boolean deliveryFailed, Boolean undeliverableHere,
            Map<?, ?> messageAnnotations) {
        return new Disposition(Outcome.Type.MODIFIED, null, null, deliveryFailed, undeliverableHere,
                AmqpValue.encodeMap("messageAnnotations", messageAnnotations));
    }

    /** The outcome of {@code type} carrying nothing. */
    public static Disposition of(Outcome.Type type) {
        switch (Objects.requireNonNull(type, "type")) {
            case ACCEPTED:
                return ACCEPTED;
            case REJECTED:
                return rejected();
            case RELEASED:
                return RELEASED;
            default:
                return modified(null, null);
        }
    }

    public Outcome.Type type() {
        return type;
    }

    /** The C outcome, for one settle; the caller drops it. */
    long build() {
        long o = Native.outcomeNew(type.value());
        try {
            if (condition != null) {
                Native.outcomeSetError(o, condition, description);
            }
            if (type == Outcome.Type.MODIFIED) {
                Native.outcomeSetDeliveryFailed(o, Values.tristate(deliveryFailed));
                Native.outcomeSetUndeliverableHere(o, Values.tristate(undeliverableHere));
                if (messageAnnotations != null) {
                    Native.outcomeSetMessageAnnotations(o, messageAnnotations);
                }
            }
            return o;
        } catch (RuntimeException | Error e) {
            Native.release(Kind.OUTCOME, o);
            throw e;
        }
    }

    @Override
    public String toString() {
        return type.specName();
    }
}
