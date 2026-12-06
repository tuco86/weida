package net.doodleshnookie.weida.amqp;

import java.util.Map;
import java.util.Objects;

/**
 * What the peer committed to for a delivery this end sent: {@code accepted},
 * {@code rejected}, {@code released} or {@code modified}, as the
 * specification spells them ({@link #name()}, {@link #toString()});
 * immutable, copied out when it arrived. {@link #mayBeRedelivered()} answers
 * whether the message may reach a consumer again (accepted and rejected end
 * its life at this node, released and modified put it back);
 * {@link #incrementsDeliveryCount()} whether this attempt counts against a
 * redelivery limit. {@link #error()} is the error a rejection carried;
 * {@link #deliveryFailed()} and {@link #undeliverableHere()} are the flags of
 * a modification, {@code null} where the peer left them unset (unset is not
 * false: it leaves the node's own policy in charge);
 * {@link #messageAnnotations()} the annotations a modification carried. No
 * public constructor: a send, {@link Link#settledAsync} and a link event
 * make one.
 */
public final class Outcome {
    /** The four terminal delivery states of Part 3 section 3.4. */
    public enum Type implements Named {
        ACCEPTED(0x24, "accepted"),
        REJECTED(0x25, "rejected"),
        RELEASED(0x26, "released"),
        MODIFIED(0x27, "modified");

        private final int value;
        private final String specName;

        Type(int value, String specName) {
            this.value = value;
            this.specName = specName;
        }

        /** The outcome's descriptor code, {@code WEIDA_AMQP_OUTCOME_*}. */
        @Override
        public int value() {
            return value;
        }

        @Override
        public String specName() {
            return specName;
        }

        /**
         * The outcome {@code name} names. {@code "received"} is refused with
         * its reason, and any other name with the four (kind
         * {@code "Configuration"}): defaulting a misspelled
         * {@code "acccepted"} to accepted would settle a delivery the caller
         * meant to reject.
         */
        public static Type named(String name) {
            if ("received".equals(name)) {
                throw AmqpException.of(AmqpException.Code.CONFIGURATION, "received is not an outcome: it is the one "
                        + "non-terminal delivery state and describes how far a partial body got, so settling with "
                        + "it would be settling on a progress report");
            }
            return Values.named(values(), name,
                    "is not a delivery outcome; Part 3 section 3.4 names four: accepted, rejected, released, modified");
        }

        static Type of(int value) {
            return Values.of(values(), value, "outcome");
        }

        @Override
        public String toString() {
            return specName;
        }
    }

    private final Type type;
    private final boolean mayBeRedelivered;
    private final boolean incrementsDeliveryCount;
    private final ErrorCondition error;
    private final Boolean deliveryFailed;
    private final Boolean undeliverableHere;
    private final Map<Object, Object> messageAnnotations;

    private Outcome(long o) {
        this.type = Type.of(Native.outcomeKind(o));
        this.mayBeRedelivered = Native.outcomeMayBeRedelivered(o);
        this.incrementsDeliveryCount = Native.outcomeIncrementsDeliveryCount(o);
        this.error = ErrorCondition.of(Native.outcomeError(o));
        this.deliveryFailed = Values.tristate(Native.outcomeDeliveryFailed(o));
        this.undeliverableHere = Values.tristate(Native.outcomeUndeliverableHere(o));
        this.messageAnnotations = Sections.map(Native.outcomeMessageAnnotations(o));
    }

    /** Copies an outcome handle out and drops it. */
    static Outcome take(long o) {
        try {
            return new Outcome(o);
        } finally {
            Native.release(Kind.OUTCOME, o);
        }
    }

    /** Copies an outcome handle out, 0 for none ({@code null}), and drops it. */
    static Outcome takeOptional(long o) {
        return o == 0 ? null : take(o);
    }

    public Type type() {
        return type;
    }

    /** {@code "accepted"}, {@code "rejected"}, {@code "released"} or {@code "modified"}. */
    public String name() {
        return type.specName();
    }

    public boolean mayBeRedelivered() {
        return mayBeRedelivered;
    }

    public boolean incrementsDeliveryCount() {
        return incrementsDeliveryCount;
    }

    /** The error a rejection carried, or {@code null}. */
    public ErrorCondition error() {
        return error;
    }

    /** A modification's delivery-failed flag, {@code null} where unset. */
    public Boolean deliveryFailed() {
        return deliveryFailed;
    }

    /** A modification's undeliverable-here flag, {@code null} where unset. */
    public Boolean undeliverableHere() {
        return undeliverableHere;
    }

    /** The annotations a modification carried, or {@code null}. */
    public Map<Object, Object> messageAnnotations() {
        return messageAnnotations;
    }

    @Override
    public boolean equals(Object other) {
        if (!(other instanceof Outcome)) {
            return false;
        }
        Outcome that = (Outcome) other;
        return type == that.type && mayBeRedelivered == that.mayBeRedelivered
                && incrementsDeliveryCount == that.incrementsDeliveryCount && Objects.equals(error, that.error)
                && Objects.equals(deliveryFailed, that.deliveryFailed)
                && Objects.equals(undeliverableHere, that.undeliverableHere)
                && AmqpValue.same(messageAnnotations, that.messageAnnotations);
    }

    @Override
    public int hashCode() {
        return type.hashCode();
    }

    /** The name, as the specification spells it. */
    @Override
    public String toString() {
        return type.specName();
    }
}
