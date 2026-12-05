package net.doodleshnookie.weida.mqtt;

import java.util.Objects;
import java.util.OptionalInt;

/**
 * What a publish's hop certified, and nothing more, immutable: none of the
 * kinds means durability or delivery to a subscriber, and the three QoS
 * levels certify three different things.
 */
public final class Completion {
    /** What the hop certified. */
    public enum Kind {
        /** QoS 0: the bytes left this process. */
        SENT,
        /** QoS 1: a PUBACK arrived. */
        ACKNOWLEDGED,
        /** QoS 2: a PUBCOMP arrived. */
        COMPLETE,
        /** A PUBREC of 0x80 or above: the hop refused the message. */
        REFUSED
    }

    /** The kinds by their {@code WEIDA_MQTT_COMPLETION_*} value. */
    private static final Kind[] BY_VALUE = byValue();

    private final Kind kind;
    private final int reasonCode;

    /** A completion with no reason code, as at QoS 0. */
    public Completion(Kind kind) {
        this(kind, -1);
    }

    /** A completion with the hop's reason code, 0 to 255. */
    public Completion(Kind kind, int reasonCode) {
        this.kind = Objects.requireNonNull(kind, "kind");
        if (reasonCode < -1 || reasonCode > 255) {
            throw new IllegalArgumentException("a reason code is 0 to 255, not " + reasonCode);
        }
        this.reasonCode = reasonCode;
    }

    private static Kind[] byValue() {
        Kind[] table = new Kind[Kind.values().length];
        for (Kind kind : Kind.values()) {
            table[(int) Mqtt.constant("WEIDA_MQTT_COMPLETION_" + kind.name())] = kind;
        }
        return table;
    }

    /** From the C ABI's kind and reason code (-1 for none). */
    static Completion of(int kind, int reason) {
        return new Completion(BY_VALUE[kind], reason < 0 ? -1 : reason);
    }

    public Kind kind() {
        return kind;
    }

    /** The acknowledgement's reason code, empty at QoS 0 where there is none. */
    public OptionalInt reasonCode() {
        return Values.optional(reasonCode);
    }

    /**
     * Whether the hop accepted the message. A {@link Kind#REFUSED} completion
     * is not a failure of the call: the exchange ended the way the protocol
     * says it should and the message must not be retransmitted
     * ([MQTT-4.4.0-2]), so it is returned rather than thrown.
     */
    public boolean accepted() {
        return kind != Kind.REFUSED;
    }

    /** Whether the hop's reason code is a failure (0x80 and up, 2.4); 0x10, no matching subscribers, is a success. */
    public boolean isError() {
        return Native.completionIsError(reasonCode);
    }

    @Override
    public String toString() {
        return reasonCode < 0 ? "Completion(" + kind + ")"
                : String.format("Completion(%s, 0x%02X)", kind, reasonCode);
    }
}
