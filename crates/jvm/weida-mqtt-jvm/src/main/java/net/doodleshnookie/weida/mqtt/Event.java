package net.doodleshnookie.weida.mqtt;

/**
 * One event of a connection that {@link Events#nextEventAsync()} returns,
 * immutable: a delivery, an exchange resumed from an earlier connection
 * that completed (it has no caller left to complete), or a message the
 * session held from an earlier connection that the library gave up on (it
 * no longer fits what the server accepts). The end of the connection is not
 * an event: it is thrown.
 */
public final class Event {
    /** What happened. */
    public enum Kind {
        /** {@link #delivery()} arrived. */
        DELIVERED,
        /** The exchange of {@link #packetId()} completed with {@link #completion()}. */
        COMPLETED,
        /** The message of {@link #packetId()} was released, for {@link #cause()}. */
        ABANDONED
    }

    private final Kind kind;
    private final Delivery delivery;
    private final int packetId;
    private final Completion completion;
    private final String cause;

    Event(Kind kind, Delivery delivery, int packetId, Completion completion, String cause) {
        this.kind = kind;
        this.delivery = delivery;
        this.packetId = packetId;
        this.completion = completion;
        this.cause = cause;
    }

    public Kind kind() {
        return kind;
    }

    /** The delivery of a {@link Kind#DELIVERED} event; otherwise {@code null}. */
    public Delivery delivery() {
        return delivery;
    }

    /** The original Packet Identifier of a {@link Kind#COMPLETED} or {@link Kind#ABANDONED} event; otherwise -1. */
    public int packetId() {
        return packetId;
    }

    /** What the hop certified for a {@link Kind#COMPLETED} event; otherwise {@code null}. */
    public Completion completion() {
        return completion;
    }

    /** Why the message of an {@link Kind#ABANDONED} event was released; otherwise {@code null}. */
    public String cause() {
        return cause;
    }

    @Override
    public String toString() {
        switch (kind) {
            case DELIVERED:
                return "Event(DELIVERED, " + delivery + ")";
            case COMPLETED:
                return "Event(COMPLETED, " + packetId + ", " + completion + ")";
            default:
                return "Event(ABANDONED, " + packetId + ", " + cause + ")";
        }
    }
}
