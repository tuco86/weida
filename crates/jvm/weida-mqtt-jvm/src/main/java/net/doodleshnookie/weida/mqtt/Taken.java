package net.doodleshnookie.weida.mqtt;

/**
 * One event as the JNI glue copies it out of the library
 * ({@code weida_mqtt_events_next}), before {@link Events} decides what a
 * caller gets: an {@link Event}, a {@link Delivery}, the end of the stream or
 * the failure that ended the connection.
 */
final class Taken {
    /** No event: the connection task finished and every event was taken. */
    static final int END = -2;

    /**
     * The event kinds, in a holder of their own: the JNI glue resolves this
     * class's constructor while the library loads, which initializes the
     * class, and the constants need the loaded library.
     */
    private static final class Kinds {
        static final int DISCONNECTED = (int) Mqtt.constant("WEIDA_MQTT_EVENT_DISCONNECTED");
        static final int DELIVERED = (int) Mqtt.constant("WEIDA_MQTT_EVENT_DELIVERED");
        static final int COMPLETED = (int) Mqtt.constant("WEIDA_MQTT_EVENT_COMPLETED");
        static final int ABANDONED = (int) Mqtt.constant("WEIDA_MQTT_EVENT_ABANDONED");
    }

    final int kind;
    final Delivery delivery;
    final int packetId;
    final int completionKind;
    final int completionReason;
    final String cause;
    final MqttException error;

    /** Called by the JNI glue; the signature is cached in its glue_init. */
    Taken(int kind, Delivery delivery, int packetId, int completionKind, int completionReason, String cause,
            MqttException error) {
        this.kind = kind;
        this.delivery = delivery;
        this.packetId = packetId;
        this.completionKind = completionKind;
        this.completionReason = completionReason;
        this.cause = cause;
        this.error = error;
    }

    boolean isEnd() {
        return kind == END;
    }

    boolean isDelivered() {
        return kind == Kinds.DELIVERED;
    }

    boolean isDisconnected() {
        return kind == Kinds.DISCONNECTED;
    }

    /** Whether the connection ended in order (no server DISCONNECT, no failure). */
    boolean isOrderlyEnd() {
        return kind == Kinds.DISCONNECTED && error.code() == MqttException.Code.NOT_CONNECTED;
    }

    /** Whether this is what an exchange of an earlier connection came to: a completion or an abandoned message. */
    boolean isResumed() {
        return kind == Kinds.COMPLETED || kind == Kinds.ABANDONED;
    }

    /** A delivery, a completion or an abandoned message as an {@link Event}. */
    Event event() {
        if (kind == Kinds.DELIVERED) {
            return new Event(Event.Kind.DELIVERED, delivery, -1, null, null);
        }
        if (kind == Kinds.COMPLETED) {
            return new Event(Event.Kind.COMPLETED, null, packetId, Completion.of(completionKind, completionReason),
                    null);
        }
        if (kind == Kinds.ABANDONED) {
            return new Event(Event.Kind.ABANDONED, null, packetId, null, cause);
        }
        throw unknown();
    }

    /**
     * An event kind this library version added and this package does not
     * know: reported as such rather than mapped onto one it knows, because
     * guessing is what a caller would then have to un-guess.
     */
    MqttException unknown() {
        return MqttException.of(MqttException.Code.CONFIGURATION, "this package does not know the event kind "
                + kind + "; weida-mqtt-jvm is older than libweida_mqtt");
    }
}
