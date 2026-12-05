package net.doodleshnookie.weida.mqtt;

/**
 * One AUTH round the server asked the client to answer, valid while the
 * {@link Authenticator} runs. {@link Kind#CHALLENGE}: the answer becomes the
 * client's Authentication Data. {@link Kind#FINISH}: the server's final data,
 * which the client verifies; any answer accepts the server,
 * {@link #refuse()} refuses it. The first request of a re-authentication is
 * a challenge with no data, because the client speaks first.
 */
public final class AuthRequest extends MqttHandle {
    /** What the server asks. */
    public enum Kind {
        /** The server continues the exchange. */
        CHALLENGE,
        /** The server's final data, to verify. */
        FINISH
    }

    private static final int CHALLENGE = (int) Mqtt.constant("WEIDA_MQTT_AUTH_CHALLENGE");

    private volatile boolean answered;

    AuthRequest(long ptr) {
        super(net.doodleshnookie.weida.mqtt.Kind.AUTH_REQUEST, ptr);
    }

    public Kind kind() {
        long r = acquire();
        try {
            return Native.authRequestKind(r) == CHALLENGE ? Kind.CHALLENGE : Kind.FINISH;
        } finally {
            release();
        }
    }

    /** The server's Authentication Data, or {@code null} when it sent none. */
    public byte[] data() {
        long r = acquire();
        try {
            return Native.authRequestData(r);
        } finally {
            release();
        }
    }

    /** Answers with {@code data}, once; kind {@code "Closed"} where it was already answered or its bound expired. */
    public void respond(byte[] data) {
        byte[] answer = data == null ? Values.EMPTY : data;
        long r = acquire();
        try {
            Native.authRequestAnswer(r, answer);
            answered = true;
        } finally {
            release();
        }
    }

    /** Answers with no data, which accepts a {@link Kind#FINISH}. */
    public void respond() {
        respond(Values.EMPTY);
    }

    /** Refuses: the connect or the re-authentication fails with kind {@code "AuthenticationFailed"}. */
    public void refuse() {
        long r = acquire();
        try {
            Native.authRequestRefuse(r);
            answered = true;
        } finally {
            release();
        }
    }

    boolean answered() {
        return answered;
    }

    @Override
    public String toString() {
        return "AuthRequest()";
    }
}
