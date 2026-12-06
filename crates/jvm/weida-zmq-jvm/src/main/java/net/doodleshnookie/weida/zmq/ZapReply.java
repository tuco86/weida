package net.doodleshnookie.weida.zmq;

import java.util.Objects;

/**
 * A ZAP handler's answer (27/ZAP), written by the library:
 * {@link #allowed} or {@link #refused} makes it, and the handler sends
 * {@link #frames()} back on its REP socket; {@link #decode} reads one back.
 * Immutable.
 */
public final class ZapReply {
    private final byte[] requestId;
    private final int status;
    private final String text;
    private final String userId;
    private final byte[] metadata;
    private final Multipart frames;

    /** Called by the JNI glue; the signature is cached in its glue_init. */
    ZapReply(byte[] requestId, int status, String text, String userId, byte[] metadata, byte[][] frames) {
        this.requestId = requestId;
        this.status = status;
        this.text = text;
        this.userId = userId;
        this.metadata = metadata;
        this.frames = new Multipart(frames, true);
    }

    /** A 200 for the request {@code requestId} names, with the user id the connection is known by (a peer's {@link Peer#userId()}). */
    public static ZapReply allowed(byte[] requestId, String userId) {
        return allowed(requestId, userId, null);
    }

    /** {@link #allowed(byte[], String)} with the bytes of the ZAP metadata block, {@code null} for none. */
    public static ZapReply allowed(byte[] requestId, String userId, byte[] metadata) {
        return Native.zapReplyAllowed(Objects.requireNonNull(requestId, "requestId"),
                Values.text("userId", userId), metadata);
    }

    /**
     * A refusal of the request {@code requestId} names: {@code status} 300
     * (temporary), 400 (authentication failure) or 500 (internal error), the
     * {@code WEIDA_ZMQ_ZAP_STATUS_*} constants, with a text for the logs;
     * another status is kind {@code "InvalidArgument"}.
     */
    public static ZapReply refused(byte[] requestId, int status, String text) {
        return Native.zapReplyRefused(Objects.requireNonNull(requestId, "requestId"), status,
                Values.text("text", text));
    }

    /** The reply in a ZAP handler's frames; a message that is not one is kind {@code "ENOCOMPATPROTO"}. */
    public static ZapReply decode(Multipart message) {
        return Native.zapReplyDecode(Objects.requireNonNull(message, "message").raw());
    }

    public byte[] requestId() {
        return requestId.clone();
    }

    /** The status code: 200, 300, 400 or 500. */
    public int status() {
        return status;
    }

    /** The status text. */
    public String text() {
        return text;
    }

    /** The user id of a 200, empty otherwise. */
    public String userId() {
        return userId;
    }

    /** The metadata block's bytes, {@code null} for none. */
    public byte[] metadata() {
        return metadata == null ? null : metadata.clone();
    }

    /** The frames the handler sends back on its REP socket. */
    public Multipart frames() {
        return frames;
    }

    /** Whether the reply is a 200. */
    public boolean isAllowed() {
        return status == 200;
    }

    @Override
    public String toString() {
        return "ZapReply(" + status + " " + text + (userId.isEmpty() ? "" : " user=" + userId) + ")";
    }
}
