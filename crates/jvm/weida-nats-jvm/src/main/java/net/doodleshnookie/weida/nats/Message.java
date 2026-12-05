package net.doodleshnookie.weida.nats;

import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.OptionalInt;

/**
 * One delivered message, copied out of the library when it arrived, so
 * holding one pins nothing of the connection; immutable, with no public
 * constructor.
 *
 * <p>{@link #subject()} is the literal subject it was published on, as
 * octets, not the pattern that matched it: a subject is remote input that a
 * conforming server may deliver in any encoding, and {@link #subjectStr()}
 * is it as text where it is UTF-8. {@link #sid()} is the subscription this
 * copy was delivered to. {@link #replyTo()} is where the publisher is
 * listening for a response, where there was one: the whole of
 * request-reply's correlation. {@link #payload()} is exactly as long as the
 * control line declared, may be empty and may hold CRLF. The arrays are the
 * message's own and returned as they are, not copied.
 */
public final class Message {
    private final byte[] subject;
    private final long sid;
    private final byte[] replyTo;
    private final byte[] payload;
    private final List<Map.Entry<String, String>> headers;
    private final int status;
    private final boolean noResponders;

    /**
     * {@code headers} name, value, name, value ({@code null} for a message
     * that carried none), {@code status} negative for none. Called by the JNI
     * glue; the signature is cached in its glue_init.
     */
    Message(byte[] subject, long sid, byte[] replyTo, byte[] payload, String[] headers, int status,
            boolean noResponders) {
        this.subject = subject;
        this.sid = sid;
        this.replyTo = replyTo;
        this.payload = payload;
        this.headers = headers == null ? null : Values.pairs(headers);
        this.status = status;
        this.noResponders = noResponders;
    }

    /** The subject it was published on, as octets. */
    public byte[] subject() {
        return subject;
    }

    /** {@link #subject()} as text, or {@code null} where it is not UTF-8. */
    public String subjectStr() {
        return utf8(subject);
    }

    /** The {@code sid} of the subscription this copy was delivered to. */
    public long sid() {
        return sid;
    }

    /** The reply subject as octets, or {@code null} where the publisher gave none. */
    public byte[] replyTo() {
        return replyTo;
    }

    /**
     * {@link #replyTo()} as text, the subject to publish a response to, or
     * {@code null} where there is none or it is not UTF-8 (the C ABI takes a
     * subject as UTF-8 only, so such a subject cannot be published to).
     */
    public String replyToStr() {
        return replyTo == null ? null : utf8(replyTo);
    }

    /** The payload, possibly empty. */
    public byte[] payload() {
        return payload;
    }

    /**
     * The header block as {@code (name, value)} pairs in order, duplicates
     * and case kept, unmodifiable; {@code null} where the message arrived as
     * {@code MSG} rather than {@code HMSG}. A list of pairs rather than a map,
     * because a name may repeat with different values.
     */
    public List<Map.Entry<String, String>> headers() {
        return headers;
    }

    /** The {@code NATS/1.0} status of the header block, e.g. 503; empty for none. */
    public OptionalInt status() {
        return status < 0 ? OptionalInt.empty() : OptionalInt.of(status);
    }

    /** Whether this is the 503 that says nobody was subscribed to a request's subject. */
    public boolean isNoResponders() {
        return noResponders;
    }

    @Override
    public String toString() {
        String text = new String(subject, StandardCharsets.UTF_8);
        return "Message(subject=" + text + ", sid=" + sid + ", payload=" + payload.length + " octets"
                + (status < 0 ? "" : ", status=" + status) + ")";
    }

    /** {@code octets} as strict UTF-8, {@code null} where they are not. */
    static String utf8(byte[] octets) {
        try {
            return StandardCharsets.UTF_8.newDecoder().onMalformedInput(CodingErrorAction.REPORT)
                    .onUnmappableCharacter(CodingErrorAction.REPORT).decode(ByteBuffer.wrap(octets)).toString();
        } catch (CharacterCodingException e) {
            return null;
        }
    }
}
