package net.doodleshnookie.weida.nng;

/**
 * What a {@link RawSocket} received: the {@link #pipe()} the message came in
 * on, which {@link RawSocket#sendToAsync} sends back to, and the
 * {@link #message()} exactly as it arrived (the Python package's
 * {@code (pipe, Message)}). Immutable.
 */
public final class Received {
    private final long pipe;
    private final Message message;

    /** Called by the JNI glue; the signature is cached in its glue_init. */
    Received(long pipe, byte[] header, byte[] body) {
        this.pipe = pipe;
        this.message = new Message(body, header);
    }

    /** The id of the pipe the message came in on. */
    public long pipe() {
        return pipe;
    }

    /** The message, the protocol's header words in front of the body. */
    public Message message() {
        return message;
    }

    @Override
    public String toString() {
        return "Received(pipe=" + pipe + ", " + message + ")";
    }
}
