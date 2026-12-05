package net.doodleshnookie.weida.nng;

import java.util.Arrays;

/**
 * A message as a raw socket sees it: a {@link #header()} and a
 * {@link #body()}, which go out in that order. The eleven socket classes
 * take and hand out the body alone as a {@code byte[]}; {@code Message} is
 * {@link RawSocket}'s, where the protocol's header words are the
 * application's: a raw receive answers the message exactly as it arrived,
 * protocol header words (a request id, a tag stack, a hop count) included,
 * as the body with an empty header, and a raw send takes the header words
 * either in front of the body or as the header.
 *
 * <p>The arrays are kept as given, not copied, and read when the message is
 * sent; a received message's arrays are its own. Two messages are equal when
 * their headers and bodies hold the same bytes.
 */
public final class Message {
    private final byte[] header;
    private final byte[] body;

    /** An empty message. */
    public Message() {
        this(Values.EMPTY, Values.EMPTY);
    }

    /** A message of {@code body} with no header. */
    public Message(byte[] body) {
        this(body, Values.EMPTY);
    }

    /** A message whose {@code header} goes out in front of its {@code body}; the arguments in the Python package's order. */
    public Message(byte[] body, byte[] header) {
        this.body = Values.bytes("body", body);
        this.header = Values.bytes("header", header);
    }

    /** The header words, empty for none. */
    public byte[] header() {
        return header;
    }

    /** The body. */
    public byte[] body() {
        return body;
    }

    @Override
    public boolean equals(Object other) {
        return other instanceof Message && Arrays.equals(((Message) other).header, header)
                && Arrays.equals(((Message) other).body, body);
    }

    @Override
    public int hashCode() {
        return Arrays.hashCode(header) * 31 + Arrays.hashCode(body);
    }

    @Override
    public String toString() {
        return "Message(header=" + header.length + " bytes, body=" + body.length + " bytes)";
    }
}
