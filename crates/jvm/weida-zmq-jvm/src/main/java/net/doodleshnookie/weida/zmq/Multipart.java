package net.doodleshnookie.weida.zmq;

import java.util.AbstractList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.Objects;

/**
 * One ZeroMQ message: one or more frames of bytes, sent and received
 * atomically (all frames or none, 37/ZMTP's rule). A message of no frames
 * does not exist (the smallest is one empty frame, the envelope delimiter
 * every request-reply pattern prepends), so an empty one is libzmq's EINVAL
 * where it is made rather than a failure on the wire.
 *
 * <p>The list of frames cannot change; the frames are byte arrays, kept as
 * given and not copied (Java has no immutable byte array, so a copy would
 * only add one): a caller that changes an array before a send sends the
 * change. A received message's arrays are its own. Two messages are equal
 * when they have the same frames, octet for octet.
 */
public final class Multipart implements Iterable<byte[]> {
    private final byte[][] frames;

    /** A message of {@code frames}, at least one, none {@code null}. */
    public Multipart(byte[]... frames) {
        this(checked(Objects.requireNonNull(frames, "frames").clone()), true);
    }

    /** A message of the frames of {@code frames}, in order. */
    public Multipart(List<byte[]> frames) {
        this(checked(Objects.requireNonNull(frames, "frames").toArray(new byte[0][])), true);
    }

    /** Frames the library produced, or checked already. */
    Multipart(byte[][] frames, boolean trusted) {
        this.frames = frames;
    }

    /** {@link #Multipart(byte[]...)}, named. */
    public static Multipart of(byte[]... frames) {
        return new Multipart(frames);
    }

    private static byte[][] checked(byte[][] frames) {
        if (frames.length == 0) {
            throw ZmqException.invalid("a message has at least one frame; the smallest one is a single empty frame");
        }
        for (int i = 0; i < frames.length; i++) {
            if (frames[i] == null) {
                throw new NullPointerException("frames[" + i + "]");
            }
        }
        return frames;
    }

    /** The number of frames, at least one. */
    public int size() {
        return frames.length;
    }

    /** The frame at {@code index}, the array itself. */
    public byte[] frame(int index) {
        return frames[index];
    }

    /** The frames in order, an unmodifiable list of the arrays themselves. */
    public List<byte[]> frames() {
        return Collections.unmodifiableList(new AbstractList<byte[]>() {
            @Override
            public byte[] get(int index) {
                return frames[index];
            }

            @Override
            public int size() {
                return frames.length;
            }
        });
    }

    @Override
    public Iterator<byte[]> iterator() {
        return frames().iterator();
    }

    /** The frames as the natives take them. */
    byte[][] raw() {
        return frames;
    }

    @Override
    public boolean equals(Object other) {
        return other instanceof Multipart && Arrays.deepEquals(frames, ((Multipart) other).frames);
    }

    @Override
    public int hashCode() {
        return Arrays.deepHashCode(frames);
    }

    @Override
    public String toString() {
        StringBuilder sizes = new StringBuilder();
        for (byte[] frame : frames) {
            if (sizes.length() > 0) {
                sizes.append(", ");
            }
            sizes.append(frame.length);
        }
        return "Multipart(" + frames.length + " frame(s), bytes: [" + sizes + "])";
    }
}
