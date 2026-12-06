package net.doodleshnookie.weida.zmq;

import static java.nio.charset.StandardCharsets.UTF_8;
import static net.doodleshnookie.weida.testing.Waits.UNIT;
import static net.doodleshnookie.weida.testing.Waits.WAIT;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.function.Executable;

/** What the tests of this package share: bytes, messages and the slow joiner. */
final class Messages {
    private Messages() {}

    static byte[] bytes(String text) {
        return text.getBytes(UTF_8);
    }

    static String text(byte[] bytes) {
        return new String(bytes, UTF_8);
    }

    /** A message of one frame per string. */
    static Multipart message(String... frames) {
        byte[][] octets = new byte[frames.length][];
        for (int i = 0; i < frames.length; i++) {
            octets[i] = bytes(frames[i]);
        }
        return new Multipart(octets);
    }

    /** The frames of {@code message} as strings. */
    static List<String> texts(Multipart message) {
        List<String> out = new ArrayList<>();
        for (byte[] frame : message) {
            out.add(text(frame));
        }
        return out;
    }

    static void assertMessage(Multipart actual, String... frames) {
        assertEquals(List.of(frames), texts(actual));
    }

    /** The failure {@code call} throws, which must be a {@link ZmqException} of {@code kind}. */
    static ZmqException failure(String kind, Executable call) {
        ZmqException e = assertThrows(ZmqException.class, call);
        assertEquals(kind, e.kind(), e.toString());
        return e;
    }

    /** Publishes until a subscriber's queue took a copy: the zguide's slow joiner, which only a Published tells. */
    static Published publishedOnce(PubSocket publisher, Multipart message) throws InterruptedException {
        while (true) {
            Published published = publisher.send(message, WAIT, UNIT);
            if (published.delivered() == 1) {
                return published;
            }
            Thread.sleep(10);
        }
    }

    /** The same for an XPUB. */
    static Published publishedOnce(XPubSocket publisher, Multipart message) throws InterruptedException {
        while (true) {
            Published published = publisher.send(message, WAIT, UNIT);
            if (published.delivered() == 1) {
                return published;
            }
            Thread.sleep(10);
        }
    }

    /** Gives {@code future} a moment and asserts that it still waits: a parked call. */
    static void parked(CompletableFuture<?> future) throws InterruptedException {
        TimeUnit.MILLISECONDS.sleep(50);
        assertFalse(future.isDone(), "it should still wait");
    }
}
