package net.doodleshnookie.weida.nng;

import static java.util.concurrent.TimeUnit.MICROSECONDS;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import java.util.OptionalLong;
import org.junit.jupiter.api.Test;

/**
 * Java values to the C ABI's argument shapes: refused where they are
 * written, with the argument's name. The Python package's
 * tests/unit/test_convert.py, through the package's own API; what Java's
 * types already refuse (a string as a payload, a number that is not one) has
 * no test here (docs/libraries/nng-jvm.md section 8).
 */
class ConvertTest {
    @Test
    void aPayloadIsTheArrayGiven() {
        byte[] payload = Io.bytes("hello");
        assertSame(payload, new Message(payload).body(), "a byte[] is kept, not copied");
        byte[] header = Io.bytes("h");
        assertSame(header, new Message(payload, header).header());
    }

    @Test
    void aMessageTakesBytesAndNamesWhatIsMissing() {
        NullPointerException body = assertThrows(NullPointerException.class, () -> new Message(null));
        assertEquals("body", body.getMessage());
        NullPointerException header = assertThrows(NullPointerException.class,
                () -> new Message(new byte[0], null));
        assertEquals("header", header.getMessage());
    }

    @Test
    void badDurationsAreRefused() {
        assertThrows(IllegalArgumentException.class, () -> SocketOptions.builder().sendTimeout(-1, SECONDS));
        assertThrows(IllegalArgumentException.class, () -> SocketOptions.builder().surveyTime(-5, MILLISECONDS));
        assertThrows(IllegalArgumentException.class, () -> Context.builder().closeBudget(-1, SECONDS));
    }

    @Test
    void durationsAreWholeMillisecondsOfTheirUnit() {
        // TimeUnit.toMillis truncates, where Python rounds a float of seconds.
        assertEquals(OptionalLong.of(0), SocketOptions.builder().sendTimeout(400, MICROSECONDS).build()
                .sendTimeoutMillis());
        assertEquals(OptionalLong.of(1), SocketOptions.builder().sendTimeout(1600, MICROSECONDS).build()
                .sendTimeoutMillis());
        assertEquals(OptionalLong.of(1500), SocketOptions.builder().sendTimeout(1500, MILLISECONDS).build()
                .sendTimeoutMillis());
    }

    @Test
    void unsetIsTheAbisNoneAndZeroIsZero() {
        assertEquals(OptionalLong.empty(), SocketOptions.builder().build().sendTimeoutMillis());
        assertEquals(OptionalLong.of(0), SocketOptions.builder().sendTimeout(0, SECONDS).build().sendTimeoutMillis());
    }

    @Test
    void integersAreHeldToTheirCType() {
        assertEquals(255, SocketOptions.builder().maxTtl(255).build().maxTtl());
        assertThrows(IllegalArgumentException.class, () -> SocketOptions.builder().maxTtl(-1));
        assertThrows(IllegalArgumentException.class, () -> SocketOptions.builder().recvMaxSize(-1));
        assertThrows(IllegalArgumentException.class, () -> Context.builder().maxSockets(-1));
        // The largest a long holds, which the library takes for the size.
        assertEquals(Long.MAX_VALUE, SocketOptions.builder().recvMaxSize(Long.MAX_VALUE).build().recvMaxSize());
    }

    @Test
    void aNullCharacterIsRefusedNotTruncated() {
        IllegalArgumentException server = assertThrows(IllegalArgumentException.class,
                () -> Tls.builder().serverName("local\0host"));
        assertTrue(server.getMessage().contains("serverName"), server.getMessage());
        try (Context context = Io.context(); PullSocket socket = new PullSocket(context)) {
            IllegalArgumentException url = assertThrows(IllegalArgumentException.class,
                    () -> socket.listenAsync("inproc://a\0b"));
            assertTrue(url.getMessage().contains("url"), url.getMessage());
        }
    }

    @Test
    void emptyBytesAreNotNone() {
        // R7: optional bytes are NULL with length 0 for none and a non-NULL
        // pointer with length 0 for an empty value; an empty prefix is a
        // subscription to everything.
        try (Context context = Io.context();
                SubSocket subscriber = new SubSocket(context,
                        SocketOptions.builder().subscribe(new byte[0]).build())) {
            List<byte[]> subscriptions = subscriber.subscriptions();
            assertEquals(1, subscriptions.size());
            assertArrayEquals(new byte[0], subscriptions.get(0));
        }
    }
}
