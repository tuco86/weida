package net.doodleshnookie.weida.nng;

import static java.util.concurrent.TimeUnit.SECONDS;
import static net.doodleshnookie.weida.nng.Io.UNIT;
import static net.doodleshnookie.weida.nng.Io.WAIT;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;

import java.util.Arrays;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/**
 * One dialler or listener with options of its own: the receive limit of that
 * endpoint, "set before endpoint creation, ideally per listener". The Python
 * package's tests/integration/test_endpoints.py.
 */
@Tag("io")
class EndpointsTest {
    static byte[] filled(char c, int n) {
        byte[] out = new byte[n];
        Arrays.fill(out, (byte) c);
        return out;
    }

    @Test
    void aListenerWithAReceiveLimitOfItsOwnEndsAConnectionThatExceedsIt() throws Exception {
        // The socket allows a megabyte; this listener allows 64 bytes.
        try (Context ctx = new Context();
                PullSocket puller = new PullSocket(ctx, SocketOptions.builder().recvTimeout(1, SECONDS).build());
                PushSocket pusher = new PushSocket(ctx); PushSocket other = new PushSocket(ctx)) {
            String strict = puller.listen("tcp://127.0.0.1:0", EndpointOptions.builder().recvMaxSize(64).build(), WAIT,
                    UNIT);
            pusher.dial(strict, WAIT, UNIT);
            pusher.send(filled('x', 128), WAIT, UNIT);
            Io.fails("ETIMEDOUT", () -> puller.recv(WAIT, UNIT));

            // Another listener of the same socket has the socket's limit.
            String open = puller.listen("tcp://127.0.0.1:0", WAIT, UNIT);
            other.dial(open, WAIT, UNIT);
            other.send(filled('y', 128), WAIT, UNIT);
            assertArrayEquals(filled('y', 128), puller.recv(WAIT, UNIT));
        }
    }

    @Test
    void anUnlimitedEndpointIsZero() throws Exception {
        try (Context ctx = new Context();
                PullSocket puller = new PullSocket(ctx,
                        SocketOptions.builder().recvMaxSize(16).recvTimeout(1, SECONDS).build());
                PushSocket pusher = new PushSocket(ctx)) {
            String url = puller.listen("tcp://127.0.0.1:0", EndpointOptions.builder().recvMaxSize(0).build(), WAIT,
                    UNIT);
            pusher.dial(url, WAIT, UNIT);
            pusher.send(filled('z', 4096), WAIT, UNIT);
            assertArrayEquals(filled('z', 4096), puller.recv(WAIT, UNIT));
        }
    }

    @Test
    void aDiallerTakesEndpointOptionsToo() throws Exception {
        // A dialler's own limit ends a connection whose peer sends past it.
        try (Context ctx = new Context(); PushSocket pusher = new PushSocket(ctx);
                PullSocket puller = new PullSocket(ctx, SocketOptions.builder().recvTimeout(1, SECONDS).build())) {
            String url = pusher.listen("tcp://127.0.0.1:0", WAIT, UNIT);
            puller.dial(url, EndpointOptions.builder().recvMaxSize(8).build(), WAIT, UNIT);
            pusher.send(Io.bytes("too long for this dialler"), WAIT, UNIT);
            Io.fails("ETIMEDOUT", () -> puller.recv(WAIT, UNIT));
        }
    }
}
