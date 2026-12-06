package net.doodleshnookie.weida.nng;

import static java.util.concurrent.TimeUnit.SECONDS;
import static net.doodleshnookie.weida.nng.Io.UNIT;
import static net.doodleshnookie.weida.nng.Io.WAIT;
import static net.doodleshnookie.weida.nng.Io.bytes;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Arrays;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/**
 * What a socket refuses when it is opened or told to dial: an option its
 * protocol has no use for, a subscription on a socket with none, a transport
 * the library does not speak, a TLS endpoint with no configuration. The
 * Python package's tests/integration/test_refusals.py and test_sync.py's
 * refusal on the blocking surface.
 */
@Tag("io")
class RefusalsTest {
    @Test
    void aBufferAProtocolDoesNotHaveIsRefusedWhenTheSocketOpens() {
        // REQ holds one transaction per context, so there is nothing to queue.
        try (Context ctx = new Context()) {
            SocketOptions options = SocketOptions.builder().sendDepth(4).build();
            NngException refused = Io.fails("ENOTSUP", () -> new ReqSocket(ctx, options));
            assertTrue(refused.getMessage().contains("NNG_OPT_SENDBUF"), refused.getMessage());
            // The same options are fine on a socket type that has the buffer.
            new PushSocket(ctx, options).close();
        }
    }

    @Test
    void aRefusedSocketDoesNotHoldAPlaceInTheContext() {
        try (Context ctx = Context.builder().maxSockets(1).build()) {
            Io.fails("ENOTSUP", () -> new ReqSocket(ctx, SocketOptions.builder().sendDepth(4).build()));
            Io.fails("ENOTSUP", () -> new PushSocket(ctx, SocketOptions.builder().subscribe(bytes("x")).build()));
            try (PullSocket only = new PullSocket(ctx)) {
                assertEquals(1, ctx.socketCount());
                Io.fails("ENOFILES", () -> new PullSocket(ctx));
                assertEquals("pull", only.protocol());
            }
        }
    }

    @Test
    void aSubscriptionOnASocketWithoutSubscriptionsIsRefusedByName() {
        try (Context ctx = new Context()) {
            SocketOptions options = SocketOptions.builder().subscribe(bytes("weather.")).build();
            NngException refused = Io.fails("ENOTSUP", () -> new PushSocket(ctx, options));
            assertTrue(refused.getMessage().contains("NNG_OPT_SUB_SUBSCRIBE"), refused.getMessage());
            new SubSocket(ctx, options).close();
        }
    }

    @Test
    void anUnknownTransportIsRefusedWithWhatThisLibrarySpeaks() {
        try (Context ctx = new Context(); PullSocket socket = new PullSocket(ctx)) {
            NngException refused = Io.fails("ENOTSUP", () -> socket.listen("ws://127.0.0.1:0", WAIT, UNIT));
            assertTrue(refused.getMessage().toLowerCase(java.util.Locale.ROOT).contains("websocket"),
                    refused.getMessage());
        }
    }

    @Test
    void aTlsEndpointWithNoTlsConfiguredIsRefused() {
        // A TLS transport with no configuration would be a TCP transport with
        // a different name, so the library refuses it rather than dialling.
        try (Context ctx = new Context(); ReqSocket socket = new ReqSocket(ctx)) {
            NngException refused = Io.fails("EINVAL", () -> socket.dial("tls+tcp://127.0.0.1:9", WAIT, UNIT));
            assertTrue(refused.getMessage().toLowerCase(java.util.Locale.ROOT).contains("tls"), refused.getMessage());
            Io.fails("EINVAL", () -> socket.listen("tls+tcp://127.0.0.1:0", WAIT, UNIT));
        }
    }

    @Test
    void aUrlPastNngMaxaddrlenIsRefusedBeforeItIsParsed() {
        try (Context ctx = new Context(); PullSocket socket = new PullSocket(ctx)) {
            char[] name = new char[(int) Nng.NNG_MAXADDRLEN];
            Arrays.fill(name, 'n');
            NngException refused = Io.fails("EADDRINVAL",
                    () -> socket.listen("inproc://" + new String(name), WAIT, UNIT));
            assertTrue(refused.getMessage().contains(String.valueOf(Nng.NNG_MAXADDRLEN)), refused.getMessage());
        }
    }

    @Test
    void recvmaxszIsSettablePerSocketAndBoundsAPeersDeclaration() throws Exception {
        SocketOptions options = SocketOptions.builder().recvMaxSize(64).recvTimeout(1, SECONDS).build();
        assertEquals(64, options.recvMaxSize());
        try (Context ctx = new Context(); PullSocket puller = new PullSocket(ctx, options); PushSocket pusher = new PushSocket(ctx)) {
            pusher.dial(puller.listen("tcp://127.0.0.1:0", WAIT, UNIT), WAIT, UNIT);
            pusher.send(new byte[128], WAIT, UNIT);
            // The oversize message is refused from its declared length and the
            // connection ends; nothing arrives.
            Io.fails("ETIMEDOUT", () -> puller.recv(WAIT, UNIT));
        }
    }

    @Test
    void aWrongProtocolPairingIsRefusedByTheDial() throws Exception {
        try (Context ctx = new Context(); PullSocket pull = new PullSocket(ctx); PullSocket other = new PullSocket(ctx)) {
            String url = pull.listen("tcp://127.0.0.1:0", WAIT, UNIT);
            Io.fails("EPROTO", () -> other.dial(url, WAIT, UNIT));
        }
    }

    @Test
    void nothingListeningIsARefusedConnection() throws Exception {
        // As Python's test: the listener's context is shut down, and the
        // dial comes from a second one. A socket's close promises only that
        // it stops dialling and accepting and destroys its pipes
        // (docs/c/nng.md, "Sockets", `_close`; weida_nng.h), not that the
        // listening socket is closed when it returns, and Context.close()
        // only releases the context; shutdown waits for its sockets to be
        // dropped (docs/c/nng.md, "The context").
        String url;
        try (Context ctx = new Context()) {
            try (PullSocket listener = new PullSocket(ctx)) {
                url = listener.listen("tcp://127.0.0.1:0", WAIT, UNIT);
            }
            assertEquals(0, ctx.shutdown(WAIT, UNIT), "the listener outlived the shutdown");
        }
        try (Context ctx = new Context(); PushSocket dialer = new PushSocket(ctx)) {
            Io.fails("ECONNREFUSED", () -> dialer.dial(url, WAIT, UNIT));
        }
    }

    @Test
    void aSecondListenerOnOneAddressIsInUse() throws Exception {
        try (Context ctx = new Context(); PullSocket first = new PullSocket(ctx); PullSocket second = new PullSocket(ctx)) {
            String url = first.listen("tcp://127.0.0.1:0", WAIT, UNIT);
            Io.fails("EADDRINUSE", () -> second.listen(url, WAIT, UNIT));
        }
    }
}
