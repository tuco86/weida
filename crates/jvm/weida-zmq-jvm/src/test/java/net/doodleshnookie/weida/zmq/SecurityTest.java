package net.doodleshnookie.weida.zmq;

import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static net.doodleshnookie.weida.testing.Waits.UNIT;
import static net.doodleshnookie.weida.testing.Waits.WAIT;
import static net.doodleshnookie.weida.zmq.Messages.assertMessage;
import static net.doodleshnookie.weida.zmq.Messages.bytes;
import static net.doodleshnookie.weida.zmq.Messages.failure;
import static net.doodleshnookie.weida.zmq.Messages.message;
import static net.doodleshnookie.weida.zmq.Messages.text;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Function;
import net.doodleshnookie.weida.testing.Waits;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/**
 * PLAIN, CURVE, and a ZAP handler written in Java. The Python package's
 * tests/integration/test_security.py and the JavaScript package's
 * security.test.js. 27/ZAP is an in-process request-reply dialog over
 * {@link Zmq#ZAP_ENDPOINT}, so a handler written in Java is a
 * {@link RepSocket} of this package bound there and nothing else. A refusal
 * is proved by the absence of the message rather than by the status code.
 */
@Tag("io")
class SecurityTest {
    /** A ZAP handler on its own thread, answering what {@code decide} says to each request it reads. */
    static final class ZapHandler implements AutoCloseable {
        final RepSocket socket;
        final List<ZapRequest> requests = new CopyOnWriteArrayList<>();
        final Thread thread;

        ZapHandler(Context context, Function<ZapRequest, ZapReply> decide) throws InterruptedException {
            socket = new RepSocket(context);
            socket.bind(Zmq.ZAP_ENDPOINT, WAIT, UNIT);
            thread = new Thread(() -> {
                try {
                    while (true) {
                        ZapRequest request = ZapRequest.decode(socket.recv(WAIT, UNIT));
                        requests.add(request);
                        socket.send(decide.apply(request).frames(), WAIT, UNIT);
                    }
                } catch (ZmqException e) {
                    // close() ends the receive with ENOTSOCK.
                    assertEquals("ENOTSOCK", e.kind());
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }, "zap-handler");
            thread.start();
        }

        @Override
        public void close() {
            socket.close();
            try {
                Waits.join("the ZAP handler", thread);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }

    static SocketOptions plainServer() {
        SocketOptions options = new SocketOptions();
        options.set("ZMQ_PLAIN_SERVER", true);
        options.set("ZMQ_ZAP_DOMAIN", "test");
        return options;
    }

    static SocketOptions plainClient(String username, String password) {
        SocketOptions options = new SocketOptions();
        options.set("ZMQ_PLAIN_USERNAME", username);
        options.set("ZMQ_PLAIN_PASSWORD", password);
        return options;
    }

    @Test
    void aJavaZapHandlerAnswers200AndTheMessageFlows() throws Exception {
        try (Context context = Context.builder().workerThreads(2).build();
                ZapHandler handler = new ZapHandler(context, request -> {
                    assertEquals("test", request.domain());
                    assertEquals("PLAIN", request.mechanism());
                    // PLAIN's credentials are two frames: username and password.
                    assertEquals("admin", text(request.plain().username()));
                    assertEquals("secret", text(request.plain().password()));
                    assertEquals(2, request.credentials().size());
                    return ZapReply.allowed(request.requestId(), "admin");
                });
                SocketOptions serverOptions = plainServer(); SocketOptions clientOptions = plainClient("admin", "secret");
                PullSocket sink = new PullSocket(context, serverOptions);
                PushSocket source = new PushSocket(context, clientOptions)) {
            source.connect(sink.bind("tcp://127.0.0.1:0", WAIT, UNIT), WAIT, UNIT);
            source.send(message("authorized"), WAIT, UNIT);
            assertMessage(sink.recv(WAIT, UNIT), "authorized");
            assertFalse(handler.requests.isEmpty(), "the handler was asked");
            // The user id the handler issued is readable on the peer, as its
            // own type, and it is not the routing id.
            Peer authorized = sink.peers(WAIT, UNIT).stream().filter(p -> p.userId() != null).findFirst().orElseThrow();
            assertEquals(new ZapUserId("admin"), authorized.userId());
            assertFalse(authorized.userId().equals(authorized.routingId()));
        }
    }

    @Test
    void aRefusalStopsTheConnectionBeforeAnyMessageFlows() throws Exception {
        for (int status : new int[] {400, 300, 500}) {
            try (Context context = Context.builder().workerThreads(2).build();
                    ZapHandler handler = new ZapHandler(context,
                            request -> ZapReply.refused(request.requestId(), status, "no"));
                    SocketOptions serverOptions = plainServer();
                    SocketOptions clientOptions = plainClient("admin", "secret");
                    PullSocket sink = new PullSocket(context, serverOptions);
                    PushSocket source = new PushSocket(context, clientOptions)) {
                source.connect(sink.bind("tcp://127.0.0.1:0", WAIT, UNIT), WAIT, UNIT);
                // The send is a local queue operation; what must not happen is
                // the message arriving at a socket whose handler said no.
                try {
                    source.send(message("unauthorized"), 500, MILLISECONDS);
                } catch (ZmqException e) {
                    assertEquals("EAGAIN", e.kind(), "nowhere to send it, which is also a refused connection");
                }
                failure("EAGAIN", () -> sink.recv(1000, MILLISECONDS));
                assertFalse(handler.requests.isEmpty(), "the handler was asked before anything flowed");
                assertTrue(sink.peers(WAIT, UNIT).stream().allMatch(p -> p.userId() == null), String.valueOf(status));
            }
        }
    }

    @Test
    void curveAuthenticatesBothEndsAndZapSeesTheClientsKey() throws Exception {
        CurveKey.Pair server = Zmq.curveKeypair();
        CurveKey.Pair client = Zmq.curveKeypair();
        try (Context context = Context.builder().workerThreads(2).build();
                ZapHandler handler = new ZapHandler(context, request -> {
                    assertEquals("CURVE", request.mechanism());
                    assertNull(request.plain());
                    return ZapReply.allowed(request.requestId(), "curve-client");
                });
                SocketOptions serverOptions = new SocketOptions(); SocketOptions clientOptions = new SocketOptions()) {
            serverOptions.set("ZMQ_CURVE_SERVER", true);
            serverOptions.set("ZMQ_CURVE_SECRETKEY", server.secretKey());
            serverOptions.set("ZMQ_ZAP_DOMAIN", "test");
            clientOptions.set("ZMQ_CURVE_SERVERKEY", server.publicKey());
            clientOptions.set("ZMQ_CURVE_PUBLICKEY", client.publicKey().z85());
            clientOptions.set("ZMQ_CURVE_SECRETKEY", client.secretKey().bytes());
            try (PullSocket sink = new PullSocket(context, serverOptions);
                    PushSocket source = new PushSocket(context, clientOptions)) {
                source.connect(sink.bind("tcp://127.0.0.1:0", WAIT, UNIT), WAIT, UNIT);
                source.send(message("encrypted"), WAIT, UNIT);
                assertMessage(sink.recv(WAIT, UNIT), "encrypted");
                // CURVE's credential is the peer's long-term public key.
                assertArrayEquals(client.publicKey().bytes(), handler.requests.get(0).credentials().get(0));
                assertEquals(new ZapUserId("curve-client"), sink.peers(WAIT, UNIT).get(0).userId());
            }
        }
    }

    @Test
    void aRoutingIdSetAsAnOptionIsWhatThePeerAnnounces() throws Exception {
        try (Context context = new Context(); RouterSocket router = new RouterSocket(context);
                SocketOptions options = new SocketOptions()) {
            String endpoint = router.bind("inproc://routing-id", WAIT, UNIT);
            options.set("ZMQ_ROUTING_ID", new RoutingId(bytes("worker-3")));
            try (DealerSocket dealer = new DealerSocket(context, options)) {
                dealer.connect(endpoint, WAIT, UNIT);
                dealer.send(message("hello"), WAIT, UNIT);
                assertArrayEquals(bytes("worker-3"), router.recv(WAIT, UNIT).frame(0),
                        "ROUTER addresses the id the peer chose");
                assertTrue(router.peers(WAIT, UNIT).stream()
                        .anyMatch(p -> new RoutingId(bytes("worker-3")).equals(p.routingId())));
            }
        }
    }

    @Test
    void plainWithoutAHandlerRefusesRatherThanAdmits() throws Exception {
        try (Context context = Context.builder().workerThreads(2).build(); SocketOptions serverOptions = plainServer();
                SocketOptions clientOptions = plainClient("admin", "secret");
                PullSocket sink = new PullSocket(context, serverOptions);
                PushSocket source = new PushSocket(context, clientOptions)) {
            source.connect(sink.bind("tcp://127.0.0.1:0", WAIT, UNIT), WAIT, UNIT);
            try {
                source.send(message("never arrives"), 500, MILLISECONDS);
            } catch (ZmqException e) {
                assertEquals("EAGAIN", e.kind());
            }
            failure("EAGAIN", () -> sink.recv(1000, MILLISECONDS));
        }
    }

    @Test
    void aHandlerThatHasTheLibraryReadAndWriteZapAuthorizesByCredentials() throws Exception {
        List<String> decided = new CopyOnWriteArrayList<>();
        try (Context context = Context.builder().workerThreads(2).build();
                ZapHandler handler = new ZapHandler(context, request -> {
                    boolean allowed = "secret".equals(text(request.plain().password()));
                    decided.add(text(request.plain().username()) + "=" + allowed);
                    return allowed ? ZapReply.allowed(request.requestId(), text(request.plain().username()))
                            : ZapReply.refused(request.requestId(),
                                    (int) Zmq.constant("WEIDA_ZMQ_ZAP_STATUS_AUTHENTICATION_FAILURE"), "no");
                });
                SocketOptions serverOptions = plainServer(); SocketOptions wrongOptions = plainClient("mallory", "guess");
                SocketOptions rightOptions = plainClient("admin", "secret");
                PullSocket sink = new PullSocket(context, serverOptions);
                PushSocket wrong = new PushSocket(context, wrongOptions);
                PushSocket right = new PushSocket(context, rightOptions)) {
            String endpoint = sink.bind("tcp://127.0.0.1:0", WAIT, UNIT);
            wrong.connect(endpoint, WAIT, UNIT);
            try {
                wrong.send(message("refused"), 500, MILLISECONDS);
            } catch (ZmqException e) {
                assertEquals("EAGAIN", e.kind());
            }
            right.connect(endpoint, WAIT, UNIT);
            right.send(message("admitted"), WAIT, UNIT);
            assertMessage(sink.recv(WAIT, UNIT), "admitted");
            failure("EAGAIN", () -> sink.recv(500, MILLISECONDS));
            assertTrue(decided.contains("admin=true"), decided.toString());
            assertTrue(decided.contains("mallory=false"), decided.toString());
            assertTrue(sink.peers(WAIT, UNIT).stream().anyMatch(p -> new ZapUserId("admin").equals(p.userId())));
            assertFalse(handler.requests.isEmpty());
        }
    }

    @Test
    void zapRepliesReadBackAsTheyWereWritten() {
        byte[] id = bytes("request-7");
        ZapReply allowed = ZapReply.allowed(id, "admin");
        assertTrue(allowed.isAllowed());
        assertEquals(200, allowed.status());
        assertEquals("admin", allowed.userId());
        ZapReply back = ZapReply.decode(allowed.frames());
        assertArrayEquals(id, back.requestId());
        assertEquals("admin", back.userId());
        ZapReply refused = ZapReply.refused(id, 400, "no");
        assertFalse(refused.isAllowed());
        assertEquals("no", ZapReply.decode(refused.frames()).text());
        failure("InvalidArgument", () -> ZapReply.refused(id, 600, "no such status"));
        failure("ENOCOMPATPROTO", () -> ZapRequest.decode(message("not", "zap")));
    }
}
