package net.doodleshnookie.weida.zmq;

import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static net.doodleshnookie.weida.testing.Waits.UNIT;
import static net.doodleshnookie.weida.testing.Waits.WAIT;
import static net.doodleshnookie.weida.zmq.Messages.assertMessage;
import static net.doodleshnookie.weida.zmq.Messages.bytes;
import static net.doodleshnookie.weida.zmq.Messages.message;
import static net.doodleshnookie.weida.zmq.Messages.text;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.ArrayList;
import java.util.List;
import java.util.stream.Stream;
import net.doodleshnookie.weida.testing.Waits;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * Interop: this package against libzmq through pyzmq ({@link Pyzmq}), in both
 * roles. The Python package's tests/integration/test_interop.py and the
 * JavaScript package's interop.test.js: every pairing both implementations
 * support, each with this package as the bound and as the connecting side
 * and in either role of the pattern (four runs per pattern), plus PLAIN and
 * CURVE with the security server on each side in turn. Aborted by its
 * assumption, naming what to install, where pyzmq is absent.
 */
@Tag("io")
class InteropTest {
    @BeforeEach
    void pyzmq() {
        Pyzmq.assume();
    }

    /** One end of an exchange: this package's socket or the peer's. */
    interface End {
        String kind();

        String bind() throws Exception;

        void connect(String endpoint) throws Exception;

        void subscribe(byte[] prefix) throws Exception;

        void send(Multipart message) throws Exception;

        Multipart recv() throws Exception;

        /** The next message if one comes soon, else {@code null}. */
        Multipart tryRecv() throws Exception;

        default void close() {}
    }

    /** This package's end, its socket type by libzmq's name. */
    record Ours(String kind, Socket socket) implements End {
        static Ours open(Context context, String kind) {
            return new Ours(kind, switch (kind) {
                case "REQ" -> new ReqSocket(context);
                case "REP" -> new RepSocket(context);
                case "DEALER" -> new DealerSocket(context);
                case "ROUTER" -> new RouterSocket(context);
                case "PUB" -> new PubSocket(context);
                case "SUB" -> new SubSocket(context);
                case "XPUB" -> new XPubSocket(context);
                case "XSUB" -> new XSubSocket(context);
                case "PUSH" -> new PushSocket(context);
                case "PULL" -> new PullSocket(context);
                default -> new PairSocket(context);
            });
        }

        @Override
        public void close() {
            socket.close();
        }

        @Override
        public String bind() throws Exception {
            return socket.bind("tcp://127.0.0.1:0", WAIT, UNIT);
        }

        @Override
        public void connect(String endpoint) throws Exception {
            socket.connect(endpoint, WAIT, UNIT);
        }

        @Override
        public void subscribe(byte[] prefix) throws Exception {
            ((SubSocket) socket).subscribe(prefix, WAIT, UNIT);
        }

        @Override
        public void send(Multipart message) throws Exception {
            if (socket instanceof ReqSocket s) {
                s.send(message, WAIT, UNIT);
            } else if (socket instanceof RepSocket s) {
                s.send(message, WAIT, UNIT);
            } else if (socket instanceof DealerSocket s) {
                s.send(message, WAIT, UNIT);
            } else if (socket instanceof RouterSocket s) {
                s.send(message, WAIT, UNIT);
            } else if (socket instanceof PubSocket s) {
                s.send(message, WAIT, UNIT);
            } else if (socket instanceof XPubSocket s) {
                s.send(message, WAIT, UNIT);
            } else if (socket instanceof XSubSocket s) {
                s.send(message, WAIT, UNIT);
            } else if (socket instanceof PushSocket s) {
                s.send(message, WAIT, UNIT);
            } else {
                ((PairSocket) socket).send(message, WAIT, UNIT);
            }
        }

        @Override
        public Multipart recv() throws Exception {
            return recv(UNIT.toMillis(WAIT));
        }

        @Override
        public Multipart tryRecv() throws Exception {
            try {
                return recv(50);
            } catch (ZmqException e) {
                assertEquals("EAGAIN", e.kind());
                return null;
            }
        }

        private Multipart recv(long ms) throws Exception {
            if (socket instanceof ReqSocket s) {
                return s.recv(ms, MILLISECONDS);
            } else if (socket instanceof RepSocket s) {
                return s.recv(ms, MILLISECONDS);
            } else if (socket instanceof DealerSocket s) {
                return s.recv(ms, MILLISECONDS);
            } else if (socket instanceof RouterSocket s) {
                return s.recv(ms, MILLISECONDS);
            } else if (socket instanceof SubSocket s) {
                return s.recv(ms, MILLISECONDS);
            } else if (socket instanceof XSubSocket s) {
                return s.recv(ms, MILLISECONDS);
            } else if (socket instanceof PullSocket s) {
                return s.recv(ms, MILLISECONDS);
            } else {
                return ((PairSocket) socket).recv(ms, MILLISECONDS);
            }
        }
    }

    /** The peer's end. */
    record Theirs(Pyzmq.Foreign socket) implements End {
        @Override
        public String kind() {
            return socket.kind;
        }

        @Override
        public String bind() throws Exception {
            return socket.bind();
        }

        @Override
        public void connect(String endpoint) throws Exception {
            socket.connect(endpoint);
        }

        @Override
        public void subscribe(byte[] prefix) throws Exception {
            socket.subscribe(prefix);
        }

        @Override
        public void send(Multipart message) throws Exception {
            socket.send(message);
        }

        @Override
        public Multipart recv() throws Exception {
            return socket.recv();
        }

        @Override
        public Multipart tryRecv() throws Exception {
            return socket.tryRecv();
        }
    }

    /** Every pairing both implementations support, as initiator and responder. */
    static final List<String[]> PAIRINGS = List.of(new String[] {"REQ", "REP"}, new String[] {"DEALER", "ROUTER"},
            new String[] {"DEALER", "REP"}, new String[] {"REQ", "ROUTER"}, new String[] {"PUSH", "PULL"},
            new String[] {"PUB", "SUB"}, new String[] {"XPUB", "XSUB"}, new String[] {"PAIR", "PAIR"});

    static Stream<Arguments> runs() {
        List<Arguments> runs = new ArrayList<>();
        for (String[] pairing : PAIRINGS) {
            for (boolean nativeInitiates : new boolean[] {true, false}) {
                for (boolean nativeBinds : new boolean[] {true, false}) {
                    runs.add(Arguments.of(pairing[0], pairing[1], nativeInitiates, nativeBinds));
                }
            }
        }
        return runs.stream();
    }

    /** One message each way, in whatever shape the pattern requires. */
    static void exchange(End initiator, End responder) throws Exception {
        String pattern = initiator.kind() + "/" + responder.kind();
        if (pattern.equals("PUB/SUB") || pattern.equals("XPUB/XSUB")) {
            if (responder.kind().equals("SUB")) {
                // A SUB's subscription travels with its session, so it is set once.
                responder.subscribe(bytes("topic"));
            }
            // The slow joiner, which applies to the subscription too: both the
            // subscription and the payload are retried until something crosses.
            while (true) {
                if (responder.kind().equals("XSUB")) {
                    responder.send(message("\u0001topic"));
                }
                initiator.send(message("topic", "payload"));
                Multipart received = responder.tryRecv();
                if (received != null) {
                    assertMessage(received, "topic", "payload");
                    return;
                }
                Thread.sleep(10);
            }
        }
        if (pattern.equals("PUSH/PULL")) {
            initiator.send(message("task"));
            assertMessage(responder.recv(), "task");
            return;
        }
        if (pattern.equals("PAIR/PAIR")) {
            initiator.send(message("ping"));
            assertMessage(responder.recv(), "ping");
            responder.send(message("pong"));
            assertMessage(initiator.recv(), "pong");
            return;
        }
        // The request-reply family: the envelope is the pattern, so what a
        // ROUTER sees and what a REQ sends differ by exactly the frames the RFC
        // names.
        initiator.send(initiator.kind().equals("DEALER") ? new Multipart(new byte[0], bytes("question"))
                : message("question"));
        Multipart request = responder.recv();
        assertEquals("question", text(request.frame(request.size() - 1)), Messages.texts(request).toString());
        if (responder.kind().equals("ROUTER")) {
            List<byte[]> reply = new ArrayList<>(request.frames().subList(0, request.size() - 1));
            reply.add(bytes("answer"));
            responder.send(new Multipart(reply));
        } else {
            responder.send(message("answer"));
        }
        Multipart reply = initiator.recv();
        assertEquals("answer", text(reply.frame(reply.size() - 1)), Messages.texts(reply).toString());
    }

    @ParameterizedTest(name = "{0}/{1}: this package the initiator {2}, binding {3}")
    @MethodSource("runs")
    void everyPairingInEveryRole(String initiator, String responder, boolean nativeInitiates, boolean nativeBinds)
            throws Exception {
        try (Context context = Context.builder().workerThreads(2).build(); Pyzmq peer = new Pyzmq()) {
            End first = nativeInitiates ? Ours.open(context, initiator) : new Theirs(peer.socket(initiator));
            End second = nativeInitiates ? new Theirs(peer.socket(responder)) : Ours.open(context, responder);
            try {
                End binder = nativeBinds == nativeInitiates ? first : second;
                End dialler = binder == first ? second : first;
                dialler.connect(binder.bind());
                exchange(first, second);
            } finally {
                first.close();
                second.close();
            }
        }
    }

    /** A ZAP handler in Java answering one request with a 200 for {@code userId}, once {@code check} accepts it. */
    static Thread zapOnce(Context context, java.util.function.Consumer<ZapRequest> check, String userId)
            throws Exception {
        RepSocket handler = new RepSocket(context);
        handler.bind(Zmq.ZAP_ENDPOINT, WAIT, UNIT);
        Thread thread = new Thread(() -> {
            try (handler) {
                ZapRequest request = ZapRequest.decode(handler.recv(WAIT, UNIT));
                check.accept(request);
                handler.send(ZapReply.allowed(request.requestId(), userId).frames(), WAIT, UNIT);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        });
        thread.start();
        return thread;
    }

    @Test
    void plainWithThisPackageAsTheServer() throws Exception {
        try (Context context = Context.builder().workerThreads(2).build(); Pyzmq peer = new Pyzmq();
                SocketOptions options = new SocketOptions()) {
            Thread answered = zapOnce(context, request -> {
                assertEquals("PLAIN", request.mechanism());
                assertEquals("admin", text(request.plain().username()));
                assertEquals("secret", text(request.plain().password()));
            }, "admin");
            options.set("ZMQ_PLAIN_SERVER", true);
            options.set("ZMQ_ZAP_DOMAIN", "interop");
            try (PullSocket server = new PullSocket(context, options)) {
                String endpoint = server.bind("tcp://127.0.0.1:0", WAIT, UNIT);
                Pyzmq.Foreign client = peer.socket("PUSH");
                client.set("plain_username", bytes("admin"));
                client.set("plain_password", bytes("secret"));
                client.connect(endpoint);
                client.send(message("plain from libzmq"));
                assertMessage(server.recv(WAIT, UNIT), "plain from libzmq");
                Waits.join("the ZAP handler", answered);
            }
        }
    }

    @Test
    void plainWithLibzmqAsTheServer() throws Exception {
        try (Context context = Context.builder().workerThreads(2).build(); Pyzmq peer = new Pyzmq();
                SocketOptions options = new SocketOptions()) {
            peer.request("auth_plain", "admin", "secret");
            Pyzmq.Foreign server = peer.socket("PULL");
            server.set("plain_server", 1);
            String endpoint = server.bind();
            options.set("ZMQ_PLAIN_USERNAME", "admin");
            options.set("ZMQ_PLAIN_PASSWORD", "secret");
            try (PushSocket client = new PushSocket(context, options)) {
                client.connect(endpoint, WAIT, UNIT);
                client.send(message("plain from weida"), WAIT, UNIT);
                assertMessage(server.recv(), "plain from weida");
            }
        }
    }

    @Test
    void curveWithThisPackageAsTheServer() throws Exception {
        Pyzmq.assumeCurve();
        CurveKey.Pair server = Zmq.curveKeypair();
        CurveKey.Pair client = Zmq.curveKeypair();
        try (Context context = Context.builder().workerThreads(2).build(); Pyzmq peer = new Pyzmq();
                SocketOptions options = new SocketOptions()) {
            Thread answered = zapOnce(context, request -> {
                assertEquals("CURVE", request.mechanism());
                assertArrayEquals(client.publicKey().bytes(), request.credentials().get(0));
            }, "curve-client");
            options.set("ZMQ_CURVE_SERVER", true);
            options.set("ZMQ_CURVE_SECRETKEY", server.secretKey());
            options.set("ZMQ_ZAP_DOMAIN", "interop");
            try (PullSocket sink = new PullSocket(context, options)) {
                String endpoint = sink.bind("tcp://127.0.0.1:0", WAIT, UNIT);
                Pyzmq.Foreign source = peer.socket("PUSH");
                source.set("curve_serverkey", bytes(server.publicKey().z85()));
                source.set("curve_publickey", bytes(client.publicKey().z85()));
                source.set("curve_secretkey", bytes(client.secretKey().z85()));
                source.connect(endpoint);
                source.send(message("curve from libzmq"));
                assertMessage(sink.recv(WAIT, UNIT), "curve from libzmq");
                Waits.join("the ZAP handler", answered);
            }
        }
    }

    @Test
    void curveWithLibzmqAsTheServer() throws Exception {
        Pyzmq.assumeCurve();
        CurveKey.Pair server = Zmq.curveKeypair();
        CurveKey.Pair client = Zmq.curveKeypair();
        try (Context context = Context.builder().workerThreads(2).build(); Pyzmq peer = new Pyzmq();
                SocketOptions options = new SocketOptions()) {
            peer.request("auth_curve_any");
            Pyzmq.Foreign sink = peer.socket("PULL");
            sink.set("curve_server", 1);
            sink.set("curve_secretkey", bytes(server.secretKey().z85()));
            sink.set("curve_publickey", bytes(server.publicKey().z85()));
            String endpoint = sink.bind();
            options.set("ZMQ_CURVE_SERVERKEY", server.publicKey());
            options.set("ZMQ_CURVE_PUBLICKEY", client.publicKey());
            options.set("ZMQ_CURVE_SECRETKEY", client.secretKey());
            try (PushSocket source = new PushSocket(context, options)) {
                source.connect(endpoint, WAIT, UNIT);
                source.send(message("curve from weida"), WAIT, UNIT);
                assertMessage(sink.recv(), "curve from weida");
            }
        }
    }

    @Test
    void aRepOfThisPackageAnswersALibzmqReq() throws Exception {
        try (Context context = Context.builder().workerThreads(2).build(); Pyzmq peer = new Pyzmq();
                RepSocket server = new RepSocket(context)) {
            String endpoint = server.bind("tcp://127.0.0.1:0", WAIT, UNIT);
            Pyzmq.Foreign client = peer.socket("REQ");
            client.connect(endpoint);
            client.send(message("from libzmq"));
            assertMessage(server.recv(WAIT, UNIT), "from libzmq");
            server.send(message("from weida"), WAIT, UNIT);
            assertMessage(client.recv(), "from weida");
        }
    }
}
