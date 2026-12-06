package net.doodleshnookie.weida.zmq;

import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static net.doodleshnookie.weida.testing.Waits.UNIT;
import static net.doodleshnookie.weida.testing.Waits.WAIT;
import static net.doodleshnookie.weida.zmq.Messages.assertMessage;
import static net.doodleshnookie.weida.zmq.Messages.bytes;
import static net.doodleshnookie.weida.zmq.Messages.failure;
import static net.doodleshnookie.weida.zmq.Messages.message;
import static net.doodleshnookie.weida.zmq.Messages.publishedOnce;
import static net.doodleshnookie.weida.zmq.Messages.text;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.stream.Stream;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * The context and the eleven socket types over the three transports. The
 * Python package's tests/integration/test_sockets.py and test_options.py,
 * and the JavaScript package's sockets.test.js and options.test.js: a
 * REQ/REP round trip over each transport, the endpoint surface of all eleven
 * types, the context constructors, failures as kinds that carry libzmq's
 * errno name, and the peer snapshot.
 */
@Tag("io")
class SocketsTest {
    @TempDir
    Path dir;

    static boolean windows() {
        return System.getProperty("os.name").startsWith("Windows");
    }

    @ParameterizedTest
    @ValueSource(strings = {"tcp", "ipc", "inproc"})
    void reqRepRoundTrip(String transport) throws Exception {
        if (transport.equals("ipc") && windows()) {
            return;
        }
        String endpoint = switch (transport) {
            case "tcp" -> "tcp://127.0.0.1:0";
            case "ipc" -> "ipc://" + dir.resolve("round-trip.sock");
            default -> "inproc://round-trip";
        };
        try (Context context = Context.builder().closeBudget(100, MILLISECONDS).build()) {
            RepSocket server = new RepSocket(context);
            ReqSocket client = new ReqSocket(context);
            client.connect(server.bind(endpoint, WAIT, UNIT), WAIT, UNIT);
            client.send(message("Hello"), WAIT, UNIT);
            assertMessage(server.recv(WAIT, UNIT), "Hello");
            server.send(message("World"), WAIT, UNIT);
            assertMessage(client.recv(WAIT, UNIT), "World");
            // A second exchange: the REQ state machine is back in step.
            client.send(message("again"), WAIT, UNIT);
            assertMessage(server.recv(WAIT, UNIT), "again");
            server.send(message("and again"), WAIT, UNIT);
            assertMessage(client.recv(WAIT, UNIT), "and again");
            // close() returns a socket's slot once nothing waits on it.
            client.close();
            server.close();
            assertEquals(0, context.shutdown(WAIT, UNIT));
        }
    }

    @Test
    void aShutdownCountsTheSocketsStillOpenAndTheContextStaysReadable() throws Exception {
        try (Context context = Context.builder().closeBudget(100, MILLISECONDS).build()) {
            PairSocket first = new PairSocket(context);
            PairSocket second = new PairSocket(context);
            // The sockets still open after the close budget are a number, not
            // a failure.
            assertEquals(2, context.shutdown(WAIT, UNIT));
            assertTrue(context.isTerminated());
            assertEquals(Zmq.DEFAULT_MAX_SOCKETS, context.maxSockets());
            failure("ETERM", () -> new PairSocket(context));
            first.close();
            second.close();
            assertEquals(0, context.shutdown(WAIT, UNIT));
        }
    }

    @Test
    void aBoundTcpEndpointReportsThePortTheKernelChose() throws Exception {
        try (Context context = new Context(); RepSocket socket = new RepSocket(context)) {
            String bound = socket.bind("tcp://127.0.0.1:0", WAIT, UNIT);
            assertTrue(bound.startsWith("tcp://127.0.0.1:"), bound);
            assertNotEquals("tcp://127.0.0.1:0", bound);
            assertEquals(bound, socket.lastEndpoint(WAIT, UNIT));
            failure("EADDRINUSE", () -> {
                try (RepSocket twin = new RepSocket(context)) {
                    twin.bind(bound, WAIT, UNIT);
                }
            });
        }
    }

    static Stream<Class<? extends Socket>> sockets() {
        return SurfaceTest.SOCKETS.stream();
    }

    @ParameterizedTest
    @MethodSource("sockets")
    void everySocketTypeBindsConnectsAndDisconnects(Class<? extends Socket> type) throws Exception {
        String name = type.getSimpleName();
        try (Context context = new Context(); Socket socket = SurfaceTest.open(type, context);
                Socket other = SurfaceTest.open(type, context)) {
            assertNull(socket.lastEndpoint(WAIT, UNIT));
            String local = windows() ? "tcp://127.0.0.1:0" : "ipc://" + dir.resolve(name + ".sock");
            String bound = socket.bind(local, WAIT, UNIT);
            assertEquals(bound, socket.lastEndpoint(WAIT, UNIT));
            socket.unbind(bound, WAIT, UNIT);
            // PAIR takes exactly one peer, so every type connects at most once.
            String second = other.bind("inproc://" + name, WAIT, UNIT);
            socket.connect(second, WAIT, UNIT);
            Discarded discarded = socket.disconnect(second, WAIT, UNIT);
            assertEquals(new Discarded(0, 0), discarded);
        }
    }

    @Test
    void sharingIsAContextOfItsOwn() throws Exception {
        try (Context owned = Context.builder().maxSockets(17).workerThreads(2).build();
                Context shared = Context.builder().sharing(owned).maxSockets(3).build();
                PairSocket socket = new PairSocket(shared); PairSocket twin = new PairSocket(owned)) {
            assertEquals(3, shared.maxSockets());
            assertEquals(2, shared.workerThreads());
            assertEquals("inproc://shared", socket.bind("inproc://shared", WAIT, UNIT));
            // The same name is free in the other context: two contexts are two
            // ZeroMQ instances.
            assertEquals("inproc://shared", twin.bind("inproc://shared", WAIT, UNIT));
            assertEquals(1, shared.socketCount());
            assertEquals(1, owned.socketCount());
        }
    }

    @Test
    void theReqStateMachineReportsEfsm() throws Exception {
        // EFSM is recoverable by discarding the socket, which Lazy Pirate needs.
        try (Context context = new Context(); ReqSocket client = new ReqSocket(context);
                RepSocket server = new RepSocket(context)) {
            client.connect(server.bind("inproc://efsm", WAIT, UNIT), WAIT, UNIT);
            assertEquals("EFSM", failure("EFSM", () -> client.recv(WAIT, UNIT)).zmqErrno());
            assertFalse(client.awaitingReply(WAIT, UNIT));
            client.send(message("request"), WAIT, UNIT);
            assertTrue(client.awaitingReply(WAIT, UNIT));
            failure("EFSM", () -> client.send(message("a second request"), WAIT, UNIT));
            assertMessage(server.recv(WAIT, UNIT), "request");
            assertTrue(server.owesReply(WAIT, UNIT));
        }
    }

    @Test
    void aPairSaysWhetherItHasItsPeer() throws Exception {
        try (Context context = new Context(); PairSocket left = new PairSocket(context);
                PairSocket right = new PairSocket(context)) {
            left.bind("inproc://has-peer", WAIT, UNIT);
            assertFalse(left.hasPeer(WAIT, UNIT));
            right.connect("inproc://has-peer", WAIT, UNIT);
            right.send(message("hello"), WAIT, UNIT);
            assertMessage(left.recv(WAIT, UNIT), "hello");
            assertTrue(left.hasPeer(WAIT, UNIT));
        }
    }

    @Test
    void anIpcEndpointIsAPathThatExists() throws Exception {
        if (windows()) {
            return;
        }
        Path path = dir.resolve("socket");
        try (Context context = new Context(); RepSocket socket = new RepSocket(context)) {
            assertEquals("ipc://" + path, socket.bind("ipc://" + path, WAIT, UNIT));
            assertTrue(Files.exists(path));
            assertFalse(Files.isRegularFile(path));
        }
    }

    @Test
    void aPeerSnapshotSaysWhatTheHandshakeAndTheKernelSay() throws Exception {
        if (windows()) {
            return;
        }
        try (Context context = new Context(); RouterSocket router = new RouterSocket(context);
                SocketOptions options = new SocketOptions()) {
            String endpoint = router.bind("ipc://" + dir.resolve("peers.sock"), WAIT, UNIT);
            options.set("ZMQ_ROUTING_ID", bytes("worker-1"));
            try (DealerSocket dealer = new DealerSocket(context, options)) {
                dealer.connect(endpoint, WAIT, UNIT);
                dealer.send(message("hello"), WAIT, UNIT);
                router.recv(WAIT, UNIT);
                List<Peer> peers = router.peers(WAIT, UNIT);
                assertEquals(1, peers.size());
                Peer accepted = peers.get(0);
                assertTrue(accepted.connected() && accepted.announced());
                assertEquals(new RoutingId(bytes("worker-1")), accepted.routingId());
                assertNull(accepted.endpoint(), "it arrived on a bound endpoint");
                // What the kernel says about a local peer: an observation, never
                // a reason to authorize.
                Credentials credentials = accepted.credentials();
                Path mine = Files.createFile(dir.resolve("owned-by-this-process"));
                assertEquals(((Number) Files.getAttribute(mine, "unix:uid")).longValue(), credentials.uid());
                assertTrue(credentials.pid().isEmpty() || credentials.pid().getAsLong() == ProcessHandle.current().pid());

                Peer dialled = dealer.peers(WAIT, UNIT).get(0);
                assertEquals(endpoint, dialled.endpoint());
                assertNull(dialled.userId());
                assertTrue(router.routingKeys(WAIT, UNIT).stream()
                        .anyMatch(k -> java.util.Arrays.equals(k.key(), bytes("worker-1")) && !k.generated()));
                assertEquals(1, router.peerCount(WAIT, UNIT));
            }
        }
    }

    @Test
    void anHonouredRowChangesWhatTheSocketDoes() throws Exception {
        try (Context context = new Context(); SocketOptions options = new SocketOptions()) {
            options.set("ZMQ_RCVTIMEO", 50, MILLISECONDS);
            try (PullSocket sink = new PullSocket(context, options)) {
                sink.bind("inproc://rcvtimeo-option", WAIT, UNIT);
                assertFalse(failure("EAGAIN", () -> sink.recv(WAIT, UNIT)).expired());
            }
            // ZMQ_MAXMSGSIZE: a message past it never arrives.
            SocketOptions small = new SocketOptions();
            small.set("ZMQ_MAXMSGSIZE", 16);
            try (PullSocket sink = new PullSocket(context, small); PushSocket source = new PushSocket(context)) {
                source.connect(sink.bind("tcp://127.0.0.1:0", WAIT, UNIT), WAIT, UNIT);
                source.send(new Multipart(new byte[64]), WAIT, UNIT);
                failure("EAGAIN", () -> sink.recv(300, MILLISECONDS));
            }
            small.close();
        }
    }

    @Test
    void aSubscriptionSetAsAnOptionIsAppliedAtConstruction() throws Exception {
        try (Context context = new Context(); SocketOptions options = new SocketOptions();
                PubSocket publisher = new PubSocket(context)) {
            options.set("ZMQ_SUBSCRIBE", "weather.");
            try (SubSocket subscriber = new SubSocket(context, options)) {
                subscriber.connect(publisher.bind("inproc://option-subscribe", WAIT, UNIT), WAIT, UNIT);
                List<byte[]> held = subscriber.subscriptions(WAIT, UNIT);
                assertEquals(1, held.size());
                assertArrayEquals(bytes("weather."), held.get(0));
                publishedOnce(publisher, message("weather.eu", "rain"));
                assertMessage(subscriber.recv(WAIT, UNIT), "weather.eu", "rain");
                assertEquals(1, publisher.subscriberCount(WAIT, UNIT));
                assertTrue(publisher.anybodyWants(bytes("weather.us"), WAIT, UNIT));
                assertFalse(publisher.anybodyWants(bytes("sports"), WAIT, UNIT));
                subscriber.unsubscribe(bytes("weather."), WAIT, UNIT);
                assertEquals(List.of(), subscriber.subscriptions(WAIT, UNIT));
                assertEquals("weather.eu", text(message("weather.eu").frame(0)));
            }
        }
    }
}
