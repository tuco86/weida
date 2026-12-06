package net.doodleshnookie.weida.zmq;

import static java.nio.charset.StandardCharsets.US_ASCII;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static net.doodleshnookie.weida.testing.Waits.UNIT;
import static net.doodleshnookie.weida.testing.Waits.WAIT;
import static net.doodleshnookie.weida.zmq.Messages.bytes;
import static net.doodleshnookie.weida.zmq.Messages.failure;
import static net.doodleshnookie.weida.zmq.Messages.message;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.reflect.Constructor;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

/**
 * The package, the context and the eleven socket types: what they promise
 * before any message crosses. The Python package's tests/unit/test_surface.py,
 * test_shapes.py and test_convert.py, for what has a Java meaning
 * (docs/libraries/zmq-jvm.md section 4: one surface, each waiting method
 * twice); no socket here binds or connects.
 */
class SurfaceTest {
    static final List<Class<? extends Socket>> SOCKETS = List.of(ReqSocket.class, RepSocket.class,
            DealerSocket.class, RouterSocket.class, PubSocket.class, SubSocket.class, XPubSocket.class,
            XSubSocket.class, PushSocket.class, PullSocket.class, PairSocket.class);

    static final List<Class<? extends Half>> HALVES = List.of(DealerSend.class, DealerRecv.class, RouterSend.class,
            RouterRecv.class, PairSend.class, PairRecv.class, XPubPublish.class, XPubRecv.class, XSubSend.class,
            XSubRecv.class);

    /** name: receives, sends, how it sends, subscribes, the halves of its split. */
    record Shape(boolean receives, boolean sends, String how, boolean subscribes, List<Class<? extends Half>> halves) {}

    static final Map<Class<?>, Shape> SHAPES = Map.ofEntries(
            Map.entry(ReqSocket.class, new Shape(true, true, "transmit", false, null)),
            Map.entry(RepSocket.class, new Shape(true, true, "report", false, null)),
            Map.entry(DealerSocket.class, new Shape(true, true, "transmit", false,
                    List.of(DealerSend.class, DealerRecv.class))),
            Map.entry(RouterSocket.class, new Shape(true, true, "report", false,
                    List.of(RouterSend.class, RouterRecv.class))),
            Map.entry(PubSocket.class, new Shape(false, true, "publish", false, null)),
            Map.entry(SubSocket.class, new Shape(true, false, null, true, null)),
            Map.entry(XPubSocket.class, new Shape(true, true, "publish", true,
                    List.of(XPubPublish.class, XPubRecv.class))),
            Map.entry(XSubSocket.class, new Shape(true, true, "publish", true,
                    List.of(XSubSend.class, XSubRecv.class))),
            Map.entry(PushSocket.class, new Shape(false, true, "transmit", false, null)),
            Map.entry(PullSocket.class, new Shape(true, false, null, false, null)),
            Map.entry(PairSocket.class, new Shape(true, true, "transmit", false,
                    List.of(PairSend.class, PairRecv.class))),
            Map.entry(DealerSend.class, new Shape(false, true, "transmit", false, null)),
            Map.entry(DealerRecv.class, new Shape(true, false, null, false, null)),
            Map.entry(RouterSend.class, new Shape(false, true, "report", false, null)),
            Map.entry(RouterRecv.class, new Shape(true, false, null, false, null)),
            Map.entry(PairSend.class, new Shape(false, true, "transmit", false, null)),
            Map.entry(PairRecv.class, new Shape(true, false, null, false, null)),
            Map.entry(XPubPublish.class, new Shape(false, true, "publish", false, null)),
            Map.entry(XPubRecv.class, new Shape(true, false, null, true, null)),
            Map.entry(XSubSend.class, new Shape(false, true, "publish", true, null)),
            Map.entry(XSubRecv.class, new Shape(true, false, null, false, null)));

    static boolean has(Class<?> type, String name) {
        for (Method method : type.getMethods()) {
            if (method.getName().equals(name)) {
                return true;
            }
        }
        return false;
    }

    static Socket open(Class<? extends Socket> type, Context context) throws Exception {
        return type.getConstructor(Context.class).newInstance(context);
    }

    @Test
    void everyMethodThatWaitsHasAFutureAndABlockingTwin() {
        int seen = 0;
        List<Class<?>> types = new ArrayList<>(List.of(Context.class, Monitor.class, Zmq.class));
        types.addAll(SOCKETS);
        types.addAll(HALVES);
        for (Class<?> type : types) {
            for (Method method : type.getMethods()) {
                if (method.getReturnType() != CompletableFuture.class) {
                    continue;
                }
                assertTrue(method.getName().endsWith("Async"), method.toString());
                String blocking = method.getName().substring(0, method.getName().length() - "Async".length());
                Class<?>[] parameters = method.getParameterTypes();
                Class<?>[] twin = Arrays.copyOf(parameters, parameters.length + 2);
                twin[parameters.length] = long.class;
                twin[parameters.length + 1] = TimeUnit.class;
                Method found;
                try {
                    found = type.getMethod(blocking, twin);
                } catch (NoSuchMethodException e) {
                    // A split cannot be undone, so its blocking form has no
                    // bound to give up at.
                    assertEquals("splitAsync", method.getName(), method.toString());
                    try {
                        found = type.getMethod(blocking);
                    } catch (NoSuchMethodException none) {
                        throw new AssertionError("no blocking twin of " + method, none);
                    }
                }
                assertNotEquals(CompletableFuture.class, found.getReturnType(), found.toString());
                assertTrue(Arrays.asList(found.getExceptionTypes()).contains(InterruptedException.class),
                        found.toString());
                seen++;
            }
        }
        assertTrue(seen >= 100, "found " + seen);
    }

    @Test
    void theHandleAndValueClassesTheLibraryMakesHaveNoPublicConstructor() {
        List<Class<?>> types = new ArrayList<>(List.of(Monitor.class, Peer.class, RoutingKey.class, ZapRequest.class,
                ZapReply.class, Halves.class, ProxyStatistics.class, Credentials.class, ZmqOption.class, Half.class,
                Socket.class));
        types.addAll(HALVES);
        for (Class<?> type : types) {
            for (Constructor<?> constructor : type.getDeclaredConstructors()) {
                assertFalse(Modifier.isPublic(constructor.getModifiers()), constructor.toString());
            }
        }
    }

    @Test
    void aSocketTypeHasWhatItsPatternHas() {
        for (Map.Entry<Class<?>, Shape> entry : SHAPES.entrySet()) {
            Class<?> type = entry.getKey();
            Shape shape = entry.getValue();
            String name = type.getSimpleName();
            assertEquals(shape.receives(), has(type, "recvAsync"), name);
            assertEquals(shape.receives(), has(type, "recvNowait"), name);
            assertEquals(shape.sends(), has(type, "sendAsync"), name);
            // A REP's reply never waits for room, so it has no Nowait form.
            assertEquals(shape.sends() && type != RepSocket.class, has(type, "sendNowait"), name);
            assertEquals(shape.subscribes(), has(type, "subscribeAsync"), name);
            assertEquals(shape.subscribes(), has(type, "unsubscribeAsync"), name);
            assertEquals(shape.halves() != null, has(type, "splitAsync"), name);
            if ("transmit".equals(shape.how())) {
                assertEquals(CompletableFuture.class, method(type, "sendAsync").getReturnType(), name);
                assertEquals(void.class, method(type, "sendNowait").getReturnType(), name);
            } else if ("report".equals(shape.how())) {
                assertEquals(Sent.class, method(type, "send").getReturnType(), name);
            } else if ("publish".equals(shape.how())) {
                assertEquals(Published.class, method(type, "send").getReturnType(), name);
            }
            boolean socket = Socket.class.isAssignableFrom(type);
            assertEquals(socket, Half.class.isAssignableFrom(type) == false, name);
            for (String call : List.of("bindAsync", "connectAsync", "unbindAsync", "disconnectAsync", "monitorAsync",
                    "peersAsync", "lastEndpointAsync", "peerCountAsync")) {
                assertEquals(socket, has(type, call), name + "." + call);
            }
            boolean device = socket && type != ReqSocket.class && type != RepSocket.class;
            assertEquals(device, DeviceEnd.class.isAssignableFrom(type), name);
        }
        assertEquals(SOCKETS.size() + HALVES.size(), SHAPES.size());
    }

    static Method method(Class<?> type, String name) {
        for (Method method : type.getMethods()) {
            if (method.getName().equals(name)) {
                return method;
            }
        }
        throw new AssertionError(type + " has no " + name);
    }

    @Test
    void eachSendAnswersAsItsShapeDoesWhereThereIsNoPeer() throws Exception {
        // Without a peer: a blocking send has nowhere to go (EAGAIN under
        // ZMQ_DONTWAIT), a reporting one drops and says so, a publish reaches
        // nobody and never waits.
        Multipart message = new Multipart(new byte[] {1}, new byte[] {2});
        try (Context context = new Context()) {
            for (Class<? extends Socket> type : SOCKETS) {
                Shape shape = SHAPES.get(type);
                if (!shape.sends() || type == RepSocket.class) {
                    continue;
                }
                try (Socket socket = open(type, context)) {
                    Method sendNowait = type.getMethod("sendNowait", Multipart.class);
                    if (shape.how().equals("transmit")) {
                        ZmqException e = assertThrows(ZmqException.class, () -> {
                            try {
                                sendNowait.invoke(socket, message);
                            } catch (java.lang.reflect.InvocationTargetException wrapped) {
                                throw wrapped.getCause();
                            }
                        });
                        assertEquals("EAGAIN", e.kind(), type.getSimpleName());
                        assertFalse(e.expired(), type.getSimpleName());
                    } else if (shape.how().equals("report")) {
                        Sent sent = (Sent) sendNowait.invoke(socket, message);
                        assertTrue(sent.dropped(), type.getSimpleName() + ": an unknown routing id is a drop");
                    } else {
                        Published published = (Published) sendNowait.invoke(socket, message);
                        assertEquals(new Published(0, 0), published, type.getSimpleName());
                    }
                }
            }
        }
    }

    @Test
    void aSocketSaysWhatItIs() throws Exception {
        try (Context context = new Context()) {
            for (Class<? extends Socket> type : SOCKETS) {
                try (Socket socket = open(type, context)) {
                    assertEquals(type.getSimpleName().replace("Socket", "").toUpperCase(), socket.socketType());
                }
            }
        }
    }

    @Test
    void aClosedSocketIsNotASocketAndGivesItsSlotBack() {
        try (Context context = new Context()) {
            PairSocket socket = new PairSocket(context);
            assertEquals(1, context.socketCount());
            socket.close();
            socket.close(); // twice is nothing
            failure("ENOTSOCK", socket::recvNowait);
            failure("ENOTSOCK", () -> socket.sendNowait(message("x")));
            failure("ENOTSOCK", () -> socket.connectAsync("inproc://after"));
            assertEquals(0, context.socketCount());
        }
    }

    @Test
    void aClosedContextAndClosedOptionsAreRefusedWithClosed() {
        Context context = new Context();
        context.close();
        context.close();
        failure("Closed", context::socketCount);
        failure("Closed", () -> new PairSocket(context));
        SocketOptions options = new SocketOptions();
        options.close();
        failure("Closed", () -> options.set("ZMQ_SNDHWM", 1));
    }

    @Test
    void currentAndSharingAreTheConstructorsTheAbiHas() {
        ZmqException e = failure("EMTHREAD", Context::current);
        assertEquals("EMTHREAD", e.zmqErrno());
        try (Context owned = Context.builder().workerThreads(2).maxSockets(17).closeBudget(500, MILLISECONDS).build();
                Context shared = Context.sharing(owned);
                Context sized = Context.builder().sharing(owned).maxSockets(3).build();
                Context plain = Context.owned()) {
            assertEquals(17, owned.maxSockets());
            assertEquals(2, owned.workerThreads());
            assertEquals(500, owned.closeBudgetMillis());
            assertEquals(2, shared.workerThreads());
            assertEquals(Zmq.DEFAULT_MAX_SOCKETS, shared.maxSockets());
            assertEquals(3, sized.maxSockets());
            assertEquals(1, plain.workerThreads());
            assertEquals(Zmq.DEFAULT_CLOSE_BUDGET_MS, plain.closeBudgetMillis());
            assertFalse(plain.isTerminated());
        }
    }

    @Test
    void aRefusedValueIsRefusedWhereItIsConfigured() {
        ZmqException e = failure("EINVAL", () -> Context.builder().maxSockets(0).build());
        assertTrue(e.getMessage().contains("ZMQ_MAX_SOCKETS"), e.getMessage());
        failure("EINVAL", () -> Context.builder().workerThreads(0).build());
        // A value no context can hold is refused before the library sees it.
        assertThrows(IllegalArgumentException.class, () -> Context.builder().closeBudget(-1, MILLISECONDS));
        assertThrows(IllegalArgumentException.class, () -> Context.builder().workerThreads(-1));
        assertThrows(IllegalArgumentException.class, () -> Context.builder().maxSockets(-1));
        assertThrows(NullPointerException.class, () -> new PairSocket(null));
    }

    @Test
    void theSocketCeilingIsTheContexts() {
        try (Context context = Context.builder().maxSockets(1).build(); PairSocket first = new PairSocket(context)) {
            ZmqException e = failure("EMFILE", () -> new PairSocket(context));
            assertEquals("EMFILE", e.zmqErrno());
            assertEquals("PAIR", first.socketType());
        }
    }

    @Test
    void aValueTheAbiCannotTakeIsRefusedBeforeAnythingStarts() throws Exception {
        try (Context context = new Context(); PairSocket socket = new PairSocket(context)) {
            assertThrows(IllegalArgumentException.class, () -> socket.recv(-1, MILLISECONDS));
            assertThrows(NullPointerException.class, () -> socket.recv(1, null));
            assertThrows(IllegalArgumentException.class, () -> socket.connectAsync("inproc://a\0b"));
            assertThrows(NullPointerException.class, () -> socket.connectAsync(null));
            assertThrows(NullPointerException.class, () -> socket.sendAsync(null));
            assertThrows(IllegalArgumentException.class, () -> socket.monitorAsync(0x10000));
            // Nothing started: the socket is as it was.
            assertEquals(null, socket.lastEndpoint(WAIT, UNIT));
        }
    }

    @Test
    void aMessageIsOneFrameOrMore() {
        failure("EINVAL", () -> new Multipart());
        failure("EINVAL", () -> new Multipart(List.of()));
        assertThrows(NullPointerException.class, () -> new Multipart(new byte[] {1}, null));
        // An empty frame is a frame and not none: the envelope delimiter.
        Multipart delimiter = new Multipart(new byte[0]);
        assertEquals(1, delimiter.size());
        Multipart three = message("one", "", "three");
        assertEquals(three, message("one", "", "three"));
        assertEquals(three.hashCode(), message("one", "", "three").hashCode());
        assertNotEquals(three, message("one", "three"));
        assertThrows(UnsupportedOperationException.class, () -> three.frames().set(0, new byte[0]));
        assertArrayEquals(bytes("three"), three.frame(2));
        // The arrays are kept as given.
        byte[] frame = bytes("kept");
        assertSame(frame, Multipart.of(frame).frame(0));
    }

    @Test
    void theConstantsAreTheHeaders() {
        assertEquals("inproc://zeromq.zap.01", Zmq.ZAP_ENDPOINT);
        assertEquals(1023, Zmq.DEFAULT_MAX_SOCKETS);
        assertEquals(1024 * 1024, Zmq.DEFAULT_MAX_MESSAGE_SIZE);
        assertEquals(1000, Zmq.DEFAULT_CLOSE_BUDGET_MS);
        assertEquals(List.of("PAUSE", "RESUME", "TERMINATE", "STATISTICS"),
                List.of(Zmq.CONTROL_PAUSE, Zmq.CONTROL_RESUME, Zmq.CONTROL_TERMINATE, Zmq.CONTROL_STATISTICS)
                        .stream().map(m -> new String(m.frame(0), US_ASCII)).toList());
        assertEquals(65535, Zmq.constant("WEIDA_ZMQ_EVENTS_ALL"));
        assertThrows(UnsupportedOperationException.class, () -> Zmq.CONSTANTS.put("WEIDA_ZMQ_X", 1L));
        assertThrows(IllegalArgumentException.class, () -> Zmq.constant("WEIDA_ZMQ_NO_SUCH_CONSTANT"));
    }

    @Test
    void theValuesSayWhatTheySay() {
        assertTrue(new Sent(true).queued());
        assertTrue(new Sent(false).dropped());
        assertEquals(new Sent(true), new Sent(true));
        Published published = new Published(2, 1, 3);
        assertEquals(2, published.delivered());
        assertEquals(1, published.dropped());
        assertEquals(3, published.unmatched());
        Discarded discarded = new Discarded(4, 5);
        assertEquals(4, discarded.outgoing());
        assertEquals(5, discarded.incoming());
        MonitorEvent event = new MonitorEvent((int) Zmq.constant("WEIDA_ZMQ_EVENT_ACCEPTED"), "tcp://x:1", "", 0);
        assertEquals("ACCEPTED", event.name());
        assertEquals("EVENT_0x8000", new MonitorEvent(0x8000, "", "", 0).name());
    }
}
