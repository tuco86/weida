package net.doodleshnookie.weida.nng;

import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.reflect.Constructor;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import org.junit.jupiter.api.Test;

/**
 * The surface: what waits and what does not, what each protocol has, and
 * the context. The Python package's tests/unit/test_surfaces.py, for what
 * has a Java meaning (docs/libraries/nng-jvm.md section 4: one surface,
 * each waiting method twice). No socket does I/O.
 */
class SurfacesTest {
    static final List<Class<? extends NngSocket>> SOCKETS = Arrays.asList(ReqSocket.class, RepSocket.class,
            PushSocket.class, PullSocket.class, PubSocket.class, SubSocket.class, Pair0Socket.class,
            Pair1Socket.class, SurveyorSocket.class, RespondentSocket.class, BusSocket.class);

    static boolean has(Class<?> type, String name) {
        for (Method method : type.getMethods()) {
            if (method.getName().equals(name)) {
                return true;
            }
        }
        return false;
    }

    @Test
    void everyMethodThatWaitsHasAFutureAndABlockingTwin() {
        int seen = 0;
        List<Class<?>> types = new java.util.ArrayList<>(SOCKETS);
        types.addAll(Arrays.asList(RawSocket.class, ReqContext.class, ReplyContext.class, SurveyContext.class,
                PipeEvents.class, Context.class, Nng.class));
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
                try {
                    Method found = type.getMethod(blocking, twin);
                    assertFalse(found.getReturnType() == CompletableFuture.class, found.toString());
                    assertTrue(Arrays.asList(found.getExceptionTypes()).contains(InterruptedException.class),
                            found.toString());
                    assertEquals(Modifier.isStatic(method.getModifiers()), Modifier.isStatic(found.getModifiers()));
                } catch (NoSuchMethodException e) {
                    throw new AssertionError(method + " has no blocking twin " + blocking + Arrays.toString(twin));
                }
                seen++;
            }
        }
        assertTrue(seen >= 40, "found " + seen);
    }

    @Test
    void whatNeverWaitsIsAPlainMethod() throws Exception {
        for (Class<? extends NngSocket> type : SOCKETS) {
            assertFalse(type.getMethod("dialNowait", String.class).getReturnType() == CompletableFuture.class);
            assertEquals(void.class, type.getMethod("closeSocket").getReturnType());
            assertEquals(List.class, type.getMethod("pipes").getReturnType());
            assertEquals(PipeEvents.class, type.getMethod("pipeEvents").getReturnType());
        }
        assertEquals(Broadcast.class, PubSocket.class.getMethod("send", byte[].class).getReturnType());
        assertEquals(Broadcast.class, PubSocket.class.getMethod("sendNowait", byte[].class).getReturnType());
        assertEquals(Broadcast.class, BusSocket.class.getMethod("send", byte[].class).getReturnType());
        assertEquals(byte[].class, PullSocket.class.getMethod("recvNowait").getReturnType());
        assertEquals(void.class, PushSocket.class.getMethod("sendNowait", byte[].class).getReturnType());
        assertEquals(Broadcast.class, RawSocket.class.getMethod("sendToAll", Message.class).getReturnType());
    }

    @Test
    void aPubHasNoRecvAndAPullHasNoSend() {
        // NNG's own direction table is the compiler's, not NNG_ENOTSUP on the wire.
        assertFalse(has(PubSocket.class, "recvAsync"));
        assertFalse(has(PushSocket.class, "recvAsync"));
        assertFalse(has(PullSocket.class, "sendAsync"));
        assertFalse(has(SubSocket.class, "sendAsync"));
        assertFalse(has(PullSocket.class, "send"));
        assertFalse(has(SubSocket.class, "send"));
    }

    @Test
    void onlyTheFourProtocolsThatHaveThemOpenContexts() {
        for (Class<?> type : Arrays.asList(ReqSocket.class, RepSocket.class, SurveyorSocket.class,
                RespondentSocket.class)) {
            assertTrue(has(type, "context"), type.toString());
            assertTrue(has(type, "implicitContext"), type.toString());
        }
        for (Class<?> type : Arrays.asList(PushSocket.class, PullSocket.class, PubSocket.class, SubSocket.class,
                Pair0Socket.class, Pair1Socket.class, BusSocket.class, RawSocket.class)) {
            assertFalse(has(type, "context"), type.toString());
        }
    }

    @Test
    void onlySubSubscribes() {
        assertTrue(has(SubSocket.class, "subscribe"));
        assertFalse(has(PullSocket.class, "subscribe"));
    }

    @Test
    void theClassesMadeByThePackageHaveNoPublicConstructor() {
        for (Class<?> type : Arrays.asList(PipeEvents.class, PipeEvent.class, PipeInfo.class, NngOption.class,
                ReqContext.class, ReplyContext.class, SurveyContext.class, Received.class, Forwarding.class,
                SocketContext.class, NngSocket.class, NngException.class)) {
            for (Constructor<?> constructor : type.getDeclaredConstructors()) {
                assertFalse(Modifier.isPublic(constructor.getModifiers()), constructor.toString());
            }
        }
    }

    @Test
    void theAmbientReactorIsAbsent() {
        // libweida_nng owns its reactor and has no constructor that joins an
        // ambient one, so this throws rather than quietly starting another.
        NngException failed = Io.fails("ESTATE", Context::current);
        assertFalse(failed.getMessage().isEmpty());
    }

    @Test
    void sharingAReactorIsRefusedWithAReason() {
        try (Context context = Io.context()) {
            NngException failed = Io.fails("ENOTSUP", () -> Context.sharing(context));
            assertTrue(failed.getMessage().contains("reactor"), failed.getMessage());
        }
    }

    @Test
    void aContextReadsItsConfigurationBack() {
        try (Context context = Context.builder().maxSockets(7).workerThreads(2).closeBudget(250, MILLISECONDS)
                .build()) {
            assertEquals(7, context.maxSockets());
            assertEquals(2, context.workerThreads());
            assertEquals(250, context.closeBudgetMillis());
            assertEquals(0, context.socketCount());
            assertFalse(context.isClosed());
            assertEquals(Nng.constant("WEIDA_NNG_MAX_INPROC_NAME_BYTES"), context.maxInprocNameBytes());
            assertEquals("Context(sockets=0, maxSockets=7)", context.toString());
        }
    }

    @Test
    void theDefaultsAreTheLibrarys() {
        try (Context context = new Context()) {
            assertEquals(Nng.DEFAULT_MAX_SOCKETS, context.maxSockets());
            assertEquals(Nng.DEFAULT_CLOSE_BUDGET_MS, context.closeBudgetMillis());
            assertTrue(context.workerThreads() >= 1);
        }
    }

    @Test
    void ownedIsTheConstructorByName() {
        try (Context context = Context.owned()) {
            assertInstanceOf(Context.class, context);
            assertEquals(Nng.DEFAULT_MAX_SOCKETS, context.maxSockets());
        }
    }

    @Test
    void theContextsNumbersAreNotNegative() {
        assertThrows(IllegalArgumentException.class, () -> Context.builder().workerThreads(-1));
        assertThrows(IllegalArgumentException.class, () -> Context.builder().maxSockets(-1));
    }

    @Test
    void aSocketNeedsAContext() {
        NullPointerException e = assertThrows(NullPointerException.class, () -> new PullSocket(null));
        assertEquals("context", e.getMessage());
    }

    @Test
    void aClosedContextRefusesASocketWithClosed() {
        Context context = Io.context();
        context.close();
        context.close();
        Io.fails("Closed", () -> new PullSocket(context));
    }

    @Test
    void everySocketClassIsAutoCloseableAndRefusesUseOnceClosed() throws Exception {
        try (Context context = Io.context()) {
            for (Class<? extends NngSocket> type : SOCKETS) {
                NngSocket socket = type.getConstructor(Context.class).newInstance(context);
                assertInstanceOf(AutoCloseable.class, socket);
                assertEquals(0, socket.pipeCount());
                socket.close();
                Io.fails("Closed", socket::pipeCount);
                socket.close();
                assertTrue(socket.toString().endsWith("(closed)"), socket.toString());
            }
            Function<Context, RawSocket> raw = c -> new RawSocket(c, "bus");
            NngSocket socket = raw.apply(context);
            socket.close();
            Io.fails("Closed", socket::pipeCount);
        }
    }
}
