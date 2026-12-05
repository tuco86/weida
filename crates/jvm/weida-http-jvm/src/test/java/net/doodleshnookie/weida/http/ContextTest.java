package net.doodleshnookie.weida.http;

import static net.doodleshnookie.weida.testing.Waits.UNIT;
import static net.doodleshnookie.weida.testing.Waits.WAIT;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.reflect.Constructor;
import java.lang.reflect.Modifier;
import java.util.Arrays;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import net.doodleshnookie.weida.testing.Waits;
import org.junit.jupiter.api.Test;

/**
 * The context, the handles, and what every waiting method shares; no socket
 * is opened. The Python package's tests/unit/test_surfaces.py, for what has
 * a Java meaning (docs/libraries/http-jvm.md section 8: one surface, each
 * waiting method twice).
 */
class ContextTest {
    @Test
    void everyMethodThatWaitsHasAFutureAndABlockingTwin() {
        int seen = 0;
        for (Class<?> type : new Class<?>[] {Client.class, OpenRequest.class, Response.class, Body.class,
            Server.class, Exchange.class, BodyWriter.class}) {
            for (java.lang.reflect.Method method : type.getMethods()) {
                if (method.getReturnType() != CompletableFuture.class) {
                    continue;
                }
                assertTrue(method.getName().endsWith("Async"), method.toString());
                String blocking = method.getName().substring(0, method.getName().length() - "Async".length());
                Class<?>[] parameters = method.getParameterTypes();
                Class<?>[] twin = Arrays.copyOf(parameters, parameters.length + 2);
                twin[parameters.length] = long.class;
                twin[parameters.length + 1] = TimeUnit.class;
                java.lang.reflect.Method found = assertDoesNotThrowNoSuchMethod(type, blocking, twin, method);
                assertNotEquals(CompletableFuture.class, found.getReturnType(), found.toString());
                assertTrue(Arrays.asList(found.getExceptionTypes()).contains(InterruptedException.class),
                        found.toString());
                seen++;
            }
        }
        assertTrue(seen >= 30, "found " + seen);
    }

    private static java.lang.reflect.Method assertDoesNotThrowNoSuchMethod(Class<?> type, String name,
            Class<?>[] parameters, java.lang.reflect.Method of) {
        try {
            return type.getMethod(name, parameters);
        } catch (NoSuchMethodException e) {
            throw new AssertionError(of + " has no blocking twin " + name + Arrays.toString(parameters), e);
        }
    }

    @Test
    void theHandleClassesHaveNoPublicConstructor() {
        for (Class<?> type : new Class<?>[] {Response.class, Exchange.class, Body.class, OpenRequest.class,
            BodyWriter.class}) {
            for (Constructor<?> constructor : type.getDeclaredConstructors()) {
                assertFalse(Modifier.isPublic(constructor.getModifiers()), constructor.toString());
            }
        }
    }

    @Test
    void theAmbientReactorIsAbsent() {
        // libweida_http owns its reactor and has no constructor that joins an
        // ambient one, so this throws rather than quietly starting another.
        HttpException e = assertThrows(HttpException.class, Context::current);
        assertEquals("Runtime", e.kind());
        assertEquals(HttpException.Code.RUNTIME, e.code());
        assertNotEquals("", e.getMessage());
    }

    @Test
    void aContextOwnsAReactorAndSharesIt() {
        Context first = new Context(1);
        Context second = Context.sharing(first);
        try (Context owned = Context.owned(1)) {
            assertInstanceOf(Context.class, owned);
        }
        // One reactor under two names: closing either closes it.
        second.close();
        HttpException e = assertThrows(HttpException.class, () -> new Client(null, first));
        assertEquals("Closed", e.kind());
        first.close();
    }

    @Test
    void theWorkerThreadsAreAtLeastOne() {
        assertThrows(IllegalArgumentException.class, () -> new Context(0));
        assertThrows(IllegalArgumentException.class, () -> Context.owned(-1));
    }

    @Test
    void aClientAndAServerCanShareOneContext() {
        Context context = new Context(1);
        Client client = new Client(null, context);
        Server server = new Server(null, context);
        // The two hold the reactor: the context's own handle can go first.
        context.close();
        assertEquals("Closed", assertThrows(HttpException.class, () -> new Server(null, context)).kind());
        client.close();
        server.close();
    }

    @Test
    void aServerNobodyBoundShutsDownAtOnce() throws Exception {
        try (Context context = new Context(1); Server server = new Server(null, context)) {
            server.shutdown(WAIT, UNIT);
        }
    }

    @Test
    void aClosedHandleRefusesWithClosedAndClosingTwiceIsFine() {
        try (Context context = new Context(1)) {
            Server server = new Server(null, context);
            server.close();
            server.close();
            assertEquals("Closed", assertThrows(HttpException.class,
                    () -> Waits.within("the refused accept", server.acceptAsync())).kind());
            assertEquals("Closed", assertThrows(HttpException.class,
                    () -> Waits.within("the refused bind", server.bindTcpAsync("127.0.0.1:0"))).kind());
            assertEquals("Closed", assertThrows(HttpException.class, () -> server.accept(WAIT, UNIT)).kind());
        }
    }

    @Test
    void aHandleIsAutoCloseable() {
        Client closed;
        try (Context context = new Context(1); Client client = new Client(null, context)) {
            closed = client;
        }
        assertEquals("Closed", assertThrows(HttpException.class,
                () -> closed.request("GET", "http://127.0.0.1:1/", WAIT, UNIT)).kind());
    }

    @Test
    void theConstantsAreTheHeaders() {
        assertEquals(11L, Http.constant("WEIDA_HTTP_ETOO_LARGE"));
        assertEquals(501L, Http.constant("WEIDA_HTTP_STATUS_NOT_IMPLEMENTED"));
        assertEquals(Http.DEFAULT_MAX_HEAD_BYTES, Http.constant("WEIDA_HTTP_DEFAULT_MAX_HEAD_BYTES"));
        assertThrows(UnsupportedOperationException.class, () -> Http.CONSTANTS.put("WEIDA_HTTP_X", 1L));
        assertThrows(IllegalArgumentException.class, () -> Http.constant("WEIDA_HTTP_NO_SUCH_CONSTANT"));
    }
}
