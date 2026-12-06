package net.doodleshnookie.weida.amqp;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.lang.reflect.ParameterizedType;
import java.lang.reflect.Type;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

/**
 * The shape of the surface, which a caller relies on without reading the
 * sources: every waiting operation exists twice, the handles are made by
 * the library and closed by the caller, and what is read from the library
 * is not built by a caller. The JavaScript package's
 * test/unit/surfaces.test.js.
 */
class SurfacesTest {
    static final List<Class<?>> WAITING = List.of(Amqp.class, Connection.class, Session.class, Link.class);

    @Test
    void everyWaitingOperationHasABlockingTwinThatTakesATimeout() throws Exception {
        int seen = 0;
        for (Class<?> type : WAITING) {
            for (Method async : type.getDeclaredMethods()) {
                if (!Modifier.isPublic(async.getModifiers()) || !async.getName().endsWith("Async")) {
                    continue;
                }
                assertEquals(CompletableFuture.class, async.getReturnType(), async.toString());
                List<Class<?>> parameters = new ArrayList<>(Arrays.asList(async.getParameterTypes()));
                parameters.add(long.class);
                parameters.add(TimeUnit.class);
                String name = async.getName().substring(0, async.getName().length() - "Async".length());
                Method blocking = type.getMethod(name, parameters.toArray(new Class<?>[0]));
                assertEquals(Modifier.isStatic(async.getModifiers()), Modifier.isStatic(blocking.getModifiers()));
                assertTrue(Arrays.asList(blocking.getExceptionTypes()).contains(InterruptedException.class),
                        blocking + " throws InterruptedException");
                Type result = ((ParameterizedType) async.getGenericReturnType()).getActualTypeArguments()[0];
                assertEquals(result == Void.class ? void.class : result, blocking.getGenericReturnType(),
                        blocking.toString());
                seen++;
            }
        }
        assertTrue(seen >= 30, "every operation of the four: " + seen);
    }

    @Test
    void theHandlesAreMadeByTheLibraryAndClosedByTheCaller() {
        for (Class<?> type : List.of(Connection.class, Session.class, Link.class)) {
            assertEquals(0, type.getConstructors().length, type + " has no public constructor");
            assertTrue(AutoCloseable.class.isAssignableFrom(type), type + " is AutoCloseable");
        }
        assertTrue(Iterable.class.isAssignableFrom(Link.class), "a link is its deliveries");
    }

    @Test
    void whatIsReadFromTheLibraryIsNotBuilt() {
        for (Class<?> type : List.of(Delivery.class, Outcome.class, Credit.class, Windows.class, Negotiated.class,
                Sent.class, Pending.class, RemoteOpen.class, LinkEvent.class, SessionEvent.class,
                ConnectionSettings.class, Sections.class, Sections.Header.class, Sections.Properties.class)) {
            assertEquals(0, type.getConstructors().length, type + " has no public constructor");
        }
    }

    @Test
    void theValuesACallerBuildsAreBuiltWithABuilder() throws Exception {
        for (Class<?> type : List.of(ConnectOptions.class, BeginOptions.class, AttachOptions.class, TlsClient.class,
                Source.class, Target.class)) {
            assertTrue(Modifier.isStatic(type.getMethod("builder").getModifiers()), type.toString());
            assertTrue(Modifier.isFinal(type.getModifiers()), type + " is final");
        }
        assertTrue(Modifier.isStatic(Message.class.getMethod("data", byte[].class).getModifiers()));
    }
}
