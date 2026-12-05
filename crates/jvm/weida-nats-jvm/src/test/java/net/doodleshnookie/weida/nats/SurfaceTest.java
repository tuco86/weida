package net.doodleshnookie.weida.nats;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.reflect.Method;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

/**
 * The surface, and what every connect refuses before it starts anything; no
 * socket is opened. The Python package's tests/unit/test_surfaces.py, for
 * what has a Java meaning (docs/libraries/nats-jvm.md section 4: one
 * surface, each waiting method twice); the JavaScript package's
 * surface.test.js.
 */
class SurfaceTest {
    @Test
    void everyMethodThatWaitsHasAFutureAndABlockingTwin() throws Exception {
        int seen = 0;
        for (Class<?> type : new Class<?>[] {Nats.class, Connection.class, Subscription.class, Refusals.class}) {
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
                if (blocking.equals("request") || blocking.equals("requestMany")) {
                    // The window bounds the blocking form: no second timeout.
                    twin = parameters;
                }
                if (blocking.equals("connect") && parameters.length == 2) {
                    // connectAsync(host, port) is the shorthand of the one with options.
                    seen++;
                    continue;
                }
                Method found = type.getMethod(blocking, twin);
                assertFalse(found.getReturnType() == CompletableFuture.class, found.toString());
                assertTrue(Arrays.asList(found.getExceptionTypes()).contains(InterruptedException.class),
                        found.toString());
                seen++;
            }
        }
        assertTrue(seen >= 17, "found " + seen);
    }

    @Test
    void theGettersDoNotWait() throws Exception {
        for (String name : List.of("info", "maxPayload", "headersSupported", "isLameDuck", "state", "refusals")) {
            assertNotEquals(CompletableFuture.class, Connection.class.getMethod(name).getReturnType(), name);
        }
        for (String name : List.of("sid", "subject", "queueGroup", "dropped", "refusal", "tryNext")) {
            assertNotEquals(CompletableFuture.class, Subscription.class.getMethod(name).getReturnType(), name);
        }
        assertTrue(Iterable.class.isAssignableFrom(Subscription.class));
        assertTrue(Iterable.class.isAssignableFrom(Refusals.class));
        assertTrue(AutoCloseable.class.isAssignableFrom(Connection.class));
    }

    @Test
    void aRequestHasAWindowAndNoDefaultForIt() {
        // A request API that can hang is a bug, so the window is a required
        // argument of every form.
        int seen = 0;
        for (Method method : Connection.class.getMethods()) {
            if (method.getName().startsWith("request")) {
                assertTrue(Arrays.asList(method.getParameterTypes()).contains(TimeUnit.class), method.toString());
                seen++;
            }
        }
        assertEquals(4, seen);
    }

    @Test
    void theModuleConstantsAreTheLibrarys() {
        assertEquals(503, Nats.NO_RESPONDERS);
        assertEquals(4222, Nats.DEFAULT_PORT);
        assertEquals("_INBOX.", Nats.INBOX_PREFIX);
        assertEquals(120_000, Nats.constant("WEIDA_NATS_DEFAULT_PING_INTERVAL_MS"));
        assertThrows(UnsupportedOperationException.class, () -> Nats.CONSTANTS.put("WEIDA_NATS_X", 1L));
        assertThrows(IllegalArgumentException.class, () -> Nats.constant("WEIDA_NATS_NO_SUCH_CONSTANT"));
    }

    @Test
    void theAmbientReactorIsAbsent() {
        // libweida_nats owns its reactor and has no constructor that joins an
        // ambient one, so this throws rather than quietly starting another.
        NatsException e = assertThrows(NatsException.class, Connection::connectCurrent);
        assertEquals("Runtime", e.kind());
        assertEquals(NatsException.Code.RUNTIME, e.code());
        assertTrue(e.getMessage().contains("ambient"), e.getMessage());
    }

    @Test
    void aReactorNeedsAWorkerThread() {
        ConnectOptions none = ConnectOptions.builder().workerThreads(0).build();
        assertEquals("Runtime",
                assertThrows(NatsException.class, () -> Nats.connectAsync("127.0.0.1", 1, none)).kind());
        assertEquals("Configuration",
                assertThrows(NatsException.class, () -> ConnectOptions.builder().workerThreads(-1)).kind());
    }

    @Test
    void aConnectRefusesWhatItCannotSendBeforeItStarts() {
        assertEquals("Configuration",
                assertThrows(NatsException.class, () -> Nats.connectAsync("127.0.0.1", 70000)).kind());
        assertEquals("Configuration",
                assertThrows(NatsException.class, () -> Nats.connectAsync("127.0.0.1", -1)).kind());
        assertThrows(NullPointerException.class, () -> Nats.connectAsync(null, 4222));
        assertThrows(IllegalArgumentException.class, () -> Nats.connectAsync("127.0.0.1\0", 4222));
        assertThrows(NullPointerException.class, () -> Connection.connectSharingAsync(null, "127.0.0.1", 4222, null));
    }
}
