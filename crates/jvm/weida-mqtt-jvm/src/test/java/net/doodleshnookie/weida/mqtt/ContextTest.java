package net.doodleshnookie.weida.mqtt;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.reflect.Constructor;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.util.OptionalInt;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import net.doodleshnookie.weida.testing.Waits;
import org.junit.jupiter.api.Test;

/**
 * The context, and what every surface refuses before it starts anything;
 * no socket is opened. The Python package's tests/unit/test_surfaces.py, for
 * what has a Java meaning (docs/libraries/mqtt-jvm.md section 7: one
 * surface, each waiting method twice).
 */
class ContextTest {
    @Test
    void everyMethodThatWaitsHasAFutureAndABlockingTwin() {
        int seen = 0;
        for (Class<?> type : new Class<?>[] {Context.class, Client.class, Events.class}) {
            for (Method method : type.getMethods()) {
                if (method.getReturnType() != CompletableFuture.class) {
                    continue;
                }
                assertTrue(method.getName().endsWith("Async"), method.toString());
                String blocking = method.getName().substring(0, method.getName().length() - "Async".length());
                Class<?>[] parameters = method.getParameterTypes();
                Class<?>[] twin = java.util.Arrays.copyOf(parameters, parameters.length + 2);
                twin[parameters.length] = long.class;
                twin[parameters.length + 1] = TimeUnit.class;
                if (blocking.equals("disconnect") && parameters.length == 3) {
                    // disconnect(reasonCode, expiry, expiryUnit, timeout, unit)
                    twin = new Class<?>[] {int.class, long.class, TimeUnit.class, long.class, TimeUnit.class};
                }
                try {
                    Method found = type.getMethod(blocking, twin);
                    assertFalse(found.getReturnType() == CompletableFuture.class, found.toString());
                    assertTrue(java.util.Arrays.asList(found.getExceptionTypes()).contains(InterruptedException.class),
                            found.toString());
                } catch (NoSuchMethodException e) {
                    // connectAsync(address) and connectAsync(address, options) are
                    // the shorthands of the one blocking connect with options.
                    assertTrue(method.getName().equals("connectAsync") && parameters.length <= 1, method.toString());
                }
                seen++;
            }
        }
        assertTrue(seen >= 16, "found " + seen);
    }

    @Test
    void theHandleClassesHaveNoPublicConstructor() {
        for (Class<?> type : new Class<?>[] {Client.class, Events.class, Delivery.class, AuthRequest.class,
            Connection.class, ServerLimits.class, SubscriptionRecord.class, Event.class}) {
            for (Constructor<?> constructor : type.getDeclaredConstructors()) {
                assertFalse(Modifier.isPublic(constructor.getModifiers()), constructor.toString());
            }
        }
    }

    @Test
    void theAmbientReactorIsAbsent() {
        // libweida_mqtt owns its reactor and has no constructor that joins an
        // ambient one, so this throws rather than quietly starting another.
        MqttException e = assertThrows(MqttException.class, Context::current);
        assertEquals("Runtime", e.kind());
        assertEquals(MqttException.Code.RUNTIME, e.code());
        assertNotEquals("", e.getMessage());
    }

    @Test
    void aContextOwnsAReactorAndSharesIt() throws Exception {
        Context first = new Context(1);
        Context second = Context.sharing(first);
        try (Context owned = Context.owned(1)) {
            assertInstanceOf(Context.class, owned);
        }
        // One reactor under two names: closing either closes it.
        second.close();
        CompletableFuture<Connection> refused = first.connectAsync("127.0.0.1:1883");
        MqttException e = assertThrows(MqttException.class, () -> Waits.within("the refused connect", refused));
        assertEquals("Closed", e.kind());
        first.close();
    }

    @Test
    void theWorkerThreadsAreAtLeastOne() {
        assertThrows(IllegalArgumentException.class, () -> new Context(0));
        assertThrows(IllegalArgumentException.class, () -> Context.owned(-1));
    }

    @Test
    void aConnectRefusesWhatItCannotSendBeforeItStarts() {
        try (Context context = new Context(1)) {
            assertThrows(NullPointerException.class, () -> context.connectAsync(null));
            assertThrows(IllegalArgumentException.class, () -> context.connectAsync("127.0.0.1:1883\0"));
            assertThrows(NullPointerException.class,
                    () -> context.connectSessionAsync("127.0.0.1:1883", null, null));
        }
    }

    @Test
    void aClosedContextRefusesAConnectWithClosed() {
        Context context = new Context(1);
        context.close();
        context.close();
        MqttException e = assertThrows(MqttException.class,
                () -> Waits.within("the refused connect", context.connectAsync("127.0.0.1:1883")));
        assertEquals("Closed", e.kind());
        assertEquals(MqttException.Code.CLOSED, e.code());
    }

    @Test
    void aCompletionIsOneOfFourKindsAndSaysWhetherItWasAccepted() {
        Completion complete = new Completion(Completion.Kind.COMPLETE, 0);
        assertTrue(complete.accepted());
        assertFalse(complete.isError());
        Completion refused = new Completion(Completion.Kind.REFUSED, 0x87);
        assertFalse(refused.accepted());
        assertTrue(refused.isError());
        assertFalse(new Completion(Completion.Kind.ACKNOWLEDGED, 0x10).isError(), "no matching subscribers");
        assertEquals(OptionalInt.empty(), new Completion(Completion.Kind.SENT).reasonCode());
        assertThrows(IllegalArgumentException.class, () -> new Completion(Completion.Kind.SENT, 256));
        assertThrows(NullPointerException.class, () -> new Completion(null));
        assertEquals(Completion.Kind.COMPLETE, Completion.of((int) ErrorsTest.c("COMPLETION_COMPLETE"), 0).kind());
        assertEquals(Completion.Kind.REFUSED, Completion.of((int) ErrorsTest.c("COMPLETION_REFUSED"), 0x80).kind());
    }

    @Test
    void theConstantsAreTheHeaders() {
        assertEquals(0x00, Mqtt.NORMAL_DISCONNECTION);
        assertEquals(0x04, Mqtt.DISCONNECT_WITH_WILL_MESSAGE);
        assertEquals(65535, Mqtt.DEFAULT_RECEIVE_MAXIMUM);
        assertEquals(0, Mqtt.DEFAULT_TOPIC_ALIAS_MAXIMUM);
        assertEquals(65535, Mqtt.MAX_TOPIC_BYTES);
        assertEquals("$share/", Mqtt.SHARE_PREFIX);
        assertEquals(4294967295000L, Mqtt.MAX_INTERVAL_MS);
        assertEquals(0x10, Mqtt.constant("WEIDA_MQTT_PUBACK_NO_MATCHING_SUBSCRIBERS"));
        assertThrows(UnsupportedOperationException.class, () -> Mqtt.CONSTANTS.put("WEIDA_MQTT_X", 1L));
        assertThrows(IllegalArgumentException.class, () -> Mqtt.constant("WEIDA_MQTT_NO_SUCH_CONSTANT"));
    }
}
