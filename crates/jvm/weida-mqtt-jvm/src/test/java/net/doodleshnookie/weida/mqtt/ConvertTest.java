package net.doodleshnookie.weida.mqtt;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.OptionalInt;
import java.util.OptionalLong;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

/**
 * Java values to the C ABI's argument shapes: refused where they are
 * written, with the argument's name. The Python package's
 * tests/unit/test_convert.py.
 */
class ConvertTest {
    @Test
    void thePayloadIsTheArrayGiven() {
        byte[] payload = ValuesTest.bytes("hello");
        assertSame(payload, new Message("t", payload).payload());
        byte[] data = ValuesTest.bytes("req");
        assertSame(data, Message.builder("t", null).correlationData(data).build().correlationData());
    }

    @Test
    void badMillisecondsAreExceptions() {
        Message.Builder message = Message.builder("t", null);
        IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                () -> message.messageExpiry(-1, TimeUnit.MILLISECONDS));
        assertTrue(e.getMessage().startsWith("messageExpiry"), e.getMessage());
        assertThrows(NullPointerException.class, () -> message.messageExpiry(1, null));
        assertThrows(IllegalArgumentException.class,
                () -> ConnectOptions.builder("c").keepAlive(-1, TimeUnit.MILLISECONDS));
        assertThrows(IllegalArgumentException.class,
                () -> Will.builder("t", null).delay(-1, TimeUnit.SECONDS));
    }

    @Test
    void durationsAreWholeMillisecondsOfTheirUnit() {
        // A Keep Alive goes on the wire in whole seconds, and a non-zero one
        // under a second is refused by the library: 400 us is 0 ms (off), 1 ms
        // is refused, and 1500 ms stays 1500.
        assertEquals(0, ConnectOptions.builder("c").keepAlive(400, TimeUnit.MICROSECONDS).build().keepAliveMillis());
        MqttException refused = assertThrows(MqttException.class,
                () -> ConnectOptions.builder("c").keepAlive(1, TimeUnit.MILLISECONDS).build());
        assertEquals("Configuration", refused.kind());
        assertEquals(1500, ConnectOptions.builder("c").keepAlive(1500, TimeUnit.MILLISECONDS).build()
                .keepAliveMillis());
    }

    @Test
    void noneIsEmptyAndZeroIsZero() {
        // An absent session expiry and an explicit zero are different options.
        assertEquals(OptionalLong.empty(), ConnectOptions.builder("c").build().sessionExpiryMillis());
        assertEquals(OptionalLong.of(0),
                ConnectOptions.builder("c").sessionExpiry(0, TimeUnit.SECONDS).build().sessionExpiryMillis());
    }

    @Test
    void integersAreHeldToTheirCType() {
        assertEquals(OptionalInt.of(65535), ConnectOptions.builder("c").receiveMaximum(65535).build().receiveMaximum());
        assertThrows(IllegalArgumentException.class, () -> ConnectOptions.builder("c").receiveMaximum(65536));
        assertThrows(IllegalArgumentException.class, () -> ConnectOptions.builder("c").receiveMaximum(-1));
    }

    @Test
    void aNullCharacterIsRefusedNotTruncated() {
        IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> new Message("a\0b", null));
        assertTrue(e.getMessage().startsWith("topic"), e.getMessage());
        assertThrows(IllegalArgumentException.class, () -> Message.builder("t", null).contentType("a\0b"));
        assertThrows(IllegalArgumentException.class, () -> Message.builder("t", null).userProperty("k", "a\0b"));
    }
}
