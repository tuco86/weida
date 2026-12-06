package net.doodleshnookie.weida.amqp;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.Locale;
import java.util.Map;
import java.util.function.Function;
import org.junit.jupiter.api.Test;

/**
 * The conversions at the boundary: every enumeration is the header's
 * constants under the specification's names, and the values C cannot hold
 * are refused where they are given. The Python package's
 * tests/unit/test_convert.py, the JavaScript package's
 * test/unit/convert.test.js.
 */
class ConvertTest {
    /** Every constant of {@code values} is {@code WEIDA_AMQP_<prefix><NAME>}, and every such constant is one. */
    static <E extends Enum<E> & Named> void heldToTheHeader(String prefix, E[] values) {
        int seen = 0;
        for (Map.Entry<String, Long> constant : Amqp.CONSTANTS.entrySet()) {
            if (constant.getKey().startsWith("WEIDA_AMQP_" + prefix)) {
                seen++;
            }
        }
        for (E value : values) {
            String name = "WEIDA_AMQP_" + prefix + value.name();
            assertEquals(Amqp.constant(name), value.value(), name);
            assertEquals(value.name().toLowerCase(Locale.ROOT).replace('_', '-'), value.specName(), name);
            assertEquals(value.specName(), value.toString());
        }
        assertEquals(seen, values.length, prefix);
    }

    @Test
    void everyEnumerationIsTheHeadersConstants() {
        heldToTheHeader("ROLE_", Role.values());
        heldToTheHeader("SND_SETTLE_MODE_", SenderSettleMode.values());
        heldToTheHeader("RCV_SETTLE_MODE_", ReceiverSettleMode.values());
        heldToTheHeader("DURABILITY_", Durability.values());
        heldToTheHeader("EXPIRY_POLICY_", ExpiryPolicy.values());
        heldToTheHeader("DISTRIBUTION_MODE_", DistributionMode.values());
        heldToTheHeader("OUTCOME_", Outcome.Type.values());
        heldToTheHeader("CONNECTION_STATE_", ConnectionState.values());
        heldToTheHeader("SESSION_STATE_", SessionState.values());
        heldToTheHeader("LINK_STATE_", LinkState.values());
        heldToTheHeader("LINK_EVENT_", LinkEvent.Type.values());
        heldToTheHeader("SESSION_EVENT_", SessionEvent.Type.values());
        // TLS_MODE_NONE is no mode a caller asks for: it is the absence of TLS.
        assertEquals(Amqp.constant("WEIDA_AMQP_TLS_MODE_NONE"), ConnectionSettings.TLS_MODE_NONE);
        for (TlsMode mode : TlsMode.values()) {
            assertEquals(Amqp.constant("WEIDA_AMQP_TLS_MODE_" + mode.name()), mode.value());
        }
        assertEquals(Amqp.constant("WEIDA_AMQP_BODY_DATA"), Sections.BODY_DATA);
        assertEquals(Amqp.constant("WEIDA_AMQP_BODY_SEQUENCE"), Sections.BODY_SEQUENCE);
        assertEquals(Amqp.constant("WEIDA_AMQP_BODY_VALUE"), Sections.BODY_VALUE);
        assertEquals(Amqp.constant("WEIDA_AMQP_MESSAGE_ID_ULONG"), Sections.ID_ULONG);
        assertEquals(Amqp.constant("WEIDA_AMQP_MESSAGE_ID_UUID"), Sections.ID_UUID);
        assertEquals(Amqp.constant("WEIDA_AMQP_MESSAGE_ID_BINARY"), Sections.ID_BINARY);
        assertEquals(Amqp.constant("WEIDA_AMQP_MESSAGE_ID_STRING"), Sections.ID_STRING);
    }

    static <E extends Named> void namedBack(E[] values, Function<String, E> named) {
        for (E value : values) {
            assertSame(value, named.apply(value.specName()));
        }
    }

    @Test
    void everyNameIsReadBack() {
        namedBack(Role.values(), Role::named);
        namedBack(SenderSettleMode.values(), SenderSettleMode::named);
        namedBack(ReceiverSettleMode.values(), ReceiverSettleMode::named);
        namedBack(Durability.values(), Durability::named);
        namedBack(ExpiryPolicy.values(), ExpiryPolicy::named);
        namedBack(DistributionMode.values(), DistributionMode::named);
        namedBack(TlsMode.values(), TlsMode::named);
        namedBack(Outcome.Type.values(), Outcome.Type::named);
    }

    @Test
    void aConstantThisPackageDoesNotKnowIsReportedNotGuessed() {
        AmqpException e = assertThrows(AmqpException.class, () -> Role.of(7));
        assertEquals("Configuration", e.kind());
    }

    @Test
    void aNulCharacterIsRefusedNotTruncated() {
        assertThrows(IllegalArgumentException.class, () -> Message.data(new byte[0]).subject("a\0b"));
        assertThrows(IllegalArgumentException.class, () -> new Source("a\0b"));
        assertThrows(IllegalArgumentException.class, () -> TlsClient.builder().serverName("a\0b"));
    }

    @Test
    void integersAreHeldToTheirCType() {
        assertThrows(IllegalArgumentException.class, () -> Message.data(new byte[0]).priority(256));
        assertThrows(IllegalArgumentException.class, () -> Message.data(new byte[0]).priority(-1));
        assertThrows(IllegalArgumentException.class, () -> Message.data(new byte[0]).deliveryCount(1L << 32));
        assertThrows(IllegalArgumentException.class, () -> Message.data(new byte[0]).groupSequence(-1));
        assertThrows(IllegalArgumentException.class, () -> BeginOptions.builder().incomingWindow(1L << 32));
        assertThrows(IllegalArgumentException.class, () -> Source.builder("q").timeoutSeconds(-1));
    }

    @Test
    void aMissingValueIsANullPointerNamingIt() {
        NullPointerException e = assertThrows(NullPointerException.class, () -> Message.data(null));
        assertEquals("body", e.getMessage());
        assertThrows(NullPointerException.class, () -> Message.text(null));
    }
}
