package net.doodleshnookie.weida.mqtt;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.AbstractMap;
import java.util.List;
import java.util.Map;
import java.util.OptionalInt;
import java.util.OptionalLong;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

/**
 * The surface that needs no broker: the values, the matcher, the refusals.
 * Every one of these is a rule of MQTT 5.0 enforced before a byte is sent,
 * so none of them needs a connection. The Python package's
 * tests/unit/test_values.py, case for case.
 */
class ValuesTest {
    static byte[] bytes(String text) {
        return text.getBytes(UTF_8);
    }

    static Map.Entry<String, String> pair(String name, String value) {
        return new AbstractMap.SimpleImmutableEntry<>(name, value);
    }

    @Test
    void aMessageCarriesWhatAPublisherSets() {
        Message message = Message.builder("room/12/temperature", bytes("21.5")).qos(2).retain(true)
                .contentType("text/plain").responseTopic("room/12/ack").correlationData(bytes("req-7"))
                .messageExpiry(60, TimeUnit.SECONDS).payloadFormatUtf8(true).userProperty("unit", "celsius")
                .userProperty("unit", "C").build();
        assertEquals("room/12/temperature", message.topic());
        assertArrayEquals(bytes("21.5"), message.payload());
        assertEquals(2, message.qos());
        assertTrue(message.retain());
        assertEquals("text/plain", message.contentType());
        assertEquals("room/12/ack", message.responseTopic());
        assertArrayEquals(bytes("req-7"), message.correlationData());
        assertEquals(OptionalLong.of(60_000), message.messageExpiryMillis());
        assertTrue(message.payloadFormatUtf8());
        assertEquals(List.of(pair("unit", "celsius"), pair("unit", "C")), message.userProperties());
        assertThrows(UnsupportedOperationException.class, () -> message.userProperties().clear(), "immutable");
    }

    @Test
    void thePayloadDefaultsToEmptyRatherThanNull() {
        // An MQTT payload may be zero length (3.3.3); null is not a payload.
        assertArrayEquals(new byte[0], new Message("a/b", null).payload());
        assertEquals(OptionalLong.empty(), new Message("a/b", null).messageExpiryMillis());
    }

    @Test
    void theDeleteIsRetainOneAndAnEmptyPayload() {
        // [MQTT-3.3.1-6]: it removes the retained message, is delivered to
        // current subscribers as a normal message, and is itself not stored.
        Message remove = Message.deleteRetained("room/12/temperature", 1);
        assertTrue(remove.retain());
        assertEquals(0, remove.payload().length);
        assertEquals(1, remove.qos());
        assertEquals(0, Message.deleteRetained("room/12/temperature").qos());
    }

    @Test
    void qosOutsideZeroOneAndTwoIsRefused() {
        for (int qos : new int[] {3, 4, 255, -1}) {
            assertThrows(IllegalArgumentException.class, () -> Message.builder("a/b", bytes("x")).qos(qos),
                    "QoS " + qos);
            assertThrows(IllegalArgumentException.class, () -> new Subscription("a/b", qos), "QoS " + qos);
        }
    }

    @Test
    void aSubscriptionCarriesTheFourOptionsOf3831() {
        Subscription subscription = Subscription.builder("room/+/temperature").qos(2).noLocal(true)
                .retainAsPublished(true).retainHandling(2).build();
        assertEquals("room/+/temperature", subscription.filter());
        assertEquals(2, subscription.qos());
        assertTrue(subscription.noLocal());
        assertTrue(subscription.retainAsPublished());
        assertEquals(2, subscription.retainHandling());
        assertFalse(subscription.shared());
    }

    @Test
    void retainHandlingThreeIsAProtocolErrorAndNotAValue() {
        // "It is a Protocol Error to send a Retain Handling of 3" (3.8.3.1),
        // so it is refused here rather than on the wire.
        IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                () -> Subscription.builder("a/+").qos(1).retainHandling(3));
        assertTrue(e.getMessage().contains("3"), e.getMessage());
        assertThrows(IllegalArgumentException.class, () -> Subscription.builder("a/+").retainHandling(4));
    }

    @Test
    void aSharePrefixMakesASubscriptionShared() {
        assertTrue(new Subscription("$share/group/room/+", 1).shared());
        assertFalse(new Subscription("room/+", 1).shared());
        Mqtt.Shared parts = Mqtt.splitShared("$share/group/room/+");
        assertEquals("group", parts.name());
        assertEquals("room/+", parts.filter());
        assertNull(Mqtt.splitShared("room/+"));
    }

    @Test
    void theSpecificationsOwnWorkedExamplesMatch() {
        // `#` matches the parent level as well as everything below it, which
        // is the case a plausible matcher gets wrong.
        assertTrue(Mqtt.matches("sport/tennis/player1/#", "sport/tennis/player1"));
        assertTrue(Mqtt.matches("sport/tennis/player1/#", "sport/tennis/player1/ranking"));
        assertTrue(Mqtt.matches("sport/#", "sport"));
        // `sport/+` matches `sport/` but not `sport`: an empty level is a level.
        assertTrue(Mqtt.matches("sport/+", "sport/"));
        assertFalse(Mqtt.matches("sport/+", "sport"));
        assertFalse(Mqtt.matches("sport/tennis/+", "sport/tennis/player1/ranking"));
        // `/finance` matches `+/+` and `/+` but not `+`.
        assertTrue(Mqtt.matches("+/+", "/finance"));
        assertTrue(Mqtt.matches("/+", "/finance"));
        assertFalse(Mqtt.matches("+", "/finance"));
    }

    @Test
    void aLeadingWildcardNeverMatchesADollarTopic() {
        // [MQTT-4.7.2-1], and the rule is about the filter's first
        // character: `$SYS/+` is fine.
        assertFalse(Mqtt.matches("#", "$SYS/broker/uptime"));
        assertFalse(Mqtt.matches("+/broker/uptime", "$SYS/broker/uptime"));
        assertTrue(Mqtt.matches("$SYS/#", "$SYS/broker/uptime"));
        assertTrue(Mqtt.matches("$SYS/+/uptime", "$SYS/broker/uptime"));
        // And only `$` topics are excluded.
        assertTrue(Mqtt.matches("#", "SYS/broker/uptime"));
    }

    @Test
    void aSharedFilterMatchesOnItsFilterAlone() {
        // "Neither $share nor the ShareName is considered when matching."
        assertTrue(Mqtt.matches("$share/g/sport/+", "sport/tennis"));
        assertFalse(Mqtt.matches("$share/g/sport/+", "other/tennis"));
    }

    @Test
    void theGrammarOf471() {
        for (String legal : new String[] {"sport", "sport/tennis/#", "sport/+/player1", "+", "#", "/", "$SYS/#"}) {
            Mqtt.checkTopicFilter(legal);
        }
        for (String illegal : new String[] {"sport/tennis#", "sport/#/ranking", "sp+rt", "", "$share/g"}) {
            assertThrows(MqttException.class, () -> Mqtt.checkTopicFilter(illegal), illegal);
        }
    }

    @Test
    void aTopicNameIsNotAPattern() {
        Mqtt.checkTopicName("room/12/temperature");
        Mqtt.checkTopicName("$SYS/broker/uptime");
        for (String illegal : new String[] {"room/+", "room/#", ""}) {
            MqttException e = assertThrows(MqttException.class, () -> Mqtt.checkTopicName(illegal), illegal);
            assertEquals("InvalidTopic", e.kind());
        }
        // A zero-length name is legal with an established Topic Alias (3.3.2.1).
        Mqtt.checkTopicName("", true);
    }

    @Test
    void everyReasonCodeIsItsOwnKindUnderOneClass() {
        // A sample across the seven groups. One kind per name and not per
        // packet: NotAuthorized is 0x87 in CONNACK, PUBACK, SUBACK, UNSUBACK
        // and DISCONNECT alike.
        Object[][] sample = {
            {"NotAuthorized", 0x87}, {"RetainNotSupported", 0x9a}, {"QosNotSupported", 0x9b},
            {"SharedSubscriptionsNotSupported", 0x9e}, {"SubscriptionIdentifiersNotSupported", 0xa1},
            {"WildcardSubscriptionsNotSupported", 0xa2}, {"TopicAliasInvalid", 0x94}, {"ReceiveMaximumExceeded", 0x93},
            {"SessionTakenOver", 0x8e}, {"KeepAliveTimeout", 0x8d}, {"TopicFilterInvalid", 0x8f},
        };
        for (Object[] row : sample) {
            MqttException e = ErrorsTest.build(ErrorsTest.c("ESERVER_DISCONNECTED"), (Integer) row[1]);
            assertEquals(row[0], e.kind());
            assertEquals(OptionalInt.of((Integer) row[1]), e.reasonCode());
        }
        assertEquals("BadUserNameOrPassword", ErrorsTest.build(ErrorsTest.c("ECONNECTION_REFUSED"), 0x86).kind());
    }

    @Test
    void theFailuresWithNoReasonCodeAreKindsToo() {
        String[][] uncoded = {
            {"ENOT_CONNECTED", "NotConnected"}, {"ECONNECTION_CLOSED", "ConnectionClosed"}, {"ETIMEOUT", "Timeout"},
            {"ECONFIGURATION", "Configuration"}, {"EINVALID_TOPIC", "InvalidTopic"},
            {"ESESSION_PRESENT_WITHOUT_STATE", "SessionPresentWithoutState"}, {"EQUOTA_EXHAUSTED", "QuotaExhausted"},
            {"EACKNOWLEDGEMENT_LENGTH_MISMATCH", "AcknowledgementLengthMismatch"},
        };
        for (String[] row : uncoded) {
            MqttException e = ErrorsTest.build(ErrorsTest.c(row[0]), -1);
            assertEquals(row[1], e.kind());
            assertEquals(OptionalInt.empty(), e.reasonCode());
        }
    }

    @Test
    void anUnusableOptionIsRefusedWhereItIsWritten() {
        // Authentication Data without an Authentication Method is a Protocol
        // Error ([MQTT-3.1.2-33]); refused at construction, so the exception
        // names the option rather than the broker naming a byte.
        MqttException e = assertThrows(MqttException.class,
                () -> ConnectOptions.builder("c").authenticationData(bytes("x")).build());
        assertTrue(e.getMessage().toLowerCase(java.util.Locale.ROOT).contains("authentication"), e.getMessage());
    }

    @Test
    void aWillTopicIsATopicName() {
        // [MQTT-3.1.3-10]: no wildcards, never zero-length, and the Topic
        // Alias exception cannot apply, because no alias exists before the
        // CONNACK.
        for (String illegal : new String[] {"status/+", "status/#", ""}) {
            assertThrows(MqttException.class,
                    () -> ConnectOptions.builder("c").will(new Will(illegal, bytes("gone"))).build(), illegal);
        }
        ConnectOptions.builder("c").will(new Will("status/c", bytes("gone"))).build();
    }

    @Test
    void keepAliveZeroIsLegalAndMeansOff() {
        // 3.1.2.10: zero disables the mechanism entirely, and with it the
        // server's liveness detection.
        assertEquals(0, ConnectOptions.builder("c").keepAlive(0, TimeUnit.SECONDS).build().keepAliveMillis());
    }

    @Test
    void aNegativeIntervalIsRefused() {
        ConnectOptions.Builder builder = ConnectOptions.builder("c");
        assertThrows(IllegalArgumentException.class, () -> builder.keepAlive(-1, TimeUnit.SECONDS));
        assertThrows(IllegalArgumentException.class, () -> builder.sessionExpiry(-1, TimeUnit.SECONDS));
        assertThrows(IllegalArgumentException.class, () -> builder.connectTimeout(-1, TimeUnit.SECONDS));
    }
}
