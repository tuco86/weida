package net.doodleshnookie.weida.mqtt;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.OptionalInt;
import java.util.Set;
import java.util.TreeSet;
import net.doodleshnookie.weida.core.NativeException;
import org.junit.jupiter.api.Test;

/**
 * MQTT's reason codes as the kinds of one exception class: the family, the
 * mapping from what the library recorded, and the fields every exception
 * carries. The Python package's tests/unit/test_errors.py, where a class
 * there is a {@code kind()} here (docs/libraries/mqtt-jvm.md section 3).
 */
class ErrorsTest {
    /** The 36 kinds with a reason byte. */
    static final Map<String, Integer> CODED = new LinkedHashMap<>();

    static {
        Object[][] coded = {
            {"AdministrativeAction", 0x98}, {"BadAuthenticationMethod", 0x8c}, {"BadUserNameOrPassword", 0x86},
            {"Banned", 0x8a}, {"ClientIdentifierNotValid", 0x85}, {"ConnectionRateExceeded", 0x9f},
            {"DisconnectWithWillMessage", 0x04}, {"ImplementationSpecificError", 0x83}, {"KeepAliveTimeout", 0x8d},
            {"MalformedPacket", 0x81}, {"MaximumConnectTime", 0xa0}, {"MessageRateTooHigh", 0x96},
            {"NormalDisconnection", 0x00}, {"NotAuthorized", 0x87}, {"PacketTooLarge", 0x95},
            {"PayloadFormatInvalid", 0x99}, {"ProtocolError", 0x82}, {"QosNotSupported", 0x9b},
            {"QuotaExceeded", 0x97}, {"ReceiveMaximumExceeded", 0x93}, {"RetainNotSupported", 0x9a},
            {"ServerBusy", 0x89}, {"ServerMoved", 0x9d}, {"ServerShuttingDown", 0x8b}, {"ServerUnavailable", 0x88},
            {"SessionTakenOver", 0x8e}, {"SharedSubscriptionsNotSupported", 0x9e},
            {"SubscriptionIdentifiersNotSupported", 0xa1}, {"Success", 0x00}, {"TopicAliasInvalid", 0x94},
            {"TopicFilterInvalid", 0x8f}, {"TopicNameInvalid", 0x90}, {"UnspecifiedError", 0x80},
            {"UnsupportedProtocolVersion", 0x84}, {"UseAnotherServer", 0x9c},
            {"WildcardSubscriptionsNotSupported", 0xa2},
        };
        for (Object[] row : coded) {
            CODED.put((String) row[0], (Integer) row[1]);
        }
    }

    /** The 14 failures MQTT gives no byte, by the library code that carries each. */
    static final Map<String, String> UNCODED = new LinkedHashMap<>();

    static {
        String[][] uncoded = {
            {"ConnectionClosed", "ECONNECTION_CLOSED"}, {"NotConnected", "ENOT_CONNECTED"}, {"Timeout", "ETIMEOUT"},
            {"Configuration", "ECONFIGURATION"}, {"InvalidTopic", "EINVALID_TOPIC"},
            {"UnexpectedPacket", "EUNEXPECTED_PACKET"},
            {"AuthenticationMethodMismatch", "EAUTHENTICATION_METHOD_MISMATCH"},
            {"AuthenticationFailed", "EAUTHENTICATION_FAILED"},
            {"SessionPresentWithoutState", "ESESSION_PRESENT_WITHOUT_STATE"}, {"QuotaExhausted", "EQUOTA_EXHAUSTED"},
            {"AcknowledgementLengthMismatch", "EACKNOWLEDGEMENT_LENGTH_MISMATCH"}, {"EncodeError", "EENCODE"},
            {"Io", "EIO"}, {"Runtime", "ERUNTIME"},
        };
        for (String[] row : uncoded) {
            UNCODED.put(row[0], row[1]);
        }
    }

    /** The C ABI's own codes. */
    static final Map<String, String> ABI = Map.of("InvalidArgument", "EINVAL", "Closed", "ECLOSED", "Panic",
            "EPANIC", "Interrupted", "EINTR");

    /** The exception the library would report for {@code code} with the reason byte {@code reason}. */
    static MqttException build(long code, int reason) {
        return new MqttException((int) code, "why", reason, null, 0);
    }

    static long c(String name) {
        return Mqtt.constant("WEIDA_MQTT_" + name);
    }

    /** The CamelCase the Python package names a reason constant's class by. */
    static String camel(String suffix) {
        StringBuilder out = new StringBuilder();
        for (String word : suffix.split("_")) {
            out.append(word.charAt(0)).append(word.substring(1).toLowerCase(Locale.ROOT));
        }
        return out.toString();
    }

    @Test
    void everyConnectAndDisconnectConstantIsTheKindOfItsNameAndByte() {
        int seen = 0;
        for (Object[] packet : new Object[][] {
            {"WEIDA_MQTT_CONNECT_", c("ECONNECTION_REFUSED")}, {"WEIDA_MQTT_DISCONNECT_", c("ESERVER_DISCONNECTED")}}) {
            String prefix = (String) packet[0];
            for (Map.Entry<String, Long> constant : Mqtt.CONSTANTS.entrySet()) {
                if (constant.getKey().startsWith(prefix)) {
                    int value = constant.getValue().intValue();
                    MqttException e = build((Long) packet[1], value);
                    assertEquals(camel(constant.getKey().substring(prefix.length())), e.kind(), constant.getKey());
                    assertEquals(OptionalInt.of(value), e.reasonCode(), constant.getKey());
                    seen++;
                }
            }
        }
        assertEquals(22 + 29, seen);
    }

    @Test
    void theFamilyIsThe51KindsOfThePythonPackageAndTheAbiCodes() {
        Set<String> kinds = new TreeSet<>();
        for (Object[] packet : new Object[][] {
            {"WEIDA_MQTT_CONNECT_", c("ECONNECTION_REFUSED")}, {"WEIDA_MQTT_DISCONNECT_", c("ESERVER_DISCONNECTED")}}) {
            for (Map.Entry<String, Long> constant : Mqtt.CONSTANTS.entrySet()) {
                if (constant.getKey().startsWith((String) packet[0])) {
                    kinds.add(build((Long) packet[1], constant.getValue().intValue()).kind());
                }
            }
        }
        for (MqttException.Code code : MqttException.Code.values()) {
            kinds.add(build(code.errno(), -1).kind());
        }
        kinds.add(build(4242, -1).kind());
        Set<String> expected = new TreeSet<>(CODED.keySet());
        expected.addAll(UNCODED.keySet());
        expected.addAll(ABI.keySet());
        expected.add("MqttError");
        assertEquals(expected, kinds);
        assertEquals(51, CODED.size() + UNCODED.size() + 1);
    }

    @Test
    void aCodedKindCarriesItsByte() {
        for (Map.Entry<String, Integer> kind : CODED.entrySet()) {
            String constant = kind.getKey().replaceAll("([a-z])([A-Z])", "$1_$2").toUpperCase(Locale.ROOT);
            long code = kind.getKey().equals("Success") || !Mqtt.CONSTANTS.containsKey("WEIDA_MQTT_DISCONNECT_" + constant)
                    ? c("ECONNECTION_REFUSED") : c("ESERVER_DISCONNECTED");
            MqttException e = build(code, kind.getValue());
            assertEquals(kind.getKey(), e.kind());
            assertEquals(OptionalInt.of(kind.getValue()), e.reasonCode(), "the byte is on the exception, for a log");
        }
    }

    @Test
    void aFailureWithNoByteHasNone() {
        Map<String, String> plain = new LinkedHashMap<>(UNCODED);
        plain.putAll(ABI);
        for (Map.Entry<String, String> kind : plain.entrySet()) {
            MqttException e = build(c(kind.getValue()), -1);
            assertEquals(kind.getKey(), e.kind());
            assertEquals(OptionalInt.empty(), e.reasonCode());
            assertEquals("WEIDA_MQTT_" + kind.getValue(), e.code().constantName());
        }
    }

    @Test
    void anExceptionCarriesItsCodeKindAndMessage() {
        MqttException e = new MqttException((int) c("ECONNECTION_REFUSED"), "the broker said no", 0x87, null, 0);
        assertInstanceOf(NativeException.class, e, "the base every weida package's exception shares");
        assertInstanceOf(RuntimeException.class, e);
        assertEquals(MqttException.Code.CONNECTION_REFUSED, e.code());
        assertEquals("WEIDA_MQTT_ECONNECTION_REFUSED", e.code().constantName());
        assertEquals(c("ECONNECTION_REFUSED"), e.errno());
        assertEquals("NotAuthorized", e.kind());
        assertEquals("the broker said no", e.getMessage());
        assertNull(e.condition());
        assertEquals(OptionalInt.empty(), e.osCode());
    }

    @Test
    void everyStatusCodeIsACodeCarryingItsR9NameAndDescription() {
        int seen = 0;
        for (Map.Entry<String, Long> constant : Mqtt.CONSTANTS.entrySet()) {
            String name = constant.getKey();
            if (!name.matches("WEIDA_MQTT_E(?!VENT_)[A-Z_]+")) {
                continue;
            }
            int value = constant.getValue().intValue();
            MqttException.Code code = MqttException.Code.of(value);
            assertNotNull(code, name);
            assertEquals(name, code.constantName());
            MqttException e = MqttException.of(value);
            assertEquals(code, e.code());
            assertEquals(value, e.errno());
            assertEquals(Mqtt.strerror(value), e.getMessage());
            seen++;
        }
        assertEquals(MqttException.Code.values().length, seen, "one Code per R9 code, no more");
        assertEquals("unknown error", Mqtt.strerror(9999));
        assertNull(MqttException.Code.of(9999));
    }

    @Test
    void aRefusedConnectIsTheKindOfItsConnackCode() {
        assertEquals("NotAuthorized", build(c("ECONNECTION_REFUSED"), 0x87).kind());
        assertEquals("BadUserNameOrPassword", build(c("ECONNECTION_REFUSED"), 0x86).kind());
    }

    @Test
    void aServerDisconnectIsTheKindOfItsDisconnectCode() {
        assertEquals("SessionTakenOver", build(c("ESERVER_DISCONNECTED"), 0x8e).kind());
        assertEquals("NormalDisconnection", build(c("ESERVER_DISCONNECTED"), 0x00).kind());
    }

    @Test
    void aRefusedFeatureIsTheKindOfTheCodeTheServerWouldHaveSent() {
        Object[][] features = {
            {0x9a, "RetainNotSupported"}, {0x9b, "QosNotSupported"}, {0x9e, "SharedSubscriptionsNotSupported"},
            {0xa1, "SubscriptionIdentifiersNotSupported"}, {0xa2, "WildcardSubscriptionsNotSupported"},
            {0x94, "TopicAliasInvalid"},
        };
        for (Object[] feature : features) {
            MqttException e = build(c("EUNAVAILABLE"), (Integer) feature[0]);
            assertEquals(feature[1], e.kind());
            assertEquals(OptionalInt.of((Integer) feature[0]), e.reasonCode());
            assertEquals(MqttException.Code.UNAVAILABLE, e.code());
        }
        assertEquals("Configuration", build(c("EUNAVAILABLE"), -1).kind());
    }

    @Test
    void aProtocolFailureIsTheCodeThisClientWouldSend() {
        assertEquals("MalformedPacket", build(c("EPROTOCOL"), 0x81).kind());
        assertEquals("ProtocolError", build(c("EPROTOCOL"), 0x82).kind());
        assertEquals("ProtocolError", build(c("EPROTOCOL"), -1).kind());
        MqttException none = build(c("EPROTOCOL"), 0);
        assertEquals("ProtocolError", none.kind(), "0 is none, not a normal disconnection");
        assertEquals(OptionalInt.of(0x82), none.reasonCode());
    }

    @Test
    void aReasonByteNoKindNamesIsNotSilentlyAnotherKind() {
        assertEquals("UnspecifiedError", build(c("ECONNECTION_REFUSED"), 0x42).kind());
    }

    @Test
    void theFailuresWithNoByteMapOneToOne() {
        String[][] plain = {
            {"ECONNECTION_CLOSED", "ConnectionClosed"}, {"EUNEXPECTED_PACKET", "UnexpectedPacket"},
            {"EAUTHENTICATION_FAILED", "AuthenticationFailed"}, {"ERECEIVE_MAXIMUM_EXCEEDED", "ReceiveMaximumExceeded"},
            {"EINVALID_TOPIC", "InvalidTopic"}, {"ENOT_CONNECTED", "NotConnected"}, {"ETIMEOUT", "Timeout"},
            {"EIO", "Io"}, {"ERUNTIME", "Runtime"},
        };
        for (String[] row : plain) {
            assertEquals(row[1], build(c(row[0]), -1).kind());
        }
    }

    @Test
    void aCallersOwnWaitGivingUpIsATimeout() {
        // EAGAIN is not the library's Timeout (a connect that ran out) but
        // means the same to the caller of a receive with a deadline.
        assertEquals("Timeout", build(c("EAGAIN"), -1).kind());
    }

    @Test
    void aCodeThisPackageDoesNotKnowIsTheBaseAndSaysSo() {
        MqttException failed = new MqttException(4242, "from a newer library", -1, null, 0);
        assertEquals("MqttError", failed.kind());
        assertNull(failed.code());
        assertEquals(4242, failed.errno());
        assertEquals("from a newer library", failed.getMessage());
    }

    @Test
    void anIoFailureCarriesTheOsError() {
        MqttException failed = new MqttException((int) c("EIO"), "refused", -1, null, 111);
        assertEquals("Io", failed.kind());
        assertEquals(OptionalInt.of(111), failed.osCode());
        assertEquals(OptionalInt.empty(), new MqttException((int) c("ETIMEOUT"), "x", -1, null, 111).osCode(),
                "only Io carries one");
    }

    @Test
    void theAbiCodesThatAreACallersMistakeAreInvalidArgument() {
        assertEquals("InvalidArgument", MqttException.of((int) c("EINVAL")).kind());
        // A string with an interior NUL never reaches C intact: the glue refuses it.
        MqttException e = assertThrows(MqttException.class, () -> Native.matches("a\0b", "a"));
        assertEquals("InvalidArgument", e.kind());
        // The package refuses it before the glue, naming the argument.
        IllegalArgumentException named = assertThrows(IllegalArgumentException.class, () -> Mqtt.matches("a\0b", "a"));
        assertTrue(named.getMessage().startsWith("filter"), named.getMessage());
    }

    @Test
    void aRefusedTopicFilterCarriesTheRuleItBroke() {
        MqttException e = assertThrows(MqttException.class, () -> Mqtt.checkTopicFilter("a/#/b"));
        assertEquals("InvalidTopic", e.kind());
        assertEquals(OptionalInt.empty(), e.reasonCode(), "the grammar has no code");
        assertTrue(e.getMessage().contains("#"), e.getMessage());
        assertNotNull(e.condition(), "the library names the rule");
    }

    @Test
    void aSuccessIsReturned() {
        assertTrue(Mqtt.matches("a/+", "a/b"));
    }

    @Test
    void theAbiCodesRecordNothingAndAreNotConfusedWithAnEarlierFailure() {
        // An earlier failure of this thread leaves a record; the ABI's own
        // codes, here a NULL the library refuses, must not read it.
        assertThrows(MqttException.class, () -> Mqtt.checkTopicFilter("a/#/b"));
        MqttException failed = assertThrows(MqttException.class, () -> Native.matches(null, "a"));
        assertEquals("InvalidArgument", failed.kind());
        assertFalse(failed.getMessage().contains("#"), failed.getMessage());
        assertNull(failed.condition());
    }
}
