package net.doodleshnookie.weida.amqp;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import java.util.Map;
import java.util.OptionalInt;
import java.util.Set;
import java.util.TreeSet;
import net.doodleshnookie.weida.core.NativeException;
import org.junit.jupiter.api.Test;

/**
 * AMQP's error conditions and this client's failures as the kinds of one
 * exception class: the family, the mapping from what the library recorded,
 * and the fields every exception carries. The Python package's
 * tests/unit/test_errors.py, where a class there is a {@code kind()} here
 * (docs/libraries/amqp-jvm.md section 3).
 */
class ErrorsTest {
    /** One kind per variant of the library's {@code Error}, in declaration order. */
    static final List<String> CLIENT = List.of("Io", "Runtime", "Decode", "Encode", "BadProtocolHeader",
            "SecurityLayerRequired", "VersionMismatch", "Sasl", "NoSharedSaslMechanism", "Tls", "Closed", "Local",
            "IdleTimeout", "WriteTimeout", "HandshakeTimeout", "ConnectionGone", "Configuration");

    /** What the C ABI adds: its own codes. */
    static final List<String> ABI = List.of("Timeout", "Interrupted", "InvalidArgument", "HandleClosed", "Panic");

    /** The specification's 28 conditions. */
    static final Map<String, String> CONDITIONS = Map.ofEntries(
            Map.entry("InternalError", "amqp:internal-error"),
            Map.entry("NotFound", "amqp:not-found"),
            Map.entry("UnauthorizedAccess", "amqp:unauthorized-access"),
            Map.entry("DecodeError", "amqp:decode-error"),
            Map.entry("ResourceLimitExceeded", "amqp:resource-limit-exceeded"),
            Map.entry("NotAllowed", "amqp:not-allowed"),
            Map.entry("InvalidField", "amqp:invalid-field"),
            Map.entry("NotImplemented", "amqp:not-implemented"),
            Map.entry("ResourceLocked", "amqp:resource-locked"),
            Map.entry("PreconditionFailed", "amqp:precondition-failed"),
            Map.entry("ResourceDeleted", "amqp:resource-deleted"),
            Map.entry("IllegalState", "amqp:illegal-state"),
            Map.entry("FrameSizeTooSmall", "amqp:frame-size-too-small"),
            Map.entry("ConnectionForced", "amqp:connection:forced"),
            Map.entry("ConnectionFramingError", "amqp:connection:framing-error"),
            Map.entry("ConnectionRedirect", "amqp:connection:redirect"),
            Map.entry("SessionWindowViolation", "amqp:session:window-violation"),
            Map.entry("SessionErrantLink", "amqp:session:errant-link"),
            Map.entry("SessionHandleInUse", "amqp:session:handle-in-use"),
            Map.entry("SessionUnattachedHandle", "amqp:session:unattached-handle"),
            Map.entry("LinkDetachForced", "amqp:link:detach-forced"),
            Map.entry("LinkTransferLimitExceeded", "amqp:link:transfer-limit-exceeded"),
            Map.entry("LinkMessageSizeExceeded", "amqp:link:message-size-exceeded"),
            Map.entry("LinkRedirect", "amqp:link:redirect"),
            Map.entry("LinkStolen", "amqp:link:stolen"),
            Map.entry("TransactionUnknownId", "amqp:transaction:unknown-id"),
            Map.entry("TransactionRollback", "amqp:transaction:rollback"),
            Map.entry("TransactionTimeout", "amqp:transaction:timeout"));

    /** The exception the library would report (Python's {@code _errors.build}). */
    static AmqpException build(long code, int reason, String condition, int osCode) {
        return new AmqpException((int) code, "why", reason, condition, osCode);
    }

    static AmqpException build(long code, String condition) {
        return build(code, -1, condition, 0);
    }

    static long c(String name) {
        return Amqp.constant("WEIDA_AMQP_" + name);
    }

    /** The status codes ({@code WEIDA_AMQP_E*}), not the expiry policies. */
    static Map<String, Long> status() {
        Map<String, Long> out = new java.util.LinkedHashMap<>();
        for (Map.Entry<String, Long> constant : Amqp.CONSTANTS.entrySet()) {
            if (constant.getKey().matches("WEIDA_AMQP_E(?!XPIRY_)[A-Z_]+")) {
                out.put(constant.getKey(), constant.getValue());
            }
        }
        return out;
    }

    @Test
    void theFamilyIsThe17VariantsThe28ConditionsAndTheAbiCodes() {
        Set<String> kinds = new TreeSet<>();
        for (long code : status().values()) {
            kinds.add(build(code, null).kind());
        }
        for (String symbol : CONDITIONS.values()) {
            kinds.add(build(c("ECONNECTION_CLOSED"), symbol).kind());
        }
        kinds.add(build(4242, null).kind());
        Set<String> expected = new TreeSet<>(CLIENT);
        expected.addAll(ABI);
        expected.addAll(CONDITIONS.keySet());
        expected.add("AmqpError");
        assertEquals(expected, kinds);
        assertEquals(17 + 5, status().size());
    }

    @Test
    void theConditionTableIsTheSpecifications() {
        assertEquals(CONDITIONS, AmqpException.CONDITIONS);
        assertEquals(28, AmqpException.CONDITIONS.size());
        assertThrows(UnsupportedOperationException.class, () -> AmqpException.CONDITIONS.put("x", "y"));
    }

    @Test
    void everyStatusCodeIsACodeCarryingItsNameAndADescription() {
        for (Map.Entry<String, Long> constant : status().entrySet()) {
            AmqpException.Code code = AmqpException.Code.of(constant.getValue().intValue());
            assertNotNull(code, constant.getKey());
            assertEquals(constant.getKey(), code.constantName());
            assertEquals(constant.getValue().intValue(), code.errno());
            String description = Amqp.strerror(code.errno());
            assertFalse(description.isEmpty() || description.equals("unknown error"), constant.getKey());
            assertEquals(description, Amqp.strerror(-code.errno()), "either sign");
        }
        assertEquals(status().size(), AmqpException.Code.values().length);
        assertEquals("unknown error", Amqp.strerror(4242));
    }

    @Test
    void anInstanceCarriesItsKindItsCodeAndTheMessage() {
        AmqpException e = build(c("ECONFIGURATION"), null);
        assertInstanceOf(NativeException.class, e);
        assertInstanceOf(RuntimeException.class, e);
        assertEquals("Configuration", e.kind());
        assertEquals(AmqpException.Code.CONFIGURATION, e.code());
        assertEquals(17, e.errno());
        assertEquals("why", e.getMessage());
        assertNull(e.condition());
    }

    // ---- the mapping ----

    @Test
    void aConditionBeatsTheVariantThatCarriedIt() {
        for (Map.Entry<String, String> condition : CONDITIONS.entrySet()) {
            for (String code : new String[] {"ECONNECTION_CLOSED", "ELOCAL"}) {
                AmqpException e = build(c(code), condition.getValue());
                assertEquals(condition.getKey(), e.kind(), code + " " + condition.getValue());
                assertEquals(condition.getValue(), e.condition());
            }
        }
    }

    @Test
    void aVendorConditionFallsBackToTheVariant() {
        AmqpException e = build(c("ECONNECTION_CLOSED"), "com.example:custom");
        assertEquals("Closed", e.kind());
        assertEquals("com.example:custom", e.condition(), "the symbol stays readable");
        assertEquals("Local", build(c("ELOCAL"), "com.example:custom").kind());
    }

    @Test
    void aConditionMeansNothingToAFailureThatIsNotAClose() {
        assertEquals("Io", build(c("EIO"), "amqp:link:stolen").kind());
        assertEquals("HandshakeTimeout", build(c("EHANDSHAKE_TIMEOUT"), "sasl-outcome").kind());
    }

    @Test
    void theNamesThatReadAlikeStayApart() {
        // The peer closing, and a handle this end dropped.
        assertEquals("Closed", build(c("ECONNECTION_CLOSED"), null).kind());
        assertEquals("HandleClosed", build(c("ECLOSED"), null).kind());
        // The caller's own wait, and the peer's silence.
        assertEquals("Timeout", build(c("EAGAIN"), null).kind());
        assertEquals("IdleTimeout", build(c("EIDLE_TIMEOUT"), null).kind());
        // A peer's octets, and a condition the peer sent.
        assertEquals("Decode", build(c("EDECODE"), null).kind());
        assertEquals("DecodeError", build(c("ECONNECTION_CLOSED"), "amqp:decode-error").kind());
    }

    @Test
    void aRefusedSaslCarriesItsCode() {
        AmqpException e = build(c("ESASL"), (int) c("SASL_CODE_AUTH"), null, 0);
        assertEquals("Sasl", e.kind());
        assertEquals(OptionalInt.of((int) c("SASL_CODE_AUTH")), e.reasonCode());
        assertEquals(OptionalInt.empty(), build(c("EIO"), 1, null, 0).reasonCode(), "only a SASL failure has one");
    }

    @Test
    void aCodeThisPackageDoesNotKnowIsTheBaseAndSaysSo() {
        AmqpException e = build(4242, null);
        assertEquals("AmqpError", e.kind());
        assertNull(e.code());
        assertEquals(4242, e.errno());
    }

    @Test
    void anIoFailureCarriesTheOsError() {
        assertEquals(OptionalInt.of(61), build(c("EIO"), -1, null, 61).osCode());
        assertEquals(OptionalInt.empty(), build(c("EIO"), -1, null, 0).osCode());
        assertEquals(OptionalInt.empty(), build(c("ETLS"), -1, null, 61).osCode(), "only an Io failure has one");
    }

    // ---- from the library ----

    @Test
    void aRefusedOptionNamesTheValue() {
        AmqpException e = assertThrows(AmqpException.class, () -> ConnectOptions.builder().maxFrameSize(511).build());
        assertEquals("Configuration", e.kind());
        assertTrue(e.getMessage().contains("MIN-MAX-FRAME-SIZE"), e.getMessage());
    }

    @Test
    void theAbiCodesRecordNothingAndAreNotConfusedWithAnEarlierFailure() {
        assertThrows(AmqpException.class, () -> ConnectOptions.builder().maxFrameSize(511).build());
        // A NULL handle: the ABI's own code, with its own text, not the
        // refusal the thread recorded a moment ago.
        AmqpException e = assertThrows(AmqpException.class, () -> Native.sourceSetAddress(0, "q"));
        assertEquals("InvalidArgument", e.kind());
        assertFalse(e.getMessage().contains("MIN-MAX-FRAME-SIZE"), e.getMessage());
    }
}
