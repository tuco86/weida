package net.doodleshnookie.weida.nats;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.OptionalInt;
import java.util.OptionalLong;
import java.util.Set;
import java.util.TreeSet;
import net.doodleshnookie.weida.core.NativeException;
import org.junit.jupiter.api.Test;

/**
 * The library's failures as the kinds of one exception class: the family,
 * the mapping from the library's codes, and the fields every exception
 * carries. The Python package's tests/unit/test_errors.py, where a class
 * there is a {@code kind()} here (docs/libraries/nats-jvm.md section 3); the
 * JavaScript package's errors.test.js.
 */
class ErrorsTest {
    /** The variants of {@code weida_nats::Error}, in the library's order (codes 1 to 25). */
    static final List<String> LIBRARY = List.of("Io", "Runtime", "Decode", "Encode", "Protocol", "Server",
            "AuthenticationRequired", "NonceMissing", "Signature", "TlsRequired", "TlsUnsupported", "Tls",
            "PayloadTooLarge", "ControlLineTooLong", "HeadersUnsupported", "NoResponders", "RequestTimeout",
            "StaleConnection", "HandshakeTimeout", "WriteTimeout", "ConnectionGone", "TooManySubscriptions",
            "TooManyPendingRequests", "InvalidSubject", "Configuration");

    /** What the C ABI adds: its own codes, by constant. */
    static final Map<String, String> ABI =
            Map.of("InvalidArgument", "EINVAL", "Closed", "ECLOSED", "Panic", "EPANIC", "Interrupted", "EINTR");

    /** The library's own codes, below the ABI's (100 and up), by constant name. */
    static List<Map.Entry<String, Long>> own() {
        List<Map.Entry<String, Long>> out = new ArrayList<>();
        for (Map.Entry<String, Long> constant : Nats.CONSTANTS.entrySet()) {
            if (constant.getKey().matches("WEIDA_NATS_E[A-Z_]+") && constant.getValue() < 100) {
                out.add(constant);
            }
        }
        return out;
    }

    /** The exception the library would report for {@code code} with this record. */
    static NatsException build(long code, String message, String condition, long max, int osCode) {
        return new NatsException((int) code, message, condition, max, osCode);
    }

    static NatsException build(long code) {
        return build(code, "why", null, -1, 0);
    }

    static long c(String name) {
        return Nats.constant("WEIDA_NATS_" + name);
    }

    /** The CamelCase the Python package names a constant's class by: EAUTHENTICATION_REQUIRED is AuthenticationRequired. */
    static String camel(String name) {
        StringBuilder out = new StringBuilder();
        for (String word : name.substring("WEIDA_NATS_E".length()).split("_")) {
            out.append(word.charAt(0)).append(word.substring(1).toLowerCase(Locale.ROOT));
        }
        return out.toString();
    }

    @Test
    void theFamilyIsTheLibrarysEnumAndTheAbiCodes() {
        Set<String> kinds = new TreeSet<>();
        for (Map.Entry<String, Long> constant : own()) {
            kinds.add(build(constant.getValue()).kind());
        }
        for (String constant : ABI.values()) {
            kinds.add(build(c(constant)).kind());
        }
        Set<String> expected = new TreeSet<>(LIBRARY);
        expected.addAll(ABI.keySet());
        assertEquals(expected, kinds);
        assertEquals(25, LIBRARY.size(), "one kind per variant of weida_nats::Error");
    }

    @Test
    void aLibraryConstantIsTheKindOfItsName() {
        // The Python package derives its classes from these constants and
        // fails its import on a constant with no class; here the Code enum
        // is held to the header's constants.
        assertEquals(25, own().size());
        for (Map.Entry<String, Long> constant : own()) {
            NatsException e = build(constant.getValue());
            assertEquals(camel(constant.getKey()), e.kind(), constant.getKey());
            assertEquals(constant.getKey(), e.code().constantName());
        }
        for (NatsException.Code code : NatsException.Code.values()) {
            assertEquals(Long.valueOf(code.errno()), Nats.CONSTANTS.get(code.constantName()), code.name());
        }
    }

    @Test
    void theCodesAreTheLibrarysDeclarationOrder() {
        List<String> kinds = new ArrayList<>();
        for (int code = 1; code <= 25; code++) {
            kinds.add(build(code).kind());
        }
        assertEquals(LIBRARY, kinds);
    }

    @Test
    void theTwoFailuresOfRequestReplyAreDistinctKinds() {
        assertNotEquals(build(c("ENO_RESPONDERS")).kind(), build(c("EREQUEST_TIMEOUT")).kind());
        assertEquals("NoResponders", build(c("ENO_RESPONDERS")).kind());
        assertEquals("RequestTimeout", build(c("EREQUEST_TIMEOUT")).kind());
    }

    @Test
    void anErrorCarriesItsCodeKindMessageAndRecord() {
        NatsException e = build(c("EPAYLOAD_TOO_LARGE"), "17 octets is above the bound", null, -1, 0);
        assertInstanceOf(NativeException.class, e, "the base every weida package's exception shares");
        assertInstanceOf(RuntimeException.class, e);
        assertEquals(NatsException.Code.PAYLOAD_TOO_LARGE, e.code());
        assertEquals("WEIDA_NATS_EPAYLOAD_TOO_LARGE", e.code().constantName());
        assertEquals(c("EPAYLOAD_TOO_LARGE"), e.errno());
        assertEquals("PayloadTooLarge", e.kind());
        assertEquals("17 octets is above the bound", e.getMessage());
        assertNull(e.condition());
        assertEquals(OptionalLong.empty(), e.max());
        assertEquals(OptionalInt.empty(), e.osCode());
        assertNull(e.getCause());
    }

    @Test
    void everyStatusCodeIsANatsExceptionCarryingItsR9NameAndDescription() {
        int seen = 0;
        for (Map.Entry<String, Long> constant : Nats.CONSTANTS.entrySet()) {
            if (!constant.getKey().matches("WEIDA_NATS_E[A-Z_]+")) {
                continue;
            }
            NatsException e = NatsException.of(constant.getValue().intValue());
            assertEquals(constant.getKey(), e.code().constantName());
            assertEquals(constant.getValue().intValue(), e.errno());
            assertEquals(Nats.strerror(constant.getValue().intValue()), e.getMessage());
            assertEquals(Nats.strerror(-constant.getValue().intValue()), e.getMessage(), "either sign");
            seen++;
        }
        assertEquals(30, seen);
        assertEquals("unknown error", Nats.strerror(9999));
    }

    @Test
    void aCallersOwnWaitGivingUpIsARequestTimeout() {
        // EAGAIN is not the library's RequestTimeout (a window that closed)
        // but means the same to the caller of a receive that ran out of time.
        NatsException e = build(c("EAGAIN"));
        assertEquals("RequestTimeout", e.kind());
        assertEquals(NatsException.Code.AGAIN, e.code());
        assertEquals("WEIDA_NATS_EAGAIN", e.code().constantName());
    }

    @Test
    void theOtherAbiCodes() {
        for (Map.Entry<String, String> abi : ABI.entrySet()) {
            NatsException e = NatsException.of((int) c(abi.getValue()));
            assertEquals(abi.getKey(), e.kind());
            assertEquals("WEIDA_NATS_" + abi.getValue(), e.code().constantName());
        }
    }

    @Test
    void aCodeThisPackageDoesNotKnowIsTheBaseAndSaysSo() {
        NatsException e = build(4242, "from a newer library", null, -1, 0);
        assertEquals("NatsError", e.kind());
        assertNull(e.code());
        assertEquals(4242, e.errno());
        assertEquals("from a newer library", e.getMessage());
    }

    @Test
    void anIoFailureCarriesTheOsError() {
        NatsException e = build(c("EIO"), "refused", null, -1, 111);
        assertEquals("Io", e.kind());
        assertEquals(OptionalInt.of(111), e.osCode());
        assertEquals(OptionalInt.empty(), build(c("ETLS"), "x", null, -1, 111).osCode(), "only Io carries one");
    }

    @Test
    void theBoundAndTheRuleAreFields() {
        assertEquals(OptionalLong.of(16), build(c("EPAYLOAD_TOO_LARGE"), "too large", null, 16, 0).max());
        assertEquals("an empty token", build(c("EINVALID_SUBJECT"), "bad", "an empty token", -1, 0).condition());
    }

    @Test
    void aRefusedSubjectCarriesTheRuleItBroke() {
        NatsException e = assertThrows(NatsException.class, () -> Nats.checkPublishSubject("a..b"));
        assertEquals("InvalidSubject", e.kind());
        assertEquals(NatsException.Code.INVALID_SUBJECT, e.code());
        assertNotEquals("", e.getMessage());
        assertNotNull(e.condition(), "the library names the rule");
    }

    @Test
    void theAbiCodeThatIsACallersMistakeIsInvalidArgument() {
        // A string with an interior NUL never reaches C intact: the glue
        // refuses it (the public methods refuse it before, naming the
        // argument).
        assertEquals("InvalidArgument",
                assertThrows(NatsException.class, () -> Native.subjectMatches("a\0b", "a")).kind());
        assertThrows(IllegalArgumentException.class, () -> Nats.matches("a\0b", "a"));
    }

    @Test
    void theAbiCodesRecordNothingAndAreNotConfusedWithAnEarlierFailure() {
        // An earlier failure of this thread leaves a record; a status of the
        // ABI's own codes must not read it.
        NatsException earlier = assertThrows(NatsException.class, () -> Nats.checkPublishSubject("a..b"));
        assertNotNull(earlier.condition());
        long[] unset = new long[23];
        Arrays.fill(unset, -1);
        NatsException e = assertThrows(NatsException.class,
                () -> Native.connectionOptionsNew(unset, null, null, null, 99, null, null, false));
        assertEquals("InvalidArgument", e.kind());
        assertEquals(Nats.strerror((int) c("EINVAL")), e.getMessage());
        assertNull(e.condition());
    }
}
