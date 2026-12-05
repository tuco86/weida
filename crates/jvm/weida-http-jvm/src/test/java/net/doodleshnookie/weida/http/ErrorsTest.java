package net.doodleshnookie.weida.http;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.OptionalInt;
import java.util.OptionalLong;
import java.util.Set;
import java.util.TreeSet;
import net.doodleshnookie.weida.core.NativeException;
import net.doodleshnookie.weida.testing.Waits;
import org.junit.jupiter.api.Test;

/**
 * The 14 variants of the Rust {@code Error} as the kinds of one exception
 * class: the family, the mapping from what the library recorded, and the
 * fields every exception carries. The Python package's
 * tests/unit/test_errors.py, where a class there is a {@code kind()} here
 * (docs/libraries/http-jvm.md section 7).
 */
class ErrorsTest {
    /** The Rust {@code Error} variants by the kind that carries each, in the library's code order (codes 1 to 14). */
    static final List<String> VARIANTS = List.of("Io", "Runtime", "DecodeError", "EncodeError", "Tls", "Timeout",
            "ProtocolError", "Reset", "GoingAway", "ConnectionClosed", "TooLarge", "Unsupported", "Configuration",
            "InvalidUrl");

    /** What the C ABI adds: its own codes (R9). */
    static final List<String> ABI = List.of("InvalidArgument", "Closed", "Panic", "Interrupted");

    /** Every {@code WEIDA_HTTP_E*} constant of the header. */
    static List<Map.Entry<String, Long>> statusCodes() {
        List<Map.Entry<String, Long>> codes = new ArrayList<>();
        for (Map.Entry<String, Long> constant : Http.CONSTANTS.entrySet()) {
            if (constant.getKey().matches("WEIDA_HTTP_E[A-Z_]+")) {
                codes.add(constant);
            }
        }
        return codes;
    }

    /** The exception the library would report for {@code code} with these record values (Python's {@code _errors.build}). */
    static HttpException build(long code, String message, String condition, int osCode, int reason, long max) {
        return new HttpException((int) code, message, condition, osCode, reason, max);
    }

    static HttpException build(long code) {
        return build(code, "why", null, 0, -1, -1);
    }

    static long c(String name) {
        return Http.constant("WEIDA_HTTP_" + name);
    }

    @Test
    void theFamilyIsThe14VariantsAndTheAbiCodes() {
        Set<String> kinds = new TreeSet<>();
        for (Map.Entry<String, Long> constant : statusCodes()) {
            kinds.add(build(constant.getValue()).kind());
        }
        Set<String> expected = new TreeSet<>(VARIANTS);
        expected.addAll(ABI);
        assertEquals(expected, kinds);
    }

    @Test
    void everyKindCarriesItsNameAndNothingItDoesNotHave() {
        for (Map.Entry<String, Long> constant : statusCodes()) {
            HttpException e = build(constant.getValue());
            assertInstanceOf(NativeException.class, e, "the base every weida package's exception shares");
            assertInstanceOf(RuntimeException.class, e);
            assertEquals(constant.getKey(), e.code().constantName());
            assertEquals(constant.getValue().intValue(), e.errno());
            assertEquals("why", e.getMessage());
            assertNull(e.condition());
            assertEquals(OptionalInt.empty(), e.osCode());
            assertEquals(OptionalInt.empty(), e.reasonCode());
            assertEquals(OptionalLong.empty(), e.max());
        }
    }

    @Test
    void everyCodeOfTheHeaderHasAKind() {
        // The check the Python package makes at import: a code the library
        // adds without a kind here fails this test instead of arriving as
        // the base.
        List<Integer> library = new ArrayList<>();
        for (Map.Entry<String, Long> constant : statusCodes()) {
            if (constant.getValue() < NativeException.EAGAIN) {
                library.add(constant.getValue().intValue());
            }
            assertNotEquals("HttpError", build(constant.getValue()).kind(), constant.getKey());
            assertEquals(constant.getValue().intValue(), HttpException.Code.of(constant.getValue().intValue()).errno());
        }
        library.sort(null);
        List<Integer> oneTo14 = new ArrayList<>();
        for (int i = 1; i <= 14; i++) {
            oneTo14.add(i);
        }
        assertEquals(oneTo14, library);
        assertEquals(statusCodes().size(), HttpException.Code.values().length);
    }

    @Test
    void aCodeIsItsKind() {
        String[][] table = {
            {"EIO", "Io"}, {"ERUNTIME", "Runtime"}, {"EDECODE", "DecodeError"}, {"EENCODE", "EncodeError"},
            {"ETLS", "Tls"}, {"ETIMEOUT", "Timeout"}, {"EPROTOCOL", "ProtocolError"}, {"ERESET", "Reset"},
            {"EGOING_AWAY", "GoingAway"}, {"ECONNECTION_CLOSED", "ConnectionClosed"}, {"ETOO_LARGE", "TooLarge"},
            {"EUNSUPPORTED", "Unsupported"}, {"ECONFIGURATION", "Configuration"}, {"EINVALID_URL", "InvalidUrl"},
            // The caller's own wait giving up is what Timeout means to a caller.
            {"EAGAIN", "Timeout"}, {"EINTR", "Interrupted"}, {"EINVAL", "InvalidArgument"}, {"ECLOSED", "Closed"},
            {"EPANIC", "Panic"},
        };
        for (String[] row : table) {
            assertEquals(row[1], build(c(row[0])).kind(), row[0]);
        }
    }

    @Test
    void aCodeTheHeaderDoesNotHaveIsTheBaseAndSaysSo() {
        HttpException e = build(77, "unheard of", null, 0, -1, -1);
        assertEquals("HttpError", e.kind());
        assertNull(e.code());
        assertEquals(77, e.errno());
        assertEquals("unheard of", e.getMessage());
    }

    @Test
    void anIoFailureKeepsTheOsErrorAndOnlyAnIoFailure() {
        HttpException e = build(c("EIO"), "refused", null, 111, -1, -1);
        assertEquals("Io", e.kind());
        assertEquals(OptionalInt.of(111), e.osCode());
        assertEquals(OptionalInt.empty(), build(c("ETIMEOUT"), "x", null, 111, -1, -1).osCode());
    }

    @Test
    void aResetKeepsTheCodeAndATooLargeTheCap() {
        HttpException reset = build(c("ERESET"), "reset", null, 0, 8, -1);
        assertEquals("Reset", reset.kind());
        assertEquals(OptionalInt.of(8), reset.reasonCode());
        HttpException large = build(c("ETOO_LARGE"), "too large", null, 0, -1, 4);
        assertEquals("TooLarge", large.kind());
        assertEquals(OptionalLong.of(4), large.max());
        assertEquals(OptionalLong.of(1L << 62), build(c("ETOO_LARGE"), "x", null, 0, -1, 1L << 62).max());
        HttpException io = build(c("EIO"), "x", null, 0, 8, 4);
        assertEquals(OptionalInt.empty(), io.reasonCode());
        assertEquals(OptionalLong.empty(), io.max());
    }

    @Test
    void theConditionIsKept() {
        assertEquals("the TCP connect", build(c("ETIMEOUT"), "slow", "the TCP connect", 0, -1, -1).condition());
    }

    @Test
    void everyStatusCodeIsAnHttpExceptionCarryingItsR9NameAndDescription() {
        for (Map.Entry<String, Long> constant : statusCodes()) {
            int value = constant.getValue().intValue();
            HttpException e = HttpException.of(value);
            assertEquals(constant.getKey(), e.code().constantName());
            assertEquals(value, e.errno());
            assertEquals(Http.strerror(value), e.getMessage());
            assertEquals(Http.strerror(-value), e.getMessage(), "either sign");
        }
        assertEquals("unknown error", Http.strerror(9999));
    }

    @Test
    void aUrlTheLibraryRefusesNamesTheRule() {
        HttpException e = assertThrows(HttpException.class, () -> new Url("ftp://example.test/"));
        assertEquals("InvalidUrl", e.kind());
        assertEquals(HttpException.Code.INVALID_URL, e.code());
        assertTrue(e.getMessage().contains("scheme"), e.getMessage());
    }

    @Test
    void anAbiCodeReadsNoRecord() {
        // An earlier failure of this thread must not leak into a code that
        // records nothing.
        assertThrows(HttpException.class, () -> new Url("ftp://example.test/"));
        HttpException e = HttpException.of(NativeException.ECLOSED);
        assertEquals("Closed", e.kind());
        assertFalse(e.getMessage().contains("ftp"), e.getMessage());
        assertNull(e.condition());
    }

    @Test
    void aStringWithANulCharacterIsRefusedNotTruncated() {
        IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> new Url("http://a\0b/"));
        assertTrue(e.getMessage().contains("NUL"), e.getMessage());
        assertThrows(IllegalArgumentException.class, () -> new Fields().add("a\0", "x"));
    }

    @Test
    void aClosedObjectIsClosed() {
        try (Context context = new Context(1)) {
            Client client = new Client(null, context);
            client.close();
            HttpException e = assertThrows(HttpException.class,
                    () -> Waits.within("the refused request", client.requestAsync("GET", "http://127.0.0.1:1/")));
            assertEquals("Closed", e.kind());
            assertEquals(HttpException.Code.CLOSED, e.code());
        }
    }
}
