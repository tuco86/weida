package net.doodleshnookie.weida.nng;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import net.doodleshnookie.weida.core.NativeException;
import org.junit.jupiter.api.Test;

/**
 * NNG's errno vocabulary as the kinds of one exception class: the family,
 * the mapping from what the library recorded, and what every failure
 * carries. The Python package's tests/unit/test_errors.py, where a class
 * there is a {@link NngException#kind()} here (docs/libraries/nng-jvm.md
 * section 3). No socket does I/O.
 */
class ErrorsTest {
    /** The 23 names of NNG's errno the Python package has a class for each. */
    static final List<String> NNG = Arrays.asList("ESTATE", "ETIMEDOUT", "ECLOSED", "EMSGSIZE", "ECONNREFUSED",
            "ECONNABORTED", "ECONNRESET", "EUNREACHABLE", "EADDRINUSE", "EADDRINVAL", "ENOTSUP", "EINVAL", "EAGAIN",
            "EPROTO", "EPEERAUTH", "EPERM", "ENOENT", "EREADONLY", "EWRITEONLY", "ECANCELED", "EINTR", "ENOFILES",
            "ESYSERR");

    /** What the C ABI adds: its own codes that have no NNG name. */
    static final List<String> ABI = Arrays.asList("InvalidArgument", "Closed", "Panic");

    /** Every status code of the header (WEIDA_NNG_E*), by name. */
    static List<Map.Entry<String, Long>> status() {
        List<Map.Entry<String, Long>> out = new ArrayList<>();
        for (Map.Entry<String, Long> constant : Nng.CONSTANTS.entrySet()) {
            if (constant.getKey().matches("WEIDA_NNG_E[A-Z_]+")) {
                out.add(constant);
            }
        }
        return out;
    }

    static NngException error(long code) {
        return NngException.of((int) code);
    }

    static long c(String name) {
        return Nng.constant("WEIDA_NNG_" + name);
    }

    @Test
    void theFamilyIsThe23KindsAndTheAbiCodes() {
        // The Python package derives its table from the header's constants
        // and fails its import on a constant with no class; here every
        // constant of the header is held to a code and a kind that is not
        // the base.
        Set<String> kinds = new TreeSet<>();
        for (Map.Entry<String, Long> constant : status()) {
            NngException e = error(constant.getValue());
            assertNotNull(e.code(), constant.getKey() + " has no code");
            assertEquals(constant.getKey(), e.code().constantName());
            assertNotEquals("NngError", e.kind(), constant.getKey());
            kinds.add(e.kind());
        }
        Set<String> expected = new TreeSet<>(NNG);
        expected.addAll(ABI);
        assertEquals(expected, kinds);
        assertEquals(23, NNG.size());
        assertEquals(23 + 5, status().size(), "the library's 23 codes and the ABI's five");
        assertEquals(status().size(), NngException.Code.values().length, "one Code per constant");
    }

    @Test
    void everyCodeIsTheHeadersConstantByNameAndValue() {
        for (NngException.Code code : NngException.Code.values()) {
            assertEquals(code.errno(), Nng.constant(code.constantName()), code.toString());
            assertEquals(code, NngException.Code.of(code.errno()));
        }
    }

    @Test
    void anExceptionCarriesItsCodeKindMessageAndCondition() {
        NngException raised = new NngException((int) c("ESTATE"), "no request is outstanding", null);
        assertInstanceOf(NativeException.class, raised, "the base every weida package's exception shares");
        assertInstanceOf(RuntimeException.class, raised);
        assertEquals("ESTATE", raised.kind());
        assertEquals(NngException.Code.STATE, raised.code());
        assertEquals(c("ESTATE"), raised.errno());
        assertEquals("no request is outstanding", raised.getMessage());
        assertNull(raised.condition());
    }

    @Test
    void theAbiCodeThatIsACallersMistakeIsInvalidArgument() {
        assertEquals("InvalidArgument", error(c("EINVAL")).kind());
        assertEquals(NngException.Code.INVAL, error(c("EINVAL")).code());
    }

    @Test
    void theFourNamesThatReadLikeAnAbiCodeAreTheNngNames() {
        assertEquals("ECLOSED", error(c("EOBJECT_CLOSED")).kind());
        assertEquals("EINVAL", error(c("EINVALID_VALUE")).kind());
        assertEquals("EAGAIN", error(c("EWOULD_BLOCK")).kind());
        assertEquals("EINTR", error(c("EINTERRUPTED")).kind());
    }

    @Test
    void theAbisOwnCodesAreNotThoseFour() {
        assertEquals("Closed", error(c("ECLOSED")).kind());
        assertEquals("InvalidArgument", error(c("EINVAL")).kind());
        assertEquals("Panic", error(c("EPANIC")).kind());
        assertEquals("EINTR", error(c("EINTR")).kind());
        // The codes keep them apart where the kinds agree.
        assertEquals(NngException.Code.INTR, error(c("EINTR")).code());
        assertEquals(NngException.Code.INTERRUPTED, error(c("EINTERRUPTED")).code());
    }

    @Test
    void aCallersOwnWaitGivingUpIsATimeout() {
        // The ABI's EAGAIN is not the library's ETIMEDOUT (a bound the
        // library kept ran out) but means the same to the caller of a
        // receive with a deadline.
        assertEquals("ETIMEDOUT", error(c("EAGAIN")).kind());
        // What a blocking call throws when its timeout passes (Wait.get).
        assertEquals("ETIMEDOUT", ((NngException) Native.LIBRARY.error(NativeException.EAGAIN)).kind());
    }

    @Test
    void everyVariantOfTheLibraryHasItsOwnKind() {
        Set<String> kinds = new HashSet<>();
        for (int code = 1; code <= 23; code++) {
            kinds.add(error(code).kind());
        }
        assertEquals(23, kinds.size());
        assertFalse(kinds.contains("NngError"));
    }

    @Test
    void aCodeThisPackageDoesNotKnowIsTheBaseAndSaysSo() {
        NngException failed = new NngException(4242, "from a newer library", null);
        assertEquals("NngError", failed.kind());
        assertNull(failed.code());
        assertEquals(4242, failed.errno());
        assertEquals("from a newer library", failed.getMessage());
    }

    @Test
    void theLibrarysMessageLosesItsConditionPrefix() {
        NngException failed = new NngException((int) c("ESTATE"), "NNG_ESTATE: no request is outstanding",
                "NNG_ESTATE");
        assertEquals("ESTATE", failed.kind());
        assertEquals("no request is outstanding", failed.getMessage());
        assertEquals("NNG_ESTATE", failed.condition());
    }

    @Test
    void nothingIsStrippedThatIsNotThePrefix() {
        NngException failed = new NngException((int) c("EINVALID_VALUE"), "max_ttl is zero", "NNG_EINVAL");
        assertEquals("max_ttl is zero", failed.getMessage());
    }

    @Test
    void aReceiveThatWouldBlockIsNngsEagain() {
        try (Context context = Io.context(); PullSocket puller = new PullSocket(context)) {
            NngException failed = Io.fails("EAGAIN", puller::recvNowait);
            assertNotEquals("ETIMEDOUT", failed.kind());
            assertEquals("NNG_EAGAIN", failed.condition());
            assertEquals(NngException.Code.WOULD_BLOCK, failed.code());
        }
    }

    @Test
    void everyStatusCodeCarriesItsR9NameAndDescription() {
        for (Map.Entry<String, Long> constant : status()) {
            NngException e = error(constant.getValue());
            assertEquals(constant.getKey(), e.code().constantName());
            assertEquals(constant.getValue().intValue(), e.errno());
            assertEquals(Nng.strerror(constant.getValue().intValue()), e.getMessage());
            assertEquals(Nng.strerror(-constant.getValue().intValue()), e.getMessage(), "either sign");
        }
        assertEquals("unknown error", Nng.strerror(9999));
    }

    @Test
    void aRefusedTransportCarriesTheReasonAndItsNngName() throws Exception {
        // Refused where the URL is parsed: nothing reaches the network.
        try (Context context = Io.context(); PullSocket socket = new PullSocket(context)) {
            NngException failed = assertInstanceOf(NngException.class, Io.fails("ENOTSUP",
                    () -> Io.await("the refused listen", socket.listenAsync("ws://127.0.0.1:1"))));
            assertNotNull(failed.condition());
            assertTrue(failed.condition().startsWith("NNG_E"), failed.condition());
            assertFalse(failed.getMessage().startsWith(failed.condition()), failed.getMessage());
            assertFalse(failed.getMessage().isEmpty());
        }
    }

    @Test
    void theAbiCodesRecordNothingAndAreNotConfusedWithAnEarlierFailure() {
        // An earlier failure of this thread leaves a record; the ABI's own
        // codes must not read it. The refusal below is recorded on this
        // thread: the option builder's own call.
        Io.fails("EINVAL", () -> SocketOptions.builder().maxTtl(0).build());
        NngException failed = error(c("EAGAIN"));
        assertEquals("ETIMEDOUT", failed.kind());
        assertFalse(failed.getMessage().contains("max_ttl"), failed.getMessage());
        assertNull(failed.condition());
    }
}
