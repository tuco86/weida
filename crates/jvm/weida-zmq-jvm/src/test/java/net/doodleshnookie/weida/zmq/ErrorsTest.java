package net.doodleshnookie.weida.zmq;

import static net.doodleshnookie.weida.testing.Waits.UNIT;
import static net.doodleshnookie.weida.testing.Waits.WAIT;
import static net.doodleshnookie.weida.zmq.Messages.failure;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import net.doodleshnookie.weida.core.NativeException;
import org.junit.jupiter.api.Test;

/**
 * libzmq's errno vocabulary as the kinds of one exception class: the
 * family, the mapping from what the library recorded, and the fields every
 * failure carries. The Python package's tests/unit/test_errors.py, where a
 * class there is a {@link ZmqException#kind()} here
 * (docs/libraries/zmq-jvm.md section 3).
 */
class ErrorsTest {
    static final List<String> ERRNO = List.of("EAGAIN", "EFSM", "ETERM", "EHOSTUNREACH", "EMFILE", "EINVAL",
            "EPROTONOSUPPORT", "ENOCOMPATPROTO", "EACCES", "EADDRINUSE", "EADDRNOTAVAIL", "ENOTSOCK", "EINTR",
            "EMTHREAD", "EMSGSIZE", "ENOTSUP", "ETIMEDOUT", "ENOENT", "EIO");

    /** What the C ABI adds to the family: its own codes. */
    static final Map<String, String> ABI = Map.of("EINVAL", "InvalidArgument", "ECLOSED", "Closed", "EPANIC",
            "Panic", "EINTR", "Interrupted");

    /** The status codes (WEIDA_ZMQ_E*), not the events. */
    static Map<String, Integer> status() {
        Map<String, Integer> codes = new LinkedHashMap<>();
        for (Map.Entry<String, Long> constant : Zmq.CONSTANTS.entrySet()) {
            if (constant.getKey().matches("WEIDA_ZMQ_E(?!VENT)[A-Z_]+")) {
                codes.put(constant.getKey(), constant.getValue().intValue());
            }
        }
        return codes;
    }

    @Test
    void theFamilyIsTheNineteenErrnosAndTheAbiCodes() {
        Set<String> kinds = new HashSet<>();
        for (int code : status().values()) {
            kinds.add(new ZmqException(code, "why", null).kind());
        }
        Set<String> expected = new HashSet<>(ERRNO);
        expected.addAll(ABI.values());
        assertEquals(expected, kinds);
        assertEquals(18 + 5, status().size(), "the library's 18 codes and the ABI's five");
        assertEquals(status().size(), ZmqException.Code.values().length);
    }

    @Test
    void everyErrnoIsAKindNamedForIt() {
        for (Map.Entry<String, Integer> entry : status().entrySet()) {
            String suffix = entry.getKey().substring("WEIDA_ZMQ_".length());
            int code = entry.getValue();
            if (code >= ZmqException.Code.EAGAIN.errno() && !suffix.equals("EAGAIN")) {
                continue;
            }
            String kind = suffix.equals("EINVALID_VALUE") ? "EINVAL" : suffix.equals("EINTERRUPTED") ? "EINTR" : suffix;
            ZmqException e = new ZmqException(code, "why", kind);
            assertInstanceOf(NativeException.class, e);
            assertEquals(kind, e.kind(), entry.getKey());
            assertEquals(entry.getKey(), e.code().constantName());
            assertEquals(code, e.errno());
            assertEquals(kind, e.zmqErrno());
            assertTrue(ERRNO.contains(kind), kind);
        }
    }

    @Test
    void aFailureCarriesItsKindItsRecordAndItsWords() {
        ZmqException e = new ZmqException(ZmqException.Code.EFSM.errno(), "EFSM: a REQ socket must receive", "EFSM");
        assertEquals("EFSM", e.kind());
        assertEquals(ZmqException.Code.EFSM, e.code());
        assertEquals("a REQ socket must receive", e.getMessage(), "the errno name is the kind's, not the words'");
        assertEquals("EFSM", e.zmqErrno());
        assertFalse(e.expired());
    }

    @Test
    void theLibrarysNamesThatTheAbiRenamedMapBack() {
        assertEquals("EINVAL", ZmqException.of(ZmqException.Code.EINVALID_VALUE.errno()).kind());
        assertEquals("EINTR", ZmqException.of(ZmqException.Code.EINTERRUPTED.errno()).kind());
        for (Map.Entry<String, String> abi : ABI.entrySet()) {
            int code = (int) Zmq.constant("WEIDA_ZMQ_" + abi.getKey());
            assertEquals(abi.getValue(), ZmqException.of(code).kind(), abi.getKey());
        }
    }

    @Test
    void aCallersOwnWaitGivingUpIsAnEagainThatSaysSo() {
        ZmqException waited = new ZmqException(ZmqException.Code.EAGAIN.errno(), "the call's timeout ran out", null);
        assertEquals("EAGAIN", waited.kind());
        assertTrue(waited.expired());
        ZmqException library = new ZmqException(ZmqException.Code.EAGAIN.errno(), "ZMQ_RCVTIMEO ran out", "EAGAIN");
        assertEquals("EAGAIN", library.kind());
        assertFalse(library.expired());
    }

    @Test
    void aCodeThisPackageDoesNotKnowIsTheBaseAndSaysSo() {
        ZmqException e = new ZmqException(4242, "from a newer library", null);
        assertEquals("ZmqError", e.kind());
        assertNull(e.code());
        assertEquals(4242, e.errno());
        assertEquals("from a newer library", e.getMessage());
    }

    @Test
    void everyStatusCodeHasADescriptionEitherSign() {
        for (Map.Entry<String, Integer> entry : status().entrySet()) {
            String text = Zmq.strerror(entry.getValue());
            assertNotEquals("unknown error", text, entry.getKey());
            assertEquals(text, Zmq.strerror(-entry.getValue()), entry.getKey());
        }
        assertEquals("unknown error", Zmq.strerror(4242));
    }

    @Test
    void aMalformedEndpointIsTheLibrarysEinvalWithItsWords() throws Exception {
        try (Context context = new Context(); DealerSocket socket = new DealerSocket(context)) {
            ZmqException e = failure("EINVAL", () -> socket.connect("tcp://", WAIT, UNIT));
            assertEquals(ZmqException.Code.EINVALID_VALUE, e.code());
            assertEquals("EINVAL", e.zmqErrno());
            assertFalse(e.getMessage().isEmpty());
            assertFalse(e.getMessage().startsWith("EINVAL: "), "the errno name is the kind's, not the words'");
            failure("EPROTONOSUPPORT", () -> socket.connect("udp://127.0.0.1:5555", WAIT, UNIT));
            failure("ENOENT", () -> socket.unbind("inproc://never-bound", WAIT, UNIT));
        }
    }

    @Test
    void theLibrarysEagainUnderRcvtimeoIsNotTheCallersOwn() {
        // ZMQ_RCVTIMEO running out is an answer; only a blocking call's own
        // timeout running out is the caller giving up (WaitsTest has that one).
        try (Context context = new Context(); SocketOptions options = new SocketOptions()) {
            options.set("ZMQ_RCVTIMEO", 0, TimeUnit.MILLISECONDS);
            try (PullSocket bounded = new PullSocket(context, options); PullSocket plain = new PullSocket(context)) {
                for (PullSocket sink : List.of(bounded, plain)) {
                    ZmqException e = failure("EAGAIN", sink::recvNowait);
                    assertFalse(e.expired());
                    assertEquals("EAGAIN", e.zmqErrno());
                }
            }
        }
    }
}
