package net.doodleshnookie.weida.http;

import static net.doodleshnookie.weida.http.Apps.bytes;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.concurrent.CompletableFuture;
import net.doodleshnookie.weida.testing.Waits;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * What the library refuses before a request reaches a connection, and what
 * the arguments refuse before the library sees them. Nothing here connects
 * or listens. The Python package's tests/unit/test_requests.py.
 */
class RequestsTest {
    static final String URL = "http://127.0.0.1:9/";
    static Context context;
    static Client client;

    @BeforeAll
    static void open() {
        context = new Context(1);
        client = new Client(null, context);
    }

    @AfterAll
    static void close() {
        client.close();
        context.close();
    }

    /** The {@link HttpException} {@code future} fails with. */
    static HttpException failure(CompletableFuture<?> future) {
        return assertThrows(HttpException.class, () -> Waits.within("the refused request", future));
    }

    // ---- what the library refuses ----

    @Test
    void aMethodThatIsNotAToken() {
        assertEquals("EncodeError", failure(client.requestAsync("GE T", URL)).kind());
    }

    @Test
    void aUrlTheClientCannotRequest() {
        for (String url : new String[] {"ftp://127.0.0.1/", "127.0.0.1/", "http://user:pw@127.0.0.1/"}) {
            assertEquals("InvalidUrl", failure(client.requestAsync("GET", url)).kind(), url);
        }
    }

    @Test
    void connectIsAMethodAndIsRefusedNamingTheFeature() {
        HttpException e = failure(client.requestAsync(Method.CONNECT, URL));
        assertEquals("Unsupported", e.kind());
        assertEquals("CONNECT", e.condition());
    }

    @Test
    void httpsNeedsTlsTermsOnTheOptions() {
        assertEquals("Configuration", failure(client.requestAsync("GET", "https://127.0.0.1:1/")).kind());
    }

    @Test
    void aConnectionSpecificFieldIsRefused() {
        assertEquals("Configuration",
                failure(client.requestAsync("GET", URL, Fields.of("connection", "close"), null)).kind());
    }

    @Test
    void theClientServesOnAfterRefusals() {
        for (int i = 0; i < 2; i++) {
            assertEquals("InvalidUrl", failure(client.requestAsync("GET", "ftp://x/")).kind());
        }
        assertEquals("Unsupported", failure(client.requestAsync(Method.CONNECT, URL)).kind());
    }

    @Test
    void aRefusedOpenIsRefusedAsARequestIs() {
        assertEquals("InvalidUrl", failure(client.openAsync("PUT", "ftp://x/")).kind());
        assertEquals("EncodeError", failure(client.openAsync("P T", URL)).kind());
    }

    // ---- what the arguments refuse ----

    @Test
    void aMissingArgumentIsANullPointerBeforeAnythingStarts() {
        assertThrows(NullPointerException.class, () -> client.requestAsync(null, URL));
        assertThrows(NullPointerException.class, () -> client.requestAsync("GET", (String) null));
        assertThrows(NullPointerException.class, () -> client.requestAsync("GET", (Url) null, null, null));
        assertThrows(NullPointerException.class, () -> client.openAsync("GET", (String) null));
    }

    @Test
    void aNulCharacterIsRefusedBeforeAnythingStarts() {
        assertThrows(IllegalArgumentException.class, () -> client.requestAsync("GE\0T", URL));
        assertThrows(IllegalArgumentException.class, () -> client.requestAsync("GET", URL + "\0"));
    }

    @Test
    void headersAreFieldsOrNoneAndAUrlIsTextOrAUrl() {
        // Each of these reaches the library, which refuses the CONNECT.
        for (Fields headers : new Fields[] {Fields.of("a", "1"), Fields.of("a", "1", "a", "2"), null}) {
            assertEquals("Unsupported", failure(client.requestAsync("CONNECT", URL, headers, bytes("x"))).kind());
            assertEquals("Unsupported",
                    failure(client.requestAsync("CONNECT", new Url(URL), headers, null)).kind());
        }
    }

    @Test
    void aClientTakesOptionsOrNull() {
        new Client(null, context).close();
        new Client(ClientOptions.builder().build(), context).close();
    }

    // ---- a server nobody bound yet ----

    @Test
    void anAddressThatIsNotIpAndPort() {
        try (Server server = new Server(null, context)) {
            for (String address : new String[] {"localhost:80", "127.0.0.1", ""}) {
                HttpException e = assertThrows(HttpException.class,
                        () -> Waits.within("the refused bind", server.bindTcpAsync(address)), address);
                assertEquals("InvalidArgument", e.kind(), address);
            }
        }
    }

    @Test
    void anAddressIsTextOrAnAddress() {
        try (Server server = new Server(null, context)) {
            assertThrows(NullPointerException.class, () -> server.bindTcpAsync((String) null));
            assertThrows(NullPointerException.class, () -> server.bindTcpAsync((Address) null));
            assertThrows(IllegalArgumentException.class, () -> server.bindTcpAsync("127.0.0.1:0\0"));
        }
    }

    @Test
    void tlsTermsAreRequiredForTlsAndQuic() {
        try (Server server = new Server(null, context)) {
            assertThrows(NullPointerException.class, () -> server.bindTlsAsync("127.0.0.1:0", null));
            assertThrows(NullPointerException.class, () -> server.bindQuicAsync("127.0.0.1:0", null));
        }
    }

    @Test
    void aCancelledAcceptLosesNothing() {
        // The take stays in flight in the library: cancelling the wait for
        // it twice leaves the server as it was.
        try (Server server = new Server(null, context)) {
            for (int i = 0; i < 2; i++) {
                CompletableFuture<Exchange> accepting = server.acceptAsync();
                assertFalse(accepting.isDone(), "nobody bound the server: nothing can arrive");
                assertTrue(accepting.cancel(false));
            }
        }
    }

    @Test
    void anAcceptWithNoTimeToWaitTimesOutAndLosesNothing() throws Exception {
        // java.util.concurrent's convention: a timeout of zero takes what is
        // there and does not wait, and a negative one is zero; the take stays
        // in flight.
        try (Server server = new Server(null, context)) {
            for (long timeout : new long[] {0, 0, -1}) {
                HttpException e = assertThrows(HttpException.class,
                        () -> server.accept(timeout, java.util.concurrent.TimeUnit.MILLISECONDS));
                assertEquals("Timeout", e.kind());
                assertEquals(HttpException.Code.AGAIN, e.code());
            }
        }
    }
}
