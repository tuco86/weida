package net.doodleshnookie.weida.http;

import static net.doodleshnookie.weida.http.Apps.bytes;
import static net.doodleshnookie.weida.http.Apps.text;
import static net.doodleshnookie.weida.testing.Waits.UNIT;
import static net.doodleshnookie.weida.testing.Waits.WAIT;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.concurrent.CompletableFuture;
import net.doodleshnookie.weida.testing.Waits;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/**
 * Scripted peers: what the package's own server would never send, read by
 * its client, and what its own client would never send, read by its server.
 * The Python package's tests/integration/test_peer.py.
 */
@Tag("io")
class PeerTest {
    static Context context;

    @BeforeAll
    static void open() {
        context = new Context(2);
    }

    @AfterAll
    static void close() {
        context.close();
    }

    /** A response and its body under the cap {@code read}, of one request to a peer that answers with {@code parts}. */
    static final class Fetched {
        final Response response;
        final byte[] body;

        Fetched(Response response, byte[] body) {
            this.response = response;
            this.body = body;
        }
    }

    static Fetched fetch(ClientOptions options, String... parts) throws Exception {
        try (Peer peer = Peer.start(parts); Client client = new Client(options, context)) {
            Response response = client.request("GET", peer.url, WAIT, UNIT);
            return new Fetched(response, response.read(100, WAIT, UNIT));
        }
    }

    static Fetched fetch(String... parts) throws Exception {
        return fetch(null, parts);
    }

    // ---- our client reads what it would never send ----

    @Test
    void aChunkedBodyWithTrailers() throws Exception {
        Fetched got = fetch("HTTP/1.1 200 OK\r\ntransfer-encoding: chunked\r\ntrailer: x-end\r\n\r\n"
                + "3\r\nabc\r\n2\r\nde\r\n0\r\nx-end: done\r\n\r\n");
        assertEquals(200, got.response.status());
        assertEquals(Version.HTTP_1_1, got.response.version());
        assertEquals("abcde", text(got.body));
        assertEquals(OptionalLong.empty(), got.response.contentLength());
        assertEquals(Fields.of("x-end", "done"), got.response.trailers());
    }

    @Test
    void aChunkedBodyArrivesAsTheChunksThePeerFramed() throws Exception {
        try (Peer peer = Peer.start("HTTP/1.1 200 OK\r\ntransfer-encoding: chunked\r\n\r\n", "3\r\nabc\r\n",
                "0\r\n\r\n"); Client client = new Client(null, context)) {
            Response response = client.request("GET", peer.url, WAIT, UNIT);
            List<String> chunks = new ArrayList<>();
            for (byte[] chunk : response) {
                chunks.add(text(chunk));
            }
            assertEquals(List.of("abc"), chunks);
            assertEquals(0, response.trailers().size(), "a chunked body that ends with no trailers has none");
        }
    }

    @Test
    void anHttp10BodyEndsWhereTheConnectionDoes() throws Exception {
        Fetched got = fetch("HTTP/1.0 200 OK\r\nx-a: 1\r\n\r\nhello");
        assertEquals(200, got.response.status());
        assertEquals("hello", text(got.body));
        assertEquals(Version.HTTP_1_1, got.response.version(), "the only HTTP/1 version a Version names");
    }

    @Test
    void interimResponsesAreSkipped() throws Exception {
        Fetched got = fetch("HTTP/1.1 100 Continue\r\n\r\nHTTP/1.1 200 OK\r\ncontent-length: 2\r\n\r\nok");
        assertEquals(200, got.response.status());
        assertEquals("ok", text(got.body));
    }

    @Test
    void aSwitchOfProtocolsIsRefused() {
        HttpException e = assertThrows(HttpException.class,
                () -> fetch("HTTP/1.1 101 Switching Protocols\r\nupgrade: websocket\r\n\r\n"));
        assertEquals("ProtocolError", e.kind());
    }

    @Test
    void repeatedFieldsArriveInOrder() throws Exception {
        Fetched got = fetch("HTTP/1.1 200 OK\r\nset-cookie: a=1\r\nx: y\r\nSet-Cookie: b=2\r\ncontent-length: 0\r\n\r\n");
        assertEquals(List.of("a=1", "b=2"), got.response.headers().getAll("set-cookie"));
        List<String> names = new ArrayList<>();
        for (Map.Entry<String, String> field : got.response.headers()) {
            names.add(field.getKey());
        }
        assertEquals(List.of("set-cookie", "x", "set-cookie", "content-length"), names);
    }

    @Test
    void aResponseThatIsNotHttpIsADecodeFailure() {
        HttpException e = assertThrows(HttpException.class, () -> fetch("this is not http\r\n\r\n"));
        assertTrue(List.of("DecodeError", "ProtocolError").contains(e.kind()), e.kind());
    }

    @Test
    void aConnectionThatDropsMidBodyFailsTheRead() {
        HttpException e = assertThrows(HttpException.class,
                () -> fetch("HTTP/1.1 200 OK\r\ncontent-length: 10\r\n\r\nabc"));
        assertNotEquals("TooLarge", e.kind());
    }

    @Test
    void aConnectionThatDropsBeforeTheHeadFailsTheRequest() {
        assertThrows(HttpException.class, () -> fetch(""));
    }

    @Test
    void aHeadPastTheLimitIsRefused() {
        ClientOptions options = ClientOptions.builder().limits(Limits.builder().maxHeadBytes(256).build()).build();
        HttpException e = assertThrows(HttpException.class,
                () -> fetch(options, "HTTP/1.1 200 OK\r\nx-big: " + "a".repeat(1000) + "\r\ncontent-length: 0\r\n\r\n"));
        assertTrue(List.of("TooLarge", "DecodeError").contains(e.kind()), e.kind());
    }

    @Test
    void aRequestIsSentAsTheWireExpectsIt() throws Exception {
        try (Peer peer = Peer.start("HTTP/1.1 204 No Content\r\n\r\n"); Client client = new Client(null, context)) {
            client.request("POST", peer.url + "x?y=1", Fields.of("X-Thing", "1", "x-thing", "2"), bytes("data"),
                    WAIT, UNIT).close();
            String head = peer.requests.get(0);
            assertTrue(head.startsWith("POST /x?y=1 HTTP/1.1\r\n"), head);
            assertEquals("127.0.0.1:" + peer.port, Peer.header(head, "host"));
            assertEquals("4", Peer.header(head, "content-length"));
            assertEquals(2, head.split("x-thing:", -1).length - 1, head);
        }
    }

    // ---- our server reads what its client would never send ----

    interface Raw {
        void run(int port) throws Exception;
    }

    /** A test against the application on a plain server, read by a raw client. */
    static void raw(ServerOptions options, Raw body) throws Exception {
        try (Apps.Running running = Apps.start(options, context)) {
            body.run(running.address.port());
        }
    }

    @Test
    void aPlainRequest() throws Exception {
        raw(null, port -> {
            String answer = Peer.rawExchange(port, "GET /three HTTP/1.1\r\nhost: x\r\nconnection: close\r\n\r\n");
            assertTrue(answer.startsWith("HTTP/1.1 200 OK\r\n"), answer);
            assertEquals("3", Peer.header(answer, "content-length"));
            assertNotNull(Peer.header(answer, "date"));
            assertTrue(answer.endsWith("\r\n\r\nabc"), answer);
        });
    }

    @Test
    void http10IsAnsweredAndClosed() throws Exception {
        raw(null, port -> {
            String answer = Peer.rawExchange(port, "GET /three HTTP/1.0\r\n\r\n");
            assertTrue(answer.startsWith("HTTP/1.1 200"), answer);
            assertTrue(answer.endsWith("abc"), answer);
        });
    }

    @Test
    void pipelinedRequestsAreAnsweredInOrder() throws Exception {
        raw(null, port -> {
            String answer = Peer.rawExchange(port,
                    "GET /three HTTP/1.1\r\nhost: x\r\n\r\nGET /nowhere HTTP/1.1\r\nhost: x\r\nconnection: close\r\n\r\n");
            int ok = answer.indexOf("HTTP/1.1 200");
            int missing = answer.indexOf("HTTP/1.1 404");
            assertTrue(ok >= 0 && ok < missing, answer);
        });
    }

    @Test
    void aMalformedRequestIsRefusedAndNeverReachesTheApplication() throws Exception {
        raw(null, port -> {
            String answer = Peer.rawExchange(port, "NOT A REQUEST\r\n\r\n");
            assertTrue(answer.isEmpty() || answer.startsWith("HTTP/1.1 400") || answer.startsWith("HTTP/1.1 505"),
                    answer);
        });
    }

    @Test
    void aTransferCodingOtherThanChunkedIsRefused() throws Exception {
        raw(null, port -> {
            String answer = Peer.rawExchange(port,
                    "POST /echo HTTP/1.1\r\nhost: x\r\ntransfer-encoding: gzip\r\nconnection: close\r\n\r\n");
            assertTrue(answer.isEmpty() || answer.startsWith("HTTP/1.1 501") || answer.startsWith("HTTP/1.1 400"),
                    answer);
        });
    }

    @Test
    void aRequestHeadPastTheLimitNeverReachesTheApplication() throws Exception {
        ServerOptions options = ServerOptions.builder().limits(Limits.builder().maxHeadBytes(512).build()).build();
        raw(options, port -> {
            String answer = Peer.rawExchange(port,
                    "GET /three HTTP/1.1\r\nhost: x\r\nx-big: " + "a".repeat(2000) + "\r\n\r\n");
            assertTrue(!answer.contains("200 OK"), answer);
        });
    }

    @Test
    void theRequestHeadIsWhatTheClientWrote() throws Exception {
        try (Server server = new Server(null, context)) {
            Address address = server.bindTcp("127.0.0.1:0", WAIT, UNIT);
            CompletableFuture<List<Object>> seen = server.acceptAsync().thenApply(exchange -> {
                try (Exchange e = exchange) {
                    List<Object> head = List.of(e.method(), e.path(), e.authority(), e.headers().getAll("x-a"),
                            e.scheme());
                    e.respond(200, WAIT, UNIT);
                    return head;
                } catch (InterruptedException interrupted) {
                    throw new IllegalStateException(interrupted);
                }
            });
            Peer.rawExchange(address.port(),
                    "PROPFIND /a/b?c=d HTTP/1.1\r\nHost: example.test:81\r\nX-A: 1\r\nx-a: 2\r\nconnection: close\r\n\r\n");
            assertEquals(List.of("PROPFIND", "/a/b?c=d", "example.test:81", List.of("1", "2"), "http"),
                    Waits.within("the head the server saw", seen));
            server.shutdown(WAIT, UNIT);
        }
    }
}
