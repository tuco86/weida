package net.doodleshnookie.weida.http;

import static net.doodleshnookie.weida.http.Apps.bytes;
import static net.doodleshnookie.weida.http.Apps.pattern;
import static net.doodleshnookie.weida.http.Apps.text;
import static net.doodleshnookie.weida.testing.Waits.UNIT;
import static net.doodleshnookie.weida.testing.Waits.WAIT;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import net.doodleshnookie.weida.testing.Waits;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/**
 * The package's own client against its own server on loopback, plain
 * HTTP/1.1. The Python package's tests/integration/test_asyncio.py and
 * test_sync.py: the same round trips, through the futures and through the
 * blocking twins.
 */
@Tag("io")
class ClientTest {
    @Test
    void aPlainRequestReadsBackItsHeadFieldsAndBody() throws Exception {
        try (Apps.Running running = Apps.start(); Client client = new Client()) {
            Response response = client.request("GET", running.base + "/three", Fields.of("x-extra", "1"), null, WAIT,
                    UNIT);
            assertEquals(Status.OK, response.status());
            assertEquals(Version.HTTP_1_1, response.version());
            Fields headers = response.headers();
            assertEquals("GET", headers.get("x-method"));
            assertEquals("/three", headers.get("x-path"));
            assertEquals("HTTP/1.1", headers.get("x-version"));
            assertEquals("http", headers.get("x-scheme"));
            assertEquals("3", headers.get("content-length"));
            assertTrue(headers.contains("date"));
            assertEquals(OptionalLong.of(3), response.contentLength());
            assertEquals("abc", text(response.read(1024, WAIT, UNIT)));
        }
    }

    @Test
    void aMegabytePostedIsEchoedAndARequestFieldComesBack() throws Exception {
        try (Apps.Running running = Apps.start(); Client client = new Client()) {
            byte[] sent = pattern(1 << 20);
            Response response = Waits.within("the echo",
                    client.requestAsync("POST", running.base + "/echo", Fields.of("x-in", "hello"), sent));
            assertEquals("hello", response.headers().get("x-out"));
            assertArrayEquals(sent, Waits.within("the body", response.readAsync(2 << 20)));
        }
    }

    @Test
    void aBodyIsAStreamOfChunksEndingWithTrailers() throws Exception {
        try (Apps.Running running = Apps.start(); Client client = new Client();
                Response response = client.request("GET", running.base + "/stream", WAIT, UNIT)) {
            assertEquals(OptionalLong.empty(), response.contentLength(), "a response with no length is chunked");
            assertNull(response.trailers(), "the body has not ended");
            StringBuilder seen = new StringBuilder();
            for (byte[] chunk : response) {
                assertTrue(chunk.length > 0);
                seen.append(text(chunk));
            }
            assertEquals("onetwothree", seen.toString());
            assertEquals(Fields.of("x-end", "done"), response.trailers());
            for (byte[] chunk : response) {
                throw new AssertionError("an ended body stays ended, not " + text(chunk));
            }
            assertNull(response.body().recv(WAIT, UNIT), "the end of the body, as recv says it");
        }
    }

    @Test
    void aBodyIsAnInputStreamToo() throws Exception {
        try (Apps.Running running = Apps.start(); Client client = new Client()) {
            Response response = client.request("GET", running.base + "/stream", WAIT, UNIT);
            ByteArrayOutputStream out = new ByteArrayOutputStream();
            try (InputStream in = response.body().inputStream()) {
                byte[] two = new byte[2];
                for (int n = in.read(two); n >= 0; n = in.read(two)) {
                    out.write(two, 0, n);
                }
                assertEquals(-1, in.read());
                assertEquals("done", response.trailers().get("x-end"));
            }
            assertEquals("onetwothree", text(out.toByteArray()));
            assertEquals("Closed", assertThrows(HttpException.class, () -> response.body().recv(WAIT, UNIT)).kind(),
                    "closing the stream closes the body");
        }
    }

    @Test
    void aStreamedUploadCarriesItsTrailersToTheServer() throws Exception {
        try (Apps.Running running = Apps.start(); Client client = new Client();
                OpenRequest request = client.open("PUT", running.base + "/trailers",
                        Fields.of("content-type", "application/octet-stream"), WAIT, UNIT)) {
            request.write(bytes("part one "), WAIT, UNIT);
            request.write(new byte[0], WAIT, UNIT);
            request.write(pattern(100_000), WAIT, UNIT);
            Response response = request.finish(Fields.of("x-in", "from the client"), WAIT, UNIT);
            assertEquals(200, response.status());
            assertEquals("from the client", text(response.read(100, WAIT, UNIT)));
        }
    }

    @Test
    void aStreamedUploadWithoutTrailers() throws Exception {
        try (Apps.Running running = Apps.start(); Client client = new Client()) {
            Response response;
            try (OpenRequest request = Waits.within("the open", client.openAsync("POST", running.base + "/echo"))) {
                Waits.within("the write", request.writeAsync(bytes("abc")));
                response = Waits.within("the response", request.finishAsync());
            }
            assertEquals("abc", text(response.read(100, WAIT, UNIT)));
        }
    }

    @Test
    void aBodyPastTheCapIsRefusedWithTheCapRecorded() throws Exception {
        try (Apps.Running running = Apps.start(); Client client = new Client()) {
            Response response = client.request("GET", running.base + "/stream", WAIT, UNIT);
            HttpException e = assertThrows(HttpException.class, () -> response.read(4, WAIT, UNIT));
            assertEquals("TooLarge", e.kind());
            assertEquals(OptionalLong.of(4), e.max());
        }
    }

    @Test
    void aDeclaredLengthPastTheCapIsRefusedBeforeAnythingIsRead() throws Exception {
        try (Apps.Running running = Apps.start(); Client client = new Client()) {
            Response response = client.request("POST", running.base + "/echo", null, pattern(1000), WAIT, UNIT);
            HttpException e = assertThrows(HttpException.class, () -> response.read(10, WAIT, UNIT));
            assertEquals("TooLarge", e.kind());
            assertEquals(OptionalLong.of(10), e.max());
        }
    }

    @Test
    void noCapIsAskedForByName() throws Exception {
        try (Apps.Running running = Apps.start(); Client client = new Client()) {
            Response response = client.request("POST", running.base + "/echo", null, pattern(5000), WAIT, UNIT);
            assertArrayEquals(pattern(5000), response.readAll(WAIT, UNIT));
            Response other = client.request("GET", running.base + "/three", WAIT, UNIT);
            assertThrows(IllegalArgumentException.class, () -> other.readAsync(-1));
        }
    }

    @Test
    void aReadAfterSomeChunksCollectsTheRestAndLosesNoByte() throws Exception {
        try (Apps.Running running = Apps.start(); Client client = new Client()) {
            Response response = client.request("POST", running.base + "/echo", null, pattern(300_000), WAIT, UNIT);
            byte[] first = response.body().recv(WAIT, UNIT);
            byte[] rest = response.read(1 << 20, WAIT, UNIT);
            byte[] whole = new byte[first.length + rest.length];
            System.arraycopy(first, 0, whole, 0, first.length);
            System.arraycopy(rest, 0, whole, first.length, rest.length);
            assertArrayEquals(pattern(300_000), whole);
        }
    }

    @Test
    void aCapCountsTheChunksAlreadyTaken() throws Exception {
        try (Apps.Running running = Apps.start(); Client client = new Client()) {
            Response response = client.request("POST", running.base + "/echo", null, pattern(300_000), WAIT, UNIT);
            byte[] taken = response.body().recv(WAIT, UNIT);
            assertEquals("TooLarge",
                    assertThrows(HttpException.class, () -> response.read(taken.length + 10, WAIT, UNIT)).kind());
        }
    }

    @Test
    void aStatusAndAMethodAreWhatThePeerWrote() throws Exception {
        try (Apps.Running running = Apps.start(); Client client = new Client()) {
            Response missing = client.request(Method.check("GET"), running.base + "/nowhere", WAIT, UNIT);
            assertEquals(Status.NOT_FOUND, missing.status());
            assertFalse(Status.isSuccess(missing.status()));
            assertEquals(0, missing.read(10, WAIT, UNIT).length);
            assertEquals(OptionalLong.of(0), missing.contentLength());
            Response head = client.request(Method.HEAD, new Url(running.base + "/three"), null, null, WAIT, UNIT);
            assertEquals(200, head.status());
            assertEquals("HEAD", head.headers().get("x-method"));
            assertEquals(0, head.read(10, WAIT, UNIT).length);
        }
    }

    @Test
    void anExchangeNobodyAnswersIsAnswered500() throws Exception {
        try (Apps.Running running = Apps.start(); Client client = new Client()) {
            assertEquals(Status.INTERNAL_SERVER_ERROR,
                    client.request("GET", running.base + "/forget", WAIT, UNIT).status());
        }
    }

    @Test
    void aStatusTheLibraryRefusesFailsTheRespondAndSpendsTheExchange() throws Exception {
        try (Apps.Running running = Apps.start(); Client client = new Client()) {
            assertEquals(500, client.request("GET", running.base + "/refuse", WAIT, UNIT).status());
            Waits.until("the handler to record the refusal", () -> running.app.refusal.getCount() == 0);
            assertEquals(1, running.app.refused.size());
            assertEquals("ProtocolError", running.app.refused.get(0).kind());
            assertEquals(404, client.request("GET", running.base + "/nowhere", WAIT, UNIT).status());
        }
    }

    @Test
    void anExchangeIsAnsweredOnce() throws Exception {
        // A server of our own, so that the handler is the test's.
        try (Server server = new Server(); Client client = new Client()) {
            Address where = server.bindTcp(new Address("127.0.0.1", 0), WAIT, UNIT);
            assertEquals("127.0.0.1", where.host());
            assertTrue(where.port() > 0);
            CompletableFuture<Response> request = client.requestAsync("GET", "http://127.0.0.1:" + where.port() + "/");
            try (Exchange exchange = server.accept(WAIT, UNIT)) {
                assertEquals(List.of("GET", "/", "http"), List.of(exchange.method(), exchange.path(), exchange.scheme()));
                assertEquals(Version.HTTP_1_1, exchange.version());
                assertTrue(exchange.peer().startsWith("127.0.0.1:"), exchange.peer());
                assertEquals("127.0.0.1:" + where.port(), exchange.authority());
                assertThrows(IllegalArgumentException.class, () -> exchange.respondAsync(65536),
                        "a status past 16 bits is refused before the responder is taken");
                exchange.respond(204, WAIT, UNIT);
                assertEquals("Closed", assertThrows(HttpException.class, () -> exchange.respond(200, WAIT, UNIT)).kind());
            }
            assertEquals(Status.NO_CONTENT, Waits.within("the response", request).status());
            server.shutdown(WAIT, UNIT);
        }
    }

    @Test
    void fiftyRequestsInFlightAtOnceAreEachAnswered() throws Exception {
        try (Apps.Running running = Apps.start(); Client client = new Client()) {
            List<CompletableFuture<byte[]>> echoed = new ArrayList<>();
            for (int n = 0; n < 50; n++) {
                echoed.add(client.requestAsync("POST", running.base + "/echo", null, pattern(1000 + n))
                        .thenCompose(response -> response.readAsync(1 << 20)));
            }
            for (int n = 0; n < 50; n++) {
                assertArrayEquals(pattern(1000 + n), Waits.within("echo " + n, echoed.get(n)));
            }
        }
    }

    @Test
    void aClientServesFromSeveralThreads() throws Exception {
        try (Apps.Running running = Apps.start(); Client client = new Client()) {
            Map<Integer, byte[]> results = new ConcurrentHashMap<>();
            List<Throwable> failures = new ArrayList<>();
            List<Thread> threads = new ArrayList<>();
            for (int n = 0; n < 8; n++) {
                int i = n;
                Thread thread = new Thread(() -> {
                    try {
                        Response response = client.request("POST", running.base + "/echo", null, pattern(1000 + i),
                                WAIT, UNIT);
                        results.put(i, response.read(1 << 20, WAIT, UNIT));
                    } catch (Throwable e) {
                        synchronized (failures) {
                            failures.add(e);
                        }
                    }
                });
                threads.add(thread);
                thread.start();
            }
            for (Thread thread : threads) {
                Waits.join("a request thread", thread);
            }
            assertEquals(List.of(), failures);
            for (int n = 0; n < 8; n++) {
                assertArrayEquals(pattern(1000 + n), results.get(n));
            }
        }
    }

    @Test
    void shuttingTheServerDownEndsTheIterationAndRefusesAccept() throws Exception {
        Apps.Running running = Apps.start();
        running.app.stop();
        HttpException e = assertThrows(HttpException.class, () -> running.server.accept(WAIT, UNIT));
        assertEquals("ConnectionClosed", e.kind());
        for (Exchange exchange : running.server) {
            throw new AssertionError("an exchange after the shutdown: " + exchange.path());
        }
        running.server.close();
        assertEquals(List.of(), running.app.errors);
    }

    @Test
    void aConnectToAPortNobodyListensOnFailsWithTheTransport() throws Exception {
        int port;
        try (ServerSocket probe = new ServerSocket(0, 1, InetAddress.getByName("127.0.0.1"))) {
            port = probe.getLocalPort();
        }
        try (Client client = new Client()) {
            HttpException e = assertThrows(HttpException.class,
                    () -> client.request("GET", "http://127.0.0.1:" + port + "/", WAIT, UNIT));
            assertEquals("Io", e.kind());
            assertTrue(e.osCode().isPresent(), "the OS error is carried");
        }
    }

    @Test
    void aClientIsUsableAfterAFailureAndAfterARefusal() throws Exception {
        try (Apps.Running running = Apps.start(); Client client = new Client()) {
            assertEquals("InvalidUrl",
                    assertThrows(HttpException.class, () -> client.request("GET", "ftp://x/", WAIT, UNIT)).kind());
            assertEquals("Unsupported", assertThrows(HttpException.class,
                    () -> client.request("CONNECT", running.base, WAIT, UNIT)).kind());
            assertEquals(200, client.request("GET", running.base + "/three", WAIT, UNIT).status());
        }
    }

    @Test
    void socketsAreReusedBetweenRequestsAndReleasedWithTheResponse() throws Exception {
        try (Apps.Running running = Apps.start(); Client client = new Client()) {
            for (int i = 0; i < 5; i++) {
                assertEquals("abc", text(client.request("GET", running.base + "/three", WAIT, UNIT).read(10, WAIT,
                        UNIT)));
            }
            // A response nobody reads is released with its body.
            for (int i = 0; i < 3; i++) {
                client.request("GET", running.base + "/three", WAIT, UNIT).close();
            }
            assertEquals(200, client.request("GET", running.base + "/three", WAIT, UNIT).status());
        }
    }

    @Test
    void aBodyFailureThroughTheStreamIsAnIoException() throws Exception {
        try (Peer peer = Peer.start("HTTP/1.1 200 OK\r\ncontent-length: 10\r\n\r\nabc"); Client client = new Client()) {
            Response response = client.request("GET", peer.url, WAIT, UNIT);
            try (InputStream in = response.body().inputStream()) {
                IOException e = assertThrows(IOException.class, () -> in.readAllBytes());
                assertNotNull(e.getCause());
                assertInstanceOf(HttpException.class, e.getCause());
            }
        }
    }
}
