package net.doodleshnookie.weida.http;

import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static net.doodleshnookie.weida.http.Apps.bytes;
import static net.doodleshnookie.weida.http.Apps.pattern;
import static net.doodleshnookie.weida.http.Apps.text;
import static net.doodleshnookie.weida.testing.Waits.UNIT;
import static net.doodleshnookie.weida.testing.Waits.WAIT;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import net.doodleshnookie.weida.testing.Waits;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/**
 * Cancelling a wait, the blocking forms' timeouts, and many waits at once.
 * The Python package's tests/integration/test_cancel.py (its two loop kinds
 * are one path here: the waiter thread watches every descriptor) and the
 * deadlines of test_sync.py. Where a wait must not have finished, the peer
 * withholds its answer until the test released it, so the outcome is
 * certain.
 */
@Tag("io")
class CancelTest {
    /** A server of the test's own, its first exchange answered by {@code serve} on a thread. */
    interface Serve {
        void serve(Exchange exchange) throws Exception;
    }

    static Future<?> serveOne(ExecutorService pool, Server server, Serve serve) {
        return pool.submit(() -> {
            try (Exchange exchange = server.accept(WAIT, UNIT)) {
                serve.serve(exchange);
            }
            return null;
        });
    }

    /** Answers with "first", then "second" once {@code held} is counted down. */
    static Serve twoChunks(CountDownLatch held) {
        return exchange -> {
            try (BodyWriter writer = exchange.respondStream(200, WAIT, UNIT)) {
                writer.write(bytes("first"), WAIT, UNIT);
                held.await();
                writer.write(bytes("second"), WAIT, UNIT);
                writer.finish(WAIT, UNIT);
            }
        };
    }

    @Test
    void aRoundTripRunsOverTheWaiter() throws Exception {
        try (Apps.Running running = Apps.start(); Client client = new Client()) {
            String sent = "abc".repeat(1000);
            Response response = client.request("POST", running.base + "/echo", null, bytes(sent), WAIT, UNIT);
            assertEquals(sent, text(Waits.within("the body", response.readAsync(1 << 16))));
            StringBuilder chunks = new StringBuilder();
            for (byte[] chunk : client.request("GET", running.base + "/stream", WAIT, UNIT)) {
                chunks.append(text(chunk));
            }
            assertEquals("onetwothree", chunks.toString());
        }
    }

    @Test
    void twoHundredRequestsInFlightAllFinish() throws Exception {
        // Every request waits for a reply the server of this process has to
        // make, and the server's own waits are as many, all on one waiter
        // thread. No assertion about time: it ends or it hangs.
        try (Apps.Running running = Apps.start(); Client client = new Client()) {
            List<CompletableFuture<byte[]>> echoed = new ArrayList<>();
            for (int n = 0; n < 200; n++) {
                echoed.add(client.requestAsync("POST", running.base + "/echo", null, pattern(1000 + n))
                        .thenCompose(response -> response.readAsync(1 << 20)));
            }
            for (int n = 0; n < 200; n++) {
                assertArrayEquals(pattern(1000 + n), Waits.within("echo " + n, echoed.get(n)));
            }
        }
    }

    @Test
    void aHundredReceivesWaitingLeaveRoomForTheNextAccept() throws Exception {
        // A hundred response bodies each wait for a chunk (one take each),
        // and then a second server has to accept one request, a take that
        // starts only now. No assertion about time: it ends or it hangs.
        ExecutorService pool = Executors.newCachedThreadPool();
        CountDownLatch release = new CountDownLatch(1);
        try (Server server = new Server(); Server other = new Server(); Client client = new Client()) {
            Address address = server.bindTcp("127.0.0.1:0", WAIT, UNIT);
            Thread serving = new Thread(() -> {
                for (Exchange exchange : server) {
                    pool.execute(() -> {
                        try (Exchange e = exchange; BodyWriter writer = e.respondStream(200, WAIT, UNIT)) {
                            release.await();
                            writer.write(bytes("x"), WAIT, UNIT);
                            writer.finish(WAIT, UNIT);
                        } catch (Exception failed) {
                            throw new IllegalStateException(failed);
                        }
                    });
                }
            });
            serving.start();
            List<CompletableFuture<Response>> requests = new ArrayList<>();
            for (int i = 0; i < 100; i++) {
                requests.add(client.requestAsync("GET", "http://127.0.0.1:" + address.port() + "/hold"));
            }
            List<CompletableFuture<byte[]>> takes = new ArrayList<>();
            for (CompletableFuture<Response> request : requests) {
                takes.add(Waits.within("a held response", request).body().recvAsync());
            }
            assertFalse(takes.get(99).isDone(), "the server holds the chunk back");

            Address where = other.bindTcp("127.0.0.1:0", WAIT, UNIT);
            CompletableFuture<Exchange> accepted = other.acceptAsync();
            CompletableFuture<Response> quick = client.requestAsync("GET", "http://127.0.0.1:" + where.port() + "/");
            try (Exchange exchange = Waits.within("the second server's accept", accepted)) {
                exchange.respond(200, null, bytes("ok"), WAIT, UNIT);
            }
            assertEquals(200, Waits.within("the quick response", quick).status());
            other.shutdown(WAIT, UNIT);

            release.countDown();
            for (CompletableFuture<byte[]> take : takes) {
                assertEquals("x", text(Waits.within("a held chunk", take)));
            }
            server.shutdown(WAIT, UNIT);
            Waits.join("the server loop to end", serving);
        } finally {
            pool.shutdown();
        }
    }

    @Test
    void aCancelledReceiveOfAChunkLosesNothing() throws Exception {
        ExecutorService pool = Executors.newCachedThreadPool();
        CountDownLatch held = new CountDownLatch(1);
        try (Server server = new Server(); Client client = new Client()) {
            Address address = server.bindTcp("127.0.0.1:0", WAIT, UNIT);
            Future<?> serving = serveOne(pool, server, twoChunks(held));
            Body body = client.request("GET", "http://127.0.0.1:" + address.port() + "/", WAIT, UNIT).body();
            assertEquals("first", text(body.recv(WAIT, UNIT)));
            for (int i = 0; i < 3; i++) {
                CompletableFuture<byte[]> waiting = body.recvAsync();
                assertFalse(waiting.isDone(), "the server holds the second chunk back");
                assertTrue(waiting.cancel(false));
            }
            held.countDown();
            assertEquals("second", text(body.recv(WAIT, UNIT)));
            assertNull(body.recv(WAIT, UNIT));
            Waits.within("the server", serving);
            server.shutdown(WAIT, UNIT);
        } finally {
            pool.shutdown();
        }
    }

    @Test
    void aReceiveCancelledAsTheChunkArrivesGivesItBack() throws Exception {
        // A receive cancelled while the chunk is on its way loses nothing:
        // the take stays in flight in the library, and a chunk taken in the
        // instant of the cancel is kept, so the next receive gets it.
        ExecutorService pool = Executors.newCachedThreadPool();
        CountDownLatch held = new CountDownLatch(1);
        try (Server server = new Server(); Client client = new Client()) {
            Address address = server.bindTcp("127.0.0.1:0", WAIT, UNIT);
            Future<?> serving = serveOne(pool, server, twoChunks(held));
            Body body = client.request("GET", "http://127.0.0.1:" + address.port() + "/", WAIT, UNIT).body();
            assertEquals("first", text(body.recv(WAIT, UNIT)));
            CompletableFuture<byte[]> waiting = body.recvAsync();
            held.countDown();
            Waits.within("the server", serving);
            boolean cancelled = waiting.cancel(false);
            byte[] chunk = cancelled ? body.recv(WAIT, UNIT) : waiting.join();
            assertEquals("second", text(chunk));
            assertNull(body.recv(WAIT, UNIT));
            server.shutdown(WAIT, UNIT);
        } finally {
            pool.shutdown();
        }
    }

    @Test
    void aReceiveThatTimesOutLeavesTheBodyAlone() throws Exception {
        // The server holds the second chunk back until the client saw its
        // receive time out, so the timeout is certain.
        ExecutorService pool = Executors.newCachedThreadPool();
        CountDownLatch held = new CountDownLatch(1);
        try (Server server = new Server(); Client client = new Client()) {
            Address address = server.bindTcp("127.0.0.1:0", WAIT, UNIT);
            Future<?> serving = serveOne(pool, server, twoChunks(held));
            Response response = client.request("GET", "http://127.0.0.1:" + address.port() + "/", WAIT, UNIT);
            assertEquals("first", text(response.body().recv(WAIT, UNIT)));
            HttpException e = assertThrows(HttpException.class, () -> response.body().recv(10, MILLISECONDS));
            assertEquals("Timeout", e.kind());
            assertEquals(HttpException.Code.AGAIN, e.code());
            held.countDown();
            assertEquals("second", text(response.read(100, WAIT, UNIT)));
            Waits.within("the server", serving);
            server.shutdown(WAIT, UNIT);
        } finally {
            pool.shutdown();
        }
    }

    @Test
    void aCancelledAcceptLosesNothing() throws Exception {
        try (Server server = new Server(); Client client = new Client()) {
            Address address = server.bindTcp("127.0.0.1:0", WAIT, UNIT);
            for (int i = 0; i < 3; i++) {
                CompletableFuture<Exchange> accepting = server.acceptAsync();
                assertFalse(accepting.isDone(), "nobody has asked yet");
                assertTrue(accepting.cancel(false));
            }
            CompletableFuture<Response> request = client.requestAsync("GET", "http://127.0.0.1:" + address.port() + "/");
            try (Exchange exchange = server.accept(WAIT, UNIT)) {
                exchange.respond(200, null, bytes("found"), WAIT, UNIT);
            }
            assertEquals("found", text(Waits.within("the response", request).read(10, WAIT, UNIT)));
            server.shutdown(WAIT, UNIT);
        }
    }

    @Test
    void anAcceptCancelledAsTheExchangeArrivesGivesItBack() throws Exception {
        try (Server server = new Server(); Client client = new Client()) {
            Address address = server.bindTcp("127.0.0.1:0", WAIT, UNIT);
            CompletableFuture<Exchange> accepting = server.acceptAsync();
            CompletableFuture<Response> request = client.requestAsync("GET", "http://127.0.0.1:" + address.port() + "/");
            boolean cancelled = accepting.cancel(false);
            try (Exchange exchange = cancelled ? server.accept(WAIT, UNIT) : accepting.join()) {
                exchange.respond(200, null, bytes("kept"), WAIT, UNIT);
            }
            assertEquals("kept", text(Waits.within("the response", request).read(10, WAIT, UNIT)));
            server.shutdown(WAIT, UNIT);
        }
    }

    @Test
    void anAcceptThatTimesOutLosesNothing() throws Exception {
        try (Server server = new Server(); Client client = new Client()) {
            Address address = server.bindTcp("127.0.0.1:0", WAIT, UNIT);
            assertEquals("Timeout", assertThrows(HttpException.class, () -> server.accept(0, MILLISECONDS)).kind());
            CompletableFuture<Response> request = client.requestAsync("GET", "http://127.0.0.1:" + address.port() + "/");
            try (Exchange exchange = server.accept(WAIT, UNIT)) {
                exchange.respond(200, null, bytes("late"), WAIT, UNIT);
            }
            assertEquals("late", text(Waits.within("the response", request).read(10, WAIT, UNIT)));
            server.shutdown(WAIT, UNIT);
        }
    }

    @Test
    void aCancelledRequestLeavesTheClientUsable() throws Exception {
        try (Server server = new Server(); Client client = new Client()) {
            Address address = server.bindTcp("127.0.0.1:0", WAIT, UNIT);
            String url = "http://127.0.0.1:" + address.port() + "/";
            CompletableFuture<Response> slow = client.requestAsync("GET", url);
            Exchange held = server.accept(WAIT, UNIT);
            // The server has the request and says nothing.
            assertFalse(slow.isDone());
            assertTrue(slow.cancel(false));
            held.close();
            CompletableFuture<Response> follow = client.requestAsync("GET", url);
            try (Exchange exchange = server.accept(WAIT, UNIT)) {
                exchange.respond(200, null, bytes("served"), WAIT, UNIT);
            }
            assertEquals("served", text(Waits.within("the response", follow).read(10, WAIT, UNIT)));
            server.shutdown(WAIT, UNIT);
        }
    }

    @Test
    void aTimeoutOfTheCallerIsACancelAndTheClientServesOn() throws Exception {
        ExecutorService pool = Executors.newCachedThreadPool();
        CountDownLatch timedOut = new CountDownLatch(1);
        try (Server server = new Server(); Client client = new Client()) {
            Address address = server.bindTcp("127.0.0.1:0", WAIT, UNIT);
            String url = "http://127.0.0.1:" + address.port() + "/";
            Future<?> serving = serveOne(pool, server, held -> {
                timedOut.await();
                try {
                    held.respond(200, null, bytes("too late"), WAIT, UNIT);
                } catch (HttpException abandoned) {
                    // The client abandoned it, and its connection may be gone.
                }
            });
            HttpException e = assertThrows(HttpException.class, () -> client.request("GET", url, 50, MILLISECONDS));
            assertEquals("Timeout", e.kind());
            timedOut.countDown();
            Waits.within("the server", serving);
            CompletableFuture<Response> second = client.requestAsync("GET", url);
            try (Exchange exchange = server.accept(WAIT, UNIT)) {
                exchange.respond(200, null, bytes("served"), WAIT, UNIT);
            }
            assertEquals("served", text(Waits.within("the response", second).read(100, WAIT, UNIT)));
            server.shutdown(WAIT, UNIT);
        } finally {
            pool.shutdown();
        }
    }

    @Test
    void aServerShutDownUnderAWaitingAcceptEndsTheIteration() throws Exception {
        try (Server server = new Server()) {
            server.bindTcp("127.0.0.1:0", WAIT, UNIT);
            List<Exchange> seen = new ArrayList<>();
            Thread draining = new Thread(() -> {
                for (Exchange exchange : server) {
                    seen.add(exchange);
                }
            });
            draining.start();
            server.shutdown(WAIT, UNIT);
            Waits.join("the iteration to end", draining);
            assertEquals(List.of(), seen);
        }
    }

    @Test
    void aHandleClosedWhileAWaitIsPendingEndsTheWaitWithClosed() throws Exception {
        Server server = new Server();
        server.bindTcp("127.0.0.1:0", WAIT, UNIT);
        CompletableFuture<Exchange> accepting = server.acceptAsync();
        assertFalse(accepting.isDone());
        server.close();
        assertEquals("Closed", assertThrows(HttpException.class, () -> Waits.within("the ended accept", accepting))
                .kind());
    }

    @Test
    void aBlockedThreadIsReleasedByAClose() throws Exception {
        // The blocking surface (the Python package's sync test): a thread
        // waiting in accept ends with Closed when another thread closes the
        // server; a close before its wait began is Closed too.
        Server server = new Server();
        server.bindTcp("127.0.0.1:0", WAIT, UNIT);
        List<Throwable> raised = new ArrayList<>();
        Thread accepting = new Thread(() -> {
            try {
                server.accept(WAIT, UNIT);
            } catch (Throwable e) {
                raised.add(e);
            }
        });
        accepting.start();
        server.close();
        Waits.join("the accepting thread", accepting);
        assertEquals("Closed", ((HttpException) raised.get(0)).kind());
    }
}
