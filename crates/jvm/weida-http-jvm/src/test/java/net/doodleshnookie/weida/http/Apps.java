package net.doodleshnookie.weida.http;

import static java.nio.charset.StandardCharsets.US_ASCII;
import static net.doodleshnookie.weida.testing.Waits.UNIT;
import static net.doodleshnookie.weida.testing.Waits.WAIT;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import net.doodleshnookie.weida.testing.Waits;

/**
 * The test application (the Python package's tests/integration/apps.py,
 * the JavaScript package's test/integration/apps.js): a server loop written
 * the way a program writes it, answering every exchange its server accepts,
 * each on a thread of its own, until the server shuts down.
 *
 * <ul>
 *   <li>{@code /three}: {@code abc}, naming the method, path, version and
 *       scheme it saw in fields;
 *   <li>{@code /echo}: the request body collected under 8 MiB, with the
 *       request's {@code x-in} field answered as {@code x-out};
 *   <li>{@code /stream}: {@code one}, {@code two}, {@code three} as three
 *       writes with no length, then the trailer {@code x-end: done};
 *   <li>{@code /trailers}: the request body read by chunks, and its
 *       {@code x-in} trailer answered as the body;
 *   <li>{@code /forget}: an exchange nobody answers (the 500 of a closed
 *       exchange);
 *   <li>{@code /refuse}: a status the library refuses, which fails the
 *       respond;
 *   <li>anything else: 404.
 * </ul>
 *
 * What a handler saw that it should not have (an unexpected failure) is in
 * {@link App#errors}, which every test asserts empty.
 */
final class Apps {
    private Apps() {}

    /** Every position distinct enough that a reordered or truncated echo cannot compare equal. */
    static byte[] pattern(int n) {
        byte[] out = new byte[n];
        for (int i = 0; i < n; i++) {
            out[i] = (byte) (i % 251);
        }
        return out;
    }

    static byte[] bytes(String text) {
        return text.getBytes(US_ASCII);
    }

    static String text(byte[] data) {
        return new String(data, US_ASCII);
    }

    static final class App {
        final Server server;
        final List<Throwable> errors = Collections.synchronizedList(new ArrayList<Throwable>());
        final List<HttpException> refused = Collections.synchronizedList(new ArrayList<HttpException>());
        /**
         * Counted down when {@code /refuse} has been recorded: the library
         * answers the client 500 before the failed respond returns to the
         * handler, so the client can see its response first.
         */
        final CountDownLatch refusal = new CountDownLatch(1);
        private final ExecutorService handlers = Executors.newCachedThreadPool();
        private final Thread loop;

        App(Server server) {
            this.server = server;
            this.loop = new Thread(this::serve, "http-test-app");
            loop.setDaemon(true);
            loop.start();
        }

        private void serve() {
            try {
                for (Exchange exchange : server) {
                    handlers.execute(() -> one(exchange));
                }
            } catch (Throwable e) {
                errors.add(e);
            }
        }

        private void one(Exchange exchange) {
            try (Exchange e = exchange) {
                handle(e);
            } catch (Throwable failed) {
                errors.add(failed);
            }
        }

        private void handle(Exchange e) throws Exception {
            switch (e.path()) {
                case "/three":
                    e.respond(200, Fields.of("x-method", e.method(), "x-path", e.path(), "x-version",
                            e.version().text(), "x-scheme", e.scheme()), bytes("abc"), WAIT, UNIT);
                    break;
                case "/echo": {
                    byte[] body = e.read(8 << 20, WAIT, UNIT);
                    String in = e.headers().get("x-in");
                    e.respond(200, in == null ? null : Fields.of("x-out", in), body, WAIT, UNIT);
                    break;
                }
                case "/stream": {
                    try (BodyWriter writer = e.respondStream(200, WAIT, UNIT)) {
                        for (String part : new String[] {"one", "two", "three"}) {
                            writer.write(bytes(part), WAIT, UNIT);
                        }
                        writer.finish(Fields.of("x-end", "done"), WAIT, UNIT);
                    }
                    break;
                }
                case "/trailers": {
                    for (byte[] chunk : e) {
                        // read to the end
                    }
                    Fields trailers = e.trailers();
                    e.respond(200, null, bytes(trailers == null ? "none" : trailers.get("x-in", "")), WAIT, UNIT);
                    break;
                }
                case "/forget":
                    break;
                case "/refuse":
                    try {
                        e.respond(1000, WAIT, UNIT);
                    } catch (HttpException refusedStatus) {
                        refused.add(refusedStatus);
                        refusal.countDown();
                    }
                    break;
                default:
                    e.respond(404, null, new byte[0], WAIT, UNIT);
            }
        }

        /** Shuts the server down and waits for the loop and every handler to end. */
        void stop() throws InterruptedException {
            server.shutdown(WAIT, UNIT);
            Waits.join("the application to leave its loop", loop);
            handlers.shutdown();
            Waits.until("the handlers to finish", handlers::isTerminated);
        }
    }

    /** A plain server on loopback with the application running. */
    static final class Running implements AutoCloseable {
        final Server server;
        final App app;
        final Address address;
        final String base;

        Running(Server server, Address address, String scheme) {
            this.server = server;
            this.address = address;
            this.app = new App(server);
            this.base = scheme + "://127.0.0.1:" + address.port();
        }

        /** Stops the application and releases the server; the application's failures are the test's. */
        @Override
        public void close() {
            try {
                app.stop();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new AssertionError("interrupted while stopping the application", e);
            } finally {
                server.close();
            }
            if (!app.errors.isEmpty()) {
                AssertionError failed = new AssertionError("the application failed: " + app.errors);
                for (Throwable e : app.errors) {
                    failed.addSuppressed(e);
                }
                throw failed;
            }
        }
    }

    static Running start() throws InterruptedException {
        return start(null, null);
    }

    static Running start(ServerOptions options, Context context) throws InterruptedException {
        Server server = new Server(options, context);
        return new Running(server, server.bindTcp("127.0.0.1:0", WAIT, UNIT), "http");
    }
}
