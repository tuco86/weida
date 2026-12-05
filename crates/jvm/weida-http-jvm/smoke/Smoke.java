import static java.nio.charset.StandardCharsets.UTF_8;

import java.net.InetAddress;
import java.net.ServerSocket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import net.doodleshnookie.weida.http.Address;
import net.doodleshnookie.weida.http.BodyWriter;
import net.doodleshnookie.weida.http.Client;
import net.doodleshnookie.weida.http.ClientOptions;
import net.doodleshnookie.weida.http.Exchange;
import net.doodleshnookie.weida.http.Fields;
import net.doodleshnookie.weida.http.Http;
import net.doodleshnookie.weida.http.HttpException;
import net.doodleshnookie.weida.http.Response;
import net.doodleshnookie.weida.http.Server;
import net.doodleshnookie.weida.http.Status;
import net.doodleshnookie.weida.http.Url;

/**
 * What the jar must do on its own: load the JNI library and libweida_http
 * it carries for this platform, extracted into the cache directory. Checks
 * that the jar's Implementation-Version and WEIDA_WORKSPACE_VERSION are the
 * version of the library it loaded and that it opened its own library (no
 * weida-native-full is on the class path); then the values and the
 * refusals, a request to a closed port that fails with a named failure
 * rather than hanging, and a round trip of the package's own client and
 * server: an echoed body and a streamed response with a trailer. The Python
 * package's smoke.py, the JavaScript package's smoke.mjs.
 *
 * <p>Usage: WEIDA_WORKSPACE_VERSION=<version> java --enable-native-access=ALL-UNNAMED
 * -cp weida-http-jvm.jar:weida-jvm-core.jar smoke/Smoke.java
 */
public class Smoke {
    static final long WAIT = 10;
    static final TimeUnit UNIT = TimeUnit.SECONDS;

    public static void main(String[] args) throws Exception {
        String version = Http.version();
        String jarVersion = Http.class.getPackage().getImplementationVersion();
        if (!version.equals(jarVersion) || !version.equals(System.getenv("WEIDA_WORKSPACE_VERSION"))) {
            throw new IllegalStateException("the jar is " + jarVersion + ", libweida_http " + version
                    + ", the workspace " + System.getenv("WEIDA_WORKSPACE_VERSION"));
        }
        Path path = Path.of(Http.libraryPath());
        if (!Files.isRegularFile(path) || !path.getFileName().toString().startsWith("libweida_http.")) {
            throw new IllegalStateException("weida-http opened " + path + ", not the libweida_http its jar carries");
        }

        // The values and the refusals: no socket.
        check(new Url("https://example.test:8443/a?b").authority().equals("example.test:8443"), "a URL's authority");
        check(Status.isSuccess(204) && !Status.isRedirection(404), "the status classes");
        check(Fields.of("A", "1", "a", "2").getAll("a").size() == 2, "a repeated field");
        expect("InvalidUrl", () -> new Url("ftp://example.test/"));
        expect("EncodeError", () -> new Fields().add("bad name", "x"));
        expect("Configuration", () -> ClientOptions.builder().maxResolvedAddresses(0).build());

        try (Client client = new Client(); Server server = new Server()) {
            // A closed port: a named failure, not a hang.
            int closed;
            try (ServerSocket probe = new ServerSocket(0, 1, InetAddress.getByName("127.0.0.1"))) {
                closed = probe.getLocalPort();
            }
            HttpException refused = expect(null, () -> client.request("GET", "http://127.0.0.1:" + closed + "/",
                    WAIT, UNIT));
            check(!refused.kind().equals("HttpError"), "the refused request is named: " + refused.kind());

            // A round trip of the package's own client and server.
            Address where = server.bindTcp("127.0.0.1:0", WAIT, UNIT);
            String base = "http://127.0.0.1:" + where.port();
            CompletableFuture<Response> echoing = client.requestAsync("POST", base + "/echo", null,
                    "ping".getBytes(UTF_8));
            try (Exchange exchange = server.accept(WAIT, UNIT)) {
                exchange.respond(200, null, exchange.read(100, WAIT, UNIT), WAIT, UNIT);
            }
            Response echoed = echoing.get(WAIT, UNIT);
            check(new String(echoed.read(100, WAIT, UNIT), UTF_8).equals("ping"), "the echoed body");

            CompletableFuture<Response> streaming = client.requestAsync("GET", base + "/stream");
            try (Exchange exchange = server.accept(WAIT, UNIT);
                    BodyWriter writer = exchange.respondStream(200, WAIT, UNIT)) {
                writer.write("one".getBytes(UTF_8), WAIT, UNIT);
                writer.finish(Fields.of("x-end", "done"), WAIT, UNIT);
            }
            Response streamed = streaming.get(WAIT, UNIT);
            check(new String(streamed.read(100, WAIT, UNIT), UTF_8).equals("one"), "the streamed body");
            check("done".equals(streamed.trailers().get("x-end")), "the trailer " + streamed.trailers());
            server.shutdown(WAIT, UNIT);
        }
        System.out.println("jvm smoke: ok libweida_http " + version);
    }

    interface Body {
        void run() throws Exception;
    }

    static void check(boolean ok, String what) {
        if (!ok) {
            throw new IllegalStateException("smoke: " + what);
        }
    }

    /** The HttpException {@code body} throws, of {@code kind} unless that is null. */
    static HttpException expect(String kind, Body body) throws Exception {
        try {
            body.run();
        } catch (HttpException e) {
            if (kind != null && !kind.equals(e.kind())) {
                throw new IllegalStateException("smoke: expected " + kind + ", got " + e.kind(), e);
            }
            return e;
        }
        throw new IllegalStateException("smoke: expected " + kind + ", nothing was thrown");
    }
}
