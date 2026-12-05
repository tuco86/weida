import static java.nio.charset.StandardCharsets.UTF_8;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import net.doodleshnookie.weida.nats.ConnectOptions;
import net.doodleshnookie.weida.nats.Connection;
import net.doodleshnookie.weida.nats.Message;
import net.doodleshnookie.weida.nats.Nats;
import net.doodleshnookie.weida.nats.NatsException;
import net.doodleshnookie.weida.nats.Subscription;

/**
 * What the jar must do on its own: load the JNI library and libweida_nats it
 * carries for this platform, extracted into the cache directory. Checks that
 * the jar's Implementation-Version and WEIDA_WORKSPACE_VERSION are the
 * version of the library it loaded and that it opened its own library (no
 * weida-native-full is on the class path); then the subject helpers and the
 * refusals, a connect to a closed port that fails with a named failure
 * rather than hanging, and a round trip against a scripted server
 * (CONNECT, SUB, PUB and its MSG, a header block, a request nobody answers
 * and its 503): the Python package's smoke.py, the JavaScript package's
 * smoke.mjs.
 *
 * <p>Usage: WEIDA_WORKSPACE_VERSION=<version> java --enable-native-access=ALL-UNNAMED
 * -cp weida-nats-jvm.jar:weida-jvm-core.jar smoke/Smoke.java
 */
public class Smoke {
    static final long WAIT = 10;
    static final TimeUnit UNIT = TimeUnit.SECONDS;

    public static void main(String[] args) throws Exception {
        String version = Nats.version();
        String jarVersion = Nats.class.getPackage().getImplementationVersion();
        if (!version.equals(jarVersion) || !version.equals(System.getenv("WEIDA_WORKSPACE_VERSION"))) {
            throw new IllegalStateException("the jar is " + jarVersion + ", libweida_nats " + version
                    + ", the workspace " + System.getenv("WEIDA_WORKSPACE_VERSION"));
        }
        Path path = Path.of(Nats.libraryPath());
        if (!Files.isRegularFile(path) || !path.getFileName().toString().startsWith("libweida_nats.")) {
            throw new IllegalStateException("weida-nats opened " + path + ", not the libweida_nats its jar carries");
        }

        // The subject helpers and the refusals: no socket.
        check(Nats.matches("orders.>", "orders.eu.created"), "orders.> matches orders.eu.created");
        check(!Nats.matches("orders.*", "orders.eu.created"), "orders.* does not match orders.eu.created");
        expect("InvalidSubject", () -> Nats.checkPublishSubject("orders.*"));
        expect("Configuration", () -> ConnectOptions.builder().headers(false).noResponders(true).build());
        check(Nats.NO_RESPONDERS == 503 && Nats.DEFAULT_PORT == 4222, "the constants are the library's");

        // A closed port: a named failure, not a hang.
        int closed;
        try (ServerSocket probe = new ServerSocket(0, 1, InetAddress.getByName("127.0.0.1"))) {
            closed = probe.getLocalPort();
        }
        NatsException refused = expect(null, () -> Nats.connect("127.0.0.1", closed,
                ConnectOptions.builder().handshakeTimeout(5, TimeUnit.SECONDS).build(), WAIT, UNIT));
        check(!refused.kind().equals("NatsError"), "the refused connect is named: " + refused.kind());

        // A round trip against a scripted server.
        try (ServerSocket listener = new ServerSocket(0, 1, InetAddress.getByName("127.0.0.1"))) {
            Thread server = new Thread(() -> serve(listener), "smoke-server");
            server.setDaemon(true);
            server.start();
            try (Connection conn = Nats.connect("127.0.0.1", listener.getLocalPort(), null, WAIT, UNIT)) {
                check(conn.headersSupported() && conn.maxPayload() == 1048576, "the INFO arrived");
                Subscription orders = conn.subscribe("smoke.>", WAIT, UNIT);
                conn.publish("smoke.t", "hello".getBytes(UTF_8), WAIT, UNIT);
                Message message = orders.next(WAIT, UNIT);
                check(message.subjectStr().equals("smoke.t") && new String(message.payload(), UTF_8).equals("hello"),
                        "delivered " + message);
                conn.publishWith("smoke.h", null, List.of(Map.entry("Trace-Id", "abc")), "with".getBytes(UTF_8),
                        WAIT, UNIT);
                Message traced = orders.next(WAIT, UNIT);
                check(traced.headers().equals(List.of(Map.entry("Trace-Id", "abc"))), "headers " + traced.headers());
                expect("NoResponders", () -> conn.request("nobody.listening", new byte[0], 1, TimeUnit.HOURS));
                conn.close(WAIT, UNIT);
                check(orders.next(WAIT, UNIT) == null, "the subscription ends with the connection");
            }
        }
        System.out.println("jvm smoke: ok libweida_nats " + version);
    }

    interface Body {
        void run() throws Exception;
    }

    static void check(boolean ok, String what) {
        if (!ok) {
            throw new IllegalStateException("smoke: " + what);
        }
    }

    /** The NatsException {@code body} throws, of {@code kind} unless that is null. */
    static NatsException expect(String kind, Body body) throws Exception {
        try {
            body.run();
        } catch (NatsException e) {
            if (kind != null && !kind.equals(e.kind())) {
                throw new IllegalStateException("smoke: expected " + kind + ", got " + e.kind(), e);
            }
            return e;
        }
        throw new IllegalStateException("smoke: expected " + kind + ", nothing was thrown");
    }

    /** Subject matching, the server's rule: {@code *} is one token, {@code >} one or more. */
    static boolean matches(String pattern, String subject) {
        String[] tokens = pattern.split("\\.", -1);
        String[] parts = subject.split("\\.", -1);
        for (int i = 0; i < tokens.length; i++) {
            if (tokens[i].equals(">")) {
                return i < parts.length;
            }
            if (i >= parts.length || (!tokens[i].equals("*") && !tokens[i].equals(parts[i]))) {
                return false;
            }
        }
        return tokens.length == parts.length;
    }

    /**
     * One connection: INFO with headers, PONG for PING, SUB recorded, a PUB
     * or HPUB delivered to every matching subscription, and a request nobody
     * subscribed to answered with the 503; until the client goes.
     */
    static void serve(ServerSocket listener) {
        try (Socket socket = listener.accept()) {
            InputStream in = socket.getInputStream();
            OutputStream out = socket.getOutputStream();
            out.write(("INFO {\"server_id\":\"SMOKE\",\"server_name\":\"smoke\",\"version\":\"2.14.0\",\"proto\":1,"
                    + "\"max_payload\":1048576,\"headers\":true}\r\n").getBytes(UTF_8));
            out.flush();
            List<String[]> subscriptions = new ArrayList<>();
            while (true) {
                String line = line(in);
                if (line == null) {
                    return;
                }
                String[] parts = line.trim().split("\\s+");
                String verb = parts[0].toUpperCase(java.util.Locale.ROOT);
                if (verb.equals("PING")) {
                    out.write("PONG\r\n".getBytes(UTF_8));
                } else if (verb.equals("SUB")) {
                    subscriptions.add(new String[] {parts[1], parts[parts.length - 1]});
                } else if (verb.equals("PUB") || verb.equals("HPUB")) {
                    boolean headers = verb.equals("HPUB");
                    int total = Integer.parseInt(parts[parts.length - 1]);
                    String reply = parts.length == (headers ? 5 : 4) ? parts[2] : null;
                    byte[] body = in.readNBytes(total);
                    in.readNBytes(2);
                    boolean delivered = false;
                    for (String[] subscription : subscriptions) {
                        if (matches(subscription[0], parts[1])) {
                            String control = headers
                                    ? "HMSG " + parts[1] + " " + subscription[1] + " " + parts[parts.length - 2] + " "
                                            + total
                                    : "MSG " + parts[1] + " " + subscription[1] + (reply == null ? "" : " " + reply)
                                            + " " + total;
                            out.write((control + "\r\n").getBytes(UTF_8));
                            out.write(body);
                            out.write("\r\n".getBytes(UTF_8));
                            delivered = true;
                        }
                    }
                    if (!delivered && reply != null) {
                        byte[] block = "NATS/1.0 503\r\n\r\n".getBytes(UTF_8);
                        for (String[] subscription : subscriptions) {
                            if (matches(subscription[0], reply)) {
                                out.write(("HMSG " + reply + " " + subscription[1] + " " + block.length + " "
                                        + block.length + "\r\n").getBytes(UTF_8));
                                out.write(block);
                                out.write("\r\n".getBytes(UTF_8));
                            }
                        }
                    }
                }
                out.flush();
            }
        } catch (IOException gone) {
            // The client went.
        }
    }

    static String line(InputStream in) throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        int previous = -1;
        while (true) {
            int b = in.read();
            if (b < 0) {
                return null;
            }
            if (previous == '\r' && b == '\n') {
                String text = out.toString(UTF_8);
                return text.substring(0, text.length() - 1);
            }
            out.write(b);
            previous = b;
        }
    }
}
