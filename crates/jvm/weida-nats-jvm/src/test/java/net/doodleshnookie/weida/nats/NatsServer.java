package net.doodleshnookie.weida.nats;

import static java.nio.charset.StandardCharsets.UTF_8;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.util.concurrent.CompletableFuture;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import net.doodleshnookie.weida.testing.Waits;
import org.junit.jupiter.api.Assumptions;

/**
 * A real nats-server for the interop tests: Core NATS only, no cluster, no
 * JetStream, no monitoring, on 127.0.0.1 at a port it chooses
 * ({@code -a 127.0.0.1 -p -1}), read back from its log. Readiness is
 * observed, not slept on: the server says so in its log. Where
 * {@code nats-server} is not on PATH, the test that needs it is aborted (a
 * JUnit assumption) with the ways to install it; no CI image has one
 * (docs/BACKLOG.md B-400).
 */
final class NatsServer implements AutoCloseable {
    private static final String NEEDS_SERVER = "needs nats-server on PATH: `brew install nats-server`, "
            + "`pacman -S nats-server`, a release archive from github.com/nats-io/nats-server/releases, or "
            + "`go install github.com/nats-io/nats-server/v2@latest`";

    private static final Pattern LISTENING = Pattern.compile("Listening for client connections on \\S*:(\\d+)");

    final int port;
    private final Process process;

    private NatsServer(Process process, int port) {
        this.process = process;
        this.port = port;
    }

    /** A fresh server; aborts the calling test where none is installed. */
    static NatsServer start() throws Exception {
        Process process;
        try {
            process = new ProcessBuilder("nats-server", "-a", "127.0.0.1", "-p", "-1").redirectErrorStream(true)
                    .start();
        } catch (IOException absent) {
            Assumptions.abort(NEEDS_SERVER);
            throw absent;
        }
        CompletableFuture<Integer> ready = new CompletableFuture<>();
        Thread reader = new Thread(() -> {
            Integer port = null;
            StringBuilder log = new StringBuilder();
            try (BufferedReader lines = new BufferedReader(new InputStreamReader(process.getInputStream(), UTF_8))) {
                String line;
                while ((line = lines.readLine()) != null) {
                    log.append(line).append('\n');
                    Matcher listening = LISTENING.matcher(line);
                    if (port == null && listening.find()) {
                        port = Integer.valueOf(listening.group(1));
                    }
                    if (port != null && line.contains("Server is ready")) {
                        ready.complete(port);
                    }
                }
            } catch (IOException ended) {
                // The server went.
            }
            ready.completeExceptionally(new IllegalStateException("nats-server exited before it was ready:\n" + log));
        }, "nats-server-log");
        reader.setDaemon(true);
        reader.start();
        try {
            return new NatsServer(process, Waits.within("nats-server to be ready", ready));
        } catch (Exception | Error e) {
            process.destroy();
            throw e;
        }
    }

    /** Stops the server and waits for it to exit, so that its port and its connections are gone. */
    @Override
    public void close() {
        process.destroy();
        try {
            process.waitFor();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
