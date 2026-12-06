package net.doodleshnookie.weida.amqp;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertEquals;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.net.URISyntaxException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import net.doodleshnookie.weida.testing.Waits;
import org.junit.jupiter.api.Assumptions;

/**
 * The foreign peer of the interop tests: fe2o3-amqp 0.18.4's acceptor, run
 * as the Rust example crates/amqp/weida-amqp/examples/fe2o3_peer.rs for one
 * connection (the Python package's tests/integration/test_interop.py, the
 * JavaScript package's test/integration/fe2o3.js). It needs no broker; where
 * the example has not been built, the tests skip with the one command that
 * builds it. It is found as the Python suite finds it: under
 * {@code $CARGO_TARGET_DIR}, else the workspace's {@code target/}, in the
 * debug or the release profile.
 */
final class Fe2o3 implements AutoCloseable {
    static final String BUILD = "cargo build -p weida-amqp --example fe2o3_peer";

    final int port;
    private final Process process;

    private Fe2o3(Process process, int port) {
        this.process = process;
        this.port = port;
    }

    /** The workspace: the directory above the test classes that holds Cargo.toml and crates/. */
    static Path root() throws URISyntaxException {
        Path dir = Path.of(Fe2o3.class.getProtectionDomain().getCodeSource().getLocation().toURI());
        while (dir != null && !(Files.isRegularFile(dir.resolve("Cargo.toml")) && Files.isDirectory(dir.resolve("crates")))) {
            dir = dir.getParent();
        }
        return dir;
    }

    /** The built example, or {@code null}. */
    static Path binary() throws URISyntaxException {
        Path root = root();
        List<Path> roots = new ArrayList<>();
        String target = System.getenv("CARGO_TARGET_DIR");
        if (target != null && !target.isEmpty()) {
            Path dir = Path.of(target);
            roots.add(dir.isAbsolute() || root == null ? dir : root.resolve(dir));
        }
        if (root != null) {
            roots.add(root.resolve("target"));
        }
        for (Path dir : roots) {
            for (String profile : new String[] {"debug", "release"}) {
                Path candidate = dir.resolve(profile).resolve("examples").resolve("fe2o3_peer");
                if (Files.isExecutable(candidate)) {
                    return candidate;
                }
            }
        }
        return null;
    }

    /**
     * One fe2o3-amqp connection in {@code role} ({@code "receiver"} or
     * {@code "sender"}), as a child process. It announces the port it listens
     * on ({@code PORT <n>} on its first line) rather than taking one, so two
     * tests never collide on a fixed number.
     */
    static Fe2o3 start(String role) throws Exception {
        Path binary = binary();
        Assumptions.assumeTrue(binary != null, "the fe2o3-amqp peer has not been built: " + BUILD);
        Process process = new ProcessBuilder(binary.toString(), role).redirectError(ProcessBuilder.Redirect.INHERIT)
                .start();
        CompletableFuture<String> first = new CompletableFuture<>();
        Thread reader = new Thread(() -> {
            try (BufferedReader out = new BufferedReader(new InputStreamReader(process.getInputStream(), UTF_8))) {
                String line = out.readLine();
                first.complete(line);
                while (out.readLine() != null) {
                    // The rest of its output.
                }
            } catch (IOException e) {
                first.completeExceptionally(e);
            }
        }, "fe2o3-stdout");
        reader.setDaemon(true);
        reader.start();
        String line = Waits.within("the peer's port", first);
        if (line == null || !line.startsWith("PORT ")) {
            process.destroy();
            throw new IllegalStateException("the peer announced " + line);
        }
        return new Fe2o3(process, Integer.parseInt(line.substring(5).trim()));
    }

    /** Waits for the peer to exit and asserts it was satisfied: its own assertion is what makes the test's. */
    void finish() throws Exception {
        assertEquals(0, Waits.within("the peer to exit", process.onExit()).exitValue(), "the peer's exit status");
    }

    @Override
    public void close() {
        process.destroy();
    }
}
