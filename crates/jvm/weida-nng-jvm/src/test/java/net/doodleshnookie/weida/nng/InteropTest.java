package net.doodleshnookie.weida.nng;

import static java.nio.charset.StandardCharsets.UTF_8;
import static net.doodleshnookie.weida.nng.Io.UNIT;
import static net.doodleshnookie.weida.nng.Io.WAIT;
import static net.doodleshnookie.weida.nng.Io.bytes;
import static net.doodleshnookie.weida.nng.Io.text;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.BufferedReader;
import java.io.File;
import java.io.IOException;
import java.io.InputStreamReader;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/**
 * Interop: this package against the NNG C library, in both roles. The peer
 * is pynng, which bundles and builds the NNG C library itself, run as a
 * subprocess through {@code uv run --offline --no-project --with pynng
 * python}: the reference implementation on the wire, the same peer the
 * Python package's tests/integration/test_interop.py and the JavaScript
 * package's test/integration/interop.test.js measure against. Its version
 * is asserted rather than assumed.
 *
 * <p>{@code --offline} keeps the suite off the network: pynng comes from
 * uv's cache, which {@code uv run --no-project --with pynng python -c
 * "import pynng"} fills. Where uv or a cached pynng is absent (the CI, the
 * plan README's section 5, answer 4), every test here is aborted by an
 * assumption naming that command.
 */
@Tag("io")
class InteropTest {
    /**
     * The C library's side of each scenario, the JavaScript package's
     * test/integration/pynng-peer.py: one scenario per run, named by the
     * first argument, the URL second. It prints {@code ready} once its
     * socket listens, then what it received, one line each; where this side
     * has to finish reading first, it waits for its standard input to end
     * before it closes the socket. Every pynng call blocks and nothing has a
     * timeout: the CI job's budget is the hang guard.
     */
    static final String PEER = String.join("\n",
            "import sys",
            "import time",
            "",
            "import pynng",
            "",
            "",
            "def wait_for_pipe(sock):",
            "    while not sock.pipes:",
            "        time.sleep(0.005)",
            "",
            "",
            "def say(line):",
            "    print(line, flush=True)",
            "",
            "",
            "scenario = sys.argv[1]",
            "url = sys.argv[2] if len(sys.argv) > 2 else None",
            "if scenario == 'version':",
            "    say(f'{pynng.__version__} {pynng.ffi.string(pynng.lib.nng_version()).decode()}')",
            "elif scenario == 'req-dial':",
            "    with pynng.Req0(dial=url) as peer:",
            "        peer.send(b'from C')",
            "        say(peer.recv().decode())",
            "elif scenario == 'rep-listen':",
            "    with pynng.Rep0(listen=url) as peer:",
            "        say('ready')",
            "        peer.send(b're:' + peer.recv())",
            "        sys.stdin.read()",
            "elif scenario == 'pub-listen':",
            "    with pynng.Pub0(listen=url) as peer:",
            "        say('ready')",
            "        wait_for_pipe(peer)",
            "        peer.send(b'sports.result')",
            "        peer.send(b'weather.rain')",
            "        sys.stdin.read()",
            "elif scenario == 'pull-listen':",
            "    with pynng.Pull0(listen=url) as peer:",
            "        say('ready')",
            "        say(peer.recv().decode())",
            "elif scenario == 'surveyor-listen':",
            "    with pynng.Surveyor0(listen=url, survey_time=30000) as peer:",
            "        say('ready')",
            "        wait_for_pipe(peer)",
            "        peer.send(b'who is there')",
            "        say(peer.recv().decode())",
            "else:",
            "    raise SystemExit(f'no scenario {scenario}')",
            "");

    static final String FILL_IT = "pynng is absent from uv's cache (or uv is): fill it with "
            + "uv run --no-project --with pynng python -c \"import pynng\"";

    static Path script;
    static String versions;

    @BeforeAll
    static void probe() throws Exception {
        script = Files.createTempFile("weida-nng-pynng-peer-", ".py");
        Files.write(script, PEER.getBytes(UTF_8));
        try {
            Process process = new ProcessBuilder(command("version")).redirectErrorStream(true).start();
            process.getOutputStream().close();
            String out = new String(process.getInputStream().readAllBytes(), UTF_8).trim();
            versions = process.waitFor() == 0 ? out : null;
        } catch (IOException noUv) {
            versions = null;
        }
    }

    static List<String> command(String... args) {
        List<String> command = new ArrayList<>(Arrays.asList("uv", "run", "--offline", "--no-project", "--with",
                "pynng", "python", script.toString()));
        command.addAll(Arrays.asList(args));
        return command;
    }

    static void assume() {
        Assumptions.assumeTrue(versions != null, FILL_IT);
    }

    /** The C library's side of one scenario: its lines, and its end. */
    static final class Peer {
        final Process process;
        final BufferedReader lines;
        final File stderr;

        Peer(String scenario, String url) throws IOException {
            stderr = File.createTempFile("weida-nng-pynng-", ".err");
            process = new ProcessBuilder(command(scenario, url)).redirectError(stderr).start();
            lines = new BufferedReader(new InputStreamReader(process.getInputStream(), UTF_8));
        }

        String failure() throws IOException {
            return new String(Files.readAllBytes(stderr.toPath()), UTF_8);
        }

        String line() throws IOException {
            String line = lines.readLine();
            if (line == null) {
                throw new AssertionError("the peer said nothing more: " + failure());
            }
            return line;
        }

        /** {@code future}'s value, or the peer's failure if that comes first. */
        <T> T during(String what, CompletableFuture<T> future) throws Exception {
            while (true) {
                try {
                    return future.get(100, TimeUnit.MILLISECONDS);
                } catch (TimeoutException e) {
                    if (!process.isAlive() && process.exitValue() != 0) {
                        throw new AssertionError("the peer failed while awaiting " + what + ": " + failure());
                    }
                }
            }
        }

        /** Ends the peer's input (it closes its socket) and waits for it to exit cleanly. */
        void finish() throws Exception {
            process.getOutputStream().close();
            while (!process.waitFor(10, TimeUnit.SECONDS)) {
                System.err.println("still waiting for the pynng peer to exit");
            }
            assertEquals(0, process.exitValue(), failure());
        }
    }

    /** A loopback address nobody listens on, released before it is used: the C library's listeners take a concrete port. */
    static String freeUrl() throws IOException {
        try (ServerSocket socket = new ServerSocket(0, 1, InetAddress.getByName("127.0.0.1"))) {
            return "tcp://127.0.0.1:" + socket.getLocalPort();
        }
    }

    @Test
    void theCLibraryIsTheOneThisTestClaims() {
        assume();
        String[] parts = versions.split(" ");
        assertEquals(2, parts.length, versions);
        assertTrue(parts[1].startsWith("1."), "an NNG 1.x C library, not " + parts[1]);
    }

    @Test
    void aRequestFromTheCLibraryIsAnsweredByThisPackage() throws Exception {
        assume();
        // This package bound, NNG dialling.
        try (Context ctx = new Context(); RepSocket server = new RepSocket(ctx)) {
            String url = server.listen("tcp://127.0.0.1:0", WAIT, UNIT);
            Peer c = new Peer("req-dial", url);
            assertEquals("from C", text(c.during("the request", server.recvAsync())));
            server.send(bytes("from Java"), WAIT, UNIT);
            assertEquals("from Java", c.line());
            c.finish();
        }
    }

    @Test
    void aRequestFromThisPackageIsAnsweredByTheCLibrary() throws Exception {
        assume();
        // NNG bound, this package dialling.
        String url = freeUrl();
        Peer c = new Peer("rep-listen", url);
        assertEquals("ready", c.line());
        try (Context ctx = new Context(); ReqSocket client = new ReqSocket(ctx)) {
            client.dial(url, WAIT, UNIT);
            client.send(bytes("ping"), WAIT, UNIT);
            assertEquals("re:ping", text(c.during("the reply", client.recvAsync())));
            c.finish();
        }
    }

    @Test
    void aPublicationFromTheCLibraryIsFilteredByThisSubscriber() throws Exception {
        assume();
        String url = freeUrl();
        Peer c = new Peer("pub-listen", url);
        assertEquals("ready", c.line());
        try (Context ctx = new Context(); SubSocket subscriber = new SubSocket(ctx,
                SocketOptions.builder().subscribe(bytes("weather.")).build())) {
            subscriber.dial(url, WAIT, UNIT);
            // The peer publishes once it has the pipe: "sports.result", then
            // "weather.rain".
            assertEquals("weather.rain", text(c.during("the publication", subscriber.recvAsync())));
            assertEquals(1, subscriber.discarded());
            c.finish();
        }
    }

    @Test
    void workPushedByThisPackageIsPulledByTheCLibrary() throws Exception {
        assume();
        String url = freeUrl();
        Peer c = new Peer("pull-listen", url);
        assertEquals("ready", c.line());
        try (Context ctx = new Context(); PushSocket pusher = new PushSocket(ctx)) {
            pusher.dial(url, WAIT, UNIT);
            pusher.send(bytes("task"), WAIT, UNIT);
            assertEquals("task", c.line());
            c.finish();
        }
    }

    @Test
    void aSurveyFromTheCLibraryIsAnsweredByThisRespondent() throws Exception {
        assume();
        String url = freeUrl();
        Peer c = new Peer("surveyor-listen", url);
        assertEquals("ready", c.line());
        try (Context ctx = new Context(); RespondentSocket respondent = new RespondentSocket(ctx)) {
            respondent.dial(url, WAIT, UNIT);
            assertEquals("who is there", text(c.during("the survey", respondent.recvAsync())));
            respondent.send(bytes("here"), WAIT, UNIT);
            assertEquals("here", c.line());
            c.finish();
        }
    }
}
