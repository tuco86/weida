package net.doodleshnookie.weida.zmq;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.Writer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;

/**
 * libzmq as the interop peer, through pyzmq in a Python subprocess: the
 * reference the Python package's interop suite runs against, and the
 * JavaScript package's pyzmq.js in Java. Which Python: the one
 * {@code WEIDA_ZMQ_PYTHON} names (a command line, words split on spaces),
 * else {@code uv run --offline --no-project --with pyzmq python}, which
 * answers only from uv's cache, so a test run never downloads. Where neither
 * imports zmq, every interop test is aborted by its assumption with the
 * command that makes one available.
 *
 * <p>The peer reads one request per line on stdin and answers one line on
 * stdout, words separated by tabs, frames as hex joined by commas; a blocking
 * receive blocks the peer only.
 */
final class Pyzmq implements AutoCloseable {
    /** The peer, the JavaScript package's pyzmq_peer.py in this line protocol. */
    static final String PEER = """
            import sys
            import zmq
            import zmq.auth
            from zmq.auth.thread import ThreadAuthenticator

            BYTES = {"curve_serverkey", "curve_publickey", "curve_secretkey", "plain_username", "plain_password"}

            def frames(text):
                return [bytes.fromhex(f) for f in text.split(",")]

            def main():
                context = zmq.Context()
                sockets = {}
                auth = None
                try:
                    for line in sys.stdin:
                        op, *args = line.rstrip("\\n").split("\\t")
                        try:
                            answer = []
                            if op == "socket":
                                socket = context.socket(getattr(zmq, args[0]))
                                # libzmq's own blocking calls wait without a limit, as the tests' do.
                                socket.setsockopt(zmq.RCVTIMEO, -1)
                                socket.setsockopt(zmq.SNDTIMEO, -1)
                                socket.setsockopt(zmq.LINGER, 0)
                                sockets[len(sockets) + 1] = socket
                                answer = [str(len(sockets))]
                            elif op == "auth_plain":
                                auth = ThreadAuthenticator(context)
                                auth.start()
                                auth.configure_plain(domain="*", passwords={args[0]: args[1]})
                            elif op == "auth_curve_any":
                                auth = ThreadAuthenticator(context)
                                auth.start()
                                auth.configure_curve(domain="*", location=zmq.auth.CURVE_ALLOW_ANY)
                            elif op == "close":
                                pass
                            else:
                                socket = sockets[int(args[0])]
                                if op == "bind":
                                    socket.bind("tcp://127.0.0.1:0")
                                    answer = [socket.getsockopt(zmq.LAST_ENDPOINT).decode()]
                                elif op == "connect":
                                    socket.connect(args[1])
                                elif op == "subscribe":
                                    socket.setsockopt(zmq.SUBSCRIBE, bytes.fromhex(args[1]))
                                elif op == "set":
                                    name, value = args[1], args[2]
                                    setattr(socket, name, bytes.fromhex(value) if name in BYTES else int(value))
                                elif op == "send":
                                    socket.send_multipart(frames(args[1]))
                                elif op == "try_recv":
                                    ready = socket.poll(50)
                                    answer = [",".join(f.hex() for f in socket.recv_multipart()) if ready else "-"]
                                elif op == "recv":
                                    answer = [",".join(f.hex() for f in socket.recv_multipart())]
                                else:
                                    raise ValueError("unknown request " + op)
                            sys.stdout.write("\\t".join(["ok"] + answer) + "\\n")
                        except Exception as error:  # reported to the test
                            sys.stdout.write("error\\t" + type(error).__name__ + ": " + str(error) + "\\n")
                        sys.stdout.flush()
                        if op == "close":
                            break
                finally:
                    if auth is not None:
                        auth.stop()
                    context.destroy(linger=0)

            main()
            """;

    static List<String> command() {
        String named = System.getenv("WEIDA_ZMQ_PYTHON");
        if (named != null && !named.isBlank()) {
            return Arrays.asList(named.trim().split(" +"));
        }
        return List.of("uv", "run", "--offline", "--no-project", "--with", "pyzmq", "python");
    }

    /** pyzmq's and libzmq's versions and whether CURVE is there, or {@code null} where no Python imports zmq. */
    static final String[] PROBE = probe();

    private static String[] probe() {
        List<String> command = new ArrayList<>(command());
        command.add("-c");
        command.add("import zmq; print(zmq.__version__, zmq.zmq_version(), int(zmq.has('curve')))");
        try {
            Process process = new ProcessBuilder(command).redirectErrorStream(true).start();
            String last = null;
            try (BufferedReader out = new BufferedReader(new InputStreamReader(process.getInputStream(), UTF_8))) {
                for (String line = out.readLine(); line != null; line = out.readLine()) {
                    last = line;
                }
            }
            if (process.waitFor() != 0 || last == null) {
                return null;
            }
            String[] words = last.trim().split(" ");
            return words.length == 3 ? words : null;
        } catch (IOException e) {
            return null;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return null;
        }
    }

    /** Aborts the test where pyzmq is absent, naming what makes it present. */
    static void assume() {
        assumeTrue(PROBE != null, "pyzmq is absent: set WEIDA_ZMQ_PYTHON to a Python that imports zmq, or put pyzmq "
                + "in uv's cache once with: uv run --no-project --with pyzmq python -c 'import zmq'");
    }

    /** The same, for a test that also needs libzmq's CURVE (libsodium). */
    static void assumeCurve() {
        assume();
        assumeTrue(PROBE[2].equals("1"), "the installed libzmq has no CURVE; it needs libsodium");
    }

    private final Process process;
    private final Writer in;
    private final BufferedReader out;
    private final Path script;

    Pyzmq() throws IOException {
        script = Files.createTempFile("weida-zmq-jvm-pyzmq-peer", ".py");
        Files.writeString(script, PEER);
        List<String> command = new ArrayList<>(command());
        command.add(script.toString());
        process = new ProcessBuilder(command).redirectError(ProcessBuilder.Redirect.INHERIT).start();
        in = new java.io.OutputStreamWriter(process.getOutputStream(), UTF_8);
        out = new BufferedReader(new InputStreamReader(process.getInputStream(), UTF_8));
    }

    /** Sends one request and returns the words of its answer; a failure in the peer fails the test. */
    synchronized String[] request(String... words) throws IOException {
        in.write(String.join("\t", words) + "\n");
        in.flush();
        String line = out.readLine();
        if (line == null) {
            throw new AssertionError("the pyzmq peer ended before answering " + String.join(" ", words));
        }
        String[] answer = line.split("\t", -1);
        if (!answer[0].equals("ok")) {
            throw new AssertionError("pyzmq: " + line);
        }
        return Arrays.copyOfRange(answer, 1, answer.length);
    }

    Foreign socket(String kind) throws IOException {
        return new Foreign(this, request("socket", kind)[0], kind);
    }

    @Override
    public void close() throws IOException {
        try {
            request("close");
            process.waitFor();
        } catch (InterruptedException e) {
            process.destroy();
            Thread.currentThread().interrupt();
        } finally {
            Files.deleteIfExists(script);
        }
    }

    static String hex(byte[] frame) {
        return HexFormat.of().formatHex(frame);
    }

    static String hex(Multipart message) {
        List<String> frames = new ArrayList<>();
        for (byte[] frame : message) {
            frames.add(hex(frame));
        }
        return String.join(",", frames);
    }

    static Multipart unhex(String text) {
        List<byte[]> frames = new ArrayList<>();
        for (String frame : text.split(",", -1)) {
            frames.add(HexFormat.of().parseHex(frame));
        }
        return new Multipart(frames);
    }

    /** A socket of the pyzmq peer. */
    static final class Foreign {
        final Pyzmq peer;
        final String id;
        final String kind;

        Foreign(Pyzmq peer, String id, String kind) {
            this.peer = peer;
            this.id = id;
            this.kind = kind;
        }

        String bind() throws IOException {
            return peer.request("bind", id)[0];
        }

        void connect(String endpoint) throws IOException {
            peer.request("connect", id, endpoint);
        }

        void subscribe(byte[] prefix) throws IOException {
            peer.request("subscribe", id, hex(prefix));
        }

        /** A socket attribute of pyzmq's ({@code plain_server}, {@code curve_secretkey}, ...). */
        void set(String name, byte[] value) throws IOException {
            peer.request("set", id, name, hex(value));
        }

        void set(String name, int value) throws IOException {
            peer.request("set", id, name, String.valueOf(value));
        }

        void send(Multipart message) throws IOException {
            peer.request("send", id, hex(message));
        }

        Multipart recv() throws IOException {
            return unhex(peer.request("recv", id)[0]);
        }

        /** The next message if one arrives within 50 ms, else {@code null}. */
        Multipart tryRecv() throws IOException {
            String frames = peer.request("try_recv", id)[0];
            return frames.equals("-") ? null : unhex(frames);
        }
    }
}
