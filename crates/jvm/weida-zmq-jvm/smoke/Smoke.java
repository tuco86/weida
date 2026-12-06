import static java.nio.charset.StandardCharsets.UTF_8;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.TimeUnit;

import net.doodleshnookie.weida.zmq.Context;
import net.doodleshnookie.weida.zmq.CurveKey;
import net.doodleshnookie.weida.zmq.Multipart;
import net.doodleshnookie.weida.zmq.PullSocket;
import net.doodleshnookie.weida.zmq.PushSocket;
import net.doodleshnookie.weida.zmq.RepSocket;
import net.doodleshnookie.weida.zmq.ReqSocket;
import net.doodleshnookie.weida.zmq.SocketOptions;
import net.doodleshnookie.weida.zmq.Zmq;
import net.doodleshnookie.weida.zmq.ZmqException;

/**
 * What the jar must do on its own: load the JNI library and libweida_zmq it
 * carries for this platform, extracted into the cache directory. Checks
 * that the jar's Implementation-Version and WEIDA_WORKSPACE_VERSION are the
 * version of the library it loaded and that it opened its own library (no
 * weida-native-full is on the class path); then the option table and a
 * refusal, a CURVE key pair, a REQ/REP round trip over tcp, the caller's
 * own timeout as an EAGAIN that says it expired, and a PUSH/PULL pair over
 * inproc: the Python package's smoke.py, the JavaScript package's smoke.mjs.
 *
 * <p>Usage: WEIDA_WORKSPACE_VERSION=<version> java --enable-native-access=ALL-UNNAMED
 * -cp weida-zmq-jvm.jar:weida-jvm-core.jar smoke/Smoke.java
 */
public class Smoke {
    static final long WAIT = 10;
    static final TimeUnit UNIT = TimeUnit.SECONDS;

    public static void main(String[] args) throws Exception {
        String version = Zmq.version();
        String jarVersion = Zmq.class.getPackage().getImplementationVersion();
        if (!version.equals(jarVersion) || !version.equals(System.getenv("WEIDA_WORKSPACE_VERSION"))) {
            throw new IllegalStateException("the jar is " + jarVersion + ", libweida_zmq " + version
                    + ", the workspace " + System.getenv("WEIDA_WORKSPACE_VERSION"));
        }
        Path path = Path.of(Zmq.libraryPath());
        if (!Files.isRegularFile(path) || !path.getFileName().toString().startsWith("libweida_zmq.")) {
            throw new IllegalStateException("weida-zmq opened " + path + ", not the libweida_zmq its jar carries");
        }

        // The table and the values: no socket.
        check(Zmq.OPTIONS.size() == 98, "the option table has " + Zmq.OPTIONS.size() + " rows");
        try (SocketOptions options = new SocketOptions()) {
            ZmqException refused = expect("EINVAL", () -> options.set("ZMQ_TOS", 1));
            check(refused.getMessage().contains("ZMQ_TOS"), "the refusal names its option: " + refused.getMessage());
        }
        CurveKey.Pair pair = Zmq.curveKeypair();
        check(pair.secretKey().publicKey().equals(pair.publicKey()), "a secret key derives its public key");

        try (Context context = new Context(); RepSocket server = new RepSocket(context);
                ReqSocket client = new ReqSocket(context)) {
            // A round trip over tcp.
            client.connect(server.bind("tcp://127.0.0.1:0", WAIT, UNIT), WAIT, UNIT);
            client.send(Multipart.of("Hello".getBytes(UTF_8)), WAIT, UNIT);
            Multipart request = server.recv(WAIT, UNIT);
            check(new String(request.frame(0), UTF_8).equals("Hello"), "received " + request);
            check(server.send(Multipart.of("World".getBytes(UTF_8)), WAIT, UNIT).queued(), "the reply was queued");
            Multipart reply = client.recv(WAIT, UNIT);
            check(new String(reply.frame(0), UTF_8).equals("World"), "received " + reply);

            // inproc, the caller's own timeout (not the library's), and close.
            try (PullSocket sink = new PullSocket(context); PushSocket source = new PushSocket(context)) {
                source.connect(sink.bind("inproc://smoke", WAIT, UNIT), WAIT, UNIT);
                source.send(Multipart.of("task".getBytes(UTF_8)), WAIT, UNIT);
                check(new String(sink.recv(WAIT, UNIT).frame(0), UTF_8).equals("task"), "the task arrived");
                ZmqException expired = expect("EAGAIN", () -> sink.recv(50, TimeUnit.MILLISECONDS));
                check(expired.expired(), "the caller's timeout says it expired");
                sink.close();
                expect("ENOTSOCK", sink::recvNowait);
            }
        }
        System.out.println("jvm smoke: ok libweida_zmq " + version);
    }

    interface Body {
        void run() throws Exception;
    }

    static void check(boolean ok, String what) {
        if (!ok) {
            throw new IllegalStateException("smoke: " + what);
        }
    }

    /** The ZmqException {@code body} throws, of {@code kind}. */
    static ZmqException expect(String kind, Body body) throws Exception {
        try {
            body.run();
        } catch (ZmqException e) {
            if (!kind.equals(e.kind())) {
                throw new IllegalStateException("smoke: expected " + kind + ", got " + e.kind(), e);
            }
            return e;
        }
        throw new IllegalStateException("smoke: expected " + kind + ", nothing was thrown");
    }
}
