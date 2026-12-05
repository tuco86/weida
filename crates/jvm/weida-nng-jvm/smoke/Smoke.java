import static java.nio.charset.StandardCharsets.UTF_8;

import java.net.InetAddress;
import java.net.ServerSocket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import net.doodleshnookie.weida.nng.Broadcast;
import net.doodleshnookie.weida.nng.Context;
import net.doodleshnookie.weida.nng.Message;
import net.doodleshnookie.weida.nng.Nng;
import net.doodleshnookie.weida.nng.NngException;
import net.doodleshnookie.weida.nng.PipeEvent;
import net.doodleshnookie.weida.nng.PipeEvents;
import net.doodleshnookie.weida.nng.PushSocket;
import net.doodleshnookie.weida.nng.RepSocket;
import net.doodleshnookie.weida.nng.ReqSocket;
import net.doodleshnookie.weida.nng.RespondentSocket;
import net.doodleshnookie.weida.nng.SocketOptions;
import net.doodleshnookie.weida.nng.SurveyorSocket;

/**
 * What the jar must do on its own: load the JNI library and libweida_nng it
 * carries for this platform, extracted into the cache directory. Checks that
 * the jar's Implementation-Version and WEIDA_WORKSPACE_VERSION are the
 * version of the library it loaded and that it opened its own library (no
 * weida-native-full is on the class path); then the values, the option table
 * and the refusals, a REQ/REP round trip over inproc with its pipe gated by
 * the pipe-event stream, a cancelled receive that loses nothing, the same
 * round trip over loopback TCP, a survey, and a dial to a closed port that
 * fails with a named failure rather than hanging: the Python package's
 * smoke.py, the JavaScript package's smoke.mjs.
 *
 * <p>Usage: WEIDA_WORKSPACE_VERSION=<version> java --enable-native-access=ALL-UNNAMED
 * -cp weida-nng-jvm.jar:weida-jvm-core.jar smoke/Smoke.java
 */
public class Smoke {
    static final long WAIT = 10;
    static final TimeUnit UNIT = TimeUnit.SECONDS;

    public static void main(String[] args) throws Exception {
        String version = Nng.version();
        String jarVersion = Nng.class.getPackage().getImplementationVersion();
        if (!version.equals(jarVersion) || !version.equals(System.getenv("WEIDA_WORKSPACE_VERSION"))) {
            throw new IllegalStateException("the jar is " + jarVersion + ", libweida_nng " + version
                    + ", the workspace " + System.getenv("WEIDA_WORKSPACE_VERSION"));
        }
        Path path = Path.of(Nng.libraryPath());
        if (!Files.isRegularFile(path) || !path.getFileName().toString().startsWith("libweida_nng.")) {
            throw new IllegalStateException("weida-nng opened " + path + ", not the libweida_nng its jar carries");
        }

        // The values, the option table and the refusals: no socket.
        check(new Message("b".getBytes(UTF_8), "h".getBytes(UTF_8)).equals(
                new Message("b".getBytes(UTF_8), "h".getBytes(UTF_8))), "messages compare by value");
        check(Nng.OPTIONS.size() == 50, "the option table has " + Nng.OPTIONS.size() + " rows");
        check(Nng.PROTOCOLS.size() == 11, "the protocols are " + Nng.PROTOCOLS.keySet());
        expect("EINVAL", () -> SocketOptions.builder().maxTtl(0).build());

        try (Context context = Context.builder().workerThreads(1).build()) {
            expect("ENOTSUP", () -> new ReqSocket(context, SocketOptions.builder().sendDepth(4).build()));

            // REQ/REP over inproc, the dialler's pipe admitted by its gate
            // while the dial is awaited.
            try (RepSocket server = new RepSocket(context); ReqSocket client = new ReqSocket(context)) {
                String url = server.listen("inproc://smoke-" + UUID.randomUUID(), WAIT, UNIT);
                PipeEvents events = client.pipeEvents();
                CompletableFuture<PipeEvent> question = events.nextEventAsync();
                CompletableFuture<String> dialling = client.dialAsync(url);
                PipeEvent event = question.get(WAIT, UNIT);
                check(event.kind() == PipeEvent.Kind.ADD_PRE, "the first event is " + event.kind());
                event.accept();
                dialling.get(WAIT, UNIT);
                events.close();
                roundTrip(server, client);

                // A cancelled receive loses nothing.
                CompletableFuture<byte[]> waiting = server.recvAsync();
                check(waiting.cancel(false), "the receive was cancelled");
                client.send("after the cancel".getBytes(UTF_8), WAIT, UNIT);
                check(new String(server.recv(WAIT, UNIT), UTF_8).equals("after the cancel"), "the next receive");
            }

            // The same over loopback TCP, and a survey.
            try (RepSocket server = new RepSocket(context); ReqSocket client = new ReqSocket(context)) {
                client.dial(server.listen("tcp://127.0.0.1:0", WAIT, UNIT), WAIT, UNIT);
                roundTrip(server, client);
            }
            try (SurveyorSocket surveyor = new SurveyorSocket(context,
                    SocketOptions.builder().surveyTime(5, UNIT).build());
                    RespondentSocket respondent = new RespondentSocket(context)) {
                respondent.dial(surveyor.listen("tcp://127.0.0.1:0", WAIT, UNIT), WAIT, UNIT);
                while (surveyor.pipeCount() == 0) {
                    Thread.sleep(5);
                }
                surveyor.send("who is there".getBytes(UTF_8), WAIT, UNIT);
                check(new String(respondent.recv(WAIT, UNIT), UTF_8).equals("who is there"), "the survey");
                respondent.send("here".getBytes(UTF_8), WAIT, UNIT);
                check(new String(surveyor.recv(WAIT, UNIT), UTF_8).equals("here"), "the answer");
            }

            // A closed port: a named failure, not a hang.
            int closed;
            try (ServerSocket probe = new ServerSocket(0, 1, InetAddress.getByName("127.0.0.1"))) {
                closed = probe.getLocalPort();
            }
            try (PushSocket pusher = new PushSocket(context)) {
                expect("ECONNREFUSED", () -> pusher.dial("tcp://127.0.0.1:" + closed, WAIT, UNIT));
                check(pusher.pipeCount() == 0, "nothing connected");
            }
            Broadcast none = new Broadcast(0, 0);
            check(none.equals(new Broadcast(0, 0)), "broadcasts compare by value");
        }
        System.out.println("jvm smoke: ok libweida_nng " + version);
    }

    static void roundTrip(RepSocket server, ReqSocket client) throws Exception {
        client.send("Hello".getBytes(UTF_8), WAIT, UNIT);
        check(new String(server.recv(WAIT, UNIT), UTF_8).equals("Hello"), "the request");
        server.send("World".getBytes(UTF_8), WAIT, UNIT);
        check(new String(client.recv(WAIT, UNIT), UTF_8).equals("World"), "the reply");
    }

    interface Body {
        void run() throws Exception;
    }

    static void check(boolean ok, String what) {
        if (!ok) {
            throw new IllegalStateException("smoke: " + what);
        }
    }

    /** The NngException {@code body} throws, of {@code kind}. */
    static NngException expect(String kind, Body body) throws Exception {
        try {
            body.run();
        } catch (NngException e) {
            if (!kind.equals(e.kind())) {
                throw new IllegalStateException("smoke: expected " + kind + ", got " + e.kind(), e);
            }
            return e;
        }
        throw new IllegalStateException("smoke: expected " + kind + ", nothing was thrown");
    }
}
