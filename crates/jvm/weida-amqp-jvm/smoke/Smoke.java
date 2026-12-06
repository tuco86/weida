import static java.nio.charset.StandardCharsets.US_ASCII;
import static java.nio.charset.StandardCharsets.UTF_8;

import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.TimeUnit;

import net.doodleshnookie.weida.amqp.Amqp;
import net.doodleshnookie.weida.amqp.AmqpException;
import net.doodleshnookie.weida.amqp.AmqpValue;
import net.doodleshnookie.weida.amqp.ConnectOptions;
import net.doodleshnookie.weida.amqp.Connection;
import net.doodleshnookie.weida.amqp.Link;
import net.doodleshnookie.weida.amqp.Message;
import net.doodleshnookie.weida.amqp.Outcome;
import net.doodleshnookie.weida.amqp.Role;
import net.doodleshnookie.weida.amqp.Sections;
import net.doodleshnookie.weida.amqp.Session;

/**
 * What the jar must do on its own: load the JNI library and libweida_amqp
 * it carries for this platform, extracted into the cache directory. Checks
 * that the jar's Implementation-Version and WEIDA_WORKSPACE_VERSION are the
 * version of the library it loaded and that it opened its own library (no
 * weida-native-full is on the class path); then the codec, a message's
 * sections and a refusal, a connect to a closed port that fails with a
 * named failure rather than hanging, and a send against a scripted peer
 * (open, begin, attach, one transfer accepted, close): the Python package's
 * smoke.py, the JavaScript package's smoke.mjs.
 *
 * <p>Usage: WEIDA_WORKSPACE_VERSION=<version> java --enable-native-access=ALL-UNNAMED
 * -cp weida-amqp-jvm.jar:weida-jvm-core.jar smoke/Smoke.java
 */
public class Smoke {
    static final long WAIT = 10;
    static final TimeUnit UNIT = TimeUnit.SECONDS;

    public static void main(String[] args) throws Exception {
        String version = Amqp.version();
        String jarVersion = Amqp.class.getPackage().getImplementationVersion();
        if (!version.equals(jarVersion) || !version.equals(System.getenv("WEIDA_WORKSPACE_VERSION"))) {
            throw new IllegalStateException("the jar is " + jarVersion + ", libweida_amqp " + version
                    + ", the workspace " + System.getenv("WEIDA_WORKSPACE_VERSION"));
        }
        Path path = Path.of(Amqp.libraryPath());
        if (!Files.isRegularFile(path) || !path.getFileName().toString().startsWith("libweida_amqp.")) {
            throw new IllegalStateException("weida-amqp opened " + path + ", not the libweida_amqp its jar carries");
        }

        // The codec, a message's sections and a refusal: no socket.
        check(AmqpValue.decode(AmqpValue.encode(List.of(1L, "two"))).equals(List.of(1L, "two")), "a round trip");
        Sections sections = Sections.decode(Message.data("x".getBytes(UTF_8)).subject("s").build().encode());
        check("s".equals(sections.properties().subject()), "a message's sections read back");
        expect("Configuration", () -> ConnectOptions.builder().maxFrameSize(511).build());

        // A closed port: a named failure, not a hang.
        int closed;
        try (ServerSocket probe = new ServerSocket(0, 1, InetAddress.getByName("127.0.0.1"))) {
            closed = probe.getLocalPort();
        }
        AmqpException refused = expect(null, () -> Amqp.connect("127.0.0.1", closed,
                ConnectOptions.builder().handshakeTimeout(5, UNIT).build(), WAIT, UNIT));
        check(!refused.kind().equals("AmqpError"), "the refused connect is named: " + refused.kind());

        // A send against a scripted peer.
        try (ServerSocket listener = new ServerSocket(0, 1, InetAddress.getByName("127.0.0.1"))) {
            Thread peer = new Thread(() -> serve(listener), "smoke-peer");
            peer.setDaemon(true);
            peer.start();
            try (Connection connection = Amqp.connect("127.0.0.1", listener.getLocalPort(), WAIT, UNIT);
                    Session session = connection.begin(WAIT, UNIT);
                    Link sender = session.attach("smoke", Role.SENDER, "q", WAIT, UNIT)) {
                Outcome outcome = sender.send("hello".getBytes(UTF_8), WAIT, UNIT);
                check(outcome.name().equals("accepted"), "the outcome " + outcome);
                connection.close(WAIT, UNIT);
                check(connection.closed(WAIT, UNIT).equals("closed"), "the connection closed in order");
            }
        }
        System.out.println("jvm smoke: ok libweida_amqp " + version);
    }

    interface Body {
        void run() throws Exception;
    }

    static void check(boolean ok, String what) {
        if (!ok) {
            throw new IllegalStateException("smoke: " + what);
        }
    }

    /** The AmqpException {@code body} throws, of {@code kind} unless that is null. */
    static AmqpException expect(String kind, Body body) throws Exception {
        try {
            body.run();
        } catch (AmqpException e) {
            if (kind != null && !kind.equals(e.kind())) {
                throw new IllegalStateException("smoke: expected " + kind + ", got " + e.kind(), e);
            }
            return e;
        }
        throw new IllegalStateException("smoke: expected " + kind + ", nothing was thrown");
    }

    // ---- the scripted peer: just enough of Part 2 for one send ----

    static byte[] cat(byte[]... parts) {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        for (byte[] part : parts) {
            out.write(part, 0, part.length);
        }
        return out.toByteArray();
    }

    static byte[] b(int... values) {
        byte[] out = new byte[values.length];
        for (int i = 0; i < values.length; i++) {
            out[i] = (byte) values[i];
        }
        return out;
    }

    static byte[] u32(long n) {
        return b((int) (n >>> 24), (int) (n >>> 16), (int) (n >>> 8), (int) n);
    }

    static byte[] str(String text) {
        byte[] octets = text.getBytes(UTF_8);
        return cat(b(0xa1, octets.length), octets);
    }

    static byte[] uint(long n) {
        return cat(b(0x70), u32(n));
    }

    static byte[] described(int code, byte[]... items) {
        byte[] body = cat(items);
        return cat(b(0x00, 0x53, code, 0xd0), u32(body.length + 4L), u32(items.length), body);
    }

    static byte[] frame(int channel, byte[] body) {
        return cat(u32(8L + body.length), b(2, 0, channel >> 8, channel & 0xff), body);
    }

    /** The descriptor code of the next performative, empty frames passed over; its body in {@code body[0]}. */
    static int next(DataInputStream in, byte[][] body) throws IOException {
        while (true) {
            byte[] head = new byte[8];
            in.readFully(head);
            long size = ((head[0] & 0xffL) << 24) | ((head[1] & 0xff) << 16) | ((head[2] & 0xff) << 8)
                    | (head[3] & 0xff);
            byte[] rest = new byte[(int) size - 8];
            in.readFully(rest);
            if (rest.length > 0) {
                body[0] = rest;
                return rest[2] & 0xff;
            }
        }
    }

    /** One connection: open, begin, attach as the receiver, credit, accept the transfer, answer the close. */
    static void serve(ServerSocket listener) {
        byte[] header = "AMQP\0\1\0\0".getBytes(US_ASCII);
        try (Socket socket = listener.accept()) {
            DataInputStream in = new DataInputStream(socket.getInputStream());
            OutputStream out = socket.getOutputStream();
            byte[] got = new byte[8];
            in.readFully(got);
            if (!Arrays.equals(got, header)) {
                return;
            }
            out.write(header);
            byte[][] body = new byte[1][];
            while (true) {
                int code = next(in, body);
                if (code == 0x10) {
                    out.write(frame(0, described(0x10, str("smoke-peer"))));
                } else if (code == 0x11) {
                    out.write(frame(0, described(0x11, b(0x60, 0, 0), uint(0), uint(100), uint(100))));
                } else if (code == 0x12) {
                    // The answering attach (a receiver: role true), then credit.
                    out.write(frame(0, described(0x12, str("smoke"), uint(0), b(0x41), b(0x50, 2), b(0x50, 0),
                            described(0x28, str("q")), described(0x29, str("q")))));
                    out.write(frame(0, described(0x13, uint(0), uint(100), uint(0), uint(100), uint(0), uint(0),
                            uint(1))));
                } else if (code == 0x14) {
                    // Accepted, settled.
                    out.write(frame(0, described(0x15, b(0x41), uint(0), b(0x40), b(0x41), described(0x24))));
                } else if (code == 0x18) {
                    out.write(frame(0, described(0x18)));
                    out.flush();
                    return;
                }
                out.flush();
            }
        } catch (IOException gone) {
            // The client went.
        }
    }
}
