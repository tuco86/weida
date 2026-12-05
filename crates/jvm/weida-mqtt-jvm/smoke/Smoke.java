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
import java.util.List;
import java.util.concurrent.TimeUnit;

import net.doodleshnookie.weida.mqtt.Client;
import net.doodleshnookie.weida.mqtt.Completion;
import net.doodleshnookie.weida.mqtt.ConnectOptions;
import net.doodleshnookie.weida.mqtt.Connection;
import net.doodleshnookie.weida.mqtt.Context;
import net.doodleshnookie.weida.mqtt.Delivery;
import net.doodleshnookie.weida.mqtt.Message;
import net.doodleshnookie.weida.mqtt.Mqtt;
import net.doodleshnookie.weida.mqtt.MqttException;
import net.doodleshnookie.weida.mqtt.Session;
import net.doodleshnookie.weida.mqtt.Subscription;

/**
 * What the jar must do on its own: load the JNI library and libweida_mqtt
 * it carries for this platform, extracted into the cache directory. Checks
 * that the jar's Implementation-Version and WEIDA_WORKSPACE_VERSION are the
 * version of the library it loaded and that it opened its own library (no
 * weida-native-full is on the class path); then the values, the matcher and
 * the refusals, a session and a context, a connect to a closed port that
 * fails with a named failure rather than hanging, and a round trip against
 * a scripted broker (CONNECT, SUBSCRIBE, one PUBLISH, DISCONNECT): the
 * Python package's smoke.py, the JavaScript package's smoke.mjs.
 *
 * <p>Usage: WEIDA_WORKSPACE_VERSION=<version> java --enable-native-access=ALL-UNNAMED
 * -cp weida-mqtt-jvm.jar:weida-jvm-core.jar smoke/Smoke.java
 */
public class Smoke {
    static final long WAIT = 10;
    static final TimeUnit UNIT = TimeUnit.SECONDS;

    public static void main(String[] args) throws Exception {
        String version = Mqtt.version();
        String jarVersion = Mqtt.class.getPackage().getImplementationVersion();
        if (!version.equals(jarVersion) || !version.equals(System.getenv("WEIDA_WORKSPACE_VERSION"))) {
            throw new IllegalStateException("the jar is " + jarVersion + ", libweida_mqtt " + version
                    + ", the workspace " + System.getenv("WEIDA_WORKSPACE_VERSION"));
        }
        Path path = Path.of(Mqtt.libraryPath());
        if (!Files.isRegularFile(path) || !path.getFileName().toString().startsWith("libweida_mqtt.")) {
            throw new IllegalStateException("weida-mqtt opened " + path + ", not the libweida_mqtt its jar carries");
        }

        // The values, the matcher and the refusals: no socket.
        check(Mqtt.matches("sport/#", "sport"), "sport/# matches sport");
        check(!Mqtt.matches("+", "/finance"), "+ does not match /finance");
        expect("InvalidTopic", () -> Mqtt.checkTopicFilter("a/#/b"));
        expect("Configuration", () -> ConnectOptions.builder("c").receiveMaximum(0).build());
        try (Session session = new Session("smoke")) {
            check(session.isEmpty() && session.clientId().equals("smoke"), "a fresh session is empty");
        }

        try (Context context = new Context(1)) {
            // A closed port: a named failure, not a hang.
            int closed;
            try (ServerSocket probe = new ServerSocket(0, 1, InetAddress.getByName("127.0.0.1"))) {
                closed = probe.getLocalPort();
            }
            MqttException refused = expect(null, () -> context.connect("127.0.0.1:" + closed,
                    ConnectOptions.builder("smoke").connectTimeout(5, TimeUnit.SECONDS).build(), WAIT, UNIT));
            check(!refused.kind().equals("MqttError"), "the refused connect is named: " + refused.kind());

            // A round trip against a scripted broker.
            try (ServerSocket listener = new ServerSocket(0, 1, InetAddress.getByName("127.0.0.1"))) {
                Thread broker = new Thread(() -> serve(listener), "smoke-broker");
                broker.setDaemon(true);
                broker.start();
                try (Connection connection = context.connect("127.0.0.1:" + listener.getLocalPort(),
                        ConnectOptions.builder("smoke").build(), WAIT, UNIT)) {
                    Client client = connection.client();
                    List<Integer> granted = client.subscribe(List.of(new Subscription("smoke/+", 1)), WAIT, UNIT);
                    check(granted.equals(List.of(1)), "granted " + granted);
                    Delivery delivery = connection.events().receive(WAIT, UNIT);
                    check(delivery.topic().equals("smoke/t") && new String(delivery.payload(), UTF_8).equals("hello"),
                            "delivered " + delivery);
                    Completion sent = client.publish(new Message("smoke/out", "x".getBytes(UTF_8)), WAIT, UNIT);
                    check(sent.kind() == Completion.Kind.SENT, "published " + sent);
                    client.disconnect(WAIT, UNIT);
                    check(connection.events().receive(WAIT, UNIT) == null, "the stream ends in order");
                }
            }
        }
        System.out.println("jvm smoke: ok libweida_mqtt " + version);
    }

    interface Body {
        void run() throws Exception;
    }

    static void check(boolean ok, String what) {
        if (!ok) {
            throw new IllegalStateException("smoke: " + what);
        }
    }

    /** The MqttException {@code body} throws, of {@code kind} unless that is null. */
    static MqttException expect(String kind, Body body) throws Exception {
        try {
            body.run();
        } catch (MqttException e) {
            if (kind != null && !kind.equals(e.kind())) {
                throw new IllegalStateException("smoke: expected " + kind + ", got " + e.kind(), e);
            }
            return e;
        }
        throw new IllegalStateException("smoke: expected " + kind + ", nothing was thrown");
    }

    /** One connection: CONNACK, a SUBACK and a PUBLISH for the SUBSCRIBE, then reads until the client goes. */
    static void serve(ServerSocket listener) {
        try (Socket socket = listener.accept()) {
            DataInputStream in = new DataInputStream(socket.getInputStream());
            OutputStream out = socket.getOutputStream();
            while (true) {
                int first = in.readUnsignedByte();
                int length = 0;
                for (int shift = 0; ; shift += 7) {
                    int b = in.readUnsignedByte();
                    length |= (b & 0x7F) << shift;
                    if ((b & 0x80) == 0) {
                        break;
                    }
                }
                byte[] body = new byte[length];
                in.readFully(body);
                int kind = first >> 4;
                if (kind == 1) {
                    out.write(new byte[] {0x20, 0x03, 0x00, 0x00, 0x00});
                } else if (kind == 8) {
                    out.write(new byte[] {(byte) 0x90, 0x04, body[0], body[1], 0x00, 0x01});
                    ByteArrayOutputStream publish = new ByteArrayOutputStream();
                    byte[] topic = "smoke/t".getBytes(UTF_8);
                    byte[] payload = "hello".getBytes(UTF_8);
                    publish.write(0x30);
                    publish.write(2 + topic.length + 1 + payload.length);
                    publish.write(0);
                    publish.write(topic.length);
                    publish.write(topic);
                    publish.write(0);
                    publish.write(payload);
                    out.write(publish.toByteArray());
                } else if (kind == 14) {
                    return;
                }
                out.flush();
            }
        } catch (IOException gone) {
            // The client went.
        }
    }
}
