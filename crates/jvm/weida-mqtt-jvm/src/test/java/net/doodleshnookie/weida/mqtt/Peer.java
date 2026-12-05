package net.doodleshnookie.weida.mqtt;

import static java.nio.charset.StandardCharsets.UTF_8;

import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLServerSocket;

/**
 * A scripted MQTT 5.0 peer: the broker side of a few packets, over a socket
 * (the Python package's tests/integration/peer.py, the JavaScript package's
 * test/integration/peer.js). No broker is needed for what these tests are
 * about (a TLS handshake, the AUTH rounds of enhanced authentication, a
 * publish that is never acknowledged, the codes of an acknowledgement), and
 * none could be made to misbehave on cue. Each accepted connection runs the
 * script on a thread of its own; what a script throws is collected in
 * {@link #failures} for the test to look at.
 */
final class Peer implements AutoCloseable {
    static final int CONNECT = 1;
    static final int CONNACK = 2;
    static final int PUBLISH = 3;
    static final int PUBACK = 4;
    static final int SUBSCRIBE = 8;
    static final int SUBACK = 9;
    static final int UNSUBSCRIBE = 10;
    static final int UNSUBACK = 11;
    static final int DISCONNECT = 14;
    static final int AUTH = 15;

    /** What the peer does with one connection. */
    interface Script {
        void run(Link link) throws Exception;
    }

    /** One packet as read: its type, its flags and its body. */
    static final class Packet {
        final int kind;
        final int flags;
        final byte[] body;

        Packet(int kind, int flags, byte[] body) {
            this.kind = kind;
            this.flags = flags;
            this.body = body;
        }

        /** The big-endian u16 at {@code at}, e.g. a packet identifier. */
        int u16(int at) {
            return ((body[at] & 0xFF) << 8) | (body[at + 1] & 0xFF);
        }
    }

    /** One accepted connection, read a packet at a time. */
    static final class Link {
        final Socket socket;
        private final DataInputStream in;
        private final OutputStream out;

        Link(Socket socket) throws IOException {
            this.socket = socket;
            this.in = new DataInputStream(socket.getInputStream());
            this.out = socket.getOutputStream();
        }

        /** The next packet; an {@link IOException} once the client closed the connection. */
        Packet read() throws IOException {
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
            return new Packet(first >> 4, first & 0x0F, body);
        }

        void send(byte[] data) throws IOException {
            out.write(data);
            out.flush();
        }

        /** Reads and ignores everything until the client closes. */
        void drain() {
            try {
                while (true) {
                    read();
                }
            } catch (IOException gone) {
                // The client went.
            }
        }
    }

    final String address;
    final List<Throwable> failures = Collections.synchronizedList(new ArrayList<Throwable>());
    final AtomicInteger connections = new AtomicInteger();
    private final ServerSocket listener;

    private Peer(ServerSocket listener, Script script) {
        this.listener = listener;
        this.address = "127.0.0.1:" + listener.getLocalPort();
        Thread acceptor = new Thread(() -> accept(script), "peer-accept");
        acceptor.setDaemon(true);
        acceptor.start();
    }

    /** A plain peer on a free loopback port. */
    static Peer start(Script script) throws IOException {
        return new Peer(new ServerSocket(0, 50, InetAddress.getByName("127.0.0.1")), script);
    }

    /** A peer speaking TLS with {@code context}'s key; {@code needClientAuth} asks the client for a certificate. */
    static Peer startTls(Script script, SSLContext context, boolean needClientAuth) throws IOException {
        SSLServerSocket listener = (SSLServerSocket) context.getServerSocketFactory()
                .createServerSocket(0, 50, InetAddress.getByName("127.0.0.1"));
        listener.setNeedClientAuth(needClientAuth);
        return new Peer(listener, script);
    }

    private void accept(Script script) {
        while (!listener.isClosed()) {
            Socket socket;
            try {
                socket = listener.accept();
            } catch (IOException closed) {
                return;
            }
            connections.incrementAndGet();
            Thread connection = new Thread(() -> {
                try (Socket s = socket) {
                    script.run(new Link(s));
                } catch (Throwable failure) {
                    failures.add(failure);
                }
            }, "peer-connection");
            connection.setDaemon(true);
            connection.start();
        }
    }

    @Override
    public void close() throws IOException {
        listener.close();
    }

    // ---- encoding ----

    static byte[] concat(byte[]... parts) {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        for (byte[] part : parts) {
            out.write(part, 0, part.length);
        }
        return out.toByteArray();
    }

    static byte[] bytes(int... values) {
        byte[] out = new byte[values.length];
        for (int i = 0; i < values.length; i++) {
            out[i] = (byte) values[i];
        }
        return out;
    }

    static byte[] varint(int value) {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        do {
            int b = value & 0x7F;
            value >>>= 7;
            out.write(b | (value != 0 ? 0x80 : 0));
        } while (value != 0);
        return out.toByteArray();
    }

    static byte[] u16(int n) {
        return bytes(n >> 8, n & 0xFF);
    }

    static byte[] string(String text) {
        return binary(text.getBytes(UTF_8));
    }

    static byte[] binary(byte[] data) {
        return concat(u16(data.length), data);
    }

    static byte[] packet(int kind, int flags, byte[] body) {
        return concat(bytes((kind << 4) | flags), varint(body.length), body);
    }

    /** One property: its identifier and its encoded value. */
    static byte[] property(int id, byte[] value) {
        return concat(bytes(id), value);
    }

    /** A property block of {@link #property} items. */
    static byte[] properties(byte[]... items) {
        byte[] body = concat(items);
        return concat(varint(body.length), body);
    }

    static byte[] connack() {
        return connack(false, 0, properties());
    }

    static byte[] connack(boolean sessionPresent, int reason, byte[] properties) {
        return packet(CONNACK, 0, concat(bytes(sessionPresent ? 1 : 0, reason), properties));
    }

    /** An AUTH with {@code method} and, unless {@code null}, {@code data}. */
    static byte[] auth(int reason, String method, byte[] data) {
        byte[] props = data == null ? properties(property(0x15, string(method)))
                : properties(property(0x15, string(method)), property(0x16, binary(data)));
        return packet(AUTH, 0, concat(bytes(reason), props));
    }

    static byte[] suback(int packetId, int... codes) {
        return packet(SUBACK, 0, concat(u16(packetId), bytes(0), bytes(codes)));
    }

    static byte[] unsuback(int packetId, int... codes) {
        return packet(UNSUBACK, 0, concat(u16(packetId), bytes(0), bytes(codes)));
    }

    /** A PUBLISH; at QoS 1 and 2 it carries {@code packetId}. */
    static byte[] publish(String topic, byte[] payload, int qos, int packetId) {
        byte[] id = qos > 0 ? u16(packetId) : new byte[0];
        return packet(PUBLISH, qos << 1, concat(string(topic), id, bytes(0), payload));
    }

    // ---- decoding ----

    /** The value kind of each property a CONNECT or AUTH carries, by identifier (3.1.2.11). */
    private static final Map<Integer, String> TYPES = new LinkedHashMap<>();

    static {
        Object[][] types = {
            {0x01, "byte"}, {0x02, "u32"}, {0x03, "str"}, {0x08, "str"}, {0x09, "bin"}, {0x0b, "varint"},
            {0x11, "u32"}, {0x12, "str"}, {0x13, "u16"}, {0x15, "str"}, {0x16, "bin"}, {0x17, "byte"},
            {0x18, "u32"}, {0x19, "byte"}, {0x1a, "str"}, {0x1c, "str"}, {0x1f, "str"}, {0x21, "u16"},
            {0x22, "u16"}, {0x23, "u16"}, {0x24, "byte"}, {0x25, "byte"}, {0x26, "pair"}, {0x27, "u32"},
            {0x28, "byte"}, {0x29, "byte"}, {0x2a, "byte"},
        };
        for (Object[] type : types) {
            TYPES.put((Integer) type[0], (String) type[1]);
        }
    }

    /** The properties of a CONNECT or AUTH by identifier, each the list of its values. */
    static final class Properties {
        final Map<Integer, List<Object>> values = new LinkedHashMap<>();

        List<Object> get(int id) {
            return values.get(id);
        }

        /** The first value of a binary property, as text. */
        String text(int id) {
            List<Object> found = values.get(id);
            return found == null ? null : new String((byte[]) found.get(0), UTF_8);
        }
    }

    private static int u16(byte[] body, int at) {
        return ((body[at] & 0xFF) << 8) | (body[at + 1] & 0xFF);
    }

    /** The properties at {@code at[0]}, which is moved past them. */
    private static Properties readProperties(byte[] body, int[] at) {
        int length = 0;
        int i = at[0];
        for (int shift = 0; ; shift += 7) {
            int b = body[i++] & 0xFF;
            length |= (b & 0x7F) << shift;
            if ((b & 0x80) == 0) {
                break;
            }
        }
        int end = i + length;
        Properties found = new Properties();
        while (i < end) {
            int id = body[i++] & 0xFF;
            String type = TYPES.get(id);
            Object value;
            switch (type) {
                case "byte":
                    value = body[i] & 0xFF;
                    i += 1;
                    break;
                case "u16":
                    value = u16(body, i);
                    i += 2;
                    break;
                case "u32":
                    value = ((long) u16(body, i) << 16) | u16(body, i + 2);
                    i += 4;
                    break;
                case "varint": {
                    int v = 0;
                    for (int shift = 0; ; shift += 7) {
                        int b = body[i++] & 0xFF;
                        v |= (b & 0x7F) << shift;
                        if ((b & 0x80) == 0) {
                            break;
                        }
                    }
                    value = v;
                    break;
                }
                case "str":
                case "bin": {
                    int size = u16(body, i);
                    byte[] raw = java.util.Arrays.copyOfRange(body, i + 2, i + 2 + size);
                    value = type.equals("str") ? new String(raw, UTF_8) : raw;
                    i += 2 + size;
                    break;
                }
                default: {
                    int keySize = u16(body, i);
                    String key = new String(body, i + 2, keySize, UTF_8);
                    i += 2 + keySize;
                    int valueSize = u16(body, i);
                    value = new String[] {key, new String(body, i + 2, valueSize, UTF_8)};
                    i += 2 + valueSize;
                }
            }
            found.values.computeIfAbsent(id, k -> new ArrayList<>()).add(value);
        }
        at[0] = end;
        return found;
    }

    /** A CONNECT's client identifier, flags and properties. */
    static final class Connect {
        final String clientId;
        final int flags;
        final Properties properties;

        Connect(String clientId, int flags, Properties properties) {
            this.clientId = clientId;
            this.flags = flags;
            this.properties = properties;
        }
    }

    static Connect parseConnect(byte[] body) {
        int at = 2 + u16(body, 0) + 1; // protocol name, version
        int flags = body[at] & 0xFF;
        int[] offset = {at + 1 + 2}; // flags, keep alive
        Properties properties = readProperties(body, offset);
        int idSize = u16(body, offset[0]);
        return new Connect(new String(body, offset[0] + 2, idSize, UTF_8), flags, properties);
    }

    /** An AUTH's reason code and properties. */
    static final class Auth {
        final int reason;
        final Properties properties;

        Auth(int reason, Properties properties) {
            this.reason = reason;
            this.properties = properties;
        }
    }

    static Auth parseAuth(byte[] body) {
        if (body.length == 0) {
            return new Auth(0, new Properties());
        }
        return new Auth(body[0] & 0xFF, readProperties(body, new int[] {1}));
    }
}
