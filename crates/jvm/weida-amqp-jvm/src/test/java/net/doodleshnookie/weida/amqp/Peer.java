package net.doodleshnookie.weida.amqp;

import static java.nio.charset.StandardCharsets.US_ASCII;
import static java.nio.charset.StandardCharsets.UTF_8;

import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLServerSocket;
import javax.net.ssl.SSLSocket;

/**
 * A scripted AMQP 1.0 peer for the tests to talk to (the Python package's
 * tests/integration/peer.py, the JavaScript package's
 * test/integration/peer.js): not a broker, it holds no nodes and remembers
 * nothing beyond one link. It is the other end of the exchanges the tests
 * need, written by hand so the assertions are about what this package put
 * on the wire, and its encoder is independent of the package's own: a
 * delivery whose sections are hand-made octets is read by a decoder that
 * has never seen the package's encoder.
 *
 * <p>The frame encoder is deliberately minimal: the eight-octet header, a
 * described list for the performative, and the few field layouts these
 * tests need; the reader of a performative's fields knows the scalars and
 * reads a described list. It is not a codec and must not grow into one.
 * Each accepted connection runs the script on a thread of its own; what a
 * script throws is collected in {@link #failures}.
 */
final class Peer implements AutoCloseable {
    // Part 2 section 2.7's descriptors.
    static final int OPEN = 0x10;
    static final int BEGIN = 0x11;
    static final int ATTACH = 0x12;
    static final int FLOW = 0x13;
    static final int TRANSFER = 0x14;
    static final int DISPOSITION = 0x15;
    static final int DETACH = 0x16;
    static final int END = 0x17;
    static final int CLOSE = 0x18;
    static final int ERROR = 0x1d;

    // Part 3 section 3.4's outcomes, and section 3.2's body sections.
    static final int ACCEPTED = 0x24;
    static final int REJECTED = 0x25;
    static final int RELEASED = 0x26;
    static final int MODIFIED = 0x27;
    static final int DATA = 0x75;
    static final int AMQP_VALUE = 0x77;

    static final byte[] HEADER = "AMQP\0\1\0\0".getBytes(US_ASCII);
    static final byte[] SASL_HEADER = "AMQP\3\1\0\0".getBytes(US_ASCII);
    static final byte[] TLS_HEADER = "AMQP\2\1\0\0".getBytes(US_ASCII);

    // Part 5 section 5.3.3's performatives.
    private static final int SASL_MECHANISMS = 0x40;
    private static final int SASL_INIT = 0x41;
    private static final int SASL_OUTCOME = 0x44;

    static final byte[] NULL = {0x40};

    /** What the peer does with one connection. */
    interface Script {
        void run(Wire wire) throws Exception;
    }

    /** A described value as read: its descriptor code and its fields. */
    static final class Described {
        final Object descriptor;
        final List<Object> fields;

        Described(Object descriptor, List<Object> fields) {
            this.descriptor = descriptor;
            this.fields = fields;
        }
    }

    /** One performative as read: its descriptor code and its raw body. */
    static final class Performative {
        final int code;
        final byte[] body;

        Performative(int code, byte[] body) {
            this.code = code;
            this.body = body;
        }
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

    static byte[] u32(long n) {
        return bytes((int) (n >>> 24), (int) (n >>> 16), (int) (n >>> 8), (int) n);
    }

    private static byte[] variable(int small, int large, byte[] octets) {
        return octets.length < 256 ? concat(bytes(small, octets.length), octets)
                : concat(bytes(large), u32(octets.length), octets);
    }

    static byte[] string(String text) {
        return variable(0xa1, 0xb1, text.getBytes(UTF_8));
    }

    static byte[] symbol(String text) {
        return variable(0xa3, 0xb3, text.getBytes(US_ASCII));
    }

    static byte[] binary(byte[] octets) {
        return variable(0xa0, 0xb0, octets);
    }

    static byte[] uint(long n) {
        return n == 0 ? bytes(0x43) : n < 256 ? bytes(0x52, (int) n) : concat(bytes(0x70), u32(n));
    }

    static byte[] ushort(int n) {
        return bytes(0x60, n >> 8, n & 0xff);
    }

    static byte[] bool(boolean flag) {
        return bytes(flag ? 0x41 : 0x42);
    }

    /** A {@code list32}, always: these tests care about correctness, not compactness. */
    static byte[] listFull(byte[]... items) {
        byte[] body = concat(items);
        return concat(bytes(0xd0), u32(body.length + 4L), u32(items.length), body);
    }

    /** {@code 0x00}, a {@code smallulong} descriptor, and the list it describes. */
    static byte[] described(int code, byte[]... items) {
        return concat(bytes(0x00, 0x53, code), listFull(items));
    }

    /** An {@code error} (Part 2 section 2.8.14): a condition and a description. */
    static byte[] error(String condition, String description) {
        return described(ERROR, symbol(condition), string(description));
    }

    /** One frame: {@code kind} 0 is AMQP, 1 is SASL (Part 2 section 2.3.1). */
    static byte[] frame(int channel, byte[] body, byte[] payload, int kind) {
        long size = 8L + body.length + payload.length;
        return concat(u32(size), bytes(2, kind, channel >> 8, channel & 0xff), body, payload);
    }

    static byte[] frame(int channel, byte[] body) {
        return frame(channel, body, new byte[0], 0);
    }

    /** One {@code data} section, as a message body. */
    static byte[] dataSection(byte[] payload) {
        return concat(bytes(0x00, 0x53, DATA), binary(payload));
    }

    /** One {@code amqp-value} section holding a string. */
    static byte[] valueSection(String text) {
        return concat(bytes(0x00, 0x53, AMQP_VALUE), string(text));
    }

    // ---- decoding ----

    private static long u32At(byte[] b, int at) {
        return ((long) (b[at] & 0xff) << 24) | ((b[at + 1] & 0xff) << 16) | ((b[at + 2] & 0xff) << 8)
                | (b[at + 3] & 0xff);
    }

    /**
     * The offset of the first element of a described list, where the list
     * ends, and its count. Both list constructors have to be read: the
     * client encodes canonically, {@code list8} for a performative that fits
     * and {@code list32} for one that does not.
     */
    private static int[] listItems(byte[] body, int at) {
        int kind = body[at] & 0xff;
        if (kind == 0x45) {
            return new int[] {at + 1, at + 1, 0};
        }
        if (kind == 0xc0) {
            return new int[] {at + 3, at + 2 + (body[at + 1] & 0xff), body[at + 2] & 0xff};
        }
        if (kind == 0xd0) {
            return new int[] {at + 9, at + 5 + (int) u32At(body, at + 1), (int) u32At(body, at + 5)};
        }
        throw new IllegalStateException(String.format("not a described list: 0x%02x", kind));
    }

    /** One field at {@code at[0]}, which is moved past it. */
    private static Object field(byte[] body, int[] at) {
        int i = at[0];
        int code = body[i] & 0xff;
        switch (code) {
            case 0x40:
                at[0] = i + 1;
                return null;
            case 0x41:
                at[0] = i + 1;
                return true;
            case 0x42:
                at[0] = i + 1;
                return false;
            case 0x56:
                at[0] = i + 2;
                return body[i + 1] != 0;
            case 0x43:
            case 0x44:
                at[0] = i + 1;
                return 0L;
            case 0x50:
            case 0x52:
            case 0x53:
                at[0] = i + 2;
                return (long) (body[i + 1] & 0xff);
            case 0x60:
                at[0] = i + 3;
                return (long) (((body[i + 1] & 0xff) << 8) | (body[i + 2] & 0xff));
            case 0x70:
                at[0] = i + 5;
                return u32At(body, i + 1);
            case 0x80: {
                at[0] = i + 9;
                return (u32At(body, i + 1) << 32) | u32At(body, i + 5);
            }
            case 0xa0:
            case 0xa1:
            case 0xa3: {
                int length = body[i + 1] & 0xff;
                byte[] octets = Arrays.copyOfRange(body, i + 2, i + 2 + length);
                at[0] = i + 2 + length;
                return code == 0xa0 ? octets : new String(octets, UTF_8);
            }
            case 0xb0:
            case 0xb1:
            case 0xb3: {
                int length = (int) u32At(body, i + 1);
                byte[] octets = Arrays.copyOfRange(body, i + 5, i + 5 + length);
                at[0] = i + 5 + length;
                return code == 0xb0 ? octets : new String(octets, UTF_8);
            }
            case 0x00: {
                at[0] = i + 1;
                Object descriptor = field(body, at);
                int[] list = listItems(body, at[0]);
                at[0] = list[0];
                List<Object> fields = fields(body, at, list[2]);
                at[0] = list[1];
                return new Described(descriptor, fields);
            }
            default:
                throw new IllegalStateException(String.format("the scripted peer does not read constructor 0x%02x",
                        code));
        }
    }

    private static List<Object> fields(byte[] body, int[] at, int count) {
        List<Object> out = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            out.add(field(body, at));
        }
        return out;
    }

    /** The fields of a performative, in order. */
    static List<Object> performativeFields(byte[] body) {
        int[] list = listItems(body, 3);
        return fields(body, new int[] {list[0]}, list[2]);
    }

    /** One accepted connection, read a frame at a time. */
    static final class Wire {
        final Socket socket;
        private final DataInputStream in;
        private final OutputStream out;
        final int channel = 4;
        final long handle = 11;
        private long deliveryId;

        Wire(Socket socket) throws IOException {
            this.socket = socket;
            this.in = new DataInputStream(socket.getInputStream());
            this.out = socket.getOutputStream();
        }

        byte[] exactly(int count) throws IOException {
            byte[] data = new byte[count];
            in.readFully(data);
            return data;
        }

        /** Waits until the client has closed the socket, reading whatever comes. */
        void closed() {
            try {
                while (in.read() >= 0) {
                    // Discarded.
                }
            } catch (IOException gone) {
                // The client went.
            }
        }

        /** The next frame's channel and body. */
        byte[] readFrame() throws IOException {
            byte[] head = exactly(8);
            long size = u32At(head, 0);
            return exactly((int) size - 8);
        }

        /** The next performative; an empty frame is the keep-alive and passed over. */
        Performative readPerformative() throws IOException {
            while (true) {
                byte[] body = readFrame();
                if (body.length == 0) {
                    continue;
                }
                if (body[0] != 0x00) {
                    throw new IllegalStateException("not a performative");
                }
                return new Performative(body[2] & 0xff, body);
            }
        }

        /** The next performative, which must be {@code code}, as its fields. */
        List<Object> expect(int code) throws IOException {
            Performative performative = readPerformative();
            if (performative.code != code) {
                throw new IllegalStateException(String.format("expected 0x%02x, got 0x%02x", code, performative.code));
            }
            return performativeFields(performative.body);
        }

        void write(byte[] data) throws IOException {
            out.write(data);
            out.flush();
        }

        /**
         * The SASL layer of a server that offers {@code mechanism} and
         * accepts the client's init: returns the mechanism and the initial
         * response as the client sent them. Call it before
         * {@link #handshake()}.
         */
        List<Object> sasl(String mechanism) throws IOException {
            byte[] header = exactly(8);
            if (!Arrays.equals(header, SASL_HEADER)) {
                throw new IllegalStateException("expected the SASL header");
            }
            write(SASL_HEADER);
            // An array of one symbol: the element constructor is shared.
            byte[] element = Arrays.copyOfRange(symbol(mechanism), 1, symbol(mechanism).length);
            byte[] array = concat(bytes(0xf0), u32(element.length + 5L), u32(1), bytes(0xa3), element);
            write(frame(0, described(SASL_MECHANISMS, array), new byte[0], 1));
            byte[] body = readFrame();
            if ((body[2] & 0xff) != SASL_INIT) {
                throw new IllegalStateException("expected sasl-init");
            }
            List<Object> init = performativeFields(body);
            write(frame(0, described(SASL_OUTCOME, bytes(0x50, 0x00)), new byte[0], 1));
            return Arrays.asList(init.get(0), init.size() > 1 ? init.get(1) : null);
        }

        void handshake() throws IOException {
            byte[] header = exactly(8);
            if (!Arrays.equals(header, HEADER)) {
                throw new IllegalStateException("expected the AMQP header");
            }
            write(HEADER);
            expect(OPEN);
            // container-id, hostname, max-frame-size, channel-max
            write(frame(0, described(OPEN, string("scripted-peer"), NULL, uint(65536), ushort(15))));
        }

        void answerBegin() throws IOException {
            answerBegin(400);
        }

        void answerBegin(long incomingWindow) throws IOException {
            expect(BEGIN);
            write(frame(channel, described(BEGIN,
                    ushort(0), // remote-channel: the client's
                    uint(0), // next-outgoing-id
                    uint(incomingWindow),
                    uint(400), // outgoing-window
                    uint(255)))); // handle-max
        }

        /**
         * The answering attach, in the role opposite the client's:
         * {@code roleIsSender} is this peer's role. The name is echoed
         * rather than chosen: the answer is correlated by name.
         */
        void answerAttach(boolean roleIsSender) throws IOException {
            Performative attach = readPerformative();
            if (attach.code != ATTACH) {
                throw new IllegalStateException(String.format("expected attach, got 0x%02x", attach.code));
            }
            String name = (String) performativeFields(attach.body).get(0);
            write(frame(channel, described(ATTACH,
                    string(name),
                    uint(handle),
                    // role is a boolean and true means receiver.
                    bool(!roleIsSender),
                    bytes(0x50, 0x02), // snd-settle-mode: mixed
                    bytes(0x50, 0x00), // rcv-settle-mode: first
                    described(0x28, string("q")), // source
                    described(0x29, string("q")), // target
                    NULL, // unsettled
                    bool(false), // incomplete-unsettled
                    roleIsSender ? uint(0) : NULL))); // initial-delivery-count
        }

        /** A flow carrying link credit, for a client that is the sender. */
        void grantCredit(long credit) throws IOException {
            write(frame(channel, described(FLOW,
                    uint(0), // next-incoming-id
                    uint(400), // incoming-window
                    uint(0), // next-outgoing-id
                    uint(400), // outgoing-window
                    uint(handle),
                    uint(0), // delivery-count
                    uint(credit),
                    uint(0), // available
                    bool(false), // drain
                    bool(false)))); // echo
        }

        /** The next transfer's payload: everything after the described list. */
        byte[] readTransfer() throws IOException {
            Performative transfer = readPerformative();
            if (transfer.code != TRANSFER) {
                throw new IllegalStateException(String.format("expected transfer, got 0x%02x", transfer.code));
            }
            int[] list = listItems(transfer.body, 3);
            return Arrays.copyOfRange(transfer.body, list[1], transfer.body.length);
        }

        /** A settled disposition from the receiver of delivery 0 with the outcome {@code code}. */
        void settle(int code) throws IOException {
            settle(described(code));
        }

        /** A settled disposition from the receiver of delivery 0 with the described {@code state}. */
        void settle(byte[] state) throws IOException {
            write(frame(channel, described(DISPOSITION,
                    bool(true), // role: receiver
                    uint(0), // first
                    NULL, // last
                    bool(true), // settled
                    state)));
        }

        /** A transfer from this peer, for a client that is the receiver. */
        void sendTransfer(byte[] payload, boolean settled) throws IOException {
            long id = deliveryId++;
            write(frame(channel, described(TRANSFER,
                    uint(handle),
                    uint(id),
                    binary(("t-" + id).getBytes(UTF_8)),
                    uint(0), // message-format
                    bool(settled),
                    bool(false)), // more
                    payload, 0));
        }

        /** A detach from this peer, closed, with {@code error} (or {@code null}). */
        void sendDetach(byte[] error) throws IOException {
            write(frame(channel, described(DETACH, uint(handle), bool(true), error == null ? NULL : error)));
        }

        /** An end from this peer, with {@code error} (or {@code null}). */
        void sendEnd(byte[] error) throws IOException {
            write(frame(channel, described(END, error == null ? NULL : error)));
        }

        /** Reads until the client's close and answers it. */
        void expectClose() throws IOException {
            while (readPerformative().code != CLOSE) {
                // Passed over.
            }
            write(frame(0, described(CLOSE, NULL)));
        }
    }

    final List<Throwable> failures = Collections.synchronizedList(new ArrayList<Throwable>());
    final AtomicInteger connections = new AtomicInteger();
    final int port;
    private final ServerSocket listener;
    private final Set<Socket> sockets = ConcurrentHashMap.newKeySet();

    private Peer(ServerSocket listener, Script script, SSLContext layered, boolean needClientAuth) {
        this.listener = listener;
        this.port = listener.getLocalPort();
        Thread acceptor = new Thread(() -> accept(script, layered, needClientAuth), "peer-accept");
        acceptor.setDaemon(true);
        acceptor.start();
    }

    /** A plain peer on a free loopback port. */
    static Peer start(Script script) throws IOException {
        return new Peer(new ServerSocket(0, 50, InetAddress.getByName("127.0.0.1")), script, null, false);
    }

    /** A peer speaking TLS from the first octet with {@code context}'s key ({@code amqps}). */
    static Peer startTls(Script script, SSLContext context, boolean needClientAuth) throws IOException {
        SSLServerSocket listener = (SSLServerSocket) context.getServerSocketFactory()
                .createServerSocket(0, 50, InetAddress.getByName("127.0.0.1"));
        listener.setNeedClientAuth(needClientAuth);
        return new Peer(listener, script, null, false);
    }

    /**
     * A peer that negotiates TLS in band (Part 5 section 5.2): the TLS
     * protocol header in the clear, then TLS on the same socket.
     */
    static Peer startLayered(Script script, SSLContext context, boolean needClientAuth) throws IOException {
        return new Peer(new ServerSocket(0, 50, InetAddress.getByName("127.0.0.1")), script, context,
                needClientAuth);
    }

    private void accept(Script script, SSLContext layered, boolean needClientAuth) {
        while (!listener.isClosed()) {
            Socket socket;
            try {
                socket = listener.accept();
            } catch (IOException closed) {
                return;
            }
            connections.incrementAndGet();
            sockets.add(socket);
            Thread connection = new Thread(() -> {
                try (Socket s = socket) {
                    Socket used = s;
                    if (layered != null) {
                        byte[] header = new byte[8];
                        new DataInputStream(s.getInputStream()).readFully(header);
                        if (!Arrays.equals(header, TLS_HEADER)) {
                            throw new IllegalStateException("expected the TLS header");
                        }
                        s.getOutputStream().write(TLS_HEADER);
                        s.getOutputStream().flush();
                        SSLSocket secure = (SSLSocket) layered.getSocketFactory()
                                .createSocket(s, null, s.getPort(), true);
                        secure.setUseClientMode(false);
                        secure.setNeedClientAuth(needClientAuth);
                        secure.startHandshake();
                        used = secure;
                    }
                    script.run(new Wire(used));
                } catch (EOFException gone) {
                    failures.add(new IllegalStateException("EOF: the client closed the connection", gone));
                } catch (Throwable failure) {
                    failures.add(failure);
                } finally {
                    sockets.remove(socket);
                }
            }, "peer-connection");
            connection.setDaemon(true);
            connection.start();
        }
    }

    /** Ends the listener and every open socket. */
    @Override
    public void close() throws IOException {
        listener.close();
        for (Socket socket : sockets) {
            socket.close();
        }
    }
}
