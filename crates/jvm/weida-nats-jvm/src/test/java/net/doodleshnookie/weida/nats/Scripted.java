package net.doodleshnookie.weida.nats;

import static java.nio.charset.StandardCharsets.UTF_8;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import net.doodleshnookie.weida.testing.Waits;

/**
 * The NATS server the tests of this package play against, scripted in Java
 * (the Python package's tests/integration/scripted.py, the JavaScript
 * package's test/integration/scripted.js): a listener on a loopback port the
 * kernel chose with the server half written by hand, because that is the
 * only way to assert what the client put on the wire and in what order. A
 * real nats-server proves interoperability ({@code InteropTest}); this
 * proves the sequence.
 *
 * <p>It routes: {@code SUB} is recorded, a publication is delivered to every
 * matching subscription by the sid that subscription chose (one copy per
 * queue group), a request whose subject nobody is subscribed to gets the
 * {@code NATS/1.0 503} answer where the client negotiated it, and
 * {@code UNSUB <sid> <max>} stops delivery at the count. None of it is client
 * behaviour. One client at a time; each accepted connection is served on a
 * thread of its own, and what that thread throws is in {@link #failures}.
 */
final class Scripted implements AutoCloseable {
    /**
     * An INFO that offers everything this client can claim: headers, so
     * {@code noResponders} is negotiable. Each member as its raw JSON value.
     */
    static final String[] FULL_INFO = {
        "server_id", "\"SCRIPTED\"", "server_name", "\"scripted\"", "version", "\"2.14.0\"", "proto", "1",
        "max_payload", "1048576", "headers", "true",
    };

    /** The window of a request that is expected to be answered: an hour, so the CI job's budget ends a hang. */
    static final long PATIENT = 1;
    static final TimeUnit PATIENT_UNIT = TimeUnit.HOURS;

    /** One operation the client sent, flat enough to assert on. */
    static final class Op {
        final String verb;
        byte[] subject;
        long sid = -1;
        byte[] replyTo;
        byte[] queueGroup;
        byte[] payload = new byte[0];
        List<String[]> headers;
        int status = -1;
        long maxMsgs = -1;
        Map<String, Object> connect;

        Op(String verb) {
            this.verb = verb;
        }

        /** The operation as one assertable line; {@code -} stands for an absent optional argument. */
        String render() {
            switch (verb) {
                case "PUB":
                    return "PUB " + t(subject) + " " + t(replyTo) + " " + t(payload);
                case "HPUB":
                    return "HPUB " + t(subject) + " " + t(replyTo) + " " + (status < 0 ? "-" : status) + " "
                            + t(payload);
                case "SUB":
                    return "SUB " + t(subject) + " " + t(queueGroup) + " " + sid;
                case "UNSUB":
                    return "UNSUB " + sid + " " + (maxMsgs < 0 ? "-" : maxMsgs);
                default:
                    return verb;
            }
        }

        private static String t(byte[] raw) {
            return raw == null ? "-" : new String(raw, UTF_8);
        }
    }

    private static final class Subscribed {
        final String pattern;
        final String queueGroup;
        final long sid;
        long delivered;
        long maxMsgs = -1;

        Subscribed(String pattern, String queueGroup, long sid) {
            this.pattern = pattern;
            this.queueGroup = queueGroup;
            this.sid = sid;
        }
    }

    private static final class Responder {
        final String subject;
        final byte[] payload;

        Responder(String subject, byte[] payload) {
            this.subject = subject;
            this.payload = payload;
        }
    }

    final int port;
    final List<Throwable> failures = Collections.synchronizedList(new ArrayList<Throwable>());
    private final String info;
    private final ServerSocket listener;
    private final Set<Socket> sockets = Collections.synchronizedSet(new HashSet<Socket>());
    private final List<Subscribed> subscriptions = new ArrayList<Subscribed>();
    private final List<Responder> responders = Collections.synchronizedList(new ArrayList<Responder>());
    private final LinkedBlockingQueue<Op> ops = new LinkedBlockingQueue<Op>();
    private volatile Map<String, Object> connect;
    private volatile OutputStream writer;

    private Scripted(String info) throws IOException {
        this.info = info;
        this.listener = new ServerSocket(0, 50, InetAddress.getByName("127.0.0.1"));
        this.port = listener.getLocalPort();
        Thread acceptor = new Thread(this::accept, "scripted-accept");
        acceptor.setDaemon(true);
        acceptor.start();
    }

    /** A server whose INFO is {@link #FULL_INFO}. */
    static Scripted start() throws IOException {
        return start(new String[0]);
    }

    /**
     * A server whose INFO is {@link #FULL_INFO} with {@code members} (name,
     * raw JSON value, name, value) added or replacing the same name.
     */
    static Scripted start(String... members) throws IOException {
        Map<String, String> fields = new LinkedHashMap<String, String>();
        for (String[] list : new String[][] {FULL_INFO, members}) {
            for (int i = 0; i + 1 < list.length; i += 2) {
                fields.put(list[i], list[i + 1]);
            }
        }
        StringBuilder info = new StringBuilder();
        for (Map.Entry<String, String> field : fields.entrySet()) {
            info.append(info.length() == 0 ? "" : ",").append('"').append(field.getKey()).append("\":")
                    .append(field.getValue());
        }
        return new Scripted(info.toString());
    }

    /** The CONNECT the client wrote, as a flat map, or {@code null} before one. */
    Map<String, Object> connect() {
        return connect;
    }

    private void accept() {
        while (!listener.isClosed()) {
            Socket socket;
            try {
                socket = listener.accept();
            } catch (IOException closed) {
                return;
            }
            sockets.add(socket);
            Thread serving = new Thread(() -> {
                try (Socket s = socket) {
                    serve(s);
                } catch (IOException gone) {
                    // The client went.
                } catch (Throwable failure) {
                    failures.add(failure);
                } finally {
                    sockets.remove(socket);
                }
            }, "scripted-connection");
            serving.setDaemon(true);
            serving.start();
        }
    }

    /** Ends every connection and the listener: NATS has no CLOSE verb, so a server going away is the transport ending. */
    @Override
    public void close() throws IOException {
        listener.close();
        synchronized (sockets) {
            for (Socket socket : sockets) {
                socket.close();
            }
        }
    }

    private void serve(Socket socket) throws IOException {
        InputStream in = socket.getInputStream();
        synchronized (this) {
            writer = socket.getOutputStream();
            subscriptions.clear();
        }
        // The server speaks first: INFO before anything the client may send.
        send("INFO {" + info + "}\r\n");
        while (true) {
            byte[] line = line(in);
            if (line == null) {
                return;
            }
            Op op = read(in, line);
            if (op == null) {
                continue;
            }
            route(op);
            ops.add(op);
        }
    }

    /** The next line without its CRLF, or {@code null} at the end. */
    private static byte[] line(InputStream in) throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        int previous = -1;
        while (true) {
            int b = in.read();
            if (b < 0) {
                return null;
            }
            if (previous == '\r' && b == '\n') {
                byte[] raw = out.toByteArray();
                return Arrays.copyOf(raw, raw.length - 1);
            }
            out.write(b);
            previous = b;
        }
    }

    /** {@code count} bytes and the CRLF after them. */
    private static byte[] payload(InputStream in, int count) throws IOException {
        byte[] out = in.readNBytes(count);
        byte[] crlf = in.readNBytes(2);
        if (out.length != count || crlf.length != 2 || crlf[0] != '\r' || crlf[1] != '\n') {
            throw new IOException("a payload is followed by CRLF");
        }
        return out;
    }

    private Op read(InputStream in, byte[] raw) throws IOException {
        String line = new String(raw, UTF_8);
        String[] parts = line.trim().split("\\s+");
        if (parts.length == 0 || parts[0].isEmpty()) {
            return null;
        }
        String verb = parts[0].toUpperCase(java.util.Locale.ROOT);
        Op op = new Op(verb);
        switch (verb) {
            case "PING":
                send("PONG\r\n");
                return op;
            case "PONG":
                return op;
            case "CONNECT":
                op.connect = Json.object(line.substring("CONNECT ".length()));
                connect = op.connect;
                return op;
            case "SUB":
                // SUB <subject> [queue group] <sid>
                op.subject = parts[1].getBytes(UTF_8);
                op.queueGroup = parts.length == 4 ? parts[2].getBytes(UTF_8) : null;
                op.sid = Long.parseLong(parts[parts.length - 1]);
                return op;
            case "UNSUB":
                op.sid = Long.parseLong(parts[1]);
                op.maxMsgs = parts.length == 3 ? Long.parseLong(parts[2]) : -1;
                return op;
            case "PUB":
                // PUB <subject> [reply-to] <#bytes>
                op.subject = parts[1].getBytes(UTF_8);
                op.replyTo = parts.length == 4 ? parts[2].getBytes(UTF_8) : null;
                op.payload = payload(in, Integer.parseInt(parts[parts.length - 1]));
                return op;
            case "HPUB": {
                // HPUB <subject> [reply-to] <#header bytes> <#total bytes>
                int headerLength = Integer.parseInt(parts[parts.length - 2]);
                byte[] body = payload(in, Integer.parseInt(parts[parts.length - 1]));
                op.subject = parts[1].getBytes(UTF_8);
                op.replyTo = parts.length == 5 ? parts[2].getBytes(UTF_8) : null;
                op.payload = Arrays.copyOfRange(body, headerLength, body.length);
                String[] block = new String(body, 0, headerLength, UTF_8).split("\r\n");
                String tail = block[0].substring("NATS/1.0".length()).trim();
                op.status = tail.isEmpty() ? -1 : Integer.parseInt(tail.split(" ")[0]);
                op.headers = new ArrayList<String[]>();
                for (int i = 1; i < block.length; i++) {
                    if (!block[i].isEmpty()) {
                        int at = block[i].indexOf(':');
                        op.headers.add(new String[] {block[i].substring(0, at), block[i].substring(at + 1).trim()});
                    }
                }
                return op;
            }
            default:
                throw new IOException("the client wrote an unknown operation: " + line);
        }
    }

    private synchronized void route(Op op) throws IOException {
        if (op.verb.equals("SUB")) {
            subscriptions.add(new Subscribed(new String(op.subject, UTF_8),
                    op.queueGroup == null ? null : new String(op.queueGroup, UTF_8), op.sid));
            return;
        }
        if (op.verb.equals("UNSUB")) {
            for (Subscribed subscription : new ArrayList<Subscribed>(subscriptions)) {
                if (subscription.sid != op.sid) {
                    continue;
                }
                if (op.maxMsgs < 0 || subscription.delivered >= op.maxMsgs) {
                    subscriptions.remove(subscription);
                } else {
                    subscription.maxMsgs = op.maxMsgs;
                }
            }
            return;
        }
        if (!op.verb.equals("PUB") && !op.verb.equals("HPUB")) {
            return;
        }
        String subject = new String(op.subject, UTF_8);
        boolean answered = false;
        synchronized (responders) {
            for (Responder responder : responders) {
                if (matches(responder.subject, subject) && op.replyTo != null) {
                    deliver(new String(op.replyTo, UTF_8), responder.payload, null, -1, null);
                    answered = true;
                }
            }
        }
        // The reply subject travels with the publication: it is what a
        // responder answers to.
        boolean delivered = deliver(subject, op.payload, op.headers, -1, op.replyTo);
        if (delivered || answered || op.replyTo == null) {
            return;
        }
        // No interest in the request's subject, so the fast no-responder
        // answer, which is only sent where the client negotiated it.
        Map<String, Object> c = connect;
        if (c != null && Boolean.TRUE.equals(c.get("no_responders")) && Boolean.TRUE.equals(c.get("headers"))) {
            deliver(new String(op.replyTo, UTF_8), new byte[0], null, 503, null);
        }
    }

    /** One copy per matching subscription, one per queue group. */
    private boolean deliver(String subject, byte[] payload, List<String[]> headers, int status, byte[] replyTo)
            throws IOException {
        List<Subscribed> chosen = new ArrayList<Subscribed>();
        Set<String> groups = new HashSet<String>();
        for (Subscribed subscription : subscriptions) {
            if (!matches(subscription.pattern, subject)) {
                continue;
            }
            if (subscription.queueGroup != null && !groups.add(subscription.queueGroup)) {
                continue;
            }
            chosen.add(subscription);
        }
        for (Subscribed subscription : chosen) {
            boolean withHeaders = (headers != null && !headers.isEmpty()) || status >= 0;
            send(withHeaders ? hmsg(subject, subscription.sid, payload, headers, status, replyTo)
                    : msg(subject, subscription.sid, payload, replyTo));
            subscription.delivered++;
            if (subscription.maxMsgs >= 0 && subscription.delivered >= subscription.maxMsgs) {
                subscriptions.remove(subscription);
            }
        }
        return !chosen.isEmpty();
    }

    // ---- what a test drives ----

    /** Answers every request published to {@code subject} with {@code payload}. */
    void respondTo(String subject, byte[] payload) {
        responders.add(new Responder(subject, payload));
    }

    /** The next operation the client sent; reports, never gives up. */
    Op op() throws InterruptedException {
        for (long n = 1; ; n++) {
            Op op = ops.poll(Waits.EXPECTED_SECONDS, TimeUnit.SECONDS);
            if (op != null) {
                return op;
            }
            System.err.println("still waiting for an operation of the client: past " + n + " x its expected "
                    + Waits.EXPECTED_SECONDS + " seconds");
        }
    }

    /**
     * Operations up to and including the first with {@code verb}. The
     * handshake writes a CONNECT and a PING before anything a test asked for,
     * and a test that cares about neither says so with this.
     */
    List<Op> opsUntil(String verb) throws InterruptedException {
        List<Op> got = new ArrayList<Op>();
        while (true) {
            Op op = op();
            got.add(op);
            if (op.verb.equals(verb)) {
                return got;
            }
        }
    }

    /** {@link #opsUntil}, rendered. */
    List<String> renderedUntil(String verb) throws InterruptedException {
        List<String> out = new ArrayList<String>();
        for (Op op : opsUntil(verb)) {
            out.add(op.render());
        }
        return out;
    }

    /** Raw octets to the client. */
    void send(String data) throws IOException {
        send(data.getBytes(UTF_8));
    }

    void send(byte[] data) throws IOException {
        OutputStream out = writer;
        synchronized (this) {
            out.write(data);
            out.flush();
        }
    }

    void sendMsg(String subject, long sid, byte[] payload) throws IOException {
        send(msg(subject, sid, payload, null));
    }

    /** An asynchronous INFO of {@code fields} alone. */
    void sendInfo(String fields) throws IOException {
        send("INFO {" + fields + "}\r\n");
    }

    // ---- the protocol, the server's side ----

    /** Subject matching: {@code *} is exactly one token, {@code >} one or more. The server's rule, because this is the server. */
    static boolean matches(String pattern, String subject) {
        String[] tokens = pattern.split("\\.", -1);
        String[] parts = subject.split("\\.", -1);
        for (int i = 0; i < tokens.length; i++) {
            if (tokens[i].equals(">")) {
                return i < parts.length;
            }
            if (i >= parts.length || (!tokens[i].equals("*") && !tokens[i].equals(parts[i]))) {
                return false;
            }
        }
        return tokens.length == parts.length;
    }

    /** {@code MSG <subject> <sid> [reply-to] <#bytes>}. */
    static byte[] msg(String subject, long sid, byte[] payload, byte[] replyTo) {
        String reply = replyTo == null ? "" : " " + new String(replyTo, UTF_8);
        return concat(("MSG " + subject + " " + sid + reply + " " + payload.length + "\r\n").getBytes(UTF_8), payload,
                "\r\n".getBytes(UTF_8));
    }

    /** {@code HMSG <subject> <sid> [reply-to] <#header bytes> <#total bytes>}. */
    static byte[] hmsg(String subject, long sid, byte[] payload, List<String[]> headers, int status,
            byte[] replyTo) {
        StringBuilder block = new StringBuilder("NATS/1.0");
        if (status >= 0) {
            block.append(' ').append(status);
        }
        block.append("\r\n");
        if (headers != null) {
            for (String[] pair : headers) {
                block.append(pair[0]).append(": ").append(pair[1]).append("\r\n");
            }
        }
        block.append("\r\n");
        byte[] head = block.toString().getBytes(UTF_8);
        String reply = replyTo == null ? "" : " " + new String(replyTo, UTF_8);
        return concat(("HMSG " + subject + " " + sid + reply + " " + head.length + " " + (head.length + payload.length)
                + "\r\n").getBytes(UTF_8), head, payload, "\r\n".getBytes(UTF_8));
    }

    static byte[] concat(byte[]... parts) {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        for (byte[] part : parts) {
            out.write(part, 0, part.length);
        }
        return out.toByteArray();
    }

    /** A flat JSON object (the CONNECT line): strings, numbers, booleans and null by name. */
    static final class Json {
        private final String text;
        private int at;

        private Json(String text) {
            this.text = text;
        }

        static Map<String, Object> object(String text) {
            Json json = new Json(text.trim());
            Map<String, Object> out = new LinkedHashMap<String, Object>();
            json.expect('{');
            json.space();
            if (json.peek() == '}') {
                return out;
            }
            while (true) {
                json.space();
                String key = json.string();
                json.space();
                json.expect(':');
                json.space();
                out.put(key, json.value());
                json.space();
                if (json.peek() == ',') {
                    json.at++;
                    continue;
                }
                json.expect('}');
                return out;
            }
        }

        private char peek() {
            return text.charAt(at);
        }

        private void expect(char c) {
            if (text.charAt(at) != c) {
                throw new IllegalArgumentException("expected " + c + " at " + at + " of " + text);
            }
            at++;
        }

        private void space() {
            while (at < text.length() && Character.isWhitespace(text.charAt(at))) {
                at++;
            }
        }

        private String string() {
            expect('"');
            StringBuilder out = new StringBuilder();
            while (true) {
                char c = text.charAt(at++);
                if (c == '"') {
                    return out.toString();
                }
                if (c == '\\') {
                    char e = text.charAt(at++);
                    switch (e) {
                        case 'n':
                            out.append('\n');
                            break;
                        case 't':
                            out.append('\t');
                            break;
                        case 'r':
                            out.append('\r');
                            break;
                        case 'u':
                            out.append((char) Integer.parseInt(text.substring(at, at + 4), 16));
                            at += 4;
                            break;
                        default:
                            out.append(e);
                    }
                } else {
                    out.append(c);
                }
            }
        }

        private Object value() {
            char c = peek();
            if (c == '"') {
                return string();
            }
            if (text.startsWith("true", at)) {
                at += 4;
                return Boolean.TRUE;
            }
            if (text.startsWith("false", at)) {
                at += 5;
                return Boolean.FALSE;
            }
            if (text.startsWith("null", at)) {
                at += 4;
                return null;
            }
            int start = at;
            while (at < text.length() && "-+.0123456789eE".indexOf(text.charAt(at)) >= 0) {
                at++;
            }
            return Long.parseLong(text.substring(start, at));
        }
    }
}
