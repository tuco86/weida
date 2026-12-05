package net.doodleshnookie.weida.http;

import static java.nio.charset.StandardCharsets.ISO_8859_1;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Locale;

/**
 * A scripted peer (the Python package's tests/integration/peer.py, the
 * JavaScript package's test/integration/peer.js): a listening socket that
 * reads one request head and answers with the bytes a test wrote, for what
 * the package's own server would never send (a close-delimited body, a
 * malformed head, a connection that drops mid-body), and a raw client for
 * what its own client would never send.
 */
final class Peer implements AutoCloseable {
    private static final byte[] CRLF2 = {'\r', '\n', '\r', '\n'};

    private final ServerSocket listener;
    private final List<String> parts;
    /** The request heads, as ISO-8859-1 text. */
    final List<String> requests = Collections.synchronizedList(new ArrayList<String>());
    final int port;
    final String url;

    /**
     * Accepts connections one after another; for each, reads a request head
     * (up to the blank line), records it, sends {@code parts} one after the
     * other, each flushed, and closes.
     */
    static Peer start(String... parts) throws IOException {
        return new Peer(Arrays.asList(parts));
    }

    private Peer(List<String> parts) throws IOException {
        this.parts = parts;
        this.listener = new ServerSocket(0, 50, InetAddress.getByName("127.0.0.1"));
        this.port = listener.getLocalPort();
        this.url = "http://127.0.0.1:" + port + "/";
        Thread thread = new Thread(this::serve, "http-test-peer");
        thread.setDaemon(true);
        thread.start();
    }

    private void serve() {
        while (true) {
            try (Socket socket = listener.accept()) {
                String head = readHead(socket.getInputStream());
                if (head == null) {
                    continue;
                }
                requests.add(head);
                OutputStream out = socket.getOutputStream();
                for (String part : parts) {
                    out.write(part.getBytes(ISO_8859_1));
                    out.flush();
                }
            } catch (IOException gone) {
                if (listener.isClosed()) {
                    return;
                }
            }
        }
    }

    /** The request head up to and with the blank line, or {@code null} where the connection ended before it. */
    private static String readHead(InputStream in) throws IOException {
        ByteArrayOutputStream head = new ByteArrayOutputStream();
        int matched = 0;
        while (matched < CRLF2.length) {
            int b = in.read();
            if (b < 0) {
                return null;
            }
            head.write(b);
            matched = b == CRLF2[matched] ? matched + 1 : (b == '\r' ? 1 : 0);
        }
        return head.toString(ISO_8859_1);
    }

    @Override
    public void close() throws IOException {
        listener.close();
    }

    /** Sends {@code request} on a fresh connection and returns everything the server answered until it closed. */
    static String rawExchange(int port, String request) throws IOException {
        ByteArrayOutputStream answer = new ByteArrayOutputStream();
        try (Socket socket = new Socket(InetAddress.getByName("127.0.0.1"), port)) {
            socket.getOutputStream().write(request.getBytes(ISO_8859_1));
            socket.getOutputStream().flush();
            InputStream in = socket.getInputStream();
            byte[] buffer = new byte[8192];
            for (int n = in.read(buffer); n >= 0; n = in.read(buffer)) {
                answer.write(buffer, 0, n);
            }
        } catch (SocketException reset) {
            // A server that refuses a request may reset the connection: what
            // it answered before is the answer.
        }
        return answer.toString(ISO_8859_1);
    }

    /** The value of the field {@code name} in the head of {@code answer}, or {@code null}. */
    static String header(String answer, String name) {
        String[] lines = answer.split("\r\n\r\n", 2)[0].split("\r\n");
        for (int i = 1; i < lines.length; i++) {
            int at = lines[i].indexOf(':');
            if (at > 0 && lines[i].substring(0, at).trim().toLowerCase(Locale.ROOT).equals(name)) {
                return lines[i].substring(at + 1).trim();
            }
        }
        return null;
    }
}
