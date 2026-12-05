package net.doodleshnookie.weida.nats;

import static java.nio.charset.StandardCharsets.US_ASCII;
import static java.nio.charset.StandardCharsets.UTF_8;
import static net.doodleshnookie.weida.testing.Waits.UNIT;
import static net.doodleshnookie.weida.testing.Waits.WAIT;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyFactory;
import java.security.KeyStore;
import java.security.PrivateKey;
import java.security.cert.X509Certificate;
import java.security.spec.PKCS8EncodedKeySpec;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLSession;
import javax.net.ssl.SSLSocket;
import javax.net.ssl.TrustManagerFactory;
import net.doodleshnookie.weida.core.Pem;
import net.doodleshnookie.weida.testing.TlsMaterial;
import net.doodleshnookie.weida.testing.Waits;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/**
 * TLS against a scripted peer that speaks TLS with the JDK's
 * {@code javax.net.ssl} and the throwaway certificates of
 * crates/jvm/shared/testing/TlsMaterial: what is trusted, what is refused,
 * and what the client says about it. The Python package's
 * tests/integration/test_tls.py, the JavaScript package's tls.test.js.
 *
 * <p>The peer sends an INFO that says {@code tls_required} in the clear,
 * upgrades the connection in place when the client starts the handshake (NATS
 * has no second port), answers a CONNECT and a PING and delivers a
 * publication to an exact subscription. No nats-server is involved, because
 * the claim is the handshake.
 */
@Tag("io")
class TlsTest {
    private static final char[] PASSWORD = "weida".toCharArray();
    private static Map<String, Path> files;

    @BeforeAll
    static void material() throws Exception {
        files = TlsMaterial.certificates();
    }

    static Map<String, Path> files() {
        Assumptions.assumeTrue(files != null, "the TLS tests make their certificates with the openssl command line");
        return files;
    }

    static byte[] pem(String name) throws IOException {
        return Files.readAllBytes(files().get(name));
    }

    /** A PKCS#8 private key of a PEM file, converted with openssl where it is a traditional one. */
    static PrivateKey privateKey(String name) throws Exception {
        Path file = files().get(name);
        String text = Files.readString(file, US_ASCII);
        if (!text.contains("-----BEGIN PRIVATE KEY-----")) {
            Process process = new ProcessBuilder("openssl", "pkcs8", "-topk8", "-nocrypt", "-in", file.toString())
                    .redirectErrorStream(true).start();
            text = new String(process.getInputStream().readAllBytes(), US_ASCII);
            assertEquals(0, process.waitFor(), text);
        }
        String base64 = text.substring(text.indexOf("-----BEGIN PRIVATE KEY-----") + 27,
                text.indexOf("-----END PRIVATE KEY-----")).replaceAll("\\s", "");
        return KeyFactory.getInstance("EC").generatePrivate(new PKCS8EncodedKeySpec(Base64.getDecoder().decode(base64)));
    }

    /** What the peer saw of one connection: its protocol, the client's certificate subject and its CONNECT. */
    static final class Seen {
        final String protocol;
        final String clientSubject;
        volatile Map<String, Object> connect;

        Seen(String protocol, String clientSubject) {
            this.protocol = protocol;
            this.clientSubject = clientSubject;
        }
    }

    /**
     * A NATS server that upgrades in place, with the server certificate;
     * {@code requireClientCertificate} makes it ask for one of {@code ca}. A
     * handshake the client refuses is in {@link #failures}.
     */
    static final class Peer implements AutoCloseable {
        final int port;
        final List<Seen> seen = Collections.synchronizedList(new ArrayList<>());
        final List<Throwable> failures = Collections.synchronizedList(new ArrayList<>());
        private final ServerSocket listener;
        private final SSLContext context;
        private final boolean requireClientCertificate;

        Peer(boolean requireClientCertificate) throws Exception {
            X509Certificate[] chain = Pem.parseCertificates(pem("server.pem"));
            KeyStore keys = KeyStore.getInstance("PKCS12");
            keys.load(null, null);
            keys.setKeyEntry("server", privateKey("server.key"), PASSWORD, chain);
            KeyManagerFactory keyManagers = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
            keyManagers.init(keys, PASSWORD);
            TrustManagerFactory trustManagers = null;
            if (requireClientCertificate) {
                KeyStore anchors = KeyStore.getInstance("PKCS12");
                anchors.load(null, null);
                anchors.setCertificateEntry("ca", Pem.parseCertificates(pem("ca.pem"))[0]);
                trustManagers = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
                trustManagers.init(anchors);
            }
            this.context = SSLContext.getInstance("TLS");
            context.init(keyManagers.getKeyManagers(),
                    trustManagers == null ? null : trustManagers.getTrustManagers(), null);
            this.requireClientCertificate = requireClientCertificate;
            this.listener = new ServerSocket(0, 50, InetAddress.getByName("127.0.0.1"));
            this.port = listener.getLocalPort();
            Thread acceptor = new Thread(this::accept, "tls-peer-accept");
            acceptor.setDaemon(true);
            acceptor.start();
        }

        private void accept() {
            while (!listener.isClosed()) {
                Socket socket;
                try {
                    socket = listener.accept();
                } catch (IOException closed) {
                    return;
                }
                Thread connection = new Thread(() -> serve(socket), "tls-peer-connection");
                connection.setDaemon(true);
                connection.start();
            }
        }

        private void serve(Socket plain) {
            try (Socket socket = plain) {
                socket.getOutputStream().write(("INFO {\"server_id\":\"TLS\",\"server_name\":\"tls-peer\","
                        + "\"version\":\"2.14.0\",\"proto\":1,\"max_payload\":1048576,\"headers\":true,"
                        + "\"tls_required\":true}\r\n").getBytes(UTF_8));
                socket.getOutputStream().flush();
                SSLSocket secure = (SSLSocket) context.getSocketFactory().createSocket(socket, "127.0.0.1",
                        socket.getPort(), true);
                secure.setUseClientMode(false);
                secure.setNeedClientAuth(requireClientCertificate);
                try {
                    secure.startHandshake();
                } catch (IOException refused) {
                    failures.add(refused);
                    return;
                }
                SSLSession session = secure.getSession();
                String subject = requireClientCertificate
                        ? ((X509Certificate) session.getPeerCertificates()[0]).getSubjectX500Principal().getName()
                        : null;
                Seen record = new Seen(session.getProtocol(), subject);
                seen.add(record);
                talk(secure, record);
            } catch (IOException gone) {
                // The client went.
            }
        }

        /** CONNECT, PING, SUB and PUB to the subscriptions of the exact subject. */
        private static void talk(SSLSocket secure, Seen record) throws IOException {
            InputStream in = secure.getInputStream();
            OutputStream out = secure.getOutputStream();
            List<String[]> subscriptions = new ArrayList<>();
            while (true) {
                String line = line(in);
                if (line == null) {
                    return;
                }
                String[] parts = line.trim().split("\\s+");
                String verb = parts[0].toUpperCase(java.util.Locale.ROOT);
                if (verb.equals("CONNECT")) {
                    record.connect = Scripted.Json.object(line.substring("CONNECT ".length()));
                } else if (verb.equals("PING")) {
                    out.write("PONG\r\n".getBytes(UTF_8));
                    out.flush();
                } else if (verb.equals("SUB")) {
                    subscriptions.add(new String[] {parts[1], parts[parts.length - 1]});
                } else if (verb.equals("PUB")) {
                    byte[] payload = in.readNBytes(Integer.parseInt(parts[parts.length - 1]));
                    in.readNBytes(2);
                    for (String[] subscription : subscriptions) {
                        if (subscription[0].equals(parts[1])) {
                            out.write(Scripted.msg(parts[1], Long.parseLong(subscription[1]), payload, null));
                        }
                    }
                    out.flush();
                }
            }
        }

        private static String line(InputStream in) throws IOException {
            ByteArrayOutputStream out = new ByteArrayOutputStream();
            int previous = -1;
            while (true) {
                int b = in.read();
                if (b < 0) {
                    return null;
                }
                if (previous == '\r' && b == '\n') {
                    String text = out.toString(UTF_8);
                    return text.substring(0, text.length() - 1);
                }
                out.write(b);
                previous = b;
            }
        }

        @Override
        public void close() throws IOException {
            listener.close();
        }
    }

    static Connection connected(Peer server, TlsConfig tls) throws InterruptedException {
        return connected(server, ConnectOptions.builder().tls(tls));
    }

    static Connection connected(Peer server, ConnectOptions.Builder options) throws InterruptedException {
        return Nats.connect("127.0.0.1", server.port, options.build(), WAIT, UNIT);
    }

    @Test
    void aServerTheClientTrustsIsAnEncryptedConnection() throws Exception {
        try (Peer server = new Peer(false); Connection conn = connected(server,
                TlsConfig.builder().ca(pem("ca.pem")).serverName("localhost").build())) {
            assertEquals(State.Kind.CONNECTED, conn.state().kind());
            assertTrue(conn.info().tlsRequired());
            assertTrue(List.of("TLSv1.2", "TLSv1.3").contains(server.seen.get(0).protocol),
                    server.seen.get(0).protocol);
            assertEquals(List.of(), server.failures);
            conn.close(WAIT, UNIT);
        }
    }

    @Test
    void trafficCrossesTheEncryptedConnection() throws Exception {
        try (Peer server = new Peer(false); Connection conn = connected(server,
                TlsConfig.builder().ca(pem("ca.pem")).serverName("localhost").build())) {
            Subscription orders = conn.subscribe("orders.created", WAIT, UNIT);
            conn.publish("orders.created", "sealed".getBytes(UTF_8), WAIT, UNIT);
            conn.flush(WAIT, UNIT);
            assertEquals("sealed", new String(orders.next(WAIT, UNIT).payload(), UTF_8));
            conn.close(WAIT, UNIT);
            assertEquals(1L, server.seen.get(0).connect.get("protocol"));
            assertEquals(List.of(), server.failures);
        }
    }

    @Test
    void anAuthorityIsAPathAnX509CertificateOrAList() throws Exception {
        String path = files().get("ca.pem").toString();
        List<TlsConfig> terms = List.of(TlsConfig.builder().caFile(path).serverName("localhost").build(),
                TlsConfig.builder().ca(Pem.parseCertificates(pem("ca.pem"))).serverName("localhost").build(),
                TlsConfig.builder().ca(pem("other.pem")).caFile(path).serverName("localhost").build());
        try (Peer server = new Peer(false)) {
            for (TlsConfig tls : terms) {
                try (Connection conn = connected(server, tls)) {
                    assertTrue(conn.state().isUsable());
                    conn.close(WAIT, UNIT);
                }
            }
        }
    }

    @Test
    void theHostOfTheAddressIsTheDefaultServerName() throws Exception {
        // The certificate names 127.0.0.1, the host of the address.
        try (Peer server = new Peer(false);
                Connection conn = connected(server, TlsConfig.builder().ca(pem("ca.pem")).build())) {
            assertTrue(conn.state().isUsable());
            conn.close(WAIT, UNIT);
        }
    }

    @Test
    void theOptionsServerNameIsTheNameWhenTheTermsHaveNone() throws Exception {
        try (Peer server = new Peer(false); Connection conn = connected(server, ConnectOptions.builder()
                .tls(TlsConfig.builder().ca(pem("ca.pem")).build()).tlsServerName("localhost"))) {
            assertTrue(conn.state().isUsable());
            conn.close(WAIT, UNIT);
        }
    }

    @Test
    void aMissingAuthorityFileIsRefusedWhereTheOptionsAreBuilt() {
        String missing = files().get("ca.pem") + ".missing";
        assertThrows(NatsException.class,
                () -> ConnectOptions.builder().tls(TlsConfig.builder().caFile(missing).build()).build());
    }

    @Test
    void verifyingWithNoAuthorityIsAConfigurationError() throws Exception {
        try (Peer server = new Peer(false)) {
            NatsException e = assertThrows(NatsException.class,
                    () -> connected(server, TlsConfig.builder().build()));
            assertEquals("Configuration", e.kind());
        }
    }

    @Test
    void aServerOfAnotherAuthorityIsNotTrusted() throws Exception {
        try (Peer server = new Peer(false)) {
            NatsException e = assertThrows(NatsException.class, () -> connected(server,
                    TlsConfig.builder().ca(pem("other.pem")).serverName("localhost").build()));
            assertTrue(e.getMessage().contains("UnknownIssuer"), e.getMessage());
        }
    }

    @Test
    void aCertificateForAnotherNameIsNotAccepted() throws Exception {
        try (Peer server = new Peer(false)) {
            NatsException e = assertThrows(NatsException.class, () -> connected(server,
                    TlsConfig.builder().ca(pem("ca.pem")).serverName("other.example").build()));
            assertTrue(e.getMessage().contains("not valid for name"), e.getMessage());
        }
    }

    @Test
    void notVerifyingAcceptsAnyCertificate() throws Exception {
        try (Peer server = new Peer(false);
                Connection conn = connected(server, TlsConfig.builder().verify(false).build())) {
            assertTrue(conn.state().isUsable());
            conn.close(WAIT, UNIT);
        }
    }

    @Test
    void aClientIdentityIsPresentedWhenTheServerAsksForOne() throws Exception {
        List<TlsConfig> terms = List.of(
                TlsConfig.builder().ca(pem("ca.pem")).identity(pem("client.pem"), pem("client.key"))
                        .serverName("localhost").build(),
                TlsConfig.builder().ca(pem("ca.pem"))
                        .identity(Pem.parseCertificates(pem("client.pem")), privateKey("client.key"))
                        .serverName("localhost").build());
        try (Peer server = new Peer(true)) {
            for (TlsConfig tls : terms) {
                try (Connection conn = connected(server, tls)) {
                    assertTrue(conn.state().isUsable());
                    conn.close(WAIT, UNIT);
                }
            }
            Waits.until("both connections seen", () -> server.seen.size() == 2);
            assertEquals("CN=" + TlsMaterial.CLIENT_SUBJECT, server.seen.get(0).clientSubject);
            assertEquals("CN=" + TlsMaterial.CLIENT_SUBJECT, server.seen.get(1).clientSubject);
        }
    }

    @Test
    void withoutTheIdentityAServerThatAsksForOneRefuses() throws Exception {
        try (Peer server = new Peer(true)) {
            assertThrows(NatsException.class,
                    () -> connected(server, TlsConfig.builder().ca(pem("ca.pem")).serverName("localhost").build()));
        }
    }

    @Test
    void aPrivateKeyThatIsNotAKeyIsRefused() throws Exception {
        TlsConfig tls = TlsConfig.builder().ca(pem("ca.pem")).identity(pem("client.pem"),
                "-----BEGIN PRIVATE KEY-----\nAAAA\n-----END PRIVATE KEY-----\n".getBytes(US_ASCII))
                .serverName("localhost").build();
        // A PEM block that holds no key is the library's to judge when the
        // connect builds the terms.
        try (Peer server = new Peer(false)) {
            assertEquals("Configuration", assertThrows(NatsException.class, () -> connected(server, tls)).kind());
        }
    }

    @Test
    void aServerThatDemandsTlsIsANamedFailureForAClientThatGaveNone() throws Exception {
        try (Peer server = new Peer(false)) {
            NatsException e = assertThrows(NatsException.class,
                    () -> Nats.connect("127.0.0.1", server.port, null, WAIT, UNIT));
            assertEquals("TlsRequired", e.kind());
        }
    }
}
