package net.doodleshnookie.weida.amqp;

import static java.nio.charset.StandardCharsets.US_ASCII;
import static java.util.concurrent.TimeUnit.SECONDS;
import static net.doodleshnookie.weida.amqp.Scripted.connected;
import static net.doodleshnookie.weida.amqp.Scripted.utf8;
import static net.doodleshnookie.weida.testing.Waits.UNIT;
import static net.doodleshnookie.weida.testing.Waits.WAIT;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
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
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/**
 * TLS ({@code amqps}) against a scripted peer that speaks TLS with the JDK's
 * {@code javax.net.ssl} and the throwaway certificates of
 * crates/jvm/shared/testing/TlsMaterial, and the SASL mechanism that goes
 * with it: what is trusted, what is refused, and what the client says about
 * itself (the Python package's tests/integration/test_tls.py, the
 * JavaScript package's test/integration/tls.test.js). The peer answers the
 * handshake and a begin and reads until the client goes; no broker is
 * involved, because the claim is the handshake. TLS reaches the connection
 * in the two ways of Part 5 section 5.2: direct (a TLS listener, what
 * {@code amqps} means) and layered (the TLS protocol header in the clear,
 * then TLS on the same socket, then the AMQP header inside).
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

    /** What the peer saw of each connection: its protocol, the client's certificate subject, what SASL received. */
    static final class Seen {
        final String protocol;
        final String clientSubject;
        final List<Object> sasl;

        Seen(String protocol, String clientSubject, List<Object> sasl) {
            this.protocol = protocol;
            this.clientSubject = clientSubject;
            this.sasl = sasl;
        }
    }

    /**
     * A TLS peer: {@code layered} or direct, a client certificate of
     * {@code ca} asked for with {@code requireClientCertificate}, a SASL layer
     * offering {@code sasl} unless that is {@code null}.
     */
    static Peer tlsPeer(List<Seen> seen, boolean layered, boolean requireClientCertificate, String sasl)
            throws Exception {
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
        SSLContext context = SSLContext.getInstance("TLS");
        context.init(keyManagers.getKeyManagers(), trustManagers == null ? null : trustManagers.getTrustManagers(),
                null);
        Peer.Script script = p -> {
            SSLSession session = ((SSLSocket) p.socket).getSession();
            String subject = null;
            if (requireClientCertificate) {
                subject = ((X509Certificate) session.getPeerCertificates()[0]).getSubjectX500Principal().getName();
            }
            List<Object> received = sasl == null ? null : p.sasl(sasl);
            seen.add(new Seen(session.getProtocol(), subject, received));
            p.handshake();
            p.answerBegin();
            p.expectClose();
        };
        return layered ? Peer.startLayered(script, context, requireClientCertificate)
                : Peer.startTls(script, context, requireClientCertificate);
    }

    static Peer tlsPeer(List<Seen> seen) throws Exception {
        return tlsPeer(seen, false, false, null);
    }

    static ConnectOptions.Builder options(TlsClient tls) {
        return ConnectOptions.builder().containerId("tls").handshakeTimeout(5, SECONDS).tls(tls);
    }

    /** A connection, a session on it, and the close: the settings it was made with. */
    static ConnectionSettings session(Peer server, ConnectOptions options) throws Exception {
        try (Connection connection = connected(server, options)) {
            connection.begin(WAIT, UNIT).close();
            ConnectionSettings settings = connection.options();
            connection.close(WAIT, UNIT);
            return settings;
        }
    }

    static List<Seen> seen() {
        return Collections.synchronizedList(new ArrayList<>());
    }

    static void assertTls(Seen seen) {
        assertTrue(List.of("TLSv1.2", "TLSv1.3").contains(seen.protocol), seen.protocol);
    }

    @Test
    void aServerTheClientTrustsIsAnEncryptedConnection() throws Exception {
        List<Seen> seen = seen();
        try (Peer server = tlsPeer(seen)) {
            TlsClient tls = TlsClient.builder().ca(pem("ca.pem")).serverName("localhost").build();
            assertEquals(TlsMode.DIRECT, session(server, options(tls).build()).tlsMode(), "the default with TLS");
            assertEquals(List.of(), server.failures);
        }
        assertTls(seen.get(0));
    }

    @Test
    void layeredTlsIsNegotiatedInBand() throws Exception {
        List<Seen> seen = seen();
        try (Peer server = tlsPeer(seen, true, false, null)) {
            TlsClient tls = TlsClient.builder().ca(pem("ca.pem")).serverName("localhost").build();
            assertEquals(TlsMode.LAYERED, session(server, options(tls).tlsMode(TlsMode.LAYERED).build()).tlsMode());
            assertEquals(List.of(), server.failures);
        }
        assertTls(seen.get(0));
    }

    @Test
    void anAuthorityIsPemAFileACertificateOrSeveral() throws Exception {
        List<Seen> seen = seen();
        try (Peer server = tlsPeer(seen)) {
            String path = files().get("ca.pem").toString();
            List<TlsClient> clients = List.of(
                    TlsClient.builder().ca(pem("ca.pem")).serverName("localhost").build(),
                    TlsClient.builder().caFile(path).serverName("localhost").build(),
                    TlsClient.builder().ca(Pem.parseCertificates(pem("ca.pem"))).serverName("localhost").build(),
                    TlsClient.builder().ca(pem("other.pem")).caFile(path).serverName("localhost").build());
            for (TlsClient tls : clients) {
                session(server, options(tls).build());
            }
            assertEquals(List.of(), server.failures);
        }
        assertEquals(4, seen.size());
    }

    @Test
    void theHostOfTheConnectionIsTheDefaultServerName() throws Exception {
        // The certificate names 127.0.0.1, the host of the connection.
        try (Peer server = tlsPeer(seen())) {
            session(server, options(TlsClient.builder().ca(pem("ca.pem")).build()).build());
            assertEquals(List.of(), server.failures);
        }
    }

    @Test
    void aServerOfAnotherAuthorityIsNotTrusted() throws Exception {
        try (Peer server = tlsPeer(seen())) {
            TlsClient tls = TlsClient.builder().ca(pem("other.pem")).serverName("localhost").build();
            AmqpException e = assertThrows(AmqpException.class, () -> connected(server, options(tls).build()));
            assertTrue(e.getMessage().contains("UnknownIssuer"), e.getMessage());
        }
    }

    @Test
    void aCertificateForAnotherNameIsNotAccepted() throws Exception {
        try (Peer server = tlsPeer(seen())) {
            TlsClient tls = TlsClient.builder().ca(pem("ca.pem")).serverName("other.example").build();
            AmqpException e = assertThrows(AmqpException.class, () -> connected(server, options(tls).build()));
            assertTrue(e.getMessage().contains("not valid for name"), e.getMessage());
        }
    }

    @Test
    void theServerNameCanBeSetOnTheConnectionInstead() throws Exception {
        try (Peer server = tlsPeer(seen())) {
            TlsClient tls = TlsClient.builder().ca(pem("ca.pem")).build();
            assertEquals("localhost",
                    session(server, options(tls).tlsServerName("localhost").build()).tlsServerName());
            assertEquals(List.of(), server.failures);
        }
    }

    @Test
    void notVerifyingAcceptsAnyCertificate() throws Exception {
        try (Peer server = tlsPeer(seen())) {
            session(server, options(TlsClient.builder().verify(false).build()).build());
            assertEquals(List.of(), server.failures);
        }
    }

    /** The refusal of a connect with {@code tls} to port 1, which is never dialled. */
    static AmqpException refused(TlsClient tls) {
        return assertThrows(AmqpException.class, () -> Amqp.connect("127.0.0.1", 1, options(tls).build(), WAIT, UNIT));
    }

    @Test
    void verifyingWithNoAuthorityIsRefusedBeforeASocketIsOpened() {
        files();
        assertEquals("Configuration", refused(TlsClient.builder().build()).kind());
    }

    @Test
    void aMissingAuthorityFileIsRefused() {
        refused(TlsClient.builder().caFile(files().get("ca.pem") + ".missing").build());
    }

    @Test
    void aPrivateKeyThatIsNotAKeyIsRefused() throws Exception {
        TlsClient tls = TlsClient.builder().ca(pem("ca.pem"))
                .identity(pem("client.pem"), utf8("-----BEGIN PRIVATE KEY-----\nAAAA\n-----END PRIVATE KEY-----\n"))
                .build();
        assertEquals("Configuration", refused(tls).kind());
    }

    @Test
    void aClientIdentityIsPresentedAndExternalAuthenticatesWithIt() throws Exception {
        List<Seen> seen = seen();
        try (Peer server = tlsPeer(seen, false, true, "EXTERNAL")) {
            List<TlsClient> clients = List.of(
                    TlsClient.builder().ca(pem("ca.pem")).identity(pem("client.pem"), pem("client.key"))
                            .serverName("localhost").build(),
                    TlsClient.builder().ca(pem("ca.pem"))
                            .identity(Pem.parseCertificates(pem("client.pem")), privateKey("client.key"))
                            .serverName("localhost").build());
            for (TlsClient tls : clients) {
                assertEquals("EXTERNAL", session(server, options(tls).saslExternal(true).build()).saslMechanism());
            }
            assertEquals(List.of(), server.failures);
        }
        assertEquals(2, seen.size());
        for (Seen s : seen) {
            assertTrue(s.clientSubject.contains("CN=" + TlsMaterial.CLIENT_SUBJECT), s.clientSubject);
            // EXTERNAL says "the identity is in the certificate", so it sends none.
            assertEquals("EXTERNAL", s.sasl.get(0));
            assertTrue(s.sasl.get(1) == null || ((byte[]) s.sasl.get(1)).length == 0);
        }
    }

    @Test
    void anExternalAuthorizationIdentityIsTheInitialResponse() throws Exception {
        List<Seen> seen = seen();
        try (Peer server = tlsPeer(seen, false, false, "EXTERNAL")) {
            TlsClient tls = TlsClient.builder().ca(pem("ca.pem")).serverName("localhost").build();
            assertEquals("alice", session(server, options(tls).saslExternal("alice").build()).saslAuthzid());
            assertEquals(List.of(), server.failures);
        }
        assertEquals("EXTERNAL", seen.get(0).sasl.get(0));
        assertArrayEquals(utf8("alice"), (byte[]) seen.get(0).sasl.get(1));
    }

    @Test
    void withoutTheIdentityAServerThatAsksForOneRefuses() throws Exception {
        try (Peer server = tlsPeer(seen(), false, true, null)) {
            TlsClient tls = TlsClient.builder().ca(pem("ca.pem")).serverName("localhost").build();
            assertThrows(AmqpException.class, () -> connected(server, options(tls).build()));
        }
    }
}
