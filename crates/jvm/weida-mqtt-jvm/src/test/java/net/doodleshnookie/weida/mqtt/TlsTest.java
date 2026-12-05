package net.doodleshnookie.weida.mqtt;

import static java.nio.charset.StandardCharsets.US_ASCII;
import static java.util.concurrent.TimeUnit.SECONDS;
import static net.doodleshnookie.weida.testing.Waits.UNIT;
import static net.doodleshnookie.weida.testing.Waits.WAIT;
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
import net.doodleshnookie.weida.testing.Waits;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/**
 * TLS ({@code mqtts}) against a scripted peer that speaks TLS with the JDK's
 * {@code javax.net.ssl} and the throwaway certificates of
 * crates/jvm/shared/testing/TlsMaterial: what is trusted, what is refused,
 * and what the client says about it. The peer answers a CONNECT with a
 * CONNACK and reads until the client goes; no broker is involved, because
 * the claim is the handshake. The Python package's
 * tests/integration/test_tls.py.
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

    /** What the peer saw of each connection: its protocol and the client's certificate subject, if any. */
    static final class Seen {
        final String protocol;
        final String clientSubject;

        Seen(String protocol, String clientSubject) {
            this.protocol = protocol;
            this.clientSubject = clientSubject;
        }
    }

    /** A TLS peer with the server certificate; {@code requireClientCertificate} makes it ask for one of {@code ca}. */
    static Peer tlsServer(List<Seen> seen, boolean requireClientCertificate) throws Exception {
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
        return Peer.startTls(link -> {
            assertEquals(Peer.CONNECT, link.read().kind);
            SSLSession session = ((SSLSocket) link.socket).getSession();
            String subject = null;
            if (requireClientCertificate) {
                subject = ((X509Certificate) session.getPeerCertificates()[0]).getSubjectX500Principal().getName();
            }
            seen.add(new Seen(session.getProtocol(), subject));
            link.send(Peer.connack());
            link.drain();
        }, context, requireClientCertificate);
    }

    static Connection connected(Context context, Peer server, Tls tls, String clientId) throws InterruptedException {
        return context.connect(server.address,
                ConnectOptions.builder(clientId).tls(tls).connectTimeout(5, SECONDS).build(), WAIT, UNIT);
    }

    @Test
    void aServerTheClientTrustsIsAnEncryptedConnection() throws Exception {
        List<Seen> seen = Collections.synchronizedList(new ArrayList<>());
        try (Peer server = tlsServer(seen, false); Context context = new Context(1);
                Connection connection = connected(context, server,
                        Tls.builder().ca(pem("ca.pem")).serverName("localhost").build(), "tls-1")) {
            assertTrue(connection.client().isEncrypted());
            assertTrue(List.of("TLSv1.2", "TLSv1.3").contains(seen.get(0).protocol), seen.get(0).protocol);
            assertEquals(List.of(), server.failures);
            connection.client().disconnect(WAIT, UNIT);
        }
    }

    @Test
    void anAuthorityIsAPathAnX509CertificateOrAList() throws Exception {
        String path = files().get("ca.pem").toString();
        List<Tls> terms = List.of(Tls.builder().caFile(path).serverName("localhost").build(),
                Tls.builder().ca(Pem.parseCertificates(pem("ca.pem"))).serverName("localhost").build(),
                Tls.builder().ca(pem("other.pem")).caFile(path).serverName("localhost").build());
        try (Peer server = tlsServer(Collections.synchronizedList(new ArrayList<>()), false);
                Context context = new Context(1)) {
            for (Tls tls : terms) {
                try (Connection connection = connected(context, server, tls, "tls-1")) {
                    assertTrue(connection.client().isEncrypted());
                    connection.client().disconnect(WAIT, UNIT);
                }
            }
        }
    }

    @Test
    void theHostOfTheAddressIsTheDefaultServerName() throws Exception {
        // The certificate names 127.0.0.1, the host of the address.
        try (Peer server = tlsServer(Collections.synchronizedList(new ArrayList<>()), false);
                Context context = new Context(1);
                Connection connection = connected(context, server, Tls.builder().ca(pem("ca.pem")).build(), "tls-1")) {
            assertTrue(connection.client().isEncrypted());
            connection.client().disconnect(WAIT, UNIT);
        }
    }

    @Test
    void aMissingAuthorityFileIsRefusedAtConstruction() {
        String missing = files().get("ca.pem") + ".missing";
        assertThrows(MqttException.class,
                () -> ConnectOptions.builder("c").tls(Tls.builder().caFile(missing).build()).build());
    }

    @Test
    void aServerOfAnotherAuthorityIsNotTrusted() throws Exception {
        try (Peer server = tlsServer(Collections.synchronizedList(new ArrayList<>()), false);
                Context context = new Context(1)) {
            MqttException e = assertThrows(MqttException.class, () -> connected(context, server,
                    Tls.builder().ca(pem("other.pem")).serverName("localhost").build(), "tls-1"));
            assertEquals("Io", e.kind());
            assertTrue(e.getMessage().contains("UnknownIssuer"), e.getMessage());
        }
    }

    @Test
    void aCertificateForAnotherNameIsNotAccepted() throws Exception {
        try (Peer server = tlsServer(Collections.synchronizedList(new ArrayList<>()), false);
                Context context = new Context(1)) {
            MqttException e = assertThrows(MqttException.class, () -> connected(context, server,
                    Tls.builder().ca(pem("ca.pem")).serverName("other.example").build(), "tls-1"));
            assertEquals("Io", e.kind());
            assertTrue(e.getMessage().contains("not valid for name"), e.getMessage());
        }
    }

    @Test
    void notVerifyingAcceptsAnyCertificate() throws Exception {
        try (Peer server = tlsServer(Collections.synchronizedList(new ArrayList<>()), false);
                Context context = new Context(1);
                Connection connection = connected(context, server, Tls.builder().verify(false).build(), "tls-1")) {
            assertTrue(connection.client().isEncrypted());
            connection.client().disconnect(WAIT, UNIT);
        }
    }

    @Test
    void aClientIdentityIsPresentedWhenTheServerAsksForOne() throws Exception {
        List<Seen> seen = Collections.synchronizedList(new ArrayList<>());
        List<Tls> terms = List.of(
                Tls.builder().ca(pem("ca.pem")).identity(pem("client.pem"), pem("client.key")).serverName("localhost")
                        .build(),
                Tls.builder().ca(pem("ca.pem")).identity(Pem.parseCertificates(pem("client.pem")),
                        privateKey("client.key")).serverName("localhost").build());
        try (Peer server = tlsServer(seen, true); Context context = new Context(1)) {
            for (Tls tls : terms) {
                try (Connection connection = connected(context, server, tls, "tls-identity")) {
                    assertTrue(connection.client().isEncrypted());
                    connection.client().disconnect(WAIT, UNIT);
                }
            }
            Waits.until("both connections seen", () -> seen.size() == 2);
            assertEquals("CN=" + TlsMaterial.CLIENT_SUBJECT, seen.get(0).clientSubject);
            assertEquals("CN=" + TlsMaterial.CLIENT_SUBJECT, seen.get(1).clientSubject);
        }
    }

    @Test
    void withoutTheIdentityAServerThatAsksForOneRefuses() throws Exception {
        try (Peer server = tlsServer(Collections.synchronizedList(new ArrayList<>()), true);
                Context context = new Context(1)) {
            assertThrows(MqttException.class, () -> connected(context, server,
                    Tls.builder().ca(pem("ca.pem")).serverName("localhost").build(), "tls-no-identity"));
        }
    }

    @Test
    void aPrivateKeyThatIsNotAKeyIsRefused() throws Exception {
        Tls tls = Tls.builder().ca(pem("ca.pem")).identity(pem("client.pem"),
                "-----BEGIN PRIVATE KEY-----\nAAAA\n-----END PRIVATE KEY-----\n".getBytes(US_ASCII)).build();
        assertThrows(MqttException.class, () -> ConnectOptions.builder("c").tls(tls).build());
    }
}
