package net.doodleshnookie.weida.nng;

import static net.doodleshnookie.weida.nng.Io.UNIT;
import static net.doodleshnookie.weida.nng.Io.WAIT;
import static net.doodleshnookie.weida.nng.Io.bytes;
import static net.doodleshnookie.weida.nng.Io.text;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayInputStream;
import java.io.FileNotFoundException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyFactory;
import java.security.PrivateKey;
import java.security.cert.CertificateFactory;
import java.security.cert.X509Certificate;
import java.security.spec.PKCS8EncodedKeySpec;
import java.util.Base64;
import java.util.Map;
import java.util.Optional;
import net.doodleshnookie.weida.testing.TlsMaterial;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/**
 * {@code tls+tcp://} between two sockets of this package, with the throwaway
 * certificates of crates/jvm/shared/testing/TlsMaterial: what is trusted,
 * what is refused, and what the pipe says about its peer. The library has
 * both sides of TLS, so no scripted peer is needed: a listener is given a
 * certificate and a key, a dialler the authority it trusts. The Python
 * package's tests/integration/test_tls.py and test_values.py's path read at
 * construction (it touches the filesystem).
 */
@Tag("io")
class TlsTest {
    static Map<String, Path> files;

    @BeforeAll
    static void material() throws Exception {
        files = TlsMaterial.certificates();
    }

    static byte[] pem(String name) throws Exception {
        Assumptions.assumeTrue(files != null, "the TLS tests make their certificates with the openssl command line");
        return Files.readAllBytes(files.get(name));
    }

    /** A listener that asks for no client certificate: the default, REQUIRED, needs an authority. */
    static Tls serverTls() throws Exception {
        return Tls.builder().authMode(AuthMode.NONE).cert(pem("server.pem")).key(pem("server.key")).build();
    }

    static Tls clientTls(String authority) throws Exception {
        return Tls.builder().ca(pem(authority)).serverName("localhost").build();
    }

    static RepSocket server(Context ctx, Tls tls) {
        return new RepSocket(ctx, SocketOptions.builder().tls(tls).build());
    }

    static ReqSocket client(Context ctx, Tls tls) {
        return new ReqSocket(ctx, SocketOptions.builder().tls(tls).build());
    }

    static String listen(NngSocket socket) throws Exception {
        String url = socket.listen("tls+tcp://127.0.0.1:0", WAIT, UNIT);
        assertTrue(url.startsWith("tls+tcp://127.0.0.1:"), url);
        return url;
    }

    @Test
    void aRequestCrossesATlsPipeTheDiallerVerified() throws Exception {
        try (Context ctx = new Context(); RepSocket server = server(ctx, serverTls());
                ReqSocket client = client(ctx, clientTls("ca.pem")); PullSocket plain = new PullSocket(ctx);
                PushSocket pusher = new PushSocket(ctx)) {
            client.dial(listen(server), WAIT, UNIT);
            client.send(bytes("over tls"), WAIT, UNIT);
            assertEquals("over tls", text(server.recv(WAIT, UNIT)));
            server.send(bytes("sealed"), WAIT, UNIT);
            assertEquals("sealed", text(client.recv(WAIT, UNIT)));

            PipeInfo pipe = client.pipes().get(0);
            assertEquals("dial", pipe.role());
            assertEquals(Optional.of(true), pipe.tlsVerified());
            assertTrue(pipe.url().startsWith("tls+tcp://"), pipe.url());
            assertEquals("rep", pipe.peer());
            // An ordinary TCP pipe says nothing about TLS.
            pusher.dial(plain.listen("tcp://127.0.0.1:0", WAIT, UNIT), WAIT, UNIT);
            assertEquals(Optional.empty(), pusher.pipes().get(0).tlsVerified());
        }
    }

    @Test
    void aServerTheDiallerDoesNotTrustIsAPeerAuthenticationFailure() throws Exception {
        try (Context ctx = new Context(); RepSocket server = server(ctx, serverTls());
                ReqSocket client = client(ctx, clientTls("other.pem"))) {
            String url = listen(server);
            Io.fails("EPEERAUTH", () -> client.dial(url, WAIT, UNIT));
            assertEquals(0, client.pipeCount());
        }
    }

    @Test
    void aCertificateForAnotherNameIsRefused() throws Exception {
        Tls wrong = Tls.builder().ca(pem("ca.pem")).serverName("elsewhere.example").build();
        try (Context ctx = new Context(); RepSocket server = server(ctx, serverTls()); ReqSocket client = client(ctx, wrong)) {
            String url = listen(server);
            Io.fails("EPEERAUTH", () -> client.dial(url, WAIT, UNIT));
        }
    }

    @Test
    void aListenerThatAsksForAClientCertificateSeesIt() throws Exception {
        Tls listening = Tls.builder().ca(pem("ca.pem")).cert(pem("server.pem")).key(pem("server.key"))
                .authMode(AuthMode.REQUIRED).build();
        Tls dialling = Tls.builder().ca(pem("ca.pem")).serverName("localhost").cert(pem("client.pem"))
                .key(pem("client.key")).build();
        try (Context ctx = new Context(); RepSocket server = server(ctx, listening); ReqSocket client = client(ctx, dialling)) {
            client.dial(listen(server), WAIT, UNIT);
            client.send(bytes("who am I"), WAIT, UNIT);
            assertEquals("who am I", text(server.recv(WAIT, UNIT)));
            PipeInfo pipe = server.pipes().get(0);
            assertEquals("listen", pipe.role());
            assertEquals(Optional.of(true), pipe.tlsVerified());
            assertEquals(TlsMaterial.CLIENT_SUBJECT, pipe.tlsCommonName());
        }
    }

    @Test
    void aDiallerWithNoCertificateIsRefusedWhereOneIsRequired() throws Exception {
        Tls listening = Tls.builder().ca(pem("ca.pem")).cert(pem("server.pem")).key(pem("server.key"))
                .authMode(AuthMode.REQUIRED).build();
        try (Context ctx = new Context(); RepSocket server = server(ctx, listening);
                ReqSocket client = client(ctx, clientTls("ca.pem"))) {
            String url = listen(server);
            NngException refused = assertThrows(NngException.class, () -> client.dial(url, WAIT, UNIT));
            assertTrue(refused.getMessage().contains("CertificateRequired"), refused.getMessage());
            assertEquals(0, server.pipeCount());
            assertEquals(0, client.pipeCount());
        }
    }

    @Test
    void aListenerWithNoCertificateIsRefusedWhenItListens() throws Exception {
        try (Context ctx = new Context();
                RepSocket bare = server(ctx, Tls.builder().authMode(AuthMode.NONE).build())) {
            Io.fails("EINVAL", () -> bare.listen("tls+tcp://127.0.0.1:0", WAIT, UNIT));
        }
    }

    @Test
    void theTermsAreReadFromFilesKeysAndCertificatesAsObjects() throws Exception {
        // Files are read when the builder is told their path, so a missing
        // file fails at the line that named it; certificate and key objects
        // are PEM by another name.
        byte[] ca = pem("ca.pem");
        assertArrayEquals(ca, Tls.builder().caFile(files.get("ca.pem").toString()).build().ca());
        Path dir = Files.createTempDirectory("weida-nng-");
        assertThrows(FileNotFoundException.class, () -> Tls.builder().caFile(dir.resolve("missing.pem").toString()));
        Path both = dir.resolve("both.pem");
        byte[] other = pem("other.pem");
        byte[] joined = new byte[ca.length + other.length];
        System.arraycopy(ca, 0, joined, 0, ca.length);
        System.arraycopy(other, 0, joined, ca.length, other.length);
        Files.write(both, joined);
        assertEquals(2, ValuesTest.count(Tls.builder().caFile(both.toString()).build().ca(), "BEGIN CERTIFICATE"));

        X509Certificate certificate = (X509Certificate) CertificateFactory.getInstance("X.509")
                .generateCertificate(new ByteArrayInputStream(pem("server.pem")));
        Tls listening = Tls.builder().authMode(AuthMode.NONE).cert(certificate).key(privateKey(pem("server.key")))
                .build();
        Tls dialling = Tls.builder().caFile(files.get("ca.pem").toString()).serverName("localhost").build();
        Tls fromFiles = Tls.builder().authMode(AuthMode.NONE).certFile(files.get("server.pem").toString())
                .keyFile(files.get("server.key").toString()).build();
        for (Tls server : new Tls[] {listening, fromFiles}) {
            try (Context ctx = new Context(); RepSocket rep = server(ctx, server); ReqSocket req = client(ctx, dialling)) {
                req.dial(listen(rep), WAIT, UNIT);
                req.send(bytes("from objects and files"), WAIT, UNIT);
                assertEquals("from objects and files", text(rep.recv(WAIT, UNIT)));
            }
        }
    }

    /** The PKCS#8 key of an {@code openssl req -newkey ec -nodes} PEM file. */
    static PrivateKey privateKey(byte[] pem) throws Exception {
        String text = new String(pem, java.nio.charset.StandardCharsets.US_ASCII);
        String body = text.replaceAll("-----[A-Z ]+-----", "").replaceAll("\\s", "");
        return KeyFactory.getInstance("EC").generatePrivate(new PKCS8EncodedKeySpec(Base64.getDecoder().decode(body)));
    }
}
