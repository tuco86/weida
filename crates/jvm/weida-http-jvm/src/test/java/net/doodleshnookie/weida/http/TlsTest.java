package net.doodleshnookie.weida.http;

import static java.nio.charset.StandardCharsets.US_ASCII;
import static net.doodleshnookie.weida.http.Apps.bytes;
import static net.doodleshnookie.weida.http.Apps.pattern;
import static net.doodleshnookie.weida.http.Apps.text;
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
import java.security.PrivateKey;
import java.security.cert.X509Certificate;
import java.security.spec.PKCS8EncodedKeySpec;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import net.doodleshnookie.weida.core.Pem;
import net.doodleshnookie.weida.testing.TlsMaterial;
import net.doodleshnookie.weida.testing.Waits;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/**
 * TLS: HTTPS speaking HTTP/1.1 or negotiating HTTP/2 by ALPN, HTTP/3 over
 * QUIC, a client certificate, and the refusals, against the package's own
 * server with the throwaway certificates of
 * crates/jvm/shared/testing/TlsMaterial. The Python package's
 * tests/integration/test_tls.py.
 */
@Tag("io")
class TlsTest {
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

    static ServerTls.Builder serverTls(String name) throws IOException {
        return ServerTls.builder(pem(name + ".pem"), pem(name + ".key"));
    }

    static Client client(ClientTls tls, Protocol protocol) {
        return new Client(ClientOptions.builder().tls(tls).protocol(protocol).build());
    }

    static Client client(ClientTls tls) {
        return client(tls, null);
    }

    static ClientTls trusting(String ca) throws IOException {
        return ClientTls.builder().ca(pem(ca)).build();
    }

    /** A server bound to TLS (or QUIC) with the application running. */
    static Apps.Running secured(boolean quic, ServerTls tls) throws InterruptedException {
        Server server = new Server();
        Address address = quic ? server.bindQuic("127.0.0.1:0", tls, WAIT, UNIT)
                : server.bindTls("127.0.0.1:0", tls, WAIT, UNIT);
        return new Apps.Running(server, address, "https");
    }

    static Apps.Running secured() throws Exception {
        return secured(false, serverTls("server").build());
    }

    /** One protocol with the same calls: a GET, a 256 KiB echo, a streamed response and a streamed upload with trailers. */
    static void overEachProtocol(Protocol protocol, boolean quic, Version version) throws Exception {
        try (Apps.Running running = secured(quic, serverTls("server").build());
                Client c = client(trusting("ca.pem"), protocol)) {
            Response response = c.request("GET", running.base + "/three", WAIT, UNIT);
            assertEquals(List.of(200, version), List.of(response.status(), response.version()));
            assertEquals(version.text(), response.headers().get("x-version"));
            assertEquals("https", response.headers().get("x-scheme"));
            assertEquals("abc", text(response.read(1024, WAIT, UNIT)));

            byte[] sent = pattern(256 << 10);
            Response echoed = c.request("POST", running.base + "/echo", null, sent, WAIT, UNIT);
            assertEquals(List.of(200, version), List.of(echoed.status(), echoed.version()));
            assertArrayEquals(sent, echoed.read(1 << 20, WAIT, UNIT));

            Response streamed = c.request("GET", running.base + "/stream", WAIT, UNIT);
            int chunks = 0;
            for (byte[] chunk : streamed) {
                chunks++;
            }
            assertTrue(chunks > 0);
            assertEquals("done", streamed.trailers().get("x-end"));

            try (OpenRequest request = c.open("PUT", running.base + "/trailers", WAIT, UNIT)) {
                request.write(bytes("upload"), WAIT, UNIT);
                Response uploaded = request.finish(Fields.of("x-in", "carried"), WAIT, UNIT);
                assertEquals("carried", text(uploaded.read(100, WAIT, UNIT)));
            }
        }
    }

    @Test
    void aRequestRunsOverHttp1OverTls() throws Exception {
        overEachProtocol(Protocol.HTTP1, false, Version.HTTP_1_1);
    }

    @Test
    void aRequestRunsOverHttp2ByAlpn() throws Exception {
        overEachProtocol(Protocol.AUTO, false, Version.HTTP_2);
    }

    @Test
    void aRequestRunsOverHttp2AsTheOnlyProtocol() throws Exception {
        overEachProtocol(Protocol.HTTP2, false, Version.HTTP_2);
    }

    @Test
    void aRequestRunsOverHttp3OverQuic() throws Exception {
        overEachProtocol(Protocol.HTTP3, true, Version.HTTP_3);
    }

    @Test
    void fiftyRequestsShareOneHttp2Connection() throws Exception {
        try (Apps.Running running = secured(); Client c = client(trusting("ca.pem"))) {
            // One request first: requests that dial the origin at the same
            // moment each make an HTTP/2 connection, and the library closes
            // all but the first of them after its request, which the peer
            // sees as a reset (B-394 in docs/BACKLOG.md, found with the Python
            // package).
            assertEquals(Version.HTTP_2, c.request("GET", running.base + "/three", WAIT, UNIT).version());
            List<CompletableFuture<byte[]>> results = new ArrayList<>();
            for (int n = 0; n < 50; n++) {
                results.add(c.requestAsync("POST", running.base + "/echo", null, pattern(2000 + n))
                        .thenCompose(response -> {
                            assertEquals(Version.HTTP_2, response.version());
                            return response.readAsync(1 << 20);
                        }));
            }
            for (int n = 0; n < 50; n++) {
                assertArrayEquals(pattern(2000 + n), Waits.within("echo " + n, results.get(n)));
            }
        }
    }

    @Test
    void aCertificateOfAnotherAuthorityIsRefused() throws Exception {
        try (Apps.Running running = secured(); Client c = client(trusting("other.pem"))) {
            assertEquals("Tls", assertThrows(HttpException.class,
                    () -> c.request("GET", running.base + "/three", WAIT, UNIT)).kind());
        }
    }

    @Test
    void noVerificationAcceptsAnyCertificate() throws Exception {
        try (Apps.Running running = secured();
                Client c = client(ClientTls.builder().ca(pem("other.pem")).verify(false).build())) {
            assertEquals(200, c.request("GET", running.base + "/three", WAIT, UNIT).status());
        }
    }

    @Test
    void theNameCheckedIsTheHostOfTheUrl() throws Exception {
        // The server certificate carries localhost and 127.0.0.1;
        // elsewhere's carries only elsewhere.test, so the same URL host is
        // refused there. (The Python package's test reached 127.0.0.2
        // before, which loopback answers on Linux only.)
        try (Apps.Running running = secured(); Client c = client(trusting("ca.pem"))) {
            for (String host : new String[] {"127.0.0.1", "localhost"}) {
                assertEquals(200, c.request("GET", "https://" + host + ":" + running.address.port() + "/three", WAIT,
                        UNIT).status(), host);
            }
            try (Apps.Running elsewhere = secured(false, serverTls("elsewhere").build())) {
                assertEquals("Tls", assertThrows(HttpException.class,
                        () -> c.request("GET", elsewhere.base + "/three", WAIT, UNIT)).kind());
            }
        }
    }

    @Test
    void aClientCertificateIsRequiredWhenTheServerRequiresOne() throws Exception {
        ServerTls tls = serverTls("server").clientCa(pem("ca.pem")).clientAuth(ClientAuth.REQUIRED).build();
        try (Apps.Running running = secured(false, tls);
                Client withOne = client(ClientTls.builder().ca(pem("ca.pem"))
                        .identity(pem("client.pem"), pem("client.key")).build());
                Client without = client(trusting("ca.pem"))) {
            assertEquals(200, withOne.request("GET", running.base + "/three", WAIT, UNIT).status());
            // TLS 1.3 reports a refused certificate after the handshake.
            assertThrows(HttpException.class,
                    () -> without.request("GET", running.base + "/three", WAIT, UNIT).read(10, WAIT, UNIT));
        }
    }

    @Test
    void anAnchorIsPemAPathAnX509CertificateOrSeveral() throws Exception {
        X509Certificate ca = Pem.parseCertificates(pem("ca.pem"))[0];
        ClientTls[] terms = {
            ClientTls.builder().caFile(files().get("ca.pem").toString()).build(),
            ClientTls.builder().ca(ca).build(),
            ClientTls.builder().ca(pem("other.pem")).caFile(files().get("ca.pem").toString()).build(),
        };
        try (Apps.Running running = secured()) {
            for (ClientTls tls : terms) {
                try (Client c = client(tls)) {
                    assertEquals(200, c.request("GET", running.base + "/three", WAIT, UNIT).status(), tls.toString());
                }
            }
        }
    }

    @Test
    void anAnchorFileIsReadWhenTheOptionsAreBuilt() {
        ClientTls tls = ClientTls.builder().caFile("/nonexistent/ca.pem").build();
        HttpException e = assertThrows(HttpException.class, () -> ClientOptions.builder().tls(tls).build());
        assertEquals("Tls", e.kind());
        assertTrue(e.getMessage().contains("/nonexistent/ca.pem"), e.getMessage());
    }

    @Test
    void anIdentityIsPemOrTheJdksCertificatesAndKey() throws Exception {
        X509Certificate[] serverChain = Pem.parseCertificates(pem("server.pem"));
        X509Certificate[] clientChain = Pem.parseCertificates(pem("client.pem"));
        ServerTls tls = ServerTls.builder(serverChain, privateKey("server.key"))
                .clientCaFile(files().get("ca.pem").toString()).clientAuth(ClientAuth.OPTIONAL).build();
        try (Apps.Running running = secured(false, tls);
                Client c = client(ClientTls.builder().ca(pem("ca.pem"))
                        .identity(clientChain, privateKey("client.key")).build())) {
            assertEquals(200, c.request("GET", running.base + "/three", WAIT, UNIT).status());
        }
        assertThrows(IOException.class, () -> ServerTls.builder(pem("server.pem"), pem("server.key"))
                .clientCaFile("/nonexistent/ca.pem"));
    }

    @Test
    void aServerNeedsAnIdentityItCanUse() throws Exception {
        try (Server server = new Server()) {
            ServerTls junk = ServerTls.builder(bytes("not a chain"), bytes("not a key")).build();
            assertEquals("Tls", assertThrows(HttpException.class,
                    () -> server.bindTls("127.0.0.1:0", junk, WAIT, UNIT)).kind());
            assertEquals("Tls", assertThrows(HttpException.class,
                    () -> server.bindQuic("127.0.0.1:0", junk, WAIT, UNIT)).kind());
        }
    }

    @Test
    void httpsWithoutTlsTermsIsRefusedAtTheRequest() throws Exception {
        try (Client c = new Client()) {
            assertEquals("Configuration", assertThrows(HttpException.class,
                    () -> c.request("GET", "https://127.0.0.1:1/", WAIT, UNIT)).kind());
        }
    }
}
