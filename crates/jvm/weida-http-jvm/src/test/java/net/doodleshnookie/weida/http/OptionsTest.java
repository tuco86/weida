package net.doodleshnookie.weida.http;

import static java.nio.charset.StandardCharsets.US_ASCII;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.reflect.Method;
import java.util.List;
import java.util.OptionalLong;
import org.junit.jupiter.api.Test;

/**
 * Options, limits and TLS terms: every refusal where the value is written
 * or at {@code build()}. The Python package's tests/unit/test_options.py.
 */
class OptionsTest {
    static byte[] pem(String text) {
        return text.getBytes(US_ASCII);
    }

    // ---- client options ----

    @Test
    void theClientDefaultsAreTheLibrarys() {
        ClientOptions options = ClientOptions.builder().build();
        assertNull(options.protocol());
        assertNull(options.tls());
        assertNull(options.limits());
        assertEquals(OptionalLong.empty(), options.connectTimeoutMillis());
        assertEquals(OptionalLong.empty(), options.streamWindow());
    }

    @Test
    void everyClientSettingIsKeptAsWritten() {
        ClientOptions options = ClientOptions.builder().protocol(Protocol.HTTP2).connectTimeout(2500, MILLISECONDS)
                .idleTimeout(30, SECONDS).maxIdlePerOrigin(2).maxResolvedAddresses(4).streamWindow(65535)
                .connectionWindow(131070).limits(Limits.builder().maxFields(16).build()).build();
        assertEquals(Protocol.HTTP2, options.protocol());
        assertEquals(OptionalLong.of(2500), options.connectTimeoutMillis());
        assertEquals(OptionalLong.of(30_000), options.idleTimeoutMillis());
        assertEquals(OptionalLong.of(2), options.maxIdlePerOrigin());
        assertEquals(OptionalLong.of(4), options.maxResolvedAddresses());
        assertEquals(OptionalLong.of(65535), options.streamWindow());
        assertEquals(OptionalLong.of(131070), options.connectionWindow());
        assertEquals(OptionalLong.of(16), options.limits().maxFields());
    }

    @Test
    void theLibraryRefusesClientOptionsThatCannotWorkNamingTheOption() {
        Object[][] table = {
            {ClientOptions.builder().maxResolvedAddresses(0), "max_resolved_addresses"},
            {ClientOptions.builder().streamWindow(0), "stream_window"},
            {ClientOptions.builder().connectionWindow(0), "connection_window"},
            {ClientOptions.builder().streamWindow(1L << 31), "stream_window"},
        };
        for (Object[] row : table) {
            ClientOptions.Builder builder = (ClientOptions.Builder) row[0];
            HttpException e = assertThrows(HttpException.class, builder::build, (String) row[1]);
            assertEquals("Configuration", e.kind());
            assertTrue(e.getMessage().contains((String) row[1]), e.getMessage());
        }
    }

    @Test
    void theLimitsAreValidatedWithTheOptions() {
        HttpException client = assertThrows(HttpException.class,
                () -> ClientOptions.builder().limits(Limits.builder().maxFrameSize(100).build()).build());
        assertEquals("Configuration", client.kind());
        HttpException server = assertThrows(HttpException.class,
                () -> ServerOptions.builder().limits(Limits.builder().maxFrameSize(1 << 24).build()).build());
        assertEquals("Configuration", server.kind());
        ClientOptions.builder().limits(Limits.builder().maxFrameSize(16384).build()).build();
        ClientOptions.builder().limits(Limits.builder().maxFrameSize((1 << 24) - 1).build()).build();
    }

    @Test
    void aValueOfTheWrongRangeIsRefusedWhereItIsWritten() {
        assertThrows(IllegalArgumentException.class, () -> ClientOptions.builder().connectTimeout(-1, SECONDS));
        assertThrows(NullPointerException.class, () -> ClientOptions.builder().connectTimeout(1, null));
        assertThrows(IllegalArgumentException.class, () -> ClientOptions.builder().maxIdlePerOrigin(-1));
        assertThrows(IllegalArgumentException.class, () -> ClientOptions.builder().streamWindow(1L << 32));
        assertThrows(IllegalArgumentException.class, () -> ServerOptions.builder().maxConcurrentStreams(-1));
        assertThrows(IllegalArgumentException.class, () -> ServerOptions.builder().closeTimeout(-5, SECONDS));
    }

    @Test
    void durationsAreWholeMillisecondsOfTheirUnit() {
        assertEquals(OptionalLong.of(1), ClientOptions.builder().connectTimeout(1999, java.util.concurrent.TimeUnit
                .MICROSECONDS).build().connectTimeoutMillis());
        assertEquals(OptionalLong.of(0), ClientOptions.builder().idleTimeout(0, SECONDS).build().idleTimeoutMillis());
    }

    @Test
    void verifyingWithNoAnchorIsRefusedWhereTheOptionsAreBuilt() {
        HttpException e = assertThrows(HttpException.class,
                () -> ClientOptions.builder().tls(ClientTls.builder().build()).build());
        assertEquals("Tls", e.kind());
        assertTrue(!e.getMessage().isEmpty());
    }

    @Test
    void noVerificationNeedsNoAnchor() {
        ClientOptions options = ClientOptions.builder().tls(ClientTls.builder().verify(false).build()).build();
        assertEquals(false, options.tls().verify());
    }

    // ---- server options ----

    @Test
    void everyServerSettingIsKeptAsWritten() {
        ServerOptions options = ServerOptions.builder().maxConnections(10).acceptQueue(2).maxConcurrentStreams(50)
                .headerTimeout(1500, MILLISECONDS).idleTimeout(20, SECONDS).closeTimeout(500, MILLISECONDS)
                .streamWindow(65535).connectionWindow(131070).build();
        assertEquals(List.of(OptionalLong.of(10), OptionalLong.of(2), OptionalLong.of(50)),
                List.of(options.maxConnections(), options.acceptQueue(), options.maxConcurrentStreams()));
        assertEquals(List.of(OptionalLong.of(1500), OptionalLong.of(20_000), OptionalLong.of(500)),
                List.of(options.headerTimeoutMillis(), options.idleTimeoutMillis(), options.closeTimeoutMillis()));
        assertEquals(List.of(OptionalLong.of(65535), OptionalLong.of(131070)),
                List.of(options.streamWindow(), options.connectionWindow()));
    }

    @Test
    void theLibraryRefusesServerOptionsThatCannotWorkNamingTheOption() {
        Object[][] table = {
            {ServerOptions.builder().maxConnections(0), "max_connections"},
            {ServerOptions.builder().acceptQueue(0), "accept_queue"},
            {ServerOptions.builder().maxConcurrentStreams(0), "max_concurrent_streams"},
            {ServerOptions.builder().streamWindow(0), "stream_window"},
        };
        for (Object[] row : table) {
            ServerOptions.Builder builder = (ServerOptions.Builder) row[0];
            HttpException e = assertThrows(HttpException.class, builder::build, (String) row[1]);
            assertEquals("Configuration", e.kind());
            assertTrue(e.getMessage().contains((String) row[1]), e.getMessage());
        }
    }

    // ---- limits ----

    @Test
    void theDefaultIsEmptyForEveryBound() {
        Limits limits = Limits.builder().build();
        assertEquals(List.of(OptionalLong.empty(), OptionalLong.empty(), OptionalLong.empty(), OptionalLong.empty()),
                List.of(limits.maxHeadBytes(), limits.maxFields(), limits.maxChunkLine(), limits.maxFrameSize()));
    }

    @Test
    void aBoundIsACount() {
        assertEquals(OptionalLong.of(1024), Limits.builder().maxHeadBytes(1024).build().maxHeadBytes());
        assertEquals(OptionalLong.of(1L << 60), Limits.builder().maxHeadBytes(1L << 60).build().maxHeadBytes());
        assertThrows(IllegalArgumentException.class, () -> Limits.builder().maxFields(-1));
        assertThrows(IllegalArgumentException.class, () -> Limits.builder().maxFrameSize(1L << 32));
    }

    // ---- TLS ----

    @Test
    void clientTermsKeepTheirAnchorsInOrder() {
        ClientTls tls = ClientTls.builder().caFile("a.pem").ca(pem("pem")).build();
        assertEquals("a.pem", tls.ca().get(0));
        assertArrayEquals(pem("pem"), (byte[]) tls.ca().get(1));
        assertNull(tls.identityChain());
        assertThrows(NullPointerException.class, () -> ClientTls.builder().ca((byte[]) null));
        assertThrows(NullPointerException.class, () -> ClientTls.builder().identity(pem("chain"), null));
        assertThrows(UnsupportedOperationException.class, () -> tls.ca().add("b.pem"));
    }

    @Test
    void anchorsThatAreNotPemAreRefusedWhenTheOptionsAreBuilt() {
        HttpException e = assertThrows(HttpException.class, () -> ClientOptions.builder()
                .tls(ClientTls.builder().ca(pem("this is not PEM")).build()).build());
        assertEquals("Tls", e.kind());
    }

    @Test
    void serverTermsCheckTheirParts() {
        assertThrows(NullPointerException.class, () -> ServerTls.builder((byte[]) null, pem("key")));
        assertThrows(NullPointerException.class, () -> ServerTls.builder(pem("chain"), pem("key")).clientAuth(null));
        ServerTls terms = ServerTls.builder(pem("chain"), pem("key")).clientCa(pem("ca")).clientAuth(ClientAuth.REQUIRED)
                .build();
        assertEquals(ClientAuth.REQUIRED, terms.clientAuth());
        assertArrayEquals(pem("ca"), terms.clientCa().get(0));
        assertEquals(ClientAuth.NONE, ServerTls.builder(pem("chain"), pem("key")).build().clientAuth());
    }

    @Test
    void termsHaveNoServerName() {
        // The name the certificate must carry is the host of each URL.
        for (Method method : ClientTls.Builder.class.getMethods()) {
            assertTrue(!method.getName().toLowerCase(java.util.Locale.ROOT).contains("servername"), method.toString());
        }
    }
}
