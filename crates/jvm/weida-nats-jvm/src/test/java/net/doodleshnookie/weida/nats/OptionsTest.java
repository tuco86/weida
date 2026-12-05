package net.doodleshnookie.weida.nats;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.OptionalLong;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import org.junit.jupiter.api.Test;

/**
 * The options of a connect: every option is set by its own method and read
 * back, a number the library would not accept is refused where it is set,
 * the credential forms are alternatives, and the library's own validation
 * has the last word, all before anything is dialled. The Python package's
 * tests/unit/test_options.py, the JavaScript package's options.test.js.
 */
class OptionsTest {
    /** The Python package's 32 keywords, in camelCase. */
    static final List<String> KEYWORDS = List.of("name", "verbose", "pedantic", "headers", "noResponders", "echo",
            "requireTls", "tlsServerName", "pingInterval", "maxPingsOut", "inboxPrefix", "maxSubscriptions",
            "maxPendingRequests", "subscriptionQueue", "maxQueuedBytes", "outgoingQueue", "refusalQueue",
            "maxConnectUrls", "maxHeaderEntries", "maxControlLine", "maxInboundControlLine", "maxInfoLine",
            "maxInboundPayload", "handshakeTimeout", "writeTimeout", "maxResolvedAddresses", "token", "user",
            "password", "jwt", "signer", "nkeySigner");

    /** The {@code "Configuration"} refusal of {@code building}. */
    static NatsException refused(Supplier<?> building) {
        NatsException e = assertThrows(NatsException.class, building::get);
        assertEquals("Configuration", e.kind(), e.getMessage());
        return e;
    }

    /** The credential form the library holds for {@code options}. */
    static long kind(ConnectOptions options) {
        long built = options.build();
        try {
            return Native.connectionOptionsCredentialsKind(built);
        } finally {
            Native.release(Kind.CONNECTION_OPTIONS, built);
        }
    }

    static ConnectOptions.Builder builder() {
        return ConnectOptions.builder();
    }

    @Test
    void thereAre32OptionsAndTlsAndTheReactorsThreads() {
        Set<String> setters = new TreeSet<>();
        for (Method method : ConnectOptions.Builder.class.getDeclaredMethods()) {
            if (Modifier.isPublic(method.getModifiers()) && method.getReturnType() == ConnectOptions.Builder.class) {
                setters.add(method.getName());
            }
        }
        Set<String> expected = new TreeSet<>(KEYWORDS);
        expected.add("tls");
        expected.add("workerThreads");
        assertEquals(expected, setters);
        assertEquals(32, KEYWORDS.size());
    }

    @Test
    void theDefaultsAreTheLibrarys() {
        ConnectOptions o = builder().build();
        assertNull(o.name());
        assertEquals(Optional.empty(), o.verbose());
        assertEquals(Optional.empty(), o.headers());
        assertEquals(Optional.empty(), o.echo());
        assertEquals(OptionalLong.empty(), o.pingIntervalMillis());
        assertEquals(OptionalLong.empty(), o.subscriptionQueue());
        assertNull(o.inboxPrefix());
        assertNull(o.tls());
        assertEquals(OptionalInt.empty(), o.workerThreads());
        assertEquals(ConnectOptions.CREDENTIALS_NONE, kind(o));
    }

    @Test
    void everyOptionIsReadBackAsWritten() {
        Signer signer = nonce -> SignedNonce.of("signature");
        TlsConfig tls = TlsConfig.builder().verify(false).build();
        ConnectOptions o = builder().name("unit").verbose(true).pedantic(false).headers(true).noResponders(true)
                .echo(false).requireTls(false).tlsServerName("localhost").pingInterval(30, TimeUnit.SECONDS)
                .maxPingsOut(3).inboxPrefix("_INBOX.unit.").maxSubscriptions(10).maxPendingRequests(11)
                .subscriptionQueue(8).maxQueuedBytes(1024).outgoingQueue(9).refusalQueue(4).maxConnectUrls(5)
                .maxHeaderEntries(6).maxControlLine(4096).maxInboundControlLine(4097).maxInfoLine(4098)
                .maxInboundPayload(4099).handshakeTimeout(5, TimeUnit.SECONDS).writeTimeout(6, TimeUnit.SECONDS)
                .maxResolvedAddresses(2).jwt("eyJ").signer(signer).tls(tls).workerThreads(3).build();
        assertEquals("unit", o.name());
        assertEquals(Optional.of(true), o.verbose());
        assertEquals(Optional.of(false), o.pedantic());
        assertEquals(Optional.of(true), o.headers());
        assertEquals(Optional.of(true), o.noResponders());
        assertEquals(Optional.of(false), o.echo());
        assertEquals(Optional.of(false), o.requireTls());
        assertEquals("localhost", o.tlsServerName());
        assertEquals(OptionalLong.of(30_000), o.pingIntervalMillis());
        assertEquals(OptionalLong.of(3), o.maxPingsOut());
        assertEquals("_INBOX.unit.", o.inboxPrefix());
        assertEquals(OptionalLong.of(10), o.maxSubscriptions());
        assertEquals(OptionalLong.of(11), o.maxPendingRequests());
        assertEquals(OptionalLong.of(8), o.subscriptionQueue());
        assertEquals(OptionalLong.of(1024), o.maxQueuedBytes());
        assertEquals(OptionalLong.of(9), o.outgoingQueue());
        assertEquals(OptionalLong.of(4), o.refusalQueue());
        assertEquals(OptionalLong.of(5), o.maxConnectUrls());
        assertEquals(OptionalLong.of(6), o.maxHeaderEntries());
        assertEquals(OptionalLong.of(4096), o.maxControlLine());
        assertEquals(OptionalLong.of(4097), o.maxInboundControlLine());
        assertEquals(OptionalLong.of(4098), o.maxInfoLine());
        assertEquals(OptionalLong.of(4099), o.maxInboundPayload());
        assertEquals(OptionalLong.of(5_000), o.handshakeTimeoutMillis());
        assertEquals(OptionalLong.of(6_000), o.writeTimeoutMillis());
        assertEquals(OptionalLong.of(2), o.maxResolvedAddresses());
        assertEquals("eyJ", o.jwt());
        assertSame(signer, o.signer());
        assertSame(tls, o.tls());
        assertEquals(OptionalInt.of(3), o.workerThreads());
        assertEquals(ConnectOptions.CREDENTIALS_JWT, kind(o));
    }

    @Test
    void noRespondersNeedsHeaders() {
        NatsException e = refused(() -> builder().headers(false).noResponders(true).build());
        assertTrue(e.getMessage().contains("no_responders"), e.getMessage());
    }

    @Test
    void theLibrarysValidationHasTheLastWord() {
        refused(() -> builder().pingInterval(0, TimeUnit.SECONDS).build());
        refused(() -> builder().maxPingsOut(0).build());
        refused(() -> builder().handshakeTimeout(0, TimeUnit.SECONDS).build());
        refused(() -> builder().maxSubscriptions(0).build());
        refused(() -> builder().subscriptionQueue(0).build());
        refused(() -> builder().refusalQueue(0).build());
        refused(() -> builder().refusalQueue(Nats.constant("WEIDA_NATS_MAX_REFUSAL_QUEUE") + 1).build());
        refused(() -> builder().maxInboundPayload(0).build());
    }

    @Test
    void aDurationIsWholeMillisecondsOfItsUnitAndANegativeOneIsRefused() {
        assertEquals(OptionalLong.of(1), builder().pingInterval(1500, TimeUnit.MICROSECONDS).build()
                .pingIntervalMillis());
        refused(() -> builder().pingInterval(-1, TimeUnit.SECONDS));
        refused(() -> builder().handshakeTimeout(-1, TimeUnit.MILLISECONDS));
        refused(() -> builder().writeTimeout(Long.MIN_VALUE, TimeUnit.DAYS));
        assertThrows(NullPointerException.class, () -> builder().pingInterval(1, null));
    }

    @Test
    void anUnboundedQueueIsAConfigurationError() {
        refused(() -> builder().subscriptionQueue(1L << 62));
        refused(() -> builder().outgoingQueue(1L << 62));
        assertEquals(OptionalLong.of(Values.MAX_QUEUE), builder().subscriptionQueue(Values.MAX_QUEUE)
                .outgoingQueue(Values.MAX_QUEUE).build().subscriptionQueue());
    }

    @Test
    void anIntegerIsHeldToItsCType() {
        refused(() -> builder().maxPingsOut(1L << 32));
        refused(() -> builder().maxConnectUrls(-1));
        refused(() -> builder().maxHeaderEntries(1L << 32));
        refused(() -> builder().maxSubscriptions(-1));
        refused(() -> builder().workerThreads(-1));
        assertEquals(OptionalLong.of(0xFFFFFFFFL), builder().maxPingsOut(0xFFFFFFFFL).build().maxPingsOut());
    }

    @Test
    void anEchoLeftUnsetSendsNothing() {
        assertEquals(Optional.empty(), builder().build().echo());
        assertEquals(Optional.of(false), builder().echo(false).build().echo());
    }

    @Test
    void aStringWithANulIsRefusedNotTruncated() {
        assertThrows(IllegalArgumentException.class, () -> builder().name("a\0b"));
        assertThrows(IllegalArgumentException.class, () -> builder().token("a\0b"));
        assertThrows(NullPointerException.class, () -> builder().inboxPrefix(null));
    }

    // ---- the forms are alternatives, and the one given is the one the library holds ----

    @Test
    void theCredentialFormsAreTheHeaders() {
        assertEquals(Nats.constant("WEIDA_NATS_CREDENTIALS_NONE"), ConnectOptions.CREDENTIALS_NONE);
        assertEquals(Nats.constant("WEIDA_NATS_CREDENTIALS_TOKEN"), ConnectOptions.CREDENTIALS_TOKEN);
        assertEquals(Nats.constant("WEIDA_NATS_CREDENTIALS_USER_PASSWORD"), ConnectOptions.CREDENTIALS_USER_PASSWORD);
        assertEquals(Nats.constant("WEIDA_NATS_CREDENTIALS_JWT"), ConnectOptions.CREDENTIALS_JWT);
        assertEquals(Nats.constant("WEIDA_NATS_CREDENTIALS_NKEY"), ConnectOptions.CREDENTIALS_NKEY);
    }

    @Test
    void aToken() {
        ConnectOptions o = builder().token("s3cret").build();
        assertEquals(ConnectOptions.CREDENTIALS_TOKEN, kind(o));
        assertNull(o.nonceSigner());
    }

    @Test
    void aUserAndAPassword() {
        assertEquals(ConnectOptions.CREDENTIALS_USER_PASSWORD, kind(builder().user("u").password("p").build()));
    }

    @Test
    void aJwtWithoutASignerSignsNothing() {
        ConnectOptions o = builder().jwt("eyJ").build();
        assertEquals(ConnectOptions.CREDENTIALS_JWT, kind(o));
        assertNull(o.nonceSigner());
    }

    @Test
    void aJwtWithASignerSignsTheNonce() {
        Signer signer = nonce -> SignedNonce.of("signature");
        ConnectOptions o = builder().jwt("eyJ").signer(signer).build();
        assertEquals(ConnectOptions.CREDENTIALS_JWT, kind(o));
        assertSame(signer, o.nonceSigner());
    }

    @Test
    void anNkeyAlwaysSigns() {
        Signer signer = nonce -> SignedNonce.of("signature", "UKEY");
        ConnectOptions o = builder().nkeySigner(signer).build();
        assertEquals(ConnectOptions.CREDENTIALS_NKEY, kind(o));
        assertSame(signer, o.nonceSigner());
    }

    @Test
    void twoFormsAreAContradictionNotAnOrderOfOptions() {
        refused(() -> builder().token("t").user("u").password("p").build());
        refused(() -> builder().token("t").jwt("eyJ").build());
        refused(() -> builder().jwt("eyJ").nkeySigner(nonce -> SignedNonce.of("x", "k")).build());
    }

    @Test
    void aUserWithoutAPasswordIsRefused() {
        assertTrue(refused(() -> builder().user("u").build()).getMessage().contains("together"));
        refused(() -> builder().password("p").build());
    }

    @Test
    void aSignerWithoutAJwtIsRefused() {
        assertTrue(refused(() -> builder().signer(nonce -> SignedNonce.of("x")).build()).getMessage()
                .contains("jwt"));
    }

    @Test
    void nullUnsetsACredential() {
        assertEquals(ConnectOptions.CREDENTIALS_NONE, kind(builder().token("t").token(null).build()));
    }
}
