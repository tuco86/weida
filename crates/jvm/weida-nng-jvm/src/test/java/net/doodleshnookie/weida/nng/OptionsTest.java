package net.doodleshnookie.weida.nng;

import static java.util.concurrent.TimeUnit.DAYS;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Arrays;
import java.util.List;
import java.util.OptionalLong;
import java.util.function.Supplier;
import org.junit.jupiter.api.Test;

/**
 * Options: honoured, or refused where they are written. The claim these
 * tests make is that the refusal happens at configuration time, which is
 * the only moment it is useful: a depth past the ceiling, a {@code maxTtl}
 * of zero, a duration no clock can hold each fail at the line that writes
 * it, not at the first send. What a socket type refuses when it opens is
 * RefusalsTest's. The Python package's tests/unit/test_options.py.
 */
class OptionsTest {
    @Test
    void theOptionTableAnswersForEveryNameItCarries() {
        assertTrue(Nng.OPTIONS.size() >= 50);
        List<String> scopes = Arrays.asList("socket", "dialer", "listener", "pipe", "transport");
        for (NngOption row : Nng.OPTIONS) {
            assertTrue(row.name().startsWith("NNG_OPT_"), row.name());
            assertFalse(row.note().isEmpty(), row.name() + " has no note");
            assertTrue(scopes.contains(row.scope()), row.name());
            if (row.honoured()) {
                assertNull(row.refusal(), row.name());
                assertNotNull(row.honouredBy(), row.name());
            } else {
                assertNotNull(row.refusal(), row.name() + " is refused without a reason");
                assertFalse(row.refusal().isEmpty(), row.name());
                assertNull(row.honouredBy(), row.name());
            }
        }
        assertThrows(UnsupportedOperationException.class, () -> Nng.OPTIONS.remove(0));
    }

    @Test
    void theTableIsTheLibrarysFiftyRowsHonouredAndRefused() {
        long honoured = Nng.OPTIONS.stream().filter(NngOption::honoured).count();
        assertEquals(34, honoured);
        assertEquals(16, Nng.OPTIONS.size() - honoured);
    }

    @Test
    void aNameNngDoesNotHaveIsNotInTheTable() {
        assertTrue(Nng.option("NNG_OPT_RECVMAXSZ").honoured());
        assertNull(Nng.option("NNG_OPT_INVENTED"));
    }

    @Test
    void aRefusedOptionSaysWhy() {
        NngOption zerotier = Nng.option("NNG_OPT_ZT_HOME");
        assertFalse(zerotier.honoured());
        assertTrue(zerotier.refusal().contains("experimental"), zerotier.refusal());

        NngOption websocket = Nng.option("NNG_OPT_WS_PROTOCOL");
        assertFalse(websocket.honoured());
        assertTrue(websocket.refusal().contains("transport"), websocket.refusal());
    }

    @Test
    void anImpossibleConfigurationIsRefusedAtConfigurationTime() {
        List<Supplier<SocketOptions.Builder>> impossible = Arrays.asList(
                () -> SocketOptions.builder().maxTtl(0),
                () -> SocketOptions.builder().maxTtl(256),
                () -> SocketOptions.builder().maxPipes(0),
                () -> SocketOptions.builder().sendDepth(Nng.MAX_QUEUE_DEPTH + 1),
                () -> SocketOptions.builder().recvDepth(Nng.MAX_QUEUE_DEPTH + 1),
                () -> SocketOptions.builder().handshakeTimeout(0, SECONDS),
                () -> SocketOptions.builder().maxAddresses(0),
                () -> SocketOptions.builder().maxPipesPerPeer(0),
                () -> SocketOptions.builder().maxTlsHandshakes(0),
                () -> SocketOptions.builder().messageTimeout(0, SECONDS),
                () -> SocketOptions.builder().idleTimeout(0, SECONDS));
        for (int i = 0; i < impossible.size(); i++) {
            SocketOptions.Builder builder = impossible.get(i).get();
            NngException refused = Io.fails("EINVAL", builder::build);
            assertEquals(NngException.Code.INVALID_VALUE, refused.code(), "row " + i);
        }
    }

    @Test
    void aNegativeDurationIsNotADuration() {
        assertThrows(IllegalArgumentException.class, () -> SocketOptions.builder().recvTimeout(-1, SECONDS));
        assertThrows(NullPointerException.class, () -> SocketOptions.builder().recvTimeout(1, null));
    }

    @Test
    void theConnectionBoundsDefaultToTheLibrarysOwnAndAreSettable() {
        SocketOptions defaults = SocketOptions.builder().build();
        assertEquals(256, defaults.maxPipesPerPeer());
        assertEquals(OptionalLong.empty(), defaults.messageTimeoutMillis());
        assertEquals(OptionalLong.empty(), defaults.idleTimeoutMillis());

        SocketOptions tuned = SocketOptions.builder().maxPipesPerPeer(8).maxTlsHandshakes(4)
                .messageTimeout(2500, MILLISECONDS).idleTimeout(30, SECONDS).build();
        assertEquals(8, tuned.maxPipesPerPeer());
        assertEquals(4, tuned.maxTlsHandshakes());
        assertEquals(OptionalLong.of(2500), tuned.messageTimeoutMillis());
        assertEquals(OptionalLong.of(30_000), tuned.idleTimeoutMillis());
    }

    @Test
    void theDefaultsAreTheLibrarysOwnNumbers() {
        SocketOptions defaults = SocketOptions.builder().build();
        assertEquals(Nng.DEFAULT_RECV_MAX_SIZE, defaults.recvMaxSize());
        assertEquals(Nng.DEFAULT_MAX_PIPES, defaults.maxPipes());
        assertEquals(Nng.DEFAULT_SURVEY_TIME_MS, defaults.surveyTimeMillis());
        assertEquals(Nng.DEFAULT_RESEND_TIME_MS, defaults.resendTimeMillis());
        assertEquals(Nng.DEFAULT_HANDSHAKE_TIMEOUT_MS, defaults.handshakeTimeoutMillis());
        assertTrue(defaults.subPreferNew());
        assertEquals(OptionalLong.empty(), defaults.sendTimeoutMillis(), "NNG's default is to wait forever");
        assertEquals(15, Nng.NNG_MAX_TTL);
        assertEquals(255, Nng.SPEC_MAX_TTL);
        assertEquals(1 << 20, Nng.DEFAULT_RECV_MAX_SIZE);
        assertEquals(Nng.constant("WEIDA_NNG_DEFAULT_MAX_SOCKETS"), Nng.DEFAULT_MAX_SOCKETS);
        assertEquals(Nng.constant("WEIDA_NNG_DEFAULT_CLOSE_BUDGET_MS"), Nng.DEFAULT_CLOSE_BUDGET_MS);
        assertEquals(128, Nng.NNG_MAXADDRLEN);
        assertEquals(1024, Nng.PIPE_QUEUE_CAPACITY);
    }

    @Test
    void everyOptionIsReadBackAsWritten() {
        byte[] a = Io.bytes("a");
        byte[] b = Io.bytes("b");
        SocketOptions options = SocketOptions.builder().recvMaxSize(4096).sendDepth(16).recvDepth(32)
                .sendTimeout(1500, MILLISECONDS).recvTimeout(2500, MILLISECONDS).reconnectMin(250, MILLISECONDS)
                .reconnectMax(4, SECONDS).maxPipes(64).handshakeTimeout(3, SECONDS).maxAddresses(4)
                .maxPipesPerPeer(8).maxTlsHandshakes(2).messageTimeout(5, SECONDS).idleTimeout(60, SECONDS)
                .subPreferNew(false).resendTime(7, SECONDS).maxTtl(4).surveyTime(500, MILLISECONDS).subscribe(a)
                .subscribe(b).build();
        assertEquals(4096, options.recvMaxSize());
        assertEquals(OptionalLong.of(16), options.sendDepth());
        assertEquals(OptionalLong.of(32), options.recvDepth());
        assertEquals(OptionalLong.of(1500), options.sendTimeoutMillis());
        assertEquals(OptionalLong.of(2500), options.recvTimeoutMillis());
        assertEquals(250, options.reconnectMinMillis());
        assertEquals(4000, options.reconnectMaxMillis());
        assertEquals(3000, options.handshakeTimeoutMillis());
        assertEquals(64, options.maxPipes());
        assertEquals(4, options.maxAddresses());
        assertEquals(8, options.maxPipesPerPeer());
        assertEquals(2, options.maxTlsHandshakes());
        assertEquals(OptionalLong.of(5000), options.messageTimeoutMillis());
        assertEquals(OptionalLong.of(60_000), options.idleTimeoutMillis());
        assertFalse(options.subPreferNew());
        assertEquals(7000, options.resendTimeMillis());
        assertEquals(4, options.maxTtl());
        assertEquals(500, options.surveyTimeMillis());
        assertEquals(2, options.subscribe().size());
        assertArrayEquals(a, options.subscribe().get(0));
        assertArrayEquals(b, options.subscribe().get(1));
        assertNull(options.tls());
    }

    @Test
    void prefixesAreASubscriptionEachInOrder() {
        assertEquals(1, SocketOptions.builder().subscribe(Io.bytes("weather.")).build().subscribe().size());
        assertTrue(SocketOptions.builder().build().subscribe().isEmpty());
        assertThrows(NullPointerException.class, () -> SocketOptions.builder().subscribe(null));
    }

    @Test
    void optionsAreImmutableValues() {
        SocketOptions options = SocketOptions.builder().subscribe(Io.bytes("a")).build();
        assertThrows(UnsupportedOperationException.class, () -> options.subscribe().add(Io.bytes("b")));
        // The builder is not the value: a later change to it changes nothing built.
        SocketOptions.Builder builder = SocketOptions.builder().maxTtl(3);
        SocketOptions built = builder.build();
        builder.maxTtl(5);
        assertEquals(3, built.maxTtl());
    }

    @Test
    void aTimeoutNoDurationCanHoldIsRefusedOrSaturatedNotAPanic() {
        assertThrows(IllegalArgumentException.class, () -> SocketOptions.builder().recvTimeout(-1, MILLISECONDS));
        assertThrows(IllegalArgumentException.class, () -> SocketOptions.builder().recvTimeout(Long.MIN_VALUE, DAYS));
        // The longest a unit holds converts to Long.MAX_VALUE milliseconds
        // (TimeUnit saturates), which the library keeps as the longest
        // duration it holds: a wait that does not end, read back as such.
        SocketOptions longest = SocketOptions.builder().recvTimeout(Long.MAX_VALUE, DAYS).build();
        assertTrue(longest.recvTimeoutMillis().getAsLong() >= Long.MAX_VALUE / 1000,
                longest.recvTimeoutMillis().toString());
    }

    @Test
    void aNegativeCloseBudgetIsRefusedNotAPanic() {
        assertThrows(IllegalArgumentException.class, () -> Context.builder().closeBudget(-1, MILLISECONDS));
    }

    @Test
    void aContextOfNoWorkerThreadsIsRefusedByTheLibrary() {
        Io.fails("EINVAL", () -> Context.builder().workerThreads(0).build());
    }

    @Test
    void anEndpointOptionIsAReceiveLimitOrNothing() {
        assertEquals(OptionalLong.empty(), EndpointOptions.builder().build().recvMaxSize());
        assertEquals(OptionalLong.of(64), EndpointOptions.builder().recvMaxSize(64).build().recvMaxSize());
        assertEquals(OptionalLong.of(0), EndpointOptions.builder().recvMaxSize(0).build().recvMaxSize());
        assertThrows(IllegalArgumentException.class, () -> EndpointOptions.builder().recvMaxSize(-1));
    }
}
