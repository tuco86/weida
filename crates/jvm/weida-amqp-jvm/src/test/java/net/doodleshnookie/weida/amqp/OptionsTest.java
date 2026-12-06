package net.doodleshnookie.weida.amqp;

import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import java.util.OptionalLong;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;

/**
 * What a connect and an attach refuse where they are configured, before any
 * socket is opened: every value of the options is checked by the library or
 * by this package, and the refusal names it. The Python package's
 * tests/unit/test_options.py, the JavaScript package's
 * test/unit/options.test.js.
 */
class OptionsTest {
    static void refused(String text, Executable build) {
        AmqpException e = assertThrows(AmqpException.class, build);
        assertEquals("Configuration", e.kind());
        assertTrue(e.getMessage().contains(text), e.getMessage());
    }

    // ---- connect ----

    @Test
    void aFrameSizeBelowTheMinimumNamesIt() {
        // 511 is below the 512 both peers MUST accept.
        refused("MIN-MAX-FRAME-SIZE", () -> ConnectOptions.builder().maxFrameSize(511).build());
    }

    @Test
    void twoSaslMechanismsAreRefused() {
        refused("two different mechanisms", () -> ConnectOptions.builder().saslAnonymous(true).saslUser("x").build());
        refused("two different mechanisms",
                () -> ConnectOptions.builder().saslAnonymous(true).saslExternal(true).build());
        refused("two different mechanisms",
                () -> ConnectOptions.builder().saslExternal("a").saslUser("x").saslPassword("y").build());
    }

    @Test
    void plainNeedsBothAUserAndAPassword() {
        refused("PLAIN needs both", () -> ConnectOptions.builder().saslUser("x").build());
        refused("PLAIN needs both", () -> ConnectOptions.builder().saslPassword("y").build());
    }

    @Test
    void aDurationTheClockCannotExpressIsAnException() {
        assertThrows(IllegalArgumentException.class, () -> ConnectOptions.builder().handshakeTimeout(-1, SECONDS));
        assertThrows(IllegalArgumentException.class, () -> ConnectOptions.builder().closeBudget(-1, SECONDS));
        assertThrows(IllegalArgumentException.class, () -> ConnectOptions.builder().writeTimeout(-1, SECONDS));
        assertThrows(IllegalArgumentException.class, () -> ConnectOptions.builder().idleTimeOut(-1, SECONDS));
        // Past what the library takes: refused where the options are built.
        assertThrows(AmqpException.class,
                () -> ConnectOptions.builder().handshakeTimeout(Amqp.MAX_TIMEOUT_MS + 1, MILLISECONDS).build());
    }

    @Test
    void theTypesAreHeld() {
        assertThrows(IllegalArgumentException.class, () -> Amqp.connectAsync("127.0.0.1", 70000));
        assertThrows(IllegalArgumentException.class, () -> ConnectOptions.builder().workerThreads(0));
        assertThrows(IllegalArgumentException.class, () -> ConnectOptions.builder().channelMax(70000));
        assertThrows(IllegalArgumentException.class, () -> ConnectOptions.builder().maxFrameSize(1L << 32));
        assertThrows(IllegalArgumentException.class, () -> ConnectOptions.builder().containerId("a\0b"));
        assertThrows(NullPointerException.class, () -> ConnectOptions.builder().offeredCapabilities("a", null));
        assertThrows(NullPointerException.class, () -> Amqp.connectAsync(null, 1));
    }

    @Test
    void aTlsModeOutsideTheSetNamesTheSet() {
        refused("layered", () -> TlsMode.named("starttls"));
    }

    @Test
    void aModeWithoutTermsIsRefused() {
        // Refused where the connect configures the connection: port 1 is never dialled.
        ConnectOptions options = ConnectOptions.builder().tlsMode(TlsMode.DIRECT).build();
        refused("TLS", () -> Amqp.connect("127.0.0.1", 1, options, net.doodleshnookie.weida.testing.Waits.WAIT,
                net.doodleshnookie.weida.testing.Waits.UNIT));
    }

    @Test
    void anIdleTimeOutOfZeroAdvertisesNone() {
        ConnectOptions none = ConnectOptions.builder().idleTimeOut(0, SECONDS).build();
        assertEquals(OptionalLong.of(0), none.idleTimeOutMillis());
        ConnectionSettings settings = ConnectionSettings.take(none.build());
        assertEquals(OptionalLong.empty(), settings.idleTimeOutMillis());
        assertEquals(OptionalLong.empty(), settings.advertisedIdleTimeOutMillis());
    }

    @Test
    void theDefaultsAreTheLibrarys() {
        assertEquals(131072, Amqp.DEFAULT_MAX_FRAME_SIZE);
        assertEquals(Amqp.constant("WEIDA_AMQP_DEFAULT_MAX_FRAME_SIZE"), Amqp.DEFAULT_MAX_FRAME_SIZE);
        assertEquals(60_000, Amqp.DEFAULT_IDLE_TIME_OUT_MS);
        assertEquals(Amqp.constant("WEIDA_AMQP_DEFAULT_HANDSHAKE_TIMEOUT_MS"), Amqp.DEFAULT_HANDSHAKE_TIMEOUT_MS);
        assertEquals(400, Amqp.DEFAULT_WINDOW);
        assertEquals(255, Amqp.DEFAULT_HANDLE_MAX);
        assertEquals(255, Amqp.DEFAULT_CHANNEL_MAX);
        assertEquals(5672, Amqp.PORT);
        assertEquals(5671, Amqp.SECURE_PORT);
        assertEquals("amqp:not-allowed", Amqp.unmappedChannelCondition());
        assertThrows(UnsupportedOperationException.class, () -> Amqp.CONSTANTS.put("x", 1L));
        assertThrows(IllegalArgumentException.class, () -> Amqp.constant("WEIDA_AMQP_NOTHING"));
        // Options that set nothing read back as the library's defaults.
        ConnectionSettings settings = ConnectionSettings.take(ConnectOptions.defaults().build());
        assertEquals("weida-amqp-jvm", settings.containerId());
        assertEquals(Amqp.DEFAULT_MAX_FRAME_SIZE, settings.maxFrameSize());
        assertEquals(Amqp.DEFAULT_CHANNEL_MAX, settings.channelMax());
        assertEquals(OptionalLong.of(Amqp.DEFAULT_IDLE_TIME_OUT_MS), settings.idleTimeOutMillis());
        assertEquals(Amqp.DEFAULT_HANDSHAKE_TIMEOUT_MS, settings.handshakeTimeoutMillis());
        assertEquals(Amqp.DEFAULT_CLOSE_BUDGET_MS, settings.closeBudgetMillis());
        assertEquals(Amqp.DEFAULT_WRITE_TIMEOUT_MS, settings.writeTimeoutMillis());
        assertEquals(Amqp.DEFAULT_MAX_RESOLVED_ADDRESSES, settings.maxResolvedAddresses());
        assertNull(settings.tlsMode());
        assertNull(settings.saslMechanism());
    }

    // ---- attach ----

    /** The link options of an attach, built and validated without a session, then read back. */
    static final class Built {
        final Role role;
        final SenderSettleMode snd;
        final ReceiverSettleMode rcv;
        final Source source;
        final Target target;
        final long maxMessageSize;
        final long initialDeliveryCount;
        final List<String> offered;
        final List<String> desired;

        Built(long o) {
            role = Role.of(Native.linkOptionsRole(o));
            snd = SenderSettleMode.of(Native.linkOptionsSndSettleMode(o));
            rcv = ReceiverSettleMode.of(Native.linkOptionsRcvSettleMode(o));
            long s = Native.linkOptionsSource(o);
            source = s == 0 ? null : Source.take(s);
            long t = Native.linkOptionsTarget(o);
            target = t == 0 ? null : Target.take(t);
            maxMessageSize = Native.linkOptionsMaxMessageSize(o);
            initialDeliveryCount = Native.linkOptionsInitialDeliveryCount(o);
            offered = List.of(Native.linkOptionsOfferedCapabilities(o));
            desired = List.of(Native.linkOptionsDesiredCapabilities(o));
        }
    }

    static Built built(String name, Role role, String address, AttachOptions options) {
        options.check(role, address);
        long o = options.build(name, role, address);
        try {
            assertEquals(name, Native.linkOptionsName(o));
            return new Built(o);
        } finally {
            Native.release(Kind.LINK_OPTIONS, o);
        }
    }

    @Test
    void theDefaultsAreValid() {
        Built sender = built("orders", Role.SENDER, "/queues/orders", AttachOptions.defaults());
        assertEquals(Role.SENDER, sender.role);
        assertEquals("/queues/orders", sender.target.address(), "a sender names a target");
        Built receiver = built("orders", Role.RECEIVER, "/queues/orders", AttachOptions.defaults());
        assertEquals(Role.RECEIVER, receiver.role);
        assertEquals("/queues/orders", receiver.source.address(), "a receiver names a source");
    }

    @Test
    void aNameOutsideTheSetIsRefusedWithTheNames() {
        refused("sender, receiver", () -> Role.named("both"));
        refused("unsettled, settled, mixed", () -> SenderSettleMode.named("sometimes"));
        refused("first, second", () -> ReceiverSettleMode.named("third"));
        assertEquals(Role.RECEIVER, Role.named("receiver"));
    }

    @Test
    void everySettleModeIsAccepted() {
        for (SenderSettleMode mode : SenderSettleMode.values()) {
            assertEquals(mode, built("o", Role.SENDER, "/q", AttachOptions.builder().sndSettleMode(mode).build()).snd);
        }
        for (ReceiverSettleMode mode : ReceiverSettleMode.values()) {
            assertEquals(mode, built("o", Role.SENDER, "/q", AttachOptions.builder().rcvSettleMode(mode).build()).rcv);
        }
    }

    @Test
    void theTerminusOfThisEndIsNotNamedTwice() {
        assertThrows(IllegalArgumentException.class,
                () -> built("o", Role.SENDER, "/q", AttachOptions.builder().target(new Target("x")).build()));
        assertThrows(IllegalArgumentException.class, () -> built("o", Role.RECEIVER, null,
                AttachOptions.builder().dynamic(true).source(new Source("x")).build()));
    }

    @Test
    void aWholeTerminusAndTheOtherEnds() {
        Built sender = built("o", Role.SENDER, null, AttachOptions.builder()
                .target(Target.builder("q").durable(Durability.CONFIGURATION).build())
                .source(new Source("other")).build());
        assertEquals(Durability.CONFIGURATION, sender.target.durable());
        assertEquals("other", sender.source.address());
        Built receiver = built("o", Role.RECEIVER, null,
                AttachOptions.builder().source(Source.builder().dynamic(true).build()).build());
        assertTrue(receiver.source.dynamic());
    }

    @Test
    void aDynamicNodeIsAskedForWithoutAnAddress() {
        Built receiver = built("o", Role.RECEIVER, "/ignored", AttachOptions.builder().dynamic(true).build());
        assertTrue(receiver.source.dynamic());
        assertNull(receiver.source.address());
    }

    @Test
    void theFurtherOptionsOfAnAttachAreReadBackAsWritten() {
        Built options = built("o", Role.SENDER, "/q", AttachOptions.builder().maxMessageSize(1024)
                .initialDeliveryCount(7).offeredCapabilities("a").desiredCapabilities("b", "c").build());
        assertEquals(1024, options.maxMessageSize);
        assertEquals(7, options.initialDeliveryCount);
        assertEquals(List.of("a"), options.offered);
        assertEquals(List.of("b", "c"), options.desired);
        assertThrows(IllegalArgumentException.class, () -> AttachOptions.builder().maxMessageSize(-1));
        assertThrows(IllegalArgumentException.class, () -> AttachOptions.builder().initialDeliveryCount(1L << 32));
    }
}
