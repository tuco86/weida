package net.doodleshnookie.weida.zmq;

import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static net.doodleshnookie.weida.zmq.Messages.bytes;
import static net.doodleshnookie.weida.zmq.Messages.failure;
import static net.doodleshnookie.weida.zmq.Messages.text;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.Set;
import java.util.function.Consumer;
import org.junit.jupiter.api.Test;

/**
 * The option table, from Java: {@link Zmq#OPTIONS} is all 98 rows of the
 * library's own, and no row is a silence. An option this library implements
 * can be set, and one it does not throws kind {@code "EINVAL"} where it is
 * set, with the reason the table names. The Python package's
 * tests/unit/test_option_table.py, with durations given with their unit
 * where Python takes seconds.
 */
class OptionsTest {
    /** A value for each honoured socket row, set the way its kind of value is. */
    static final Map<String, Consumer<SocketOptions>> HONOURED_SOCKET_VALUES = Map.ofEntries(
            Map.entry("ZMQ_SNDHWM", o -> o.set("ZMQ_SNDHWM", 500)),
            Map.entry("ZMQ_RCVHWM", o -> o.set("ZMQ_RCVHWM", 500)),
            Map.entry("ZMQ_MAXMSGSIZE", o -> o.set("ZMQ_MAXMSGSIZE", 4096)),
            Map.entry("ZMQ_SNDTIMEO", o -> o.set("ZMQ_SNDTIMEO", 250, MILLISECONDS)),
            Map.entry("ZMQ_RCVTIMEO", o -> o.set("ZMQ_RCVTIMEO", 250, MILLISECONDS)),
            Map.entry("ZMQ_RECONNECT_IVL", o -> o.set("ZMQ_RECONNECT_IVL", 100, MILLISECONDS)),
            Map.entry("ZMQ_RECONNECT_IVL_MAX", o -> o.set("ZMQ_RECONNECT_IVL_MAX", 1, SECONDS)),
            Map.entry("ZMQ_HANDSHAKE_IVL", o -> o.set("ZMQ_HANDSHAKE_IVL", 5, SECONDS)),
            Map.entry("ZMQ_CONNECT_TIMEOUT", o -> o.set("ZMQ_CONNECT_TIMEOUT", 2, SECONDS)),
            Map.entry("ZMQ_HEARTBEAT_IVL", o -> o.set("ZMQ_HEARTBEAT_IVL", 1, SECONDS)),
            Map.entry("ZMQ_HEARTBEAT_TIMEOUT", o -> o.set("ZMQ_HEARTBEAT_TIMEOUT", 3, SECONDS)),
            Map.entry("ZMQ_HEARTBEAT_TTL", o -> o.set("ZMQ_HEARTBEAT_TTL", 4, SECONDS)),
            Map.entry("ZMQ_TCP_KEEPALIVE", o -> o.set("ZMQ_TCP_KEEPALIVE", true)),
            Map.entry("ZMQ_TCP_KEEPALIVE_IDLE", o -> o.set("ZMQ_TCP_KEEPALIVE_IDLE", 60, SECONDS)),
            Map.entry("ZMQ_TCP_KEEPALIVE_INTVL", o -> o.set("ZMQ_TCP_KEEPALIVE_INTVL", 10, SECONDS)),
            Map.entry("ZMQ_TCP_KEEPALIVE_CNT", o -> o.set("ZMQ_TCP_KEEPALIVE_CNT", 5)),
            Map.entry("ZMQ_IMMEDIATE", o -> o.set("ZMQ_IMMEDIATE", true)),
            Map.entry("ZMQ_BACKLOG", o -> o.set("ZMQ_BACKLOG", 42)),
            Map.entry("ZMQ_ROUTING_ID", o -> o.set("ZMQ_ROUTING_ID", new RoutingId(bytes("worker-3")))),
            Map.entry("ZMQ_IDENTITY", o -> o.set("ZMQ_IDENTITY", bytes("worker-3"))),
            Map.entry("ZMQ_ROUTER_MANDATORY", o -> o.set("ZMQ_ROUTER_MANDATORY", true)),
            Map.entry("ZMQ_ROUTER_HANDOVER", o -> o.set("ZMQ_ROUTER_HANDOVER", true)),
            Map.entry("ZMQ_PROBE_ROUTER", o -> o.set("ZMQ_PROBE_ROUTER", true)),
            Map.entry("ZMQ_REQ_CORRELATE", o -> o.set("ZMQ_REQ_CORRELATE", true)),
            Map.entry("ZMQ_REQ_RELAXED", o -> o.set("ZMQ_REQ_RELAXED", false)),
            Map.entry("ZMQ_SUBSCRIBE", o -> o.set("ZMQ_SUBSCRIBE", bytes("topic"))),
            Map.entry("ZMQ_UNSUBSCRIBE", o -> o.set("ZMQ_UNSUBSCRIBE", "topic")),
            Map.entry("ZMQ_XPUB_VERBOSE", o -> o.set("ZMQ_XPUB_VERBOSE", true)),
            Map.entry("ZMQ_XPUB_VERBOSER", o -> o.set("ZMQ_XPUB_VERBOSER", true)),
            Map.entry("ZMQ_XPUB_MANUAL", o -> o.set("ZMQ_XPUB_MANUAL", true)),
            Map.entry("ZMQ_XPUB_WELCOME_MSG", o -> o.set("ZMQ_XPUB_WELCOME_MSG", bytes("hello"))),
            Map.entry("ZMQ_PLAIN_SERVER", o -> o.set("ZMQ_PLAIN_SERVER", true)),
            Map.entry("ZMQ_PLAIN_USERNAME", o -> o.set("ZMQ_PLAIN_USERNAME", "admin")),
            Map.entry("ZMQ_PLAIN_PASSWORD", o -> o.set("ZMQ_PLAIN_PASSWORD", "secret")),
            Map.entry("ZMQ_CURVE_SERVER", o -> o.set("ZMQ_CURVE_SERVER", true)),
            Map.entry("ZMQ_CURVE_PUBLICKEY", o -> o.set("ZMQ_CURVE_PUBLICKEY", bytes("0".repeat(32)))),
            Map.entry("ZMQ_CURVE_SECRETKEY", o -> o.set("ZMQ_CURVE_SECRETKEY", Zmq.curveKeypair().secretKey())),
            Map.entry("ZMQ_CURVE_SERVERKEY", o -> o.set("ZMQ_CURVE_SERVERKEY", Zmq.curveKeypair().publicKey().z85())),
            Map.entry("ZMQ_ZAP_DOMAIN", o -> o.set("ZMQ_ZAP_DOMAIN", "global")),
            Map.entry("ZMQ_ZAP_ENFORCE_DOMAIN", o -> o.set("ZMQ_ZAP_ENFORCE_DOMAIN", true)));

    static final Map<String, Consumer<ContextOptions>> HONOURED_CONTEXT_VALUES = Map.of(
            "ZMQ_MAX_SOCKETS", o -> o.set("ZMQ_MAX_SOCKETS", 64),
            "ZMQ_LINGER", o -> o.set("ZMQ_LINGER", 500, MILLISECONDS));

    static boolean contextScope(ZmqOption row) {
        // ZMQ_LINGER's home here is the context, whatever libzmq's scope for
        // it is; the binding says so and the walk asserts it.
        return row.scope() == ZmqOption.Scope.CONTEXT || row.name().equals("ZMQ_LINGER");
    }

    @Test
    void theWholeTableIsReachable() {
        assertEquals(98, Zmq.OPTIONS.size());
        assertThrows(UnsupportedOperationException.class, () -> Zmq.OPTIONS.remove(0));
        for (ZmqOption row : Zmq.OPTIONS) {
            assertSame(row, Zmq.option(row.name()));
            assertNotNull(row.scope(), row.name());
            if (row.honoured()) {
                assertNotNull(row.binding(), row.name());
                assertNull(row.reason(), row.name());
                assertNull(row.refusal(), row.name());
            } else {
                assertNotNull(row.reason(), row.name());
                assertNotNull(row.refusal(), row.name());
                assertNull(row.binding(), row.name());
            }
        }
        assertNull(Zmq.option("ZMQ_NOT_AN_OPTION"));
        // A read-only libzmq option is not in the table, because it is not set.
        assertNull(Zmq.option("ZMQ_LAST_ENDPOINT"));
    }

    @Test
    void everyRowIsHonouredOrRefusedAndNeverIgnored() {
        Set<ZmqOption.Reason> seen = EnumSet.noneOf(ZmqOption.Reason.class);
        for (ZmqOption row : Zmq.OPTIONS) {
            String name = row.name();
            if (row.honoured()) {
                if (contextScope(row)) {
                    assertTrue(HONOURED_CONTEXT_VALUES.containsKey(name), name + " is honoured but has no value here");
                    HONOURED_CONTEXT_VALUES.get(name).accept(new ContextOptions());
                } else {
                    assertTrue(HONOURED_SOCKET_VALUES.containsKey(name), name + " is honoured but has no value here");
                    try (SocketOptions options = new SocketOptions()) {
                        HONOURED_SOCKET_VALUES.get(name).accept(options);
                    }
                }
                continue;
            }
            ZmqException e;
            if (contextScope(row)) {
                e = failure("EINVAL", () -> new ContextOptions().set(name, 1));
            } else {
                try (SocketOptions options = new SocketOptions()) {
                    e = failure("EINVAL", () -> options.set(name, 1));
                }
            }
            assertTrue(e.getMessage().contains(name), e.getMessage());
            assertTrue(e.getMessage().contains(row.reason().words().split(":")[0]), e.getMessage());
            seen.add(row.reason());
        }
        // One row of each refusal reason, which the walk has now covered.
        assertEquals(EnumSet.allOf(ZmqOption.Reason.class), seen);
    }

    @Test
    void oneRowOfEachRefusalReasonNamesItsReason() {
        for (Map.Entry<String, ZmqOption.Reason> expected : Map.of("ZMQ_TOS", ZmqOption.Reason.ABSENT,
                "ZMQ_WSS_TRUST_SYSTEM", ZmqOption.Reason.NO_TRANSPORT, "ZMQ_ROUTER_NOTIFY",
                ZmqOption.Reason.DRAFT_ONLY, "ZMQ_IPC_FILTER_UID", ZmqOption.Reason.ZAP_INSTEAD, "ZMQ_IO_THREADS",
                ZmqOption.Reason.RUNTIME_INSTEAD).entrySet()) {
            String name = expected.getKey();
            ZmqOption row = Zmq.option(name);
            assertNotNull(row, name);
            assertEquals(expected.getValue(), row.reason(), name);
            ZmqException e;
            if (row.scope() == ZmqOption.Scope.SOCKET) {
                try (SocketOptions options = new SocketOptions()) {
                    e = failure("EINVAL", () -> options.set(name, 1));
                }
            } else {
                e = failure("EINVAL", () -> new ContextOptions().set(name, 1));
            }
            assertEquals("EINVAL", e.zmqErrno(), name);
            assertTrue(e.getMessage().contains(name), e.getMessage());
        }
        assertEquals(List.of("no transport", "draft only", "deprecated in favour of ZAP",
                "replaced by a weida-runtime construct", "absent"),
                EnumSet.allOf(ZmqOption.Reason.class).stream().map(ZmqOption.Reason::words).toList());
    }

    @Test
    void theTwoDeliberateDefaultChangesAreReadableAsSuch() {
        // 1. ZMQ_LINGER: libzmq's default is -1, infinite. Here it is finite,
        // and the row says so in the binding it names.
        ZmqOption linger = Zmq.option("ZMQ_LINGER");
        assertTrue(linger.honoured());
        assertTrue(linger.binding().contains("finite"), linger.binding());
        assertTrue(linger.binding().contains("close_budget"), linger.binding());
        assertEquals(1000, Zmq.DEFAULT_CLOSE_BUDGET_MS);
        try (Context plain = new Context()) {
            assertEquals(Zmq.DEFAULT_CLOSE_BUDGET_MS, plain.closeBudgetMillis());
        }
        // 2. ZMQ_MAXMSGSIZE: libzmq's default is -1, no limit. Here it is a number.
        ZmqOption maxmsgsize = Zmq.option("ZMQ_MAXMSGSIZE");
        assertTrue(maxmsgsize.honoured());
        assertTrue(maxmsgsize.binding().contains("bounded by default"), maxmsgsize.binding());
        assertEquals(1024 * 1024, Zmq.DEFAULT_MAX_MESSAGE_SIZE);
        // And neither is a silence: both are settable back through the table.
        try (SocketOptions options = new SocketOptions()) {
            options.set("ZMQ_MAXMSGSIZE", 8 * 1024 * 1024);
        }
        ContextOptions contextOptions = new ContextOptions();
        contextOptions.set("ZMQ_LINGER", 30, SECONDS);
        try (Context longer = Context.builder().options(contextOptions).build()) {
            assertEquals(30_000, longer.closeBudgetMillis());
        }
        // libzmq's "wait forever" is the value this library refuses to have.
        ZmqException forever = failure("EINVAL", () -> contextOptions.setNone("ZMQ_LINGER"));
        assertTrue(forever.getMessage().contains("finite"), forever.getMessage());
    }

    @Test
    void aContextOptionOnASocketSaysWhereItLives() {
        try (SocketOptions options = new SocketOptions()) {
            ZmqException wrongScope = failure("EINVAL", () -> options.set("ZMQ_MAX_SOCKETS", 10));
            assertTrue(wrongScope.getMessage().contains("ContextOptions"), wrongScope.getMessage());
            ZmqException linger = failure("EINVAL", () -> options.set("ZMQ_LINGER", 10, MILLISECONDS));
            assertTrue(linger.getMessage().contains("ContextOptions"), linger.getMessage());
        }
        ZmqException alsoWrong = failure("EINVAL", () -> new ContextOptions().set("ZMQ_SNDHWM", 10));
        assertTrue(alsoWrong.getMessage().contains("SocketOptions"), alsoWrong.getMessage());
    }

    @Test
    void aValueTheOptionCannotTakeIsRefusedWhereItIsGiven() {
        try (SocketOptions options = new SocketOptions()) {
            failure("EINVAL", () -> options.set("ZMQ_SNDHWM", "many"));
            failure("EINVAL", () -> options.set("ZMQ_SNDHWM", -1));
            failure("EINVAL", () -> options.set("ZMQ_SNDHWM", true));
            failure("EINVAL", () -> options.setNone("ZMQ_SNDHWM"));
            failure("EINVAL", () -> options.set("ZMQ_IMMEDIATE", "yes"));
            failure("EINVAL", () -> options.set("ZMQ_IMMEDIATE", 1));
            failure("EINVAL", () -> options.set("ZMQ_RCVTIMEO", -1, MILLISECONDS));
            failure("EINVAL", () -> options.set("ZMQ_RCVTIMEO", 250));
            failure("EINVAL", () -> options.set("ZMQ_TCP_KEEPALIVE_IDLE", 1500, MILLISECONDS));
            failure("EINVAL", () -> options.set("ZMQ_ROUTING_ID", new byte[0]));
            failure("EINVAL", () -> options.set("ZMQ_ROUTING_ID", 42));
            failure("EINVAL", () -> options.set("ZMQ_CURVE_PUBLICKEY", bytes("too short")));
            failure("EINVAL", () -> options.set("ZMQ_PLAIN_USERNAME", bytes("admin")));
            failure("EINVAL", () -> options.set("ZMQ_ROUTING_ID", Zmq.curveKeypair().publicKey()));
            failure("EINVAL", () -> options.set("ZMQ_CURVE_SERVERKEY", new RoutingId(bytes("x"))));
            failure("EINVAL", () -> options.set("ZMQ_NOT_AN_OPTION", 1));
            failure("EINVAL", () -> options.set("subscriptionForm", "sometimes"));
            failure("EINVAL", () -> options.set("maxPeers", -1));
            // Own options take what they say.
            options.set("maxPeers", 8);
            options.set("subscriptionForm", "legacyMessage");
            options.set("routerBindIdentityToUser", true);
            assertThrows(NullPointerException.class, () -> options.set(null, 1));
            assertThrows(NullPointerException.class, () -> options.set("ZMQ_ROUTING_ID", (byte[]) null));
            assertThrows(IllegalArgumentException.class, () -> options.set("ZMQ_ZAP_DOMAIN", "a\0b"));
        }
    }

    @Test
    void theContextOptionsAndTheNamedOptionsAgree() {
        ContextOptions contextOptions = new ContextOptions();
        contextOptions.set("ZMQ_MAX_SOCKETS", 7);
        assertEquals(OptionalLong.of(7), contextOptions.maxSockets());
        assertEquals(OptionalLong.empty(), contextOptions.closeBudgetMillis());
        try (Context fromOptions = Context.builder().options(contextOptions).build();
                Context named = Context.builder().options(contextOptions).maxSockets(9).build()) {
            assertEquals(7, fromOptions.maxSockets());
            // The named option is written at the call site, so it wins.
            assertEquals(9, named.maxSockets());
        }
        failure("EINVAL", () -> contextOptions.set("ZMQ_MAX_SOCKETS", -1));
        failure("EINVAL", () -> contextOptions.set("ZMQ_MAX_SOCKETS", 1, SECONDS));
        failure("EINVAL", () -> contextOptions.set("ZMQ_LINGER", 1));
        failure("EINVAL", () -> contextOptions.setNone("ZMQ_MAX_SOCKETS"));
    }

    @Test
    void aKeepaliveTuningOptionWithoutTheKeepaliveIsRefusedAtConstruction() {
        // libzmq ignores _IDLE, _INTVL and _CNT unless ZMQ_TCP_KEEPALIVE is 1;
        // this library refuses the combination where the socket is made.
        try (Context context = new Context(); SocketOptions options = new SocketOptions()) {
            options.set("ZMQ_TCP_KEEPALIVE_IDLE", 60, SECONDS);
            ZmqException e = failure("EINVAL", () -> new PullSocket(context, options));
            assertTrue(e.getMessage().contains("ZMQ_TCP_KEEPALIVE"), e.getMessage());
            options.set("ZMQ_TCP_KEEPALIVE", true);
            new PullSocket(context, options).close();
        }
        // The sentinels are libzmq's: -1 leaves it to the OS, 0 is off.
        try (SocketOptions options = new SocketOptions()) {
            options.setNone("ZMQ_TCP_KEEPALIVE");
            for (long value : new long[] {-1, 0, 1}) {
                options.set("ZMQ_TCP_KEEPALIVE", value);
            }
            options.set("ZMQ_TCP_KEEPALIVE", false);
            failure("EINVAL", () -> options.set("ZMQ_TCP_KEEPALIVE", 2));
            options.setNone("ZMQ_RCVTIMEO");
            options.setNone("ZMQ_HEARTBEAT_IVL");
            options.setNone("ZMQ_TCP_KEEPALIVE_CNT");
        }
    }

    @Test
    void aSubscriptionSetAsAnOptionIsRefusedByASocketWithoutSubscriptions() {
        // MonitorTest and SocketsTest prove the accepted half (a message
        // arrives); a socket type that has no subscriptions refuses the same
        // options where they are used, which is what libzmq does too.
        try (Context context = new Context(); SocketOptions options = new SocketOptions()) {
            options.set("ZMQ_SUBSCRIBE", bytes("weather."));
            List<SocketOptions.Subscription> held = options.subscriptions();
            assertEquals(1, held.size());
            assertEquals("weather.", text(held.get(0).prefix()));
            assertTrue(held.get(0).subscribe());
            ZmqException e = failure("EINVAL", () -> new PushSocket(context, options));
            assertTrue(e.getMessage().contains("ZMQ_SUBSCRIBE"), e.getMessage());
            assertEquals(0, context.socketCount(), "the refused socket was released");
            new SubSocket(context, options).close();
        }
    }
}
