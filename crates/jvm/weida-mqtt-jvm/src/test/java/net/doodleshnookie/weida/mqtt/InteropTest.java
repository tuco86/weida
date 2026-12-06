package net.doodleshnookie.weida.mqtt;

import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.MINUTES;
import static java.util.concurrent.TimeUnit.SECONDS;
import static net.doodleshnookie.weida.testing.Waits.UNIT;
import static net.doodleshnookie.weida.testing.Waits.WAIT;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.OptionalInt;
import java.util.OptionalLong;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import net.doodleshnookie.weida.testing.Waits;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/**
 * The round trip from Java, through a real broker, and back: this client on
 * both sides of rumqttd 0.20.0. The Python package's
 * tests/integration/test_interop.py and test_sync.py (Java has both forms
 * of every wait), and the JavaScript package's interop.test.js. Skips with
 * the command that starts a broker where none answers ({@link Broker}).
 */
@Tag("io")
class InteropTest {
    @BeforeEach
    void broker() {
        Broker.assume();
    }

    static byte[] bytes(String text) {
        return text.getBytes(UTF_8);
    }

    static String text(byte[] bytes) {
        return new String(bytes, UTF_8);
    }

    static ConnectOptions options(String id) {
        return ConnectOptions.builder(id).keepAlive(30, SECONDS).build();
    }

    static Connection connected(Context context, String id) throws InterruptedException {
        return context.connect(Broker.ADDRESS, options(id), WAIT, UNIT);
    }

    /** Nothing arrives within {@code ms}: a negative window. */
    static void nothingWithin(Events events, long ms) {
        MqttException e = assertThrows(MqttException.class, () -> events.receive(ms, MILLISECONDS));
        assertEquals("Timeout", e.kind());
        assertEquals(MqttException.Code.AGAIN, e.code());
        assertEquals(OptionalInt.empty(), e.reasonCode(), "a deadline is the caller's, not the protocol's");
    }

    @Test
    void aQos2PublishIsAwaitedToItsPubcomp() throws Exception {
        // COMPLETE means the PUBCOMP arrived, the fourth packet of the
        // four-packet handshake. A binding that completed on the write would
        // say SENT, one that completed on the PUBREC ACKNOWLEDGED.
        String id = Broker.clientId();
        try (Context context = new Context(1); Connection connection = connected(context, id)) {
            Client client = connection.client();
            Completion done = Waits.within("the qos 2 publish",
                    client.publishAsync(Message.builder("w3jvm/" + id + "/two", bytes("exactly once")).qos(2).build()));
            assertEquals(Completion.Kind.COMPLETE, done.kind());
            assertTrue(done.accepted());
            // The PUBCOMP's own reason code: 0x00, or 0x92 where the server
            // had already released the identifier.
            int code = done.reasonCode().getAsInt();
            assertTrue(code == 0x00 || code == 0x92, String.valueOf(code));

            // The three levels side by side.
            Completion zero = Waits.within("the qos 0 publish",
                    client.publishAsync(new Message("w3jvm/" + id + "/zero", bytes("at most once"))));
            assertEquals(Completion.Kind.SENT, zero.kind());
            assertEquals(OptionalInt.empty(), zero.reasonCode(), "QoS 0 has no acknowledgement at all");
            Completion one = Waits.within("the qos 1 publish",
                    client.publishAsync(Message.builder("w3jvm/" + id + "/one", bytes("at least once")).qos(1).build()));
            assertEquals(Completion.Kind.ACKNOWLEDGED, one.kind());
            assertTrue(one.reasonCode().isPresent());
            Waits.within("the disconnect", client.disconnectAsync());
        }
    }

    @Test
    void theQos2RoundTripRunsUnchangedInBlockingForm() throws Exception {
        // The same assertions with every wait blocking, and the same
        // Completion class: the blocking form adds no type of its own.
        String id = Broker.clientId();
        try (Context context = new Context(1); Connection connection = connected(context, id)) {
            Client client = connection.client();
            Completion done = client.publish(Message.builder("w3jvm/" + id + "/two", bytes("exactly once")).qos(2)
                    .build(), WAIT, UNIT);
            assertEquals(Completion.Kind.COMPLETE, done.kind());
            assertTrue(done.accepted());
            assertEquals(Completion.Kind.SENT, client.publish(new Message("w3jvm/" + id + "/zero", bytes("0")),
                    WAIT, UNIT).kind());
            assertEquals(Completion.Kind.ACKNOWLEDGED, client.publish(Message.builder("w3jvm/" + id + "/one",
                    bytes("1")).qos(1).build(), WAIT, UNIT).kind());
            client.disconnect(WAIT, UNIT);
        }
    }

    @Test
    void theWholeRoundTripFromJava() throws Exception {
        // Subscribe, publish, receive: this client on both sides of the
        // broker, every PUBLISH property read back off the delivery.
        String id = Broker.clientId();
        String topic = "w3jvm/" + id + "/room/12";
        try (Context context = new Context(1); Connection sub = connected(context, id + "-sub");
                Connection pub = connected(context, id + "-pub")) {
            List<Integer> granted = Waits.within("the subscribe",
                    sub.client().subscribeAsync(List.of(new Subscription("w3jvm/" + id + "/room/+", 2))));
            assertEquals(List.of(2), granted, "one code per filter, and 2 was granted");
            Waits.within("the publish", pub.client().publishAsync(Message.builder(topic, bytes("21.5")).qos(1)
                    .contentType("text/plain").responseTopic("w3jvm/" + id + "/ack").correlationData(bytes("req-7"))
                    .userProperty("unit", "celsius").build()));

            Delivery delivery = Waits.within("the delivery", sub.events().receiveAsync());
            assertEquals(topic, delivery.topic());
            assertEquals("21.5", text(delivery.payload()));
            assertTrue(delivery.qos() == 1 || delivery.qos() == 2, "delivered at or below the publish's QoS");
            assertFalse(delivery.retain(), "a live delivery, not one from the cache");
            assertEquals(Delivery.Origin.LIVE, delivery.origin());
            assertTrue(delivery.packetId().isPresent(), "QoS > 0 carries an identifier");
            Delivery.Properties properties = delivery.properties();
            assertEquals("text/plain", properties.contentType());
            assertEquals("w3jvm/" + id + "/ack", properties.responseTopic());
            assertEquals("req-7", text(properties.correlationData()));
            assertEquals(List.of(ValuesTest.pair("unit", "celsius")), properties.userProperties());
            assertFalse(properties.truncated());

            Waits.within("the publisher's disconnect", pub.client().disconnectAsync());
            Waits.within("the subscriber's disconnect", sub.client().disconnectAsync());
        }
    }

    @Test
    void subscribePublishReceiveBlocking() throws Exception {
        String id = Broker.clientId();
        String topic = "w3jvm/" + id + "/room/12";
        try (Context context = new Context(1); Connection sub = connected(context, id + "-sub");
                Connection pub = connected(context, id + "-pub")) {
            assertEquals(List.of(2), sub.client().subscribe(List.of(new Subscription("w3jvm/" + id + "/room/+", 2)),
                    WAIT, UNIT));
            pub.client().publish(Message.builder(topic, bytes("21.5")).qos(1).contentType("text/plain").build(),
                    WAIT, UNIT);
            Delivery delivery = sub.events().receive(WAIT, UNIT);
            assertEquals(topic, delivery.topic());
            assertEquals("21.5", text(delivery.payload()));
            assertEquals("text/plain", delivery.properties().contentType());
            pub.client().disconnect(WAIT, UNIT);
            sub.client().disconnect(WAIT, UNIT);
        }
    }

    @Test
    void emptyBytesArriveAsEmptyBytesAndNotAsNone() throws Exception {
        // R7: an empty value is a non-NULL pointer with length 0, none is
        // NULL; an empty array is an empty value all the way to the
        // subscriber.
        String id = Broker.clientId();
        try (Context context = new Context(1); Connection connection = connected(context, id)) {
            Client client = connection.client();
            client.subscribe(List.of(new Subscription("w3jvm/" + id + "/empty", 1)), WAIT, UNIT);
            client.publish(Message.builder("w3jvm/" + id + "/empty", new byte[0]).qos(1).correlationData(new byte[0])
                    .build(), WAIT, UNIT);
            Delivery delivery = connection.events().receive(WAIT, UNIT);
            assertEquals(0, delivery.payload().length);
            assertArrayEquals(new byte[0], delivery.properties().correlationData());
            client.disconnect(WAIT, UNIT);
        }
    }

    @Test
    void theIteratorYieldsDeliveries() throws Exception {
        // for (Delivery delivery : events), the shape a consumer writes;
        // leaving the loop leaves the stream usable.
        String id = Broker.clientId();
        String prefix = "w3jvm/" + id + "/stream";
        try (Context context = new Context(1); Connection sub = connected(context, id + "-stream-sub");
                Connection pub = connected(context, id + "-stream-pub")) {
            sub.client().subscribe(List.of(new Subscription(prefix + "/+", 1)), WAIT, UNIT);
            for (int index = 0; index < 4; index++) {
                pub.client().publish(Message.builder(prefix + "/" + index, bytes(String.valueOf(index))).qos(1).build(),
                        WAIT, UNIT);
            }
            List<String> seen = new ArrayList<>();
            for (Delivery delivery : sub.events()) {
                seen.add(delivery.topic());
                if (seen.size() == 3) {
                    break;
                }
            }
            seen.add(sub.events().receive(WAIT, UNIT).topic());
            Collections.sort(seen);
            assertEquals(List.of(prefix + "/0", prefix + "/1", prefix + "/2", prefix + "/3"), seen);
            pub.client().disconnect(WAIT, UNIT);
            sub.client().disconnect(WAIT, UNIT);
            // The orderly end ends the iteration.
            assertFalse(sub.events().iterator().hasNext());
        }
    }

    @Test
    void aSubscriptionIdentifierNamesTheFilterThatMatched() throws Exception {
        // The identifier comes back on every delivery it caused
        // ([MQTT-3.3.4-4]).
        String id = Broker.clientId();
        String prefix = "w3jvm/" + id + "/ident";
        try (Context context = new Context(1); Connection sub = connected(context, id + "-ident-sub");
                Connection pub = connected(context, id + "-ident-pub")) {
            sub.client().subscribe(List.of(new Subscription(prefix + "/+", 1)), 42, WAIT, UNIT);
            pub.client().publish(Message.builder(prefix + "/one", bytes("x")).qos(1).build(), WAIT, UNIT);
            Delivery delivery = sub.events().receive(WAIT, UNIT);
            // rumqttd 0.20.0 reports it; against a broker that declares
            // Subscription Identifiers unavailable the fallback is MQTT's
            // matcher over the client's own filters.
            assertEquals(List.of(42), delivery.subscriptionIds());
            assertTrue(Mqtt.matches(prefix + "/+", delivery.topic()));
            // The client's mirror knows the identifier too.
            SubscriptionRecord mirrored = sub.client().subscriptions().get(0);
            assertEquals(prefix + "/+", mirrored.filter());
            assertEquals(OptionalInt.of(42), mirrored.subscriptionId());
            pub.client().disconnect(WAIT, UNIT);
            sub.client().disconnect(WAIT, UNIT);
        }
    }

    @Test
    void aRetainedValueIsStoredAndThenDeleted() throws Exception {
        // The three states of a retained topic, and the delete that is itself
        // not stored ([MQTT-3.3.1-6]).
        String id = Broker.clientId();
        String topic = "w3jvm/" + id + "/state";
        try (Context context = new Context(1); Connection publisher = connected(context, id + "-ret-pub")) {
            publisher.client().publish(Message.builder(topic, bytes("on")).qos(1).retain(true).build(), WAIT, UNIT);
            // A subscriber arriving afterwards gets it from the cache, with
            // RETAIN 1 ([MQTT-3.3.1-8]).
            try (Connection late = connected(context, id + "-ret-late")) {
                late.client().subscribe(List.of(new Subscription(topic, 1)), WAIT, UNIT);
                Delivery cached = late.events().receive(WAIT, UNIT);
                assertEquals("on", text(cached.payload()));
                assertTrue(cached.retain());
                assertEquals(Delivery.Origin.RETAINED, cached.origin(), "RETAIN 1 under Retain As Published 0");
                assertEquals(Delivery.Origin.UNKNOWABLE, cached.origin(true));

                // The delete is a message: the live subscriber sees an empty payload.
                publisher.client().publish(Message.deleteRetained(topic, 1), WAIT, UNIT);
                assertEquals(0, late.events().receive(WAIT, UNIT).payload().length);

                // And a subscriber arriving after it receives nothing.
                try (Connection after = connected(context, id + "-ret-after")) {
                    after.client().subscribe(List.of(new Subscription(topic, 1)), WAIT, UNIT);
                    nothingWithin(after.events(), 700);
                    after.client().disconnect(WAIT, UNIT);
                }
                late.client().disconnect(WAIT, UNIT);
            }
            publisher.client().disconnect(WAIT, UNIT);
        }
    }

    static ConnectOptions resumable(String id) {
        return ConnectOptions.builder(id).cleanStart(false).keepAlive(30, SECONDS).sessionExpiry(5, MINUTES).build();
    }

    @Test
    void theSessionOfAPlainConnectResumes() throws Exception {
        // A connection made with connect runs on a session of its own, and
        // Client.session hands it out (weida_mqtt_client_session): given to
        // connectSession, the reconnect is a resumption.
        String id = Broker.clientId();
        ConnectOptions options = resumable(id);
        try (Context context = new Context(1)) {
            Session session;
            try (Connection first = context.connect(Broker.ADDRESS, options, WAIT, UNIT)) {
                first.client().subscribe(List.of(new Subscription("w3jvm/" + id + "/own/+", 1)), WAIT, UNIT);
                session = first.client().session();
                assertEquals(1, session.subscriptions().size(), "the mirror is the connection's");
                first.client().disconnect(WAIT, UNIT);
            }
            try (Session held = session; Connection second = context.connectSession(Broker.ADDRESS, held, options,
                    WAIT, UNIT)) {
                assertTrue(second.client().sessionPresent());
                assertEquals(Client.Resumption.RESUMED, second.client().resumption());
                second.client().disconnect(Mqtt.NORMAL_DISCONNECTION, 0, SECONDS, WAIT, UNIT);
            }
        }
    }

    @Test
    void aSessionSurvivesAReconnect() throws Exception {
        // The session is the caller's object and outlives every connection
        // made on it.
        String id = Broker.clientId();
        ConnectOptions options = resumable(id);
        try (Context context = new Context(1); Session session = new Session(id, options)) {
            assertEquals(id, session.clientId());
            assertEquals(0, session.inFlight());
            try (Connection first = context.connectSession(Broker.ADDRESS, session, options, WAIT, UNIT)) {
                assertFalse(first.client().sessionPresent(), "a Client Identifier no run has used");
                assertEquals(Client.Resumption.FRESH, first.client().resumption());
                first.client().subscribe(List.of(new Subscription("w3jvm/" + id + "/resume/+", 1)), WAIT, UNIT);
                // The mirror of what the server holds, keyed by filter.
                assertEquals(1, session.subscriptions().size());
                assertEquals(List.of("w3jvm/" + id + "/resume/+"), session.matching("w3jvm/" + id + "/resume/a"));
                first.client().disconnect(WAIT, UNIT);
            }
            try (Connection second = context.connectSession(Broker.ADDRESS, session, options, WAIT, UNIT)) {
                assertTrue(second.client().sessionPresent(), "the broker kept it across the reconnect");
                assertEquals(Client.Resumption.RESUMED, second.client().resumption());
                // The session the connection runs on is reachable from the client.
                assertSame(session, second.client().session());
                second.client().disconnect(Mqtt.NORMAL_DISCONNECTION, 0, SECONDS, WAIT, UNIT);
            }
        }
    }

    @Test
    void theSendQuotaIsTheServersReceiveMaximum() throws Exception {
        // Two different numbers that one shared field would collapse: the
        // server's Receive Maximum bounds this client's publishes, and this
        // client's own bounds what the server may send it.
        String id = Broker.clientId();
        ConnectOptions options = ConnectOptions.builder(id).cleanStart(false).keepAlive(30, SECONDS).receiveMaximum(7)
                .build();
        try (Context context = new Context(1); Session session = new Session(id, options);
                Connection connection = context.connectSession(Broker.ADDRESS, session, options, WAIT, UNIT)) {
            // maxInflight's default: the library holds the quota to its own
            // ceiling whatever the server declares.
            int ceiling = 1024;
            assertEquals(7, session.receiveMaximum(), "this client's own declaration");
            assertEquals(Math.min(connection.client().server().receiveMaximum(), ceiling), session.sendQuota());
            connection.client().disconnect(Mqtt.NORMAL_DISCONNECTION, 0, SECONDS, WAIT, UNIT);
        }
    }

    @Test
    void theConnackReachesJava() throws Exception {
        // What the server declared, with section 11's defaults applied to
        // what it left out, which is what makes an absent property safe to
        // read.
        String id = Broker.clientId();
        try (Context context = new Context(1); Connection connection = connected(context, id)) {
            Client client = connection.client();
            ServerLimits server = client.server();
            assertTrue(server.maximumQos() >= 0 && server.maximumQos() <= 2);
            assertTrue(server.receiveMaximum() >= 1);
            assertTrue(server.topicAliasMaximum() >= 0);
            assertTrue(server.sendPacketCeiling() > 0);
            assertEquals(id, client.clientId());
            assertTrue(client.toString().contains(id), client.toString());
            // The keep alive in force: ours, or the server's where it sent one.
            OptionalLong keepAlive = client.keepAliveMillis();
            assertTrue(keepAlive.equals(OptionalLong.of(30_000)) || keepAlive.equals(server.serverKeepAliveMillis()),
                    keepAlive + " against " + server);
            assertFalse(client.isEncrypted());
            // The connection's own session, the same object on every read.
            assertEquals(id, client.session().clientId());
            assertSame(client.session(), client.session());
            // No Response Information was asked for, so there is no namespace
            // to answer on, and null is the answer rather than an invented topic.
            assertNull(client.responseInformation());
            assertNull(client.responseTopic("x"));
            client.ping(WAIT, UNIT);
            Waits.within("a second ping", client.pingAsync());
            client.disconnect(WAIT, UNIT);
            client.session().close();
        }
    }

    @Test
    void aRefusalCarriesTheCodeTheServerWouldHaveSent() throws Exception {
        String id = Broker.clientId();
        try (Context context = new Context(1); Connection connection = connected(context, id)) {
            Client client = connection.client();
            // A filter the grammar forbids: refused before the wire, and the
            // kind names which rule.
            MqttException invalid = assertThrows(MqttException.class, () -> Waits.within("the refused subscribe",
                    client.subscribeAsync(List.of(new Subscription("a/#/b", 1)))));
            assertEquals("InvalidTopic", invalid.kind());
            assertEquals(OptionalInt.empty(), invalid.reasonCode(), "the grammar has no code");
            assertTrue(invalid.getMessage().contains("#"), invalid.getMessage());
            // A Subscription Identifier of 0 is a Protocol Error ([MQTT-3.8.3-4]).
            MqttException zero = assertThrows(MqttException.class, () -> Waits.within("the refused identifier",
                    client.subscribeAsync(List.of(new Subscription("a/b", 1)), 0)));
            assertFalse(zero.getMessage().isEmpty());
            // An empty SUBSCRIBE ([MQTT-3.8.3-2]).
            assertThrows(MqttException.class,
                    () -> Waits.within("the empty subscribe", client.subscribeAsync(List.of())));
            client.disconnect(WAIT, UNIT);
        }
    }

    @Test
    void aRefusalIsTheSameFromBothForms() throws Exception {
        // The same kind and code from the blocking form as from the future:
        // no behaviour is decided twice.
        String id = Broker.clientId();
        try (Context context = new Context(1); Connection connection = connected(context, id)) {
            Client client = connection.client();
            MqttException blocking = assertThrows(MqttException.class,
                    () -> client.subscribe(List.of(new Subscription("a/#/b", 1)), WAIT, UNIT));
            MqttException future = assertThrows(MqttException.class, () -> Waits.within("the refused subscribe",
                    client.subscribeAsync(List.of(new Subscription("a/#/b", 1)))));
            assertEquals(future.kind(), blocking.kind());
            assertEquals(future.code(), blocking.code());
            assertEquals(future.getMessage(), blocking.getMessage());
            assertThrows(MqttException.class, () -> client.subscribe(List.of(), WAIT, UNIT));
            client.disconnect(WAIT, UNIT);
        }
    }

    @Test
    void anUnsubscribeLengthMismatchIsReportedAndNotGuessed() throws Exception {
        // A measured disagreement: [MQTT-3.11.3-1] requires one UNSUBACK
        // reason code per Topic Filter, in order, and rumqttd 0.20.0 answers a
        // two-filter UNSUBSCRIBE with one. This client fails with
        // AcknowledgementLengthMismatch rather than zipping short; one filter
        // at a time is what interoperates.
        String id = Broker.clientId();
        try (Context context = new Context(1); Connection connection = connected(context, id)) {
            Client client = connection.client();
            String first = "w3jvm/" + id + "/a";
            String second = "w3jvm/" + id + "/b";
            client.subscribe(List.of(new Subscription(first, 1), new Subscription(second, 1)), WAIT, UNIT);
            MqttException e = assertThrows(MqttException.class, () -> client.unsubscribe(List.of(first, second),
                    WAIT, UNIT));
            assertEquals("AcknowledgementLengthMismatch", e.kind());
            assertTrue(e.getMessage().contains("1 reason codes for 2 filters"), e.getMessage());
            String third = "w3jvm/" + id + "/c";
            client.subscribe(List.of(new Subscription(third, 1)), WAIT, UNIT);
            List<Integer> codes = client.unsubscribe(List.of(third), WAIT, UNIT);
            assertEquals(1, codes.size());
            assertTrue(codes.get(0) < 0x80, "0x" + Integer.toHexString(codes.get(0)) + " should not be a failure");
            client.disconnect(WAIT, UNIT);
        }
    }

    @Test
    void aUseAfterDisconnectIsNotConnected() throws Exception {
        // The kind a caller branches on when the connection is gone, and the
        // orderly end of the stream.
        String id = Broker.clientId();
        try (Context context = new Context(1); Connection connection = connected(context, id)) {
            Client client = connection.client();
            client.disconnect(WAIT, UNIT);
            MqttException e = assertThrows(MqttException.class,
                    () -> client.publish(Message.builder("a/b", bytes("x")).qos(1).build(), WAIT, UNIT));
            assertEquals("NotConnected", e.kind());
            assertEquals(OptionalInt.empty(), e.reasonCode());
            assertNull(connection.events().receive(WAIT, UNIT), "the stream ends in order");
            assertNull(Waits.within("the second end", connection.events().receiveAsync()));
        }
    }

    @Test
    void nextEventReportsTheEndAsAnError() throws Exception {
        String id = Broker.clientId();
        try (Context context = new Context(1); Connection connection = connected(context, id)) {
            Client client = connection.client();
            client.subscribe(List.of(new Subscription("w3jvm/" + id + "/e", 1)), WAIT, UNIT);
            client.publish(Message.builder("w3jvm/" + id + "/e", bytes("x")).qos(1).build(), WAIT, UNIT);
            Event event = connection.events().nextEvent(WAIT, UNIT);
            assertEquals(Event.Kind.DELIVERED, event.kind());
            assertEquals("x", text(event.delivery().payload()));
            client.disconnect(WAIT, UNIT);
            MqttException end = assertThrows(MqttException.class, () -> connection.events().nextEvent(WAIT, UNIT));
            assertEquals("NotConnected", end.kind());
            assertNull(Waits.within("the end", connection.events().nextEventAsync()));
        }
    }

    @Test
    void aCancelledPublishLeavesTheClientUsable() throws Exception {
        // Cancelling a publish drops its operation underneath. The caller
        // stops waiting; the exchange, which is session state, survives to be
        // retransmitted on the next connection, or is withdrawn when it was
        // not on the wire yet. What this asserts is the half the package
        // owes: the client is still usable afterwards.
        String id = Broker.clientId();
        try (Context context = new Context(1); Connection connection = connected(context, id)) {
            Client client = connection.client();
            CompletableFuture<Completion> pending = client.publishAsync(
                    Message.builder("w3jvm/" + id + "/cancel", bytes("x")).qos(2).build());
            pending.cancel(false);
            assertTrue(pending.isDone());
            if (pending.isCancelled()) {
                assertThrows(CancellationException.class, pending::join);
            }
            Completion done = client.publish(Message.builder("w3jvm/" + id + "/after", bytes("y")).qos(1).build(),
                    WAIT, UNIT);
            assertEquals(Completion.Kind.ACKNOWLEDGED, done.kind());
            client.disconnect(WAIT, UNIT);
        }
    }

    @Test
    void aCancelledReceiveGivesTheDeliveryBack() throws Exception {
        // A receive cancelled while the delivery is on its way loses nothing:
        // the take stays in flight in the library, and an event taken in the
        // instant of the cancel is kept, so the next receive gets it, also
        // one that already waits.
        String id = Broker.clientId();
        String topic = "w3jvm/restore/" + id;
        try (Context context = new Context(); Connection sub = context.connect(Broker.ADDRESS,
                ConnectOptions.builder(id + "-sub").build(), WAIT, UNIT)) {
            sub.client().subscribe(List.of(new Subscription(topic, 1)), WAIT, UNIT);
            CompletableFuture<Delivery> waiting = sub.events().receiveAsync();
            try (Connection pub = context.connect(Broker.ADDRESS, ConnectOptions.builder(id + "-pub").build(), WAIT,
                    UNIT)) {
                // At QoS 1, as every other delivery here: the PUBACK says the
                // broker holds the message. A QoS 0 one may be dropped
                // (rumqttd 0.20.0 drops a fresh connection's when a stale
                // disconnect of its recycled connection id arrives), and the
                // receive would wait for nothing.
                pub.client().publish(Message.builder(topic, bytes("kept-for-the-next-receive")).qos(1).build(), WAIT,
                        UNIT);
                pub.client().disconnect(WAIT, UNIT);
            }
            boolean cancelled = waiting.cancel(false);
            Delivery delivery = cancelled ? sub.events().receive(WAIT, UNIT) : waiting.join();
            assertEquals("kept-for-the-next-receive", text(delivery.payload()));
            sub.client().disconnect(WAIT, UNIT);
        }
    }

    @Test
    void aReceiveThatTimesOutLosesNothing() throws Exception {
        // The deadline is where the future's cancel goes: its expiry is kind
        // Timeout and leaves the connection alone; the message published
        // afterwards arrives.
        String id = Broker.clientId();
        String topic = "w3jvm/" + id + "/late";
        try (Context context = new Context(1); Connection connection = connected(context, id)) {
            Client client = connection.client();
            client.subscribe(List.of(new Subscription(topic, 1)), WAIT, UNIT);
            for (int i = 0; i < 3; i++) {
                nothingWithin(connection.events(), 150);
            }
            client.publish(Message.builder(topic, bytes("after the timeouts")).qos(1).build(), WAIT, UNIT);
            assertEquals("after the timeouts", text(connection.events().receive(WAIT, UNIT).payload()));
            client.disconnect(WAIT, UNIT);
        }
    }

    @Test
    void aTimeoutOfZeroTriesOnceAndDoesNotWait() throws Exception {
        // java.util.concurrent's convention: a timeout of zero or less takes
        // what is there and does not wait.
        String id = Broker.clientId();
        String topic = "w3jvm/" + id + "/now";
        try (Context context = new Context(1); Connection connection = connected(context, id)) {
            Client client = connection.client();
            client.subscribe(List.of(new Subscription(topic, 1)), WAIT, UNIT);
            nothingWithin(connection.events(), 0);
            nothingWithin(connection.events(), -1);
            client.publish(Message.builder(topic, bytes("there")).qos(1).build(), WAIT, UNIT);
            Delivery delivery = connection.events().receive(WAIT, UNIT);
            assertEquals("there", text(delivery.payload()));
            client.disconnect(WAIT, UNIT);
        }
    }

    @Test
    void oneThreadPublishesWhileAnotherConsumes() throws Exception {
        // The program shape an MQTT client has: a consumer blocked on
        // deliveries while publishes run elsewhere.
        String id = Broker.clientId();
        String topic = "w3jvm/" + id + "/pair";
        try (Context context = new Context(2); Connection sub = connected(context, id + "-pair-sub");
                Connection pub = connected(context, id + "-pair-pub")) {
            sub.client().subscribe(List.of(new Subscription(topic, 1)), WAIT, UNIT);
            List<String> received = Collections.synchronizedList(new ArrayList<>());
            Thread consumer = new Thread(() -> {
                for (Delivery delivery : sub.events()) {
                    received.add(text(delivery.payload()));
                    if (received.size() == 3) {
                        return;
                    }
                }
            }, "consumer");
            consumer.start();
            List<CompletableFuture<Completion>> publishes = new ArrayList<>();
            for (String payload : List.of("0", "1", "2")) {
                publishes.add(pub.client().publishAsync(Message.builder(topic, bytes(payload)).qos(1).build()));
            }
            for (CompletableFuture<Completion> publish : publishes) {
                Waits.within("a publish", publish);
            }
            Waits.join("the consumer", consumer);
            List<String> sorted = new ArrayList<>(received);
            Collections.sort(sorted);
            assertEquals(List.of("0", "1", "2"), sorted);
            pub.client().disconnect(WAIT, UNIT);
            sub.client().disconnect(WAIT, UNIT);
        }
    }

    @Test
    void closingAClientEndsItsPendingWaitsWithClosed() throws Exception {
        String id = Broker.clientId();
        try (Context context = new Context(1)) {
            Connection connection = connected(context, id);
            CompletableFuture<Delivery> pending = connection.events().receiveAsync();
            connection.events().close();
            MqttException e = assertThrows(MqttException.class, () -> Waits.within("the ended receive", pending));
            assertEquals("Closed", e.kind());
            connection.client().close();
            MqttException closed = assertThrows(MqttException.class,
                    () -> Waits.within("a ping", connection.client().pingAsync()));
            assertEquals("Closed", closed.kind());
            assertEquals("Closed", assertThrows(MqttException.class, connection.client()::clientId).kind(),
                    "a getter of a closed client does not call C");
            assertNotNull(connection.toString());
        }
    }
}
