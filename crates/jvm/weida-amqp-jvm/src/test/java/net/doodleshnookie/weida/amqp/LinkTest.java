package net.doodleshnookie.weida.amqp;

import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static net.doodleshnookie.weida.amqp.Scripted.attached;
import static net.doodleshnookie.weida.amqp.Scripted.connected;
import static net.doodleshnookie.weida.amqp.Scripted.contains;
import static net.doodleshnookie.weida.amqp.Scripted.text;
import static net.doodleshnookie.weida.amqp.Scripted.utf8;
import static net.doodleshnookie.weida.testing.Waits.UNIT;
import static net.doodleshnookie.weida.testing.Waits.WAIT;
import static net.doodleshnookie.weida.testing.Waits.within;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.OptionalInt;
import java.util.OptionalLong;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;
import net.doodleshnookie.weida.testing.Waits;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/**
 * What a completion means, and who grants credit, against the scripted
 * peer (the Python package's tests/integration/test_asyncio.py, the
 * JavaScript package's test/integration/link.test.js). Each test asserts a
 * claim rather than the plumbing: a send completes with the outcome the
 * peer committed to; nothing arrives before {@code grantCredit}, because
 * link credit is the receiver's instrument and this package never grants
 * any by itself; AMQP's error conditions are kinds of {@link AmqpException},
 * so a caller branches on {@code kind()} instead of matching text.
 */
@Tag("io")
class LinkTest {
    @Test
    void aSendCompletesWithTheOutcomeThePeerCommittedTo() throws Exception {
        try (Peer server = Peer.start(p -> {
            p.handshake();
            p.answerBegin();
            p.answerAttach(false);
            p.grantCredit(1);
            assertTrue(contains(p.readTransfer(), utf8("an order")));
            p.settle(Peer.ACCEPTED);
            p.expectClose();
        })) {
            try (Scripted.Attached a = attached(server, Role.SENDER, "orders", "/queues/orders")) {
                Outcome outcome = within("the outcome of the send", a.link.sendAsync(utf8("an order")));
                // The whole point: an outcome, not a boolean.
                assertEquals(Outcome.Type.ACCEPTED, outcome.type());
                assertEquals("accepted", outcome.name());
                assertEquals("accepted", outcome.toString());
                assertFalse(outcome.mayBeRedelivered());
                assertFalse(outcome.incrementsDeliveryCount());
            }
            assertEquals(List.of(), server.failures);
        }
    }

    @Test
    void aRejectionArrivesAsAnOutcomeWithItsReason() throws Exception {
        try (Peer server = Peer.start(p -> {
            p.handshake();
            p.answerBegin();
            p.answerAttach(false);
            p.grantCredit(1);
            p.readTransfer();
            p.settle(Peer.described(Peer.REJECTED, Peer.error("amqp:not-allowed", "no orders today")));
            p.expectClose();
        })) {
            try (Scripted.Attached a = attached(server, Role.SENDER, "orders", "/queues/orders")) {
                Outcome outcome = a.link.send(utf8("bad"), WAIT, UNIT);
                assertEquals("rejected", outcome.name());
                // The message will not come back, and this attempt counts
                // against a redelivery limit.
                assertFalse(outcome.mayBeRedelivered());
                assertTrue(outcome.incrementsDeliveryCount());
                assertEquals(new ErrorCondition("amqp:not-allowed", "no orders today"), outcome.error());
            }
            assertEquals(List.of(), server.failures);
        }
    }

    @Test
    void nothingArrivesBeforeCreditIsGranted() throws Exception {
        AtomicBoolean granted = new AtomicBoolean();
        try (Peer server = Peer.start(p -> {
            p.handshake();
            p.answerBegin();
            p.answerAttach(true);
            // The client's flow granting credit. Until it arrives this peer
            // has no permission to send anything at all.
            List<Object> flow = p.expect(Peer.FLOW);
            granted.set(true);
            assertEquals(5L, flow.get(6), "link-credit");
            p.sendTransfer(Peer.dataSection(utf8("an invoice")), false);
            p.expectClose();
        })) {
            try (Scripted.Attached a = attached(server, Role.RECEIVER, "invoices", "/queues/invoices")) {
                Credit credit = a.link.credit();
                assertEquals(0, credit.linkCredit(), "a fresh link carries no permission");
                assertEquals(Role.RECEIVER, credit.role());
                assertFalse(granted.get(), "and this package granted none by itself");

                a.link.grantCredit(5, WAIT, UNIT);
                Delivery delivery = within("a delivery", a.link.nextDeliveryAsync());
                assertEquals("an invoice", text(delivery.body()));
                assertEquals(0, delivery.deliveryId());
                assertFalse(delivery.settled());
                assertEquals(4, a.link.credit().linkCredit(), "one message, one unit of credit");
                a.link.accept(delivery.deliveryId(), WAIT, UNIT);
            }
            assertEquals(List.of(), server.failures);
        }
    }

    @Test
    void theDeliveriesAreIterable() throws Exception {
        try (Peer server = Peer.start(p -> {
            p.handshake();
            p.answerBegin();
            p.answerAttach(true);
            p.expect(Peer.FLOW);
            for (int n = 0; n < 3; n++) {
                p.sendTransfer(Peer.valueSection("invoice-" + n), true);
            }
            p.expectClose();
        })) {
            try (Scripted.Attached a = attached(server, Role.RECEIVER, "invoices", "/queues/invoices")) {
                a.link.grantCredit(3, WAIT, UNIT);
                List<Object> seen = new ArrayList<>();
                for (Delivery delivery : a.link) {
                    seen.add(delivery.body());
                    // A settled delivery needs no answer: the sender has
                    // already forgotten it.
                    assertTrue(delivery.settled());
                    if (seen.size() == 3) {
                        break;
                    }
                }
                assertEquals(List.of("invoice-0", "invoice-1", "invoice-2"), seen);
                // Leaving the loop early leaves the link usable.
                assertEquals(LinkState.ATTACHED, a.link.state());
            }
            assertEquals(List.of(), server.failures);
        }
    }

    @Test
    void theAnsweringAttachIsDataAndIsReadable() throws Exception {
        try (Peer server = Peer.start(p -> {
            p.handshake();
            p.answerBegin();
            p.answerAttach(false);
            p.expectClose();
        })) {
            AttachOptions options = AttachOptions.builder().rcvSettleMode(ReceiverSettleMode.SECOND).build();
            try (Scripted.Attached a = attached(server, Role.SENDER, "orders", "/queues/orders", options)) {
                Negotiated negotiated = a.link.negotiated();
                // The peer answered "first", so "second" is not in force
                // however it was asked for. A caller that did not look would
                // believe it had a guarantee it does not have.
                assertEquals(ReceiverSettleMode.FIRST, negotiated.rcvSettleMode());
                assertEquals(SenderSettleMode.MIXED, negotiated.sndSettleMode());
                assertEquals("q", negotiated.targetAddress());
                assertEquals("q", negotiated.remoteTarget().address());
                assertEquals("q", a.link.remoteSource().address());
                assertEquals("q", a.link.remoteTarget().address());
                // The two handle spaces are independent, and the numbers differ.
                assertEquals(0, a.link.outputHandle());
                assertEquals(OptionalLong.of(11), a.link.inputHandle());
                assertEquals("orders", a.link.name());
                assertEquals(Role.SENDER, a.link.role());
                assertFalse(a.link.maySend(), "no credit yet");
            }
            assertEquals(List.of(), server.failures);
        }
    }

    @Test
    void theSessionWindowsAreReadable() throws Exception {
        try (Peer server = Peer.start(p -> {
            p.handshake();
            p.answerBegin(1);
            p.expectClose();
        })) {
            try (Connection connection = connected(server); Session session = connection.begin(WAIT, UNIT)) {
                Windows windows = session.windows();
                // One frame of room, which is what remoteIncomingWindow says.
                // A sender that stalls with credit in hand is diagnosed here.
                assertEquals(1, windows.remoteIncomingWindow());
                assertEquals(400, windows.incomingWindow());
                assertTrue(windows.seenRemoteBegin());
                assertEquals(SessionState.BEGUN, session.state());
                assertTrue(session.maySend());
                assertEquals(0, session.outgoingChannel());
                assertEquals(OptionalInt.of(4), session.incomingChannel());
                assertSame(connection, session.connection());
                connection.close(WAIT, UNIT);
            }
            assertEquals(List.of(), server.failures);
        }
    }

    @Test
    void aConditionIsItsOwnKind() throws Exception {
        try (Peer server = Peer.start(p -> {
            p.handshake();
            // A close carrying a condition, before any session exists.
            p.write(Peer.frame(0, Peer.described(Peer.CLOSE,
                    Peer.error("amqp:resource-limit-exceeded", "too many connections"))));
            p.closed();
        })) {
            try (Connection connection = connected(server)) {
                AmqpException e = assertThrows(AmqpException.class,
                        () -> within("the answer to begin", connection.beginAsync()));
                assertEquals("ResourceLimitExceeded", e.kind());
                assertEquals("amqp:resource-limit-exceeded", e.condition());
                assertTrue(e.getMessage().contains("too many connections"), e.getMessage());
                assertEquals("amqp:resource-limit-exceeded", AmqpException.CONDITIONS.get("ResourceLimitExceeded"));
                String closed = within("the end", connection.closedAsync());
                assertTrue(closed.startsWith("closed: amqp:resource-limit-exceeded"), closed);
            }
        }
    }

    @Test
    void aReceiveCancelledWhileWaitingLosesNoDelivery() throws Exception {
        CountDownLatch cancelled = new CountDownLatch(1);
        try (Peer server = Peer.start(p -> {
            p.handshake();
            p.answerBegin();
            p.answerAttach(true);
            p.expect(Peer.FLOW);
            // Sent only after the first receive was cancelled: the next
            // receive must still get it.
            cancelled.await();
            p.sendTransfer(Peer.dataSection(utf8("kept")), true);
            p.expectClose();
        })) {
            try (Scripted.Attached a = attached(server, Role.RECEIVER, "invoices", "/queues/invoices")) {
                a.link.grantCredit(1, WAIT, UNIT);
                CompletableFuture<Delivery> pending = a.link.nextDeliveryAsync();
                assertTrue(pending.cancel(false));
                cancelled.countDown();
                assertEquals("kept", text(within("a delivery", a.link.nextDeliveryAsync()).body()));
            }
            assertEquals(List.of(), server.failures);
        }
    }

    @Test
    void aReceiveThatTimesOutLosesNothingAndLeavesTheLinkUsable() throws Exception {
        CountDownLatch released = new CountDownLatch(1);
        try (Peer server = Peer.start(p -> {
            p.handshake();
            p.answerBegin();
            p.answerAttach(true);
            p.expect(Peer.FLOW);
            released.await();
            p.sendTransfer(Peer.dataSection(utf8("after the timeouts")), true);
            p.expectClose();
        })) {
            try (Scripted.Attached a = attached(server, Role.RECEIVER, "invoices", "/queues/invoices")) {
                a.link.grantCredit(1, WAIT, UNIT);
                for (int i = 0; i < 3; i++) {
                    AmqpException e = assertThrows(AmqpException.class, () -> a.link.nextDelivery(150, MILLISECONDS));
                    assertEquals("Timeout", e.kind());
                    assertEquals(AmqpException.Code.AGAIN, e.code());
                }
                // A timeout is not a failure: the credit is still there.
                assertEquals(1, a.link.credit().linkCredit());
                released.countDown();
                assertEquals("after the timeouts", text(a.link.nextDelivery(WAIT, UNIT).body()));
            }
            assertEquals(List.of(), server.failures);
        }
    }

    @Test
    void aCancelledConnectLeavesNothingBehind() throws Exception {
        // The peer never answers: the connect is still waiting when it is
        // cancelled, and cancelling it closes the socket, which ends this.
        CompletableFuture<Void> gone = new CompletableFuture<>();
        try (Peer server = Peer.start(p -> {
            p.closed();
            gone.complete(null);
        })) {
            CompletableFuture<Connection> connecting = Amqp.connectAsync("127.0.0.1", server.port,
                    ConnectOptions.builder().containerId("test").build());
            Waits.until("the peer's accept", () -> server.connections.get() > 0);
            assertTrue(connecting.cancel(false));
            within("the socket to close", gone);
        }
    }

    @Test
    void aDeliveryHandsBackTheSameObjectsOnEveryAccess() throws Exception {
        try (Peer server = Peer.start(p -> {
            p.handshake();
            p.answerBegin();
            p.answerAttach(true);
            p.expect(Peer.FLOW);
            p.sendTransfer(Peer.dataSection(utf8("once")), true);
            p.expectClose();
        })) {
            try (Scripted.Attached a = attached(server, Role.RECEIVER, "invoices", "/queues/invoices")) {
                a.link.grantCredit(1, WAIT, UNIT);
                Delivery delivery = a.link.nextDelivery(WAIT, UNIT);
                assertSame(delivery.payload(), delivery.payload());
                assertSame(delivery.body(), delivery.body());
                assertSame(delivery.sections(), delivery.sections());
                assertSame(delivery.deliveryTag(), delivery.deliveryTag());
                assertEquals("once", text(delivery.body()));
            }
            assertEquals(List.of(), server.failures);
        }
    }

    @Test
    void theLinkEventsReportTheFlowTheOutcomeAndTheDetach() throws Exception {
        try (Peer server = Peer.start(p -> {
            p.handshake();
            p.answerBegin();
            p.answerAttach(false);
            p.grantCredit(2);
            p.readTransfer();
            p.settle(Peer.ACCEPTED);
            p.sendDetach(Peer.error("amqp:link:stolen", "attached elsewhere"));
            p.expectClose();
        })) {
            try (Scripted.Attached a = attached(server, Role.SENDER, "orders", "/queues/orders")) {
                LinkEvent flow = within("the flow", a.link.nextEventAsync());
                assertEquals(LinkEvent.Type.FLOW, flow.type());
                assertEquals(2, flow.credit().linkCredit());
                Sent sent = a.link.sendNowait(new Message(utf8("x")), WAIT, UNIT);
                LinkEvent answer = within("the outcome", a.link.nextEventAsync());
                assertEquals(LinkEvent.Type.OUTCOME, answer.type());
                assertEquals(sent.deliveryId(), answer.deliveryId());
                assertEquals("accepted", answer.outcome().name());
                assertTrue(answer.settled());
                LinkEvent detached = within("the detach", a.link.nextEventAsync());
                assertEquals(LinkEvent.Type.DETACHED, detached.type());
                assertEquals(new ErrorCondition("amqp:link:stolen", "attached elsewhere"), detached.error());
                assertNull(within("the end of the events", a.link.nextEventAsync()));
            }
            assertEquals(List.of(), server.failures);
        }
    }

    @Test
    void aSessionReportsHowItEnded() throws Exception {
        List<Integer> answered = Collections.synchronizedList(new ArrayList<>());
        try (Peer server = Peer.start(p -> {
            p.handshake();
            p.answerBegin();
            p.sendEnd(Peer.error("amqp:session:window-violation", "too much"));
            // Part 2 section 2.5.4: an end is answered with an end.
            while (true) {
                int code = p.readPerformative().code;
                answered.add(code);
                if (code == Peer.CLOSE) {
                    break;
                }
            }
            p.write(Peer.frame(0, Peer.described(Peer.CLOSE, Peer.NULL)));
        })) {
            try (Connection connection = connected(server); Session session = connection.begin(WAIT, UNIT)) {
                List<SessionEvent> events = new ArrayList<>();
                for (SessionEvent event : session.events()) {
                    events.add(event);
                }
                assertEquals(1, events.size());
                assertEquals(SessionEvent.Type.ENDED, events.get(0).type());
                assertEquals(new ErrorCondition("amqp:session:window-violation", "too much"), events.get(0).error());
                assertEquals(SessionState.ENDED, session.state());
                connection.close(WAIT, UNIT);
            }
            assertEquals(List.of(), server.failures);
            assertEquals(List.of(Peer.END, Peer.CLOSE), answered);
        }
    }

    @Test
    void theSettlingCallsReachThePeerAsTheirDispositions() throws Exception {
        List<List<Object>> seen = Collections.synchronizedList(new ArrayList<>());
        try (Peer server = Peer.start(p -> {
            p.handshake();
            p.answerBegin();
            p.answerAttach(true);
            p.expect(Peer.FLOW);
            for (int n = 0; n < 5; n++) {
                p.sendTransfer(Peer.dataSection(utf8("m-" + n)), false);
            }
            for (int n = 0; n < 4; n++) {
                seen.add(p.expect(Peer.DISPOSITION));
            }
            p.expectClose();
        })) {
            try (Scripted.Attached a = attached(server, Role.RECEIVER, "invoices", "/queues/invoices")) {
                a.link.grantCredit(5, WAIT, UNIT);
                long[] ids = new long[5];
                for (int n = 0; n < 5; n++) {
                    ids[n] = a.link.nextDelivery(WAIT, UNIT).deliveryId();
                }
                a.link.modify(ids[0], true, null, WAIT, UNIT);
                a.link.reject(ids[1], "amqp:decode-error", "not json", WAIT, UNIT);
                a.link.release(ids[2], WAIT, UNIT);
                a.link.settleRange(ids[3], ids[4], Disposition.accepted(), WAIT, UNIT);
                assertEquals(List.of(), a.link.unsettled(), "every delivery settled here");
            }
            assertEquals(List.of(), server.failures);
        }
        // role, first, last, settled, state
        long[][] expected = {
            {Peer.MODIFIED, 0, 0}, {Peer.REJECTED, 1, 1}, {Peer.RELEASED, 2, 2}, {Peer.ACCEPTED, 3, 4},
        };
        for (int i = 0; i < 4; i++) {
            List<Object> d = seen.get(i);
            assertEquals(true, d.get(0), "role: receiver");
            assertEquals(expected[i][1], d.get(1));
            assertEquals(expected[i][2], d.get(2) == null ? d.get(1) : d.get(2));
            assertEquals(true, d.get(3), "settled");
            assertEquals(expected[i][0], ((Peer.Described) d.get(4)).descriptor);
        }
        assertEquals(true, ((Peer.Described) seen.get(0).get(4)).fields.get(0), "delivery-failed");
        Peer.Described error = (Peer.Described) ((Peer.Described) seen.get(1).get(4)).fields.get(0);
        assertEquals(List.of("amqp:decode-error", "not json"), error.fields);
    }

    /** The field {@code i} of a performative, {@code false} where the list left it out. */
    static Object flag(List<Object> fields, int i) {
        return fields.size() > i && fields.get(i) != null ? fields.get(i) : false;
    }

    @Test
    void aDrainAndAStopGoOutAsFlows() throws Exception {
        List<List<Object>> flows = Collections.synchronizedList(new ArrayList<>());
        try (Peer server = Peer.start(p -> {
            p.handshake();
            p.answerBegin();
            p.answerAttach(true);
            for (int n = 0; n < 3; n++) {
                flows.add(p.expect(Peer.FLOW));
            }
            p.expectClose();
        })) {
            try (Scripted.Attached a = attached(server, Role.RECEIVER, "invoices", "/queues/invoices")) {
                a.link.grantCredit(3, WAIT, UNIT);
                a.link.drain(WAIT, UNIT);
                assertTrue(a.link.credit().drain());
                a.link.stop(WAIT, UNIT);
            }
            assertEquals(List.of(), server.failures);
        }
        // link-credit, drain, echo
        List<List<Object>> read = new ArrayList<>();
        for (List<Object> f : flows) {
            read.add(List.of(f.get(6), flag(f, 8), flag(f, 9)));
        }
        assertEquals(List.of(List.of(3L, false, false), List.of(3L, true, false), List.of(0L, false, true)), read);
    }

    @Test
    void detachingEndingAndClosingSayWhy() throws Exception {
        List<List<Object>> seen = Collections.synchronizedList(new ArrayList<>());
        try (Peer server = Peer.start(p -> {
            p.handshake();
            p.answerBegin();
            p.answerAttach(false);
            seen.add(p.expect(Peer.DETACH));
            seen.add(p.expect(Peer.END));
            seen.add(p.expect(Peer.CLOSE));
            p.write(Peer.frame(0, Peer.described(Peer.CLOSE, Peer.NULL)));
        })) {
            Scripted.Attached a = attached(server, Role.SENDER, "orders", "/queues/orders");
            try (Connection connection = a.connection; Session session = a.session; Link link = a.link) {
                link.detach(true, "amqp:link:detach-forced", "moving", WAIT, UNIT);
                session.end("amqp:internal-error", null, WAIT, UNIT);
                connection.close("amqp:connection:forced", "maintenance", WAIT, UNIT);
                // The state keeps the peer's condition, and the peer closed
                // without one; the condition this end closed with is on the
                // wire (below).
                assertEquals("closed", connection.closed(WAIT, UNIT));
                assertEquals(ConnectionState.CLOSED, connection.state());
                assertFalse(connection.isUsable());
            }
            assertEquals(List.of(), server.failures);
        }
        assertEquals(true, seen.get(0).get(1), "closed");
        assertEquals(List.of("amqp:link:detach-forced", "moving"), ((Peer.Described) seen.get(0).get(2)).fields);
        assertEquals("amqp:internal-error", ((Peer.Described) seen.get(1).get(0)).fields.get(0));
        assertEquals(List.of("amqp:connection:forced", "maintenance"), ((Peer.Described) seen.get(2).get(0)).fields);
    }

    @Test
    void closingALinkEndsItsPendingReceiveWithHandleClosed() throws Exception {
        try (Peer server = Peer.start(p -> {
            p.handshake();
            p.answerBegin();
            p.answerAttach(true);
            p.expectClose();
        })) {
            try (Scripted.Attached a = attached(server, Role.RECEIVER, "invoices", "/queues/invoices")) {
                CompletableFuture<Delivery> pending = a.link.nextDeliveryAsync();
                a.link.close();
                AmqpException e = assertThrows(AmqpException.class, () -> within("the end of the receive", pending));
                assertEquals("HandleClosed", e.kind());
                assertEquals("HandleClosed", assertThrows(AmqpException.class, a.link::credit).kind());
            }
            assertEquals(List.of(), server.failures);
        }
    }
}
