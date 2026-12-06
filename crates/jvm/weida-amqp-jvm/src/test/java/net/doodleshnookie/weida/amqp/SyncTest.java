package net.doodleshnookie.weida.amqp;

import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static net.doodleshnookie.weida.amqp.Scripted.attached;
import static net.doodleshnookie.weida.amqp.Scripted.text;
import static net.doodleshnookie.weida.amqp.Scripted.utf8;
import static net.doodleshnookie.weida.testing.Waits.UNIT;
import static net.doodleshnookie.weida.testing.Waits.WAIT;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicReference;
import net.doodleshnookie.weida.testing.Waits;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/**
 * The blocking forms, which a thread with no event loop uses (the Python
 * package's tests/integration/test_sync.py): an interrupt ends a wait and
 * loses nothing, a timeout loses nothing, and a link is shared between
 * threads.
 */
@Tag("io")
class SyncTest {
    @Test
    void anInterruptEndsABlockingReceiveAndTheDeliveryGoesToTheNextOne() throws Exception {
        CountDownLatch interrupted = new CountDownLatch(1);
        try (Peer server = Peer.start(p -> {
            p.handshake();
            p.answerBegin();
            p.answerAttach(true);
            p.expect(Peer.FLOW);
            interrupted.await();
            p.sendTransfer(Peer.dataSection(utf8("not lost")), true);
            p.expectClose();
        })) {
            try (Scripted.Attached a = attached(server, Role.RECEIVER, "invoices", "/queues/invoices")) {
                a.link.grantCredit(1, WAIT, UNIT);
                AtomicReference<Throwable> ended = new AtomicReference<>();
                Thread receiver = new Thread(() -> {
                    try {
                        a.link.nextDelivery(WAIT, UNIT);
                    } catch (Throwable e) {
                        ended.set(e);
                    }
                }, "blocked-receiver");
                receiver.start();
                receiver.interrupt();
                Waits.join("the interrupted receiver", receiver);
                assertTrue(ended.get() instanceof InterruptedException, String.valueOf(ended.get()));
                interrupted.countDown();
                assertEquals("not lost", text(a.link.nextDelivery(WAIT, UNIT).body()));
            }
            assertEquals(List.of(), server.failures);
        }
    }

    @Test
    void aSettledWaitThatTimesOutLosesNothing() throws Exception {
        CountDownLatch timedOut = new CountDownLatch(1);
        try (Peer server = Peer.start(p -> {
            p.handshake();
            p.answerBegin();
            p.answerAttach(false);
            p.grantCredit(1);
            p.readTransfer();
            timedOut.await();
            p.settle(Peer.ACCEPTED);
            p.expectClose();
        })) {
            try (Scripted.Attached a = attached(server, Role.SENDER, "orders", "/queues/orders")) {
                Sent sent = a.link.sendNowait(new Message(utf8("x")), WAIT, UNIT);
                AmqpException e = assertThrows(AmqpException.class,
                        () -> a.link.settled(sent.deliveryId(), 100, MILLISECONDS));
                assertEquals("Timeout", e.kind());
                timedOut.countDown();
                assertEquals("accepted", a.link.settled(sent.deliveryId(), WAIT, UNIT).name());
            }
            assertEquals(List.of(), server.failures);
        }
    }

    @Test
    void aLinkIsReadFromOneThreadWhileAnotherWaitsOnIt() throws Exception {
        CountDownLatch read = new CountDownLatch(1);
        try (Peer server = Peer.start(p -> {
            p.handshake();
            p.answerBegin();
            p.answerAttach(true);
            p.expect(Peer.FLOW);
            read.await();
            p.sendTransfer(Peer.dataSection(utf8("for the other thread")), true);
            p.expectClose();
        })) {
            try (Scripted.Attached a = attached(server, Role.RECEIVER, "invoices", "/queues/invoices")) {
                a.link.grantCredit(1, WAIT, UNIT);
                CompletableFuture<String> received = new CompletableFuture<>();
                Thread receiver = new Thread(() -> {
                    try {
                        received.complete(text(a.link.nextDelivery(WAIT, UNIT).body()));
                    } catch (Throwable e) {
                        received.completeExceptionally(e);
                    }
                }, "receiver");
                receiver.start();
                // A pending receive does not hold the reads up.
                assertEquals(1, a.link.credit().linkCredit());
                assertEquals(LinkState.ATTACHED, a.link.state());
                read.countDown();
                assertEquals("for the other thread", Waits.within("the other thread's delivery", received));
                Waits.join("the receiver", receiver);
            }
            assertEquals(List.of(), server.failures);
        }
    }
}
