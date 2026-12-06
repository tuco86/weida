package net.doodleshnookie.weida.zmq;

import static net.doodleshnookie.weida.testing.Waits.UNIT;
import static net.doodleshnookie.weida.testing.Waits.WAIT;
import static net.doodleshnookie.weida.zmq.Messages.assertMessage;
import static net.doodleshnookie.weida.zmq.Messages.bytes;
import static net.doodleshnookie.weida.zmq.Messages.failure;
import static net.doodleshnookie.weida.zmq.Messages.message;
import static net.doodleshnookie.weida.zmq.Messages.parked;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.concurrent.CompletableFuture;
import net.doodleshnookie.weida.testing.Waits;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/**
 * {@code split}: a sending and a receiving half onto the same connections,
 * each with a lock of its own. The Python package's
 * tests/integration/test_split.py and the JavaScript package's
 * split.test.js.
 */
@Tag("io")
class SplitTest {
    @Test
    void aDealerSendsWhileItsReceiveIsParked() throws Exception {
        try (Context context = new Context(); RouterSocket server = new RouterSocket(context);
                DealerSocket client = new DealerSocket(context)) {
            server.bind("inproc://split-dealer", WAIT, UNIT);
            client.connect("inproc://split-dealer", WAIT, UNIT);
            try (Halves<DealerSend, DealerRecv> halves = client.split()) {
                CompletableFuture<Multipart> waiting = halves.receiving().recvAsync();
                parked(waiting);
                halves.sending().send(message("ask"), WAIT, UNIT);
                Multipart asked = server.recv(WAIT, UNIT);
                assertEquals("ask", Messages.text(asked.frame(1)));
                server.send(new Multipart(asked.frame(0), bytes("answer")), WAIT, UNIT);
                assertMessage(Waits.within("the parked receive", waiting), "answer");
            }
        }
    }

    @Test
    void pairHalvesCrossAtOnce() throws Exception {
        try (Context context = new Context(); PairSocket left = new PairSocket(context);
                PairSocket right = new PairSocket(context)) {
            left.bind("inproc://split-pair", WAIT, UNIT);
            right.connect("inproc://split-pair", WAIT, UNIT);
            try (Halves<PairSend, PairRecv> l = left.split(); Halves<PairSend, PairRecv> r = right.split()) {
                CompletableFuture<Multipart> atLeft = l.receiving().recvAsync();
                CompletableFuture<Multipart> atRight = r.receiving().recvAsync();
                CompletableFuture<Void> toRight = l.sending().sendAsync(message("to-right"));
                CompletableFuture<Void> toLeft = r.sending().sendAsync(message("to-left"));
                Waits.within("both sends", CompletableFuture.allOf(toRight, toLeft));
                assertMessage(Waits.within("the right", atRight), "to-right");
                assertMessage(Waits.within("the left", atLeft), "to-left");
            }
        }
    }

    @Test
    void anXpubPublishesWhileSubscriptionsArrive() throws Exception {
        try (Context context = new Context(); XPubSocket publisher = new XPubSocket(context);
                SubSocket subscriber = new SubSocket(context)) {
            String bound = publisher.bind("inproc://split-xpub", WAIT, UNIT);
            subscriber.subscribe(bytes("topic"), WAIT, UNIT);
            subscriber.connect(bound, WAIT, UNIT);
            try (Halves<XPubPublish, XPubRecv> halves = publisher.split()) {
                assertMessage(halves.receiving().recv(WAIT, UNIT), "\u0001topic");
                assertEquals(1, halves.sending().send(message("topic", "body"), WAIT, UNIT).delivered());
                assertEquals(1, halves.sending().subscriberCount(WAIT, UNIT));
                assertTrue(halves.sending().anybodyWants(bytes("topic/x"), WAIT, UNIT));
                assertFalse(halves.sending().anybodyWants(bytes("other"), WAIT, UNIT));
                assertMessage(subscriber.recv(WAIT, UNIT), "topic", "body");
            }
        }
    }

    @Test
    void aSplitRetiresTheSocketAndCannotBeRepeated() throws Exception {
        try (Context context = new Context(); RouterSocket peer = new RouterSocket(context);
                DealerSocket socket = new DealerSocket(context)) {
            socket.connect(peer.bind("inproc://split-retired", WAIT, UNIT), WAIT, UNIT);
            CompletableFuture<Multipart> waiting = socket.recvAsync();
            parked(waiting);
            try (Halves<DealerSend, DealerRecv> halves = socket.split()) {
                // A receive waiting on the old object ended with the handle.
                failure("Closed", () -> Waits.within("the parked receive", waiting));
                ZmqException e = failure("ENOTSOCK", () -> socket.send(message("through the old object"), WAIT, UNIT));
                assertTrue(e.getMessage().contains("split"), e.getMessage());
                failure("ENOTSOCK", socket::split);
                failure("ENOTSOCK", () -> socket.connect("inproc://elsewhere", WAIT, UNIT));
                // The halves still work: retirement is about the old object only.
                halves.sending().send(message("through the half"), WAIT, UNIT);
                Multipart received = peer.recv(WAIT, UNIT);
                assertEquals("through the half", Messages.text(received.frame(1)));
            }
        }
    }

    @Test
    void aSplitWaitsForASendInFlightToEnd() throws Exception {
        try (Context context = new Context(); PairSocket source = new PairSocket(context);
                PairSocket sink = new PairSocket(context)) {
            source.bind("inproc://split-after-send", WAIT, UNIT);
            CompletableFuture<Void> sending = source.sendAsync(message("first")); // no peer yet: it waits
            parked(sending);
            CompletableFuture<Halves<PairSend, PairRecv>> splitting = source.splitAsync();
            parked(splitting);
            sink.connect("inproc://split-after-send", WAIT, UNIT);
            Waits.within("the send", sending);
            try (Halves<PairSend, PairRecv> halves = Waits.within("the split", splitting)) {
                assertMessage(sink.recv(WAIT, UNIT), "first");
                halves.sending().send(message("second"), WAIT, UNIT);
                assertMessage(sink.recv(WAIT, UNIT), "second");
            }
        }
    }

    @Test
    void aClosedHalfIsClosed() throws Exception {
        try (Context context = new Context(); PairSocket peer = new PairSocket(context);
                PairSocket socket = new PairSocket(context)) {
            socket.connect(peer.bind("inproc://split-closed", WAIT, UNIT), WAIT, UNIT);
            Halves<PairSend, PairRecv> halves = socket.split();
            CompletableFuture<Multipart> waiting = halves.receiving().recvAsync();
            parked(waiting);
            halves.close();
            failure("Closed", () -> Waits.within("the parked receive", waiting));
            failure("Closed", halves.receiving()::recvNowait);
            failure("Closed", () -> halves.sending().sendNowait(message("x")));
        }
    }
}
