package net.doodleshnookie.weida.amqp;

import static net.doodleshnookie.weida.amqp.Scripted.utf8;
import static net.doodleshnookie.weida.testing.Waits.UNIT;
import static net.doodleshnookie.weida.testing.Waits.WAIT;
import static net.doodleshnookie.weida.testing.Waits.within;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

import java.util.List;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/**
 * This client against fe2o3-amqp 0.18.4, a foreign peer and not a script
 * (the Python package's tests/integration/test_interop.py, the JavaScript
 * package's test/integration/interop.test.js): a send completed with
 * "accepted" and a receive settled from Java are checked against that peer,
 * because a client checked only against a server written by the same hand
 * is checked against one opinion twice. Where the peer has not been built,
 * these skip with the command that builds it ({@link Fe2o3}).
 */
@Tag("io")
class InteropTest {
    @Test
    void aSendIsAcceptedByAFe2o3Receiver() throws Exception {
        try (Fe2o3 peer = Fe2o3.start("receiver");
                Connection connection = within("the connection", Amqp.connectAsync("127.0.0.1", peer.port));
                Session session = connection.begin(WAIT, UNIT);
                Link sender = session.attach("jvm-sender", Role.SENDER, "q1", WAIT, UNIT)) {
            // A foreign implementation's disposition, as an Outcome.
            Outcome outcome = within("the outcome", sender.sendAsync(utf8("from weida-amqp-jvm")));
            assertEquals("accepted", outcome.name());
            assertFalse(outcome.mayBeRedelivered());
            connection.close(WAIT, UNIT);
            peer.finish();
        }
    }

    @Test
    void aDeliveryFromAFe2o3SenderIsSettledFromJava() throws Exception {
        // The other direction: credit granted from Java, the peer's message
        // arriving with its sections, and accept reaching it as a
        // disposition: the peer's own send returns only once that outcome
        // has landed, so the assertion is the peer's, not ours.
        try (Fe2o3 peer = Fe2o3.start("sender");
                Connection connection = within("the connection", Amqp.connectAsync("127.0.0.1", peer.port));
                Session session = connection.begin(WAIT, UNIT);
                Link receiver = session.attach("jvm-receiver", Role.RECEIVER, "q1", WAIT, UNIT)) {
            receiver.grantCredit(1, WAIT, UNIT);
            Delivery delivery = within("a delivery", receiver.nextDeliveryAsync());
            assertEquals("from fe2o3-amqp", delivery.body());
            receiver.accept(delivery.deliveryId(), WAIT, UNIT);
            connection.close(WAIT, UNIT);
            peer.finish();
        }
    }

    @Test
    void aBlockingPipelinedSendIsSettledByTheSamePeer() throws Exception {
        // Python's third case runs the first on its synchronous surface: here
        // the blocking forms, the delivery handed back at once and its
        // outcome waited for apart.
        try (Fe2o3 peer = Fe2o3.start("receiver");
                Connection connection = Amqp.connect("127.0.0.1", peer.port, WAIT, UNIT);
                Session session = connection.begin(WAIT, UNIT);
                Link sender = session.attach("jvm-sender", Role.SENDER, "q1", WAIT, UNIT)) {
            Sent sent = sender.sendNowait(new Message(utf8("from weida-amqp-jvm")), WAIT, UNIT);
            assertEquals("accepted", sender.settled(sent.deliveryId(), WAIT, UNIT).name());
            assertEquals(List.of(), sender.unsettled());
            connection.close(WAIT, UNIT);
            peer.finish();
        }
    }
}
