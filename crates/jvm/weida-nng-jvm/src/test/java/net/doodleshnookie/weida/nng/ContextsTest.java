package net.doodleshnookie.weida.nng;

import static java.util.concurrent.TimeUnit.SECONDS;
import static net.doodleshnookie.weida.nng.Io.UNIT;
import static net.doodleshnookie.weida.nng.Io.WAIT;
import static net.doodleshnookie.weida.nng.Io.bytes;
import static net.doodleshnookie.weida.nng.Io.text;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import net.doodleshnookie.weida.testing.Waits;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/**
 * {@code nng_ctx} from Java: several transactions over one socket, at once.
 * The claim these tests make is the one that matters to a caller: two calls
 * that each hold their own context overlap, and each reply finds the context
 * that asked for it. The Python package's tests/integration/test_contexts.py
 * and test_sync.py's two transactions on one socket.
 */
@Tag("io")
class ContextsTest {
    @Test
    void twoContextsHaveTwoRequestsOutstandingAtOnce() throws Exception {
        try (Context ctx = new Context(); RepSocket server = new RepSocket(ctx); ReqSocket client = new ReqSocket(ctx)) {
            client.dial(server.listen("tcp://127.0.0.1:0", WAIT, UNIT), WAIT, UNIT);
            ReqContext first = client.context();
            ReqContext second = client.context();
            assertNotEquals(first.id(), second.id());

            // Both requests go out before either is answered, which is the
            // whole point: with one context the second send would wait.
            first.send(bytes("first"), WAIT, UNIT);
            second.send(bytes("second"), WAIT, UNIT);

            // The replier answers them in the order they arrive, on two
            // contexts of its own, so the answers may come back in either order.
            Map<String, ReplyContext> answered = new LinkedHashMap<>();
            for (int i = 0; i < 2; i++) {
                ReplyContext transaction = server.context();
                answered.put(text(transaction.recv(WAIT, UNIT)), transaction);
            }
            for (Map.Entry<String, ReplyContext> entry : answered.entrySet()) {
                entry.getValue().send(bytes("re:" + entry.getKey()), WAIT, UNIT);
            }
            assertEquals("re:first", text(first.recv(WAIT, UNIT)));
            assertEquals("re:second", text(second.recv(WAIT, UNIT)));
        }
    }

    @Test
    void twoThreadsRunTwoTransactionsOnOneSocketAContextEach() throws Exception {
        try (Context ctx = new Context(); RepSocket server = new RepSocket(ctx); ReqSocket client = new ReqSocket(ctx)) {
            client.dial(server.listen("tcp://127.0.0.1:0", WAIT, UNIT), WAIT, UNIT);
            List<String> replies = Collections.synchronizedList(new ArrayList<>());
            List<Thread> threads = new ArrayList<>();
            for (int i = 0; i < 2; i++) {
                threads.add(new Thread(() -> {
                    try (ReplyContext transaction = server.context()) {
                        byte[] body = transaction.recv(WAIT, UNIT);
                        transaction.send(bytes("re:" + text(body)), WAIT, UNIT);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                }));
            }
            for (String question : Arrays.asList("one", "two")) {
                threads.add(new Thread(() -> {
                    try (ReqContext transaction = client.context()) {
                        transaction.send(bytes(question), WAIT, UNIT);
                        replies.add(text(transaction.recv(WAIT, UNIT)));
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                }));
            }
            for (Thread thread : threads) {
                thread.start();
            }
            for (Thread thread : threads) {
                Waits.join("a transaction thread", thread);
            }
            List<String> sorted = new ArrayList<>(replies);
            Collections.sort(sorted);
            assertEquals(Arrays.asList("re:one", "re:two"), sorted);
        }
    }

    @Test
    void aContextThatAnswersOutOfTurnIsRefusedAndItsNeighbourIsNot() throws Exception {
        try (Context ctx = new Context(); RepSocket server = new RepSocket(ctx); ReqSocket client = new ReqSocket(ctx)) {
            client.dial(server.listen("tcp://127.0.0.1:0", WAIT, UNIT), WAIT, UNIT);
            ReplyContext idle = server.context();
            Io.failsWith("ESTATE", idle.sendAsync(bytes("nobody asked")));

            // The refusal was this context's, not the socket's: another
            // context on the same socket still works.
            ReplyContext working = server.context();
            ReqContext asking = client.context();
            asking.send(bytes("ping"), WAIT, UNIT);
            assertEquals("ping", text(working.recv(WAIT, UNIT)));
            working.send(bytes("pong"), WAIT, UNIT);
            assertEquals("pong", text(asking.recv(WAIT, UNIT)));
        }
    }

    @Test
    void aSurveyContextCarriesItsOwnDeadline() throws Exception {
        try (Context ctx = new Context(); SurveyorSocket surveyor = new SurveyorSocket(ctx,
                SocketOptions.builder().surveyTime(2, SECONDS).build());
                RespondentSocket respondent = new RespondentSocket(ctx)) {
            respondent.dial(surveyor.listen("tcp://127.0.0.1:0", WAIT, UNIT), WAIT, UNIT);
            Io.until("the respondent's pipe", () -> surveyor.pipeCount() > 0);

            SurveyContext early = surveyor.context();
            early.send(bytes("early"), WAIT, UNIT);
            assertEquals("early", text(respondent.recv(WAIT, UNIT)));
            respondent.send(bytes("here"), WAIT, UNIT);
            assertEquals("here", text(early.recv(WAIT, UNIT)));

            // A second survey is a second deadline, started now rather than
            // when the first one was sent.
            SurveyContext late = surveyor.context();
            late.send(bytes("late"), WAIT, UNIT);
            assertEquals("late", text(respondent.recv(WAIT, UNIT)));
            Io.fails("ETIMEDOUT", () -> late.recv(WAIT, UNIT));
        }
    }

    @Test
    void aRespondentAnswersOnTheContextThatReceived() throws Exception {
        try (Context ctx = new Context(); SurveyorSocket surveyor = new SurveyorSocket(ctx,
                SocketOptions.builder().surveyTime(2, SECONDS).build());
                RespondentSocket respondent = new RespondentSocket(ctx)) {
            respondent.dial(surveyor.listen("tcp://127.0.0.1:0", WAIT, UNIT), WAIT, UNIT);
            Io.until("the respondent's pipe", () -> surveyor.pipeCount() > 0);

            surveyor.send(bytes("question"), WAIT, UNIT);
            ReplyContext answering = respondent.context();
            assertInstanceOf(ReplyContext.class, answering);
            assertEquals("question", text(answering.recv(WAIT, UNIT)));
            answering.send(bytes("answer"), WAIT, UNIT);
            assertEquals("answer", text(surveyor.recv(WAIT, UNIT)));
        }
    }

    @Test
    void theImplicitContextIsTheOneTheSocketsOwnSendAndRecvUse() throws Exception {
        try (Context ctx = new Context(); RepSocket server = new RepSocket(ctx); ReqSocket client = new ReqSocket(ctx)) {
            client.dial(server.listen("tcp://127.0.0.1:0", WAIT, UNIT), WAIT, UNIT);
            // A request sent on the socket is answered on the replier's
            // implicit context and read back on the requester's.
            client.send(bytes("bare"), WAIT, UNIT);
            ReplyContext replying = server.implicitContext();
            assertEquals("bare", text(replying.recv(WAIT, UNIT)));
            replying.send(bytes("on the implicit context"), WAIT, UNIT);
            assertEquals("on the implicit context", text(client.implicitContext().recv(WAIT, UNIT)));
        }
    }
}
