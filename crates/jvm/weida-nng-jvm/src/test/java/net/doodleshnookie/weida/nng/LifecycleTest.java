package net.doodleshnookie.weida.nng;

import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static net.doodleshnookie.weida.nng.Io.UNIT;
import static net.doodleshnookie.weida.nng.Io.WAIT;
import static net.doodleshnookie.weida.nng.Io.bytes;
import static net.doodleshnookie.weida.nng.Io.text;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.function.Function;
import java.util.function.ToLongFunction;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/**
 * How things end: a context's shutdown and the sockets it reports, a handle
 * closed under a wait, the objects that outlive the one they were made from,
 * the protocol names and the counters. The Python package's
 * tests/integration/test_lifecycle.py.
 */
@Tag("io")
class LifecycleTest {
    @Test
    void aShutdownReportsTheSocketsStillOpenAndRefusesNewOnes() throws Exception {
        Context ctx = Context.builder().closeBudget(50, MILLISECONDS).build();
        try (PullSocket held = new PullSocket(ctx)) {
            assertEquals(1, ctx.socketCount());
            assertFalse(ctx.isClosed());

            assertEquals(1, ctx.shutdown(WAIT, UNIT), "the open socket outlived the budget");
            assertTrue(ctx.isClosed());
            assertEquals(1, ctx.shutdown(WAIT, UNIT), "a second shutdown is the same answer");
            assertEquals(1, (long) Io.await("a third, asynchronous", ctx.shutdownAsync()));
            Io.fails("ECLOSED", () -> new PushSocket(ctx));
            assertEquals("pull", held.protocol(), "the socket made before is still an object");
            assertTrue(ctx.toString().startsWith("Context(closed"), ctx.toString());
            ctx.close();
        }
    }

    @Test
    void aShutdownWithEverySocketClosedReportsNone() throws Exception {
        Context ctx = new Context();
        new PullSocket(ctx).close();
        assertEquals(0, ctx.socketCount());
        assertEquals(0, ctx.shutdown(WAIT, UNIT));
    }

    @Test
    void aContextClosedFirstDoesNotEndTheSocketsMadeFromIt() throws Exception {
        Context ctx = new Context();
        try (RepSocket server = new RepSocket(ctx); ReqSocket client = new ReqSocket(ctx)) {
            client.dial(server.listen("tcp://127.0.0.1:0", WAIT, UNIT), WAIT, UNIT);
            ctx.close();
            client.send(bytes("still here"), WAIT, UNIT);
            assertEquals("still here", text(server.recv(WAIT, UNIT)));
        }
    }

    @Test
    void aClosedContextHasNoShutdownLeft() {
        Context ctx = new Context();
        ctx.close();
        Io.failsWith("Closed", ctx.shutdownAsync());
        Io.fails("Closed", ctx::socketCount);
    }

    @Test
    void aSocketClosedByItsCloseSocketSaysSoOnEveryCallThatWaits() {
        try (Context ctx = new Context(); Pair0Socket socket = new Pair0Socket(ctx)) {
            socket.closeSocket();
            Io.failsWith("ECLOSED", socket.recvAsync());
            Io.failsWith("ECLOSED", socket.sendAsync(bytes("to nobody")));
        }
    }

    @Test
    void aClosedHandleIsClosedAndNotUndefined() {
        try (Context ctx = new Context()) {
            PullSocket socket = new PullSocket(ctx);
            socket.close();
            Io.fails("Closed", socket::pipeCount);
            Io.failsWith("Closed", socket.recvAsync());
            Io.fails("Closed", () -> socket.recv(WAIT, UNIT));
            socket.close();
        }
    }

    @Test
    void aCloseEndsAPendingReceiveWithClosed() throws Exception {
        try (Context ctx = new Context()) {
            PullSocket socket = new PullSocket(ctx);
            CompletableFuture<byte[]> receiving = socket.recvAsync();
            // Closed before or while the receive waits, it ends the same way;
            // the pause is for the second, which is the case worth the test.
            Thread.sleep(200);
            socket.close();
            Io.failsWith("Closed", receiving);
        }
    }

    @Test
    void theProtocolNames() throws Exception {
        Map<Class<? extends NngSocket>, String> names = new LinkedHashMap<>();
        names.put(ReqSocket.class, "req");
        names.put(RepSocket.class, "rep");
        names.put(PushSocket.class, "push");
        names.put(PullSocket.class, "pull");
        names.put(PubSocket.class, "pub");
        names.put(SubSocket.class, "sub");
        names.put(Pair0Socket.class, "pair0");
        names.put(Pair1Socket.class, "pair1");
        names.put(SurveyorSocket.class, "surveyor");
        names.put(RespondentSocket.class, "respondent");
        names.put(BusSocket.class, "bus");
        try (Context ctx = new Context()) {
            for (Map.Entry<Class<? extends NngSocket>, String> entry : names.entrySet()) {
                try (NngSocket socket = entry.getKey().getConstructor(Context.class).newInstance(ctx)) {
                    assertEquals(entry.getValue(), socket.protocol(), entry.getKey().getSimpleName());
                    assertEquals(0, socket.pipeCount());
                    assertEquals(entry.getKey().getSimpleName() + "(" + entry.getValue() + ", pipes=0)",
                            socket.toString());
                }
            }
        }
    }

    @Test
    void aContextObjectIsNamedAndCounted() {
        try (Context ctx = new Context(); ReqSocket client = new ReqSocket(ctx); RepSocket rep = new RepSocket(ctx);
                SurveyorSocket surveyor = new SurveyorSocket(ctx); RespondentSocket respondent = new RespondentSocket(ctx)) {
            ReqContext first = client.context();
            ReqContext second = client.context();
            assertNotEquals(first.id(), second.id());
            assertInstanceOf(ReplyContext.class, rep.context());
            assertInstanceOf(SurveyContext.class, surveyor.context());
            assertInstanceOf(ReplyContext.class, respondent.context());
            assertEquals("ReqContext(id=" + second.id() + ")", second.toString());
            first.close();
            Io.fails("Closed", first::id);
            assertEquals("ReqContext(closed)", first.toString());
        }
    }

    @Test
    void theCountersTheLibraryKeepsAreGettersAndStartAtZero() {
        try (Context ctx = new Context()) {
            Map<Function<Context, NngSocket>, ToLongFunction<NngSocket>> counters = new LinkedHashMap<>();
            counters.put(RepSocket::new, s -> ((RepSocket) s).dropped());
            counters.put(RespondentSocket::new, s -> ((RespondentSocket) s).dropped());
            counters.put(SurveyorSocket::new, s -> ((SurveyorSocket) s).discardedLate());
            counters.put(Pair1Socket::new, s -> ((Pair1Socket) s).droppedOverTtl());
            counters.put(SubSocket::new, s -> ((SubSocket) s).discarded());
            for (Map.Entry<Function<Context, NngSocket>, ToLongFunction<NngSocket>> counter : counters.entrySet()) {
                try (NngSocket socket = counter.getKey().apply(ctx)) {
                    assertEquals(0, counter.getValue().applyAsLong(socket), socket.toString());
                }
            }
        }
    }

    @Test
    void theReadingsOfTheProtocolsAreTheOptionsInForce() {
        SocketOptions options = SocketOptions.builder().resendTime(7, SECONDS).surveyTime(500, MILLISECONDS).maxTtl(4)
                .build();
        try (Context ctx = new Context(); ReqSocket req = new ReqSocket(ctx, options);
                SurveyorSocket surveyor = new SurveyorSocket(ctx, options); Pair1Socket pair = new Pair1Socket(ctx, options);
                ReqSocket plain = new ReqSocket(ctx)) {
            assertEquals(7000, req.resendTimeMillis());
            assertEquals(500, surveyor.surveyTimeMillis());
            assertEquals(4, pair.maxTtl());
            assertEquals(Nng.DEFAULT_RESEND_TIME_MS, plain.resendTimeMillis());
        }
    }

    @Test
    void aCancelledReceiveOnAContextLeavesItUsable() throws Exception {
        try (Context ctx = new Context(); RepSocket server = new RepSocket(ctx); ReqSocket client = new ReqSocket(ctx)) {
            client.dial(server.listen("tcp://127.0.0.1:0", WAIT, UNIT), WAIT, UNIT);
            ReplyContext receiving = server.context();
            CompletableFuture<byte[]> waiting = receiving.recvAsync();
            Thread.sleep(50);
            assertTrue(waiting.cancel(false));
            assertThrows(CancellationException.class, waiting::join);

            ReqContext asking = client.context();
            asking.send(bytes("after the cancel"), WAIT, UNIT);
            assertEquals("after the cancel", text(receiving.recv(WAIT, UNIT)));
            receiving.send(bytes("answered"), WAIT, UNIT);
            assertEquals("answered", text(asking.recv(WAIT, UNIT)));
        }
    }
}
