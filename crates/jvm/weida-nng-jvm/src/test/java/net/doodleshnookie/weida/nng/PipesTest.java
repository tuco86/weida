package net.doodleshnookie.weida.nng;

import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static net.doodleshnookie.weida.nng.Io.UNIT;
import static net.doodleshnookie.weida.nng.Io.WAIT;
import static net.doodleshnookie.weida.nng.Io.bytes;
import static net.doodleshnookie.weida.nng.Io.text;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.sun.security.auth.module.UnixSystem;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import net.doodleshnookie.weida.testing.Waits;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/**
 * Pipes: what a socket knows of its connections, and the pipe-event stream
 * that lets an application accept or reject one before it becomes a pipe.
 * The stream is the library's PipeCallback with its answer given by the
 * application (docs/c/nng.md, "The pipe-event queue"): an ADD_PRE event is a
 * question, and whoever iterates the stream answers it while the dial or
 * listen that needs the answer is awaited, both descriptors on the one
 * waiter thread. The Python package's tests/integration/test_pipes.py.
 */
@Tag("io")
class PipesTest {
    /** {@code first} listening and {@code second} dialling, and the pipe on each. */
    static String connected(NngSocket first, NngSocket second, String url) throws Exception {
        String bound = first.listen(url, WAIT, UNIT);
        second.dial(bound, WAIT, UNIT);
        Io.until("both pipes", () -> first.pipeCount() > 0 && second.pipeCount() > 0);
        return bound;
    }

    @Test
    void aPipeSaysWhoItIsAndWhereItGoes() throws Exception {
        try (Context ctx = new Context(); RepSocket server = new RepSocket(ctx); ReqSocket client = new ReqSocket(ctx)) {
            String url = connected(server, client, "tcp://127.0.0.1:0");
            PipeInfo dialled = client.pipes().get(0);
            PipeInfo accepted = server.pipes().get(0);
            assertEquals("dial", dialled.role());
            assertEquals("listen", accepted.role());
            assertEquals("rep", dialled.peer());
            assertEquals("req", accepted.peer());
            assertEquals(url, dialled.url());
            assertNotNull(dialled.remoteAddr());
            assertNotNull(accepted.remoteAddr());
            assertNotEquals(0, dialled.id());
            assertNotEquals(0, accepted.id());
            // A TCP pipe has no kernel credentials and no TLS.
            for (PipeInfo pipe : Arrays.asList(dialled, accepted)) {
                assertEquals(OptionalLong.empty(), pipe.uid());
                assertEquals(OptionalLong.empty(), pipe.gid());
                assertEquals(OptionalLong.empty(), pipe.pid());
                assertEquals(Optional.empty(), pipe.tlsVerified());
                assertTrue(pipe.tlsAltNames().isEmpty());
            }
            assertThrows(UnsupportedOperationException.class, () -> client.pipes().clear());
        }
    }

    @Test
    void anIpcPipeCarriesThePeerCredentialsTheKernelReported() throws Exception {
        String path = Files.createTempDirectory("weida-nng-").resolve("credentials.sock").toString();
        try (Context ctx = new Context(); PullSocket server = new PullSocket(ctx); PushSocket client = new PushSocket(ctx)) {
            connected(server, client, "ipc://" + path);
            PipeInfo accepted = server.pipes().get(0);
            UnixSystem me = new UnixSystem();
            assertEquals(OptionalLong.of(me.getUid()), accepted.uid());
            assertEquals(OptionalLong.of(me.getGid()), accepted.gid());
            // The process id is an observation, never what to authorize on,
            // but on Linux it is this process.
            if (System.getProperty("os.name").equals("Linux")) {
                assertEquals(OptionalLong.of(ProcessHandle.current().pid()), accepted.pid());
            }
        }
    }

    @Test
    void thePipesOfASocketAreASnapshotInIdOrder() throws Exception {
        try (Context ctx = new Context(); BusSocket hub = new BusSocket(ctx)) {
            String url = hub.listen("tcp://127.0.0.1:0", WAIT, UNIT);
            List<BusSocket> spokes = new ArrayList<>();
            for (int i = 0; i < 3; i++) {
                BusSocket spoke = new BusSocket(ctx);
                spokes.add(spoke);
                spoke.dial(url, WAIT, UNIT);
            }
            Io.until("three pipes", () -> hub.pipeCount() >= 3);
            List<PipeInfo> pipes = hub.pipes();
            assertEquals(3, pipes.size());
            List<Long> ids = new ArrayList<>();
            for (PipeInfo pipe : pipes) {
                ids.add(pipe.id());
            }
            List<Long> sorted = new ArrayList<>(ids);
            Collections.sort(sorted);
            assertEquals(sorted, ids);
            hub.closeSocket();
            assertTrue(hub.pipes().isEmpty());
            for (BusSocket spoke : spokes) {
                spoke.close();
            }
        }
    }

    @Test
    void anAddPreQuestionIsAnsweredAndThePipeIsToldOfAfterwards() throws Exception {
        try (Context ctx = new Context(); PullSocket server = new PullSocket(ctx); PushSocket client = new PushSocket(ctx)) {
            PipeEvents events = server.pipeEvents();
            String url = server.listen("tcp://127.0.0.1:0", WAIT, UNIT);

            List<String> seen = Collections.synchronizedList(new ArrayList<>());
            Thread watching = new Thread(() -> {
                for (PipeEvent event : events) {
                    seen.add(event.kind() + " " + event.pipe().role() + " " + event.pipe().peer());
                    if (event.kind() == PipeEvent.Kind.ADD_PRE) {
                        event.accept();
                    }
                }
            });
            watching.start();
            client.dial(url, WAIT, UNIT);
            client.send(bytes("admitted"), WAIT, UNIT);
            assertEquals("admitted", text(server.recv(WAIT, UNIT)));
            client.closeSocket();
            Io.until("the pipe's removal", () -> seen.size() >= 3);

            assertEquals(Arrays.asList("ADD_PRE listen push", "ADD_POST listen push", "REM_POST listen push"),
                    new ArrayList<>(seen));
            events.close();
            Waits.join("the watching thread to end with the stream", watching);
        }
    }

    @Test
    void aRejectedPipeNeverBecomesOneAndTheDialSaysWhy() throws Exception {
        try (Context ctx = new Context(); PushSocket gated = new PushSocket(ctx); PullSocket server = new PullSocket(ctx)) {
            String url = server.listen("tcp://127.0.0.1:0", WAIT, UNIT);
            PipeEvents events = gated.pipeEvents();
            // The stream is served while the dial is awaited: both
            // descriptors are on the waiter thread at once.
            CompletableFuture<PipeEvent> question = events.nextEventAsync();
            CompletableFuture<String> dialling = gated.dialAsync(url);
            PipeEvent event = Io.await("the question", question);
            assertEquals(PipeEvent.Kind.ADD_PRE, event.kind());
            event.reject("this peer is not on the list");
            NngException refused = Io.failsWith("EPEERAUTH", dialling);
            assertTrue(refused.getMessage().contains("this peer is not on the list"), refused.getMessage());
            assertEquals(0, gated.pipeCount());
            events.close();
        }
    }

    @Test
    void aQuestionNobodyAnswersRejectsThePipeWhenItsBoundRunsOut() throws Exception {
        try (Context ctx = new Context(); PushSocket gated = new PushSocket(ctx); PullSocket server = new PullSocket(ctx)) {
            String url = server.listen("tcp://127.0.0.1:0", WAIT, UNIT);
            PipeEvents events = gated.pipeEvents(100, MILLISECONDS);
            Io.fails("EPEERAUTH", () -> gated.dial(url, WAIT, UNIT));
            assertEquals(0, gated.pipeCount());
            assertEquals(0, events.dropped());
        }
    }

    @Test
    void anEventAnswersOnce() throws Exception {
        try (Context ctx = new Context(); PullSocket server = new PullSocket(ctx); PushSocket client = new PushSocket(ctx)) {
            PipeEvents events = server.pipeEvents();
            String url = server.listen("tcp://127.0.0.1:0", WAIT, UNIT);
            CompletableFuture<String> dialling = client.dialAsync(url);
            PipeEvent event = events.nextEvent(WAIT, UNIT);
            assertEquals(PipeEvent.Kind.ADD_PRE, event.kind());
            assertFalse(event.answered());
            event.accept();
            assertTrue(event.answered());
            Io.fails("Closed", event::accept);
            Io.fails("Closed", () -> event.reject("too late"));
            Io.await("the dial", dialling);
            PipeEvent told = events.nextEvent(WAIT, UNIT);
            assertEquals(PipeEvent.Kind.ADD_POST, told.kind());
            assertTrue(told.answered());
            Io.fails("Closed", told::accept);
            events.close();
        }
    }

    @Test
    void aSocketHasOneGateUntilItIsClosed() throws Exception {
        try (Context ctx = new Context(); PullSocket socket = new PullSocket(ctx)) {
            PipeEvents events = socket.pipeEvents();
            Io.fails("ESTATE", socket::pipeEvents);
            events.close();
            PipeEvents again = socket.pipeEvents();
            again.close();
            again.close();
        }
    }

    @Test
    void aCancelledWaitForAnEventLosesNothing() throws Exception {
        try (Context ctx = new Context(); PullSocket server = new PullSocket(ctx); PushSocket client = new PushSocket(ctx)) {
            PipeEvents events = server.pipeEvents();
            String url = server.listen("tcp://127.0.0.1:0", WAIT, UNIT);

            CompletableFuture<PipeEvent> waiting = events.nextEventAsync();
            Thread.sleep(50);
            assertTrue(waiting.cancel(false));
            assertThrows(CancellationException.class, waiting::join);

            CompletableFuture<String> dialling = client.dialAsync(url);
            PipeEvent event = events.nextEvent(WAIT, UNIT);
            assertEquals(PipeEvent.Kind.ADD_PRE, event.kind());
            event.accept();
            Io.await("the dial", dialling);
            events.close();
        }
    }

    @Test
    void aBlockingWaitWithADeadlineTimesOutAndKeepsTheQueue() throws Exception {
        try (Context ctx = new Context(); PullSocket server = new PullSocket(ctx); PushSocket client = new PushSocket(ctx)) {
            PipeEvents events = server.pipeEvents();
            Io.fails("ETIMEDOUT", () -> events.nextEvent(50, MILLISECONDS));
            String url = server.listen("tcp://127.0.0.1:0", WAIT, UNIT);
            CompletableFuture<String> dialling = client.dialAsync(url);
            PipeEvent event = events.nextEvent(WAIT, UNIT);
            assertEquals(PipeEvent.Kind.ADD_PRE, event.kind());
            event.accept();
            Io.await("the dial", dialling);
            events.close();
        }
    }

    @Test
    void theBlockingStreamIsAnIteratorOnAThreadOfItsOwn() throws Exception {
        try (Context ctx = new Context(); PullSocket server = new PullSocket(ctx); PushSocket client = new PushSocket(ctx)) {
            PipeEvents events = server.pipeEvents();
            String url = server.listen("tcp://127.0.0.1:0", WAIT, UNIT);
            List<PipeEvent.Kind> seen = Collections.synchronizedList(new ArrayList<>());
            CountDownLatch removed = new CountDownLatch(1);
            Thread gate = new Thread(() -> {
                for (PipeEvent event : events) {
                    seen.add(event.kind());
                    if (event.kind() == PipeEvent.Kind.ADD_PRE) {
                        event.accept();
                    }
                    if (event.kind() == PipeEvent.Kind.REM_POST) {
                        removed.countDown();
                    }
                }
            });
            gate.start();
            // A blocking dial on this thread, answered by the gate thread.
            client.dial(url, WAIT, UNIT);
            client.closeSocket();
            Io.until("the pipe's removal to be told", () -> removed.getCount() == 0);
            events.close();
            Waits.join("the gate thread to end with the stream", gate);
            assertEquals(Arrays.asList(PipeEvent.Kind.ADD_PRE, PipeEvent.Kind.ADD_POST),
                    new ArrayList<>(seen).subList(0, 2));
        }
    }

    @Test
    void closingTheStreamEndsAWaitingIterationAndAWaitingNextEvent() throws Exception {
        try (Context ctx = new Context(); PullSocket server = new PullSocket(ctx); PushSocket client = new PushSocket(ctx)) {
            PipeEvents events = server.pipeEvents();
            List<PipeEvent> seen = Collections.synchronizedList(new ArrayList<>());
            Thread watching = new Thread(() -> {
                for (PipeEvent event : events) {
                    seen.add(event);
                }
            });
            watching.start();
            CompletableFuture<PipeEvent> waiting = events.nextEventAsync();
            Thread.sleep(50);
            events.close();
            Waits.join("the iteration to end with the stream", watching);
            Io.failsWith("Closed", waiting);
            assertTrue(seen.isEmpty());
            // With the gate removed, a connection is admitted without a question.
            client.dial(server.listen("tcp://127.0.0.1:0", WAIT, UNIT), WAIT, UNIT);
        }
    }

    @Test
    void aClosedSocketClosesItsStreamFirst() throws Exception {
        try (Context ctx = new Context()) {
            PullSocket socket = new PullSocket(ctx);
            PipeEvents events = socket.pipeEvents();
            CompletableFuture<PipeEvent> waiting = events.nextEventAsync();
            socket.close();
            Io.failsWith("Closed", waiting);
            Io.fails("Closed", events::dropped);
        }
    }
}
