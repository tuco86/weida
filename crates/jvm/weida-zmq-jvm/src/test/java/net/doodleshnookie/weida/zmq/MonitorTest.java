package net.doodleshnookie.weida.zmq;

import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static net.doodleshnookie.weida.testing.Waits.UNIT;
import static net.doodleshnookie.weida.testing.Waits.WAIT;
import static net.doodleshnookie.weida.zmq.Messages.assertMessage;
import static net.doodleshnookie.weida.zmq.Messages.bytes;
import static net.doodleshnookie.weida.zmq.Messages.failure;
import static net.doodleshnookie.weida.zmq.Messages.message;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import net.doodleshnookie.weida.testing.Waits;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/**
 * The monitor and the devices: two renderings of one event stream (typed
 * events and libzmq's two-frame {@code inproc://} PAIR form) and the devices
 * over the socket types the patterns use. The Python package's
 * tests/integration/test_monitor.py and the JavaScript package's
 * monitor.test.js.
 */
@Tag("io")
class MonitorTest {
    @Test
    void theMonitorHandsOutTypedEvents() throws Exception {
        try (Context context = Context.builder().workerThreads(2).build(); PullSocket server = new PullSocket(context);
                PushSocket client = new PushSocket(context); Monitor events = server.monitor(WAIT, UNIT)) {
            client.connect(server.bind("tcp://127.0.0.1:0", WAIT, UNIT), WAIT, UNIT);
            client.send(message("hello"), WAIT, UNIT);
            assertMessage(server.recv(WAIT, UNIT), "hello");
            List<String> seen = new ArrayList<>();
            while (!(seen.contains("ACCEPTED") && seen.contains("HANDSHAKE_SUCCEEDED"))) {
                MonitorEvent event = events.recv(WAIT, UNIT);
                assertFalse(event.endpoint().isEmpty(), event.toString());
                seen.add(event.name());
            }
            assertTrue(seen.contains("LISTENING"), seen.toString());
        }
    }

    @Test
    void theStreamEndsWhenItsSocketIsGone() throws Exception {
        try (Context context = Context.builder().workerThreads(2).build()) {
            PullSocket socket = new PullSocket(context);
            Monitor events = socket.monitor(WAIT, UNIT);
            socket.bind("inproc://monitor-end", WAIT, UNIT);
            // Closing the socket ends the stream: null, not a failure.
            socket.close();
            List<String> collected = new ArrayList<>();
            for (MonitorEvent event = events.recv(WAIT, UNIT); event != null; event = events.recv(WAIT, UNIT)) {
                collected.add(event.name());
            }
            assertTrue(collected.contains("LISTENING"), collected.toString());
            assertNull(events.recv(WAIT, UNIT));
            assertNull(events.recvNowait());
            events.close();
        }
    }

    @Test
    void aSecondReceiverOfTheSameStreamSeesWhatFollows() throws Exception {
        try (Context context = new Context(); PullSocket socket = new PullSocket(context);
                Monitor events = socket.monitor(WAIT, UNIT); Monitor again = events.resubscribe()) {
            failure("EAGAIN", events::recvNowait);
            socket.bind("inproc://monitor-twice", WAIT, UNIT);
            assertEquals("LISTENING", events.recv(WAIT, UNIT).name());
            assertEquals("LISTENING", again.recv(WAIT, UNIT).name());
        }
    }

    @Test
    void theSameEventsArriveOverTheInprocPairForm() throws Exception {
        // What the zguide's Espresso recipe reads: two frames, event and endpoint.
        try (Context context = Context.builder().workerThreads(3).build(); PullSocket watched = new PullSocket(context);
                Monitor events = watched.monitor(WAIT, UNIT); PairSocket reader = new PairSocket(context);
                PairSocket writer = new PairSocket(context); PushSocket source = new PushSocket(context)) {
            reader.bind("inproc://monitor.pair", WAIT, UNIT);
            writer.connect("inproc://monitor.pair", WAIT, UNIT);
            CompletableFuture<Void> serving = events.servePairAsync(writer);
            source.connect(watched.bind("tcp://127.0.0.1:0", WAIT, UNIT), WAIT, UNIT);
            source.send(message("brew"), WAIT, UNIT);
            assertMessage(watched.recv(WAIT, UNIT), "brew");

            Multipart message = reader.recv(WAIT, UNIT);
            assertEquals(2, message.size(), "libzmq's monitor form is two frames");
            ByteBuffer head = ByteBuffer.wrap(message.frame(0)).order(ByteOrder.LITTLE_ENDIAN);
            int id = head.getShort(0) & 0xFFFF;
            assertNotEquals(0, id);
            MonitorEvent decoded = MonitorEvent.decode(message);
            assertEquals(id, decoded.id());
            assertTrue(decoded.endpoint().startsWith("tcp://"), decoded.endpoint());

            // Cancelling gives the PAIR socket back.
            assertTrue(serving.cancel(false));
            writer.send(message("mine again"), WAIT, UNIT);
            while (!Messages.texts(reader.recv(WAIT, UNIT)).equals(List.of("mine again"))) {
                // events served before the cancel
            }
        }
    }

    @Test
    void anXsubXpubProxyWithACaptureSocket() throws Exception {
        // Both directions cross, and the capture gets a copy.
        try (Context context = Context.builder().workerThreads(4).build();
                XSubSocket frontend = new XSubSocket(context); XPubSocket backend = new XPubSocket(context);
                PubSocket capture = new PubSocket(context); SubSocket trace = new SubSocket(context);
                PubSocket publisher = new PubSocket(context); SubSocket subscriber = new SubSocket(context)) {
            frontend.bind("inproc://proxy.in", WAIT, UNIT);
            backend.bind("inproc://proxy.out", WAIT, UNIT);
            capture.bind("inproc://proxy.capture", WAIT, UNIT);
            trace.connect("inproc://proxy.capture", WAIT, UNIT);
            trace.subscribe(new byte[0], WAIT, UNIT);
            // The capture is a PUB: what it is given before the trace's
            // subscription arrived is dropped (the slow joiner), and the
            // subscription crosses the proxy first. So the trace receives a
            // probe before the proxy runs.
            Messages.publishedOnce(capture, message("probe"));
            assertMessage(trace.recv(WAIT, UNIT), "probe");

            CompletableFuture<ProxyStatistics> running = Zmq.proxyAsync(frontend, backend, capture);

            publisher.connect("inproc://proxy.in", WAIT, UNIT);
            subscriber.connect("inproc://proxy.out", WAIT, UNIT);
            subscriber.subscribe(bytes("weather."), WAIT, UNIT);
            // Direction one: the subscription travels upstream through the
            // proxy; it has arrived when the publisher's send reaches someone.
            Messages.publishedOnce(publisher, message("weather.eu", "rain"));
            // Direction two: the message itself, all the way down.
            assertMessage(subscriber.recv(WAIT, UNIT), "weather.eu", "rain");
            // The capture socket got a copy of both directions, the
            // subscription first.
            List<List<String>> captured = new ArrayList<>();
            while (!captured.contains(List.of("weather.eu", "rain"))) {
                captured.add(Messages.texts(trace.recv(WAIT, UNIT)));
            }
            assertTrue(captured.contains(List.of("\u0001weather.")), captured.toString());
            assertTrue(running.cancel(false));
            assertThrows(CancellationException.class, running::join);
        }
    }

    @Test
    void aSteerableProxyPausesResumesReportsAndTerminates() throws Exception {
        try (Context context = Context.builder().workerThreads(4).build();
                DealerSocket frontend = new DealerSocket(context); DealerSocket backend = new DealerSocket(context);
                PairSocket control = new PairSocket(context); PairSocket steering = new PairSocket(context);
                DealerSocket source = new DealerSocket(context); DealerSocket sink = new DealerSocket(context)) {
            frontend.bind("inproc://steer.in", WAIT, UNIT);
            backend.bind("inproc://steer.out", WAIT, UNIT);
            // The control socket is a PAIR: libzmq allows PAIR or REP, and REP
            // is not a device end here (its alternation is the application's).
            control.bind("inproc://steer.control", WAIT, UNIT);
            steering.connect("inproc://steer.control", WAIT, UNIT);

            CompletableFuture<ProxyStatistics> running = Zmq.proxySteerableAsync(frontend, backend, control);
            source.connect("inproc://steer.in", WAIT, UNIT);
            sink.connect("inproc://steer.out", WAIT, UNIT);

            source.send(message("one"), WAIT, UNIT);
            assertMessage(sink.recv(WAIT, UNIT), "one");

            // STATISTICS answers on the control socket with the eight counters.
            steering.send(Zmq.CONTROL_STATISTICS, WAIT, UNIT);
            Multipart counters = steering.recv(WAIT, UNIT);
            assertEquals(8, counters.size());
            assertTrue(ProxyStatistics.decode(counters).frontendMessagesIn() >= 1);

            // PAUSE stops reading; RESUME starts again and the paused message
            // arrives rather than being lost. A command and a message on
            // another socket have no order between them, so the test asks for
            // the counters after PAUSE: their answer says the PAUSE was read,
            // and only then does it send the message the pause must hold.
            steering.send(Zmq.CONTROL_PAUSE, WAIT, UNIT);
            steering.send(Zmq.CONTROL_STATISTICS, WAIT, UNIT);
            assertEquals(8, steering.recv(WAIT, UNIT).size(), "a paused proxy still answers its control socket");
            source.send(message("two"), WAIT, UNIT);
            failure("EAGAIN", () -> sink.recv(200, MILLISECONDS));
            steering.send(Zmq.CONTROL_RESUME, WAIT, UNIT);
            assertMessage(sink.recv(WAIT, UNIT), "two");

            // TERMINATE ends the proxy and hands back the counters.
            steering.send(Zmq.CONTROL_TERMINATE, WAIT, UNIT);
            ProxyStatistics statistics = Waits.within("the proxy to end", running);
            assertTrue(statistics.frontendMessagesIn() >= 2, statistics.toString());
            assertTrue(statistics.backendMessagesOut() >= 2, statistics.toString());
            assertTrue(statistics.frontendBytesIn() >= 6, statistics.toString());
            // The sockets are given back: the frontend works on its own again.
            frontend.send(message("after the proxy"), WAIT, UNIT);
            assertMessage(source.recv(WAIT, UNIT), "after the proxy");
        }
    }

    @Test
    void aStreamerDeviceForwardsAndAPlainCallWaitsForIt() throws Exception {
        // The zguide's streamer: PULL in, PUSH out, a PUSH capture.
        try (Context context = Context.builder().workerThreads(4).build(); PullSocket frontend = new PullSocket(context);
                PushSocket backend = new PushSocket(context); PushSocket capture = new PushSocket(context);
                PushSocket producer = new PushSocket(context); PullSocket consumer = new PullSocket(context);
                PullSocket trace = new PullSocket(context)) {
            frontend.bind("inproc://streamer.in", WAIT, UNIT);
            backend.bind("inproc://streamer.out", WAIT, UNIT);
            capture.bind("inproc://streamer.capture", WAIT, UNIT);
            producer.connect("inproc://streamer.in", WAIT, UNIT);
            consumer.connect("inproc://streamer.out", WAIT, UNIT);
            trace.connect("inproc://streamer.capture", WAIT, UNIT);

            CompletableFuture<ProxyStatistics> running = Zmq.proxyAsync(frontend, backend, capture);
            producer.send(message("job 1"), WAIT, UNIT);
            assertMessage(consumer.recv(WAIT, UNIT), "job 1");
            assertMessage(trace.recv(WAIT, UNIT), "job 1");
            assertFalse(running.isDone(), "a streamer does not die at its first poll");
            // The device holds its sockets: a plain call on one waits for it.
            CompletableFuture<String> last = frontend.lastEndpointAsync();
            Messages.parked(last);
            running.cancel(false);
            assertEquals("inproc://streamer.in", Waits.within("the call behind the device", last));
        }
    }

    @Test
    void closingTheEndADeviceReadsEndsItWithEnotsock() throws Exception {
        try (Context context = Context.builder().workerThreads(2).build(); PushSocket backend = new PushSocket(context)) {
            PullSocket frontend = new PullSocket(context);
            frontend.bind("inproc://closed-device.in", WAIT, UNIT);
            backend.bind("inproc://closed-device.out", WAIT, UNIT);
            CompletableFuture<ProxyStatistics> running = Zmq.proxyAsync(frontend, backend);
            Messages.parked(running);
            frontend.close();
            failure("ENOTSOCK", () -> Waits.within("the device to end", running));
            Waits.until("the frontend's slot to come back", () -> context.socketCount() == 1);
        }
    }

    @Test
    void closingTheEndADeviceOnlyWritesToEndsItWithEnotsock() throws Exception {
        // docs/c/zmq.md, "Sockets and threads": a close ends an op holding the
        // socket, a proxy included, whichever way the proxy uses it.
        try (Context context = Context.builder().workerThreads(2).build(); PullSocket frontend = new PullSocket(context)) {
            PushSocket backend = new PushSocket(context);
            frontend.bind("inproc://closed-write-end.in", WAIT, UNIT);
            backend.bind("inproc://closed-write-end.out", WAIT, UNIT);
            CompletableFuture<ProxyStatistics> running = Zmq.proxyAsync(frontend, backend);
            Messages.parked(running);
            backend.close();
            failure("ENOTSOCK", () -> Waits.within("the device to end", running));
            Waits.until("the backend's slot to come back", () -> context.socketCount() == 1);
        }
    }

    @Test
    void onlyTheSocketsOfThisPackageAreDeviceEnds() throws Exception {
        try (Context context = new Context(); PairSocket pair = new PairSocket(context)) {
            DeviceEnd foreign = new DeviceEnd() {};
            assertThrows(IllegalArgumentException.class, () -> Zmq.proxyAsync(pair, foreign));
            assertThrows(NullPointerException.class, () -> Zmq.proxyAsync(pair, null));
            assertThrows(NullPointerException.class, () -> Zmq.proxySteerableAsync(pair, pair, null));
        }
    }
}
