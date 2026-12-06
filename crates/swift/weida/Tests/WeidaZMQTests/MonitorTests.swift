// The integration tier: the monitor's two renderings of one event stream,
// typed events and libzmq's two-frame inproc:// form, and the devices (the
// Python package's tests/integration/test_monitor.py and the JVM and Go
// packages' additions).

import Foundation
import Testing
import WeidaTestSupport

@testable import WeidaZMQ

@Suite(.enabled(if: integration))
struct MonitorTests {
    @Test func theMonitorIsAnAsyncSequenceOfTypedEvents() async throws {
        let context = try Context(workerThreads: 2)
        let server = try PullSocket(context)
        let events = try await server.monitor()
        defer { events.close() }
        let endpoint = try await server.bind("tcp://127.0.0.1:0")
        let client = try PushSocket(context)
        defer { client.close() }
        try await client.connect(endpoint)
        try await client.send(frames("hello"))
        #expect(try await server.recv() == frames("hello"))
        var seen: [String] = []
        for try await event in events {
            #expect(!event.endpoint.isEmpty, "\(event) names no endpoint")
            seen.append(event.name)
            if seen.contains("ACCEPTED") && seen.contains("HANDSHAKE_SUCCEEDED") {
                break
            }
        }
        #expect(seen.contains("LISTENING"), "\(seen)")
        // Leaving the loop loses nothing: the monitor stays usable, and the
        // sequence ends once its socket is gone.
        server.close()
        for try await _ in events {}
        #expect(try await events.recv() == nil)
    }

    @Test func theSequenceEndsWhenItsSocketIsGone() async throws {
        let context = try Context(workerThreads: 2)
        let socket = try PullSocket(context)
        let events = try await socket.monitor()
        defer { events.close() }
        _ = try await socket.bind("inproc://monitor-end")
        socket.close()
        // Closing the socket ends the stream: the end, not a failure.
        var collected: [String] = []
        for try await event in events {
            collected.append(event.name)
        }
        #expect(collected.contains("LISTENING"), "\(collected)")
        #expect(try events.recvNowait() == nil)
    }

    @Test func aSecondReceiverOfTheSameStreamSeesWhatFollows() async throws {
        let socket = try PullSocket(try Context())
        defer { socket.close() }
        let first = try await socket.monitor(.listening)
        let second = try first.resubscribe()
        defer { first.close(); second.close() }
        _ = try await socket.bind("inproc://monitor-twice")
        for monitor in [first, second] {
            let event = try #require(try await monitor.recv())
            #expect(event.id == .listening && event.endpoint == "inproc://monitor-twice")
        }
    }

    @Test func theSameEventsArriveOverTheInprocPairForm() async throws {
        // What the zguide's Espresso recipe reads: two frames, event and
        // endpoint.
        let context = try Context(workerThreads: 3)
        let watched = try PullSocket(context)
        let events = try await watched.monitor()
        let reader = try PairSocket(context)
        let writer = try PairSocket(context)
        defer {
            [watched, reader, writer].forEach { $0.close() }
            events.close()
        }
        _ = try await reader.bind("inproc://monitor.pair")
        try await writer.connect("inproc://monitor.pair")
        let serving = Task { try await events.servePair(writer) }
        try await until { (try? isHeld(writer)) == true }

        let endpoint = try await watched.bind("tcp://127.0.0.1:0")
        let source = try PushSocket(context)
        defer { source.close() }
        try await source.connect(endpoint)
        try await source.send(frames("brew"))
        #expect(try await watched.recv() == frames("brew"))

        let message = try await reader.recv()
        try #require(message.count == 2 && message[0].count == 6, "libzmq's monitor form is two frames: \(message)")
        let id = UInt16(message[0][0]) | UInt16(message[0][1]) << 8
        #expect(id != 0)
        let event = try MonitorEvent(decoding: message)
        #expect(event.id.rawValue == id && event.endpoint == String(decoding: message[1], as: UTF8.self))
        serving.cancel()
        await #expect(throws: CancellationError.self) { try await serving.value }
        // The PAIR socket is given back: what the writer sends now arrives
        // after the events it wrote before.
        try await writer.send(frames("after"))
        while try await reader.recv() != frames("after") {}
    }

    @Test func anXSubXPubProxyWithACaptureSocket() async throws {
        // Both directions cross, and the capture gets a copy of each.
        let context = try Context(workerThreads: 4)
        let frontend = try XSubSocket(context)  // faces the publishers
        let backend = try XPubSocket(context)  // faces the subscribers
        let capture = try PubSocket(context)
        let trace = try SubSocket(context)
        let publisher = try PubSocket(context)
        let subscriber = try SubSocket(context)
        defer { [frontend, backend, capture, trace, publisher, subscriber].forEach { $0.close() } }
        _ = try await frontend.bind("inproc://proxy.in")
        _ = try await backend.bind("inproc://proxy.out")
        _ = try await capture.bind("inproc://proxy.capture")
        try await trace.connect("inproc://proxy.capture")
        try await trace.subscribe(Data())
        // The capture is a PUB: what it is given before the trace's
        // subscription arrived is dropped (the slow joiner), and the
        // subscription crosses the proxy first. So the trace receives a probe
        // before the proxy runs.
        try await publishedOnce(capture, frames("probe"))
        #expect(try await trace.recv() == frames("probe"))

        let running = Task { try await proxy(frontend, backend, capture: capture) }

        try await publisher.connect("inproc://proxy.in")
        try await subscriber.connect("inproc://proxy.out")
        try await subscriber.subscribe(Data("weather."))
        // Direction one: the subscription travels from the subscriber through
        // the proxy to the publisher; it arrived when a publish reaches someone.
        try await publishedOnce(publisher, frames("weather.eu", "rain"))
        // Direction two: the message itself, to the subscriber.
        #expect(try await subscriber.recv() == frames("weather.eu", "rain"))
        // The capture got a copy of what crossed in both directions: the
        // subscription upstream is a message too, and it crossed first.
        var captured: [Multipart] = []
        for _ in 0..<10 {
            captured.append(try await trace.recv())
            if captured.contains(frames("weather.eu", "rain")) {
                break
            }
        }
        #expect(captured.contains(frames("\u{01}weather.")), "\(captured)")
        running.cancel()
        await #expect(throws: CancellationError.self) { try await running.value }
        // The sockets are given back.
        _ = try await frontend.send(frames("\u{01}again"))
    }

    @Test func aSteerableProxyPausesResumesReportsAndTerminates() async throws {
        let context = try Context(workerThreads: 4)
        // DEALER on both ends, so both directions of the steering show.
        let frontend = try DealerSocket(context)
        let backend = try DealerSocket(context)
        // The control socket is a PAIR: libzmq allows PAIR or REP, and REP is
        // no device end.
        let control = try PairSocket(context)
        let steering = try PairSocket(context)
        let source = try DealerSocket(context)
        let sink = try DealerSocket(context)
        defer { [frontend, backend, control, steering, source, sink].forEach { $0.close() } }
        _ = try await frontend.bind("inproc://steer.in")
        _ = try await backend.bind("inproc://steer.out")
        _ = try await control.bind("inproc://steer.control")
        try await steering.connect("inproc://steer.control")
        let running = Task { try await proxySteerable(frontend, backend, control: control) }

        try await source.connect("inproc://steer.in")
        try await sink.connect("inproc://steer.out")
        try await source.send(frames("one"))
        #expect(try await sink.recv() == frames("one"))

        // STATISTICS answers on the control socket with the eight counters.
        try await steering.send(ProxyControl.statistics)
        let counters = try ProxyStatistics(decoding: try await steering.recv())
        #expect(counters.frontendMessagesIn >= 1)
        // PAUSE stops reading; RESUME starts again, and the paused message
        // arrives rather than being lost. Only STATISTICS answers, and a
        // command and a message on another socket have no order between them,
        // so the test asks for the counters after PAUSE and awaits their
        // answer, which says the PAUSE before it was read; only then does it
        // send the message the pause must hold.
        try await steering.send(ProxyControl.pause)
        try await steering.send(ProxyControl.statistics)
        #expect(try await steering.recv().count == 8, "a paused proxy answers its control socket")
        try await source.send(frames("two"))
        try await nothingWithin(sink, .milliseconds(200))
        try await steering.send(ProxyControl.resume)
        #expect(try await sink.recv() == frames("two"))
        // TERMINATE ends the proxy, which returns its counters.
        try await steering.send(ProxyControl.terminate)
        let statistics = try await running.value
        #expect(statistics.frontendMessagesIn >= 2 && statistics.backendMessagesOut >= 2)
        #expect(statistics.frontendBytesIn >= 6)
    }

    @Test func aStreamerDeviceForwardsAndAPlainCallWaitsForIt() async throws {
        // The zguide's streamer, PULL in and PUSH out: a PUSH end cannot be
        // read, and the device does not try. The capture is a PUSH too.
        let context = try Context(workerThreads: 4)
        let frontend = try PullSocket(context)
        let backend = try PushSocket(context)
        let capture = try PushSocket(context)
        let producer = try PushSocket(context)
        let consumer = try PullSocket(context)
        let trace = try PullSocket(context)
        defer { [frontend, backend, capture, producer, consumer, trace].forEach { $0.close() } }
        _ = try await frontend.bind("inproc://streamer.in")
        _ = try await backend.bind("inproc://streamer.out")
        _ = try await capture.bind("inproc://streamer.capture")
        try await producer.connect("inproc://streamer.in")
        try await consumer.connect("inproc://streamer.out")
        try await trace.connect("inproc://streamer.capture")

        let running = Task { try await proxy(frontend, backend, capture: capture) }
        try await producer.send(frames("job 1"))
        #expect(try await consumer.recv() == frames("job 1"))
        #expect(try await trace.recv() == frames("job 1"))
        // The device holds its sockets: a plain call on one waits for its end.
        let answered = Box(false)
        let last = Task {
            defer { answered.value = true }
            return try await frontend.lastEndpoint()
        }
        try await Task.sleep(for: .milliseconds(50))
        #expect(!answered.value, "a plain call on a device's socket returned while the device ran")
        running.cancel()
        await #expect(throws: CancellationError.self) { try await running.value }
        #expect(try await last.value == "inproc://streamer.in")
    }

    @Test(arguments: ["frontend", "backend", "capture"])
    func closingAnyEndOfADeviceEndsItWithEnotsock(closing: String) async throws {
        // The end it reads, the end it only writes to, and its capture.
        let context = try Context(workerThreads: 2)
        let frontend = try PullSocket(context)
        let backend = try PushSocket(context)
        let capture = try PushSocket(context)
        let ends: [String: Socket] = ["frontend": frontend, "backend": backend, "capture": capture]
        defer { ends.values.forEach { $0.close() } }
        _ = try await frontend.bind("inproc://closing.in")
        let running = Task { try await proxy(frontend, backend, capture: capture) }
        try await until { (try? isHeld(frontend)) == true }
        try #require(ends[closing]).close()
        #expect(await zmqError { try await running.value }?.kind == .ENOTSOCK)
    }

    @Test func oneSocketIsNotTwoEndsOfADevice() async throws {
        // REQ and REP are no DeviceEnd (the compiler holds it); one socket as
        // both ends is the library's refusal before anything starts.
        let pull = try PullSocket(try Context())
        defer { pull.close() }
        #expect(await zmqError { try await proxy(pull, pull) } != nil)
    }
}
