// The integration tier against a real nats-server (the Python package's
// tests/integration/test_interop.py, one test per surface there, and the
// JVM and Go packages' additions). The scripted server proves the sequence;
// it cannot prove interoperability, since a server this repository wrote
// agrees with a client this repository wrote by construction. Each test
// starts its own server on loopback at a port it chooses (`-a 127.0.0.1 -p
// -1`, read back from its log, readiness observed in the log rather than
// slept on) and skips, naming the ways to install one, where nats-server is
// not on PATH. macOS only: a server is a process, which iOS has not.

#if os(macOS)
import Foundation
import Testing
import WeidaTestSupport

@testable import WeidaNATS

/// A supervised nats-server: Core NATS on loopback, no cluster, no
/// JetStream, no monitoring, and only flags every 2.x server knows.
final class NatsServer: @unchecked Sendable {
    /// The nats-server on PATH; nil where there is none.
    static let path: String? = {
        let directories = (ProcessInfo.processInfo.environment["PATH"] ?? "").split(separator: ":")
        return directories.map { "\($0)/nats-server" }.first { FileManager.default.isExecutableFile(atPath: $0) }
    }()

    /// Why an interop test skips, naming the ways to install one.
    static let install: Comment = """
        needs nats-server: `brew install nats-server`, `pacman -S nats-server`, a release tarball from \
        github.com/nats-io/nats-server/releases, `go install github.com/nats-io/nats-server/v2@latest` or \
        `docker run -p 4222:4222 nats:2`
        """

    let port: UInt16
    private let process: Process

    private init(port: UInt16, process: Process) {
        self.port = port
        self.process = process
    }

    /// Starts a server and waits until its log says it is ready.
    static func start() async throws -> NatsServer {
        let path = try #require(path)
        let process = Process()
        process.executableURL = URL(fileURLWithPath: path)
        process.arguments = ["-a", "127.0.0.1", "-p", "-1"]
        let log = Pipe()
        process.standardError = log
        process.standardOutput = FileHandle.nullDevice
        try process.run()
        var port: UInt16?
        var seen: [String] = []
        var lines = log.fileHandleForReading.bytes.lines.makeAsyncIterator()
        while let line = try await lines.next() {
            seen.append(line)
            if let match = line.firstMatch(of: /Listening for client connections on \S*:(\d+)/) {
                port = UInt16(match.1)
            }
            if line.contains("Server is ready") {
                break
            }
        }
        guard let port else {
            process.terminate()
            throw PeerFailure(description: "nats-server named no client port before it was ready:\n\(seen.joined(separator: "\n"))")
        }
        // The rest of the log is read and dropped, so that the server never
        // blocks on a full pipe.
        Task.detached { [lines] in
            var rest = lines
            while (try? await rest.next()) != nil {}
        }
        return NatsServer(port: port, process: process)
    }

    /// Kills the server. It does not wait for the exit: `waitUntilExit()`
    /// on a thread of the cooperative pool, in a task that suspended since
    /// the process started and with other tasks running, can miss the exit
    /// and wait for ever (two concurrent runs of this suite hung so in
    /// `stop()`), and Foundation reaps the process itself. A test that needs
    /// the server gone awaits what its going ends (a connection's end).
    func stop() {
        guard process.isRunning else {
            return
        }
        kill(process.processIdentifier, SIGKILL)
    }
}

/// Connects to `server`; the caller closes the connection.
private func connected(to server: NatsServer) async throws -> Connection {
    try await Connection.connect("127.0.0.1", port: server.port)
}

/// Answers the next request on `subscription` with `payload`, in a task of
/// its own.
private func respond(_ subscription: Subscription, on connection: Connection, with payload: String) -> Task<Void, any Error> {
    Task {
        let request = try #require(await subscription.next())
        try await connection.publish(try #require(request.replyToString), Data(payload))
    }
}

@Suite(.enabled(if: integration), .enabled(if: NatsServer.path != nil, NatsServer.install))
struct InteropTests {
    @Test func theRoundTripAgainstNatsServer() async throws {
        let server = try await NatsServer.start()
        defer { server.stop() }
        let connection = try await connected(to: server)
        defer { connection.close() }
        #expect(try connection.headersSupported && connection.info.serverID != nil, "the INFO announces headers and an id")
        let orders = try await connection.subscribe("orders.>")
        defer { orders.close() }
        try await connection.publish("orders.created", Data("one"))
        let message = try await next(orders)
        #expect(String(message.payload) == "one" && message.subjectString == "orders.created")
        let echo = try await connection.subscribe("service.echo")
        defer { echo.close() }
        let answered = respond(echo, on: connection, with: "pong")
        #expect(String(try await connection.request("service.echo", Data("ping"), window: patient).payload) == "pong")
        try await answered.value
        let nobody = await natsError { try await connection.request("nobody.listening", Data("?"), window: patient) }
        #expect(nobody?.kind == .noResponders, "the server's 503")
        try await connection.shutdown()
    }

    @Test func aResponderOnAnotherConnectionAnswersARequester() async throws {
        // Python's synchronous surface: the responder is a connection of its
        // own, served from another task.
        let server = try await NatsServer.start()
        defer { server.stop() }
        let responder = try await connected(to: server)
        defer { responder.close() }
        let echo = try await responder.subscribe("service.echo")
        defer { echo.close() }
        try await responder.flush()
        let answered = respond(echo, on: responder, with: "pong")
        let client = try await connected(to: server)
        defer { client.close() }
        #expect(String(try await client.request("service.echo", Data("ping"), window: patient).payload) == "pong")
        #expect(await natsError { try await client.request("nobody.listening", Data("?"), window: patient) }?.kind == .noResponders)
        try await answered.value
        try await client.shutdown()
        try await responder.shutdown()
    }

    @Test func headersAndAReplySubjectCrossNatsServer() async throws {
        let server = try await NatsServer.start()
        defer { server.stop() }
        let connection = try await connected(to: server)
        defer { connection.close() }
        let traced = try await connection.subscribe("orders.>")
        defer { traced.close() }
        try await connection.flush()
        let sent = [Header("Trace-Id", "abc"), Header("Link", "a"), Header("Link", "b")]
        try await connection.publishWith("orders.created", replyTo: "replies.here", headers: sent, payload: Data("body"))
        let message = try await next(traced)
        #expect(message.headers == sent && message.replyToString == "replies.here" && String(message.payload) == "body")
        try await connection.shutdown()
    }

    @Test func aQueueGroupGetsOneCopyPerPublicationFromNatsServer() async throws {
        let server = try await NatsServer.start()
        defer { server.stop() }
        let connection = try await connected(to: server)
        defer { connection.close() }
        let members = [
            try await connection.subscribeWithQueueGroup("work.>", "builders"),
            try await connection.subscribeWithQueueGroup("work.>", "builders"),
        ]
        let loner = try await connection.subscribe("work.>")
        defer {
            members.forEach { $0.close() }
            loner.close()
        }
        try await connection.flush()
        for i in 0..<4 {
            try await connection.publish("work.item", Data("\(i)"))
        }
        try await connection.flush()
        // The loner gets every copy, the group one copy of each between its
        // members; once the loner has the last, the group's are all queued.
        for _ in 0..<4 {
            _ = try await next(loner)
        }
        var got = 0
        for member in members {
            while try member.tryNext() != nil {
                got += 1
            }
        }
        #expect(got == 4, "the group's copies of 4 publications")
        try await connection.shutdown()
    }

    @Test func unsubscribeAfterACountIsHonouredByNatsServerAndTheClient() async throws {
        let server = try await NatsServer.start()
        defer { server.stop() }
        let connection = try await connected(to: server)
        defer { connection.close() }
        let orders = try await connection.subscribe("orders.>")
        defer { orders.close() }
        try await orders.unsubscribeAfter(2)
        try await connection.flush()
        for payload in ["1", "2", "3"] {
            try await connection.publish("orders.a", Data(payload))
        }
        var got: [String] = []
        for try await message in orders {
            got.append(String(message.payload))
        }
        #expect(got == ["1", "2"])
        try await connection.shutdown()
    }

    @Test func requestManyCollectsEveryResponderOfNatsServer() async throws {
        let server = try await NatsServer.start()
        defer { server.stop() }
        let connection = try await connected(to: server)
        defer { connection.close() }
        var answered: [Task<Void, any Error>] = []
        var responders: [Subscription] = []
        defer { responders.forEach { $0.close() } }
        for name in ["a", "b"] {
            let responder = try await connection.subscribe("service.fan")
            responders.append(responder)
            answered.append(respond(responder, on: connection, with: name))
        }
        try await connection.flush()
        let replies = try await connection.requestMany("service.fan", Data(), window: patient, maxReplies: 2)
        #expect(payloads(replies).sorted() == ["a", "b"])
        for task in answered {
            try await task.value
        }
        try await connection.shutdown()
    }

    @Test func aPayloadAboveNatsServersMaxPayloadIsRefusedBeforeTheWire() async throws {
        let server = try await NatsServer.start()
        defer { server.stop() }
        let connection = try await connected(to: server)
        defer { connection.close() }
        let limit = try connection.maxPayload
        let failure = await natsError { try await connection.publish("orders.big", Data(repeating: 0x78, count: Int(limit) + 1)) }
        #expect(failure?.kind == .payloadTooLarge && failure?.max == Int64(limit))
        // The server never saw it, so the connection lives.
        try await connection.flush()
        try await connection.shutdown()
    }

    @Test func theConnectionEndsWhenNatsServerGoesAway() async throws {
        let server = try await NatsServer.start()
        defer { server.stop() }
        let connection = try await connected(to: server)
        defer { connection.close() }
        let orders = try await connection.subscribe("orders.>")
        defer { orders.close() }
        let ending = Task { try await connection.closed() }
        try await until { connection.handle.waiting == 1 }
        server.stop()
        #expect(try await !ending.value.isUsable)
        // The subscription ends with the connection.
        #expect(try await orders.next() == nil)
    }
}
#endif
