// The integration tier: the context, the endpoint surface of all eleven
// socket types over the three transports, the REQ state machine, a peer's
// snapshot and an option row observed through what a socket does (the Python
// package's tests/integration/test_sockets.py and test_options.py).

import Foundation
import Testing
import WeidaTestSupport

@testable import WeidaZMQ

@Suite(.enabled(if: integration))
struct SocketTests {
    @Test(arguments: ["tcp", "ipc", "inproc"])
    func reqRepRoundTripOverEveryTransport(transport: String) async throws {
        let directory = try IPCDirectory()
        defer { directory.cleanUp() }
        let endpoint = switch transport {
        case "tcp": "tcp://127.0.0.1:0"
        case "ipc": directory.endpoint("round-trip.sock")
        default: "inproc://round-trip"
        }
        let context = try Context()
        let server = try RepSocket(context)
        let client = try ReqSocket(context)
        try await client.connect(try await server.bind(endpoint))
        try await client.send(frames("Hello"))
        #expect(try await server.recv() == frames("Hello"))
        _ = try await server.send(frames("World"))
        #expect(try await client.recv() == frames("World"))
        // A second exchange on the same pair: REQ's state machine is back in
        // step rather than stuck after the first.
        try await client.send(frames("again"))
        #expect(try await server.recv() == frames("again"))
        _ = try await server.send(frames("and again"))
        #expect(try await client.recv() == frames("and again"))
        // close() is zmq_close and releases the socket's slot: a shutdown
        // counts none left, and admits no further socket.
        client.close()
        server.close()
        #expect(try await context.shutdown() == 0)
        #expect(await zmqError { try PairSocket(context) }?.kind == .ETERM)
    }

    @Test func aBoundTcpEndpointReportsThePortTheKernelChose() async throws {
        let socket = try RepSocket(try Context())
        defer { socket.close() }
        let bound = try await socket.bind("tcp://127.0.0.1:0")
        #expect(bound.hasPrefix("tcp://127.0.0.1:") && bound != "tcp://127.0.0.1:0")
        #expect(try await socket.lastEndpoint() == bound)
    }

    @Test(arguments: SocketType.allCases)
    func everySocketTypeBindsConnectsAndDisconnects(type: SocketType) async throws {
        let directory = try IPCDirectory()
        defer { directory.cleanUp() }
        let context = try Context()
        let socket = try makeSocket(type, context)
        defer { socket.close() }
        #expect(socket.socketType == type)
        #expect(try await socket.lastEndpoint() == nil)
        let bound = try await socket.bind(directory.endpoint("\(type.name).sock"))
        #expect(try await socket.lastEndpoint() == bound)
        try await socket.unbind(bound)
        // PAIR takes exactly one peer, so every type connects at most once.
        let other = try makeSocket(type, context)
        defer { other.close() }
        let second = try await other.bind("inproc://\(type.name)")
        try await socket.connect(second)
        let discarded = try await socket.disconnect(second)
        #expect(discarded.outgoing == 0 && discarded.incoming == 0)
        #expect(await zmqError { try await socket.disconnect(second) }?.kind == .ENOENT)
    }

    @Test func theContextsAreTheConstructorsTheABIHas() async throws {
        let owned = try Context(maxSockets: 17, workerThreads: 2, closeBudget: .milliseconds(500))
        // Context.sharing is a context of its own: its own ceiling and its
        // own inproc:// namespace.
        let shared = try Context.sharing(owned, maxSockets: 3)
        let socket = try PairSocket(shared)
        defer { socket.close() }
        #expect(try await socket.bind("inproc://shared") == "inproc://shared")
        // The same name is free in the other context: two contexts are two
        // ZeroMQ instances.
        let twin = try PairSocket(owned)
        defer { twin.close() }
        #expect(try await twin.bind("inproc://shared") == "inproc://shared")
        #expect(try shared.socketCount == 1 && owned.socketCount == 1)
    }

    @Test func aContextMayShutDownAgainAndStaysReadable() async throws {
        let context = try Context()
        #expect(try context.socketCount == 0)
        #expect(try await context.shutdown() == 0)
        #expect(try context.isTerminated)
        // It stays readable after the shutdown, and a socket is refused.
        #expect(try context.maxSockets == defaultMaxSockets)
        #expect(context.description.hasSuffix("terminated)"))
        #expect(await zmqError { try PairSocket(context) }?.kind == .ETERM)
        #expect(try await context.shutdown() == 0)
        // A socket still open when the budget runs out is counted.
        let busy = try Context(closeBudget: .milliseconds(10))
        let open = try PairSocket(busy)
        defer { open.close() }
        #expect(try await busy.shutdown() == 1)
    }

    @Test func theReqStateMachineReportsEfsm() async throws {
        // EFSM is recoverable by discarding the socket, which Lazy Pirate needs.
        let context = try Context()
        let (server, client) = try await connected(try RepSocket(context), try ReqSocket(context), "inproc://efsm")
        defer { server.close(); client.close() }
        let wrongOrder = await zmqError { try await client.recv() }
        #expect(wrongOrder?.kind == .EFSM && wrongOrder?.errno == "EFSM")
        #expect(try await !client.awaitingReply())
        try await client.send(frames("request"))
        #expect(try await client.awaitingReply())
        #expect(await zmqError { try await client.send(frames("a second request")) }?.kind == .EFSM)
        _ = try await server.recv()
        #expect(try await server.owesReply())
    }

    @Test func anIpcEndpointIsAPathThatExists() async throws {
        let directory = try IPCDirectory()
        defer { directory.cleanUp() }
        let socket = try RepSocket(try Context())
        defer { socket.close() }
        let endpoint = directory.endpoint("socket")
        #expect(try await socket.bind(endpoint) == endpoint)
        let attributes = try FileManager.default.attributesOfItem(atPath: "\(directory.path)/socket")
        #expect(attributes[.type] as? FileAttributeType == .typeSocket)
    }

    @Test func aPeerSnapshotSaysWhatTheHandshakeAndTheKernelSay() async throws {
        let directory = try IPCDirectory()
        defer { directory.cleanUp() }
        let context = try Context()
        let router = try RouterSocket(context)
        defer { router.close() }
        let endpoint = try await router.bind(directory.endpoint("peers.sock"))
        var options = SocketOptions()
        try options.set("ZMQ_ROUTING_ID", .bytes(Data("worker-1")))
        let dealer = try DealerSocket(context, options: options)
        defer { dealer.close() }
        try await dealer.connect(endpoint)
        try await dealer.send(frames("hello"))
        _ = try await router.recv()
        let accepted = try #require(try await router.peers().first)
        #expect(accepted.connected && accepted.announced)
        #expect(accepted.routingID == (try RoutingID(Data("worker-1"))))
        #expect(accepted.endpoint == nil, "it arrived on a bound endpoint")
        // What the kernel says about a local peer: an observation, never a
        // reason to authorize. macOS gives no pid.
        let credentials = try #require(accepted.credentials)
        #expect(credentials.uid == getuid() && credentials.gid == getgid())
        #expect(credentials.pid == nil || credentials.pid == Int64(getpid()))
        let dialled = try #require(try await dealer.peers().first)
        #expect(dialled.endpoint == endpoint && dialled.userID == nil)
        #expect(try await router.routingKeys().map(\.key) == [Data("worker-1")])
    }

    @Test func anHonouredRowChangesWhatTheSocketDoes() async throws {
        // ZMQ_RCVTIMEO set through the table, observed through a receive.
        var options = SocketOptions()
        try options.set("ZMQ_RCVTIMEO", .duration(.milliseconds(50)))
        let context = try Context()
        let sink = try PullSocket(context, options: options)
        defer { sink.close() }
        _ = try await sink.bind("inproc://rcvtimeo")
        let expired = await zmqError { try await sink.recv() }
        #expect(expired?.kind == .EAGAIN && expired?.errno == "EAGAIN")
        // Without it the same receive waits, long enough to be cancelled.
        let plain = try PullSocket(context)
        defer { plain.close() }
        _ = try await plain.bind("inproc://no-rcvtimeo")
        #expect(try await receive(plain, within: .milliseconds(100)) == nil)
    }

    @Test func theLibrarysEagainIsToldFromTheCallersOwnWait() async throws {
        // ZMQ_RCVTIMEO running out is the library's answer, a ZMQError; the
        // caller's own wait giving up is its task's cancellation.
        var options = SocketOptions()
        try options.set("ZMQ_RCVTIMEO", .duration(.zero))
        let context = try Context()
        let bounded = try PullSocket(context, options: options)
        defer { bounded.close() }
        let library = await zmqError { try await bounded.recv() }
        #expect(library?.code == .again && library?.errno == "EAGAIN")
        let plain = try PullSocket(context)
        defer { plain.close() }
        let receiving = Task { try await plain.recv() }
        try await untilParked(plain)
        receiving.cancel()
        await #expect(throws: CancellationError.self) { try await receiving.value }
    }

    @Test func aSubscriptionSetAsAnOptionIsAppliedAtConstruction() async throws {
        var options = SocketOptions()
        try options.set("ZMQ_SUBSCRIBE", "weather.")
        let context = try Context()
        let publisher = try PubSocket(context)
        let subscriber = try SubSocket(context, options: options)
        defer { publisher.close(); subscriber.close() }
        try await subscriber.connect(try await publisher.bind("inproc://option-subscribe"))
        #expect(try await subscriber.subscriptions() == [Data("weather.")])
        try await publishedOnce(publisher, frames("weather.eu", "rain"))
        #expect(try await subscriber.recv() == frames("weather.eu", "rain"))
    }
}
