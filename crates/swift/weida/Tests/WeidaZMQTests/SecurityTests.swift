// The integration tier: PLAIN, CURVE and a ZAP handler written in Swift (the
// Python package's tests/integration/test_security.py). 27/ZAP is an
// in-process request-reply dialog over inproc://zeromq.zap.01, so a handler
// is a RepSocket of this module bound there and nothing else. A refusal is
// proved by the absence of the message, not by the status code alone.

import Foundation
import Testing
import WeidaTestSupport

@testable import WeidaZMQ

/// A ZAP handler answering what `decide` says, serving in a task of its own
/// until `stop()`.
final class ZapHandler: Sendable {
    let socket: RepSocket
    let requests = Box<[ZapRequest]>([])
    private let serving: Task<Void, any Error>

    init(_ context: Context, decide: @escaping @Sendable (ZapRequest) throws -> Multipart) async throws {
        let socket = try RepSocket(context)
        _ = try await socket.bind(zapEndpoint)
        let requests = self.requests
        self.socket = socket
        serving = Task {
            while true {
                let request = try ZapRequest(decoding: try await socket.recv())
                requests.value.append(request)
                _ = try await socket.send(try decide(request))
            }
        }
    }

    /// Stops serving and closes the handler's socket.
    func stop() async {
        serving.cancel()
        _ = await serving.result
        socket.close()
    }
}

func plainServer() throws -> SocketOptions {
    var options = SocketOptions()
    try options.set("ZMQ_PLAIN_SERVER", true)
    try options.set("ZMQ_ZAP_DOMAIN", "test")
    return options
}

func plainClient() throws -> SocketOptions {
    var options = SocketOptions()
    try options.set("ZMQ_PLAIN_USERNAME", "admin")
    try options.set("ZMQ_PLAIN_PASSWORD", "secret")
    return options
}

@Suite(.enabled(if: integration))
struct SecurityTests {
    @Test func aSwiftZapHandlerAnswers200AndTheMessageFlows() async throws {
        let context = try Context(workerThreads: 2)
        let handler = try await ZapHandler(context) { request in
            #expect(request.domain == "test" && request.mechanism == "PLAIN" && request.credentials.count == 2)
            #expect(request.plain?.username == Data("admin") && request.plain?.password == Data("secret"))
            return try ZapReply.allowed(requestID: request.requestID, userID: "admin")
        }
        let sink = try PullSocket(context, options: try plainServer())
        let source = try PushSocket(context, options: try plainClient())
        defer { sink.close(); source.close() }
        try await source.connect(try await sink.bind("tcp://127.0.0.1:0"))
        try await source.send(frames("authorized"))
        #expect(try await sink.recv() == frames("authorized"))
        #expect(!handler.requests.value.isEmpty, "the handler was asked")
        // The user id the handler issued is on the peer, as its own type,
        // and it is not the routing id.
        let authorized = try await sink.peers().filter { $0.userID != nil }
        #expect(authorized.count == 1 && authorized.first?.userID == ZapUserID("admin"))
        #expect(authorized.first?.routingID?.bytes != Data("admin"))
        await handler.stop()
    }

    @Test(arguments: [ZapStatus.authenticationFailure, .temporaryError, .internalError])
    func aRefusalStopsTheConnectionBeforeAnyMessageFlows(status: ZapStatus) async throws {
        let context = try Context(workerThreads: 2)
        let handler = try await ZapHandler(context) { request in
            try ZapReply.refused(requestID: request.requestID, status: status, text: "no")
        }
        let sink = try PullSocket(context, options: try plainServer())
        let source = try PushSocket(context, options: try plainClient())
        defer { sink.close(); source.close() }
        try await source.connect(try await sink.bind("tcp://127.0.0.1:0"))
        // The send is a local queue operation, or finds nowhere to send;
        // what must not happen is the message arriving.
        let sending = Task { try await source.send(frames("unauthorized")) }
        try await Task.sleep(for: .milliseconds(500))
        sending.cancel()
        _ = await sending.result
        try await nothingWithin(sink, .seconds(1))
        #expect(!handler.requests.value.isEmpty, "the handler was asked before anything flowed")
        #expect(try await sink.peers().allSatisfy { $0.userID == nil }, "a peer of the server was authorized")
        await handler.stop()
    }

    @Test func curveAuthenticatesBothEndsAndZapSeesTheClientsKey() async throws {
        let server = try curveKeypair()
        let client = try curveKeypair()
        let context = try Context(workerThreads: 2)
        let handler = try await ZapHandler(context) { request in
            #expect(request.mechanism == "CURVE" && request.credentials.count == 1)
            return try ZapReply.allowed(requestID: request.requestID, userID: "curve-client")
        }
        var serverOptions = SocketOptions()
        try serverOptions.set("ZMQ_CURVE_SERVER", true)
        try serverOptions.set("ZMQ_CURVE_SECRETKEY", .curveKey(server.secret))
        try serverOptions.set("ZMQ_ZAP_DOMAIN", "test")
        var clientOptions = SocketOptions()
        try clientOptions.set("ZMQ_CURVE_SERVERKEY", .text(server.public.z85))
        try clientOptions.set("ZMQ_CURVE_PUBLICKEY", .curveKey(client.public))
        try clientOptions.set("ZMQ_CURVE_SECRETKEY", .curveKey(client.secret))
        let sink = try PullSocket(context, options: serverOptions)
        let source = try PushSocket(context, options: clientOptions)
        defer { sink.close(); source.close() }
        try await source.connect(try await sink.bind("tcp://127.0.0.1:0"))
        try await source.send(frames("encrypted"))
        #expect(try await sink.recv() == frames("encrypted"))
        let asked = try #require(handler.requests.value.first)
        #expect(try CurveKey(try #require(asked.credentials.first)) == client.public)
        let peers = try await sink.peers()
        #expect(peers.count == 1 && peers.first?.userID == ZapUserID("curve-client"))
        await handler.stop()
    }

    @Test func aRoutingIDSetAsAnOptionIsWhatThePeerAnnounces() async throws {
        let context = try Context()
        let router = try RouterSocket(context)
        let id = try RoutingID(Data("worker-3"))
        var options = SocketOptions()
        try options.set("ZMQ_ROUTING_ID", .routingID(id))
        let dealer = try DealerSocket(context, options: options)
        defer { router.close(); dealer.close() }
        try await dealer.connect(try await router.bind("inproc://routing-id"))
        try await dealer.send(frames("hello"))
        #expect(try await router.recv()[0] == Data("worker-3"), "ROUTER addresses the id the peer chose")
        let peers = try await router.peers()
        #expect(peers.count == 1 && peers.first?.routingID == id)
        let keys = try await router.routingKeys()
        #expect(keys.count == 1 && keys.first?.key == Data("worker-3") && keys.first?.isGenerated == false)
    }

    @Test func plainWithoutAHandlerRefusesRatherThanAdmits() async throws {
        // "The handler SHALL start before any server starts", and if it did
        // not.
        let context = try Context(workerThreads: 2)
        let sink = try PullSocket(context, options: try plainServer())
        let source = try PushSocket(context, options: try plainClient())
        defer { sink.close(); source.close() }
        try await source.connect(try await sink.bind("tcp://127.0.0.1:0"))
        let sending = Task { try await source.send(frames("never arrives")) }
        try await Task.sleep(for: .milliseconds(500))
        sending.cancel()
        _ = await sending.result
        try await nothingWithin(sink, .seconds(1))
    }

    @Test func aRefusedConnectionIsAMonitorEvent() async throws {
        let context = try Context(workerThreads: 2)
        let handler = try await ZapHandler(context) { request in
            try ZapReply.refused(requestID: request.requestID, status: .authenticationFailure, text: "no")
        }
        let sink = try PullSocket(context, options: try plainServer())
        let events = try await sink.monitor(.handshakeFailedAuth)
        let source = try PushSocket(context, options: try plainClient())
        defer { sink.close(); source.close(); events.close() }
        try await source.connect(try await sink.bind("tcp://127.0.0.1:0"))
        let event = try #require(try await events.recv())
        #expect(event.id == .handshakeFailedAuth, "\(event)")
        await handler.stop()
    }
}
