// The integration tier: enhanced authentication (4.12), the server's AUTH
// rounds answered by the caller's Authenticator (the Python package's
// tests/integration/test_auth.py). The peer is scripted: it asks for the
// method the client named, sends one challenge, accepts the client's answer
// with a CONNACK that carries its own final data, and runs a
// re-authentication when the client asks for one.

import Foundation
import Testing
import WeidaTestSupport

@testable import WeidaMQTT

private let method = "X-TEST"

/// What the authenticating peer saw.
private struct Exchange {
    var connect: Connect?
    var answerReason = -1
    var answer: [UInt8: [Value]] = [:]
    var reauthReason = -1
    var reauth: [UInt8: [Value]] = [:]
    var answer2: [UInt8: [Value]] = [:]
}

private func authenticating() async throws -> (Peer, Box<Exchange>) {
    let exchange = Box(Exchange())
    let peer = try await Peer.start { link in
        let connect = try Connect(try await link.must(Packet.connect))
        exchange.value.connect = connect
        try await link.send(authPacket(0x18, method: method, data: Array("challenge-1".utf8)))
        let (reason, answer) = try authOf(try await link.must(Packet.auth))
        exchange.value.answerReason = reason
        exchange.value.answer = answer
        try await link.send(connack(props((0x15, str(method)), (0x16, bin(Array("proof".utf8))))))
        // A re-authentication, if the client asks for one.
        guard let (kind, _, body) = await link.read(), kind == Packet.auth else {
            return
        }
        let (reauthReason, reauth) = try authOf(body)
        exchange.value.reauthReason = reauthReason
        exchange.value.reauth = reauth
        try await link.send(authPacket(0x18, method: method, data: Array("challenge-2".utf8)))
        exchange.value.answer2 = try authOf(try await link.must(Packet.auth)).properties
        try await link.send(authPacket(0x00, method: method, data: Array("proof-2".utf8)))
        await link.drain()
    }
    return (peer, exchange)
}

private func authOptions() -> ConnectOptions {
    ConnectOptions(
        "auth-1", connectTimeout: .seconds(5), authenticationMethod: method, authenticationData: Data("hello"))
}

/// One request an authenticator was handed.
private struct Seen: Equatable {
    let kind: AuthKind
    let data: Data?
}

/// The loop over an authenticator's requests in a task of its own, handing
/// each to `handle`, which answers it and says whether the loop goes on.
private struct Served {
    let seen: Box<[Seen]>
    let task: Task<Void, any Error>

    init(_ authenticator: Authenticator, _ handle: @escaping @Sendable (AuthRequest) throws -> Bool) {
        let seen = Box<[Seen]>([])
        self.seen = seen
        task = Task {
            for try await request in authenticator.requests() {
                seen.value.append(Seen(kind: request.kind, data: request.data))
                if try !handle(request) {
                    break
                }
            }
        }
    }

    var requests: [Seen] {
        seen.value
    }

    func clear() {
        seen.value = []
    }
}

/// Answers like a mechanism: it proves itself to the server's challenge and
/// checks the server's final data.
private func answers(_ request: AuthRequest) throws -> Bool {
    switch (request.kind, request.data) {
    case (.challenge, nil):
        try request.respond(Data("answer:first"))
    case (.challenge, let data?):
        try request.respond(Data("answer:".utf8) + data)
    case (.finish, let data):
        #expect(data == Data("proof") || data == Data("proof-2"), "the server's final data")
        try request.respond()
    }
    return true
}

private func authConnect(_ peer: Peer, _ authenticator: Authenticator?) async throws -> (Client, Events) {
    let context = try Context(workerThreads: 1)
    return try await context.connect(peer.address, options: authOptions(), authenticator: authenticator)
}

private func data(_ properties: [UInt8: [Value]]) -> Value? {
    properties[0x16]?.first
}

@Suite(.enabled(if: integration))
struct AuthTests {
    @Test func theRoundsAreAnsweredByTheAuthenticator() async throws {
        let (peer, exchange) = try await authenticating()
        defer { peer.close() }
        let authenticator = try Authenticator()
        let served = Served(authenticator, answers)
        let (client, events) = try await authConnect(peer, authenticator)
        defer { events.close() }
        #expect(served.requests == [Seen(kind: .challenge, data: Data("challenge-1")), Seen(kind: .finish, data: Data("proof"))])
        let seen = exchange.value
        #expect(seen.connect?.properties[0x15] == [.string(method)])
        #expect(seen.connect.flatMap { data($0.properties) } == .bytes(Array("hello".utf8)))
        #expect(seen.answerReason == 0x18 && data(seen.answer) == .bytes(Array("answer:challenge-1".utf8)))
        try await client.disconnect()
        client.close()
        // Closing the client closed its authenticator, which ended the loop.
        try await served.task.value
        try await peer.ok()
    }

    @Test func anAuthenticatorMayAnswerFromAnotherTask() async throws {
        let (peer, exchange) = try await authenticating()
        defer { peer.close() }
        let authenticator = try Authenticator()
        _ = Served(authenticator) { request in
            Task {
                let answer = Data("elsewhere:".utf8) + (request.kind == .challenge ? request.data ?? Data() : Data())
                #expect(throws: Never.self) { try request.respond(answer) }
            }
            return true
        }
        let (client, events) = try await authConnect(peer, authenticator)
        defer {
            client.close()
            events.close()
        }
        #expect(data(exchange.value.answer) == .bytes(Array("elsewhere:challenge-1".utf8)))
        try await client.disconnect()
    }

    @Test func aRefusedChallengeFailsTheConnect() async throws {
        let (peer, _) = try await authenticating()
        defer { peer.close() }
        let authenticator = try Authenticator()
        _ = Served(authenticator) { request in
            try request.refuse()
            return true
        }
        let failure = await mqttError { try await authConnect(peer, authenticator) }
        #expect(failure?.kind == .authenticationFailed && failure?.cause == nil)
    }

    @Test func aLoopThatStopsUnansweredIsARefusal() async throws {
        // Python's handler that returns nothing.
        let (peer, _) = try await authenticating()
        defer { peer.close() }
        let authenticator = try Authenticator()
        let served = Served(authenticator) { _ in false }
        let failure = await mqttError { try await authConnect(peer, authenticator) }
        #expect(failure?.kind == .authenticationFailed)
        #expect(failure?.cause is AuthenticatorStopped)
        try await served.task.value
    }

    @Test func aServerThatDoesNotProveItselfIsRefused() async throws {
        let (peer, _) = try await authenticating()
        defer { peer.close() }
        let authenticator = try Authenticator()
        _ = Served(authenticator) { request in
            if request.kind == .challenge {
                try request.respond(Data("answer"))
            } else {
                try request.refuse()
            }
            return true
        }
        #expect(await mqttError { try await authConnect(peer, authenticator) }?.kind == .authenticationFailed)
    }

    @Test func aRefusalForACauseFailsTheConnectWithThatCause() async throws {
        // Python's handler that raised: the connect's failure is chained to
        // it.
        struct KeyringLocked: Error {}
        let (peer, _) = try await authenticating()
        defer { peer.close() }
        let authenticator = try Authenticator()
        _ = Served(authenticator) { request in
            try request.refuse(cause: KeyringLocked())
            return true
        }
        let failure = await mqttError { try await authConnect(peer, authenticator) }
        #expect(failure?.kind == .authenticationFailed && failure?.cause is KeyringLocked)
    }

    @Test func aLoopThatThrowsIsARefusal() async throws {
        // A body that throws leaves the loop: its error is the loop's, and
        // the refusal's cause is that the loop stopped.
        struct SignerFailed: Error {}
        let (peer, _) = try await authenticating()
        defer { peer.close() }
        let authenticator = try Authenticator()
        let served = Served(authenticator) { _ in throw SignerFailed() }
        let failure = await mqttError { try await authConnect(peer, authenticator) }
        #expect(failure?.kind == .authenticationFailed && failure?.cause is AuthenticatorStopped)
        await #expect(throws: SignerFailed.self) { try await served.task.value }
    }

    @Test func aLoopWhoseTaskIsCancelledIsTheCause() async throws {
        // The loop holds the challenge unanswered and waits for the next
        // request when its task is cancelled: the challenge is refused, and
        // the cancellation is the cause.
        let (peer, _) = try await authenticating()
        defer { peer.close() }
        let authenticator = try Authenticator()
        let served = Served(authenticator) { _ in true }
        let connecting = Task { try await authConnect(peer, authenticator) }
        try await until { served.requests.count == 1 && authenticator.queue.handle.waiting == 1 }
        served.task.cancel()
        let failure = await mqttError { try await connecting.value }
        #expect(failure?.kind == .authenticationFailed && failure?.cause is CancellationError)
        await #expect(throws: CancellationError.self) { try await served.task.value }
    }

    @Test func aRequestNoLoopAnswersIsRefusedAtItsBound() async throws {
        let (peer, _) = try await authenticating()
        defer { peer.close() }
        let authenticator = try Authenticator()
        try authenticator.setBound(.milliseconds(50))
        #expect(await mqttError { try authenticator.setBound(.seconds(-1)) }?.kind == .invalidArgument)
        #expect(await mqttError { try await authConnect(peer, authenticator) }?.kind == .authenticationFailed)
    }

    @Test func withoutAnAuthenticatorTheServersChallengeFailsTheConnect() async throws {
        let (peer, _) = try await authenticating()
        defer { peer.close() }
        #expect(await mqttError { try await authConnect(peer, nil) } != nil)
    }

    @Test func aReauthenticationAsksTheSameAuthenticatorAgain() async throws {
        // The first request of a re-authentication has no data of the
        // server's: the client speaks first, and the answer is its initial
        // data.
        let (peer, exchange) = try await authenticating()
        defer { peer.close() }
        let authenticator = try Authenticator()
        let served = Served(authenticator, answers)
        let (client, events) = try await authConnect(peer, authenticator)
        defer {
            client.close()
            events.close()
        }
        served.clear()
        try await client.reauthenticate()
        #expect(
            served.requests == [
                Seen(kind: .challenge, data: nil), Seen(kind: .challenge, data: Data("challenge-2")),
                Seen(kind: .finish, data: Data("proof-2")),
            ])
        let seen = exchange.value
        #expect(seen.reauthReason == 0x19 && data(seen.reauth) == .bytes(Array("answer:first".utf8)))
        #expect(data(seen.answer2) == .bytes(Array("answer:challenge-2".utf8)))
        try await client.disconnect()
    }

    @Test func reauthenticatingWithoutAMethodIsAConfigurationError() async throws {
        let peer = try await Peer.plain()
        defer { peer.close() }
        let context = try Context(workerThreads: 1)
        let (client, events) = try await context.connect(
            peer.address, options: ConnectOptions("plain", connectTimeout: .seconds(5)))
        defer {
            client.close()
            events.close()
        }
        #expect(await mqttError { try await client.reauthenticate() }?.kind == .configuration)
    }
}
