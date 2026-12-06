// The integration tier: what the server refuses after the call returned
// (the Python package's tests/integration/test_refusals.py). Publishing
// succeeds when the operation was queued for the driver, and nothing more,
// so an -ERR that leaves the connection alone arrives later and elsewhere:
// on a reader made by `refusals()`, and on the subscription it ended.

import Foundation
import Testing
import WeidaTestSupport

@testable import WeidaNATS

private let publishDenied = "-ERR 'Permissions Violation for Publish to \"secret.x\"'\r\n"
private let subscribeDenied = "-ERR 'Permissions Violation for Subscription to \"secret.>\" (sid \"1\")'\r\n"

/// The reader's next refusal, which must come.
private func next(_ refusals: Refusals, sourceLocation: SourceLocation = #_sourceLocation) async throws -> Refusal {
    try #require(await refusals.next(), "the reader ended", sourceLocation: sourceLocation)
}

@Suite(.enabled(if: integration))
struct RefusalsTests {
    @Test func aRefusedPublishArrivesOnTheReader() async throws {
        let server = try await Server.start()
        defer { server.stop() }
        let connection = try await connected(server)
        defer { connection.close() }
        let refusals = try connection.refusals()
        defer { refusals.close() }
        #expect(try refusals.tryNext() == nil, "a refusal before any")
        try await connection.publish("secret.x", Data("nope"))
        server.send(publishDenied)
        let refusal = try await next(refusals)
        #expect(refusal.kind == .permissionViolation && refusal.subject == "secret.x")
        #expect(refusal.reason.hasPrefix("Permissions Violation for Publish") && refusal.description.contains("secret.x"))
        // The connection is left alone: nothing ended.
        #expect(try connection.state.isUsable)
        try await connection.shutdown()
    }

    @Test func anInvalidSubjectNamesNoSubject() async throws {
        let server = try await Server.start()
        defer { server.stop() }
        let connection = try await connected(server)
        defer { connection.close() }
        let refusals = try connection.refusals()
        defer { refusals.close() }
        server.send("-ERR 'Invalid Subject'\r\n")
        let refusal = try await next(refusals)
        #expect(refusal.kind == .invalidSubject && refusal.subject == nil)
        try await connection.shutdown()
    }

    @Test func theSubscriptionLimitIsItsOwnKind() async throws {
        let server = try await Server.start()
        defer { server.stop() }
        let connection = try await connected(server)
        defer { connection.close() }
        let refusals = try connection.refusals()
        defer { refusals.close() }
        server.send("-ERR 'Maximum Subscriptions Exceeded'\r\n")
        #expect(try await next(refusals).kind == .subscriptionLimit)
        try await connection.shutdown()
    }

    @Test func theReaderIsAnAsyncSequenceThatEndsWithTheConnection() async throws {
        let server = try await Server.start()
        defer { server.stop() }
        let connection = try await connected(server)
        defer { connection.close() }
        let refusals = try connection.refusals()
        defer { refusals.close() }
        server.send(publishDenied)
        var seen: [RefusalKind] = []
        for try await refusal in refusals {
            seen.append(refusal.kind)
            try await connection.shutdown()
        }
        #expect(seen == [.permissionViolation])
        #expect(try await refusals.next() == nil, "after the end")
    }

    @Test func theReaderWaitsUntilItsTaskIsCancelled() async throws {
        // Python's Refusals.next(timeout): the caller cancels the waiting
        // task.
        let server = try await Server.start()
        defer { server.stop() }
        let connection = try await connected(server)
        defer { connection.close() }
        let refusals = try connection.refusals()
        defer { refusals.close() }
        let waiting = Task { try await refusals.next() }
        try await until { refusals.handle.waiting == 1 }
        waiting.cancel()
        await #expect(throws: CancellationError.self) { try await waiting.value }
        server.send(publishDenied)
        #expect(try await next(refusals).subject == "secret.x")
        try await connection.shutdown()
        #expect(try await refusals.next() == nil, "after the end")
        #expect(try refusals.tryNext() == nil, "a try after the end")
    }

    @Test func aRefusalThatEndsASubscriptionIsOnTheSubscription() async throws {
        let server = try await Server.start()
        defer { server.stop() }
        let connection = try await connected(server)
        defer { connection.close() }
        let refusals = try connection.refusals()
        defer { refusals.close() }
        let secret = try await connection.subscribe("secret.>")
        defer { secret.close() }
        #expect(try secret.sid == 1 && secret.refusal == nil, "a refusal before any")
        server.send(subscribeDenied)
        // The subscription ended, and says why.
        #expect(try await secret.next() == nil)
        let refusal = try secret.refusal
        #expect(refusal?.kind == .permissionViolation && refusal?.subject == "secret.>")
        // The connection's reader saw it too.
        #expect(try await next(refusals).subject == "secret.>")
        try await connection.shutdown()
    }

    @Test func aReaderThatFallsBehindCountsWhatItLost() async throws {
        let server = try await Server.start()
        defer { server.stop() }
        let connection = try await connected(server, ConnectOptions(refusalQueue: 1))
        defer { connection.close() }
        let refusals = try connection.refusals()
        defer { refusals.close() }
        #expect(try refusals.lost == 0)
        for _ in 0..<3 {
            server.send(publishDenied)
        }
        try await connection.flush()
        #expect(try await next(refusals).subject == "secret.x")
        #expect(try refusals.lost == 2)
        try await connection.shutdown()
    }

    @Test func aFullQueueDropsACopyAndCountsIt() async throws {
        let server = try await Server.start()
        defer { server.stop() }
        let connection = try await connected(server, ConnectOptions(subscriptionQueue: 1))
        defer { connection.close() }
        let orders = try await connection.subscribe("orders.>")
        defer { orders.close() }
        #expect(try orders.dropped == 0)
        for payload in ["0", "1", "2"] {
            server.sendMsg("orders.a", sid: orders.sid, payload)
        }
        try await connection.flush()
        // Core NATS is at-most-once: the first copy fit, the others are gone.
        #expect(try orders.dropped == 2)
        #expect(String(try await WeidaNATSTests.next(orders).payload) == "0")
        #expect(try orders.tryNext() == nil)
        try await connection.shutdown()
    }
}
