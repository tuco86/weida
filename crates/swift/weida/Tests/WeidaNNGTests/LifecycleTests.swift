// The integration tier: how things end (the Python package's
// tests/integration/test_lifecycle.py): a context's shutdown and the
// sockets it reports, a handle closed under a wait, a socket's protocol and
// its description, and the values that outlive the one they were made from.

import Foundation
import Testing
import WeidaTestSupport

@testable import WeidaNNG

@Suite(.enabled(if: integration))
struct LifecycleTests {
    @Test func aShutdownReportsTheSocketsStillOpenAndRefusesNewOnes() async throws {
        let context = try Context(closeBudget: .milliseconds(50))
        defer { context.close() }
        let open = try PullSocket(context)
        defer { open.close() }
        #expect(try context.socketCount == 1 && !context.isClosed)
        // The socket this test holds outlived the budget.
        #expect(try await context.shutdown() == 1)
        #expect(context.isClosed)
        // A second shutdown answers the first's number.
        #expect(try await context.shutdown() == 1)
        let refused = nngError(sync: { try PushSocket(context) })
        #expect(refused?.kind == .objectClosed && refused?.code == .objectClosed)
        #expect(context.description.hasPrefix("Context(closed"))
        // The socket made before is still an object.
        #expect(try open.protocol == .pull)
    }

    @Test func aShutdownWithEverySocketClosedReportsNone() async throws {
        let context = try Context()
        defer { context.close() }
        try PullSocket(context).close()
        #expect(try await context.shutdown() == 0)
    }

    @Test func aClosedContextHasNoShutdownLeft() async throws {
        let context = try Context()
        context.close()
        #expect(await nngError { try await context.shutdown() }?.kind == .closed)
    }

    @Test func aContextClosedFirstDoesNotEndTheSocketsMadeFromIt() async throws {
        let context = try Context()
        let server = try RepSocket(context)
        defer { server.close() }
        let client = try ReqSocket(context)
        defer { client.close() }
        try await connected(server, client)
        context.close()
        try await client.send(Data("still here"))
        #expect(try await server.recv() == Data("still here"))
    }

    @Test func aClosedSocketSaysSoOnEveryCallThatWaits() async throws {
        let context = try Context()
        defer { context.close() }
        let socket = try Pair0Socket(context)
        defer { socket.close() }
        try socket.closeSocket()
        #expect(await nngError { try await socket.recv() }?.kind == .objectClosed)
        #expect(await nngError { try await socket.send(Data("to nobody")) }?.kind == .objectClosed)
        #expect(await nngError { try await socket.listen("tcp://127.0.0.1:0") }?.kind == .objectClosed)
        try socket.closeSocket()
    }

    @Test func aCloseEndsTheWaitOfASuspendedTaskWithClosed() async throws {
        let context = try Context()
        defer { context.close() }
        let socket = try PullSocket(context)
        let receiving = Task { try await socket.recv() }
        try await until { socket.handle.waiting == 1 }
        socket.close()
        #expect(await nngError { try await receiving.value }?.kind == .closed)
    }

    @Test func aContextObjectIsNamedAndCounted() async throws {
        let context = try Context()
        defer { context.close() }
        let client = try ReqSocket(context)
        defer { client.close() }
        let first = try client.context()
        let second = try client.context()
        defer { second.close() }
        #expect(try first.description == "ReqContext(id: \(first.id))" && first.id != second.id)
        let replier = try RepSocket(context)
        defer { replier.close() }
        let surveyor = try SurveyorSocket(context)
        defer { surveyor.close() }
        let respondent = try RespondentSocket(context)
        defer { respondent.close() }
        let replying = try replier.context()
        defer { replying.close() }
        let survey = try surveyor.context()
        defer { survey.close() }
        let responding = try respondent.context()
        defer { responding.close() }
        #expect(replying.description.hasPrefix("ReplyContext(") && survey.description.hasPrefix("SurveyContext("))
        #expect(responding.description.hasPrefix("ReplyContext("))
        first.close()
        #expect(first.description == "ReqContext(closed)" && nngError(sync: { try first.id })?.kind == .closed)
    }

    @Test func theCountersTheLibraryKeepsStartAtZero() async throws {
        let context = try Context()
        defer { context.close() }
        let rep = try RepSocket(context)
        defer { rep.close() }
        let respondent = try RespondentSocket(context)
        defer { respondent.close() }
        let surveyor = try SurveyorSocket(context)
        defer { surveyor.close() }
        let pair = try Pair1Socket(context)
        defer { pair.close() }
        let sub = try SubSocket(context)
        defer { sub.close() }
        #expect(try rep.dropped == 0 && respondent.dropped == 0 && surveyor.discardedLate == 0)
        #expect(try pair.droppedOverTTL == 0 && sub.discarded == 0)
    }

    @Test func theReadingsOfTheProtocolsAreTheOptionsInForce() async throws {
        let context = try Context()
        defer { context.close() }
        let options = SocketOptions(resendTime: .seconds(7), maxTTL: 4, surveyTime: .milliseconds(1500))
        let req = try ReqSocket(context, options: options)
        defer { req.close() }
        let surveyor = try SurveyorSocket(context, options: options)
        defer { surveyor.close() }
        let pair = try Pair1Socket(context, options: options)
        defer { pair.close() }
        #expect(try req.resendTime == .seconds(7))
        #expect(try surveyor.surveyTime == .milliseconds(1500))
        #expect(try pair.maxTTL == 4)
    }

    @Test func aCancelledReceiveOnAContextLeavesItUsable() async throws {
        let context = try Context()
        defer { context.close() }
        let server = try RepSocket(context)
        defer { server.close() }
        let client = try ReqSocket(context)
        defer { client.close() }
        try await connected(server, client)
        let receiving = try server.context()
        defer { receiving.close() }
        let waiting = Task { try await receiving.recv() }
        try await until { receiving.handle.waiting == 1 }
        waiting.cancel()
        await #expect(throws: CancellationError.self) { try await waiting.value }
        let asking = try client.context()
        defer { asking.close() }
        try await asking.send(Data("after the cancel"))
        #expect(try await receiving.recv() == Data("after the cancel"))
        try await receiving.send(Data("answered"))
        #expect(try await asking.recv() == Data("answered"))
    }

    @Test func closingAContextEndsItsWaitWithClosed() async throws {
        let context = try Context()
        defer { context.close() }
        let server = try RepSocket(context)
        defer { server.close() }
        let transaction = try server.context()
        let waiting = Task { try await transaction.recv() }
        try await until { transaction.handle.waiting == 1 }
        transaction.close()
        #expect(await nngError { try await waiting.value }?.kind == .closed)
    }

    @Test func aCancelledShutdownIsTriedOnceAndAbandoned() async throws {
        let context = try Context(closeBudget: .seconds(60))
        defer { context.close() }
        let open = try PullSocket(context)
        defer { open.close() }
        let shutting = Task {
            withUnsafeCurrentTask { $0?.cancel() }
            return try await context.shutdown()
        }
        await #expect(throws: CancellationError.self) { try await shutting.value }
        // The shutdown began: the context admits nothing more, and a second
        // shutdown says it never finished.
        #expect(context.isClosed && nngError(sync: { try PullSocket(context) })?.kind == .objectClosed)
        #expect(await nngError { try await context.shutdown() }?.kind == .closed)
    }
}
