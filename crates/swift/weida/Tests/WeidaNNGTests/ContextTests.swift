// The integration tier: nng_ctx, several transactions over one socket at
// once (the Python package's tests/integration/test_contexts.py). The claim
// is the one that matters to a caller: two tasks that each hold their own
// context overlap, and each reply finds the context that asked for it,
// which is not true of the socket's implicit context, where the second
// request would have to wait.

import Foundation
import Testing
import WeidaTestSupport

@testable import WeidaNNG

@Suite(.enabled(if: integration))
struct ContextTests {
    @Test func twoContextsHaveTwoRequestsOutstandingAtOnce() async throws {
        let context = try Context()
        defer { context.close() }
        let server = try RepSocket(context)
        defer { server.close() }
        let client = try ReqSocket(context)
        defer { client.close() }
        try await connected(server, client)
        let first = try client.context()
        defer { first.close() }
        let second = try client.context()
        defer { second.close() }
        #expect(try first.id != second.id)
        // Both requests go out before either is answered, which is the
        // whole point: with one context the second send would cancel the
        // first.
        try await first.send(Data("first"))
        try await second.send(Data("second"))
        var answered: [Data: ReplyContext] = [:]
        for _ in 0..<2 {
            let transaction = try server.context()
            answered[try await transaction.recv()] = transaction
        }
        defer { answered.values.forEach { $0.close() } }
        for (body, transaction) in answered {
            try await transaction.send(Data("re:") + body)
        }
        #expect(try await first.recv() == Data("re:first"))
        #expect(try await second.recv() == Data("re:second"))
    }

    @Test func aContextThatAnswersOutOfTurnIsRefusedAndItsNeighbourIsNot() async throws {
        let context = try Context()
        defer { context.close() }
        let server = try RepSocket(context)
        defer { server.close() }
        let client = try ReqSocket(context)
        defer { client.close() }
        try await connected(server, client)
        let idle = try server.context()
        defer { idle.close() }
        #expect(await nngError { try await idle.send(Data("nobody asked")) }?.kind == .state)
        // The refusal was this context's, not the socket's.
        let working = try server.context()
        defer { working.close() }
        let asking = try client.context()
        defer { asking.close() }
        try await asking.send(Data("ping"))
        #expect(try await working.recv() == Data("ping"))
        try await working.send(Data("pong"))
        #expect(try await asking.recv() == Data("pong"))
    }

    @Test func aSurveyContextCarriesItsOwnDeadline() async throws {
        let context = try Context()
        defer { context.close() }
        let surveyor = try SurveyorSocket(context, options: SocketOptions(surveyTime: .seconds(2)))
        defer { surveyor.close() }
        let respondent = try RespondentSocket(context)
        defer { respondent.close() }
        try await connected(surveyor, respondent)
        let early = try surveyor.context()
        defer { early.close() }
        try await early.send(Data("early"))
        #expect(try await respondent.recv() == Data("early"))
        try await respondent.send(Data("here"))
        #expect(try await early.recv() == Data("here"))
        // A second survey is a second deadline, started now rather than when
        // the first one was sent.
        let late = try surveyor.context()
        defer { late.close() }
        try await late.send(Data("late"))
        #expect(try await respondent.recv() == Data("late"))
        #expect(await nngError { try await late.recv() }?.kind == .timedOut)
    }

    @Test func aRespondentAnswersOnTheContextThatReceived() async throws {
        let context = try Context()
        defer { context.close() }
        let surveyor = try SurveyorSocket(context, options: SocketOptions(surveyTime: .seconds(2)))
        defer { surveyor.close() }
        let respondent = try RespondentSocket(context)
        defer { respondent.close() }
        try await connected(surveyor, respondent)
        try await surveyor.send(Data("question"))
        let answering = try respondent.context()
        defer { answering.close() }
        #expect(try await answering.recv() == Data("question"))
        try await answering.send(Data("answer"))
        #expect(try await surveyor.recv() == Data("answer"))
    }

    @Test func twoTasksRunTwoTransactionsOnOneSocketAContextEach() async throws {
        let context = try Context()
        defer { context.close() }
        let server = try RepSocket(context)
        defer { server.close() }
        let client = try ReqSocket(context)
        defer { client.close() }
        try await connected(server, client)
        let replies = try await withThrowingTaskGroup(of: String?.self) { group in
            for _ in 0..<2 {
                group.addTask {
                    let transaction = try server.context()
                    defer { transaction.close() }
                    let body = try await transaction.recv()
                    try await transaction.send(Data("re:") + body)
                    return nil
                }
            }
            for question in ["one", "two"] {
                group.addTask {
                    let transaction = try client.context()
                    defer { transaction.close() }
                    try await transaction.send(Data(question))
                    return String(decoding: try await transaction.recv(), as: UTF8.self)
                }
            }
            var replies: [String] = []
            for try await reply in group {
                if let reply {
                    replies.append(reply)
                }
            }
            return replies
        }
        #expect(replies.sorted() == ["re:one", "re:two"])
    }

    @Test func theImplicitContextIsTheOneTheSocketsOwnSendAndRecvUse() async throws {
        let context = try Context()
        defer { context.close() }
        let server = try RepSocket(context)
        defer { server.close() }
        let client = try ReqSocket(context)
        defer { client.close() }
        try await connected(server, client)
        let implicit = try client.implicitContext()
        defer { implicit.close() }
        try await client.send(Data("ping"))
        let serving = try server.implicitContext()
        defer { serving.close() }
        #expect(try await serving.recv() == Data("ping"))
        try await server.send(Data("pong"))
        // The reply to the socket's own request.
        #expect(try await implicit.recv() == Data("pong"))
    }
}
