// The integration tier: the target's own client against its own server on
// loopback, plain HTTP/1.1 (the Python package's
// tests/integration/test_asyncio.py and test_sync.py: Swift has one
// surface, so a case both have is one test here).

import Foundation
import Testing
import WeidaTestSupport

@testable import WeidaHTTP

@Suite(.enabled(if: integration))
struct ExchangeTests {
    @Test func aPlainRequestReadsBackItsHeadFieldsAndBody() async throws {
        let app = try await App.start()
        let client = try Client()
        defer { client.close() }
        let response = try await client.request(.get, app.base + "/three", headers: Fields(("x-extra", "1")))
        defer { response.close() }
        #expect(response.status == .ok && response.version == .http11)
        let expected = ["x-method": "GET", "x-path": "/three", "x-version": "HTTP/1.1", "x-scheme": "http", "content-length": "3"]
        for (name, value) in expected {
            #expect(response.headers[name] == value, "\(name)")
        }
        #expect(response.headers.contains("date"))
        #expect(response.contentLength == 3)
        #expect(try await response.read(max: 1024) == Data("abc"))
        try await app.stop()
    }

    @Test func aMegabytePostedIsEchoedAndARequestFieldComesBack() async throws {
        let app = try await App.start()
        let client = try Client()
        defer { client.close() }
        let sent = pattern(1 << 20)
        let response = try await client.request(.post, app.base + "/echo", headers: Fields(("x-in", "hello")), body: sent)
        defer { response.close() }
        #expect(response.headers["x-out"] == "hello")
        #expect(try await response.read(max: 2 << 20) == sent)
        try await app.stop()
    }

    @Test func aBodyIsAStreamOfChunksEndingWithTrailers() async throws {
        let app = try await App.start()
        let client = try Client()
        defer { client.close() }
        let response = try await client.request(.get, app.base + "/stream")
        defer { response.close() }
        #expect(response.contentLength == nil, "a response with no length declares none")
        #expect(try response.trailers == nil, "no trailers before the end")
        var all = Data()
        for try await chunk in response {
            #expect(!chunk.isEmpty)
            all += chunk
        }
        #expect(all == Data("onetwothree"))
        #expect(try response.trailers == Fields(("x-end", "done")))
        for try await chunk in response.body {
            Issue.record("an ended body yields \(chunk)")
        }
        #expect(try await response.body.next() == nil, "next() after the end")
        try await app.stop()
    }

    @Test func aStreamedUploadCarriesItsTrailersToTheServer() async throws {
        let app = try await App.start()
        let client = try Client()
        defer { client.close() }
        let request = try await client.open(.put, app.base + "/trailers", headers: Fields(("content-type", "application/octet-stream")))
        defer { request.close() }
        for part in [Data("part one "), Data(), pattern(100_000)] {
            try await request.write(part)
        }
        let response = try await request.finish(trailers: Fields(("x-in", "from the client")))
        defer { response.close() }
        #expect(response.status == .ok)
        #expect(try await response.read(max: 100) == Data("from the client"))
        let late = await httpError { try await request.write(Data("late")) }
        #expect(late?.kind == .connectionClosed, "a write after the finish")
        try await app.stop()
    }

    @Test func aStreamedUploadWithoutTrailers() async throws {
        let app = try await App.start()
        let client = try Client()
        defer { client.close() }
        let request = try await client.open(.post, app.base + "/echo")
        try await request.write(Data("abc"))
        let response = try await request.finish()
        request.close()
        defer { response.close() }
        #expect(try await response.read(max: 100) == Data("abc"))
        try await app.stop()
    }

    @Test func aBodyPastTheCapIsRefusedWithTheCapRecorded() async throws {
        let app = try await App.start()
        let client = try Client()
        defer { client.close() }
        let response = try await client.request(.get, app.base + "/stream")
        defer { response.close() }
        let failure = await httpError { try await response.read(max: 4) }
        #expect(failure?.kind == .tooLarge && failure?.max == 4)
        try await app.stop()
    }

    @Test func aDeclaredLengthPastTheCapIsRefusedBeforeAnythingIsRead() async throws {
        let app = try await App.start()
        let client = try Client()
        defer { client.close() }
        let response = try await client.request(.post, app.base + "/echo", body: pattern(1000))
        defer { response.close() }
        let failure = await httpError { try await response.read(max: 10) }
        #expect(failure?.kind == .tooLarge && failure?.max == 10)
        try await app.stop()
    }

    @Test func noCapIsAskedForByName() async throws {
        let app = try await App.start()
        let client = try Client()
        defer { client.close() }
        let response = try await client.request(.post, app.base + "/echo", body: pattern(5000))
        defer { response.close() }
        #expect(try await response.read(max: nil) == pattern(5000))
        try await app.stop()
    }

    @Test func aNegativeCapIsRefusedAndLeavesTheBodyAlone() async throws {
        let app = try await App.start()
        let client = try Client()
        defer { client.close() }
        let response = try await client.request(.post, app.base + "/echo", body: pattern(500))
        defer { response.close() }
        #expect(await httpError { try await response.read(max: -1) }?.kind == .invalidArgument)
        #expect(try await response.read(max: 500) == pattern(500))
        try await app.stop()
    }

    @Test func aReadAfterSomeChunksCollectsTheRestAndLosesNoByte() async throws {
        let app = try await App.start()
        let client = try Client()
        defer { client.close() }
        let response = try await client.request(.post, app.base + "/echo", body: pattern(300_000))
        defer { response.close() }
        let first = try #require(try await response.body.next())
        let rest = try await response.read(max: 1 << 20)
        #expect(first + rest == pattern(300_000))
        try await app.stop()
    }

    @Test func aCapCountsTheChunksAlreadyTaken() async throws {
        let app = try await App.start()
        let client = try Client()
        defer { client.close() }
        let response = try await client.request(.post, app.base + "/echo", body: pattern(300_000))
        defer { response.close() }
        let taken = try #require(try await response.body.next())
        #expect(await httpError { try await response.read(max: taken.count + 10) }?.kind == .tooLarge)
        try await app.stop()
    }

    @Test func aStatusAndAMethodAreWhatThePeerWrote() async throws {
        let app = try await App.start()
        let client = try Client()
        defer { client.close() }
        let (missing, body) = try await get(client, app.base + "/nowhere")
        #expect(missing.status == .notFound && !missing.status.isSuccess && body.isEmpty)
        #expect(missing.contentLength == 0)
        let head = try await client.request(.head, app.base + "/three")
        defer { head.close() }
        #expect(head.status == .ok && head.headers["x-method"] == "HEAD")
        #expect(try await head.read(max: 10).isEmpty)
        try await app.stop()
    }

    @Test func anExchangeNobodyAnswersIsAnswered500() async throws {
        let app = try await App.start()
        let client = try Client()
        defer { client.close() }
        #expect(try await get(client, app.base + "/forget").0.status == .internalServerError)
        try await app.stop()
    }

    @Test func aStatusTheLibraryRefusesFailsTheRespondAndSpendsTheExchange() async throws {
        let app = try await App.start()
        let client = try Client()
        defer { client.close() }
        #expect(try await get(client, app.base + "/refuse").0.status == .internalServerError)
        try await until { app.refused.withLock { $0 } != nil }
        let outcome = app.refused.withLock { $0 }
        if case .failure(let failure) = outcome {
            #expect(failure.kind == .protocolError)
        } else {
            Issue.record("the respond of 1000 succeeded")
        }
        #expect(try await get(client, app.base + "/nowhere").0.status == .notFound, "after it")
        try await app.stop()
    }

    @Test func anExchangeIsAnsweredOnce() async throws {
        let server = try Server()
        defer { server.close() }
        let address = try await server.bindTCP("127.0.0.1:0")
        let client = try Client()
        defer { client.close() }
        let request = Task { try await client.request(.get, "http://\(address)/") }
        let exchange = try await server.accept()
        defer { exchange.close() }
        #expect(exchange.method == .get && exchange.path == "/" && exchange.scheme == "http" && exchange.version == .http11)
        #expect(exchange.peer.hasPrefix("127.0.0.1:") && exchange.authority == address.description)
        #expect(address.host == "127.0.0.1" && address.port != 0)
        try await exchange.respond(.noContent)
        #expect(await httpError { try await exchange.respond(.ok) }?.kind == .closed, "a second answer")
        #expect(await httpError { try await exchange.respondStream(.ok) }?.kind == .closed, "a second answer as a stream")
        let response = try await request.value
        response.close()
        #expect(response.status == .noContent)
        try await server.shutdown()
    }

    @Test func aStatusTheABICannotCarryIsRefusedBeforeTheRespond() async throws {
        let server = try Server()
        defer { server.close() }
        let address = try await server.bindTCP("127.0.0.1:0")
        let client = try Client()
        defer { client.close() }
        let request = Task { try await client.request(.get, "http://\(address)/") }
        let exchange = try await server.accept()
        defer { exchange.close() }
        #expect(await httpError { try await exchange.respond(70000) }?.kind == .invalidArgument)
        #expect(await httpError { try await exchange.respondStream(-1) }?.kind == .invalidArgument)
        try await exchange.respond(.ok, body: Data("still mine"))
        let response = try await request.value
        defer { response.close() }
        #expect(try await response.read(max: 100) == Data("still mine"))
        try await server.shutdown()
    }

    @Test func fiftyRequestsInFlightFromFiftyTasksAreEachAnswered() async throws {
        // One client serves every task (Python: fifty tasks of the asyncio
        // surface, eight threads of the blocking one).
        let app = try await App.start()
        let client = try Client()
        defer { client.close() }
        try await withThrowingTaskGroup(of: (Int, Data).self) { group in
            for n in 0..<50 {
                group.addTask {
                    let response = try await client.request(.post, app.base + "/echo", body: pattern(1000 + n))
                    defer { response.close() }
                    return (n, try await response.read(max: 1 << 20))
                }
            }
            for try await (n, echoed) in group {
                #expect(echoed == pattern(1000 + n), "request \(n)")
            }
        }
        try await app.stop()
    }

    @Test func shuttingTheServerDownEndsTheIterationAndRefusesAccept() async throws {
        let app = try await App.start()
        try await app.stop()
        #expect(await httpError { try await app.server.accept() }?.kind == .closed, "stop() closed it too")
        let server = try Server()
        defer { server.close() }
        _ = try await server.bindTCP("127.0.0.1:0")
        try await server.shutdown()
        #expect(await httpError { try await server.accept() }?.kind == .connectionClosed)
        for try await exchange in server {
            Issue.record("after the shutdown: \(exchange)")
        }
    }

    @Test func aConnectToAPortNobodyListensOnFailsWithTheTransport() async throws {
        let client = try Client()
        defer { client.close() }
        let port = try freePort()
        let failure = await httpError { try await client.request(.get, "http://127.0.0.1:\(port)/") }
        #expect(failure?.kind == .io && failure?.osCode != nil)
    }

    @Test func aClientIsUsableAfterAFailureAndAfterARefusal() async throws {
        let app = try await App.start()
        let client = try Client()
        defer { client.close() }
        #expect(await httpError { try await client.request(.get, "ftp://x/") }?.kind == .invalidURL)
        #expect(await httpError { try await client.request(.connect, app.base) }?.kind == .unsupported)
        let port = try freePort()
        #expect(await httpError { try await client.request(.get, "http://127.0.0.1:\(port)/") }?.kind == .io)
        #expect(try await get(client, app.base + "/three").0.status == .ok)
        try await app.stop()
    }

    @Test func connectionsAreReusedAndReleasedWithTheBody() async throws {
        let app = try await App.start()
        let client = try Client()
        defer { client.close() }
        for _ in 0..<5 {
            #expect(try await get(client, app.base + "/three").1 == Data("abc"))
        }
        // A body closed unread releases its connection.
        for _ in 0..<3 {
            try await client.request(.get, app.base + "/three").close()
        }
        #expect(try await get(client, app.base + "/three").0.status == .ok)
        try await app.stop()
    }

    @Test func theRequestHeadIsWhatTheClientWrote() async throws {
        let server = try Server()
        defer { server.close() }
        let address = try await server.bindTCP("127.0.0.1:0")
        var headers = Fields(("X-A", "1"), ("x-a", "2"))
        try headers.add("authorization", "Bearer secret", sensitive: true)
        let client = try Client()
        defer { client.close() }
        let sent = headers
        let request = Task { try await client.request("PROPFIND", "http://\(address)/a/b?c=d", headers: sent, body: Data("body")) }
        let exchange = try await server.accept()
        defer { exchange.close() }
        #expect(exchange.method == "PROPFIND" && exchange.path == "/a/b?c=d" && exchange.scheme == "http")
        #expect(exchange.headers.values("x-a") == ["1", "2"])
        #expect(exchange.headers["authorization"] == "Bearer secret" && !exchange.headers.contains("host"))
        #expect(exchange.contentLength == 4)
        #expect(try await exchange.read(max: 100) == Data("body"))
        try await exchange.respond(.ok)
        try await request.value.close()
        try await server.shutdown()
    }
}
