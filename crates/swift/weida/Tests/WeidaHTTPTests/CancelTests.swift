// The integration tier: waits whose task is cancelled, handles closed under
// a wait, and many waits at once (the Python package's
// tests/integration/test_cancel.py and the deadlines of test_sync.py). A
// test acts on a wait only once it is suspended on its handle (`until {
// handle.waiting == 1 }`), and a peer withholds what the wait waits for
// until then, so each outcome is certain; no test has a clock.

import Foundation
import Testing
import WeidaTestSupport

@testable import WeidaHTTP

/// A server on loopback and its base URL.
func boundServer() async throws -> (Server, String) {
    let server = try Server()
    let address = try await server.bindTCP("127.0.0.1:0")
    return (server, "http://\(address)")
}

/// Answers the first exchange of `server` with "first", then "second" once
/// `release` holds.
func heldStream(_ server: Server, release: Box<Bool>) -> Task<Void, any Error> {
    Task {
        let exchange = try await server.accept()
        defer { exchange.close() }
        let writer = try await exchange.respondStream(.ok)
        defer { writer.close() }
        try await writer.write(Data("first"))
        try await until { release.value }
        try await writer.write(Data("second"))
        try await writer.finish()
    }
}

/// Runs `wait` in a task of its own, cancels it once it is suspended on
/// `handle`, and returns what it threw.
func cancelled<T: Sendable>(
    on handle: Handle, _ wait: @escaping @Sendable () async throws -> T
) async throws -> (any Error)? {
    let task = Task { try await wait() }
    try await until { handle.waiting == 1 }
    task.cancel()
    do {
        _ = try await task.value
        return nil
    } catch {
        return error
    }
}

@Suite(.enabled(if: integration))
struct CancelTests {
    @Test func aCancelledReceiveOfAChunkLosesNothing() async throws {
        let (server, base) = try await boundServer()
        defer { server.close() }
        let release = Box(false)
        let served = heldStream(server, release: release)
        let client = try Client()
        defer { client.close() }
        let response = try await client.request(.get, base + "/")
        defer { response.close() }
        #expect(try await response.body.next() == Data("first"))
        for _ in 0..<3 {
            let failure = try await cancelled(on: response.body.handle) { try await response.body.next() }
            #expect(failure is CancellationError, "\(String(describing: failure))")
        }
        release.value = true
        #expect(try await response.body.next() == Data("second"))
        #expect(try await response.body.next() == nil)
        try await served.value
        try await server.shutdown()
    }

    @Test func aReceiveWhoseTaskIsCancelledLeavesTheBodyToRead() async throws {
        let (server, base) = try await boundServer()
        defer { server.close() }
        let release = Box(false)
        let served = heldStream(server, release: release)
        let client = try Client()
        defer { client.close() }
        let response = try await client.request(.get, base + "/")
        defer { response.close() }
        _ = try await response.body.next()
        let failure = try await cancelled(on: response.body.handle) { try await response.body.next() }
        #expect(failure is CancellationError)
        release.value = true
        #expect(try await response.read(max: 100) == Data("second"))
        try await served.value
        try await server.shutdown()
    }

    @Test func aCancelledAcceptLosesNothing() async throws {
        let (server, base) = try await boundServer()
        defer { server.close() }
        for _ in 0..<3 {
            let failure = try await cancelled(on: server.handle) { try await server.accept() }
            #expect(failure is CancellationError, "\(String(describing: failure))")
        }
        let client = try Client()
        defer { client.close() }
        let request = Task { try await client.request(.get, base + "/") }
        let exchange = try await server.accept()
        try await exchange.respond(.ok, body: Data("found"))
        exchange.close()
        let response = try await request.value
        defer { response.close() }
        #expect(try await response.read(max: 10) == Data("found"))
        try await server.shutdown()
    }

    @Test func anAcceptOfACancelledTaskLosesNothing() async throws {
        // A task cancelled already tries once and does not wait.
        let (server, base) = try await boundServer()
        defer { server.close() }
        let ended = Task {
            withUnsafeCurrentTask { $0?.cancel() }
            return try await server.accept()
        }
        await #expect(throws: CancellationError.self) { try await ended.value }
        let client = try Client()
        defer { client.close() }
        let request = Task { try await client.request(.get, base + "/") }
        let exchange = try await server.accept()
        try await exchange.respond(.ok, body: Data("late"))
        exchange.close()
        let response = try await request.value
        defer { response.close() }
        #expect(try await response.read(max: 10) == Data("late"))
        try await server.shutdown()
    }

    @Test func aCancelledRequestLeavesTheClientUsable() async throws {
        let (server, base) = try await boundServer()
        defer { server.close() }
        let client = try Client()
        defer { client.close() }
        let slow = Task { try await client.request(.get, base + "/") }
        let held = try await server.accept()  // the server has the request and says nothing
        try await until { client.handle.waiting == 1 }
        slow.cancel()
        await #expect(throws: CancellationError.self) { try await slow.value }
        held.close()

        let follow = Task { try await client.request(.get, base + "/") }
        let exchange = try await server.accept()
        try await exchange.respond(.ok, body: Data("served"))
        exchange.close()
        let response = try await follow.value
        defer { response.close() }
        #expect(try await response.read(max: 10) == Data("served"))
        try await server.shutdown()
    }

    @Test func aRequestWhoseTaskIsCancelledIsAbandonedAndTheClientServesOn() async throws {
        // The server answers the abandoned request after the client gave up
        // on it (its connection may be gone: the answer may fail), then
        // serves the next one.
        let (server, base) = try await boundServer()
        defer { server.close() }
        let client = try Client()
        defer { client.close() }
        let accepted = Box(false)
        let release = Box(false)
        let serving = Task {
            let first = try await server.accept()
            accepted.value = true
            try await until { release.value }
            try? await first.respond(.ok, body: Data("too late"))
            first.close()
            for try await exchange in server {
                defer { exchange.close() }
                try await exchange.respond(.ok, body: Data("served"))
            }
        }
        let abandoned = Task { try await client.request(.get, base + "/") }
        try await until { accepted.value && client.handle.waiting == 1 }
        abandoned.cancel()
        await #expect(throws: CancellationError.self) { try await abandoned.value }
        release.value = true
        #expect(try await get(client, base + "/").1 == Data("served"))
        try await server.shutdown()
        try await serving.value
    }

    @Test func aCallerWhoStopsWaitingLeavesTheRequestRunning() async throws {
        // Python's wait_for(shield(request)): a caller that stops waiting
        // without cancelling the request's task leaves the request running.
        let (server, base) = try await boundServer()
        defer { server.close() }
        let client = try Client()
        defer { client.close() }
        let request = Task { try await client.request(.get, base + "/") }
        let exchange = try await server.accept()
        defer { exchange.close() }
        let waited = Task { try await Task.sleep(for: .seconds(3600)) }
        waited.cancel()
        _ = await waited.result  // the caller's own wait ended, the request's did not
        try await exchange.respond(.ok, body: Data("x"))
        let response = try await request.value
        response.close()
        #expect(response.status == .ok)
        try await server.shutdown()
    }

    @Test func aServerShutDownUnderAWaitingIterationEndsIt() async throws {
        let (server, _) = try await boundServer()
        defer { server.close() }
        let drained = Task {
            var all: [Exchange] = []
            for try await exchange in server {
                all.append(exchange)
            }
            return all.count
        }
        try await until { server.handle.waiting == 1 }
        try await server.shutdown()
        #expect(try await drained.value == 0)
    }

    @Test func closingAHandleEndsTheWaitsOnItWithClosed() async throws {
        // B-403: as in JavaScript, the JVM and Go, where Python and BEAM let
        // such a wait outlive the drop.
        let (server, _) = try await boundServer()
        let accepting = Task { try await server.accept() }
        try await until { server.handle.waiting == 1 }
        server.close()
        #expect(await httpError { try await accepting.value }?.kind == .closed, "an accept")

        let (other, base) = try await boundServer()
        defer { other.close() }
        let release = Box(false)
        let served = heldStream(other, release: release)
        let client = try Client()
        let response = try await client.request(.get, base + "/")
        _ = try await response.body.next()
        let receiving = Task { try await response.body.next() }
        try await until { response.body.handle.waiting == 1 }
        response.close()
        #expect(await httpError { try await receiving.value }?.kind == .closed, "a receive")
        release.value = true
        _ = await served.result  // the abandoned body may fail the server's write

        let waiting = Task { try await client.request(.get, base + "/") }
        let held = try await other.accept()  // the server has the request and says nothing
        try await until { client.handle.waiting == 1 }
        client.close()
        #expect(await httpError { try await waiting.value }?.kind == .closed, "a request")
        held.close()  // answered 500, so the shutdown has nothing in flight to wait for
        try await other.shutdown()
    }

    @Test func twoHundredRequestsInFlightAllFinish() async throws {
        // Every request waits for a reply the server of this process has to
        // make, and the server's own waits are as many. No assertion about
        // time: it ends or it hangs.
        let app = try await App.start()
        let client = try Client()
        defer { client.close() }
        try await withThrowingTaskGroup(of: (Int, Data).self) { group in
            for n in 0..<200 {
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

    @Test func aHundredTakesWaitingLeaveRoomForTheNext() async throws {
        // A hundred response bodies each wait for a chunk, and then a second
        // server has to accept one request, a take that starts only now. No
        // assertion about time: it ends or it hangs.
        let (server, base) = try await boundServer()
        defer { server.close() }
        let release = Box(false)
        let serving = Task {
            try await withThrowingTaskGroup(of: Void.self) { handlers in
                for try await exchange in server {
                    handlers.addTask {
                        defer { exchange.close() }
                        let writer = try await exchange.respondStream(.ok)
                        defer { writer.close() }
                        try await until { release.value }
                        try await writer.write(Data("x"))
                        try await writer.finish()
                    }
                }
                try await handlers.waitForAll()
            }
        }
        let client = try Client()
        defer { client.close() }
        var responses: [Response] = []
        for _ in 0..<100 {
            responses.append(try await client.request(.get, base + "/hold"))
        }
        let bodies = responses.map(\.body)
        let takes = bodies.map { body in Task { try await body.next() } }
        try await until { bodies.reduce(0) { $0 + $1.handle.waiting } == 100 }

        let (other, otherBase) = try await boundServer()
        defer { other.close() }
        let quick = Task { try await client.request(.get, otherBase + "/quick") }
        let exchange = try await other.accept()
        try await exchange.respond(.ok, body: Data("ok"))
        exchange.close()
        let answered = try await quick.value
        answered.close()
        #expect(answered.status == .ok)
        try await other.shutdown()

        release.value = true
        for (i, take) in takes.enumerated() {
            #expect(try await take.value == Data("x"), "take \(i)")
            bodies[i].close()
        }
        try await server.shutdown()
        try await serving.value
    }
}
