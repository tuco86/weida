// The integration tier: raw sockets and the device, where the protocol
// header is the application's and a forwarder is two raw sockets and one
// call (the Python package's tests/integration/test_raw.py). A raw REP hands
// out the request with the tag stack the protocol put in front of it (the
// request id, with its high bit set), and an answer is sent back with that
// header on it, to the pipe the request came in on. That is what a broker
// does, and `device` does it for two raw sockets of protocols that pair.

import Foundation
import Testing
import WeidaTestSupport

@testable import WeidaNNG

@Suite(.enabled(if: integration))
struct RawTests {
    @Test func aRawRepSeesTheRequestIDACookedReqPutInFrontOfTheBody() async throws {
        let context = try Context()
        defer { context.close() }
        let raw = try RawSocket(context, protocol: .rep)
        defer { raw.close() }
        let client = try ReqSocket(context)
        defer { client.close() }
        try await connected(raw, client)
        try await client.send(Data("ping"))
        let (pipe, request) = try await raw.recv()
        // A raw receive is the body exactly as it arrived: the request id,
        // one 32-bit word with its high bit set (the end of the tag stack),
        // and the payload behind it.
        try #require(request.body.count == 4 + 4 && request.body.suffix(4) == Data("ping") && request.header.isEmpty)
        #expect(request.body.first! & 0x80 != 0)
        // The answer carries the id back, to the pipe the request came in on.
        try await raw.send(Message(request.body.prefix(4) + Data("pong")), to: pipe)
        #expect(try await client.recv() == Data("pong"))
        #expect(try raw.pipes().contains { $0.id == pipe })
    }

    @Test func aMessageGoesOutHeaderFirst() async throws {
        let context = try Context()
        defer { context.close() }
        let raw = try RawSocket(context, protocol: .rep)
        defer { raw.close() }
        let client = try ReqSocket(context)
        defer { client.close() }
        try await connected(raw, client)
        try await client.send(Data("ping"))
        let (pipe, request) = try await raw.recv()
        try await raw.send(Message(Data("pong"), header: request.body.prefix(4)), to: pipe)
        #expect(try await client.recv() == Data("pong"))
    }

    @Test func aRawSendNamesThePipeItChose() async throws {
        let context = try Context()
        defer { context.close() }
        let raw = try RawSocket(context, protocol: .push)
        defer { raw.close() }
        let pull = try PullSocket(context)
        defer { pull.close() }
        try await connected(pull, raw)
        let chosen = try await raw.send(Message(Data("task")))
        #expect(try raw.pipes().map(\.id) == [chosen])
        #expect(try await pull.recv() == Data("task"))
    }

    @Test func aRawPubSendsToEveryPipeOrAllButOne() async throws {
        let context = try Context()
        defer { context.close() }
        let raw = try RawSocket(context, protocol: .pub)
        defer { raw.close() }
        let url = try await raw.listen("tcp://127.0.0.1:0")
        let subscribers = [
            try SubSocket(context, options: SocketOptions(subscribe: [Data()])),
            try SubSocket(context, options: SocketOptions(subscribe: [Data()])),
        ]
        defer { subscribers.forEach { $0.close() } }
        for subscriber in subscribers {
            try await subscriber.dial(url)
        }
        try await untilPipes(raw, 2)
        #expect(try raw.sendToAll(Message(Data("all"))) == Broadcast(queued: 2, dropped: 0))
        let first = try #require(try raw.pipes().first)
        #expect(try raw.sendToAll(Message(Data("not the first")), excluding: first.id) == Broadcast(queued: 1, dropped: 0))
        for subscriber in subscribers {
            #expect(try await subscriber.recv() == Data("all"))
        }
        // Exactly one of the two gets the second publication: the one that
        // receives it first, and then the other has nothing queued.
        let got = try await withThrowingTaskGroup(of: (Int, Data).self) { group in
            for (index, subscriber) in subscribers.enumerated() {
                group.addTask { (index, try await subscriber.recv()) }
            }
            let first = try await group.next()!
            group.cancelAll()
            return first
        }
        #expect(got.1 == Data("not the first"))
        #expect(nngError(sync: { try subscribers[1 - got.0].recvNowait() })?.kind == .wouldBlock)
    }

    @Test func aDeviceForwardsARequestAndItsAnswerBetweenTwoRawSockets() async throws {
        let context = try Context()
        defer { context.close() }
        let front = try RawSocket(context, protocol: .rep)
        defer { front.close() }
        let back = try RawSocket(context, protocol: .req)
        defer { back.close() }
        let frontURL = try await front.listen("tcp://127.0.0.1:0")
        let backURL = try await back.listen("tcp://127.0.0.1:0")
        let forwarding = Task { try await device(front, back) }
        let client = try ReqSocket(context)
        defer { client.close() }
        let worker = try RepSocket(context)
        defer { worker.close() }
        try await client.dial(frontURL)
        try await worker.dial(backURL)
        try await untilPipes(front, 1)
        try await untilPipes(back, 1)
        try await client.send(Data("through the broker"))
        #expect(try await worker.recv() == Data("through the broker"))
        try await worker.send(Data("and back"))
        #expect(try await client.recv() == Data("and back"))
        try front.closeSocket()
        let counts = try await forwarding.value
        #expect(counts.forwarded >= 2 && counts.dropped == 0, "\(counts)")
    }

    @Test func aDeviceRefusesProtocolsThatDoNotPair() async throws {
        let context = try Context()
        defer { context.close() }
        let first = try RawSocket(context, protocol: .req)
        defer { first.close() }
        let second = try RawSocket(context, protocol: .req)
        defer { second.close() }
        #expect(await nngError { try await device(first, second) }?.kind == .notSup)
    }

    @Test func aDeviceStopsWhenItsTaskIsCancelled() async throws {
        let context = try Context()
        defer { context.close() }
        let front = try RawSocket(context, protocol: .rep)
        defer { front.close() }
        let back = try RawSocket(context, protocol: .req)
        defer { back.close() }
        let started = Box(false)
        let forwarding = Task {
            started.value = true
            return try await device(front, back)
        }
        try await until { started.value }
        forwarding.cancel()
        await #expect(throws: CancellationError.self) { try await forwarding.value }
        // Both sockets are still the caller's to use.
        #expect(try front.protocol == .rep && back.protocol == .req)
    }

    @Test func aRawSocketIsMadeOfAProtocolTheLibraryHas() async throws {
        let context = try Context()
        defer { context.close() }
        let raw = try RawSocket(context, protocol: .bus)
        defer { raw.close() }
        #expect(try raw.protocol == .bus && raw.description == "RawSocket(bus, pipes: 0)")
    }
}
