// The integration tier: split(), a send and a receive in flight at once on
// the two halves of one socket's connections (the Python package's
// tests/integration/test_split.py and the JVM and Go packages' additions).

import Foundation
import Testing
import WeidaTestSupport

@testable import WeidaZMQ

@Suite(.enabled(if: integration))
struct SplitTests {
    @Test func aDealerSendsWhileItsReceiveIsParked() async throws {
        let context = try Context()
        let server = try RouterSocket(context)
        defer { server.close() }
        _ = try await server.bind("inproc://split-dealer")
        let client = try DealerSocket(context)
        try await client.connect("inproc://split-dealer")
        let (send, recv) = try await client.split()
        defer { send.close(); recv.close() }
        let parked = Task { try await recv.recv() }
        try await untilParked(recv)
        try await send.send(frames("ask"))
        let asked = try await server.recv()
        #expect(asked[1] == Data("ask"))
        _ = try await server.send(try Multipart([asked[0], Data("answer")]))
        #expect(try await parked.value == frames("answer"))
    }

    @Test func pairHalvesCrossAtOnce() async throws {
        // Two PAIR sockets, each split, both directions in flight together.
        let context = try Context()
        let left = try PairSocket(context)
        _ = try await left.bind("inproc://split-pair")
        let right = try PairSocket(context)
        try await right.connect("inproc://split-pair")
        let (leftSend, leftRecv) = try await left.split()
        let (rightSend, rightRecv) = try await right.split()
        defer { [leftSend, leftRecv, rightSend, rightRecv].forEach { $0.close() } }
        let atLeft = Task { try await leftRecv.recv() }
        let atRight = Task { try await rightRecv.recv() }
        async let toRight: Void = leftSend.send(frames("to-right"))
        async let toLeft: Void = rightSend.send(frames("to-left"))
        _ = try await (toRight, toLeft)
        #expect(try await atRight.value == frames("to-right"))
        #expect(try await atLeft.value == frames("to-left"))
    }

    @Test func anXPubPublishesWhileSubscriptionsArrive() async throws {
        let context = try Context()
        let publisher = try XPubSocket(context)
        let bound = try await publisher.bind("inproc://split-xpub")
        let subscriber = try SubSocket(context)
        defer { subscriber.close() }
        try await subscriber.subscribe(Data("topic"))
        try await subscriber.connect(bound)
        let (publish, events) = try await publisher.split()
        defer { publish.close(); events.close() }
        #expect(try await events.recv() == frames("\u{01}topic"))
        #expect(try await publish.send(frames("topic", "body")).delivered == 1)
        #expect(try await publish.subscriberCount() == 1)
        #expect(try await subscriber.recv() == frames("topic", "body"))
    }

    @Test func anXSubSendsItsSubscriptionsFromItsSendingHalf() async throws {
        let context = try Context()
        let publisher = try XPubSocket(context)
        defer { publisher.close() }
        let bound = try await publisher.bind("inproc://split-xsub")
        let xsub = try XSubSocket(context)
        try await xsub.connect(bound)
        let (send, recv) = try await xsub.split()
        defer { send.close(); recv.close() }
        try await send.subscribe(Data("topic"))
        #expect(try await publisher.recv() == frames("\u{01}topic"))
        #expect(try await send.subscriptions() == [Data("topic")])
        try await publishedOnce(publisher, frames("topic", "body"))
        #expect(try await recv.recv() == frames("topic", "body"))
    }

    @Test func aRouterSplitsIntoHalvesThatKnowItsPeers() async throws {
        let context = try Context()
        let router = try RouterSocket(context)
        let bound = try await router.bind("inproc://split-router")
        var options = SocketOptions()
        try options.set("ZMQ_ROUTING_ID", .bytes(Data("worker-7")))
        let dealer = try DealerSocket(context, options: options)
        defer { dealer.close() }
        try await dealer.connect(bound)
        let (send, recv) = try await router.split()
        defer { send.close(); recv.close() }
        try await dealer.send(frames("hello"))
        #expect(try await recv.recv() == frames("worker-7", "hello"))
        #expect(try await send.routingKeys().map(\.key) == [Data("worker-7")])
        #expect(try await recv.routingKeys().map(\.key) == [Data("worker-7")])
        #expect(try await send.send(frames("worker-7", "back")) == .queued)
        #expect(try await dealer.recv() == frames("back"))
    }

    @Test func splitRetiresTheSocket() async throws {
        let context = try Context()
        let peer = try RouterSocket(context)
        defer { peer.close() }
        let bound = try await peer.bind("inproc://split-retired")
        let socket = try DealerSocket(context)
        try await socket.connect(bound)
        let (send, recv) = try await socket.split()
        defer { send.close(); recv.close() }
        let retired = await zmqError { try await socket.send(frames("through the old object")) }
        #expect(retired?.kind == .ENOTSOCK && retired?.message.contains("split") == true)
        #expect(await zmqError { try socket.recvNowait() }?.kind == .ENOTSOCK)
        // A second split is the same refusal, not a second pair.
        #expect(await zmqError { try await socket.split() }?.kind == .ENOTSOCK)
        // The halves work: retirement is about the old handle only.
        try send.sendNowait(frames("through the half"))
        let got = try await peer.recv()
        #expect(got.count == 2 && got[1] == Data("through the half"))
    }

    @Test func aSplitWaitsForASendInFlightToEnd() async throws {
        // The C split waits inside C for an op that holds the socket; the
        // module retires the socket first, so no op starts after, and waits
        // for the ones in flight in Swift.
        let context = try Context()
        let socket = try PairSocket(context)
        _ = try await socket.bind("inproc://split-waits")  // no peer: a send waits
        let sent = Task { try await socket.send(frames("first")) }
        try await untilHeld(socket)
        let halves = Task { try await socket.split() }
        let peer = try PairSocket(context)
        defer { peer.close() }
        try await peer.connect("inproc://split-waits")
        try await sent.value
        let (send, recv) = try await halves.value
        defer { send.close(); recv.close() }
        #expect(try await peer.recv() == frames("first"))
        try await peer.send(frames("back"))
        #expect(try await recv.recv() == frames("back"))
    }

    @Test func aSplitRightAfterTheLibraryLetGoWaitsForTheSendsResult() async throws {
        // The library lets go of the socket before the send's own wait has
        // taken its result; a split in between waits for that result instead
        // of ending the wait (it used to throw ENOTSOCK from a send that had
        // delivered its message).
        let context = try Context()
        let socket = try PairSocket(context)
        _ = try await socket.bind("inproc://split-after-let-go")
        let sent = Task { try await socket.send(frames("first")) }
        try await untilHeld(socket)
        let peer = try PairSocket(context)
        defer { peer.close() }
        try await peer.connect("inproc://split-after-let-go")
        while try isHeld(socket) {
            await Task.yield()
        }
        let (send, recv) = try await socket.split()
        defer { send.close(); recv.close() }
        try await sent.value
        #expect(try await peer.recv() == frames("first"))
    }

    @Test func aSplitWhoseTaskIsCancelledLeavesTheSocketAsItWas() async throws {
        let context = try Context()
        let socket = try PairSocket(context)
        defer { socket.close() }
        _ = try await socket.bind("inproc://split-given-up")
        let sending = Task { try await socket.send(frames("held")) }
        try await untilHeld(socket)
        let splitting = Task { try await socket.split() }
        splitting.cancel()
        await #expect(throws: CancellationError.self) { try await splitting.value }
        sending.cancel()
        await #expect(throws: CancellationError.self) { try await sending.value }
        #expect(try await socket.peerCount() == 0)
    }

    @Test func aClosedHalfIsClosed() async throws {
        let context = try Context()
        let socket = try DealerSocket(context)
        let (send, recv) = try await socket.split()
        defer { send.close() }
        let parked = Task { try await recv.recv() }
        try await untilParked(recv)
        recv.close()
        #expect(await zmqError { try await parked.value }?.kind == .closed)
        #expect(await zmqError { try recv.recvNowait() }?.kind == .closed)
    }
}
