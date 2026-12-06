// The integration tier: sending and receiving on all eleven socket types (the
// Python package's tests/integration/test_messages.py): a Multipart is one
// value, crossing whole; the Nowait calls are ZMQ_DONTWAIT; a receive whose
// task is cancelled leaves the socket usable, which is proved by the next
// message on that socket rather than by the absence of an error.

import Foundation
import Testing
import WeidaTestSupport

@testable import WeidaZMQ

/// Receives on `receiver` for at most `window`: the receive is cancelled
/// then, and its last attempt's message, if any, is returned (a caller's own
/// deadline, as `recv(timeout=)` is Python's).
func receive(_ receiver: any Receiving, within window: Duration) async throws -> Multipart? {
    let receiving = Task { try await receiver.recv() }
    let timer = Task {
        try await Task.sleep(for: window)
        receiving.cancel()
    }
    defer { timer.cancel() }
    do {
        return try await receiving.value
    } catch is CancellationError {
        return nil
    }
}

@Suite(.enabled(if: integration))
struct MessageTests {
    @Test func aMultipartMessageCrossesWholeOrNotAtAll() async throws {
        let context = try Context()
        let (sink, source) = try await connected(try PullSocket(context), try PushSocket(context), "inproc://atomic")
        defer { [sink, source].forEach { $0.close() } }
        try await source.send(frames("header", "", "body"))
        #expect(try await sink.recv() == frames("header", "", "body"))
        // One receive took the whole message; a second has nothing to take.
        #expect(await zmqError { try sink.recvNowait() }?.kind == .EAGAIN)
    }

    @Test func reqRep() async throws {
        let context = try Context()
        let (server, client) = try await connected(try RepSocket(context), try ReqSocket(context), "inproc://req-rep")
        defer { server.close(); client.close() }
        try await client.send(frames("question"))
        #expect(try await server.recv() == frames("question"))
        #expect(try await server.send(frames("answer")) == .queued)
        #expect(try await client.recv() == frames("answer"))
    }

    @Test func dealerRouterCarryTheRoutingID() async throws {
        let context = try Context()
        let (router, dealer) = try await connected(
            try RouterSocket(context), try DealerSocket(context), "inproc://dealer-router")
        defer { router.close(); dealer.close() }
        try await dealer.send(frames("work"))
        let request = try await router.recv()
        #expect(request.count == 2, "ROUTER prepends the peer's routing key")
        #expect(request[1] == Data("work"))
        let keys = try await router.routingKeys()
        #expect(keys.map(\.key) == [request[0]] && keys.first?.isGenerated == true)
        #expect(try await router.send(try Multipart([request[0], Data("result")])) == .queued)
        #expect(try await dealer.recv() == frames("result"))
        // A routing key nobody has is dropped, and said so.
        #expect(try router.sendNowait(frames("nobody", "lost")) == .dropped)
    }

    @Test func pushPull() async throws {
        let context = try Context()
        let (sink, source) = try await connected(try PullSocket(context), try PushSocket(context), "inproc://pipeline")
        defer { sink.close(); source.close() }
        try await source.send(frames("task"))
        #expect(try await sink.recv() == frames("task"))
    }

    @Test func pubSubWithPrefixMatching() async throws {
        let context = try Context()
        let (publisher, subscriber) = try await connected(
            try PubSocket(context), try SubSocket(context), "inproc://pub-sub")
        defer { publisher.close(); subscriber.close() }
        try await subscriber.subscribe(Data("weather."))
        #expect(try await subscriber.subscriptions() == [Data("weather.")])
        // The zguide's slow joiner: publish until a subscriber's queue took a
        // copy, which Published is the only way to know.
        try await publishedOnce(publisher, frames("weather.eu", "rain"))
        #expect(try await subscriber.recv() == frames("weather.eu", "rain"))
        #expect(try await publisher.subscriberCount() == 1)
        #expect(try await publisher.anybodyWants(Data("weather.eu")))
        #expect(try await !publisher.anybodyWants(Data("sports.eu")))
        // A topic nobody subscribed to reaches nobody, rather than being
        // filtered after it crossed.
        let unmatched = try await publisher.send(frames("sports.eu", "goal"))
        #expect(unmatched.delivered == 0 && unmatched.unmatched == 1)
        try await subscriber.unsubscribe(Data("weather."))
        #expect(try await subscriber.subscriptions().isEmpty)
    }

    @Test func xpubXsubCarryTheSubscriptionItself() async throws {
        let context = try Context()
        let (xpub, xsub) = try await connected(try XPubSocket(context), try XSubSocket(context), "inproc://xpub-xsub")
        defer { xpub.close(); xsub.close() }
        try await xsub.subscribe(Data("topic"))
        // An XPUB is given its subscribers' subscriptions as messages, in
        // libzmq's 1/0 form: what makes a pub/sub proxy possible.
        #expect(try await xpub.recv() == frames("\u{01}topic"))
        try await publishedOnce(xpub, frames("topic", "payload"))
        #expect(try await xsub.recv() == frames("topic", "payload"))
    }

    @Test func pair() async throws {
        let context = try Context()
        let (left, right) = try await connected(try PairSocket(context), try PairSocket(context), "inproc://pair")
        defer { left.close(); right.close() }
        try await left.send(frames("ping"))
        #expect(try await right.recv() == frames("ping"))
        try await right.send(frames("pong"))
        #expect(try await left.recv() == frames("pong"))
        #expect(try await left.hasPeer())
    }

    @Test func theNowaitCallsAreZmqDontwait() async throws {
        let context = try Context()
        let sink = try PullSocket(context)
        defer { sink.close() }
        _ = try await sink.bind("inproc://nowait")
        // Nothing queued: EAGAIN rather than a wait.
        #expect(await zmqError { try sink.recvNowait() }?.kind == .EAGAIN)
        // Nowhere to send: the library's own EAGAIN.
        let source = try PushSocket(context)
        defer { source.close() }
        _ = try await source.bind("inproc://nowait-send")
        let nowhere = await zmqError { try source.sendNowait(frames("task")) }
        #expect(nowhere?.kind == .EAGAIN && nowhere?.errno == "EAGAIN")
        // What is queued already is taken.
        let feeder = try PushSocket(context)
        defer { feeder.close() }
        try await feeder.connect("inproc://nowait")
        try await feeder.send(frames("task"))
        var taken: Multipart?
        while taken == nil {
            do {
                taken = try sink.recvNowait()
            } catch let failure as ZMQError where failure.kind == .EAGAIN {
                try await Task.sleep(for: .milliseconds(10))
            }
        }
        #expect(taken == frames("task"))
    }

    @Test func aReceiveWhoseTaskIsCancelledLeavesTheSocketUsable() async throws {
        let context = try Context()
        let (server, client) = try await connected(try RepSocket(context), try ReqSocket(context), "inproc://cancelled")
        defer { server.close(); client.close() }
        let waiting = Task { try await server.recv() }
        try await untilParked(server)
        waiting.cancel()
        await #expect(throws: CancellationError.self) { try await waiting.value }
        // The socket is not half used: the request sent now is received on it.
        try await client.send(frames("after the cancellation"))
        #expect(try await server.recv() == frames("after the cancellation"))
        _ = try await server.send(frames("still working"))
        #expect(try await client.recv() == frames("still working"))
    }

    @Test func aCancelledReceiveDoesNotSwallowTheMessageItDidNotTake() async throws {
        let context = try Context()
        let (sink, source) = try await connected(
            try PullSocket(context), try PushSocket(context), "inproc://cancel-queued")
        defer { sink.close(); source.close() }
        let waiting = Task { try await sink.recv() }
        waiting.cancel()
        await #expect(throws: CancellationError.self) { try await waiting.value }
        try await source.send(frames("one"))
        try await source.send(frames("two"))
        #expect(try await sink.recv() == frames("one"))
        #expect(try await sink.recv() == frames("two"))
    }

    @Test func aReceiveThatTimesOutLosesNothing() async throws {
        let context = try Context()
        let sink = try PullSocket(context)
        defer { sink.close() }
        _ = try await sink.bind("inproc://timeout")
        #expect(try await receive(sink, within: .milliseconds(50)) == nil)
        // And the socket still works afterwards, in order.
        let source = try PushSocket(context)
        defer { source.close() }
        try await source.connect("inproc://timeout")
        try await source.send(frames("late"))
        try await source.send(frames("later"))
        #expect(try await sink.recv() == frames("late"))
        #expect(try await sink.recv() == frames("later"))
    }

    @Test func aMessageArrivingAsTheTaskIsCancelledIsReturnedOrLeftForTheNext() async throws {
        let context = try Context()
        let (sink, source) = try await connected(try PullSocket(context), try PushSocket(context), "inproc://racing")
        defer { sink.close(); source.close() }
        for round in 0..<20 {
            let waiting = Task { try await sink.recv() }
            try await source.send(frames("\(round)"))
            waiting.cancel()
            // Either the cancelled receive returned it, or the next takes it.
            let got: Multipart
            do {
                got = try await waiting.value
            } catch is CancellationError {
                got = try await sink.recv()
            }
            #expect(got == frames("\(round)"))
        }
    }

    @Test func twoReceivesParkedOnOneSocketShareIt() async throws {
        let context = try Context()
        let (sink, source) = try await connected(
            try PullSocket(context), try PushSocket(context), "inproc://two-receivers")
        defer { sink.close(); source.close() }
        let first = Task { try await sink.recv() }
        let second = Task { try await sink.recv() }
        try await untilParked(sink, 2)
        try await source.send(frames("one"))
        try await source.send(frames("two"))
        let got = Set([try await first.value, try await second.value].map(texts))
        #expect(got == [["one"], ["two"]])
    }

    @Test func theMessagesAreAnAsyncSequence() async throws {
        let context = try Context()
        let (sink, source) = try await connected(try PullSocket(context), try PushSocket(context), "inproc://sequence")
        defer { sink.close(); source.close() }
        for n in 0..<3 {
            try await source.send(frames("\(n)"))
        }
        var seen: [String] = []
        for try await message in sink.messages {
            seen += texts(message)
            if seen.count == 2 {
                break
            }
        }
        // Leaving the loop lost nothing.
        #expect(seen == ["0", "1"])
        #expect(try await sink.recv() == frames("2"))
    }
}
