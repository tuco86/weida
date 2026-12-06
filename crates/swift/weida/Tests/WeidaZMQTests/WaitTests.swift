// The integration tier: what a wait promises a caller of this module (the
// Python package's tests/integration/test_waits.py, test_sync.py and
// test_proactor.py, as the Go package ported them): what one task does while
// another waits on the same socket, the two timeouts, what a send given up on
// leaves behind, Lazy Pirate, and close() ending a parked call.

import Foundation
import Testing
import WeidaTestSupport

@testable import WeidaZMQ

@Suite(.enabled(if: integration))
struct WaitTests {
    @Test func aParkedReceiveDoesNotStopConnectOrSubscribeOnTheSameSocket() async throws {
        // The C layer cancels a receive that waits for any other call on the
        // socket, and the next try resumes it.
        let context = try Context()
        let publisher = try PubSocket(context)
        let subscriber = try SubSocket(context)
        defer { publisher.close(); subscriber.close() }
        let endpoint = try await publisher.bind("inproc://parked-then-connected")
        let parked = Task { try await subscriber.recv() }
        try await untilParked(subscriber)
        try await subscriber.subscribe(Data("weather."))
        try await subscriber.connect(endpoint)
        try await publishedOnce(publisher, frames("weather.eu", "rain"))
        #expect(try await parked.value == frames("weather.eu", "rain"))
    }

    @Test func aSendIsNotHeldUpByAReceiveParkedOnTheSameSocket() async throws {
        // A receive is a try and a suspension, never a held wait: the DEALER
        // that waits for its answer still sends its next request from another
        // task, and the send goes first (docs/c/zmq.md, "Sockets and
        // threads"). Five rounds, as the Python package's blocking receive on
        // one thread and send on another.
        for round in 0..<5 {
            let context = try Context()
            let (router, dealer) = try await connected(
                try RouterSocket(context), try DealerSocket(context), "inproc://behind-a-receive-\(round)")
            defer { router.close(); dealer.close() }
            let parked = Task { try await dealer.recv() }
            try await untilParked(dealer)
            try await dealer.send(frames("ask"))
            let request = try await router.recv()
            #expect(request[1] == Data("ask"), "round \(round)")
            _ = try await router.send(try Multipart([request[0], Data("answer")]))
            #expect(try await parked.value == frames("answer"), "round \(round)")
        }
    }

    @Test func aCancelledSendThatHasNoRoomLeavesTheMessageTheCallers() async throws {
        let context = try Context()
        let source = try PushSocket(context)
        defer { source.close() }
        _ = try await source.bind("inproc://no-room")  // no worker: nowhere to send
        let message = frames("mine")
        let sending = Task { try await source.send(message) }
        try await untilParked(source)
        sending.cancel()
        await #expect(throws: CancellationError.self) { try await sending.value }
        #expect(message == frames("mine"))
        // The send was withdrawn, not left to go once a worker comes.
        let sink = try PullSocket(context)
        defer { sink.close() }
        try await sink.connect("inproc://no-room")
        try await source.send(frames("sent"))
        #expect(try await sink.recv() == frames("sent"))
        #expect(await zmqError { try sink.recvNowait() }?.kind == .EAGAIN, "the withdrawn send arrived after all")
    }

    @Test func aSendThatWaitedSndtimeoIsTheLibrarysEagain() async throws {
        var options = SocketOptions()
        try options.set("ZMQ_SNDTIMEO", .duration(.milliseconds(50)))
        let source = try PushSocket(try Context(), options: options)
        defer { source.close() }
        _ = try await source.bind("inproc://sndtimeo")
        let expired = await zmqError { try await source.send(frames("nowhere")) }
        #expect(expired?.code == .again && expired?.errno == "EAGAIN")
    }

    @Test func aReceiveLoopAndASendLoopRunAtOnce() async throws {
        // One task per socket: one receives while another sends.
        let context = try Context(workerThreads: 2)
        let (sink, source) = try await connected(try PullSocket(context), try PushSocket(context), "tcp://127.0.0.1:0")
        defer { sink.close(); source.close() }
        let consumed = Task {
            var got: [String] = []
            for _ in 0..<100 {
                got += texts(try await sink.recv())
            }
            return got
        }
        for n in 0..<100 {
            try await source.send(frames("\(n)"))
        }
        #expect(try await consumed.value == (0..<100).map(String.init))
    }

    @Test func aPlainCallWaitsForTheSendThatHoldsTheSocket() async throws {
        // A send waiting for room holds the socket, so a plain call meanwhile
        // waits for it (B-402) and is made once the send ends, here given up.
        let context = try Context()
        let source = try PushSocket(context)
        defer { source.close() }
        _ = try await source.bind("inproc://held")
        let sending = Task { try await source.send(frames("waits")) }
        try await untilParked(source)
        let counted = Box(false)
        let count = Task {
            defer { counted.value = true }
            return try await source.peerCount()
        }
        // A nowait call answers EAGAIN at once instead, with no errno name:
        // not the library's would-block, the socket held.
        let held = await zmqError { try source.sendNowait(frames("x")) }
        #expect(held?.code == .again && held?.errno == nil)
        try await Task.sleep(for: .milliseconds(50))
        #expect(!counted.value, "the peer count returned while the send held the socket")
        sending.cancel()
        await #expect(throws: CancellationError.self) { try await sending.value }
        #expect(try await count.value == 0)
    }

    /// The zguide's Lazy Pirate client: send, wait with a timeout, and on
    /// expiry throw the socket away and open a new one ("the only way to
    /// recover is to close and reopen the socket"). Each attempt carries its
    /// number, so a reply to an earlier attempt is the stale reply it is.
    func lazyPirate(
        _ open: () async throws -> ReqSocket, _ request: String, retries: Int, timeout: Duration
    ) async throws -> (sent: String, reply: Multipart)? {
        var client = try await open()
        for attempt in 1...retries {
            let sent = "\(request)-attempt-\(attempt)"
            try await client.send(frames(sent))
            if let reply = try await receive(client, within: timeout) {
                client.close()
                return (sent, reply)
            }
            // A REQ that timed out is out of step; the recipe discards it.
            client.close()
            client = try await open()
        }
        client.close()
        return nil
    }

    @Test func lazyPirateGetsTheReplyToItsOwnRequest() async throws {
        // The guide's claim: an in-order reply, or abandonment; never a stale
        // one, never a hang.
        let context = try Context(workerThreads: 2)
        let server = try RepSocket(context)
        defer { server.close() }
        let endpoint = try await server.bind("tcp://127.0.0.1:0")
        let timeout = Duration.milliseconds(500)
        // The zguide's unreliable server, as one that answers too late: the
        // first reply goes to a socket the client has thrown away already.
        let serving = Task {
            for answer in 0..<2 {
                let request = try await server.recv()
                if answer == 0 {
                    try await Task.sleep(for: timeout * 3 / 2)
                }
                _ = try await server.send(Multipart(Data("reply-to-") + request[0]))
            }
        }
        let result = try await lazyPirate(
            {
                let socket = try ReqSocket(context)
                try await socket.connect(endpoint)
                return socket
            }, "request", retries: 3, timeout: timeout)
        try await serving.value
        let (sent, reply) = try #require(result, "three retries against one late answer must succeed")
        #expect(sent == "request-attempt-2" && reply == frames("reply-to-\(sent)"))
    }

    @Test func lazyPirateAbandonsRatherThanHanging() async throws {
        let context = try Context()
        let server = try RepSocket(context)  // bound, never answering
        defer { server.close() }
        let endpoint = try await server.bind("tcp://127.0.0.1:0")
        let result = try await lazyPirate(
            {
                let socket = try ReqSocket(context)
                try await socket.connect(endpoint)
                return socket
            }, "into the void", retries: 2, timeout: .milliseconds(200))
        #expect(result == nil, "a server that never answers is abandoned")
    }

    @Test func closeEndsAReceiveParkedOnTheSocketWithEnotsock() async throws {
        // The reader shutdown pattern: a task parked in recv on a quiet socket
        // with no deadline, and another closing the socket to stop it, which
        // libzmq answers with ENOTSOCK there.
        let sink = try PullSocket(try Context())
        _ = try await sink.bind("inproc://close-parked-recv")
        let parked = Task { try await sink.recv() }
        try await untilParked(sink)
        sink.close()
        #expect(await zmqError { try await parked.value }?.kind == .ENOTSOCK)
        // And the socket stays what it is: closed.
        #expect(await zmqError { try await sink.recv() }?.kind == .ENOTSOCK)
        #expect(await zmqError { try sink.recvNowait() }?.kind == .ENOTSOCK)
    }

    @Test func closeEndsASendThatHasNoRoomWithEnotsock() async throws {
        let source = try PushSocket(try Context())
        _ = try await source.bind("inproc://close-parked-send")  // no worker, nowhere to send
        let parked = Task { try await source.send(frames("nobody takes this")) }
        try await untilParked(source)
        source.close()
        #expect(await zmqError { try await parked.value }?.kind == .ENOTSOCK)
        #expect(await zmqError { try await source.send(frames("after the close")) }?.kind == .ENOTSOCK)
    }

    @Test func aCancelledTaskTriesOnceAndDoesNotWait() async throws {
        let context = try Context()
        let (sink, source) = try await connected(try PullSocket(context), try PushSocket(context), "inproc://tries-once")
        defer { sink.close(); source.close() }
        try await source.send(frames("there"))
        // A task cancelled before it receives tries once: what is queued is
        // returned, and on an empty socket it ends without waiting.
        var got: Multipart?
        while got == nil {
            let receiving = Task {
                withUnsafeCurrentTask { $0?.cancel() }
                return try await sink.recv()
            }
            got = try? await receiving.value
        }
        #expect(got == frames("there"))
        let empty = Task {
            withUnsafeCurrentTask { $0?.cancel() }
            return try await sink.recv()
        }
        await #expect(throws: CancellationError.self) { try await empty.value }
    }
}
