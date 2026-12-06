// The integration tier: what a socket refuses when it opens or is told to
// dial (the Python package's tests/integration/test_refusals.py and
// test_endpoints.py): an option its protocol has no use for, a subscription
// on a socket with none, a transport the library does not speak, a TLS
// endpoint with no terms, and the receive limits of a socket and of one
// endpoint.

import Foundation
import Testing
import WeidaTestSupport

@testable import WeidaNNG

@Suite(.enabled(if: integration))
struct RefusalTests {
    @Test func aBufferAProtocolDoesNotHaveIsRefusedWhenTheSocketOpens() throws {
        // REQ holds one transaction per context, so there is nothing to
        // queue.
        let context = try Context()
        defer { context.close() }
        let options = SocketOptions(sendDepth: 4)
        let failure = nngError(sync: { try ReqSocket(context, options: options) })
        #expect(failure?.kind == .notSup && failure?.message.contains("NNG_OPT_SENDBUF") == true)
        // The same options are fine on a socket type that has the buffer.
        try PushSocket(context, options: options).close()
    }

    @Test func aRefusedSocketDoesNotHoldAPlaceInTheContext() throws {
        let context = try Context(maxSockets: 1)
        defer { context.close() }
        #expect(nngError(sync: { try ReqSocket(context, options: SocketOptions(sendDepth: 4)) })?.kind == .notSup)
        #expect(nngError(sync: { try PushSocket(context, options: SocketOptions(subscribe: [Data("x")])) })?.kind == .notSup)
        let only = try PullSocket(context)
        defer { only.close() }
        #expect(try context.socketCount == 1)
        #expect(nngError(sync: { try PullSocket(context) })?.kind == .noFiles)
    }

    @Test func aSubscriptionOnASocketWithoutSubscriptionsIsRefusedByName() throws {
        let context = try Context()
        defer { context.close() }
        let options = SocketOptions(subscribe: [Data("weather.")])
        let failure = nngError(sync: { try PushSocket(context, options: options) })
        #expect(failure?.kind == .notSup && failure?.message.contains("NNG_OPT_SUB_SUBSCRIBE") == true)
        try SubSocket(context, options: options).close()
    }

    @Test func anUnknownTransportIsRefusedWithWhatThisLibrarySpeaks() async throws {
        let context = try Context()
        defer { context.close() }
        let socket = try PullSocket(context)
        defer { socket.close() }
        let failure = await nngError { try await socket.listen("ws://127.0.0.1:0") }
        #expect(failure?.kind == .notSup && failure?.message.lowercased().contains("websocket") == true)
    }

    @Test func aTLSEndpointWithNoTLSConfiguredIsRefused() async throws {
        // A TLS transport with no terms would be a TCP transport with a
        // different name, so the library refuses it rather than dialling.
        let context = try Context()
        defer { context.close() }
        let socket = try ReqSocket(context)
        defer { socket.close() }
        let failure = await nngError { try await socket.dial("tls+tcp://127.0.0.1:9") }
        #expect(failure?.kind == .invalidValue && failure?.message.lowercased().contains("tls") == true)
        #expect(await nngError { try await socket.listen("tls+tcp://127.0.0.1:0") }?.kind == .invalidValue)
    }

    @Test func aURLPastMaxAddrLenIsRefusedBeforeItIsParsed() async throws {
        let context = try Context()
        defer { context.close() }
        let socket = try PullSocket(context)
        defer { socket.close() }
        let failure = await nngError { try await socket.listen("inproc://" + String(repeating: "n", count: maxAddrLen)) }
        #expect(failure?.kind == .addrInval && failure?.message.contains("\(maxAddrLen)") == true)
    }

    @Test func recvMaxSizeIsSettablePerSocketAndBoundsAPeersDeclaration() async throws {
        let context = try Context()
        defer { context.close() }
        let puller = try PullSocket(context, options: SocketOptions(recvMaxSize: 64, recvTimeout: .seconds(1)))
        defer { puller.close() }
        let pusher = try PushSocket(context)
        defer { pusher.close() }
        try await connected(puller, pusher)
        try await pusher.send(Data(repeating: UInt8(ascii: "x"), count: 128))
        // The oversize message is refused from its declared length and the
        // connection ends; nothing arrives.
        #expect(await nngError { try await puller.recv() }?.kind == .timedOut)
    }

    @Test func aWrongProtocolPairingIsRefusedByTheDial() async throws {
        let context = try Context()
        defer { context.close() }
        let pull = try PullSocket(context)
        defer { pull.close() }
        let url = try await pull.listen("tcp://127.0.0.1:0")
        let other = try PullSocket(context)
        defer { other.close() }
        #expect(await nngError { try await other.dial(url) }?.kind == .proto)
    }

    @Test func nothingListeningIsARefusedConnection() async throws {
        // As Python's test: the listener's context is shut down, and the dial
        // comes from a second one. A socket's close promises only that it
        // stops dialling and accepting and destroys its pipes
        // (docs/c/nng.md, "Sockets", `_close`; weida_nng.h), not that the
        // listening socket is closed when it returns, so a dial on the same
        // running context can still reach it under load. A shutdown waits
        // for the context's sockets to be dropped (docs/c/nng.md, "The
        // context").
        let first = try Context()
        let listener = try PullSocket(first)
        let url = try await listener.listen("tcp://127.0.0.1:0")
        listener.close()
        #expect(try await first.shutdown() == 0)
        let context = try Context()
        defer { context.close() }
        let dialer = try PushSocket(context)
        defer { dialer.close() }
        #expect(await nngError { try await dialer.dial(url) }?.kind == .connRefused)
    }

    @Test func aSecondListenerOnOneAddressIsInUse() async throws {
        let context = try Context()
        defer { context.close() }
        let first = try PullSocket(context)
        defer { first.close() }
        let url = try await first.listen("tcp://127.0.0.1:0")
        let second = try PullSocket(context)
        defer { second.close() }
        #expect(await nngError { try await second.listen(url) }?.kind == .addrInUse)
    }

    @Test func aListenerWithAReceiveLimitOfItsOwnEndsAConnectionThatExceedsIt() async throws {
        let context = try Context()
        defer { context.close() }
        // The socket allows a megabyte; this listener allows 64 bytes.
        let puller = try PullSocket(context, options: SocketOptions(recvTimeout: .seconds(1)))
        defer { puller.close() }
        let strict = try await puller.listen("tcp://127.0.0.1:0", options: EndpointOptions(recvMaxSize: 64))
        let pusher = try PushSocket(context)
        defer { pusher.close() }
        try await pusher.dial(strict)
        try await pusher.send(Data(repeating: UInt8(ascii: "x"), count: 128))
        #expect(await nngError { try await puller.recv() }?.kind == .timedOut)
        // Another listener of the same socket has the socket's limit.
        let open = try await puller.listen("tcp://127.0.0.1:0")
        let other = try PushSocket(context)
        defer { other.close() }
        try await other.dial(open)
        let large = Data(repeating: UInt8(ascii: "y"), count: 128)
        try await other.send(large)
        #expect(try await puller.recv() == large)
    }

    @Test func anUnlimitedEndpointIsZero() async throws {
        let context = try Context()
        defer { context.close() }
        let puller = try PullSocket(context, options: SocketOptions(recvMaxSize: 16, recvTimeout: .seconds(1)))
        defer { puller.close() }
        let url = try await puller.listen("tcp://127.0.0.1:0", options: EndpointOptions(recvMaxSize: 0))
        let pusher = try PushSocket(context)
        defer { pusher.close() }
        try await pusher.dial(url)
        try await pusher.send(Data(repeating: UInt8(ascii: "z"), count: 4096))
        #expect(try await puller.recv().count == 4096)
    }

    @Test func aDiallerTakesEndpointOptionsToo() async throws {
        let context = try Context()
        defer { context.close() }
        let puller = try PullSocket(context, options: SocketOptions(recvTimeout: .seconds(1)))
        defer { puller.close() }
        let url = try await puller.listen("tcp://127.0.0.1:0")
        // The dialler's limit bounds what it receives; a PUSH receives
        // nothing, so the dial with options simply works, as the listener's
        // does on the other side.
        let pusher = try PushSocket(context)
        defer { pusher.close() }
        try await pusher.dial(url, options: EndpointOptions(recvMaxSize: 8))
        try await pusher.send(Data("longer than eight bytes"))
        #expect(try await puller.recv() == Data("longer than eight bytes"))
        let strict = try PullSocket(context, options: SocketOptions(recvTimeout: .seconds(1)))
        defer { strict.close() }
        let feeder = try PushSocket(context)
        defer { feeder.close() }
        let feeding = try await feeder.listen("tcp://127.0.0.1:0")
        try await strict.dial(feeding, options: EndpointOptions(recvMaxSize: 8))
        try await feeder.send(Data("too long for this dialler"))
        #expect(await nngError { try await strict.recv() }?.kind == .timedOut)
    }
}
