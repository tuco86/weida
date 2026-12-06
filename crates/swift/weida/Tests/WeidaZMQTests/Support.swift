import CWeida
import Foundation
import Testing
import WeidaTestSupport

@testable import WeidaZMQ

/// The ZMQError `body` throws; records an issue when it throws none or
/// another error.
func zmqError<T>(
    _ body: () async throws -> T,
    sourceLocation: SourceLocation = #_sourceLocation
) async -> ZMQError? {
    do {
        let value = try await body()
        Issue.record("no error but \(value)", sourceLocation: sourceLocation)
    } catch let error as ZMQError {
        return error
    } catch {
        Issue.record("\(error) is not a ZMQError", sourceLocation: sourceLocation)
    }
    return nil
}

/// A message of text frames.
func frames(_ texts: String...) -> Multipart {
    try! Multipart(texts.map { Data($0.utf8) })
}

/// The frames of `message` as text, for an assertion that reads.
func texts(_ message: Multipart) -> [String] {
    message.map { String(decoding: $0, as: UTF8.self) }
}

extension Data {
    init(_ text: String) {
        self.init(text.utf8)
    }
}

/// A socket bound to `endpoint` and another connected to what it bound, in
/// that order.
func connected<Server: Socket, Client: Socket>(
    _ server: Server, _ client: Client, _ endpoint: String
) async throws -> (Server, Client) {
    let bound = try await server.bind(endpoint)
    try await client.connect(bound)
    return (server, client)
}

/// A socket of `type`.
func makeSocket(_ type: SocketType, _ context: Context, options: SocketOptions? = nil) throws -> Socket {
    switch type {
    case .req: try ReqSocket(context, options: options)
    case .rep: try RepSocket(context, options: options)
    case .dealer: try DealerSocket(context, options: options)
    case .router: try RouterSocket(context, options: options)
    case .pub: try PubSocket(context, options: options)
    case .sub: try SubSocket(context, options: options)
    case .xpub: try XPubSocket(context, options: options)
    case .xsub: try XSubSocket(context, options: options)
    case .push: try PushSocket(context, options: options)
    case .pull: try PullSocket(context, options: options)
    case .pair: try PairSocket(context, options: options)
    }
}

/// Whether an op this module started holds `socket` now: a plain call on it
/// answers "not yet" (`-WEIDA_ZMQ_EAGAIN` with no errno name).
func isHeld(_ socket: Socket) throws -> Bool {
    let peerCount = socket.kind.peerCount!
    return try socket.handle.call { p in
        var n: UInt64 = 0
        return try pending(peerCount(p, &n)) == nil
    }
}

/// Waits until an op holds `socket`, as a plain call sees it. libweida_zmq
/// takes an op's hold on its socket in the call that starts the op, so once
/// a send is parked this returns at its first look.
func untilHeld(_ socket: Socket) async throws {
    try await until { (try? isHeld(socket)) == true }
}

/// Waits until a wait of this module is suspended on `port`'s handle (a
/// receive parked, a send waiting for room).
func untilParked(_ port: ZMQPort, _ count: Int = 1) async throws {
    try await until { port.handle.waiting >= count }
}

/// Publishes `message` until a subscriber's queue took a copy, the zguide's
/// slow joiner: a subscription arrives some time after the connect.
func publishedOnce(_ publisher: some Publishing, _ message: Multipart) async throws {
    while try await publisher.send(message).delivered != 1 {
        try await Task.sleep(for: .milliseconds(10))
    }
}

/// Receives on `receiver` and expects `message`.
func expect(
    _ receiver: some Receiving, _ message: Multipart, sourceLocation: SourceLocation = #_sourceLocation
) async throws {
    let got = try await receiver.recv()
    #expect(got == message, sourceLocation: sourceLocation)
}

/// Asserts that nothing arrives on `receiver` within `window`: a receive
/// cancelled after it ends with nothing (a negative window, AGENTS.md).
func nothingWithin(
    _ receiver: some Receiving,
    _ window: Duration,
    sourceLocation: SourceLocation = #_sourceLocation
) async throws {
    let receive = Task { try await receiver.recv() }
    try await Task.sleep(for: window)
    receive.cancel()
    do {
        let message = try await receive.value
        Issue.record("within \(window): \(message), want nothing", sourceLocation: sourceLocation)
    } catch is CancellationError {
    }
}

/// A directory for `ipc://` sockets with a short path (an ipc endpoint is
/// at most 113 bytes), removed by `cleanUp`.
struct IPCDirectory {
    let path: String

    init() throws {
        var template = Array("/tmp/weida-zmq-XXXXXX".utf8CString)
        guard let made = mkdtemp(&template) else {
            throw POSIXError(POSIXErrorCode(rawValue: errno) ?? .EIO)
        }
        path = String(cString: made)
    }

    func endpoint(_ name: String) -> String {
        "ipc://\(path)/\(name)"
    }

    func cleanUp() {
        try? FileManager.default.removeItem(atPath: path)
    }
}
