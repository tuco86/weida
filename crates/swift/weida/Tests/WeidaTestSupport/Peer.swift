// A scripted peer's listener: a Network.framework listener on a free
// loopback port that runs a test's script on each connection it accepts,
// plain, TLS from the first octet, or TLS after a prelude in the clear (an
// AMQP TLS protocol header, a NATS INFO). The script reads and writes its
// protocol's bytes over a `PeerConnection`; the framing is the test
// target's.

import Foundation
import Network

/// One accepted connection as a stream of bytes, for one script at a time.
public final class PeerConnection: @unchecked Sendable {
    /// The connection, for what the script asks of it beyond its bytes
    /// (the TLS metadata, `Handshake(of:)`).
    public let connection: NWConnection
    private var buffer: [UInt8] = []

    public init(_ connection: NWConnection) {
        self.connection = connection
    }

    /// Bytes as they arrive; nil once the client went away.
    private func receive() async -> [UInt8]? {
        await withCheckedContinuation { continuation in
            connection.receive(minimumIncompleteLength: 1, maximumLength: 65_536) { data, _, complete, error in
                if let data, !data.isEmpty {
                    continuation.resume(returning: Array(data))
                } else if complete || error != nil {
                    continuation.resume(returning: nil)
                } else {
                    continuation.resume(returning: [])
                }
            }
        }
    }

    /// Fills the buffer to `count` bytes; false once the client went away
    /// first.
    private func fill(_ count: Int) async -> Bool {
        while buffer.count < count {
            guard let more = await receive() else {
                return false
            }
            buffer += more
        }
        return true
    }

    private func take(_ count: Int) -> [UInt8] {
        defer { buffer.removeFirst(count) }
        return Array(buffer.prefix(count))
    }

    /// The next `count` bytes; nil once the client went away first.
    public func read(_ count: Int) async -> [UInt8]? {
        guard await fill(count) else {
            return nil
        }
        return take(count)
    }

    /// The bytes up to and including the next `delimiter` (a line's
    /// `\r\n`, the blank line after HTTP's fields); nil once the client
    /// went away first.
    public func read(through delimiter: [UInt8]) async -> [UInt8]? {
        var from = 0
        while true {
            if buffer.count >= delimiter.count {
                for start in from...(buffer.count - delimiter.count)
                where buffer[start..<start + delimiter.count].elementsEqual(delimiter) {
                    return take(start + delimiter.count)
                }
                from = buffer.count - delimiter.count + 1
            }
            guard let more = await receive() else {
                return nil
            }
            buffer += more
        }
    }

    /// What has arrived, at least one byte; nil once the client went away.
    public func readSome() async -> [UInt8]? {
        if buffer.isEmpty {
            guard await fill(1) else {
                return nil
            }
        }
        return take(buffer.count)
    }

    public func send(_ bytes: [UInt8]) async throws {
        try await withCheckedThrowingContinuation { (continuation: CheckedContinuation<Void, any Error>) in
            connection.send(content: Data(bytes), completion: .contentProcessed { error in
                if let error {
                    continuation.resume(throwing: error)
                } else {
                    continuation.resume()
                }
            })
        }
    }

    /// Reads and ignores everything until the client goes.
    public func drain() async {
        while await readSome() != nil {}
    }
}

/// A listener on a free loopback port that runs its script on each
/// connection it accepts, in a task of its own. A test closes it at its end
/// (`close()`); a test that expects its scripts to run through awaits
/// `ok()`, which throws what a script threw.
public final class Peer: @unchecked Sendable {
    private static let queue = DispatchQueue(label: "weida.test.peer")

    /// The port it listens on, on 127.0.0.1.
    public let port: UInt16
    private let listener: NWListener
    /// The TLS listener a peer with a prelude relays its connections to.
    private let inner: Peer?
    private let lock = NSLock()
    private var running = 0
    private var failures: [String] = []
    private var connections: [NWConnection] = []

    private init(listener: NWListener, port: UInt16, inner: Peer?) {
        self.listener = listener
        self.port = port
        self.inner = inner
    }

    /// `127.0.0.1:<port>`.
    public var address: String {
        "127.0.0.1:\(port)"
    }

    /// Starts a peer; `tls`, when not nil, makes it speak TLS from the
    /// first octet.
    public static func start(
        tls: NWProtocolTLS.Options? = nil,
        _ script: @escaping @Sendable (PeerConnection) async throws -> Void
    ) async throws -> Peer {
        try await listen(tls: tls, inner: nil) { _, connection in
            try await script(connection)
        }
    }

    /// Starts a peer that runs `prelude` in the clear on each connection
    /// and then speaks TLS on it with `tls`, running `script` over the TLS:
    /// the connection is relayed to a TLS listener of its own, whose
    /// connection the script is given (its TLS metadata included).
    public static func start(
        tls: NWProtocolTLS.Options,
        after prelude: @escaping @Sendable (PeerConnection) async throws -> Void,
        _ script: @escaping @Sendable (PeerConnection) async throws -> Void
    ) async throws -> Peer {
        let inner = try await start(tls: tls, script)
        do {
            return try await listen(tls: nil, inner: inner) { peer, connection in
                try await prelude(connection)
                try await peer.relay(connection, to: inner.port)
            }
        } catch {
            inner.close()
            throw error
        }
    }

    private static func listen(
        tls: NWProtocolTLS.Options?,
        inner: Peer?,
        _ body: @escaping @Sendable (Peer, PeerConnection) async throws -> Void
    ) async throws -> Peer {
        let parameters = tls.map { NWParameters(tls: $0, tcp: NWProtocolTCP.Options()) } ?? .tcp
        parameters.requiredLocalEndpoint = .hostPort(host: "127.0.0.1", port: .any)
        let listener = try NWListener(using: parameters)
        let accepted = Accepted()
        listener.newConnectionHandler = { connection in
            guard let peer = accepted.peer else {
                connection.cancel()
                return
            }
            peer.accept(connection, body)
        }
        let port: NWEndpoint.Port = try await withCheckedThrowingContinuation { continuation in
            let once = Once()
            listener.stateUpdateHandler = { state in
                switch state {
                case .ready:
                    once.run { continuation.resume(returning: listener.port ?? .any) }
                case .failed(let error):
                    once.run { continuation.resume(throwing: error) }
                default:
                    break
                }
            }
            listener.start(queue: queue)
        }
        let peer = Peer(listener: listener, port: port.rawValue, inner: inner)
        accepted.peer = peer
        return peer
    }

    private func accept(_ connection: NWConnection, _ body: @escaping @Sendable (Peer, PeerConnection) async throws -> Void) {
        lock.withLock {
            running += 1
            connections.append(connection)
        }
        connection.start(queue: Peer.queue)
        Task {
            do {
                try await body(self, PeerConnection(connection))
            } catch {
                lock.withLock { failures.append("\(error)") }
            }
            connection.cancel()
            lock.withLock { running -= 1 }
        }
    }

    /// Relays `client` to the listener on `port` until either end goes,
    /// the bytes `client` read past its prelude first.
    private func relay(_ client: PeerConnection, to port: UInt16) async throws {
        guard let target = NWEndpoint.Port(rawValue: port) else {
            throw PeerFailure(description: "no port \(port)")
        }
        let upstream = NWConnection(host: "127.0.0.1", port: target, using: .tcp)
        lock.withLock { connections.append(upstream) }
        upstream.start(queue: Peer.queue)
        let server = PeerConnection(upstream)
        await withTaskGroup(of: Void.self) { group in
            group.addTask { await Peer.pump(client, server) }
            group.addTask { await Peer.pump(server, client) }
            await group.next()
            client.connection.cancel()
            upstream.cancel()
            await group.waitForAll()
        }
    }

    private static func pump(_ from: PeerConnection, _ to: PeerConnection) async {
        while let bytes = await from.readSome() {
            do {
                try await to.send(bytes)
            } catch {
                return
            }
        }
    }

    /// Waits until every script ran to its end (the client went away) and
    /// throws what one threw.
    public func ok() async throws {
        try await until { lock.withLock { running == 0 } }
        try await inner?.ok()
        let failures = lock.withLock { self.failures }
        if !failures.isEmpty {
            throw PeerFailure(description: "the scripted peer: \(failures.joined(separator: "; "))")
        }
    }

    /// Stops listening and ends every connection.
    public func close() {
        listener.cancel()
        lock.withLock { connections }.forEach { $0.cancel() }
        inner?.close()
    }
}

/// The peer a listener's handler hands connections to, set once the
/// listener is ready (no connection arrives before its port is known).
private final class Accepted: @unchecked Sendable {
    private let lock = NSLock()
    private weak var held: Peer?

    var peer: Peer? {
        get { lock.withLock { held } }
        set { lock.withLock { held = newValue } }
    }
}
