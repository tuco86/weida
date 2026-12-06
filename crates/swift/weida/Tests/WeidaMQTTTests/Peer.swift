// A scripted MQTT 5.0 peer: the broker's side of a few packets over a
// loopback socket (the Python package's tests/integration/peer.py). No broker
// could be made to misbehave on cue for what the tests that use it are about
// (a TLS handshake, the AUTH rounds, a publish never acknowledged), so the
// peer reads a packet at a time and answers what the test's script says. It
// listens with Network.framework, which also speaks TLS for the TLS tests.

import Foundation
import Network
import Testing

/// The packet types the scripts use.
enum Packet {
    static let connect: UInt8 = 1
    static let connack: UInt8 = 2
    static let publish: UInt8 = 3
    static let puback: UInt8 = 4
    static let subscribe: UInt8 = 8
    static let suback: UInt8 = 9
    static let unsubscribe: UInt8 = 10
    static let unsuback: UInt8 = 11
    static let disconnect: UInt8 = 14
    static let auth: UInt8 = 15
}

func varint(_ value: Int) -> [UInt8] {
    var value = value
    var out: [UInt8] = []
    repeat {
        var byte = UInt8(value & 0x7F)
        value >>= 7
        if value != 0 {
            byte |= 0x80
        }
        out.append(byte)
    } while value != 0
    return out
}

func u16(_ value: Int) -> [UInt8] {
    [UInt8(value >> 8 & 0xFF), UInt8(value & 0xFF)]
}

func str(_ text: String) -> [UInt8] {
    u16(text.utf8.count) + Array(text.utf8)
}

func bin(_ bytes: [UInt8]) -> [UInt8] {
    u16(bytes.count) + bytes
}

func packet(_ kind: UInt8, _ flags: UInt8 = 0, _ body: [UInt8]) -> [UInt8] {
    [kind << 4 | flags] + varint(body.count) + body
}

/// A property block of `(identifier, encoded value)` pairs.
func props(_ properties: (UInt8, [UInt8])...) -> [UInt8] {
    let body = properties.flatMap { [$0.0] + $0.1 }
    return varint(body.count) + body
}

func connack(sessionPresent: Bool = false, reason: UInt8 = 0, _ properties: [UInt8] = props()) -> [UInt8] {
    packet(Packet.connack, 0, [sessionPresent ? 1 : 0, reason] + properties)
}

func authPacket(_ reason: UInt8, method: String, data: [UInt8]?) -> [UInt8] {
    var properties: [(UInt8, [UInt8])] = [(0x15, str(method))]
    if let data {
        properties.append((0x16, bin(data)))
    }
    let body = properties.flatMap { [$0.0] + $0.1 }
    return packet(Packet.auth, 0, [reason] + varint(body.count) + body)
}

func suback(_ id: Int, _ codes: UInt8...) -> [UInt8] {
    packet(Packet.suback, 0, u16(id) + [0] + codes)
}

func unsuback(_ id: Int, _ codes: UInt8...) -> [UInt8] {
    packet(Packet.unsuback, 0, u16(id) + [0] + codes)
}

func publishPacket(_ topic: String, _ payload: [UInt8], qos: UInt8, id: Int) -> [UInt8] {
    let identifier = qos > 0 ? u16(id) : []
    return packet(Packet.publish, qos << 1, str(topic) + identifier + [0] + payload)
}

/// One property's value as the peer read it.
enum Value: Equatable, CustomStringConvertible {
    case int(Int)
    case string(String)
    case bytes([UInt8])
    case pair(String, String)

    var description: String {
        switch self {
        case .int(let value): "\(value)"
        case .string(let value): "\"\(value)\""
        case .bytes(let value): "\(value)"
        case .pair(let key, let value): "(\(key), \(value))"
        }
    }
}

/// The kind of each property's value (3.1.2.11 and the rest of 2.2.2.2).
private let propertyKinds: [UInt8: String] = [
    0x01: "byte", 0x02: "u32", 0x03: "str", 0x08: "str", 0x09: "bin", 0x0B: "varint", 0x11: "u32",
    0x12: "str", 0x13: "u16", 0x15: "str", 0x16: "bin", 0x17: "byte", 0x18: "u32", 0x19: "byte",
    0x1A: "str", 0x1C: "str", 0x1F: "str", 0x21: "u16", 0x22: "u16", 0x23: "u16", 0x24: "byte",
    0x25: "byte", 0x26: "pair", 0x27: "u32", 0x28: "byte", 0x29: "byte", 0x2A: "byte",
]

/// What a peer could not read: the script stops, and its test fails.
struct PeerFailure: Error, CustomStringConvertible {
    let description: String
}

/// Reads a packet body front to back.
struct Reader {
    let bytes: [UInt8]
    var offset = 0

    init(_ bytes: [UInt8], offset: Int = 0) {
        self.bytes = bytes
        self.offset = offset
    }

    mutating func byte() -> Int {
        defer { offset += 1 }
        return Int(bytes[offset])
    }

    mutating func u16() -> Int {
        byte() << 8 | byte()
    }

    mutating func u32() -> Int {
        u16() << 16 | u16()
    }

    mutating func varint() -> Int {
        var value = 0
        var shift = 0
        while true {
            let b = byte()
            value |= (b & 0x7F) << shift
            if b & 0x80 == 0 {
                return value
            }
            shift += 7
        }
    }

    mutating func data() -> [UInt8] {
        let n = u16()
        defer { offset += n }
        return Array(bytes[offset..<offset + n])
    }

    mutating func text() -> String {
        String(decoding: data(), as: UTF8.self)
    }

    /// A property block: each identifier's values in order.
    mutating func properties() throws -> [UInt8: [Value]] {
        let end = varint() + offset
        var found: [UInt8: [Value]] = [:]
        while offset < end {
            let id = UInt8(byte())
            let value: Value
            switch propertyKinds[id] {
            case "byte": value = .int(byte())
            case "u16": value = .int(u16())
            case "u32": value = .int(u32())
            case "varint": value = .int(varint())
            case "str": value = .string(text())
            case "bin": value = .bytes(data())
            case "pair": value = .pair(text(), text())
            default: throw PeerFailure(description: "property 0x\(String(id, radix: 16))")
            }
            found[id, default: []].append(value)
        }
        return found
    }
}

/// What a CONNECT said.
struct Connect {
    let clientID: String
    let flags: Int
    let keepAlive: Int
    let properties: [UInt8: [Value]]

    init(_ body: [UInt8]) throws {
        var r = Reader(body)
        _ = r.data()  // the protocol name
        _ = r.byte()  // the version
        flags = r.byte()
        keepAlive = r.u16()
        properties = try r.properties()
        clientID = r.text()
    }
}

/// What an AUTH said: its reason and properties.
func authOf(_ body: [UInt8]) throws -> (reason: Int, properties: [UInt8: [Value]]) {
    guard let reason = body.first else {
        return (0, [:])
    }
    var r = Reader(body, offset: 1)
    return (Int(reason), try r.properties())
}

/// One accepted connection, read a packet at a time.
final class Link: @unchecked Sendable {
    let connection: NWConnection
    private var buffer: [UInt8] = []

    init(_ connection: NWConnection) {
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

    /// Fills the buffer to `count` bytes; false once the client went away.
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

    /// The next packet's type, flags and body; nil once the client went
    /// away.
    func read() async -> (kind: UInt8, flags: UInt8, body: [UInt8])? {
        guard await fill(1) else {
            return nil
        }
        let first = take(1)[0]
        var length = 0
        var shift = 0
        while true {
            guard await fill(1) else {
                return nil
            }
            let b = Int(take(1)[0])
            length |= (b & 0x7F) << shift
            if b & 0x80 == 0 {
                break
            }
            shift += 7
        }
        guard await fill(length) else {
            return nil
        }
        return (first >> 4, first & 0x0F, take(length))
    }

    /// The next packet's body, which must be of `kind`: the script stops,
    /// and its test fails, otherwise.
    func must(_ kind: UInt8) async throws -> [UInt8] {
        guard let (got, _, body) = await read() else {
            throw PeerFailure(description: "the client went away; waiting for packet type \(kind)")
        }
        guard got == kind else {
            throw PeerFailure(description: "packet type \(got), want \(kind)")
        }
        return body
    }

    func send(_ bytes: [UInt8]) async throws {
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
    func drain() async {
        while await read() != nil {}
    }
}

/// A listener on a free loopback port that runs its script on each
/// connection it accepts, in a task of its own. A test closes it at its end
/// (`close()`); a test that expects its scripts to run through calls `ok()`.
final class Peer: @unchecked Sendable {
    private static let queue = DispatchQueue(label: "weida.mqtt.peer")

    let address: String
    private let listener: NWListener
    private let lock = NSLock()
    private var running = 0
    private var failures: [String] = []
    private var connections: [NWConnection] = []

    private init(listener: NWListener, port: NWEndpoint.Port) {
        self.listener = listener
        address = "127.0.0.1:\(port.rawValue)"
    }

    /// Starts a peer; `tls`, when not nil, makes it speak TLS.
    static func start(
        tls: NWProtocolTLS.Options? = nil,
        _ script: @escaping @Sendable (Link) async throws -> Void
    ) async throws -> Peer {
        let parameters = tls.map { NWParameters(tls: $0, tcp: NWProtocolTCP.Options()) } ?? .tcp
        parameters.requiredLocalEndpoint = .hostPort(host: "127.0.0.1", port: .any)
        let listener = try NWListener(using: parameters)
        let accepted = Accepted()
        listener.newConnectionHandler = { accepted.peer?.accept($0, script) }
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
        let peer = Peer(listener: listener, port: port)
        accepted.peer = peer
        return peer
    }

    private func accept(_ connection: NWConnection, _ script: @escaping @Sendable (Link) async throws -> Void) {
        lock.withLock {
            running += 1
            connections.append(connection)
        }
        connection.start(queue: Peer.queue)
        Task {
            do {
                try await script(Link(connection))
            } catch {
                lock.withLock { failures.append("\(error)") }
            }
            connection.cancel()
            lock.withLock { running -= 1 }
        }
    }

    /// Waits until every script ran to its end (the client went away) and
    /// records what one threw.
    func ok(sourceLocation: SourceLocation = #_sourceLocation) async throws {
        try await until { lock.withLock { running == 0 } }
        for failure in lock.withLock({ failures }) {
            Issue.record("the scripted peer: \(failure)", sourceLocation: sourceLocation)
        }
    }

    /// Stops listening and ends every connection.
    func close() {
        listener.cancel()
        lock.withLock { connections }.forEach { $0.cancel() }
    }

    /// A peer that answers the CONNECT with a CONNACK and then reads and
    /// ignores everything: it never acknowledges a publish.
    static func plain() async throws -> Peer {
        try await start { link in
            _ = try await link.must(Packet.connect)
            try await link.send(connack())
            await link.drain()
        }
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

/// Runs a closure once.
final class Once: @unchecked Sendable {
    private let lock = NSLock()
    private var done = false

    func run(_ body: () -> Void) {
        let first = lock.withLock {
            defer { done = true }
            return !done
        }
        if first {
            body()
        }
    }
}
