// A scripted MQTT 5.0 peer: the broker's side of a few packets over a
// loopback socket (the Python package's tests/integration/peer.py). No broker
// could be made to misbehave on cue for what the tests that use it are about
// (a TLS handshake, the AUTH rounds, a publish never acknowledged), so the
// peer reads a packet at a time and answers what the test's script says,
// over WeidaTestSupport's listener, which also speaks TLS for the TLS tests.

import Foundation
import WeidaTestSupport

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
typealias Link = PeerConnection

extension PeerConnection {
    /// The next packet's type, flags and body; nil once the client went
    /// away.
    func read() async -> (kind: UInt8, flags: UInt8, body: [UInt8])? {
        guard let first = await read(1)?.first else {
            return nil
        }
        var length = 0
        var shift = 0
        while true {
            guard let b = await read(1)?.first else {
                return nil
            }
            length |= Int(b & 0x7F) << shift
            if b & 0x80 == 0 {
                break
            }
            shift += 7
        }
        guard let body = await read(length) else {
            return nil
        }
        return (first >> 4, first & 0x0F, body)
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
}

extension Peer {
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
