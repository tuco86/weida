// A scripted AMQP 1.0 peer: the other end of a few exchanges over a
// loopback socket, plain, TLS from the first octet or TLS layered after the
// TLS protocol header (the Python package's tests/integration/peer.py, the
// Go package's peer_test.go). Not a broker: it holds no nodes and remembers
// nothing beyond one link, and it is written by hand so the assertions are
// about what this target put on the wire: its encoder and its reader are
// its own, independent of the target's codec. It runs on WeidaTestSupport's
// listener.
//
// Two rules the specification fixes and the peer follows: role is a boolean
// where true means receiver, and an answering attach echoes the client's
// link name, because that is what correlates it.

import Foundation
import Network
import Testing
import WeidaTestSupport

@testable import WeidaAMQP

// Part 2 section 2.7's descriptors, and the others the scripts use.
let pOpen: UInt8 = 0x10
let pBegin: UInt8 = 0x11
let pAttach: UInt8 = 0x12
let pFlow: UInt8 = 0x13
let pTransfer: UInt8 = 0x14
let pDisposition: UInt8 = 0x15
let pDetach: UInt8 = 0x16
let pEnd: UInt8 = 0x17
let pClose: UInt8 = 0x18
let pError: UInt8 = 0x1D
let pSource: UInt8 = 0x28
let pTarget: UInt8 = 0x29
let pAccepted: UInt8 = 0x24
let pRejected: UInt8 = 0x25
let pReleased: UInt8 = 0x26
let pModified: UInt8 = 0x27
let pHeader: UInt8 = 0x70
let pDeliveryAnnotations: UInt8 = 0x71
let pMessageAnnotations: UInt8 = 0x72
let pProperties: UInt8 = 0x73
let pApplicationProperties: UInt8 = 0x74
let pData: UInt8 = 0x75
let pAMQPSequence: UInt8 = 0x76
let pAMQPValue: UInt8 = 0x77
let pSASLMechanisms: UInt8 = 0x40
let pSASLInit: UInt8 = 0x41
let pSASLOutcome: UInt8 = 0x44
/// The channel and the link handle this peer answers with: other numbers
/// than the client's, so a client that confused the two would be seen.
let peerChannel = 4
let peerLinkHandle = 11

let amqpHeader: [UInt8] = Array("AMQP".utf8) + [0, 1, 0, 0]
let saslHeader: [UInt8] = Array("AMQP".utf8) + [3, 1, 0, 0]
let tlsHeader: [UInt8] = Array("AMQP".utf8) + [2, 1, 0, 0]

// MARK: Encoding

func u32(_ value: Int) -> [UInt8] {
    [UInt8(value >> 24 & 0xFF), UInt8(value >> 16 & 0xFF), UInt8(value >> 8 & 0xFF), UInt8(value & 0xFF)]
}

func variable(_ small: UInt8, _ large: UInt8, _ bytes: [UInt8]) -> [UInt8] {
    bytes.count < 256 ? [small, UInt8(bytes.count)] + bytes : [large] + u32(bytes.count) + bytes
}

func pstr(_ text: String) -> [UInt8] { variable(0xA1, 0xB1, Array(text.utf8)) }
func psym(_ text: String) -> [UInt8] { variable(0xA3, 0xB3, Array(text.utf8)) }
func pbin(_ bytes: [UInt8]) -> [UInt8] { variable(0xA0, 0xB0, bytes) }
func pushort(_ value: Int) -> [UInt8] { [0x60, UInt8(value >> 8 & 0xFF), UInt8(value & 0xFF)] }
func pnull() -> [UInt8] { [0x40] }
func pbool(_ value: Bool) -> [UInt8] { [value ? 0x41 : 0x42] }

func puint(_ value: Int) -> [UInt8] {
    if value == 0 {
        return [0x43]
    }
    if value < 256 {
        return [0x52, UInt8(value)]
    }
    return [0x70] + u32(value)
}

/// A described list with a smallulong descriptor, always list32: these
/// tests care about correctness, not compactness.
func described(_ code: UInt8, _ items: [UInt8]...) -> [UInt8] {
    let body = items.flatMap { $0 }
    return [0x00, 0x53, code, 0xD0] + u32(body.count + 4) + u32(items.count) + body
}

/// An error: a condition symbol and a description.
func perror(_ condition: String, _ description: String) -> [UInt8] {
    described(pError, psym(condition), pstr(description))
}

/// An array8 of sym8 elements.
func psymbols(_ texts: String...) -> [UInt8] {
    let elements = texts.flatMap { [UInt8($0.utf8.count)] + Array($0.utf8) }
    return [0xE0, UInt8(elements.count + 2), UInt8(texts.count), 0xA3] + elements
}

/// One AMQP frame (type 0, Part 2 section 2.3.1); a payload follows its
/// performative.
func pframe(_ channel: Int, _ body: [UInt8], _ payload: [UInt8] = []) -> [UInt8] {
    let all = body + payload
    return u32(8 + all.count) + [2, 0, UInt8(channel >> 8 & 0xFF), UInt8(channel & 0xFF)] + all
}

/// One SASL frame (type 1) on channel 0.
func saslFrame(_ body: [UInt8]) -> [UInt8] {
    u32(8 + body.count) + [2, 1, 0, 0] + body
}

func dataSection(_ bytes: [UInt8]) -> [UInt8] { [0x00, 0x53, pData] + pbin(bytes) }
func valueSection(_ text: String) -> [UInt8] { [0x00, 0x53, pAMQPValue] + pstr(text) }

// MARK: Reading

/// What the peer's reader makes of a value: an unsigned integer is `.uint`,
/// a signed one `.int`, a uuid its `.bytes`, an array a `.list`.
indirect enum P: Equatable, CustomStringConvertible {
    case null
    case bool(Bool)
    case uint(UInt64)
    case int(Int64)
    case bytes([UInt8])
    case string(String)
    case symbol(String)
    case described(P, P)
    case list([P])
    case map([P])

    var description: String {
        switch self {
        case .null: "null"
        case .bool(let v): "\(v)"
        case .uint(let v): "\(v)"
        case .int(let v): "\(v)i"
        case .bytes(let v): "\(v)"
        case .string(let v): "\"\(v)\""
        case .symbol(let v): ":\(v)"
        case .described(let d, let v): "<\(d) \(v)>"
        case .list(let v): "\(v)"
        case .map(let v): "map\(v)"
        }
    }

    /// A described value's descriptor code and its list's fields.
    var performative: (code: UInt64, fields: [P])? {
        guard case .described(.uint(let code), let value) = self else {
            return nil
        }
        if case .list(let fields) = value {
            return (code, fields)
        }
        return (code, [])
    }
}

/// The `i`th field of a performative, nil past its end.
func field(_ fields: [P], _ i: Int) -> P? {
    i < fields.count ? fields[i] : nil
}

struct PReader {
    let bytes: [UInt8]
    var at = 0

    init(_ bytes: [UInt8]) {
        self.bytes = bytes
    }

    mutating func take(_ n: Int) throws -> [UInt8] {
        guard at + n <= bytes.count else {
            throw PeerFailure(description: "the peer read past the end of \(bytes)")
        }
        defer { at += n }
        return Array(bytes[at..<at + n])
    }

    mutating func be(_ n: Int) throws -> UInt64 {
        try take(n).reduce(0) { $0 << 8 | UInt64($1) }
    }

    mutating func value() throws -> P {
        let code = try take(1)[0]
        if code == 0x00 {
            let descriptor = try value()
            return .described(descriptor, try value())
        }
        return try value(of: code)
    }

    mutating func value(of code: UInt8) throws -> P {
        switch code {
        case 0x40: return .null
        case 0x41: return .bool(true)
        case 0x42: return .bool(false)
        case 0x56: return .bool(try take(1)[0] != 0)
        case 0x43, 0x44: return .uint(0)
        case 0x45: return .list([])
        case 0x50, 0x52, 0x53: return .uint(try be(1))
        case 0x51, 0x54, 0x55: return .int(Int64(Int8(bitPattern: try take(1)[0])))
        case 0x60: return .uint(try be(2))
        case 0x70: return .uint(try be(4))
        case 0x71: return .int(Int64(Int32(bitPattern: UInt32(try be(4)))))
        case 0x80: return .uint(try be(8))
        case 0x81, 0x83: return .int(Int64(bitPattern: try be(8)))
        case 0x98: return .bytes(try take(16))
        case 0xA0, 0xA1, 0xA3, 0xB0, 0xB1, 0xB3:
            let n = Int(try be(code >= 0xB0 ? 4 : 1))
            let raw = try take(n)
            switch code {
            case 0xA0, 0xB0: return .bytes(raw)
            case 0xA3, 0xB3: return .symbol(String(decoding: raw, as: UTF8.self))
            default: return .string(String(decoding: raw, as: UTF8.self))
            }
        case 0xC0, 0xC1, 0xD0, 0xD1:
            let wide = code >= 0xD0
            let size = Int(try be(wide ? 4 : 1)) - (wide ? 4 : 1)
            let count = Int(try be(wide ? 4 : 1))
            var inner = PReader(try take(size))
            var items: [P] = []
            for _ in 0..<count {
                items.append(try inner.value())
            }
            return code == 0xC1 || code == 0xD1 ? .map(items) : .list(items)
        case 0xE0, 0xF0:
            let wide = code == 0xF0
            let size = Int(try be(wide ? 4 : 1)) - (wide ? 4 : 1)
            let count = Int(try be(wide ? 4 : 1))
            var inner = PReader(try take(size))
            let element = try inner.take(1)[0]
            var items: [P] = []
            for _ in 0..<count {
                items.append(try inner.value(of: element))
            }
            return .list(items)
        default:
            throw PeerFailure(description: "the peer cannot read the constructor 0x\(String(code, radix: 16))")
        }
    }
}

// MARK: The exchanges

/// One accepted connection as the scripts see it, read a frame at a time.
final class Wire: @unchecked Sendable {
    let connection: PeerConnection
    private var deliveryID = 0

    init(_ connection: PeerConnection) {
        self.connection = connection
    }

    func write(_ bytes: [UInt8]) async throws {
        try await connection.send(bytes)
    }

    func read(_ n: Int) async throws -> [UInt8] {
        guard let bytes = await connection.read(n) else {
            throw PeerFailure(description: "the client went away; the peer was reading \(n) octets")
        }
        return bytes
    }

    /// The next frame's type and body.
    func frame() async throws -> (type: UInt8, body: [UInt8]) {
        let head = try await read(8)
        let size = head[0..<4].reduce(0) { $0 << 8 | Int($1) }
        return (head[5], try await read(size - 8))
    }

    /// The next performative, past the empty frames of a keep-alive: its
    /// code, its fields, and what follows its list (a transfer's payload).
    func performative() async throws -> (code: UInt8, fields: [P], payload: [UInt8]) {
        while true {
            let (_, body) = try await frame()
            if body.isEmpty {
                continue
            }
            var reader = PReader(body)
            guard let (code, fields) = try reader.value().performative else {
                throw PeerFailure(description: "a frame that is no performative: \(body)")
            }
            return (UInt8(code), fields, Array(body[reader.at...]))
        }
    }

    /// The next performative, which must be `code`.
    @discardableResult
    func must(_ code: UInt8) async throws -> [P] {
        let (got, fields, _) = try await performative()
        guard got == code else {
            throw PeerFailure(description: "the peer read performative 0x\(String(got, radix: 16)), want 0x\(String(code, radix: 16))")
        }
        return fields
    }

    /// Reads performatives until one of `code` and returns its fields.
    @discardableResult
    func expect(_ code: UInt8) async throws -> [P] {
        while true {
            let (got, fields, _) = try await performative()
            if got == code {
                return fields
            }
        }
    }

    /// The SASL layer of a server that offers `mechanism` and accepts the
    /// client's init: what the client sent, its mechanism and initial
    /// response (nil for none). Before `handshake`.
    func sasl(_ mechanism: String) async throws -> (mechanism: String, response: [UInt8]?) {
        let header = try await read(8)
        guard header == saslHeader else {
            throw PeerFailure(description: "the SASL header, not \(header)")
        }
        try await write(saslHeader)
        try await write(saslFrame(described(pSASLMechanisms, psymbols(mechanism))))
        let (_, body) = try await frame()
        var reader = PReader(body)
        guard let (code, fields) = try reader.value().performative, code == UInt64(pSASLInit),
            case .symbol(let chosen) = field(fields, 0)
        else {
            throw PeerFailure(description: "no sasl-init: \(body)")
        }
        try await write(saslFrame(described(pSASLOutcome, [0x50, 0])))
        if case .bytes(let response) = field(fields, 1) {
            return (chosen, response)
        }
        return (chosen, nil)
    }

    /// Answers the protocol header and the client's open as a peer called
    /// "scripted-peer" with max-frame-size 65536 and channel-max 15,
    /// offering `capabilities`.
    func handshake(_ capabilities: String...) async throws {
        let header = try await read(8)
        guard header == amqpHeader else {
            throw PeerFailure(description: "the AMQP header, not \(header)")
        }
        try await write(amqpHeader)
        try await must(pOpen)
        var items = [pstr("scripted-peer"), pnull(), puint(65536), pushort(15)]
        if !capabilities.isEmpty {
            let symbols = capabilities.flatMap { [UInt8($0.utf8.count)] + Array($0.utf8) }
            items += [pnull(), pnull(), pnull(), [0xE0, UInt8(symbols.count + 2), UInt8(capabilities.count), 0xA3] + symbols]
        }
        try await write(pframe(0, describedList(pOpen, items)))
    }

    /// Answers the client's begin on channel 4: remote-channel 0 (the
    /// client's), next-outgoing-id 0, `incomingWindow`, outgoing-window 400,
    /// handle-max 255.
    func answerBegin(_ incomingWindow: Int = 400) async throws {
        try await must(pBegin)
        try await write(pframe(peerChannel, described(pBegin, pushort(0), puint(0), puint(incomingWindow), puint(400), puint(255))))
    }

    /// Answers the client's attach on handle 11 in the role opposite the
    /// client's (`peerIsSender` is this peer's), with settle modes mixed and
    /// first and termini "q": the client's attach fields.
    @discardableResult
    func answerAttach(peerIsSender: Bool) async throws -> [P] {
        try await answerAttach(peerIsSender: peerIsSender, source: described(pSource, pstr("q")), target: described(pTarget, pstr("q")))
    }

    @discardableResult
    func answerAttach(peerIsSender: Bool, source: [UInt8], target: [UInt8]) async throws -> [P] {
        let fields = try await must(pAttach)
        guard case .string(let name) = field(fields, 0) else {
            throw PeerFailure(description: "an attach without a name: \(fields)")
        }
        try await write(
            pframe(
                peerChannel,
                described(
                    pAttach, pstr(name), puint(peerLinkHandle), pbool(!peerIsSender), [0x50, 2], [0x50, 0], source,
                    target, pnull(), pbool(false), peerIsSender ? puint(0) : pnull())))
        return fields
    }

    /// A flow carrying `credit` for handle 11, for a client that is the
    /// sender. A frame names the link by the sending end's handle.
    func grantCredit(_ credit: Int) async throws {
        try await write(
            pframe(
                peerChannel,
                described(
                    pFlow, puint(0), puint(400), puint(0), puint(400), puint(peerLinkHandle), puint(0), puint(credit),
                    puint(0), pbool(false), pbool(false))))
    }

    /// The next transfer's payload.
    func readTransfer() async throws -> [UInt8] {
        let (code, _, payload) = try await performative()
        guard code == pTransfer else {
            throw PeerFailure(description: "a transfer, not 0x\(String(code, radix: 16))")
        }
        return payload
    }

    /// A settled disposition from the receiver of delivery 0 with `state`
    /// (a described outcome).
    func settle(_ state: [UInt8]) async throws {
        try await write(pframe(peerChannel, described(pDisposition, pbool(true), puint(0), pnull(), pbool(true), state)))
    }

    /// A transfer on handle 11 with the next delivery-id and the tag
    /// t-<id>.
    func sendTransfer(_ payload: [UInt8], settled: Bool) async throws {
        let id = deliveryID
        deliveryID += 1
        try await write(
            pframe(
                peerChannel,
                described(pTransfer, puint(peerLinkHandle), puint(id), pbin(Array("t-\(id)".utf8)), puint(0), pbool(settled), pbool(false)),
                payload))
    }

    func sendDetach(_ error: [UInt8]) async throws {
        try await write(pframe(peerChannel, described(pDetach, puint(peerLinkHandle), pbool(true), error)))
    }

    func sendEnd(_ error: [UInt8]) async throws {
        try await write(pframe(peerChannel, described(pEnd, error)))
    }

    func sendClose(_ error: [UInt8]) async throws {
        try await write(pframe(0, described(pClose, error)))
    }

    /// Reads until the client's close and answers it.
    func expectClose() async throws {
        try await expect(pClose)
        try await sendClose(pnull())
    }

    /// Returns once the client closed the socket.
    func closed() async {
        await connection.drain()
    }

    /// A receiver's peer: the handshake, the begin, the answering attach as
    /// a sender, the client's flow.
    func sendingPeer() async throws {
        try await handshake()
        try await answerBegin()
        try await answerAttach(peerIsSender: true)
        try await expect(pFlow)
    }

    /// A sender's peer up to its grant of `credit`.
    func receivingPeer(_ credit: Int) async throws {
        try await handshake()
        try await answerBegin()
        try await answerAttach(peerIsSender: false)
        try await grantCredit(credit)
    }
}

/// `described` of a list of items built elsewhere.
func describedList(_ code: UInt8, _ items: [[UInt8]]) -> [UInt8] {
    let body = items.flatMap { $0 }
    return [0x00, 0x53, code, 0xD0] + u32(body.count + 4) + u32(items.count) + body
}

// MARK: The listener

/// How a peer speaks TLS: from the first octet, or after the TLS protocol
/// header in the clear (Part 5 section 5.2).
enum PeerTLS {
    case direct
    case layered
}

/// A plain peer running `script` on each connection.
func startPeer(_ script: @escaping @Sendable (Wire) async throws -> Void) async throws -> Peer {
    try await Peer.start { try await script(Wire($0)) }
}

/// A peer speaking TLS in `mode` with `options`.
func startPeer(
    _ mode: PeerTLS,
    _ options: NWProtocolTLS.Options,
    _ script: @escaping @Sendable (Wire) async throws -> Void
) async throws -> Peer {
    switch mode {
    case .direct:
        return try await Peer.start(tls: options) { try await script(Wire($0)) }
    case .layered:
        return try await Peer.start(
            tls: options,
            after: { clear in
                guard let header = await clear.read(8), header == tlsHeader else {
                    throw PeerFailure(description: "the TLS protocol header")
                }
                try await clear.send(tlsHeader)
            }
        ) { try await script(Wire($0)) }
    }
}

// MARK: The client's side

/// Connects to the peer as container "test" (unless `options` name one).
func connectTo(_ peer: Peer, _ options: ConnectOptions = ConnectOptions(containerID: "test")) async throws -> Connection {
    try await connect("127.0.0.1", port: peer.port, options: options)
}

/// A session on a connection to the peer.
func begun(_ peer: Peer) async throws -> (Connection, Session) {
    let connection = try await connectTo(peer)
    return (connection, try await connection.begin())
}

/// A link attached in `role` to `address` on a session of its own.
func attached(
    _ peer: Peer,
    _ name: String,
    _ role: Role,
    _ address: String?,
    _ options: AttachOptions = AttachOptions()
) async throws -> (Connection, Session, Link) {
    let (connection, session) = try await begun(peer)
    return (connection, session, try await session.attach(name, role, address: address, options: options))
}

/// Closes the connection the AMQP way and waits for the peer's scripts,
/// which must have thrown nothing.
func done(_ peer: Peer, _ connection: Connection) async throws {
    try await connection.shutdown()
    try await peer.ok()
}
