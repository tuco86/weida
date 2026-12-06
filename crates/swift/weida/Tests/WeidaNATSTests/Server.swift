// The NATS server the integration tests play against, scripted in Swift (the
// Python package's tests/integration/scripted.py and tls_peer.py, Go's
// scripted_test.go) over WeidaTestSupport's `Peer`: a listener on a loopback
// port the kernel chose, with the server half written by hand, because that
// is the only way to assert what the client put on the wire and in what
// order. It routes: SUB is recorded, a publication is delivered to every
// matching subscription by the sid that subscription chose (one copy per
// queue group), a request nobody is subscribed to gets the NATS/1.0 503
// where the client negotiated it, and UNSUB <sid> <max> stops delivery at
// the count. None of it is client behaviour. With TLS terms it upgrades
// each connection in place after its INFO, as a NATS server does.

import Foundation
import Network
import WeidaTestSupport

@testable import WeidaNATS

/// An INFO that offers everything this client can claim: headers, so
/// no_responders is negotiable, and protocol level 1.
func fullInfo() -> [String: any Sendable] {
    [
        "server_id": "SCRIPTED", "server_name": "scripted", "version": "2.14.0", "proto": 1,
        "max_payload": 1_048_576, "headers": true,
    ]
}

/// The server's rule: `*` is exactly one token, `>` one or more, last.
func subjectMatches(_ pattern: String, _ subject: String) -> Bool {
    let tokens = pattern.split(separator: ".", omittingEmptySubsequences: false)
    let parts = subject.split(separator: ".", omittingEmptySubsequences: false)
    for (i, token) in tokens.enumerated() {
        if token == ">" {
            return i < parts.count
        }
        if i >= parts.count || token != "*" && token != parts[i] {
            return false
        }
    }
    return tokens.count == parts.count
}

/// One operation the client sent, flat enough to assert on.
struct WireOp: Sendable {
    var verb: String
    var subject = ""
    var replyTo = ""
    var queueGroup = ""
    var sid = 0
    var payload: [UInt8] = []
    var headers: [Header] = []
    var status = -1
    var statusDescription = ""
    var maxMsgs = -1

    /// The operation as one assertable line; `-` stands for an absent
    /// optional argument (Python's Op.render).
    var rendered: String {
        func dash(_ s: String) -> String { s.isEmpty ? "-" : s }
        let body = dash(String(decoding: payload, as: UTF8.self))
        switch verb {
        case "PUB": return "PUB \(subject) \(dash(replyTo)) \(body)"
        case "HPUB": return "HPUB \(subject) \(dash(replyTo)) \(status < 0 ? "-" : "\(status)") \(body)"
        case "SUB": return "SUB \(subject) \(dash(queueGroup)) \(sid)"
        case "UNSUB": return "UNSUB \(sid) \(maxMsgs < 0 ? "-" : "\(maxMsgs)")"
        default: return verb
        }
    }
}

/// `NATS/1.0[ status[ description]]` and its `name: value` lines.
func block(_ headers: [Header], status: Int, description: String) -> [UInt8] {
    var line = "NATS/1.0"
    if status >= 0 {
        line += " \(status)"
        if !description.isEmpty {
            line += " \(description)"
        }
    }
    var out = line + "\r\n"
    for header in headers {
        out += "\(header.name): \(header.value)\r\n"
    }
    return Array((out + "\r\n").utf8)
}

/// The inverse, for asserting what the client sent.
func parseBlock(_ raw: [UInt8]) -> (headers: [Header], status: Int, description: String) {
    let lines = String(decoding: raw, as: UTF8.self).components(separatedBy: "\r\n")
    var status = -1
    var description = ""
    let tail = lines[0].dropFirst("NATS/1.0".count).trimmingCharacters(in: .whitespaces)
    if !tail.isEmpty {
        let parts = tail.split(separator: " ", maxSplits: 1)
        status = Int(parts[0]) ?? -1
        description = parts.count > 1 ? String(parts[1]) : ""
    }
    var headers: [Header] = []
    for entry in lines.dropFirst() where !entry.isEmpty {
        let parts = entry.split(separator: ":", maxSplits: 1)
        headers.append(Header(String(parts[0]), parts.count > 1 ? parts[1].trimmingCharacters(in: .whitespaces) : ""))
    }
    return (headers, status, description)
}

/// `MSG <subject> <sid> [reply-to] <#bytes>`.
func msg(_ subject: [UInt8], sid: Int, _ payload: [UInt8], replyTo: String = "") -> [UInt8] {
    let reply = replyTo.isEmpty ? "" : " \(replyTo)"
    return Array("MSG ".utf8) + subject + Array(" \(sid)\(reply) \(payload.count)\r\n".utf8) + payload + [13, 10]
}

/// `HMSG <subject> <sid> [reply-to] <#header bytes> <#total bytes>`.
func hmsg(_ subject: String, sid: Int, _ payload: [UInt8], headers: [Header], status: Int, description: String, replyTo: String) -> [UInt8] {
    let b = block(headers, status: status, description: description)
    let reply = replyTo.isEmpty ? "" : " \(replyTo)"
    return Array("HMSG \(subject) \(sid)\(reply) \(b.count) \(b.count + payload.count)\r\n".utf8) + b + payload + [13, 10]
}

/// What the scripted server could not read: the connection ends, and the
/// peer records it.
private func malformed(_ what: String) -> PeerFailure {
    PeerFailure(description: "the client wrote \(what)")
}

/// The scripted server. Every wait of a test on it is unbounded: the CI
/// job's budget is the hang guard.
final class Server: @unchecked Sendable {
    private final class Sub {
        let pattern: String
        let queueGroup: String
        let sid: Int
        var delivered = 0
        var maxMsgs = -1

        init(pattern: String, queueGroup: String, sid: Int) {
            self.pattern = pattern
            self.queueGroup = queueGroup
            self.sid = sid
        }
    }

    private(set) var peer: Peer!
    private let lock = NSLock()
    /// Called with each connection once its first line arrived (the TLS
    /// tests read the handshake there).
    private let watch: (@Sendable (PeerConnection) throws -> Void)?
    private var link: PeerConnection?
    private var connect: [String: Any] = [:]
    private var subs: [Sub] = []
    private var responders: [(subject: String, payload: [UInt8])] = []
    private var ops: [WireOp] = []
    private var consumed = 0
    private var connections = 0

    private init(watch: (@Sendable (PeerConnection) throws -> Void)?) {
        self.watch = watch
    }

    var port: UInt16 {
        peer.port
    }

    /// Starts a server that sends `info`; `tls`, when not nil, makes it
    /// upgrade each connection to TLS after the INFO. `watch` is called
    /// with each connection once its first line arrived.
    static func start(
        info: [String: any Sendable] = fullInfo(),
        tls: NWProtocolTLS.Options? = nil,
        watch: (@Sendable (PeerConnection) throws -> Void)? = nil
    ) async throws -> Server {
        let server = Server(watch: watch)
        let line = try server.infoLine(info)
        if let tls {
            server.peer = try await Peer.start(
                tls: tls,
                after: { connection in try await connection.send(line) },
                { connection in try await server.serve(connection) })
        } else {
            server.peer = try await Peer.start { connection in
                try await connection.send(line)
                try await server.serve(connection)
            }
        }
        return server
    }

    /// Ends the connections and the listener. The transport is closed on
    /// purpose: NATS has no CLOSE verb, so a server going away is the
    /// transport ending.
    func stop() {
        peer.close()
    }

    private func infoLine(_ info: [String: any Sendable]) throws -> [UInt8] {
        Array("INFO ".utf8) + Array(try JSONSerialization.data(withJSONObject: info, options: [.sortedKeys])) + [13, 10]
    }

    private func serve(_ connection: PeerConnection) async throws {
        lock.withLock {
            link = connection
            connections += 1
        }
        var first = true
        while let line = await connection.read(through: [13, 10]) {
            if first {
                first = false
                try watch?(connection)
            }
            let text = String(decoding: line.dropLast(2), as: UTF8.self)
            guard let op = try await read(connection, text) else {
                continue
            }
            lock.withLock {
                route(op)
                ops.append(op)
            }
        }
    }

    private func read(_ connection: PeerConnection, _ line: String) async throws -> WireOp? {
        let parts = line.split(separator: " ").map(String.init)
        guard let first = parts.first else {
            return nil
        }
        var op = WireOp(verb: first.uppercased())
        switch op.verb {
        case "PING":
            write(Array("PONG\r\n".utf8))
        case "PONG":
            break
        case "CONNECT":
            let json = Data(line.utf8.dropFirst("CONNECT ".count))
            guard let fields = try JSONSerialization.jsonObject(with: json) as? [String: Any] else {
                throw malformed("a CONNECT that is no JSON object: \(line)")
            }
            lock.withLock { connect = fields }
        case "SUB":
            // SUB <subject> [queue group] <sid>
            op.subject = parts[1]
            if parts.count == 4 {
                op.queueGroup = parts[2]
            }
            op.sid = Int(parts[parts.count - 1]) ?? -1
        case "UNSUB":
            op.sid = Int(parts[1]) ?? -1
            if parts.count == 3 {
                op.maxMsgs = Int(parts[2]) ?? -1
            }
        case "PUB":
            // PUB <subject> [reply-to] <#bytes>
            op.subject = parts[1]
            if parts.count == 4 {
                op.replyTo = parts[2]
            }
            op.payload = try await payload(connection, Int(parts[parts.count - 1]) ?? 0)
        case "HPUB":
            // HPUB <subject> [reply-to] <#header bytes> <#total bytes>
            op.subject = parts[1]
            if parts.count == 5 {
                op.replyTo = parts[2]
            }
            let headerLength = Int(parts[parts.count - 2]) ?? 0
            let body = try await payload(connection, Int(parts[parts.count - 1]) ?? 0)
            (op.headers, op.status, op.statusDescription) = parseBlock(Array(body.prefix(headerLength)))
            op.payload = Array(body.dropFirst(headerLength))
        default:
            throw malformed("an unknown operation: \(line)")
        }
        return op
    }

    private func payload(_ connection: PeerConnection, _ count: Int) async throws -> [UInt8] {
        guard let body = await connection.read(count + 2), body.suffix(2) == [13, 10] else {
            throw malformed("a payload not followed by CRLF")
        }
        return Array(body.prefix(count))
    }

    /// Records a SUB or UNSUB and delivers a publication. The lock is held.
    private func route(_ op: WireOp) {
        switch op.verb {
        case "SUB":
            subs.append(Sub(pattern: op.subject, queueGroup: op.queueGroup, sid: op.sid))
            return
        case "UNSUB":
            subs.removeAll { sub in
                guard sub.sid == op.sid else {
                    return false
                }
                if op.maxMsgs < 0 || sub.delivered >= op.maxMsgs {
                    return true
                }
                sub.maxMsgs = op.maxMsgs
                return false
            }
            return
        case "PUB", "HPUB":
            break
        default:
            return
        }
        var answered = false
        for responder in responders where subjectMatches(responder.subject, op.subject) && !op.replyTo.isEmpty {
            deliver(op.replyTo, responder.payload, headers: nil, status: -1, description: "", replyTo: "")
            answered = true
        }
        // The reply subject travels with the publication: what a responder
        // answers to.
        let delivered = deliver(
            op.subject, op.payload, headers: op.verb == "HPUB" ? op.headers : nil, status: op.status,
            description: op.statusDescription, replyTo: op.replyTo)
        if delivered || answered || op.replyTo.isEmpty {
            return
        }
        // No interest in the request's subject, so the fast no-responder
        // answer, which is only sent where the client negotiated it.
        if connect["no_responders"] as? Bool == true && connect["headers"] as? Bool == true {
            deliver(op.replyTo, [], headers: [], status: noResponders, description: "", replyTo: "")
        }
    }

    /// Writes one copy per matching subscription, one per queue group;
    /// headers nil is a MSG. The lock is held.
    @discardableResult
    private func deliver(
        _ subject: String, _ payload: [UInt8], headers: [Header]?, status: Int, description: String, replyTo: String
    ) -> Bool {
        var groups = Set<String>()
        let chosen = subs.filter { sub in
            guard subjectMatches(sub.pattern, subject) else {
                return false
            }
            return sub.queueGroup.isEmpty || groups.insert(sub.queueGroup).inserted
        }
        for sub in chosen {
            if let headers {
                writeLocked(hmsg(subject, sid: sub.sid, payload, headers: headers, status: status, description: description, replyTo: replyTo))
            } else {
                writeLocked(msg(Array(subject.utf8), sid: sub.sid, payload, replyTo: replyTo))
            }
            sub.delivered += 1
            if sub.maxMsgs >= 0 && sub.delivered >= sub.maxMsgs {
                subs.removeAll { $0 === sub }
            }
        }
        return !chosen.isEmpty
    }

    private func write(_ bytes: [UInt8]) {
        lock.withLock { writeLocked(bytes) }
    }

    /// Writes to the last connection, in the order of the calls: the send
    /// is queued on the connection under the lock.
    private func writeLocked(_ bytes: [UInt8]) {
        link?.connection.send(content: Data(bytes), completion: .idempotent)
    }

    /// Waits for the `count`th client's connection (after its TLS
    /// handshake, when the server speaks TLS).
    func connected(_ count: Int = 1) async throws {
        try await until { lock.withLock { connections >= count } }
    }

    /// Answers every request published to `subject` with `payload`: the
    /// responder of a test whose requester cannot be its own.
    func respond(to subject: String, with payload: String) {
        lock.withLock { responders.append((subject, Array(payload.utf8))) }
    }

    /// The next operation the client sent.
    func op() async throws -> WireOp {
        try await until { lock.withLock { consumed < ops.count } }
        return lock.withLock {
            defer { consumed += 1 }
            return ops[consumed]
        }
    }

    /// The operations up to and including the first with `verb`: the
    /// handshake writes a CONNECT and a PING before anything a test asked
    /// for.
    func ops(until verb: String) async throws -> [WireOp] {
        var got: [WireOp] = []
        while got.last?.verb != verb {
            got.append(try await op())
        }
        return got
    }

    /// The rendered operations up to and including `verb`.
    func rendered(until verb: String) async throws -> [String] {
        try await ops(until: verb).map(\.rendered)
    }

    /// Writes raw octets to the client.
    func send(_ text: String) {
        write(Array(text.utf8))
    }

    func sendMsg(_ subject: [UInt8], sid: UInt64, _ payload: String) {
        write(msg(subject, sid: Int(sid), Array(payload.utf8)))
    }

    func sendMsg(_ subject: String, sid: UInt64, _ payload: String) {
        sendMsg(Array(subject.utf8), sid: sid, payload)
    }

    func sendInfo(_ info: [String: any Sendable]) throws {
        write(try infoLine(info))
    }

    /// The last CONNECT the client sent.
    var connectLine: [String: Any] {
        lock.withLock { connect }
    }
}
