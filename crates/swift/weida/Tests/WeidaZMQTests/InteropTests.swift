// The integration tier against libzmq: this module and pyzmq over libzmq in
// a Python subprocess (the Python package's tests/integration/test_interop.py,
// as the Go package ported it). Every pairing both implementations support,
// each with this module as the bound and as the connecting side and in
// either role of the pattern (four runs per pattern), and PLAIN and CURVE
// with the security server on each side in turn.
//
// The peer is the JavaScript package's crates/js/weida-zmq/test/integration/
// pyzmq_peer.py (one JSON request per line on stdin, one answer per line on
// stdout, frames as hex), the one the Go package copied. Which Python: the
// command WEIDA_ZMQ_PYTHON names (words split on spaces), else `uv run
// --offline --no-project --with pyzmq python`, which answers from uv's cache
// only, so a run never downloads. Where neither imports zmq, every test here
// is skipped, naming the command that makes one available. A subprocess is
// macOS's (Foundation has no Process on iOS), so the file is compiled for
// macOS only.

#if os(macOS)

import Foundation
import Testing
import WeidaTestSupport

@testable import WeidaZMQ

enum Pyzmq {
    /// The Python that runs the peer.
    static let command: [String] = {
        if let named = ProcessInfo.processInfo.environment["WEIDA_ZMQ_PYTHON"], !named.isEmpty {
            return named.split(separator: " ").map(String.init)
        }
        return ["uv", "run", "--offline", "--no-project", "--with", "pyzmq", "python"]
    }()

    /// The peer's script.
    static let script: String = {
        var root = URL(fileURLWithPath: #filePath)
        for _ in 0..<6 {
            root.deleteLastPathComponent()
        }
        return root.appendingPathComponent("crates/js/weida-zmq/test/integration/pyzmq_peer.py").path
    }()

    /// What the probe found: pyzmq's and libzmq's versions and whether
    /// libzmq has CURVE; nil when no Python imports zmq.
    static let info: (pyzmq: String, libzmq: String, curve: Bool)? = {
        let probe = Process()
        probe.executableURL = URL(fileURLWithPath: "/usr/bin/env")
        probe.arguments = command + [
            "-c", "import json, zmq; print(json.dumps([zmq.__version__, zmq.zmq_version(), bool(zmq.has('curve'))]))",
        ]
        let out = Pipe()
        probe.standardOutput = out
        probe.standardError = FileHandle.nullDevice
        guard (try? probe.run()) != nil else {
            return nil
        }
        let data = out.fileHandleForReading.readDataToEndOfFile()
        probe.waitUntilExit()
        guard probe.terminationStatus == 0,
            let line = String(decoding: data, as: UTF8.self).split(separator: "\n").last,
            let fields = try? JSONSerialization.jsonObject(with: Data(line.utf8)) as? [Any], fields.count == 3,
            let pyzmq = fields[0] as? String, let libzmq = fields[1] as? String, let curve = fields[2] as? Bool
        else {
            return nil
        }
        return (pyzmq, libzmq, curve)
    }()

    static let absent: Comment = """
        pyzmq is absent: set WEIDA_ZMQ_PYTHON to a Python that imports zmq, or put pyzmq in uv's cache once \
        with: uv run --no-project --with pyzmq python -c 'import zmq'
        """
}

/// One peer process: requests answered in order.
final class PyzmqPeer: @unchecked Sendable {
    private let process = Process()
    private let input: FileHandle
    private var lines: AsyncLineSequence<FileHandle.AsyncBytes>.AsyncIterator
    private var closed = false
    /// The exit status once the peer exited (`terminationHandler`).
    private let exited = Box<Int32?>(nil)

    init() throws {
        let stdin = Pipe()
        let stdout = Pipe()
        process.executableURL = URL(fileURLWithPath: "/usr/bin/env")
        process.arguments = Pyzmq.command + [Pyzmq.script]
        process.standardInput = stdin
        process.standardOutput = stdout
        process.standardError = FileHandle.standardError
        let exited = self.exited
        process.terminationHandler = { exited.value = $0.terminationStatus }
        try process.run()
        input = stdin.fileHandleForWriting
        lines = stdout.fileHandleForReading.bytes.lines.makeAsyncIterator()
    }

    /// Sends one request and returns its answer; a failure in the peer is
    /// thrown with its words.
    @discardableResult
    func request(_ request: [String: Any]) async throws -> [String: Any] {
        try input.write(contentsOf: try JSONSerialization.data(withJSONObject: request) + Data("\n".utf8))
        guard let line = try await lines.next() else {
            throw PeerFailure(description: "the pyzmq peer ended before answering \(request)")
        }
        let answer = try JSONSerialization.jsonObject(with: Data(line.utf8)) as? [String: Any] ?? [:]
        if let error = answer["error"] {
            throw PeerFailure(description: "pyzmq: \(error)")
        }
        return answer
    }

    /// Ends the peer process and waits for its exit, through its
    /// termination handler: `waitUntilExit()` on a thread of the cooperative
    /// pool, in a task that suspended since the process started, can miss
    /// the exit and wait for ever (WeidaNATSTests hung so).
    func close() async throws {
        if !closed {
            closed = true
            try await request(["op": "close"])
        }
        try input.close()
        try await until { exited.value != nil }
    }

    func socket(_ kind: String) async throws -> Foreign {
        Foreign(peer: self, id: try await request(["op": "socket", "kind": kind])["id"] as! Int, kind: kind)
    }
}

/// One end of an exchange, spoken by this module or by libzmq.
protocol End: Sendable {
    var kind: String { get }
    func bind() async throws -> String
    func connect(_ endpoint: String) async throws
    func subscribe(_ prefix: Data) async throws
    func send(_ message: Multipart) async throws
    func recv() async throws -> Multipart
    func tryRecv() async throws -> Multipart?
}

/// A socket of the pyzmq peer.
struct Foreign: End {
    let peer: PyzmqPeer
    let id: Int
    let kind: String

    func bind() async throws -> String {
        try await peer.request(["op": "bind", "id": id])["endpoint"] as! String
    }

    func connect(_ endpoint: String) async throws {
        try await peer.request(["op": "connect", "id": id, "endpoint": endpoint])
    }

    func subscribe(_ prefix: Data) async throws {
        try await peer.request(["op": "subscribe", "id": id, "prefix": hex(prefix)])
    }

    /// A socket attribute of pyzmq's (`plain_server`, `curve_secretkey`):
    /// octets as hex, the rest as JSON.
    func set(_ name: String, _ value: Any) async throws {
        let value: Any = (value as? Data).map(hex) ?? value
        try await peer.request(["op": "set", "id": id, "name": name, "value": value])
    }

    func send(_ message: Multipart) async throws {
        try await peer.request(["op": "send", "id": id, "frames": message.map(hex)])
    }

    func recv() async throws -> Multipart {
        try unhex(try await peer.request(["op": "recv", "id": id])["frames"])!
    }

    func tryRecv() async throws -> Multipart? {
        try unhex(try await peer.request(["op": "try_recv", "id": id])["frames"])
    }

    private func hex(_ data: Data) -> String {
        data.map { String(format: "%02x", $0) }.joined()
    }

    private func unhex(_ frames: Any?) throws -> Multipart? {
        guard let frames = frames as? [String] else {
            return nil
        }
        return try Multipart(
            frames.map { text in
                Data(stride(from: 0, to: text.count, by: 2).map { offset in
                    let start = text.index(text.startIndex, offsetBy: offset)
                    return UInt8(text[start..<text.index(start, offsetBy: 2)], radix: 16)!
                })
            })
    }
}

/// A socket of this module.
struct Native: End {
    let socket: Socket

    var kind: String { socket.socketType.name }

    func bind() async throws -> String {
        try await socket.bind("tcp://127.0.0.1:0")
    }

    func connect(_ endpoint: String) async throws {
        try await socket.connect(endpoint)
    }

    func subscribe(_ prefix: Data) async throws {
        try await (socket as! any Subscribing).subscribe(prefix)
    }

    func send(_ message: Multipart) async throws {
        switch socket {
        case let s as any Transmitting: try await s.send(message)
        case let s as any Reporting: _ = try await s.send(message)
        case let s as any Publishing: _ = try await s.send(message)
        default: throw PeerFailure(description: "a \(kind) does not send")
        }
    }

    func recv() async throws -> Multipart {
        try await (socket as! any Receiving).recv()
    }

    func tryRecv() async throws -> Multipart? {
        try await receive(socket as! any Receiving, within: .milliseconds(50))
    }
}

/// One message each way, in whatever shape the pattern requires.
func exchange(_ initiator: some End, _ responder: some End) async throws {
    switch (initiator.kind, responder.kind) {
    case ("PUB", "SUB"), ("XPUB", "XSUB"):
        if responder.kind == "SUB" {
            // A SUB's subscription travels with its session, so it is set
            // once: subscriptions are additive and not idempotent.
            try await responder.subscribe(Data("topic"))
        }
        // The slow joiner, which applies to the subscription too: an XSUB's
        // subscription is a message sent upstream, and a publisher with no
        // peer yet drops what it is given. So both are retried until
        // something crosses.
        while true {
            if responder.kind == "XSUB" {
                try await responder.send(frames("\u{01}topic"))
            }
            try await initiator.send(frames("topic", "payload"))
            if let got = try await responder.tryRecv() {
                #expect(got == frames("topic", "payload"))
                return
            }
            try await Task.sleep(for: .milliseconds(10))
        }
    case ("PUSH", "PULL"):
        try await initiator.send(frames("task"))
        #expect(try await responder.recv() == frames("task"))
    case ("PAIR", "PAIR"):
        try await initiator.send(frames("ping"))
        #expect(try await responder.recv() == frames("ping"))
        try await responder.send(frames("pong"))
        #expect(try await initiator.recv() == frames("pong"))
    default:
        // The request-reply family: the envelope is the pattern, so what a
        // ROUTER sees and what a REQ sends differ by exactly the frames the
        // RFC names.
        try await initiator.send(initiator.kind == "DEALER" ? frames("", "question") : frames("question"))
        let request = try await responder.recv()
        #expect(request.last == Data("question"), "\(texts(request))")
        if responder.kind == "ROUTER" {
            try await responder.send(try Multipart(request.dropLast() + [Data("answer")]))
        } else {
            try await responder.send(frames("answer"))
        }
        #expect(try await initiator.recv().last == Data("answer"))
    }
}

@Suite(.enabled(if: integration), .enabled(if: Pyzmq.info != nil, Pyzmq.absent))
struct InteropTests {
    static let pairings = [
        ("REQ", "REP"), ("DEALER", "ROUTER"), ("DEALER", "REP"), ("REQ", "ROUTER"), ("PUSH", "PULL"),
        ("PUB", "SUB"), ("XPUB", "XSUB"), ("PAIR", "PAIR"),
    ]

    /// This module in either role, binding and connecting.
    static let sides = [
        (nativeFirst: true, nativeBinds: true), (nativeFirst: true, nativeBinds: false),
        (nativeFirst: false, nativeBinds: true), (nativeFirst: false, nativeBinds: false),
    ]

    static func type(_ name: String) -> SocketType {
        SocketType.allCases.first { $0.name == name }!
    }

    @Test(arguments: pairings, sides)
    func everyPairingBothImplementationsSupport(
        pairing: (String, String), side: (nativeFirst: Bool, nativeBinds: Bool)
    ) async throws {
        let context = try Context(workerThreads: 2)
        let peer = try PyzmqPeer()
        let native = try Native(socket: makeSocket(InteropTests.type(side.nativeFirst ? pairing.0 : pairing.1), context))
        defer { native.socket.close() }
        let foreign = try await peer.socket(side.nativeFirst ? pairing.1 : pairing.0)
        let first: any End = side.nativeFirst ? native : foreign
        let second: any End = side.nativeFirst ? foreign : native
        let (binder, dialler) = side.nativeBinds == side.nativeFirst ? (first, second) : (second, first)
        try await dialler.connect(try await binder.bind())
        try await exchange(first, second)
        try await peer.close()
    }

    @Test func plainWithThisModuleAsTheServer() async throws {
        // A ZAP handler written in Swift authorizes a libzmq client.
        let context = try Context(workerThreads: 2)
        let peer = try PyzmqPeer()
        let handler = try await ZapHandler(context) { request in
            #expect(request.mechanism == "PLAIN" && request.plain?.username == Data("admin"))
            #expect(request.plain?.password == Data("secret"))
            return try ZapReply.allowed(requestID: request.requestID, userID: "admin")
        }
        var options = SocketOptions()
        try options.set("ZMQ_PLAIN_SERVER", true)
        try options.set("ZMQ_ZAP_DOMAIN", "interop")
        let server = try PullSocket(context, options: options)
        defer { server.close() }
        let endpoint = try await server.bind("tcp://127.0.0.1:0")
        let client = try await peer.socket("PUSH")
        try await client.set("plain_username", Data("admin"))
        try await client.set("plain_password", Data("secret"))
        try await client.connect(endpoint)
        try await client.send(frames("plain from libzmq"))
        #expect(try await server.recv() == frames("plain from libzmq"))
        #expect(handler.requests.value.count == 1)
        await handler.stop()
        try await peer.close()
    }

    @Test func plainWithLibzmqAsTheServer() async throws {
        // libzmq's own authenticator, and this module as the PLAIN client.
        let context = try Context(workerThreads: 2)
        let peer = try PyzmqPeer()
        try await peer.request(["op": "auth_plain", "passwords": ["admin": "secret"]])
        let server = try await peer.socket("PULL")
        try await server.set("plain_server", true)
        let endpoint = try await server.bind()
        var options = SocketOptions()
        try options.set("ZMQ_PLAIN_USERNAME", "admin")
        try options.set("ZMQ_PLAIN_PASSWORD", "secret")
        let client = try PushSocket(context, options: options)
        defer { client.close() }
        try await client.connect(endpoint)
        try await client.send(frames("plain from weida"))
        #expect(try await server.recv() == frames("plain from weida"))
        try await peer.close()
    }

    @Test(.enabled(if: Pyzmq.info?.curve == true, "the installed libzmq has no CURVE; it needs libsodium"))
    func curveWithThisModuleAsTheServer() async throws {
        // CURVE, with the boxes opened by libsodium on the other side.
        let server = try curveKeypair()
        let client = try curveKeypair()
        let context = try Context(workerThreads: 2)
        let peer = try PyzmqPeer()
        let handler = try await ZapHandler(context) { request in
            #expect(request.mechanism == "CURVE" && request.credentials == [client.public.bytes])
            return try ZapReply.allowed(requestID: request.requestID, userID: "curve-client")
        }
        var options = SocketOptions()
        try options.set("ZMQ_CURVE_SERVER", true)
        try options.set("ZMQ_CURVE_SECRETKEY", .curveKey(server.secret))
        try options.set("ZMQ_ZAP_DOMAIN", "interop")
        let sink = try PullSocket(context, options: options)
        defer { sink.close() }
        let endpoint = try await sink.bind("tcp://127.0.0.1:0")
        let source = try await peer.socket("PUSH")
        try await source.set("curve_serverkey", Data(server.public.z85.utf8))
        try await source.set("curve_publickey", Data(client.public.z85.utf8))
        try await source.set("curve_secretkey", Data(client.secret.z85.utf8))
        try await source.connect(endpoint)
        try await source.send(frames("curve from libzmq"))
        #expect(try await sink.recv() == frames("curve from libzmq"))
        await handler.stop()
        try await peer.close()
    }

    @Test(.enabled(if: Pyzmq.info?.curve == true, "the installed libzmq has no CURVE; it needs libsodium"))
    func curveWithLibzmqAsTheServer() async throws {
        let server = try curveKeypair()
        let client = try curveKeypair()
        let context = try Context(workerThreads: 2)
        let peer = try PyzmqPeer()
        try await peer.request(["op": "auth_curve_any"])
        let sink = try await peer.socket("PULL")
        try await sink.set("curve_server", true)
        try await sink.set("curve_secretkey", Data(server.secret.z85.utf8))
        try await sink.set("curve_publickey", Data(server.public.z85.utf8))
        let endpoint = try await sink.bind()
        var options = SocketOptions()
        try options.set("ZMQ_CURVE_SERVERKEY", .curveKey(server.public))
        try options.set("ZMQ_CURVE_PUBLICKEY", .curveKey(client.public))
        try options.set("ZMQ_CURVE_SECRETKEY", .curveKey(client.secret))
        let source = try PushSocket(context, options: options)
        defer { source.close() }
        try await source.connect(endpoint)
        try await source.send(frames("curve from weida"))
        #expect(try await sink.recv() == frames("curve from weida"))
        try await peer.close()
    }

    @Test func aRepOfThisModuleAnswersALibzmqReq() async throws {
        // A receive of this module parked before libzmq's REQ connects, woken
        // by what libzmq sends.
        let context = try Context(workerThreads: 2)
        let peer = try PyzmqPeer()
        let server = try RepSocket(context)
        defer { server.close() }
        let endpoint = try await server.bind("tcp://127.0.0.1:0")
        let received = Task { try await server.recv() }
        try await untilParked(server)
        let client = try await peer.socket("REQ")
        try await client.connect(endpoint)
        try await client.send(frames("from libzmq"))
        #expect(try await received.value == frames("from libzmq"))
        _ = try await server.send(frames("from weida"))
        #expect(try await client.recv() == frames("from weida"))
        try await peer.close()
    }
}

#endif
