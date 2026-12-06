// The integration tier against fe2o3-amqp 0.18, a foreign peer and not a
// script: a client checked only against a server written by the same hand
// is checked against one opinion twice (the Python package's
// tests/integration/test_interop.py, the Go package's interop_test.go). The
// peer is the Rust example crates/amqp/weida-amqp/examples/fe2o3_peer.rs,
// run as a child process for one connection: it announces its port on its
// first line and exits 0 once its own assertions passed. It needs no
// broker; where it has not been built the suite skips with the command that
// builds it. macOS only: the peer is a process, which iOS has not.

#if os(macOS)
import Foundation
import Testing
import WeidaTestSupport

@testable import WeidaAMQP

/// One fe2o3-amqp connection as a child process.
final class Fe2o3: @unchecked Sendable {
    /// The built example under `$CARGO_TARGET_DIR`, else the workspace's
    /// target/, in the debug or the release profile; nil for none.
    static let binary: URL? = {
        var roots: [URL] = []
        if let dir = ProcessInfo.processInfo.environment["CARGO_TARGET_DIR"], !dir.isEmpty {
            roots.append(URL(fileURLWithPath: dir))
        }
        var root = URL(fileURLWithPath: #filePath)
        for _ in 0..<6 {
            root.deleteLastPathComponent()
        }
        roots.append(root.appendingPathComponent("target"))
        for root in roots {
            for profile in ["debug", "release"] {
                let candidate = root.appendingPathComponent(profile).appendingPathComponent("examples/fe2o3_peer")
                if FileManager.default.isExecutableFile(atPath: candidate.path) {
                    return candidate
                }
            }
        }
        return nil
    }()

    /// Why the suite skips, naming the command that builds the peer.
    static let absent: Comment = "the fe2o3-amqp peer has not been built: cargo build -p weida-amqp --example fe2o3_peer"

    private let process = Process()
    private let errors = Pipe()
    private let exited = Box<Int32?>(nil)
    let port: UInt16

    /// Starts the peer in `role` (receiver: it accepts one delivery;
    /// sender: it sends one and waits for its outcome) and reads the port
    /// it announced.
    init(_ role: String) async throws {
        let binary = try #require(Fe2o3.binary)
        let output = Pipe()
        process.executableURL = binary
        process.arguments = [role]
        process.standardOutput = output
        process.standardError = errors
        let exited = self.exited
        process.terminationHandler = { exited.value = $0.terminationStatus }
        try process.run()
        var line: String?
        for try await first in output.fileHandleForReading.bytes.lines {
            line = first
            break
        }
        guard let line, line.hasPrefix("PORT "), let port = UInt16(line.dropFirst(5).trimmingCharacters(in: .whitespaces)) else {
            process.terminate()
            throw PeerFailure(description: "the peer announced \(String(describing: line))")
        }
        self.port = port
    }

    deinit {
        if process.isRunning {
            process.terminate()
        }
    }

    /// Waits for the peer to exit and asserts it was satisfied.
    func finish(sourceLocation: SourceLocation = #_sourceLocation) async throws {
        try await until { exited.value != nil }
        if exited.value != 0 {
            let said = String(decoding: errors.fileHandleForReading.readDataToEndOfFile(), as: UTF8.self)
            Issue.record("the peer exited \(String(describing: exited.value)): \(said)", sourceLocation: sourceLocation)
        }
    }

    /// A connection to the peer, with no idle timeout.
    func connect() async throws -> Connection {
        try await WeidaAMQP.connect(
            "127.0.0.1", port: port, options: ConnectOptions(containerID: "weida-amqp-swift", idleTimeOut: .zero))
    }
}

@Suite(.enabled(if: integration), .enabled(if: Fe2o3.binary != nil, Fe2o3.absent))
struct InteropTests {
    @Test func aSendIsAcceptedByAFe2o3Receiver() async throws {
        // A foreign implementation's disposition, as a Swift outcome.
        let peer = try await Fe2o3("receiver")
        let connection = try await peer.connect()
        defer { connection.close() }
        let session = try await connection.begin()
        defer { session.close() }
        let sender = try await session.attach("swift-sender", .sender, address: "q1")
        defer { sender.close() }
        let outcome = try await sender.send(Message(.bytes(Data("from weida-amqp-swift"))))
        #expect(outcome?.kind == .accepted && outcome?.mayBeRedelivered == false)
        try await connection.shutdown()
        try await peer.finish()
    }

    @Test func aDeliveryFromAFe2o3SenderIsSettledFromSwift() async throws {
        // The other direction: credit granted from Swift, the peer's message
        // arriving with its sections, and the accept reaching it as a
        // disposition: the peer's own send returns only once that outcome
        // landed, so the assertion is the peer's.
        let peer = try await Fe2o3("sender")
        let connection = try await peer.connect()
        defer { connection.close() }
        let session = try await connection.begin()
        defer { session.close() }
        let receiver = try await session.attach("swift-receiver", .receiver, address: "q1")
        defer { receiver.close() }
        try await receiver.grantCredit(1)
        let delivery = try #require(try await receiver.nextDelivery())
        #expect(try delivery.sections().body == .text("from fe2o3-amqp"))
        try await receiver.accept(delivery.id)
        try await connection.shutdown()
        try await peer.finish()
    }

    @Test func aPipelinedSendIsSettledByTheSamePeer() async throws {
        // The send without its wait, and the wait for its outcome apart,
        // from a task of its own.
        let peer = try await Fe2o3("receiver")
        let connection = try await peer.connect()
        defer { connection.close() }
        let session = try await connection.begin()
        defer { session.close() }
        let sender = try await session.attach("swift-sender", .sender, address: "q1")
        defer { sender.close() }
        let sent = try await sender.sendNowait(Message(.bytes(Data("pipelined"))))
        let outcome = try await Task.detached { try await sender.settled(sent.deliveryID) }.value
        #expect(outcome.kind == .accepted)
        try await connection.shutdown()
        try await peer.finish()
    }
}
#endif
