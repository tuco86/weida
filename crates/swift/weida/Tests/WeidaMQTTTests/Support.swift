import Foundation
import Testing

@testable import WeidaMQTT

/// Whether the integration tier runs (`WEIDA_INTEGRATION=1`).
let integration = ProcessInfo.processInfo.environment["WEIDA_INTEGRATION"] == "1"

/// The MQTTError `body` throws; records an issue when it throws none or
/// another error.
func mqttError<T>(
    _ body: () async throws -> T,
    sourceLocation: SourceLocation = #_sourceLocation
) async -> MQTTError? {
    do {
        let value = try await body()
        Issue.record("no error but \(value)", sourceLocation: sourceLocation)
    } catch let error as MQTTError {
        return error
    } catch {
        Issue.record("\(error) is not an MQTTError", sourceLocation: sourceLocation)
    }
    return nil
}

/// Waits until `condition` holds, checking every 10 ms. No bound: the CI
/// job's budget is the hang guard.
func until(_ condition: () -> Bool) async throws {
    while !condition() {
        try await Task.sleep(for: .milliseconds(10))
    }
}

/// The broker the interop tests run against: rumqttd 0.20.0 on
/// 127.0.0.1:21884, the listener of
/// crates/mqtt/weida-mqtt/tests/interop/rumqttd.toml. Not 1883: that is
/// where a developer's own broker lives.
enum Broker {
    static let address = "127.0.0.1:21884"

    /// Whether something answers on the broker's port, probed once.
    static let up: Bool = {
        let fd = socket(AF_INET, SOCK_STREAM, 0)
        guard fd >= 0 else {
            return false
        }
        defer { close(fd) }
        var target = sockaddr_in()
        target.sin_family = sa_family_t(AF_INET)
        target.sin_port = UInt16(21884).bigEndian
        target.sin_addr.s_addr = inet_addr("127.0.0.1")
        let status = withUnsafePointer(to: &target) {
            $0.withMemoryRebound(to: sockaddr.self, capacity: 1) {
                connect(fd, $0, socklen_t(MemoryLayout<sockaddr_in>.size))
            }
        }
        return status == 0
    }()

    /// Why a broker test skips, naming the command that starts one.
    static let startIt: Comment = """
        no MQTT broker on 127.0.0.1:21884. Start one with:
          cargo +1.99.1 install rumqttd --version 0.20.0
          rumqttd -c crates/mqtt/weida-mqtt/tests/interop/rumqttd.toml -q
        """
}

/// A Client Identifier no other run has used: sessions outlive a run by
/// design, and a second run of a session test would otherwise start against
/// the state the first one left.
func clientID() -> String {
    "w3sw-\(String(DispatchTime.now().uptimeNanoseconds, radix: 16))-\(UUID().uuidString.prefix(8))"
}

/// Asserts that no delivery arrives on `events` within `window`: a receive
/// cancelled after it ends with nothing (a negative window, AGENTS.md).
func nothingWithin(
    _ events: Events,
    _ window: Duration,
    sourceLocation: SourceLocation = #_sourceLocation
) async throws {
    let receive = Task { try await events.next() }
    try await Task.sleep(for: window)
    receive.cancel()
    do {
        let delivery = try await receive.value
        Issue.record("within \(window): \(String(describing: delivery)), want nothing", sourceLocation: sourceLocation)
    } catch is CancellationError {
    }
}

extension Data {
    init(_ string: String) {
        self.init(string.utf8)
    }
}
