import CWeida
import Foundation
import Testing
import WeidaCore

/// The failure of a test library: a positive code and the message.
struct TestError: Error, Equatable {
    let code: Int32
    let message: String
}

/// A library of the tests' own, for WeidaCore's generic parts over handles
/// that no C library made.
enum TestLib: Library {
    static let name = "test"

    static func failure(status: Int32) -> TestError {
        TestError(code: -status, message: "status \(status)")
    }

    static func failure(code: Int32, message: String?) -> TestError {
        TestError(code: code, message: message ?? "code \(code)")
    }
}

/// libweida_mqtt as its target names it, for the TLS client builder.
enum MQTT: Library {
    static let name = "weida_mqtt"

    static func failure(status: Int32) -> TestError {
        TestError(code: -status, message: weida_mqtt_last_error_message().map { String(cString: $0) } ?? "")
    }

    static func failure(code: Int32, message: String?) -> TestError {
        TestError(code: code, message: message ?? String(cString: weida_mqtt_strerror(code)))
    }
}

/// libweida_http as its target names it: client terms with no server name.
enum HTTP: Library {
    static let name = "weida_http"

    static func failure(status: Int32) -> TestError {
        TestError(code: -status, message: weida_http_last_error_message().map { String(cString: $0) } ?? "")
    }

    static func failure(code: Int32, message: String?) -> TestError {
        TestError(code: code, message: message ?? String(cString: weida_http_strerror(code)))
    }
}

/// A pointer no C library made, for a handle whose calls never reach C.
var fake: OpaquePointer {
    OpaquePointer(bitPattern: 0x10)!
}

/// Something a handle closes along with itself.
final class Probe: Closable, @unchecked Sendable {
    private let lock = NSLock()
    private var count = 0

    func close() {
        lock.withLock { count += 1 }
    }

    /// How often it was closed.
    var closed: Int {
        lock.withLock { count }
    }
}

/// A counter shared between a test and the closures it hands out.
final class Counter: @unchecked Sendable {
    private let lock = NSLock()
    private var count = 0

    func add() {
        lock.withLock { count += 1 }
    }

    var value: Int {
        lock.withLock { count }
    }
}

/// Waits until `condition` holds, checking every 10 ms. No bound: the CI
/// job's budget is the hang guard.
func until(_ condition: () -> Bool) async throws {
    while !condition() {
        try await Task.sleep(for: .milliseconds(10))
    }
}

/// A generated identity's certificate chain and its private key, as PEM.
func generatedPEM(for names: [String]) throws -> (certificates: Data, key: Data) {
    var id: OpaquePointer?
    let cnames = names.map { strdup($0) }
    defer { cnames.forEach { free($0) } }
    let status = cnames.map { UnsafePointer($0) }.withUnsafeBufferPointer {
        weida_identity_generate_for($0.baseAddress, $0.count, &id)
    }
    try #require(status == 0)
    defer { weida_identity_drop(id) }
    return (try pem(id, weida_identity_certificate_pem), try pem(id, weida_identity_to_pem))
}

private func pem(
    _ id: OpaquePointer?,
    _ get: (OpaquePointer?, UnsafeMutablePointer<OpaquePointer?>?) -> Int32
) throws -> Data {
    var out: OpaquePointer?
    let status = get(id, &out)
    try #require(status == 0)
    defer { weida_pem_drop(out) }
    return bytes(weida_pem_data(out), weida_pem_len(out))
}
