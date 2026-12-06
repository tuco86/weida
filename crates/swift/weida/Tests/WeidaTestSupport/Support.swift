// WeidaTestSupport: what the test targets of the package share, as Go's
// internal/testkit, BEAM's weida_testing and the JavaScript packages'
// testing/ do: the tier switch, a wait on a condition, a value shared with a
// closure (this file), a scripted peer's listener on loopback (Peer.swift)
// and throwaway TLS material (TLSMaterial.swift). No protocol framing: each
// test target reads and writes its own protocol over a `PeerConnection`.
// A non-product target every protocol test target depends on (Package.swift's
// `protocols`). It does not import Testing, which a library target cannot
// rely on: a failure is thrown, and a test that awaits it fails.

import Foundation

/// Whether the integration tier runs (`WEIDA_INTEGRATION=1`).
public let integration = ProcessInfo.processInfo.environment["WEIDA_INTEGRATION"] == "1"

/// Waits until `condition` holds, checking every 10 ms. No bound: the CI
/// job's budget is the hang guard (AGENTS.md).
public func until(_ condition: () -> Bool) async throws {
    while !condition() {
        try await Task.sleep(for: .milliseconds(10))
    }
}

/// A value shared between a test and the closures it hands out.
public final class Box<T>: @unchecked Sendable {
    private let lock = NSLock()
    private var held: T

    public init(_ value: T) {
        held = value
    }

    public var value: T {
        get { lock.withLock { held } }
        set { lock.withLock { held = newValue } }
    }
}

/// Runs a closure once.
public final class Once: @unchecked Sendable {
    private let lock = NSLock()
    private var done = false

    public init() {}

    public func run(_ body: () -> Void) {
        let first = lock.withLock {
            defer { done = true }
            return !done
        }
        if first {
            body()
        }
    }
}

/// What a scripted peer could not do or read: its script stops, and the
/// test that awaits the peer (`Peer.ok`) fails with it.
public struct PeerFailure: Error, CustomStringConvertible {
    public let description: String

    public init(description: String) {
        self.description = description
    }
}
