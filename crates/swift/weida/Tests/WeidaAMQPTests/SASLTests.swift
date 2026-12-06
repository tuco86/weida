// The integration tier: the SASL layer (Part 5 section 5.3) against a
// scripted peer that offers one mechanism and reports what the client sent
// (the Python package's tests/integration/test_sasl.py, the Go package's
// sasl_test.go). EXTERNAL, which needs TLS to mean anything, is in
// TLSTests.swift.

import Foundation
import Testing
import WeidaTestSupport

@testable import WeidaAMQP

@Suite(.enabled(if: integration))
struct SASLTests {
    /// A peer offering `mechanism` that hands what the client chose to the
    /// test, then serves a connection until the client closes it.
    func serving(_ mechanism: String) async throws -> (Peer, Box<(mechanism: String, response: [UInt8]?)?>) {
        let seen = Box<(mechanism: String, response: [UInt8]?)?>(nil)
        let peer = try await startPeer { c in
            seen.value = try await c.sasl(mechanism)
            try await c.handshake()
            try await c.expectClose()
        }
        return (peer, seen)
    }

    @Test func plainSendsTheUsernameAndThePassword() async throws {
        let (peer, seen) = try await serving("PLAIN")
        defer { peer.close() }
        let connection = try await connectTo(peer, ConnectOptions(containerID: "test", sasl: .plain(username: "guest", password: "s3cret")))
        defer { connection.close() }
        let options = try connection.options()
        #expect(options.saslMechanism == "PLAIN" && options.saslUsername == "guest")
        try await done(peer, connection)
        #expect(seen.value?.mechanism == "PLAIN" && seen.value?.response == [0] + Array("guest".utf8) + [0] + Array("s3cret".utf8))
    }

    @Test func anonymousSendsNoCredentials() async throws {
        let (peer, seen) = try await serving("ANONYMOUS")
        defer { peer.close() }
        let connection = try await connectTo(peer, ConnectOptions(containerID: "test", sasl: .anonymous))
        defer { connection.close() }
        try await done(peer, connection)
        #expect(seen.value?.mechanism == "ANONYMOUS")
    }

    @Test func aPeerThatOffersAnotherMechanismIsANamedFailure() async throws {
        let peer = try await startPeer { c in
            _ = try await c.read(8)
            try await c.write(saslHeader)
            try await c.write(saslFrame(described(pSASLMechanisms, psymbols("SCRAM-SHA-256"))))
            await c.closed()
        }
        defer { peer.close() }
        let failure = await amqpError {
            try await connectTo(peer, ConnectOptions(containerID: "test", sasl: .plain(username: "guest", password: "x")))
        }
        #expect(failure?.code == .noSharedSASLMechanism && failure?.kind == .noSharedSaslMechanism)
        try await peer.ok()
    }

    @Test func aRefusedAuthenticationCarriesItsSASLCode() async throws {
        let peer = try await startPeer { c in
            _ = try await c.read(8)
            try await c.write(saslHeader)
            try await c.write(saslFrame(described(pSASLMechanisms, psymbols("PLAIN"))))
            _ = try await c.frame()
            try await c.write(saslFrame(described(pSASLOutcome, [0x50, UInt8(SASLCode.auth.rawValue)])))
            await c.closed()
        }
        defer { peer.close() }
        let failure = await amqpError {
            try await connectTo(peer, ConnectOptions(containerID: "test", sasl: .plain(username: "guest", password: "wrong")))
        }
        #expect(failure?.kind == .sasl && failure?.reasonCode == SASLCode.auth.rawValue)
        try await peer.ok()
    }
}
