// The integration tier: TLS (amqps) against a scripted peer that speaks TLS
// with Network.framework and WeidaTestSupport's throwaway certificates, and
// the SASL mechanism that goes with it: what is trusted, what is refused,
// and what the client says about itself (the Python package's
// tests/integration/test_tls.py, the Go package's tls_test.go). TLS reaches
// the connection in the two ways of Part 5 section 5.2: direct (a TLS
// listener, what amqps means) and layered (the TLS protocol header in the
// clear, then TLS on the same socket, then the AMQP header again inside
// it). macOS only: the material is made by a process, which iOS has not.

#if os(macOS)
import Foundation
import Network
import Security
import Testing
import WeidaTestSupport

@testable import WeidaAMQP

/// The terms of WeidaAMQP, not Network's `TLS`: a file that imports both
/// names one of them.
private typealias TLS = WeidaAMQP.TLS

/// Why a TLS test skips.
private let tlsAbsent = Comment(rawValue: TLSMaterial.absent)

/// What a TLS peer saw: the handshakes, and the SASL init of each client
/// when it offered a mechanism.
final class TLSSeen: @unchecked Sendable {
    let handshakes = Box<[Handshake]>([])
    let inits = Box<[(mechanism: String, response: [UInt8]?)]>([])
}

/// A TLS peer in `mode` that serves a session; `requireClient` makes it ask
/// for a client certificate of the authority, and `mechanism` makes it
/// offer that SASL mechanism, whose init it records.
func tlsPeer(
    _ material: TLSMaterial,
    _ mode: PeerTLS = .direct,
    requireClient: Bool = false,
    mechanism: String? = nil
) async throws -> (Peer, TLSSeen) {
    let seen = TLSSeen()
    let peer = try await startPeer(mode, try material.serverOptions(requireClient: requireClient)) { c in
        if let mechanism {
            let chosen = try await c.sasl(mechanism)
            seen.inits.value.append(chosen)
        }
        try await c.handshake()
        seen.handshakes.value.append(try Handshake(of: c.connection))
        try await c.answerBegin()
        try await c.expectClose()
    }
    return (peer, seen)
}

/// Connects to the peer with `options` and runs a session over it to its
/// close.
func connectTLS(_ peer: Peer, _ options: ConnectOptions) async throws {
    var options = options
    options.containerID = "tls"
    let connection = try await connect("127.0.0.1", port: peer.port, options: options)
    defer { connection.close() }
    let session = try await connection.begin()
    defer { session.close() }
    try await connection.shutdown()
}

@Suite(.enabled(if: integration))
struct TLSTests {
    @Test(.enabled(if: TLSMaterial.available, tlsAbsent))
    func aServerTheClientTrustsIsAnEncryptedConnection() async throws {
        let material = try TLSMaterial.shared()
        let (peer, seen) = try await tlsPeer(material)
        defer { peer.close() }
        try await connectTLS(peer, ConnectOptions(tls: TLS(anchorsPEM: [try material.pem("ca.pem")], serverName: "localhost")))
        try await peer.ok()
        let version = try #require(seen.handshakes.value.first?.version)
        #expect(seen.handshakes.value.count == 1 && (version == .TLSv12 || version == .TLSv13))
    }

    @Test(.enabled(if: TLSMaterial.available, tlsAbsent))
    func layeredTLSIsNegotiatedInBand() async throws {
        let material = try TLSMaterial.shared()
        let (peer, seen) = try await tlsPeer(material, .layered)
        defer { peer.close() }
        try await connectTLS(
            peer, ConnectOptions(tls: TLS(anchorsPEM: [try material.pem("ca.pem")], serverName: "localhost"), tlsMode: .layered))
        try await peer.ok()
        #expect(seen.handshakes.value.count == 1)
    }

    @Test(.enabled(if: TLSMaterial.available, tlsAbsent))
    func anAuthorityIsPEMAFileCertificatesOrAList() async throws {
        let material = try TLSMaterial.shared()
        let (peer, seen) = try await tlsPeer(material)
        defer { peer.close() }
        let ca = try material.pem("ca.pem")
        let other = try material.pem("other.pem")
        let terms: [(String, TLS)] = [
            ("PEM", TLS(anchorsPEM: [ca], serverName: "localhost")),
            ("a file", TLS(anchorFiles: [material.file("ca.pem")], serverName: "localhost")),
            ("certificates", TLS(anchors: try certificates(other) + [material.caCertificate], serverName: "localhost")),
            ("a list", TLS(anchorsPEM: [other], anchorFiles: [material.file("ca.pem")], serverName: "localhost")),
            ("one PEM of two", TLS(anchorsPEM: [other + ca], serverName: "localhost")),
        ]
        for (what, tls) in terms {
            await #expect(throws: Never.self, "\(what)") { try await connectTLS(peer, ConnectOptions(tls: tls)) }
        }
        try await peer.ok()
        #expect(seen.handshakes.value.count == terms.count)
    }

    @Test(.enabled(if: TLSMaterial.available, tlsAbsent))
    func theHostOfTheConnectionIsTheDefaultServerName() async throws {
        // The certificate names 127.0.0.1, the host of the connection.
        let material = try TLSMaterial.shared()
        let (peer, _) = try await tlsPeer(material)
        defer { peer.close() }
        try await connectTLS(peer, ConnectOptions(tls: TLS(anchorsPEM: [try material.pem("ca.pem")])))
        try await peer.ok()
    }

    @Test(.enabled(if: TLSMaterial.available, tlsAbsent))
    func aServerOfAnotherAuthorityIsNotTrusted() async throws {
        let material = try TLSMaterial.shared()
        let (peer, _) = try await tlsPeer(material)
        defer { peer.close() }
        let tls = TLS(anchorsPEM: [try material.pem("other.pem")], serverName: "localhost")
        let failure = await amqpError { try await connectTLS(peer, ConnectOptions(tls: tls)) }
        #expect(failure?.kind == .tls && failure?.message.contains("UnknownIssuer") == true, "\(String(describing: failure))")
    }

    @Test(.enabled(if: TLSMaterial.available, tlsAbsent))
    func aCertificateForAnotherNameIsNotAccepted() async throws {
        let material = try TLSMaterial.shared()
        let (peer, _) = try await tlsPeer(material)
        defer { peer.close() }
        let tls = TLS(anchorsPEM: [try material.pem("ca.pem")], serverName: "other.example")
        let failure = await amqpError { try await connectTLS(peer, ConnectOptions(tls: tls)) }
        #expect(failure?.kind == .tls && failure?.message.contains("not valid for name") == true, "\(String(describing: failure))")
    }

    @Test(.enabled(if: TLSMaterial.available, tlsAbsent))
    func theServerNameCanBeSetOnTheConnectionInstead() async throws {
        let material = try TLSMaterial.shared()
        let (peer, _) = try await tlsPeer(material)
        defer { peer.close() }
        try await connectTLS(peer, ConnectOptions(tls: TLS(anchorsPEM: [try material.pem("ca.pem")]), tlsServerName: "localhost"))
        try await peer.ok()
    }

    @Test(.enabled(if: TLSMaterial.available, tlsAbsent))
    func notVerifyingAcceptsAnyCertificate() async throws {
        let material = try TLSMaterial.shared()
        let (peer, _) = try await tlsPeer(material)
        defer { peer.close() }
        try await connectTLS(peer, ConnectOptions(tls: TLS(verify: false)))
        try await peer.ok()
    }

    @Test func verifyingWithNoAuthorityIsRefusedBeforeASocketIsOpened() async {
        let none = await amqpError { try await connect("127.0.0.1", port: 1, options: ConnectOptions(tls: TLS())) }
        #expect(none?.kind == .configuration && none?.message.contains("trust anchor") == true, "\(String(describing: none))")
        // Text that holds no certificate adds no anchor.
        let text = await amqpError {
            try await connect("127.0.0.1", port: 1, options: ConnectOptions(tls: TLS(anchorsPEM: [Data("not a certificate")])))
        }
        #expect(text?.kind == .configuration)
    }

    @Test func aMissingAuthorityFileIsRefused() async {
        let missing = FileManager.default.temporaryDirectory.appendingPathComponent("no-such-ca-\(UUID().uuidString).pem")
        let failure = await amqpError { try await connect("127.0.0.1", port: 1, options: ConnectOptions(tls: TLS(anchorFiles: [missing]))) }
        #expect(failure?.kind == .configuration)
    }

    @Test(.enabled(if: TLSMaterial.available, tlsAbsent))
    func aPrivateKeyThatIsNotAKeyIsRefused() async throws {
        let material = try TLSMaterial.shared()
        let tls = TLS(
            anchorsPEM: [try material.pem("ca.pem")],
            identity: .pem(
                certificates: try material.pem("client.pem"),
                privateKey: Data("-----BEGIN PRIVATE KEY-----\nAAAA\n-----END PRIVATE KEY-----\n")))
        #expect(await amqpError { try await connect("127.0.0.1", port: 1, options: ConnectOptions(tls: tls)) }?.kind == .configuration)
    }

    @Test func aModeWithoutTermsIsRefused() async {
        let failure = await amqpError { try await connect("127.0.0.1", port: 1, options: ConnectOptions(tlsMode: .direct)) }
        #expect(failure?.kind == .configuration && failure?.message.contains("TLS") == true, "\(String(describing: failure))")
    }

    @Test(.enabled(if: TLSMaterial.available, tlsAbsent))
    func aClientIdentityIsPresentedAndExternalAuthenticatesWithIt() async throws {
        let material = try TLSMaterial.shared()
        let ca = try material.pem("ca.pem")
        let chain = try material.pem("client.pem")
        let key = try material.pem("client.key")
        let identities: [(String, TLSIdentity)] = [
            ("PEM", .pem(certificates: chain, privateKey: key)),
            ("SecCertificate and SecKey", .certificates(try certificates(chain), privateKey: try privateKey(key))),
            ("SecIdentity", .identity(material.clientIdentity)),
        ]
        for (name, identity) in identities {
            let (peer, seen) = try await tlsPeer(material, requireClient: true, mechanism: "EXTERNAL")
            defer { peer.close() }
            try await connectTLS(
                peer, ConnectOptions(sasl: .external(), tls: TLS(anchorsPEM: [ca], identity: identity, serverName: "localhost")))
            try await peer.ok()
            #expect(seen.handshakes.value.first?.clientChain.first == TLSMaterial.clientName, "\(name)")
            // EXTERNAL says "the identity is in the certificate", so it
            // sends none.
            let chosen = try #require(seen.inits.value.first)
            #expect(chosen.mechanism == "EXTERNAL" && (chosen.response ?? []).isEmpty, "\(name)")
        }
    }

    @Test(.enabled(if: TLSMaterial.available, tlsAbsent))
    func anExternalAuthorizationIdentityIsTheInitialResponse() async throws {
        let material = try TLSMaterial.shared()
        let (peer, seen) = try await tlsPeer(material, requireClient: true, mechanism: "EXTERNAL")
        defer { peer.close() }
        let identity = TLSIdentity.pem(certificates: try material.pem("client.pem"), privateKey: try material.pem("client.key"))
        try await connectTLS(
            peer,
            ConnectOptions(
                sasl: .external(authzid: "alice"),
                tls: TLS(anchorsPEM: [try material.pem("ca.pem")], identity: identity, serverName: "localhost")))
        try await peer.ok()
        let chosen = try #require(seen.inits.value.first)
        #expect(chosen.mechanism == "EXTERNAL" && chosen.response == Array("alice".utf8))
    }

    @Test(.enabled(if: TLSMaterial.available, tlsAbsent))
    func withoutTheIdentityAServerThatAsksForOneRefuses() async throws {
        let material = try TLSMaterial.shared()
        let (peer, seen) = try await tlsPeer(material, requireClient: true)
        defer { peer.close() }
        let tls = TLS(anchorsPEM: [try material.pem("ca.pem")], serverName: "localhost")
        #expect(await amqpError { try await connectTLS(peer, ConnectOptions(tls: tls)) } != nil)
        #expect(seen.handshakes.value.isEmpty, "the server completed no handshake")
    }
}
#endif
