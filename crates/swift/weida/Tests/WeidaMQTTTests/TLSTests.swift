// The integration tier: TLS (mqtts) against a scripted peer that speaks TLS
// with Network.framework and WeidaTestSupport's throwaway certificates (the
// Python package's tests/integration/test_tls.py and
// crates/py/shared/testing/tls_material.py): what is trusted, what is
// refused, and what the client says about it. The peer answers a CONNECT
// with a CONNACK and reads until the client goes; the claim is the
// handshake. macOS only: the material is made by a process, which iOS has
// not; the iOS build compiles the rest of the suite.

#if os(macOS)
import Foundation
import Network
import Security
import Testing
import WeidaTestSupport

@testable import WeidaMQTT

/// The terms of WeidaMQTT, not Network's `TLS`: a file that imports both
/// names one of them.
private typealias TLS = WeidaMQTT.TLS

/// Why a TLS test skips.
private let tlsAbsent = Comment(rawValue: TLSMaterial.absent)

/// A TLS peer; `requireClient` makes it ask for a client certificate of the
/// authority.
func tlsPeer(_ material: TLSMaterial, requireClient: Bool = false) async throws -> (Peer, Box<[Handshake]>) {
    let seen = Box<[Handshake]>([])
    let peer = try await Peer.start(tls: try material.serverOptions(requireClient: requireClient)) { link in
        _ = try await link.must(Packet.connect)
        seen.value.append(try Handshake(of: link))
        try await link.send(connack())
        await link.drain()
    }
    return (peer, seen)
}

/// Connects to `address` with `tls`.
private func connectTLS(_ address: String, _ tls: TLS, _ id: String = "tls-1") async throws -> (Client, Events) {
    let context = try Context(workerThreads: 1)
    return try await context.connect(address, options: ConnectOptions(id, connectTimeout: .seconds(5), tls: tls))
}

@Suite(.enabled(if: integration))
struct TLSTests {
    @Test(.enabled(if: TLSMaterial.available, tlsAbsent))
    func aServerTheClientTrustsIsAnEncryptedConnection() async throws {
        let material = try TLSMaterial.shared()
        let (peer, seen) = try await tlsPeer(material)
        defer { peer.close() }
        let (client, events) = try await connectTLS(
            peer.address, TLS(anchorsPEM: [try material.pem("ca.pem")], serverName: "localhost"))
        defer { events.close() }
        #expect(client.isEncrypted)
        let version = try #require(seen.value.first?.version)
        #expect(version == .TLSv12 || version == .TLSv13)
        try await client.disconnect()
        client.close()
        try await peer.ok()
    }

    @Test(.enabled(if: TLSMaterial.available, tlsAbsent))
    func anAuthorityIsAFileACertificateOrAList() async throws {
        let material = try TLSMaterial.shared()
        let (peer, _) = try await tlsPeer(material)
        defer { peer.close() }
        let ca = try material.pem("ca.pem")
        let other = try material.pem("other.pem")
        for tls in [
            TLS(anchorFiles: [material.file("ca.pem")], serverName: "localhost"),
            TLS(anchors: [material.caCertificate], serverName: "localhost"),
            TLS(anchorsPEM: [other, ca], serverName: "localhost"),
            TLS(anchorsPEM: [other + ca], serverName: "localhost"),
            TLS(anchorsPEM: [other], anchorFiles: [material.file("ca.pem")], serverName: "localhost"),
        ] {
            let (client, events) = try await connectTLS(peer.address, tls, "tls-anchors")
            #expect(client.isEncrypted)
            try await client.disconnect()
            client.close()
            events.close()
        }
    }

    @Test(.enabled(if: TLSMaterial.available, tlsAbsent))
    func theHostOfTheAddressIsTheDefaultServerName() async throws {
        // The certificate names 127.0.0.1, the host of the address.
        let material = try TLSMaterial.shared()
        let (peer, _) = try await tlsPeer(material)
        defer { peer.close() }
        let (client, events) = try await connectTLS(peer.address, TLS(anchorsPEM: [try material.pem("ca.pem")]), "tls-host")
        defer {
            client.close()
            events.close()
        }
        #expect(client.isEncrypted)
        try await client.disconnect()
    }

    @Test func aMissingAuthorityFileIsRefusedWhereTheOptionsAreBuilt() async throws {
        let missing = FileManager.default.temporaryDirectory.appendingPathComponent("no-such-ca-\(UUID().uuidString).pem")
        let failure = await mqttError { try ConnectOptions("c", tls: TLS(anchorFiles: [missing])).validate() }
        #expect(failure?.kind == .configuration)
    }

    @Test(.enabled(if: TLSMaterial.available, tlsAbsent))
    func aServerOfAnotherAuthorityIsNotTrusted() async throws {
        let material = try TLSMaterial.shared()
        let (peer, _) = try await tlsPeer(material)
        defer { peer.close() }
        let tls = TLS(anchorsPEM: [try material.pem("other.pem")], serverName: "localhost")
        let failure = await mqttError { try await connectTLS(peer.address, tls, "tls-other") }
        #expect(failure?.kind == .io && failure?.message.contains("UnknownIssuer") == true)
    }

    @Test(.enabled(if: TLSMaterial.available, tlsAbsent))
    func aCertificateForAnotherNameIsNotAccepted() async throws {
        let material = try TLSMaterial.shared()
        let (peer, _) = try await tlsPeer(material)
        defer { peer.close() }
        let tls = TLS(anchorsPEM: [try material.pem("ca.pem")], serverName: "other.example")
        let failure = await mqttError { try await connectTLS(peer.address, tls, "tls-name") }
        #expect(failure?.kind == .io && failure?.message.contains("not valid for name") == true)
    }

    @Test(.enabled(if: TLSMaterial.available, tlsAbsent))
    func notVerifyingAcceptsAnyCertificate() async throws {
        let material = try TLSMaterial.shared()
        let (peer, _) = try await tlsPeer(material)
        defer { peer.close() }
        let (client, events) = try await connectTLS(peer.address, TLS(verify: false), "tls-any")
        defer {
            client.close()
            events.close()
        }
        #expect(client.isEncrypted)
        try await client.disconnect()
    }

    @Test(.enabled(if: TLSMaterial.available, tlsAbsent))
    func aClientIdentityIsPresentedWhenTheServerAsksForOne() async throws {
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
            let (peer, seen) = try await tlsPeer(material, requireClient: true)
            defer { peer.close() }
            let (client, events) = try await connectTLS(
                peer.address, TLS(anchorsPEM: [ca], identity: identity, serverName: "localhost"), "tls-identity")
            #expect(client.isEncrypted, "\(name)")
            #expect(seen.value.first?.clientChain.first == TLSMaterial.clientName, "\(name)")
            try await client.disconnect()
            client.close()
            events.close()
        }
    }

    @Test(.enabled(if: TLSMaterial.available, tlsAbsent))
    func withoutTheIdentityAServerThatAsksForOneRefuses() async throws {
        let material = try TLSMaterial.shared()
        let (peer, _) = try await tlsPeer(material, requireClient: true)
        defer { peer.close() }
        let tls = TLS(anchorsPEM: [try material.pem("ca.pem")], serverName: "localhost")
        #expect(await mqttError { try await connectTLS(peer.address, tls, "tls-no-identity") } != nil)
    }

    @Test(.enabled(if: TLSMaterial.available, tlsAbsent))
    func aPrivateKeyThatIsNotAKeyIsRefused() async throws {
        let material = try TLSMaterial.shared()
        let tls = TLS(
            anchorsPEM: [try material.pem("ca.pem")],
            identity: .pem(
                certificates: try material.pem("client.pem"),
                privateKey: Data("-----BEGIN PRIVATE KEY-----\nAAAA\n-----END PRIVATE KEY-----\n")))
        #expect(await mqttError { try ConnectOptions("c", tls: tls).validate() }?.kind == .configuration)
    }
}
#endif
