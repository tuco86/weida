// The integration tier: TLS against the scripted server of Server.swift
// speaking TLS with Network.framework and WeidaTestSupport's throwaway
// certificates (the Python package's tests/integration/test_tls.py): its
// INFO says tls_required, it upgrades the connection in place after the INFO
// (`Peer.start(tls:after:_:)`), and then routes as ever. No nats-server is
// involved, because the claim is the handshake: what is trusted, what is
// refused, and what the client says about it. macOS only: the material is
// made by a process, which iOS has not.

#if os(macOS)
import Foundation
import Network
import Security
import Testing
import WeidaTestSupport

@testable import WeidaNATS

/// The terms of WeidaNATS, not Network's `TLS`: a file that imports both
/// names one of them.
private typealias TLS = WeidaNATS.TLS

private let tlsAbsent = Comment(rawValue: TLSMaterial.absent)

/// A scripted server that speaks TLS after its INFO, and the handshakes it
/// saw; `requireClient` makes it ask for a client certificate of the
/// authority.
private func tlsServer(_ material: TLSMaterial, requireClient: Bool = false) async throws -> (Server, Box<[Handshake]>) {
    var info = fullInfo()
    info["server_id"] = "TLS"
    info["server_name"] = "tls-peer"
    info["tls_required"] = true
    let seen = Box<[Handshake]>([])
    let server = try await Server.start(
        info: info, tls: try material.serverOptions(requireClient: requireClient),
        watch: { connection in seen.value.append(try Handshake(of: connection)) })
    return (server, seen)
}

/// Connects to `server` with `tls` and `options`.
private func connectTLS(_ server: Server, _ tls: TLS, _ options: ConnectOptions = ConnectOptions()) async throws -> Connection {
    var options = options
    options.tls = tls
    return try await connected(server, options)
}

/// Connects, checks the connection is usable, shuts it down and closes it.
private func connectAndLeave(_ server: Server, _ tls: TLS, _ options: ConnectOptions = ConnectOptions()) async throws {
    let connection = try await connectTLS(server, tls, options)
    defer { connection.close() }
    #expect(try connection.state.isUsable)
    try await connection.shutdown()
}

@Suite(.enabled(if: integration), .enabled(if: TLSMaterial.available, tlsAbsent))
struct TLSTests {
    @Test func aServerTheClientTrustsIsAnEncryptedConnection() async throws {
        let material = try TLSMaterial.shared()
        let (server, seen) = try await tlsServer(material)
        defer { server.stop() }
        let connection = try await connectTLS(server, TLS(anchorsPEM: [try material.pem("ca.pem")], serverName: "localhost"))
        defer { connection.close() }
        #expect(try connection.state.isUsable && connection.info.tlsRequired)
        let version = try #require(seen.value.first?.version)
        #expect(version == .TLSv12 || version == .TLSv13)
        try await connection.shutdown()
    }

    @Test func trafficCrossesTheEncryptedConnection() async throws {
        let material = try TLSMaterial.shared()
        let (server, _) = try await tlsServer(material)
        defer { server.stop() }
        let connection = try await connectTLS(server, TLS(anchorsPEM: [try material.pem("ca.pem")], serverName: "localhost"))
        defer { connection.close() }
        let orders = try await connection.subscribe("orders.created")
        defer { orders.close() }
        try await connection.publish("orders.created", Data("sealed"))
        try await connection.flush()
        #expect(String(try await next(orders).payload) == "sealed")
        #expect(server.connectLine["protocol"] as? Int == 1)
        try await connection.shutdown()
    }

    @Test func anAuthorityIsAFileACertificateOrAList() async throws {
        let material = try TLSMaterial.shared()
        let (server, _) = try await tlsServer(material)
        defer { server.stop() }
        let ca = try material.pem("ca.pem")
        let other = try material.pem("other.pem")
        for tls in [
            TLS(anchorFiles: [material.file("ca.pem")], serverName: "localhost"),
            TLS(anchors: [material.caCertificate], serverName: "localhost"),
            TLS(anchorsPEM: [other, ca], serverName: "localhost"),
            TLS(anchorsPEM: [other + ca], serverName: "localhost"),
            TLS(anchorsPEM: [other], anchorFiles: [material.file("ca.pem")], serverName: "localhost"),
        ] {
            try await connectAndLeave(server, tls)
        }
    }

    @Test func theHostOfTheAddressIsTheDefaultServerName() async throws {
        // The certificate names 127.0.0.1, the host that was dialled.
        let material = try TLSMaterial.shared()
        let (server, _) = try await tlsServer(material)
        defer { server.stop() }
        try await connectAndLeave(server, TLS(anchorsPEM: [try material.pem("ca.pem")]))
    }

    @Test func theOptionsServerNameIsTheNameWhenTheTermsHaveNone() async throws {
        let material = try TLSMaterial.shared()
        let (server, _) = try await tlsServer(material)
        defer { server.stop() }
        let tls = TLS(anchorsPEM: [try material.pem("ca.pem")])
        try await connectAndLeave(server, tls, ConnectOptions(tlsServerName: "localhost"))
        // And it is the one checked: another name is refused.
        let failure = await natsError { try await connectTLS(server, tls, ConnectOptions(tlsServerName: "other.example")) }
        #expect(failure?.message.contains("not valid for name") == true)
    }

    @Test func aMissingAuthorityFileIsRefused() async throws {
        let material = try TLSMaterial.shared()
        let (server, _) = try await tlsServer(material)
        defer { server.stop() }
        let missing = FileManager.default.temporaryDirectory.appendingPathComponent("no-such-ca-\(UUID().uuidString).pem")
        let tls = TLS(anchorFiles: [missing])
        #expect(await natsError { try ConnectOptions(tls: tls).validate() }?.kind == .configuration)
        #expect(await natsError { try await connectTLS(server, tls) }?.kind == .configuration)
    }

    @Test func verifyingWithNoAuthorityIsAConfigurationError() async throws {
        let material = try TLSMaterial.shared()
        let (server, _) = try await tlsServer(material)
        defer { server.stop() }
        #expect(await natsError { try await connectTLS(server, TLS()) }?.kind == .configuration)
    }

    @Test func aServerOfAnotherAuthorityIsNotTrusted() async throws {
        let material = try TLSMaterial.shared()
        let (server, _) = try await tlsServer(material)
        defer { server.stop() }
        let tls = TLS(anchorsPEM: [try material.pem("other.pem")], serverName: "localhost")
        let failure = await natsError { try await connectTLS(server, tls) }
        #expect(failure?.kind == .tls && failure?.message.contains("UnknownIssuer") == true)
    }

    @Test func aCertificateForAnotherNameIsNotAccepted() async throws {
        let material = try TLSMaterial.shared()
        let (server, _) = try await tlsServer(material)
        defer { server.stop() }
        let tls = TLS(anchorsPEM: [try material.pem("ca.pem")], serverName: "other.example")
        let failure = await natsError { try await connectTLS(server, tls) }
        #expect(failure?.kind == .tls && failure?.message.contains("not valid for name") == true)
    }

    @Test func notVerifyingAcceptsAnyCertificate() async throws {
        let material = try TLSMaterial.shared()
        let (server, _) = try await tlsServer(material)
        defer { server.stop() }
        try await connectAndLeave(server, TLS(verify: false))
    }

    @Test func aClientIdentityIsPresentedWhenTheServerAsksForOne() async throws {
        let material = try TLSMaterial.shared()
        let ca = try material.pem("ca.pem")
        let chain = try material.pem("client.pem")
        let identities: [(String, TLSIdentity)] = [
            ("PEM", .pem(certificates: chain, privateKey: try material.pem("client.key"))),
            ("a certificate and a SecKey", .certificates(try certificates(chain), privateKey: try privateKey(material.pem("client.key")))),
            ("a SecIdentity", .identity(material.clientIdentity)),
        ]
        for (name, identity) in identities {
            let (server, seen) = try await tlsServer(material, requireClient: true)
            defer { server.stop() }
            try await connectAndLeave(server, TLS(anchorsPEM: [ca], identity: identity, serverName: "localhost"))
            #expect(seen.value.first?.clientChain.first == TLSMaterial.clientName, "\(name)")
        }
    }

    @Test func withoutTheIdentityAServerThatAsksForOneRefuses() async throws {
        let material = try TLSMaterial.shared()
        let (server, _) = try await tlsServer(material, requireClient: true)
        defer { server.stop() }
        let tls = TLS(anchorsPEM: [try material.pem("ca.pem")], serverName: "localhost")
        #expect(await natsError { try await connectTLS(server, tls) } != nil, "a refused connect")
    }

    @Test func aPrivateKeyThatIsNotAKeyIsRefused() async throws {
        let material = try TLSMaterial.shared()
        let (server, _) = try await tlsServer(material)
        defer { server.stop() }
        let notAKey = Data("-----BEGIN PRIVATE KEY-----\nAAAA\n-----END PRIVATE KEY-----\n")
        let tls = TLS(
            anchorsPEM: [try material.pem("ca.pem")],
            identity: .pem(certificates: try material.pem("client.pem"), privateKey: notAKey), serverName: "localhost")
        #expect(await natsError { try await connectTLS(server, tls) }?.kind == .configuration)
    }

    @Test func aServerThatDemandsTLSIsANamedFailureForAClientThatGaveNone() async throws {
        let material = try TLSMaterial.shared()
        let (server, _) = try await tlsServer(material)
        defer { server.stop() }
        #expect(await natsError { try await connected(server) }?.kind == .tlsRequired)
    }
}
#endif
