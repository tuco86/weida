// The integration tier: tls+tcp:// between two sockets of this target (the
// Python package's tests/integration/test_tls.py), with WeidaTestSupport's
// throwaway certificates: what is trusted, what is refused, and what the
// pipe says about its peer. The library has both sides of TLS, so no
// scripted peer is needed. macOS only: the material is made by a process,
// which iOS has not; the iOS build compiles the rest of the suite.

#if os(macOS)
import Foundation
import Security
import Testing
import WeidaTestSupport

@testable import WeidaNNG

/// Why a TLS test skips.
private let tlsAbsent = Comment(rawValue: TLSMaterial.absent)

/// A listener that asks for no client certificate (`.required`, the
/// default, needs an authority to validate clients against).
private func serverTLS(_ material: TLSMaterial) -> TLS {
    TLS(identity: .identity(material.serverIdentity), authMode: .none)
}

/// A dialler that trusts `ca` (PEM) for the name `localhost`.
private func clientTLS(_ ca: Data) -> TLS {
    TLS(caPEM: [ca], serverName: "localhost")
}

/// A REP listening and a REQ dialling over TLS, and the URL; the caller
/// closes the sockets.
private func pair(_ context: Context, _ listening: TLS, _ dialling: TLS) async throws -> (RepSocket, ReqSocket, String) {
    let server = try RepSocket(context, options: SocketOptions(tls: listening))
    let client = try ReqSocket(context, options: SocketOptions(tls: dialling))
    let url = try await server.listen("tls+tcp://127.0.0.1:0")
    #expect(url.hasPrefix("tls+tcp://127.0.0.1:"))
    return (server, client, url)
}

@Suite(.enabled(if: integration))
struct TLSTests {
    @Test(.enabled(if: TLSMaterial.available, tlsAbsent))
    func aRequestCrossesATLSPipeTheDiallerVerified() async throws {
        let material = try TLSMaterial.shared()
        let context = try Context()
        defer { context.close() }
        let (server, client, url) = try await pair(
            context, serverTLS(material), TLS(ca: [material.caCertificate], serverName: "localhost"))
        defer {
            server.close()
            client.close()
        }
        try await client.dial(url)
        try await client.send(Data("over tls"))
        #expect(try await server.recv() == Data("over tls"))
        try await server.send(Data("sealed"))
        #expect(try await client.recv() == Data("sealed"))
        let pipe = try #require(try client.pipes().first)
        #expect(pipe.role == .dial && pipe.tlsVerified == true && pipe.url.hasPrefix("tls+tcp://") && pipe.peer == .rep)
        // The server's certificate.
        #expect(pipe.tlsCommonName == "localhost" && pipe.tlsAltNames.contains("localhost"), "\(pipe)")
        // An ordinary TCP pipe says nothing about TLS.
        let plain = try PullSocket(context)
        defer { plain.close() }
        let pusher = try PushSocket(context)
        defer { pusher.close() }
        try await connected(plain, pusher)
        #expect(try pusher.pipes().first?.tlsVerified == nil)
    }

    @Test(.enabled(if: TLSMaterial.available, tlsAbsent))
    func aServerTheDiallerDoesNotTrustIsAPeerAuthenticationFailure() async throws {
        let material = try TLSMaterial.shared()
        let context = try Context()
        defer { context.close() }
        let (server, client, url) = try await pair(context, serverTLS(material), clientTLS(try material.pem("other.pem")))
        defer {
            server.close()
            client.close()
        }
        #expect(await nngError { try await client.dial(url) }?.kind == .peerAuth)
        // An untrusted server never became a pipe.
        #expect(try client.pipeCount == 0)
    }

    @Test(.enabled(if: TLSMaterial.available, tlsAbsent))
    func aCertificateForAnotherNameIsRefused() async throws {
        let material = try TLSMaterial.shared()
        let context = try Context()
        defer { context.close() }
        let wrong = TLS(caPEM: [try material.pem("ca.pem")], serverName: "elsewhere.example")
        let (server, client, url) = try await pair(context, serverTLS(material), wrong)
        defer {
            server.close()
            client.close()
        }
        #expect(await nngError { try await client.dial(url) }?.kind == .peerAuth)
    }

    @Test(.enabled(if: TLSMaterial.available, tlsAbsent))
    func aListenerThatAsksForAClientCertificateSeesIt() async throws {
        let material = try TLSMaterial.shared()
        let context = try Context()
        defer { context.close() }
        let listening = TLS(
            ca: [material.caCertificate],
            identity: .pem(certificates: try material.pem("server.pem"), privateKey: try material.pem("server.key")),
            authMode: .required)
        var dialling = clientTLS(try material.pem("ca.pem"))
        dialling.identity = .identity(material.clientIdentity)
        let (server, client, url) = try await pair(context, listening, dialling)
        defer {
            server.close()
            client.close()
        }
        try await client.dial(url)
        try await client.send(Data("who am I"))
        #expect(try await server.recv() == Data("who am I"))
        let pipe = try #require(try server.pipes().first)
        #expect(pipe.role == .listen && pipe.tlsVerified == true && pipe.tlsCommonName == TLSMaterial.clientName, "\(pipe)")
    }

    @Test(.enabled(if: TLSMaterial.available, tlsAbsent))
    func aDiallerWithNoCertificateIsRefusedWhereOneIsRequired() async throws {
        let material = try TLSMaterial.shared()
        let context = try Context()
        defer { context.close() }
        let listening = TLS(ca: [material.caCertificate], identity: .identity(material.serverIdentity))
        let (server, client, url) = try await pair(context, listening, clientTLS(try material.pem("ca.pem")))
        defer {
            server.close()
            client.close()
        }
        // The peer's alert.
        let failure = await nngError { try await client.dial(url) }
        #expect(failure?.message.contains("CertificateRequired") == true, "\(String(describing: failure))")
        #expect(try server.pipeCount == 0 && client.pipeCount == 0)
    }

    @Test func aListenerWithNoCertificateIsRefusedWhenItListens() async throws {
        let context = try Context()
        defer { context.close() }
        let bare = try RepSocket(context, options: SocketOptions(tls: TLS(authMode: .none)))
        defer { bare.close() }
        #expect(await nngError { try await bare.listen("tls+tcp://127.0.0.1:0") }?.kind == .invalidValue)
    }

    @Test(.enabled(if: TLSMaterial.available, tlsAbsent))
    func theAuthoritiesAreReadFromFilesWhenTheTermsAreBuilt() async throws {
        let material = try TLSMaterial.shared()
        let context = try Context()
        defer { context.close() }
        // The server's identity as Security's types this time.
        let listening = TLS(
            identity: .certificates(
                try certificates(try material.pem("server.pem")), privateKey: try privateKey(try material.pem("server.key"))),
            authMode: .none)
        let dialling = TLS(caFiles: [material.file("ca.pem")], serverName: "localhost")
        let (server, client, url) = try await pair(context, listening, dialling)
        defer {
            server.close()
            client.close()
        }
        try await client.dial(url)
        try await client.send(Data("trusted by file"))
        #expect(try await server.recv() == Data("trusted by file"))
        // A missing file is that read's failure, where the terms are built.
        let missing = TLS(caFiles: [material.file("missing.pem")])
        #expect(throws: CocoaError.self) { try missing.validate(listening: false) }
        #expect(throws: CocoaError.self) { try ReqSocket(context, options: SocketOptions(tls: missing)) }
    }

    @Test(.enabled(if: TLSMaterial.available, tlsAbsent))
    func aCAAsPEMACertificateOrSeveralIsAccepted() throws {
        let material = try TLSMaterial.shared()
        let ca = try material.pem("ca.pem")
        let other = try material.pem("other.pem")
        let accepted = [
            TLS(caPEM: [ca]),
            TLS(ca: [material.caCertificate]),
            TLS(ca: [material.caCertificate] + (try certificates(other)), caPEM: [other]),
            TLS(caPEM: [ca, other]),
            TLS(caFiles: [material.file("ca.pem"), material.file("other.pem")]),
        ]
        for terms in accepted {
            try terms.validate(listening: false)
        }
    }

    @Test(.enabled(if: TLSMaterial.available, tlsAbsent))
    func everyFormOfAnIdentityServesAListener() throws {
        let material = try TLSMaterial.shared()
        let chain = try material.pem("server.pem")
        let key = try material.pem("server.key")
        let identities: [TLSIdentity] = [
            .identity(material.serverIdentity),
            .certificates(try certificates(chain), privateKey: try privateKey(key)),
            .pem(certificates: chain, privateKey: key),
        ]
        for identity in identities {
            try TLS(identity: identity, authMode: .none).validate(listening: true)
            try TLS(caPEM: [try material.pem("ca.pem")], identity: identity).validate(listening: true)
        }
        // A certificate needs its key.
        let keyless = TLS(identity: .pem(certificates: chain, privateKey: Data()), authMode: .none)
        #expect(nngError(sync: { try keyless.validate(listening: true) })?.kind == .invalidValue)
    }
}
#endif
