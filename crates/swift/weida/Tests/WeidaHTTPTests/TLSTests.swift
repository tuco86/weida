// The integration tier: HTTPS speaking HTTP/1.1 or negotiating HTTP/2 by
// ALPN, HTTP/3 over QUIC, a client certificate, and the refusals, the
// target's own client against its own server with throwaway certificates
// (WeidaTestSupport's TLSMaterial; the Python package's
// tests/integration/test_tls.py). macOS only: the material is made by a
// process, which iOS has not.

#if os(macOS)
import Foundation
import Testing
import WeidaTestSupport

@testable import WeidaHTTP

/// Why a TLS test skips.
let noMaterial = Comment(rawValue: TLSMaterial.absent)

/// The client terms that trust the material's authority.
func trusting(_ material: TLSMaterial) throws -> TLS {
    TLS(anchorsPEM: [try material.pem("ca.pem")])
}

/// The server's identity: its certificate for localhost and 127.0.0.1.
func serverIdentity(_ material: TLSMaterial) -> ServerTLS {
    ServerTLS(identity: .identity(material.serverIdentity))
}

/// A server bound to TLS, or QUIC, presenting `tls`, with the application
/// running.
func secured(_ tls: ServerTLS, quic: Bool = false) async throws -> App {
    let server = try Server()
    let address =
        quic ? try await server.bindQUIC("127.0.0.1:0", tls: tls) : try await server.bindTLS("127.0.0.1:0", tls: tls)
    return App(server, base: "https://\(address)")
}

/// One way to speak HTTPS.
struct Transport: Sendable, CustomTestStringConvertible {
    let name: String
    let `protocol`: HTTPProtocol
    let quic: Bool
    let version: Version

    var testDescription: String {
        name
    }

    static let all = [
        Transport(name: "https-http1", protocol: .http1, quic: false, version: .http11),
        Transport(name: "https-alpn-http2", protocol: .auto, quic: false, version: .http2),
        Transport(name: "https-http2", protocol: .http2, quic: false, version: .http2),
        Transport(name: "quic-http3", protocol: .http3, quic: true, version: .http3),
    ]
}

@Suite(.enabled(if: integration))
struct TLSTests {
    @Test(.enabled(if: TLSMaterial.available, noMaterial), arguments: Transport.all)
    func aRequestRunsOverEachProtocolWithTheSameCalls(_ transport: Transport) async throws {
        let material = try TLSMaterial.shared()
        let app = try await secured(serverIdentity(material), quic: transport.quic)
        let client = try Client(options: ClientOptions(tls: trusting(material), protocol: transport.protocol))
        defer { client.close() }

        let (three, body) = try await get(client, app.base + "/three")
        #expect(three.status == .ok && three.version == transport.version && body == Data("abc"))
        #expect(three.headers["x-version"] == transport.version.description && three.headers["x-scheme"] == "https")

        let sent = pattern(256 << 10)
        let echoed = try await client.request(.post, app.base + "/echo", body: sent)
        #expect(echoed.version == transport.version)
        #expect(try await echoed.read(max: 1 << 20) == sent)
        echoed.close()

        let streamed = try await client.request(.get, app.base + "/stream")
        var all = Data()
        for try await chunk in streamed {
            all += chunk
        }
        let trailers = try streamed.trailers
        #expect(all == Data("onetwothree") && trailers?["x-end"] == "done")
        streamed.close()

        let request = try await client.open(.put, app.base + "/trailers")
        try await request.write(Data("upload"))
        let uploaded = try await request.finish(trailers: Fields(("x-in", "carried")))
        request.close()
        #expect(try await uploaded.read(max: 100) == Data("carried"))
        uploaded.close()
        try await app.stop()
    }

    @Test(.enabled(if: TLSMaterial.available, noMaterial))
    func fiftyRequestsShareOneHTTP2Connection() async throws {
        let material = try TLSMaterial.shared()
        let app = try await secured(serverIdentity(material))
        let client = try Client(options: ClientOptions(tls: trusting(material)))
        defer { client.close() }
        // One request first (B-394): requests that dial the origin at the
        // same moment each make an HTTP/2 connection, and the library closes
        // all but the first of them after its request, which the peer sees
        // as a reset.
        #expect(try await get(client, app.base + "/three").0.version == .http2)
        try await withThrowingTaskGroup(of: (Int, Version, Data).self) { group in
            for n in 0..<50 {
                group.addTask {
                    let response = try await client.request(.post, app.base + "/echo", body: pattern(2000 + n))
                    defer { response.close() }
                    return (n, response.version, try await response.read(max: 1 << 20))
                }
            }
            for try await (n, version, echoed) in group {
                #expect(version == .http2 && echoed == pattern(2000 + n), "request \(n)")
            }
        }
        try await app.stop()
    }

    @Test(.enabled(if: TLSMaterial.available, noMaterial))
    func aCertificateOfAnotherAuthorityIsRefused() async throws {
        let material = try TLSMaterial.shared()
        let app = try await secured(serverIdentity(material))
        let client = try Client(options: ClientOptions(tls: TLS(anchorsPEM: [try material.pem("other.pem")])))
        defer { client.close() }
        #expect(await httpError { try await client.request(.get, app.base + "/three") }?.kind == .tls)
        try await app.stop()
    }

    @Test(.enabled(if: TLSMaterial.available, noMaterial))
    func noVerificationAcceptsAnyCertificate() async throws {
        let material = try TLSMaterial.shared()
        let app = try await secured(serverIdentity(material))
        let client = try Client(options: ClientOptions(tls: TLS(anchorsPEM: [try material.pem("other.pem")], verify: false)))
        defer { client.close() }
        #expect(try await get(client, app.base + "/three").0.status == .ok)
        try await app.stop()
    }

    @Test(.enabled(if: TLSMaterial.available, noMaterial))
    func theNameCheckedIsTheHostOfTheURL() async throws {
        // The server certificate carries localhost and 127.0.0.1,
        // elsewhere's only elsewhere.test: the same URL host, 127.0.0.1, is
        // accepted by the first server and refused by the second (a second
        // certificate, since a second loopback address does not answer on
        // macOS).
        let material = try TLSMaterial.shared()
        let client = try Client(options: ClientOptions(tls: trusting(material)))
        defer { client.close() }
        let app = try await secured(serverIdentity(material))
        for host in ["127.0.0.1", "localhost"] {
            #expect(try await get(client, "https://\(host):\(app.port)/three").0.status == .ok, "\(host)")
        }
        try await app.stop()

        let elsewhere = try material.issue(name: "elsewhere.test")
        let other = try await secured(
            ServerTLS(identity: .pem(certificates: Data(contentsOf: elsewhere.certificate), privateKey: Data(contentsOf: elsewhere.key))))
        let failure = await httpError { try await client.request(.get, other.base + "/three") }
        #expect(failure?.kind == .tls, "\(String(describing: failure))")
        try await other.stop()
    }

    @Test(.enabled(if: TLSMaterial.available, noMaterial))
    func aClientCertificateIsRequiredWhenTheServerRequiresOne() async throws {
        let material = try TLSMaterial.shared()
        let app = try await secured(
            ServerTLS(identity: .identity(material.serverIdentity), clientAnchors: [material.caCertificate], clientAuth: .required))
        let chain = try material.pem("client.pem")
        let key = try material.pem("client.key")
        let identities: [(String, TLSIdentity)] = [
            ("SecIdentity", .identity(material.clientIdentity)),
            ("PEM", .pem(certificates: chain, privateKey: key)),
            ("SecCertificate and SecKey", .certificates(try certificates(chain), privateKey: try privateKey(key))),
        ]
        for (name, identity) in identities {
            let client = try Client(options: ClientOptions(tls: TLS(anchorsPEM: [try material.pem("ca.pem")], identity: identity)))
            defer { client.close() }
            #expect(try await get(client, app.base + "/three").0.status == .ok, "\(name)")
        }
        // TLS 1.3 reports a refused certificate after the handshake: the
        // request or the read of its body fails.
        let without = try Client(options: ClientOptions(tls: trusting(material)))
        defer { without.close() }
        #expect(await httpError { try await get(without, app.base + "/three") } != nil)
        try await app.stop()
    }

    @Test(.enabled(if: TLSMaterial.available, noMaterial))
    func serverTermsAsPEMAndAnchorsAsCertificatesServeHTTP3() async throws {
        let material = try TLSMaterial.shared()
        let app = try await secured(
            ServerTLS(identity: .pem(certificates: try material.pem("server.pem"), privateKey: try material.pem("server.key"))),
            quic: true)
        let client = try Client(options: ClientOptions(tls: TLS(anchors: [material.caCertificate]), protocol: .http3))
        defer { client.close() }
        let (response, _) = try await get(client, app.base + "/three")
        #expect(response.status == .ok && response.version == .http3)
        try await app.stop()
    }

    @Test(.enabled(if: TLSMaterial.available, noMaterial))
    func anAnchorFileIsReadWhenTheOptionsAreBuilt() async throws {
        let material = try TLSMaterial.shared()
        let app = try await secured(serverIdentity(material))
        let client = try Client(options: ClientOptions(tls: TLS(anchorFiles: [material.file("ca.pem")])))
        defer { client.close() }
        #expect(try await get(client, app.base + "/three").0.status == .ok)
        try await app.stop()
        let missing = material.file("no-such-ca.pem")
        let failure = await httpError { try ClientOptions(tls: TLS(anchorFiles: [missing])).validate() }
        #expect(failure?.kind == .tls && failure?.message.contains(missing.path) == true, "\(String(describing: failure))")
    }

    @Test(.enabled(if: TLSMaterial.available, noMaterial))
    func aServerNeedsAnIdentityItCanUse() async throws {
        let material = try TLSMaterial.shared()
        let server = try Server()
        defer { server.close() }
        let terms: [(String, ServerTLS)] = [
            ("no identity", ServerTLS(identity: nil)),
            ("client certificates and no client anchor", ServerTLS(identity: .identity(material.serverIdentity), clientAuth: .required)),
        ]
        for (name, tls) in terms {
            #expect(await httpError { try await server.bindTLS("127.0.0.1:0", tls: tls) }?.kind == .tls, "TLS, \(name)")
            #expect(await httpError { try await server.bindQUIC("127.0.0.1:0", tls: tls) }?.kind == .tls, "QUIC, \(name)")
        }
    }

    @Test(.enabled(if: TLSMaterial.available, noMaterial))
    func aClientAnchorFileIsReadWhenABindStarts() async throws {
        let material = try TLSMaterial.shared()
        let app = try await secured(
            ServerTLS(identity: .identity(material.serverIdentity), clientAnchorFiles: [material.file("ca.pem")], clientAuth: .optional))
        let client = try Client(options: ClientOptions(tls: TLS(anchorsPEM: [try material.pem("ca.pem")], identity: .identity(material.clientIdentity))))
        defer { client.close() }
        #expect(try await get(client, app.base + "/three").0.status == .ok)
        let anonymous = try Client(options: ClientOptions(tls: trusting(material)))
        defer { anonymous.close() }
        #expect(try await get(anonymous, app.base + "/three").0.status == .ok, "optional: none presented is fine")
        try await app.stop()
        let server = try Server()
        defer { server.close() }
        let missing = material.file("no-such-client-ca.pem")
        let failure = await httpError {
            try await server.bindTLS("127.0.0.1:0", tls: ServerTLS(identity: .identity(material.serverIdentity), clientAnchorFiles: [missing]))
        }
        #expect(failure?.kind == .invalidArgument && failure?.message.contains(missing.path) == true, "\(String(describing: failure))")
    }
}
#endif
