// The integration tier: TLS (mqtts) against a scripted peer that speaks TLS
// with Network.framework and throwaway certificates made with the openssl
// command line (the Python package's tests/integration/test_tls.py and
// crates/py/shared/testing/tls_material.py): what is trusted, what is
// refused, and what the client says about it. The peer answers a CONNECT
// with a CONNACK and reads until the client goes; the claim is the
// handshake. macOS only: the material is made by a process, which iOS has
// not; the iOS build compiles the rest of the suite.

#if os(macOS)
import CryptoKit
import Foundation
import Network
import Security
import Testing

@testable import WeidaMQTT

/// The terms of WeidaMQTT, not Network's `TLS`: a file that imports both
/// names one of them.
private typealias TLS = WeidaMQTT.TLS

/// Two authorities (`ca`, `other`), a server certificate for `localhost` and
/// `127.0.0.1` and a client certificate, both signed by `ca`, each as PEM
/// files in a directory of their own, and the server's and the client's
/// identities imported into memory.
struct TLSMaterial: @unchecked Sendable {
    let directory: URL
    let caCertificate: SecCertificate
    let serverIdentity: SecIdentity
    let clientIdentity: SecIdentity

    /// Whether the material can be made here: an openssl command line, and
    /// an in-memory PKCS#12 import (macOS 15), so that nothing reaches a
    /// keychain.
    static let available: Bool = {
        guard #available(macOS 15, *) else {
            return false
        }
        return (try? openssl(["version"], in: FileManager.default.temporaryDirectory)) != nil
    }()

    /// Why a TLS test skips.
    static let absent: Comment = "the TLS tests make their certificates with the openssl command line and import them into memory (macOS 15)"

    /// The material, made once per test process.
    static let made: Result<TLSMaterial, any Error> = Result { try make() }

    static func shared() throws -> TLSMaterial {
        try made.get()
    }

    func file(_ name: String) -> URL {
        directory.appendingPathComponent(name)
    }

    func pem(_ name: String) throws -> Data {
        try Data(contentsOf: file(name))
    }

    private static func make() throws -> TLSMaterial {
        let directory = FileManager.default.temporaryDirectory.appendingPathComponent("weida-mqtt-tls-\(UUID().uuidString)")
        try FileManager.default.createDirectory(at: directory, withIntermediateDirectories: true)
        for name in ["ca", "other"] {
            try openssl(
                [
                    "req", "-x509", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:prime256v1", "-nodes",
                    "-keyout", "\(name).key", "-out", "\(name).pem", "-days", "30", "-subj", "/CN=weida test \(name)",
                    "-addext", "basicConstraints=critical,CA:TRUE", "-addext", "keyUsage=critical,keyCertSign",
                ], in: directory)
        }
        let leaves = [
            ("server", "localhost", "basicConstraints=CA:FALSE\nsubjectAltName=DNS:localhost,IP:127.0.0.1\nextendedKeyUsage=serverAuth\n"),
            ("client", "weida-mqtt-test-client", "basicConstraints=CA:FALSE\nextendedKeyUsage=clientAuth\n"),
        ]
        for (name, subject, extensions) in leaves {
            try Data(extensions.utf8).write(to: directory.appendingPathComponent("\(name).ext"))
            try openssl(
                [
                    "req", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:prime256v1", "-nodes", "-keyout",
                    "\(name).key", "-out", "\(name).csr", "-subj", "/CN=\(subject)",
                ], in: directory)
            try openssl(
                [
                    "x509", "-req", "-in", "\(name).csr", "-CA", "ca.pem", "-CAkey", "ca.key", "-CAcreateserial",
                    "-out", "\(name).pem", "-days", "30", "-extfile", "\(name).ext",
                ], in: directory)
            try openssl(
                [
                    "pkcs12", "-export", "-in", "\(name).pem", "-inkey", "\(name).key", "-out", "\(name).p12",
                    "-passout", "pass:weida", "-keypbe", "PBE-SHA1-3DES", "-certpbe", "PBE-SHA1-3DES", "-macalg", "sha1",
                ], in: directory)
        }
        let ca = try certificates(Data(contentsOf: directory.appendingPathComponent("ca.pem")))
        guard let caCertificate = ca.first else {
            throw PeerFailure(description: "ca.pem holds no certificate")
        }
        return TLSMaterial(
            directory: directory,
            caCertificate: caCertificate,
            serverIdentity: try identity(Data(contentsOf: directory.appendingPathComponent("server.p12"))),
            clientIdentity: try identity(Data(contentsOf: directory.appendingPathComponent("client.p12"))))
    }

    /// Runs `openssl` with `arguments` in `directory`; throws when it fails.
    @discardableResult
    private static func openssl(_ arguments: [String], in directory: URL) throws -> Int32 {
        let process = Process()
        process.executableURL = URL(fileURLWithPath: "/usr/bin/env")
        process.arguments = ["openssl"] + arguments
        process.currentDirectoryURL = directory
        process.standardOutput = FileHandle.nullDevice
        process.standardError = FileHandle.nullDevice
        try process.run()
        process.waitUntilExit()
        guard process.terminationStatus == 0 else {
            throw PeerFailure(description: "openssl \(arguments.joined(separator: " ")) exited \(process.terminationStatus)")
        }
        return process.terminationStatus
    }

    /// A PKCS#12 file's identity, imported into memory.
    private static func identity(_ p12: Data) throws -> SecIdentity {
        guard #available(macOS 15, *) else {
            throw PeerFailure(description: "an in-memory PKCS#12 import needs macOS 15")
        }
        var items: CFArray?
        let options: [String: Any] = [kSecImportExportPassphrase as String: "weida", kSecImportToMemoryOnly as String: true]
        let status = SecPKCS12Import(p12 as CFData, options as CFDictionary, &items)
        guard status == errSecSuccess, let first = (items as? [[String: Any]])?.first,
            let identity = first[kSecImportItemIdentity as String]
        else {
            throw PeerFailure(description: "SecPKCS12Import: OSStatus \(status)")
        }
        return identity as! SecIdentity
    }
}

/// The certificates of a PEM text, in order.
func certificates(_ pem: Data) throws -> [SecCertificate] {
    let text = String(decoding: pem, as: UTF8.self)
    var found: [SecCertificate] = []
    var base64 = ""
    var inside = false
    for line in text.split(whereSeparator: \.isNewline) {
        if line.hasPrefix("-----BEGIN CERTIFICATE") {
            inside = true
            base64 = ""
        } else if line.hasPrefix("-----END CERTIFICATE") {
            inside = false
            guard let der = Data(base64Encoded: base64), let certificate = SecCertificateCreateWithData(nil, der as CFData) else {
                throw PeerFailure(description: "a PEM certificate that does not parse")
            }
            found.append(certificate)
        } else if inside {
            base64 += line
        }
    }
    return found
}

/// What the TLS peer saw of a client.
struct Handshake {
    let version: tls_protocol_version_t
    let clientChain: [String]
}

/// A TLS peer; `requireClient` makes it ask for a client certificate of the
/// authority.
func tlsPeer(_ material: TLSMaterial, requireClient: Bool = false) async throws -> (Peer, Box<[Handshake]>) {
    let options = NWProtocolTLS.Options()
    let security = options.securityProtocolOptions
    sec_protocol_options_set_local_identity(security, try #require(sec_identity_create(material.serverIdentity)))
    if requireClient {
        let anchor = material.caCertificate
        sec_protocol_options_set_peer_authentication_required(security, true)
        sec_protocol_options_set_verify_block(
            security,
            { _, trust, complete in
                let evaluated = sec_trust_copy_ref(trust).takeRetainedValue()
                SecTrustSetPolicies(evaluated, SecPolicyCreateBasicX509())
                SecTrustSetAnchorCertificates(evaluated, [anchor] as CFArray)
                SecTrustSetAnchorCertificatesOnly(evaluated, true)
                complete(SecTrustEvaluateWithError(evaluated, nil))
            }, DispatchQueue(label: "weida.mqtt.peer.verify"))
    }
    let seen = Box<[Handshake]>([])
    let peer = try await Peer.start(tls: options) { link in
        _ = try await link.must(Packet.connect)
        let metadata = try #require(link.connection.metadata(definition: NWProtocolTLS.definition) as? NWProtocolTLS.Metadata)
        let security = metadata.securityProtocolMetadata
        let chain = Box<[String]>([])
        _ = sec_protocol_metadata_access_peer_certificate_chain(security) { certificate in
            let reference = sec_certificate_copy_ref(certificate).takeRetainedValue()
            chain.value.append(SecCertificateCopySubjectSummary(reference) as String? ?? "")
        }
        let version = sec_protocol_metadata_get_negotiated_tls_protocol_version(security)
        seen.value.append(Handshake(version: version, clientChain: chain.value))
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

/// A private key PEM file as Security's key, through CryptoKit.
func privateKey(_ pem: Data) throws -> SecKey {
    let key = try P256.Signing.PrivateKey(pemRepresentation: String(decoding: pem, as: UTF8.self))
    let attributes: [CFString: Any] = [kSecAttrKeyType: kSecAttrKeyTypeECSECPrimeRandom, kSecAttrKeyClass: kSecAttrKeyClassPrivate]
    return try #require(SecKeyCreateWithData(key.x963Representation as CFData, attributes as CFDictionary, nil))
}

@Suite(.enabled(if: integration))
struct TLSTests {
    @Test(.enabled(if: TLSMaterial.available, TLSMaterial.absent))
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

    @Test(.enabled(if: TLSMaterial.available, TLSMaterial.absent))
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

    @Test(.enabled(if: TLSMaterial.available, TLSMaterial.absent))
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

    @Test(.enabled(if: TLSMaterial.available, TLSMaterial.absent))
    func aServerOfAnotherAuthorityIsNotTrusted() async throws {
        let material = try TLSMaterial.shared()
        let (peer, _) = try await tlsPeer(material)
        defer { peer.close() }
        let tls = TLS(anchorsPEM: [try material.pem("other.pem")], serverName: "localhost")
        let failure = await mqttError { try await connectTLS(peer.address, tls, "tls-other") }
        #expect(failure?.kind == .io && failure?.message.contains("UnknownIssuer") == true)
    }

    @Test(.enabled(if: TLSMaterial.available, TLSMaterial.absent))
    func aCertificateForAnotherNameIsNotAccepted() async throws {
        let material = try TLSMaterial.shared()
        let (peer, _) = try await tlsPeer(material)
        defer { peer.close() }
        let tls = TLS(anchorsPEM: [try material.pem("ca.pem")], serverName: "other.example")
        let failure = await mqttError { try await connectTLS(peer.address, tls, "tls-name") }
        #expect(failure?.kind == .io && failure?.message.contains("not valid for name") == true)
    }

    @Test(.enabled(if: TLSMaterial.available, TLSMaterial.absent))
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

    @Test(.enabled(if: TLSMaterial.available, TLSMaterial.absent))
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
            #expect(seen.value.first?.clientChain.first == "weida-mqtt-test-client", "\(name)")
            try await client.disconnect()
            client.close()
            events.close()
        }
    }

    @Test(.enabled(if: TLSMaterial.available, TLSMaterial.absent))
    func withoutTheIdentityAServerThatAsksForOneRefuses() async throws {
        let material = try TLSMaterial.shared()
        let (peer, _) = try await tlsPeer(material, requireClient: true)
        defer { peer.close() }
        let tls = TLS(anchorsPEM: [try material.pem("ca.pem")], serverName: "localhost")
        #expect(await mqttError { try await connectTLS(peer.address, tls, "tls-no-identity") } != nil)
    }

    @Test(.enabled(if: TLSMaterial.available, TLSMaterial.absent))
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
