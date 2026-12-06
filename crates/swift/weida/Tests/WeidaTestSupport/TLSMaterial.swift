// Throwaway TLS material for the TLS tests of every target (the Python
// packages' crates/py/shared/testing/tls_material.py, Go's
// testkit.NewAuthority): certificates made with the openssl command line,
// the identities imported from PKCS#12 into memory (kSecImportToMemoryOnly),
// so nothing reaches a keychain; the server's terms for a scripted peer
// (`serverOptions`), and what its handshake saw of the client (`Handshake`).
// macOS only: the material is made by a process, which iOS has not; a TLS
// suite is compiled for macOS only.

#if os(macOS)
import CryptoKit
import Foundation
import Network
import Security

/// Two authorities (`ca`, `other`), a server certificate for `localhost` and
/// `127.0.0.1` and a client certificate (`clientName`), both signed by
/// `ca`, each as PEM files (`ca.pem`, `other.pem`, `server.pem`,
/// `server.key`, `client.pem`, `client.key`) in a directory of their own,
/// and the server's and the client's identities imported into memory.
public struct TLSMaterial: @unchecked Sendable {
    public let directory: URL
    public let caCertificate: SecCertificate
    public let serverIdentity: SecIdentity
    public let clientIdentity: SecIdentity

    /// The common name of the client certificate, what a server that asked
    /// for it sees first in the client's chain.
    public static let clientName = "weida-test-client"

    /// Whether the material can be made here: an openssl command line, and
    /// an in-memory PKCS#12 import (macOS 15), so that nothing reaches a
    /// keychain.
    public static let available: Bool = {
        guard #available(macOS 15, *) else {
            return false
        }
        return (try? openssl(["version"], in: FileManager.default.temporaryDirectory)) != nil
    }()

    /// Why a TLS test skips (a test target makes it its `Comment`).
    public static let absent = "the TLS tests make their certificates with the openssl command line and import them into memory (macOS 15)"

    /// The material, made once per test process.
    public static let made: Result<TLSMaterial, any Error> = Result { try make() }

    public static func shared() throws -> TLSMaterial {
        try made.get()
    }

    public func file(_ name: String) -> URL {
        directory.appendingPathComponent(name)
    }

    public func pem(_ name: String) throws -> Data {
        try Data(contentsOf: file(name))
    }

    /// A server certificate of `ca` for the DNS name `name` alone (no
    /// `localhost`, no address) and its key, as PEM files of their own in
    /// the material's directory, fresh on every call: for a test that the
    /// name a client checks is the host it dialled (a second loopback
    /// address, which a certificate could leave out, does not answer on
    /// macOS).
    public func issue(name: String) throws -> (certificate: URL, key: URL) {
        let stem = "\(name)-\(UUID().uuidString)"
        try Data("basicConstraints=CA:FALSE\nsubjectAltName=DNS:\(name)\nextendedKeyUsage=serverAuth\n".utf8)
            .write(to: file("\(stem).ext"))
        try TLSMaterial.openssl(
            [
                "req", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:prime256v1", "-nodes", "-keyout",
                "\(stem).key", "-out", "\(stem).csr", "-subj", "/CN=\(name)",
            ], in: directory)
        try TLSMaterial.openssl(
            [
                "x509", "-req", "-in", "\(stem).csr", "-CA", "ca.pem", "-CAkey", "ca.key", "-set_serial",
                String(UInt64.random(in: 1...UInt64(Int64.max))), "-out", "\(stem).pem", "-days", "30",
                "-extfile", "\(stem).ext",
            ], in: directory)
        return (file("\(stem).pem"), file("\(stem).key"))
    }

    /// The server's TLS terms for a scripted peer, presenting the server
    /// certificate; `requireClient` makes it ask for a client certificate
    /// of `ca` and refuse the handshake without one.
    public func serverOptions(requireClient: Bool = false) throws -> NWProtocolTLS.Options {
        let options = NWProtocolTLS.Options()
        let security = options.securityProtocolOptions
        guard let identity = sec_identity_create(serverIdentity) else {
            throw PeerFailure(description: "sec_identity_create refused the server identity")
        }
        sec_protocol_options_set_local_identity(security, identity)
        if requireClient {
            let anchor = caCertificate
            sec_protocol_options_set_peer_authentication_required(security, true)
            sec_protocol_options_set_verify_block(
                security,
                { _, trust, complete in
                    let evaluated = sec_trust_copy_ref(trust).takeRetainedValue()
                    SecTrustSetPolicies(evaluated, SecPolicyCreateBasicX509())
                    SecTrustSetAnchorCertificates(evaluated, [anchor] as CFArray)
                    SecTrustSetAnchorCertificatesOnly(evaluated, true)
                    complete(SecTrustEvaluateWithError(evaluated, nil))
                }, DispatchQueue(label: "weida.test.peer.verify"))
        }
        return options
    }

    private static func make() throws -> TLSMaterial {
        let directory = FileManager.default.temporaryDirectory.appendingPathComponent("weida-tls-\(UUID().uuidString)")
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
            ("client", clientName, "basicConstraints=CA:FALSE\nextendedKeyUsage=clientAuth\n"),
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
public func certificates(_ pem: Data) throws -> [SecCertificate] {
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

/// A P-256 private key PEM file as Security's key, through CryptoKit.
public func privateKey(_ pem: Data) throws -> SecKey {
    let key = try P256.Signing.PrivateKey(pemRepresentation: String(decoding: pem, as: UTF8.self))
    let attributes: [CFString: Any] = [kSecAttrKeyType: kSecAttrKeyTypeECSECPrimeRandom, kSecAttrKeyClass: kSecAttrKeyClassPrivate]
    guard let made = SecKeyCreateWithData(key.x963Representation as CFData, attributes as CFDictionary, nil) else {
        throw PeerFailure(description: "SecKeyCreateWithData refused the key")
    }
    return made
}

/// What a TLS peer's handshake saw of a client: the version and the
/// subject summaries of the chain it presented, leaf first.
public struct Handshake {
    public let version: tls_protocol_version_t
    public let clientChain: [String]

    /// The handshake of `connection`, a TLS listener's, once it is ready
    /// (after the first bytes of the client arrived).
    public init(of connection: PeerConnection) throws {
        guard let metadata = connection.connection.metadata(definition: NWProtocolTLS.definition) as? NWProtocolTLS.Metadata else {
            throw PeerFailure(description: "the connection has no TLS metadata")
        }
        let security = metadata.securityProtocolMetadata
        let chain = Box<[String]>([])
        _ = sec_protocol_metadata_access_peer_certificate_chain(security) { certificate in
            let reference = sec_certificate_copy_ref(certificate).takeRetainedValue()
            chain.value.append(SecCertificateCopySubjectSummary(reference) as String? ?? "")
        }
        version = sec_protocol_metadata_get_negotiated_tls_protocol_version(security)
        clientChain = chain.value
    }
}
#endif
