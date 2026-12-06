// TLS terms in Security's types (docs/decisions/0047), for the protocol
// libraries: the client terms of the four with the core's client builder
// (mqtt, amqp, nats, http: `<p>_tls_client_*`), and the PEM that nng's
// `tls_config` and http's server terms take. `TLSClient` and `TLSIdentity`
// are public so that a target can name them in its API
// (`public typealias TLS = TLSClient`); building them is package-level.

import Foundation
import Security

/// The identity one side presents in TLS: a certificate chain, leaf first,
/// and its private key, which the library takes as bytes (an exportable
/// key; a key that never leaves its store is case 2 of decision 0047).
public enum TLSIdentity: @unchecked Sendable {
    /// Security's types: the chain, leaf first, and an exportable EC
    /// (P-256, P-384, P-521) or RSA private key, which goes to the library
    /// as PKCS#8.
    case certificates([SecCertificate], privateKey: SecKey)
    /// A `SecIdentity` (from a keychain or a PKCS#12 import) and the rest
    /// of its chain after its own certificate, which is the leaf.
    case identity(SecIdentity, chain: [SecCertificate] = [])
    /// PEM: the certificate chain, leaf first, and the private key.
    case pem(certificates: Data, privateKey: Data)
}

/// The client TLS terms of a protocol library: whom the client trusts and
/// what it presents. The library judges the material (PEM that holds no
/// certificate, a key that is no key, verifying with no anchor) when the
/// terms are built, which is when the call that takes them runs.
public struct TLSClient: @unchecked Sendable {
    /// Certificates the server's chain must lead to. A trust store that
    /// cannot be enumerated is not taken (decision 0047).
    public var anchors: [SecCertificate]
    /// More such certificates, each a PEM text.
    public var anchorsPEM: [Data]
    /// PEM files of more such certificates (file URLs), read when the terms
    /// are built.
    public var anchorFiles: [URL]
    /// The client's own identity, for a server that asks for one.
    public var identity: TLSIdentity?
    /// The name the server's certificate must carry (and SNI), in place of
    /// the dialled host. A library whose terms have none (http) refuses it
    /// with EINVAL.
    public var serverName: String?
    /// Whether the server's certificate is verified; false accepts any
    /// certificate (signatures are still checked, nothing is
    /// authenticated), for a test against a throwaway certificate.
    public var verify: Bool

    public init(
        anchors: [SecCertificate] = [],
        anchorsPEM: [Data] = [],
        anchorFiles: [URL] = [],
        identity: TLSIdentity? = nil,
        serverName: String? = nil,
        verify: Bool = true
    ) {
        self.anchors = anchors
        self.anchorsPEM = anchorsPEM
        self.anchorFiles = anchorFiles
        self.identity = identity
        self.serverName = serverName
        self.verify = verify
    }
}

/// A library's `<p>_tls_client_*` functions; each C function of the header
/// is one as it is, but `setVerify`, which maps the flag to the library's
/// `TLS_VERIFY_PEER` or `TLS_VERIFY_NONE`. A target keeps them in a global
/// constant.
package struct TLSClientFunctions: Sendable {
    package var new: @Sendable (UnsafeMutablePointer<OpaquePointer?>?) -> Int32
    package var addAnchorsPEM: @Sendable (OpaquePointer?, UnsafePointer<UInt8>?, Int) -> Int32
    package var addAnchorsPath: @Sendable (OpaquePointer?, UnsafePointer<CChar>?) -> Int32
    package var setIdentityPEM: @Sendable (OpaquePointer?, UnsafePointer<UInt8>?, Int, UnsafePointer<UInt8>?, Int) -> Int32
    /// nil for a library whose terms have no server name (http).
    package var setServerName: (@Sendable (OpaquePointer?, UnsafePointer<CChar>?) -> Int32)?
    package var setVerify: @Sendable (OpaquePointer?, Bool) -> Int32
    package var drop: @Sendable (OpaquePointer?) -> Void

    package init(
        new: @escaping @Sendable (UnsafeMutablePointer<OpaquePointer?>?) -> Int32,
        addAnchorsPEM: @escaping @Sendable (OpaquePointer?, UnsafePointer<UInt8>?, Int) -> Int32,
        addAnchorsPath: @escaping @Sendable (OpaquePointer?, UnsafePointer<CChar>?) -> Int32,
        setIdentityPEM: @escaping @Sendable (OpaquePointer?, UnsafePointer<UInt8>?, Int, UnsafePointer<UInt8>?, Int) -> Int32,
        setServerName: (@Sendable (OpaquePointer?, UnsafePointer<CChar>?) -> Int32)?,
        setVerify: @escaping @Sendable (OpaquePointer?, Bool) -> Int32,
        drop: @escaping @Sendable (OpaquePointer?) -> Void
    ) {
        self.new = new
        self.addAnchorsPEM = addAnchorsPEM
        self.addAnchorsPath = addAnchorsPath
        self.setIdentityPEM = setIdentityPEM
        self.setServerName = setServerName
        self.setVerify = setVerify
        self.drop = drop
    }
}

extension Library {
    /// Builds `terms` with the library's functions and runs `body` with the
    /// builder, for the call that copies it (an option's `set_tls`, nats's
    /// `connect_tls`); the builder is dropped once `body` returned. The key
    /// material converted here is wiped once the library copied it.
    package static func withTLSClient<T>(
        _ terms: TLSClient,
        _ functions: TLSClientFunctions,
        _ body: (OpaquePointer) throws -> T
    ) throws -> T {
        if terms.serverName != nil && functions.setServerName == nil {
            throw inval("these TLS terms have no server name")
        }
        var identity = try terms.identity.map(identityPEM)
        defer {
            if let count = identity?.key.count {
                identity?.key.resetBytes(in: 0..<count)
            }
        }
        var out: OpaquePointer?
        let status = functions.new(&out)
        try check(status)
        guard let builder = out else {
            throw inval("\(name) made no TLS terms")
        }
        defer { functions.drop(builder) }
        let pems = (terms.anchors.isEmpty ? [] : [pemEncode(terms.anchors)]) + terms.anchorsPEM
        for pem in pems {
            try withBytes(pem) { try check(functions.addAnchorsPEM(builder, $0, $1)) }
        }
        for file in terms.anchorFiles {
            try withFilePath(file) { try check(functions.addAnchorsPath(builder, $0)) }
        }
        if let identity {
            try withBytes(identity.chain) { chain, chainCount in
                try withBytes(identity.key) { key, keyCount in
                    try check(functions.setIdentityPEM(builder, chain, chainCount, key, keyCount))
                }
            }
        }
        if let serverName = terms.serverName, let setServerName = functions.setServerName {
            try withCString(serverName, argument: "the server name") { try check(setServerName(builder, $0)) }
        }
        try check(functions.setVerify(builder, terms.verify))
        return try body(builder)
    }

    /// `identity` as PEM, for a library that takes PEM (nng's `tls_config`,
    /// http's server terms, the client builder): the chain, leaf first, and
    /// the private key as PKCS#8, which the caller wipes once the library
    /// copied it. No certificate, or a key that is no exportable private
    /// key, is EINVAL.
    package static func identityPEM(_ identity: TLSIdentity) throws -> (chain: Data, key: Data) {
        switch identity {
        case .certificates(let certificates, let privateKey):
            if certificates.isEmpty {
                throw inval("no certificate")
            }
            return (pemEncode(certificates), try pkcs8PEM(privateKey))
        case .identity(let identity, let chain):
            var certificate: SecCertificate?
            let certificateStatus = SecIdentityCopyCertificate(identity, &certificate)
            guard certificateStatus == errSecSuccess, let certificate else {
                throw inval("the SecIdentity has no certificate: OSStatus \(certificateStatus)")
            }
            var privateKey: SecKey?
            let keyStatus = SecIdentityCopyPrivateKey(identity, &privateKey)
            guard keyStatus == errSecSuccess, let privateKey else {
                throw inval("the SecIdentity has no private key: OSStatus \(keyStatus)")
            }
            return (pemEncode([certificate] + chain), try pkcs8PEM(privateKey))
        case .pem(let certificates, let privateKey):
            return (certificates, privateKey)
        }
    }

    /// `certificates` as PEM, for a library that takes anchors as PEM; none
    /// is EINVAL.
    package static func anchorsPEM(_ certificates: [SecCertificate]) throws -> Data {
        if certificates.isEmpty {
            throw inval("no anchor certificate")
        }
        return pemEncode(certificates)
    }
}
