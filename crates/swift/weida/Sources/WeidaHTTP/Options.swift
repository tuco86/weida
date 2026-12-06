import CWeida
import Foundation
import Security
import WeidaCore

/// The client side of TLS for https, WeidaCore's terms: the trust anchors
/// a server's chain must lead to (`SecCertificate`s, PEM, PEM files read
/// when the options are built), the client's own identity for a server that
/// asks for one, and `verify`, whose false accepts any certificate and
/// exists for a test against a throwaway one. There is **no server name**:
/// the name the certificate must carry is the host of each URL, and a
/// `serverName` is `.invalidArgument`. There is no default trust store:
/// verifying with no anchor is refused where the options are built
/// (`.tls`), since it could only fail every handshake. A file that also
/// imports Network, which has a `TLS` of its own, writes `WeidaHTTP.TLS`.
public typealias TLS = TLSClient

/// The identity one side presents: a chain and its private key as
/// Security's types, a `SecIdentity`, or PEM.
public typealias TLSIdentity = WeidaCore.TLSIdentity

/// libweida_http's client TLS builder functions; its terms have no server
/// name.
let tlsFunctions = TLSClientFunctions(
    new: { weida_http_tls_client_new($0) },
    addAnchorsPEM: { weida_http_tls_client_add_anchors_pem($0, $1, $2) },
    addAnchorsPath: { weida_http_tls_client_add_anchors_path($0, $1) },
    setIdentityPEM: { weida_http_tls_client_set_identity_pem($0, $1, $2, $3, $4) },
    setServerName: nil,
    setVerify: { weida_http_tls_client_set_verify($0, $1 ? WEIDA_HTTP_TLS_VERIFY_PEER : WEIDA_HTTP_TLS_VERIFY_NONE) },
    drop: { weida_http_tls_client_drop($0) }
)

/// The server side of TLS, for `bindTLS` and `bindQUIC` (Python's
/// `ServerTls`): the identity the server presents and what it asks of a
/// client's certificate. A bind copies the terms and builds them: terms the
/// library cannot use (no identity, PEM that is no certificate or key,
/// client certificates asked for with no client anchor) fail the bind with
/// `.tls`.
public struct ServerTLS: @unchecked Sendable {
    /// The certificate chain, leaf first, and its key, which must be
    /// exportable (decision 0047); nil is refused by the bind.
    public var identity: TLSIdentity?
    /// Certificates a client's chain must lead to. A trust store that
    /// cannot be enumerated is not taken (decision 0047).
    public var clientAnchors: [SecCertificate]
    /// More such certificates, each a PEM text.
    public var clientAnchorsPEM: [Data]
    /// PEM files of more such certificates (file URLs), read when a bind
    /// starts.
    public var clientAnchorFiles: [URL]
    /// What the server asks of a client's certificate; `.optional` and
    /// `.required` need a client anchor.
    public var clientAuth: ClientAuth

    public init(
        identity: TLSIdentity?,
        clientAnchors: [SecCertificate] = [],
        clientAnchorsPEM: [Data] = [],
        clientAnchorFiles: [URL] = [],
        clientAuth: ClientAuth = .none
    ) {
        self.identity = identity
        self.clientAnchors = clientAnchors
        self.clientAnchorsPEM = clientAnchorsPEM
        self.clientAnchorFiles = clientAnchorFiles
        self.clientAuth = clientAuth
    }

    /// The terms as a C handle the caller drops. The key's PEM is wiped once
    /// the library copied it.
    func build() throws -> OpaquePointer {
        var anchors = clientAnchors.isEmpty ? [] : [try Lib.anchorsPEM(clientAnchors)]
        anchors += clientAnchorsPEM
        for file in clientAnchorFiles {
            do {
                anchors.append(try Data(contentsOf: file))
            } catch {
                throw Lib.inval("the client anchor file \(file.path) cannot be read: \(error.localizedDescription)")
            }
        }
        var pem = try identity.map(Lib.identityPEM)
        defer {
            if let count = pem?.key.count {
                pem?.key.resetBytes(in: 0..<count)
            }
        }
        var out: OpaquePointer?
        try check(weida_http_tls_server_new(&out))
        guard let terms = out else {
            throw Lib.inval("weida_http made no server TLS terms")
        }
        do {
            if let pem {
                try withBytes(pem.chain) { chain, chainCount in
                    try withBytes(pem.key) { key, keyCount in
                        try check(weida_http_tls_server_set_identity_pem(terms, chain, chainCount, key, keyCount))
                    }
                }
            }
            for anchor in anchors {
                try withBytes(anchor) { try check(weida_http_tls_server_add_client_anchors_pem(terms, $0, $1)) }
            }
            try check(weida_http_tls_server_set_client_auth(terms, clientAuth.library))
        } catch {
            weida_http_tls_server_drop(terms)
            throw error
        }
        return terms
    }
}

/// What this side accepts from its peer: bounds that hold back a peer that
/// sends too much, each the recipient's own; there is no way to switch one
/// off. nil is the library's default (`defaultMax*`); the library refuses 0
/// and a frame size outside 16,384 to 16,777,215 where the options are
/// validated (`.configuration`).
public struct Limits: Hashable, Sendable {
    /// The largest head, field section or trailer section, in octets.
    public var maxHeadBytes: UInt64?
    /// The most fields in one section.
    public var maxFields: UInt64?
    /// The longest HTTP/1.1 chunk-size line.
    public var maxChunkLine: UInt64?
    /// The largest HTTP/2 frame payload.
    public var maxFrameSize: UInt32?

    public init(
        maxHeadBytes: UInt64? = nil, maxFields: UInt64? = nil, maxChunkLine: UInt64? = nil,
        maxFrameSize: UInt32? = nil
    ) {
        self.maxHeadBytes = maxHeadBytes
        self.maxFields = maxFields
        self.maxChunkLine = maxChunkLine
        self.maxFrameSize = maxFrameSize
    }

    /// Runs `set` with the limits as a C handle when one differs from the
    /// default; the handle is dropped afterwards.
    func apply(_ set: (OpaquePointer) throws -> Void) throws {
        if self == Limits() {
            return
        }
        var out: OpaquePointer?
        try check(weida_http_limits_new(&out))
        guard let l = out else {
            throw Lib.inval("weida_http made no limits")
        }
        defer { weida_http_limits_drop(l) }
        if let maxHeadBytes {
            try check(weida_http_limits_set_max_head_bytes(l, maxHeadBytes))
        }
        if let maxFields {
            try check(weida_http_limits_set_max_fields(l, maxFields))
        }
        if let maxChunkLine {
            try check(weida_http_limits_set_max_chunk_line(l, maxChunkLine))
        }
        if let maxFrameSize {
            try check(weida_http_limits_set_max_frame_size(l, maxFrameSize))
        }
        try set(l)
    }
}

/// How a client connects and what it accepts: the Python package's
/// `ClientOptions` keywords, each nil for the library's default (no TLS,
/// `.auto`, a 10 s connect timeout, a 90 s idle timeout, 4 idle connections
/// per origin, 8 addresses, a 1 MiB stream window and a 4 MiB connection
/// window). Durations are rounded to whole milliseconds; a negative one is
/// `.invalidArgument` naming it.
///
/// The options are judged where they are built: `validate()` builds them
/// with every setter, the limits and the TLS terms and runs the library's
/// validation, and `Client.init` does the same, so a refusal is
/// `.configuration` naming the option (`.tls` for TLS terms the library
/// cannot use).
public struct ClientOptions: Sendable {
    /// The TLS terms; without them an https URL is refused
    /// (`.configuration`).
    public var tls: TLS?
    /// Which HTTP version to speak.
    public var `protocol`: HTTPProtocol
    /// Bounds the name lookup, the TCP connect and the TLS or QUIC handshake
    /// together. There is no request timeout: the caller's is a task it
    /// cancels.
    public var connectTimeout: Duration?
    /// How long an idle HTTP/1.1 connection is kept for reuse; `.zero` keeps
    /// none.
    public var idleTimeout: Duration?
    /// How many idle HTTP/1.1 connections are kept per origin; 0 keeps none.
    public var maxIdlePerOrigin: UInt64?
    /// How many of a name's addresses are tried.
    public var maxResolvedAddresses: UInt64?
    /// What one HTTP/2 stream may send before it is read, 1 to 2^31 - 1.
    public var streamWindow: UInt32?
    /// What one HTTP/2 connection may send before it is read, 1 to 2^31 - 1.
    public var connectionWindow: UInt32?
    /// Bounds on what a server sends.
    public var limits: Limits

    public init(
        tls: TLS? = nil,
        protocol: HTTPProtocol = .auto,
        connectTimeout: Duration? = nil,
        idleTimeout: Duration? = nil,
        maxIdlePerOrigin: UInt64? = nil,
        maxResolvedAddresses: UInt64? = nil,
        streamWindow: UInt32? = nil,
        connectionWindow: UInt32? = nil,
        limits: Limits = Limits()
    ) {
        self.tls = tls
        self.protocol = `protocol`
        self.connectTimeout = connectTimeout
        self.idleTimeout = idleTimeout
        self.maxIdlePerOrigin = maxIdlePerOrigin
        self.maxResolvedAddresses = maxResolvedAddresses
        self.streamWindow = streamWindow
        self.connectionWindow = connectionWindow
        self.limits = limits
    }

    /// Builds the options as `Client.init` does and runs the library's
    /// validation (`ClientOptions::validate`): throws the refusal.
    public func validate() throws {
        let options = try build()
        weida_http_client_options_drop(options)
    }

    /// The options as a C handle, validated; the caller drops it.
    func build() throws -> OpaquePointer {
        var out: OpaquePointer?
        try check(weida_http_client_options_new(&out))
        guard let o = out else {
            throw Lib.inval("weida_http made no client options")
        }
        do {
            try configure(o)
            try check(weida_http_client_options_validate(o))
        } catch {
            weida_http_client_options_drop(o)
            throw error
        }
        return o
    }

    private func configure(_ o: OpaquePointer) throws {
        try check(weida_http_client_options_set_protocol(o, `protocol`.library))
        if let connectTimeout {
            let ms = try Lib.millis(connectTimeout, argument: "connectTimeout")
            try check(weida_http_client_options_set_connect_timeout_ms(o, UInt64(ms)))
        }
        if let idleTimeout {
            let ms = try Lib.millis(idleTimeout, argument: "idleTimeout")
            try check(weida_http_client_options_set_idle_timeout_ms(o, UInt64(ms)))
        }
        if let maxIdlePerOrigin {
            try check(weida_http_client_options_set_max_idle_per_origin(o, maxIdlePerOrigin))
        }
        if let maxResolvedAddresses {
            try check(weida_http_client_options_set_max_resolved_addresses(o, maxResolvedAddresses))
        }
        if let streamWindow {
            try check(weida_http_client_options_set_stream_window(o, streamWindow))
        }
        if let connectionWindow {
            try check(weida_http_client_options_set_connection_window(o, connectionWindow))
        }
        if let tls {
            try Lib.withTLSClient(tls, tlsFunctions) { try check(weida_http_client_options_set_tls(o, $0)) }
        }
        try limits.apply { try check(weida_http_client_options_set_limits(o, $0)) }
    }
}

/// How a server serves and what it accepts: the Python package's
/// `ServerOptions` keywords, each nil for the library's default (1024
/// connections, an accept queue of 64, 100 concurrent HTTP/2 streams, a
/// 10 s header timeout, a 60 s idle timeout, a 5 s close timeout, a 1 MiB
/// stream window and a 4 MiB connection window). Judged as `ClientOptions`
/// are, by `validate()` and `Server.init`.
public struct ServerOptions: Sendable {
    /// How many connections are served at once; one beyond waits in the
    /// listen backlog.
    public var maxConnections: UInt64?
    /// How many exchanges wait for `accept`; a full queue makes connections
    /// wait.
    public var acceptQueue: UInt64?
    /// How many HTTP/2 streams a client may open at once.
    public var maxConcurrentStreams: UInt32?
    /// How long an HTTP/1.1 head, an HTTP/2 preface, or a TLS or QUIC
    /// handshake may take.
    public var headerTimeout: Duration?
    /// How long a connection may sit idle between requests.
    public var idleTimeout: Duration?
    /// How long `shutdown()` waits for the exchanges in flight; `.zero`
    /// waits for none.
    public var closeTimeout: Duration?
    /// What one HTTP/2 stream may send before it is read, 1 to 2^31 - 1.
    public var streamWindow: UInt32?
    /// What one HTTP/2 connection may send before it is read, 1 to 2^31 - 1.
    public var connectionWindow: UInt32?
    /// Bounds on what a client sends.
    public var limits: Limits

    public init(
        maxConnections: UInt64? = nil,
        acceptQueue: UInt64? = nil,
        maxConcurrentStreams: UInt32? = nil,
        headerTimeout: Duration? = nil,
        idleTimeout: Duration? = nil,
        closeTimeout: Duration? = nil,
        streamWindow: UInt32? = nil,
        connectionWindow: UInt32? = nil,
        limits: Limits = Limits()
    ) {
        self.maxConnections = maxConnections
        self.acceptQueue = acceptQueue
        self.maxConcurrentStreams = maxConcurrentStreams
        self.headerTimeout = headerTimeout
        self.idleTimeout = idleTimeout
        self.closeTimeout = closeTimeout
        self.streamWindow = streamWindow
        self.connectionWindow = connectionWindow
        self.limits = limits
    }

    /// Builds the options as `Server.init` does and runs the library's
    /// validation (`ServerOptions::validate`): throws the refusal.
    public func validate() throws {
        let options = try build()
        weida_http_server_options_drop(options)
    }

    /// The options as a C handle, validated; the caller drops it.
    func build() throws -> OpaquePointer {
        var out: OpaquePointer?
        try check(weida_http_server_options_new(&out))
        guard let o = out else {
            throw Lib.inval("weida_http made no server options")
        }
        do {
            try configure(o)
            try check(weida_http_server_options_validate(o))
        } catch {
            weida_http_server_options_drop(o)
            throw error
        }
        return o
    }

    private func configure(_ o: OpaquePointer) throws {
        if let maxConnections {
            try check(weida_http_server_options_set_max_connections(o, maxConnections))
        }
        if let acceptQueue {
            try check(weida_http_server_options_set_accept_queue(o, acceptQueue))
        }
        if let maxConcurrentStreams {
            try check(weida_http_server_options_set_max_concurrent_streams(o, maxConcurrentStreams))
        }
        let durations: [(Duration?, String, (OpaquePointer?, UInt64) -> Int32)] = [
            (headerTimeout, "headerTimeout", weida_http_server_options_set_header_timeout_ms),
            (idleTimeout, "idleTimeout", weida_http_server_options_set_idle_timeout_ms),
            (closeTimeout, "closeTimeout", weida_http_server_options_set_close_timeout_ms),
        ]
        for (duration, name, set) in durations {
            if let duration {
                let ms = try Lib.millis(duration, argument: name)
                try check(set(o, UInt64(ms)))
            }
        }
        if let streamWindow {
            try check(weida_http_server_options_set_stream_window(o, streamWindow))
        }
        if let connectionWindow {
            try check(weida_http_server_options_set_connection_window(o, connectionWindow))
        }
        try limits.apply { try check(weida_http_server_options_set_limits(o, $0)) }
    }
}
