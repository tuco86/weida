// What a socket, an endpoint and a tls+tcp:// connection are configured
// with: the Python package's SocketOptions, EndpointOptions and Tls as
// structs, built into the library's values for the call that needs them and
// dropped after it.

import CWeida
import Foundation
import Security
import WeidaCore

/// What a socket is opened with: the Python package's `SocketOptions`
/// keywords as properties, in its order. nil is the library's default for
/// every one of them, as Python's `None` is, and is read back as such
/// (`resolved()`). Durations are rounded to whole milliseconds; a negative
/// duration or count is `.invalidArgument` naming the property.
///
/// The options are judged where they are built: `validate()` builds them
/// and runs the library's validate, and every socket does the same when it
/// opens, for its protocol too, so an option the protocol does not have is
/// refused by NNG's name for it (`.notSup` naming `NNG_OPT_SENDBUF` for a
/// `sendDepth` on REQ) before the socket exists.
public struct SocketOptions: @unchecked Sendable, CustomStringConvertible {
    /// The largest message a pipe takes, in bytes (`NNG_OPT_RECVMAXSZ`); nil
    /// is `defaultRecvMaxSize` (1 MiB, where NNG's is unlimited), 0 is
    /// unlimited.
    public var recvMaxSize: UInt64?
    /// The queue depths in messages (`NNG_OPT_SENDBUF`, `NNG_OPT_RECVBUF`),
    /// 0 to `maxQueueDepth`; nil is the protocol's own, 0 a rendezvous.
    public var sendDepth: Int?
    public var recvDepth: Int?
    /// End a send or a receive with `.timedOut` (`NNG_OPT_SENDTIMEO`,
    /// `NNG_OPT_RECVTIMEO`); nil waits forever, NNG's default. Cancelling
    /// the waiting task is the caller's own bound beside them.
    public var sendTimeout: Duration?
    public var recvTimeout: Duration?
    /// The first redial delay (`NNG_OPT_RECONNMINT`); nil is 100 ms.
    public var reconnectMin: Duration?
    /// The ceiling of the redial backoff (`NNG_OPT_RECONNMAXT`); nil is 0,
    /// no backoff.
    public var reconnectMax: Duration?
    /// How many pipes the socket admits; nil is `defaultMaxPipes`.
    public var maxPipes: Int?
    /// How long a connection's SP handshake may take; nil is
    /// `defaultHandshakeTimeout`.
    public var handshakeTimeout: Duration?
    /// How many addresses one hostname may resolve to; nil is 8.
    public var maxAddresses: Int?
    /// How many pipes one remote host may hold; nil is 256.
    public var maxPipesPerPeer: Int?
    /// How many TLS handshakes one listener runs at once; nil is 64.
    public var maxTLSHandshakes: Int?
    /// Close a pipe whose message takes longer, or that is idle longer; nil
    /// is none.
    public var messageTimeout: Duration?
    public var idleTimeout: Duration?
    /// Whether a SUB whose queue is full drops the oldest message rather
    /// than the new one (`NNG_OPT_SUB_PREFNEW`); nil is true.
    public var subPreferNew: Bool?
    /// How long a REQ waits for a reply before it sends the request again
    /// (`NNG_OPT_REQ_RESENDTIME`); nil is `defaultResendTime`.
    public var resendTime: Duration?
    /// The hop limit (`NNG_OPT_MAXTTL`), 1 to `specMaxTTL`; nil is 8.
    public var maxTTL: Int?
    /// A survey's deadline (`NNG_OPT_SURVEYOR_SURVEYTIME`); nil is
    /// `defaultSurveyTime`.
    public var surveyTime: Duration?
    /// The prefixes a SUB socket subscribes to when it opens
    /// (`NNG_OPT_SUB_SUBSCRIBE`), in order; the empty prefix admits
    /// everything. Any other socket refuses them before it opens.
    public var subscribe: [Data]
    /// The terms of this socket's `tls+tcp://` endpoints; without them such
    /// an endpoint is refused.
    public var tls: TLS?

    public init(
        recvMaxSize: UInt64? = nil,
        sendDepth: Int? = nil,
        recvDepth: Int? = nil,
        sendTimeout: Duration? = nil,
        recvTimeout: Duration? = nil,
        reconnectMin: Duration? = nil,
        reconnectMax: Duration? = nil,
        maxPipes: Int? = nil,
        handshakeTimeout: Duration? = nil,
        maxAddresses: Int? = nil,
        maxPipesPerPeer: Int? = nil,
        maxTLSHandshakes: Int? = nil,
        messageTimeout: Duration? = nil,
        idleTimeout: Duration? = nil,
        subPreferNew: Bool? = nil,
        resendTime: Duration? = nil,
        maxTTL: Int? = nil,
        surveyTime: Duration? = nil,
        subscribe: [Data] = [],
        tls: TLS? = nil
    ) {
        self.recvMaxSize = recvMaxSize
        self.sendDepth = sendDepth
        self.recvDepth = recvDepth
        self.sendTimeout = sendTimeout
        self.recvTimeout = recvTimeout
        self.reconnectMin = reconnectMin
        self.reconnectMax = reconnectMax
        self.maxPipes = maxPipes
        self.handshakeTimeout = handshakeTimeout
        self.maxAddresses = maxAddresses
        self.maxPipesPerPeer = maxPipesPerPeer
        self.maxTLSHandshakes = maxTLSHandshakes
        self.messageTimeout = messageTimeout
        self.idleTimeout = idleTimeout
        self.subPreferNew = subPreferNew
        self.resendTime = resendTime
        self.maxTTL = maxTTL
        self.surveyTime = surveyTime
        self.subscribe = subscribe
        self.tls = tls
    }

    /// Builds the options and runs the library's validate, as every socket
    /// does when it opens: the refusal naming what is wrong.
    public func validate() throws {
        let built = try build()
        defer { weida_nng_socket_options_drop(built) }
        try check(weida_nng_socket_options_validate(built))
    }

    /// Validates the options and returns them as the library holds them:
    /// every property the library's value, its defaults included, so no
    /// default is typed twice; nil where the library holds none (`sendDepth`
    /// for the protocol's own, the timeouts that wait forever). `subscribe`
    /// and `tls` are the ones given (the key is write only).
    public func resolved() throws -> SocketOptions {
        let o = try build()
        defer { weida_nng_socket_options_drop(o) }
        try check(weida_nng_socket_options_validate(o))
        let depth = { (get: (OpaquePointer?, UnsafeMutablePointer<UInt64>?) -> Int32) in
            present(UInt64(0)) { get(o, $0) }
        }
        return SocketOptions(
            recvMaxSize: weida_nng_socket_options_recv_max_size(o),
            sendDepth: depth(weida_nng_socket_options_send_depth).map { Int($0) },
            recvDepth: depth(weida_nng_socket_options_recv_depth).map { Int($0) },
            sendTimeout: depth(weida_nng_socket_options_send_timeout_us).map(micros),
            recvTimeout: depth(weida_nng_socket_options_recv_timeout_us).map(micros),
            reconnectMin: micros(weida_nng_socket_options_reconnect_min_us(o)),
            reconnectMax: micros(weida_nng_socket_options_reconnect_max_us(o)),
            maxPipes: weida_nng_socket_options_max_pipes(o),
            handshakeTimeout: micros(weida_nng_socket_options_handshake_timeout_us(o)),
            maxAddresses: weida_nng_socket_options_max_addresses(o),
            maxPipesPerPeer: weida_nng_socket_options_max_pipes_per_peer(o),
            maxTLSHandshakes: weida_nng_socket_options_max_tls_handshakes(o),
            messageTimeout: depth(weida_nng_socket_options_message_timeout_us).map(micros),
            idleTimeout: depth(weida_nng_socket_options_idle_timeout_us).map(micros),
            subPreferNew: weida_nng_socket_options_sub_prefer_new(o) == 1,
            resendTime: micros(weida_nng_socket_options_resend_time_us(o)),
            maxTTL: weida_nng_socket_options_max_ttl(o),
            surveyTime: micros(weida_nng_socket_options_survey_time_us(o)),
            subscribe: subscribe,
            tls: tls)
    }

    public var description: String {
        "SocketOptions(maxPipes: \(maxPipes.map(String.init) ?? "default"), maxTTL: \(maxTTL.map(String.init) ?? "default"), subscribe: \(subscribe.count), tls: \(tls != nil))"
    }

    /// The options as a C value for one call; the caller drops it.
    func build() throws -> OpaquePointer {
        var out: OpaquePointer?
        try check(weida_nng_socket_options_new(&out))
        let o = out!
        do {
            try configure(o)
        } catch {
            weida_nng_socket_options_drop(o)
            throw error
        }
        return o
    }

    /// Runs a setter for each property given.
    private func configure(_ o: OpaquePointer) throws {
        if let recvMaxSize {
            try check(weida_nng_socket_options_set_recv_max_size(o, recvMaxSize))
        }
        for (name, depth, set) in [
            ("sendDepth", sendDepth, weida_nng_socket_options_set_send_depth),
            ("recvDepth", recvDepth, weida_nng_socket_options_set_recv_depth),
        ] {
            if let depth {
                try check(set(o, Int64(try count(depth, name))))
            }
        }
        for (name, duration, set) in [
            ("sendTimeout", sendTimeout, weida_nng_socket_options_set_send_timeout_ms),
            ("recvTimeout", recvTimeout, weida_nng_socket_options_set_recv_timeout_ms),
            ("messageTimeout", messageTimeout, weida_nng_socket_options_set_message_timeout_ms),
            ("idleTimeout", idleTimeout, weida_nng_socket_options_set_idle_timeout_ms),
        ] {
            if let duration {
                try check(set(o, try Lib.millis(duration, argument: name)))
            }
        }
        for (name, duration, set) in [
            ("reconnectMin", reconnectMin, weida_nng_socket_options_set_reconnect_min_ms),
            ("reconnectMax", reconnectMax, weida_nng_socket_options_set_reconnect_max_ms),
            ("handshakeTimeout", handshakeTimeout, weida_nng_socket_options_set_handshake_timeout_ms),
            ("resendTime", resendTime, weida_nng_socket_options_set_resend_time_ms),
            ("surveyTime", surveyTime, weida_nng_socket_options_set_survey_time_ms),
        ] {
            if let duration {
                try check(set(o, UInt64(try Lib.millis(duration, argument: name))))
            }
        }
        for (name, value, set) in [
            ("maxPipes", maxPipes, weida_nng_socket_options_set_max_pipes),
            ("maxAddresses", maxAddresses, weida_nng_socket_options_set_max_addresses),
            ("maxPipesPerPeer", maxPipesPerPeer, weida_nng_socket_options_set_max_pipes_per_peer),
            ("maxTLSHandshakes", maxTLSHandshakes, weida_nng_socket_options_set_max_tls_handshakes),
            ("maxTTL", maxTTL, weida_nng_socket_options_set_max_ttl),
        ] {
            if let value {
                try check(set(o, UInt64(try count(value, name))))
            }
        }
        if let subPreferNew {
            try check(weida_nng_socket_options_set_sub_prefer_new(o, subPreferNew ? 1 : 0))
        }
        if let tls {
            let terms = try tls.build()
            defer { weida_nng_tls_config_drop(terms) }
            try check(weida_nng_socket_options_set_tls(o, terms))
        }
    }
}

/// `value` when it is not negative, else `.invalidArgument` naming `name`.
func count(_ value: Int, _ name: String) throws -> Int {
    if value < 0 {
        throw Lib.inval("\(name) is a count, not negative")
    }
    return value
}

/// What one dialler or listener is configured with beyond its socket's
/// options: the receive limit of that endpoint, "set before endpoint
/// creation, ideally per listener" (NNG).
public struct EndpointOptions: Sendable, Hashable, CustomStringConvertible {
    /// This endpoint's `NNG_OPT_RECVMAXSZ` in bytes; nil is the socket's, 0
    /// unlimited.
    public var recvMaxSize: UInt64?

    public init(recvMaxSize: UInt64? = nil) {
        self.recvMaxSize = recvMaxSize
    }

    public var description: String {
        "EndpointOptions(recvMaxSize: \(recvMaxSize.map(String.init) ?? "the socket's"))"
    }

    /// The options as a C value for one call; the caller drops it.
    func build() throws -> OpaquePointer {
        var out: OpaquePointer?
        if let recvMaxSize {
            try check(weida_nng_endpoint_options_with_recv_max_size(recvMaxSize, &out))
        } else {
            try check(weida_nng_endpoint_options_new(&out))
        }
        return out!
    }
}

/// How a TLS peer is authenticated, the library's constants: `.required`
/// refuses a peer with no certificate its CA validates, `.optional`
/// verifies one when presented, `.none` asks for none.
public enum AuthMode: Int32, Sendable, CaseIterable, CustomStringConvertible {
    case none = 0
    case optional = 1
    case required = 2

    public var description: String {
        switch self {
        case .none: "none"
        case .optional: "optional"
        case .required: "required"
        }
    }
}

/// The identity a TLS side presents (WeidaCore's terms under this module's
/// name): a certificate chain, leaf first, and its exportable private key.
public typealias TLSIdentity = WeidaCore.TLSIdentity

/// The terms of `tls+tcp://` for both roles, the library's one `TlsConfig`
/// (the Python package's `Tls`): a listener needs a certificate and its key,
/// a dialler the authority it trusts, and `serverName` is the name the
/// server's certificate must carry. Which of them a socket needs is judged
/// when it dials or listens (`validate(listening:)` says it for a role),
/// because the same terms serve both. There is no default trust store.
///
/// The authorities are `ca`, `caPEM` and the files of `caFiles`, joined in
/// that order; PEM that holds no certificate is refused where the terms are
/// built (`.invalidValue`). Files are read when the terms are built. The key
/// is write only, as in the library: the PEM made of it is wiped once the
/// library copied it, and the library's copy when its terms are dropped.
public struct TLS: @unchecked Sendable, CustomStringConvertible {
    /// Certificates a peer's chain must lead to.
    public var ca: [SecCertificate]
    /// More such certificates, each a PEM text.
    public var caPEM: [Data]
    /// PEM files of more such certificates (file URLs).
    public var caFiles: [URL]
    /// This side's chain and key, which a listener presents and a dialler
    /// presents to a listener that asks; nil for none.
    public var identity: TLSIdentity?
    /// The name the server's certificate must carry; nil for the dialled
    /// host.
    public var serverName: String?
    /// How the peer is authenticated; `.required`, the library's default,
    /// needs a CA even on a listener, so a listener that asks no client for
    /// a certificate says `.none`.
    public var authMode: AuthMode

    public init(
        ca: [SecCertificate] = [],
        caPEM: [Data] = [],
        caFiles: [URL] = [],
        identity: TLSIdentity? = nil,
        serverName: String? = nil,
        authMode: AuthMode = .required
    ) {
        self.ca = ca
        self.caPEM = caPEM
        self.caFiles = caFiles
        self.identity = identity
        self.serverName = serverName
        self.authMode = authMode
    }

    /// Builds the terms and judges them for a role
    /// (`weida_nng_tls_config_validate`): `.invalidValue` for a mode with no
    /// CA, a listener with no certificate, PEM that does not parse.
    public func validate(listening: Bool) throws {
        let terms = try build()
        defer { weida_nng_tls_config_drop(terms) }
        try check(weida_nng_tls_config_validate(terms, listening ? 1 : 0))
    }

    public var description: String {
        let anchors = !ca.isEmpty || !caPEM.isEmpty || !caFiles.isEmpty
        return "TLS(serverName: \(serverName.map { "\"\($0)\"" } ?? "nil"), authMode: \(authMode), ca: \(anchors), identity: \(identity != nil))"
    }

    /// The PEM of every authority, in order.
    private func anchors() throws -> Data {
        var all = Data()
        func add(_ pem: Data) {
            all.append(pem)
            if let last = all.last, last != UInt8(ascii: "\n") {
                all.append(UInt8(ascii: "\n"))
            }
        }
        if !ca.isEmpty {
            add(try Lib.anchorsPEM(ca))
        }
        caPEM.forEach(add)
        for file in caFiles {
            add(try Data(contentsOf: file))
        }
        return all
    }

    /// The terms as a C value for one call; the caller drops it.
    func build() throws -> OpaquePointer {
        let anchors = try anchors()
        var identity = try self.identity.map(Lib.identityPEM)
        defer {
            if let count = identity?.key.count {
                identity?.key.resetBytes(in: 0..<count)
            }
        }
        var out: OpaquePointer?
        try check(weida_nng_tls_config_new(&out))
        let terms = out!
        do {
            try check(weida_nng_tls_config_set_auth_mode(terms, authMode.rawValue))
            if !anchors.isEmpty {
                try withBytes(anchors) { try check(weida_nng_tls_config_set_ca_pem(terms, $0, $1)) }
            }
            if let identity {
                try withBytes(identity.chain) { try check(weida_nng_tls_config_set_cert_pem(terms, $0, $1)) }
                try withBytes(identity.key) { try check(weida_nng_tls_config_set_key_pem(terms, $0, $1)) }
            }
            if let serverName {
                try Lib.withCString(serverName, argument: "the server name") {
                    try check(weida_nng_tls_config_set_server_name(terms, $0))
                }
            }
        } catch {
            weida_nng_tls_config_drop(terms)
            throw error
        }
        return terms
    }
}
