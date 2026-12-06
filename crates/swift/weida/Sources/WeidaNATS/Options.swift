import CWeida
import Foundation
import WeidaCore

/// The client side of TLS for a connection, WeidaCore's terms: the trust
/// anchors the server's chain must lead to (`SecCertificate`s, PEM, PEM
/// files read when the terms are built), the client's own identity for a
/// server whose `INFO` says `tls_verify`, the name the server's certificate
/// must carry (`serverName`, else `ConnectOptions.tlsServerName`, else the
/// host) and `verify`, whose false accepts any certificate and exists for a
/// test against a throwaway one. There is no default trust store, and
/// verifying with no anchor is refused by the connect (`.configuration`),
/// since it could only fail every handshake.
///
/// Handing terms over is asking for TLS whatever the server's `INFO` says:
/// NATS upgrades the connection in place after its `INFO` (there is no
/// second port), and the handshake completes before any ordinary traffic. A
/// server whose `INFO` demands TLS and a connect that gave none is
/// `.tlsRequired`. A file that also imports Network, which has a `TLS` of
/// its own, writes `WeidaNATS.TLS`.
public typealias TLS = TLSClient

/// The identity the client presents for a server that asks for one: a
/// chain and its private key as Security's types, a `SecIdentity`, or PEM.
public typealias TLSIdentity = WeidaCore.TLSIdentity

/// libweida_nats's client TLS builder functions.
let tlsFunctions = TLSClientFunctions(
    new: { weida_nats_tls_client_new($0) },
    addAnchorsPEM: { weida_nats_tls_client_add_anchors_pem($0, $1, $2) },
    addAnchorsPath: { weida_nats_tls_client_add_anchors_path($0, $1) },
    setIdentityPEM: { weida_nats_tls_client_set_identity_pem($0, $1, $2, $3, $4) },
    setServerName: { weida_nats_tls_client_set_server_name($0, $1) },
    setVerify: { weida_nats_tls_client_set_verify($0, $1 ? WEIDA_NATS_TLS_VERIFY_PEER : WEIDA_NATS_TLS_VERIFY_NONE) },
    drop: { weida_nats_tls_client_drop($0) }
)

/// Every CONNECT field and every bound of a connection: the Python package's
/// 32 keywords of `connect`, and its `tls`.
///
/// Every property is optional, and nil is the library's default
/// (`ConnectionOptions::new`, the `default...` constants), which the package
/// does not restate: a property left nil is not handed to the library, as a
/// keyword Python's caller left out. A value given is the library's to
/// judge: 0 is refused by every bound but `maxConnectURLs` and
/// `maxHeaderEntries`, and the queues above 2^61 - 1 are refused too.
///
/// The options are judged where they are built: `validate()` builds them
/// with every setter and the credential form, runs the library's validation
/// and builds the TLS terms, and every connect does the same before it
/// starts, so a refusal (`.configuration` naming the option,
/// `.invalidArgument` for a string with a NUL) arrives before anything is
/// dialled.
public struct ConnectOptions: Sendable {
    /// CONNECT.name, the client's name in the server's monitoring.
    public var name: String?
    /// Asks for `+OK` acknowledgements (false by default).
    public var verbose: Bool?
    /// Asks for strict format checking (false by default).
    public var pedantic: Bool?
    /// Claims CONNECT.headers where the server offers them (true by
    /// default).
    public var headers: Bool?
    /// Claims CONNECT.no_responders, which needs headers (true by default):
    /// what lets a request nobody listens to end at once with
    /// `.noResponders`.
    public var noResponders: Bool?
    /// CONNECT.echo: false asks the server not to send this connection its
    /// own publications, true asks for them; nil sends nothing (the
    /// server's default, echo on).
    public var echo: Bool?
    /// Insists on TLS where the server's INFO does not require it; a connect
    /// without TLS terms is then `.configuration`.
    public var requireTLS: Bool?
    /// The name the server's certificate must carry when the TLS terms name
    /// none; nil for the host that was dialled.
    public var tlsServerName: String?
    /// How often this client sends its own PING, rounded to whole
    /// milliseconds (2 minutes by default).
    public var pingInterval: Duration?
    /// How many unanswered PINGs make the connection stale.
    public var maxPingsOut: UInt32?
    /// The prefix every reply inbox sits under, ending in a dot; nil for
    /// `inboxPrefix`.
    public var inboxPrefix: String?
    /// The size of the subscription table.
    public var maxSubscriptions: UInt64?
    /// How many requests may be outstanding on the inbox.
    public var maxPendingRequests: UInt64?
    /// How many messages wait for one subscription's reader; a copy for a
    /// full queue is dropped and counted (`Subscription.dropped`).
    public var subscriptionQueue: UInt64?
    /// How many octets of messages wait over the whole connection.
    public var maxQueuedBytes: UInt64?
    /// How many operations wait for the driver before a caller waits.
    public var outgoingQueue: UInt64?
    /// How many refusals are kept for a reader that falls behind
    /// (`Refusals.lost`), 1 to `maxRefusalQueue`.
    public var refusalQueue: UInt64?
    /// How many entries of INFO.connect_urls are kept; 0 keeps none.
    public var maxConnectURLs: UInt32?
    /// How many entries one header block may hold.
    public var maxHeaderEntries: UInt32?
    /// The largest control line this client writes, in octets.
    public var maxControlLine: UInt64?
    /// The largest control line this client accepts, INFO aside.
    public var maxInboundControlLine: UInt64?
    /// The largest INFO this client accepts.
    public var maxInfoLine: UInt64?
    /// The largest MSG or HMSG payload this client accepts.
    public var maxInboundPayload: UInt64?
    /// Bounds the whole handshake, and how long `flush`, `subscribe`,
    /// `shutdown` and the inbox wait for the driver (15 s by default).
    public var handshakeTimeout: Duration?
    /// How long the socket may take nothing while output waits (10 s by
    /// default).
    public var writeTimeout: Duration?
    /// How many addresses a host name may expand to.
    public var maxResolvedAddresses: UInt64?

    /// The credentials, at most one form: a token; a user and a password,
    /// which go together; a JWT, signing the server's nonce when `signer` is
    /// given; or `nkeySigner`, the NKey form, which always signs. The
    /// signing is the caller's: a signer is the queue of the server's
    /// nonces (`Signer`). An empty string is a value, not none.
    public var token: String?
    public var user: String?
    public var password: String?
    public var jwt: String?
    public var signer: Signer?
    public var nkeySigner: Signer?

    /// The TLS terms; nil for a plain TCP connection.
    public var tls: TLS?

    public init(
        name: String? = nil,
        verbose: Bool? = nil,
        pedantic: Bool? = nil,
        headers: Bool? = nil,
        noResponders: Bool? = nil,
        echo: Bool? = nil,
        requireTLS: Bool? = nil,
        tlsServerName: String? = nil,
        pingInterval: Duration? = nil,
        maxPingsOut: UInt32? = nil,
        inboxPrefix: String? = nil,
        maxSubscriptions: UInt64? = nil,
        maxPendingRequests: UInt64? = nil,
        subscriptionQueue: UInt64? = nil,
        maxQueuedBytes: UInt64? = nil,
        outgoingQueue: UInt64? = nil,
        refusalQueue: UInt64? = nil,
        maxConnectURLs: UInt32? = nil,
        maxHeaderEntries: UInt32? = nil,
        maxControlLine: UInt64? = nil,
        maxInboundControlLine: UInt64? = nil,
        maxInfoLine: UInt64? = nil,
        maxInboundPayload: UInt64? = nil,
        handshakeTimeout: Duration? = nil,
        writeTimeout: Duration? = nil,
        maxResolvedAddresses: UInt64? = nil,
        token: String? = nil,
        user: String? = nil,
        password: String? = nil,
        jwt: String? = nil,
        signer: Signer? = nil,
        nkeySigner: Signer? = nil,
        tls: TLS? = nil
    ) {
        self.name = name
        self.verbose = verbose
        self.pedantic = pedantic
        self.headers = headers
        self.noResponders = noResponders
        self.echo = echo
        self.requireTLS = requireTLS
        self.tlsServerName = tlsServerName
        self.pingInterval = pingInterval
        self.maxPingsOut = maxPingsOut
        self.inboxPrefix = inboxPrefix
        self.maxSubscriptions = maxSubscriptions
        self.maxPendingRequests = maxPendingRequests
        self.subscriptionQueue = subscriptionQueue
        self.maxQueuedBytes = maxQueuedBytes
        self.outgoingQueue = outgoingQueue
        self.refusalQueue = refusalQueue
        self.maxConnectURLs = maxConnectURLs
        self.maxHeaderEntries = maxHeaderEntries
        self.maxControlLine = maxControlLine
        self.maxInboundControlLine = maxInboundControlLine
        self.maxInfoLine = maxInfoLine
        self.maxInboundPayload = maxInboundPayload
        self.handshakeTimeout = handshakeTimeout
        self.writeTimeout = writeTimeout
        self.maxResolvedAddresses = maxResolvedAddresses
        self.token = token
        self.user = user
        self.password = password
        self.jwt = jwt
        self.signer = signer
        self.nkeySigner = nkeySigner
        self.tls = tls
    }

    /// Builds the options as a connect does, runs the library's validation
    /// and builds the TLS terms: throws the refusal (`.configuration` naming
    /// the option, `.invalidArgument` for a string with a NUL). Verifying
    /// with no anchor is the connect's refusal, where the library builds
    /// the terms into a configuration.
    public func validate() throws {
        let (options, _) = try build()
        defer { weida_nats_connection_options_drop(options) }
        try withTLS { _ in }
    }

    /// The options as a validated C handle, which the caller drops, and the
    /// signer their credential form needs.
    func build() throws -> (OpaquePointer, Signer?) {
        var out: OpaquePointer?
        try check(weida_nats_connection_options_new(&out))
        guard let options = out else {
            throw Lib.inval("weida_nats made no connection options")
        }
        do {
            try configure(options)
            let signer = try credentials(options)
            try check(weida_nats_connection_options_validate(options))
            return (options, signer)
        } catch {
            weida_nats_connection_options_drop(options)
            throw error
        }
    }

    /// Runs `body` with the TLS terms built (nil without them), for the
    /// call that copies them.
    func withTLS<T>(_ body: (OpaquePointer?) throws -> T) throws -> T {
        guard let tls else {
            return try body(nil)
        }
        return try Lib.withTLSClient(tls, tlsFunctions) { try body($0) }
    }

    private func configure(_ o: OpaquePointer) throws {
        let flags: [(Bool?, (OpaquePointer?, Int32) -> Int32)] = [
            (verbose, weida_nats_connection_options_set_verbose),
            (pedantic, weida_nats_connection_options_set_pedantic),
            (headers, weida_nats_connection_options_set_headers),
            (noResponders, weida_nats_connection_options_set_no_responders),
            (echo, weida_nats_connection_options_set_echo),
            (requireTLS, weida_nats_connection_options_set_require_tls),
        ]
        for (value, set) in flags {
            if let value {
                try check(set(o, value ? 1 : 0))
            }
        }
        let texts: [(String?, String, (OpaquePointer?, UnsafePointer<CChar>?) -> Int32)] = [
            (name, "the name", weida_nats_connection_options_set_name),
            (tlsServerName, "the TLS server name", weida_nats_connection_options_set_tls_server_name),
            (inboxPrefix, "the inbox prefix", weida_nats_connection_options_set_inbox_prefix),
        ]
        for (value, argument, set) in texts {
            if let value {
                try Lib.withCString(value, argument: argument) { try check(set(o, $0)) }
            }
        }
        let durations: [(Duration?, String, (OpaquePointer?, UInt64) -> Int32)] = [
            (pingInterval, "pingInterval", weida_nats_connection_options_set_ping_interval_ms),
            (handshakeTimeout, "handshakeTimeout", weida_nats_connection_options_set_handshake_timeout_ms),
            (writeTimeout, "writeTimeout", weida_nats_connection_options_set_write_timeout_ms),
        ]
        for (value, argument, set) in durations {
            if let value {
                let ms = try millis(value, argument)
                try check(set(o, ms))
            }
        }
        let small: [(UInt32?, (OpaquePointer?, UInt32) -> Int32)] = [
            (maxPingsOut, weida_nats_connection_options_set_max_pings_out),
            (maxConnectURLs, weida_nats_connection_options_set_max_connect_urls),
            (maxHeaderEntries, weida_nats_connection_options_set_max_header_entries),
        ]
        for (value, set) in small {
            if let value {
                try check(set(o, value))
            }
        }
        let counts: [(UInt64?, (OpaquePointer?, UInt64) -> Int32)] = [
            (maxSubscriptions, weida_nats_connection_options_set_max_subscriptions),
            (maxPendingRequests, weida_nats_connection_options_set_max_pending_requests),
            (subscriptionQueue, weida_nats_connection_options_set_subscription_queue),
            (maxQueuedBytes, weida_nats_connection_options_set_max_queued_bytes),
            (outgoingQueue, weida_nats_connection_options_set_outgoing_queue),
            (refusalQueue, weida_nats_connection_options_set_refusal_queue),
            (maxControlLine, weida_nats_connection_options_set_max_control_line),
            (maxInboundControlLine, weida_nats_connection_options_set_max_inbound_control_line),
            (maxInfoLine, weida_nats_connection_options_set_max_info_line),
            (maxInboundPayload, weida_nats_connection_options_set_max_inbound_payload),
            (maxResolvedAddresses, weida_nats_connection_options_set_max_resolved_addresses),
        ]
        for (value, set) in counts {
            if let value {
                try check(set(o, value))
            }
        }
    }

    /// Sets the one credential form a CONNECT carries and returns the signer
    /// it needs, if any (Python's `_options._credentials`).
    private func credentials(_ o: OpaquePointer) throws -> Signer? {
        let userPassword = user != nil || password != nil
        let forms = [token != nil, userPassword, jwt != nil, nkeySigner != nil].filter { $0 }.count
        if forms > 1 {
            throw configuration(
                "a CONNECT carries one credential form: give token, or user and password, or jwt, or nkeySigner - not several")
        }
        if let token {
            try Lib.withCString(token, argument: "the token") {
                try check(weida_nats_connection_options_set_credentials_token(o, $0))
            }
            return nil
        }
        if userPassword {
            guard let user, let password else {
                throw configuration(
                    "user and password go together: CONNECT.user without CONNECT.pass is a credential the server cannot check")
            }
            try Lib.withCString(user, argument: "the user") { u in
                try Lib.withCString(password, argument: "the password") { p in
                    try check(weida_nats_connection_options_set_credentials_user_password(o, u, p))
                }
            }
            return nil
        }
        if let jwt {
            try Lib.withCString(jwt, argument: "the JWT") {
                try check(weida_nats_connection_options_set_credentials_jwt(o, $0, signer == nil ? 0 : 1))
            }
            return signer
        }
        if let nkeySigner {
            try check(weida_nats_connection_options_set_credentials_nkey(o))
            return nkeySigner
        }
        if signer != nil {
            throw configuration("signer signs the nonce for a jwt credential; give jwt as well, or use nkeySigner for the NKey form")
        }
        return nil
    }

    /// Which credential form the built options hold
    /// (`weida_nats_connection_options_credentials_kind`, a
    /// `WEIDA_NATS_CREDENTIALS_*` constant), and the signer, for the tests.
    func credentialsKind() throws -> (Int32, Signer?) {
        let (options, signer) = try build()
        defer { weida_nats_connection_options_drop(options) }
        return (weida_nats_connection_options_credentials_kind(options), signer)
    }
}
