import CWeida
import Foundation
import WeidaCore

/// The client side of TLS for a connection, WeidaCore's terms: the trust
/// anchors the server's chain must lead to (`SecCertificate`s, PEM, PEM
/// files read when the options are built), the client's own identity for a
/// server that asks for one (SASL EXTERNAL authenticates with it), the name
/// the server's certificate must carry (the host by default) and `verify`,
/// whose false accepts any certificate and exists for a test against a
/// throwaway one. There is no default trust store: verifying with no anchor
/// is refused where the options are built. A file that also imports Network,
/// which has a `TLS` of its own, writes `WeidaAMQP.TLS`.
public typealias TLS = TLSClient

/// The identity the client presents for a server that asks for one: a
/// chain and its private key as Security's types, a `SecIdentity`, or PEM.
public typealias TLSIdentity = WeidaCore.TLSIdentity

/// libweida_amqp's client TLS builder functions.
let tlsFunctions = TLSClientFunctions(
    new: { weida_amqp_tls_client_new($0) },
    addAnchorsPEM: { weida_amqp_tls_client_add_anchors_pem($0, $1, $2) },
    addAnchorsPath: { weida_amqp_tls_client_add_anchors_path($0, $1) },
    setIdentityPEM: { weida_amqp_tls_client_set_identity_pem($0, $1, $2, $3, $4) },
    setServerName: { weida_amqp_tls_client_set_server_name($0, $1) },
    setVerify: { weida_amqp_tls_client_set_verify($0, $1 ? WEIDA_AMQP_TLS_VERIFY_PEER : WEIDA_AMQP_TLS_VERIFY_NONE) },
    drop: { weida_amqp_tls_client_drop($0) }
)

/// The SASL mechanism of a connection, one: AMQP chooses one and does not
/// negotiate (Part 5 section 5.3).
public enum SASL: Sendable, Hashable, CustomStringConvertible {
    /// ANONYMOUS: no credentials.
    case anonymous
    /// PLAIN: the initial response is \0 username \0 password.
    case plain(username: String, password: String)
    /// EXTERNAL: the identity is the client's TLS certificate; `authzid`
    /// is an authorization identity, the initial response (nil sends none).
    case external(authzid: String? = nil)

    /// The mechanism's name; the password is never shown.
    public var description: String {
        switch self {
        case .anonymous: "ANONYMOUS"
        case .plain(let username, _): "PLAIN(\(username))"
        case .external(let authzid): authzid.map { "EXTERNAL(\($0))" } ?? "EXTERNAL"
        }
    }
}

/// A connection's options, each the Python package's keyword of `connect`
/// with its default; nil leaves the library's. Durations are rounded to
/// whole milliseconds; a negative one is `.invalidArgument` naming it. The
/// options are judged where they are built: `validate()` builds and
/// validates them as a connect does, and every connect does before it opens
/// a socket, so a refusal is an `AMQPError` naming the value (a frame size
/// of 511 says MIN-MAX-FRAME-SIZE).
public struct ConnectOptions: Sendable {
    /// Names this container; stable across reconnects.
    public var containerID: String
    /// open's hostname (the virtual host).
    public var hostname: String?
    /// The largest frame this client accepts; below 512 is refused.
    public var maxFrameSize: UInt32?
    /// The highest channel number this client accepts, one less than the
    /// sessions it may hold.
    public var channelMax: UInt16?
    /// The local idle threshold (half of it goes on the wire); nil is the
    /// library's 60 s, zero none (no idle expiry, and nothing advertised).
    public var idleTimeOut: Duration?
    /// The SASL mechanism; nil is no SASL layer.
    public var sasl: SASL?
    /// The deadline of every handshake step.
    public var handshakeTimeout: Duration?
    /// The threads of the reactor the module-level `connect` makes for the
    /// connection: one is enough for a client (its driver is a single task
    /// and the work is I/O). `Context.connect` uses its context's.
    public var workerThreads: Int
    /// Turns TLS on with these terms.
    public var tls: TLS?
    /// How TLS is reached: nil is `.direct` with terms (amqps); a mode
    /// without terms is refused.
    public var tlsMode: TLSMode?
    /// The name of the server in place of the host and of the terms'
    /// `serverName`.
    public var tlsServerName: String?
    /// open's capability symbols.
    public var offeredCapabilities: [String]
    public var desiredCapabilities: [String]
    /// How long a close waits for the peer's.
    public var closeBudget: Duration?
    /// How long a peer that stopped reading is given.
    public var writeTimeout: Duration?
    /// How many addresses of the host are tried.
    public var maxResolvedAddresses: UInt64?

    public init(
        containerID: String = defaultContainerID,
        hostname: String? = nil,
        maxFrameSize: UInt32? = nil,
        channelMax: UInt16? = nil,
        idleTimeOut: Duration? = nil,
        sasl: SASL? = nil,
        handshakeTimeout: Duration? = nil,
        workerThreads: Int = 1,
        tls: TLS? = nil,
        tlsMode: TLSMode? = nil,
        tlsServerName: String? = nil,
        offeredCapabilities: [String] = [],
        desiredCapabilities: [String] = [],
        closeBudget: Duration? = nil,
        writeTimeout: Duration? = nil,
        maxResolvedAddresses: UInt64? = nil
    ) {
        self.containerID = containerID
        self.hostname = hostname
        self.maxFrameSize = maxFrameSize
        self.channelMax = channelMax
        self.idleTimeOut = idleTimeOut
        self.sasl = sasl
        self.handshakeTimeout = handshakeTimeout
        self.workerThreads = workerThreads
        self.tls = tls
        self.tlsMode = tlsMode
        self.tlsServerName = tlsServerName
        self.offeredCapabilities = offeredCapabilities
        self.desiredCapabilities = desiredCapabilities
        self.closeBudget = closeBudget
        self.writeTimeout = writeTimeout
        self.maxResolvedAddresses = maxResolvedAddresses
    }

    /// Builds and validates the options as a connect does, before any
    /// socket, and reads every value back (the password never): the
    /// settings a connection with them would have.
    public func validate() throws -> ConnectionSettings {
        try withBuilt { try ConnectionSettings($0) }
    }

    /// Runs `use` with the options as a C handle, validated, dropped after
    /// it.
    func withBuilt<T>(_ use: (OpaquePointer) throws -> T) throws -> T {
        if workerThreads < 1 {
            throw Lib.inval("the worker threads are at least one")
        }
        let idle = try idleTimeOut.map { try Lib.millis($0, argument: "idleTimeOut") }
        let durations: [(String, Duration?, (OpaquePointer?, UInt64) -> Int32)] = [
            ("handshakeTimeout", handshakeTimeout, { weida_amqp_connection_options_set_handshake_timeout_ms($0, $1) }),
            ("closeBudget", closeBudget, { weida_amqp_connection_options_set_close_budget_ms($0, $1) }),
            ("writeTimeout", writeTimeout, { weida_amqp_connection_options_set_write_timeout_ms($0, $1) }),
        ]
        let millis = try durations.map { name, duration, set in
            (try duration.map { UInt64(try Lib.millis($0, argument: name)) }, set)
        }
        var out: OpaquePointer?
        try Lib.withCString(containerID, argument: "the container id") {
            try check(weida_amqp_connection_options_new($0, &out))
        }
        let o = try made(out, "connection options")
        defer { weida_amqp_connection_options_drop(o) }
        if let hostname {
            try Lib.withCString(hostname, argument: "the hostname") {
                try check(weida_amqp_connection_options_set_hostname(o, $0))
            }
        }
        if let maxFrameSize {
            try check(weida_amqp_connection_options_set_max_frame_size(o, maxFrameSize))
        }
        if let channelMax {
            try check(weida_amqp_connection_options_set_channel_max(o, channelMax))
        }
        if let idle {
            // Zero means unset on the wire, so it means none here: a caller
            // writing zero asks for no idle timeout, not for one of zero
            // milliseconds.
            try check(weida_amqp_connection_options_set_idle_time_out_ms(o, idle == 0 ? -1 : idle))
        }
        for (value, set) in millis {
            if let value {
                try check(set(o, value))
            }
        }
        if let maxResolvedAddresses {
            try check(weida_amqp_connection_options_set_max_resolved_addresses(o, maxResolvedAddresses))
        }
        try addAll(offeredCapabilities, argument: "a capability") {
            weida_amqp_connection_options_add_offered_capability(o, $0)
        }
        try addAll(desiredCapabilities, argument: "a capability") {
            weida_amqp_connection_options_add_desired_capability(o, $0)
        }
        switch sasl {
        case nil:
            break
        case .anonymous:
            try check(weida_amqp_connection_options_set_sasl_anonymous(o))
        case .plain(let username, let password):
            try Lib.withCString(username, argument: "the SASL username") { u in
                try Lib.withCString(password, argument: "the SASL password") { p in
                    try check(weida_amqp_connection_options_set_sasl_plain(o, u, p))
                }
            }
        case .external(let authzid):
            try Lib.withOptionalCString(authzid, argument: "the SASL authorization identity") {
                try check(weida_amqp_connection_options_set_sasl_external(o, $0))
            }
        }
        var mode = tlsMode
        if let tls {
            try Lib.withTLSClient(tls, tlsFunctions) { try check(weida_amqp_connection_options_set_tls(o, $0)) }
            // amqps: TLS from the first octet, as on port 5671.
            mode = mode ?? .direct
        }
        if let mode {
            try check(weida_amqp_connection_options_set_tls_mode(o, mode.wire))
        }
        if let tlsServerName {
            try Lib.withCString(tlsServerName, argument: "the TLS server name") {
                try check(weida_amqp_connection_options_set_tls_server_name(o, $0))
            }
        }
        // Refused where it is configured, before a socket is opened.
        try check(weida_amqp_connection_options_validate(o))
        return try use(o)
    }
}

/// A connection's options read back: the ones it was made with
/// (`Connection.options`), or the ones a connect would use
/// (`ConnectOptions.validate`). The TLS terms were spent building them; the
/// password is never handed back.
public struct ConnectionSettings: Sendable, Hashable {
    public var containerID: String
    public var hostname: String?
    public var maxFrameSize: UInt32
    public var channelMax: UInt16
    /// `channelMax` + 1.
    public var maxSessions: UInt32
    /// The local threshold, nil for none.
    public var idleTimeOut: Duration?
    /// What goes in open's idle-time-out (half of the threshold, at least
    /// 1 ms), nil when nothing is advertised.
    public var advertisedIdleTimeOut: Duration?
    public var offeredCapabilities: [String]
    public var desiredCapabilities: [String]
    /// nil for no TLS.
    public var tlsMode: TLSMode?
    public var hasTLS: Bool
    public var tlsServerName: String?
    public var handshakeTimeout: Duration
    public var closeBudget: Duration
    public var writeTimeout: Duration
    public var maxResolvedAddresses: UInt64
    /// "ANONYMOUS", "PLAIN", "EXTERNAL", or nil for no SASL layer.
    public var saslMechanism: String?
    /// PLAIN's user name.
    public var saslUsername: String?
    /// EXTERNAL's authorization identity.
    public var saslAuthzID: String?

    /// Reads options back (the caller drops them).
    init(_ o: OpaquePointer) throws {
        var n = 0
        let id = weida_amqp_connection_options_container_id(o, &n)
        containerID = string(id, n) ?? ""
        let hostname = weida_amqp_connection_options_hostname(o, &n)
        self.hostname = string(hostname, n)
        maxFrameSize = weida_amqp_connection_options_max_frame_size(o)
        channelMax = weida_amqp_connection_options_channel_max(o)
        maxSessions = weida_amqp_connection_options_max_sessions(o)
        idleTimeOut = optionalMilliseconds(weida_amqp_connection_options_idle_time_out_ms(o))
        var advertised: UInt32 = 0
        let status = weida_amqp_connection_options_advertised_idle_time_out_ms(o, &advertised)
        try check(status)
        advertisedIdleTimeOut = status == 1 ? .milliseconds(advertised) : nil
        offeredCapabilities = strings(weida_amqp_connection_options_offered_capability_count(o)) {
            weida_amqp_connection_options_offered_capability_at(o, $0, $1)
        }
        desiredCapabilities = strings(weida_amqp_connection_options_desired_capability_count(o)) {
            weida_amqp_connection_options_desired_capability_at(o, $0, $1)
        }
        tlsMode = TLSMode(wire: weida_amqp_connection_options_tls_mode(o))
        hasTLS = weida_amqp_connection_options_has_tls(o) == 1
        let server = weida_amqp_connection_options_tls_server_name(o, &n)
        tlsServerName = string(server, n)
        handshakeTimeout = .milliseconds(weida_amqp_connection_options_handshake_timeout_ms(o))
        closeBudget = .milliseconds(weida_amqp_connection_options_close_budget_ms(o))
        writeTimeout = .milliseconds(weida_amqp_connection_options_write_timeout_ms(o))
        maxResolvedAddresses = weida_amqp_connection_options_max_resolved_addresses(o)
        saslMechanism = weida_amqp_connection_options_sasl_mechanism(o).map { String(cString: $0) }
        let username = weida_amqp_connection_options_sasl_username(o, &n)
        saslUsername = string(username, n)
        let authzid = weida_amqp_connection_options_sasl_authzid(o, &n)
        saslAuthzID = string(authzid, n)
    }
}

/// A session's options, the Python package's keywords of `begin`: nil
/// leaves the library's defaults (`defaultWindow`, `defaultHandleMax`),
/// where 0 is a value of its own (no transfer frames, one link).
public struct SessionOptions: Sendable, Hashable {
    public var incomingWindow: UInt32?
    public var outgoingWindow: UInt32?
    public var handleMax: UInt32?
    public var offeredCapabilities: [String]
    public var desiredCapabilities: [String]

    public init(
        incomingWindow: UInt32? = nil,
        outgoingWindow: UInt32? = nil,
        handleMax: UInt32? = nil,
        offeredCapabilities: [String] = [],
        desiredCapabilities: [String] = []
    ) {
        self.incomingWindow = incomingWindow
        self.outgoingWindow = outgoingWindow
        self.handleMax = handleMax
        self.offeredCapabilities = offeredCapabilities
        self.desiredCapabilities = desiredCapabilities
    }

    /// Builds the options as a begin does and reads every value back.
    public func settings() throws -> SessionSettings {
        try withBuilt { o in
            SessionSettings(
                incomingWindow: weida_amqp_session_options_incoming_window(o),
                outgoingWindow: weida_amqp_session_options_outgoing_window(o),
                handleMax: weida_amqp_session_options_handle_max(o),
                offeredCapabilities: strings(weida_amqp_session_options_offered_capability_count(o)) {
                    weida_amqp_session_options_offered_capability_at(o, $0, $1)
                },
                desiredCapabilities: strings(weida_amqp_session_options_desired_capability_count(o)) {
                    weida_amqp_session_options_desired_capability_at(o, $0, $1)
                })
        }
    }

    /// Whether every value is the library's: a begin then passes NULL.
    var isDefault: Bool {
        self == SessionOptions()
    }

    /// Runs `use` with the options as a C handle, dropped after it.
    func withBuilt<T>(_ use: (OpaquePointer) throws -> T) throws -> T {
        var out: OpaquePointer?
        try check(weida_amqp_session_options_new(&out))
        let o = try made(out, "session options")
        defer { weida_amqp_session_options_drop(o) }
        if let incomingWindow {
            try check(weida_amqp_session_options_set_incoming_window(o, incomingWindow))
        }
        if let outgoingWindow {
            try check(weida_amqp_session_options_set_outgoing_window(o, outgoingWindow))
        }
        if let handleMax {
            try check(weida_amqp_session_options_set_handle_max(o, handleMax))
        }
        try addAll(offeredCapabilities, argument: "a capability") { weida_amqp_session_options_add_offered_capability(o, $0) }
        try addAll(desiredCapabilities, argument: "a capability") { weida_amqp_session_options_add_desired_capability(o, $0) }
        return try use(o)
    }
}

/// Session options read back.
public struct SessionSettings: Sendable, Hashable {
    public var incomingWindow: UInt32
    public var outgoingWindow: UInt32
    public var handleMax: UInt32
    public var offeredCapabilities: [String]
    public var desiredCapabilities: [String]
}

/// A link's options beyond its name, role and address: the Python
/// package's keywords of `attach` and the further link options of the C
/// ABI; nil leaves the library's default.
public struct AttachOptions: Sendable, Hashable {
    public var sndSettleMode: SenderSettleMode?
    public var rcvSettleMode: ReceiverSettleMode?
    /// The largest message this end accepts; nil is
    /// `defaultMaxMessageSize`, zero no limit (Part 2 section 2.7.3).
    public var maxMessageSize: UInt64?
    /// Asks the peer to create the node of this end's terminus and report
    /// its address (`Negotiated.sourceAddress`, `.targetAddress`).
    public var dynamic: Bool
    /// Whole termini: the one of this end (a sender's target, a receiver's
    /// source) takes the place of the address and `dynamic`, and the other
    /// end's replaces the library's default.
    public var source: Source?
    public var target: Target?
    /// Where a sender starts its delivery-count.
    public var initialDeliveryCount: UInt32?
    public var offeredCapabilities: [String]
    public var desiredCapabilities: [String]

    public init(
        sndSettleMode: SenderSettleMode? = nil,
        rcvSettleMode: ReceiverSettleMode? = nil,
        maxMessageSize: UInt64? = nil,
        dynamic: Bool = false,
        source: Source? = nil,
        target: Target? = nil,
        initialDeliveryCount: UInt32? = nil,
        offeredCapabilities: [String] = [],
        desiredCapabilities: [String] = []
    ) {
        self.sndSettleMode = sndSettleMode
        self.rcvSettleMode = rcvSettleMode
        self.maxMessageSize = maxMessageSize
        self.dynamic = dynamic
        self.source = source
        self.target = target
        self.initialDeliveryCount = initialDeliveryCount
        self.offeredCapabilities = offeredCapabilities
        self.desiredCapabilities = desiredCapabilities
    }

    /// Builds and validates the options of an attach of the link `name` in
    /// `role` with `address` as `Session.attach` does, and reads every value
    /// back.
    public func validate(_ name: String, _ role: Role, address: String? = nil) throws -> LinkSettings {
        try withBuilt(name, role, address: address) { try LinkSettings($0) }
    }

    /// Runs `use` with the C link options of an attach, validated, dropped
    /// after it.
    ///
    /// The role decides which terminus the address goes in: "the link is
    /// always considered to be between the source as described by the
    /// sender and the target as described by the receiver", so a sender
    /// names a target and a receiver a source. The terminus of the other
    /// end is the library's default unless one is given.
    func withBuilt<T>(_ name: String, _ role: Role, address: String?, _ use: (OpaquePointer) throws -> T) throws -> T {
        let sending = role == .sender
        let ownGiven = sending ? target != nil : source != nil
        if ownGiven && (address != nil || dynamic) {
            throw Lib.inval("the address and dynamic name the terminus of this end, which was given as a terminus too")
        }
        if let maxMessageSize, maxMessageSize > UInt64(Int64.max) {
            throw Lib.inval("maxMessageSize is at most \(Int64.max)")
        }
        // A dynamic terminus asks the peer to create a node and report its
        // address, so the address a caller gave is not the one it will use.
        let own = dynamic ? nil : address
        var out: OpaquePointer?
        try Lib.withCString(name, argument: "the link name") { cname in
            if sending {
                let terminus = target ?? Target(own, dynamic: dynamic)
                try terminus.withBuilt { try check(weida_amqp_link_options_sender(cname, $0, &out)) }
            } else {
                let terminus = source ?? Source(own, dynamic: dynamic)
                try terminus.withBuilt { try check(weida_amqp_link_options_receiver(cname, $0, &out)) }
            }
        }
        let o = try made(out, "link options")
        defer { weida_amqp_link_options_drop(o) }
        if sending, let source {
            try source.withBuilt { try check(weida_amqp_link_options_set_source(o, $0)) }
        }
        if !sending, let target {
            try target.withBuilt { try check(weida_amqp_link_options_set_target(o, $0)) }
        }
        if let sndSettleMode {
            try check(weida_amqp_link_options_set_snd_settle_mode(o, sndSettleMode.wire))
        }
        if let rcvSettleMode {
            try check(weida_amqp_link_options_set_rcv_settle_mode(o, rcvSettleMode.wire))
        }
        if let maxMessageSize {
            try check(weida_amqp_link_options_set_max_message_size(o, Int64(maxMessageSize)))
        }
        if let initialDeliveryCount {
            try check(weida_amqp_link_options_set_initial_delivery_count(o, initialDeliveryCount))
        }
        try addAll(offeredCapabilities, argument: "a capability") { weida_amqp_link_options_add_offered_capability(o, $0) }
        try addAll(desiredCapabilities, argument: "a capability") { weida_amqp_link_options_add_desired_capability(o, $0) }
        try check(weida_amqp_link_options_validate(o))
        return try use(o)
    }
}

/// A link's options read back.
public struct LinkSettings: Sendable, Hashable {
    public var name: String
    public var role: Role
    public var source: Source?
    public var target: Target?
    public var sndSettleMode: SenderSettleMode
    public var rcvSettleMode: ReceiverSettleMode
    /// nil for none (no limit).
    public var maxMessageSize: UInt64?
    public var initialDeliveryCount: UInt32
    public var offeredCapabilities: [String]
    public var desiredCapabilities: [String]

    /// Reads link options back (the caller drops them).
    init(_ o: OpaquePointer) throws {
        var n = 0
        let name = weida_amqp_link_options_name(o, &n)
        self.name = string(name, n) ?? ""
        role = Role(wire: weida_amqp_link_options_role(o)) ?? .sender
        sndSettleMode = SenderSettleMode(wire: weida_amqp_link_options_snd_settle_mode(o)) ?? .mixed
        rcvSettleMode = ReceiverSettleMode(wire: weida_amqp_link_options_rcv_settle_mode(o)) ?? .first
        let size = weida_amqp_link_options_max_message_size(o)
        maxMessageSize = size < 0 ? nil : UInt64(size)
        initialDeliveryCount = weida_amqp_link_options_initial_delivery_count(o)
        offeredCapabilities = strings(weida_amqp_link_options_offered_capability_count(o)) {
            weida_amqp_link_options_offered_capability_at(o, $0, $1)
        }
        desiredCapabilities = strings(weida_amqp_link_options_desired_capability_count(o)) {
            weida_amqp_link_options_desired_capability_at(o, $0, $1)
        }
        var source: OpaquePointer?
        var status = weida_amqp_link_options_source(o, &source)
        try check(status)
        if status == 1 {
            self.source = try Source(taking: made(source, "source"))
        }
        var target: OpaquePointer?
        status = weida_amqp_link_options_target(o, &target)
        try check(status)
        if status == 1 {
            self.target = try Target(taking: made(target, "target"))
        }
    }
}
