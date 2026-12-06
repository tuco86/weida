import CWeida
import Foundation
import WeidaCore

/// The client side of TLS for a connection (mqtts), WeidaCore's terms: the
/// trust anchors the server's chain must lead to (`SecCertificate`s, PEM,
/// PEM files read when the options are built), the client's own identity
/// for a server that asks for one, the name the server's certificate must
/// carry (the host of the address by default) and `verify`, whose false
/// accepts any certificate and exists for a test against a throwaway one.
/// There is no default trust store: verifying with no anchor is refused
/// where the options are built, since it could only fail every handshake.
/// The handshake completes before the CONNECT is written, so
/// `Client.isEncrypted` says what protected the User Name, the Password and
/// the Authentication Data. A file that also imports Network, which has a
/// `TLS` of its own, writes `WeidaMQTT.TLS`.
public typealias TLS = TLSClient

/// The identity the client presents for a server that asks for one: a
/// chain and its private key as Security's types, a `SecIdentity`, or PEM.
public typealias TLSIdentity = WeidaCore.TLSIdentity

/// libweida_mqtt's client TLS builder functions.
let tlsFunctions = TLSClientFunctions(
    new: { weida_mqtt_tls_client_new($0) },
    addAnchorsPEM: { weida_mqtt_tls_client_add_anchors_pem($0, $1, $2) },
    addAnchorsPath: { weida_mqtt_tls_client_add_anchors_path($0, $1) },
    setIdentityPEM: { weida_mqtt_tls_client_set_identity_pem($0, $1, $2, $3, $4) },
    setServerName: { weida_mqtt_tls_client_set_server_name($0, $1) },
    setVerify: { weida_mqtt_tls_client_set_verify($0, $1 ? WEIDA_MQTT_TLS_VERIFY_PEER : WEIDA_MQTT_TLS_VERIFY_NONE) },
    drop: { weida_mqtt_tls_client_drop($0) }
)

/// Everything a CONNECT declares: the Python package's `ConnectOptions`
/// keywords, each with its default, and the rest of the library's limits.
///
/// The options are judged where they are built: `validate()` builds them
/// with every setter, the Will and the TLS terms, and runs the library's
/// checks, and every connect does the same before it starts, so a refusal
/// names the option rather than the broker naming a byte.
public struct ConnectOptions: Sendable {
    /// The Client Identifier; "" asks the server to assign one
    /// ([MQTT-3.1.3-6]), read back as `Client.clientID`.
    public var clientID: String
    /// Clean Start: true starts a new session, false resumes the one the
    /// server holds for `clientID`.
    public var cleanStart: Bool
    /// The Keep Alive interval, rounded to whole milliseconds; zero turns
    /// the mechanism off (3.1.2.10), and with it the server's liveness
    /// detection.
    public var keepAlive: Duration
    /// The Session Expiry Interval; nil sends none, which the server reads
    /// as 0: the session ends with the connection.
    public var sessionExpiry: Duration?
    public var userName: String?
    /// The Password, which MQTT 5 permits without a User Name.
    public var password: Data?
    public var will: Will?
    /// In order; a name may repeat.
    public var userProperties: [UserProperty]
    /// This client's own Receive Maximum: what the server may have in
    /// flight toward it, a different number from the server's own
    /// (`Session.sendQuota`). nil is the library's default, 65,535; 0 is
    /// refused.
    public var receiveMaximum: UInt16?
    /// The largest packet this client accepts; nil is the library's
    /// default.
    public var maximumPacketSize: UInt32?
    /// The highest alias the server may use toward this client; nil is 0,
    /// which refuses aliases.
    public var topicAliasMaximum: UInt16?
    /// The Subscription Identifiers kept on one delivery (32 by default).
    public var maxSubscriptionIDs: UInt64?
    /// The deliveries held for the application before the connection stops
    /// reading (1024 by default).
    public var incomingQueue: UInt64?
    /// Bounds the whole connect (resolving, dialling, the TLS handshake,
    /// the CONNECT, the AUTH rounds and the CONNACK); nil is 10 s.
    public var connectTimeout: Duration?
    /// The wait for a PINGRESP; nil is the Keep Alive.
    public var pingTimeout: Duration?
    /// How long a write may make no progress; nil is the library's default.
    public var writeTimeout: Duration?
    /// Asks the server for Response Information (`Client.responseTopic`).
    public var requestResponseInformation: Bool
    /// Request Problem Information: false asks the server to leave the
    /// Reason String and User Properties out of its failures.
    public var requestProblemInformation: Bool
    /// Names the enhanced authentication mechanism (4.12), whose rounds an
    /// `Authenticator` answers.
    public var authenticationMethod: String?
    /// The mechanism's initial data, only with a method ([MQTT-3.1.2-33]).
    public var authenticationData: Data?
    /// The TLS terms; nil for a plain TCP connection.
    public var tls: TLS?
    /// The rest of the library's limits, which the Python package leaves at
    /// their defaults: User Property pairs kept on one delivery (64), the
    /// delivery queue's byte budget (8 MiB), the unacknowledged QoS 1 and 2
    /// messages counted and in bytes (1024, 8 MiB), the bytes of the Topic
    /// Alias tables (256 KiB), the addresses a resolver answer may
    /// contribute (8). nil is the library's default.
    public var maxUserProperties: UInt64?
    public var incomingQueueBytes: UInt64?
    public var maxInflight: UInt64?
    public var maxInflightBytes: UInt64?
    public var maxAliasBytes: UInt64?
    public var maxAddresses: UInt64?

    public init(
        _ clientID: String = "",
        cleanStart: Bool = true,
        keepAlive: Duration = .seconds(60),
        sessionExpiry: Duration? = nil,
        userName: String? = nil,
        password: Data? = nil,
        will: Will? = nil,
        userProperties: [UserProperty] = [],
        receiveMaximum: UInt16? = nil,
        maximumPacketSize: UInt32? = nil,
        topicAliasMaximum: UInt16? = nil,
        maxSubscriptionIDs: UInt64? = nil,
        incomingQueue: UInt64? = nil,
        connectTimeout: Duration? = nil,
        pingTimeout: Duration? = nil,
        writeTimeout: Duration? = nil,
        requestResponseInformation: Bool = false,
        requestProblemInformation: Bool = true,
        authenticationMethod: String? = nil,
        authenticationData: Data? = nil,
        tls: TLS? = nil,
        maxUserProperties: UInt64? = nil,
        incomingQueueBytes: UInt64? = nil,
        maxInflight: UInt64? = nil,
        maxInflightBytes: UInt64? = nil,
        maxAliasBytes: UInt64? = nil,
        maxAddresses: UInt64? = nil
    ) {
        self.clientID = clientID
        self.cleanStart = cleanStart
        self.keepAlive = keepAlive
        self.sessionExpiry = sessionExpiry
        self.userName = userName
        self.password = password
        self.will = will
        self.userProperties = userProperties
        self.receiveMaximum = receiveMaximum
        self.maximumPacketSize = maximumPacketSize
        self.topicAliasMaximum = topicAliasMaximum
        self.maxSubscriptionIDs = maxSubscriptionIDs
        self.incomingQueue = incomingQueue
        self.connectTimeout = connectTimeout
        self.pingTimeout = pingTimeout
        self.writeTimeout = writeTimeout
        self.requestResponseInformation = requestResponseInformation
        self.requestProblemInformation = requestProblemInformation
        self.authenticationMethod = authenticationMethod
        self.authenticationData = authenticationData
        self.tls = tls
        self.maxUserProperties = maxUserProperties
        self.incomingQueueBytes = incomingQueueBytes
        self.maxInflight = maxInflight
        self.maxInflightBytes = maxInflightBytes
        self.maxAliasBytes = maxAliasBytes
        self.maxAddresses = maxAddresses
    }

    /// Builds the options as a connect does and runs the library's checks:
    /// throws the refusal (`.configuration`, `.invalidTopic` for a Will
    /// topic with a wildcard, `.invalidArgument` for a value the Swift side
    /// refuses).
    public func validate() throws {
        let options = try build()
        defer { weida_mqtt_connect_options_drop(options) }
        try check(weida_mqtt_connect_options_validate(options))
    }

    /// The options as a C handle, validated; the caller drops it.
    func build() throws -> OpaquePointer {
        var out: OpaquePointer?
        try Lib.withCString(clientID, argument: "the client ID") {
            try check(weida_mqtt_connect_options_new($0, &out))
        }
        guard let options = out else {
            throw Lib.inval("weida_mqtt made no connect options")
        }
        do {
            try configure(options)
            try check(weida_mqtt_connect_options_validate(options))
        } catch {
            weida_mqtt_connect_options_drop(options)
            throw error
        }
        return options
    }

    private func configure(_ o: OpaquePointer) throws {
        try check(weida_mqtt_connect_options_set_clean_start(o, cleanStart ? 1 : 0))
        let keepAliveMs = try Lib.millis(keepAlive, argument: "keepAlive")
        try check(weida_mqtt_connect_options_set_keep_alive_ms(o, UInt64(keepAliveMs)))
        let sessionExpiryMs = try Lib.optionalMillis(sessionExpiry, argument: "sessionExpiry")
        try check(weida_mqtt_connect_options_set_session_expiry_ms(o, sessionExpiryMs))
        try check(weida_mqtt_connect_options_set_request_response_information(o, requestResponseInformation ? 1 : 0))
        try check(weida_mqtt_connect_options_set_request_problem_information(o, requestProblemInformation ? 1 : 0))
        try Lib.withOptionalCString(userName, argument: "the user name") {
            try check(weida_mqtt_connect_options_set_user_name(o, $0))
        }
        try withOptionalBytes(password) { data, count in
            try check(weida_mqtt_connect_options_set_password(o, data, count))
        }
        try Lib.withOptionalCString(authenticationMethod, argument: "the authentication method") {
            try check(weida_mqtt_connect_options_set_authentication_method(o, $0))
        }
        try withOptionalBytes(authenticationData) { data, count in
            try check(weida_mqtt_connect_options_set_authentication_data(o, data, count))
        }
        for property in userProperties {
            try withPair(property) { try check(weida_mqtt_connect_options_add_user_property(o, $0, $1)) }
        }
        if let will {
            let built = try will.build()
            defer { weida_mqtt_will_drop(built) }
            try check(weida_mqtt_connect_options_set_will(o, built))
        }
        if let tls {
            try Lib.withTLSClient(tls, tlsFunctions) { try check(weida_mqtt_connect_options_set_tls(o, $0)) }
        }
        let built = try limits()
        defer { weida_mqtt_limits_drop(built) }
        try check(weida_mqtt_connect_options_set_limits(o, built))
        if let connectTimeout {
            let ms = try Lib.millis(connectTimeout, argument: "connectTimeout")
            try check(weida_mqtt_connect_options_set_connect_timeout_ms(o, UInt64(ms)))
        }
        let pingMs = try Lib.optionalMillis(pingTimeout, argument: "pingTimeout")
        try check(weida_mqtt_connect_options_set_ping_timeout_ms(o, pingMs))
        let writeMs = try Lib.optionalMillis(writeTimeout, argument: "writeTimeout")
        try check(weida_mqtt_connect_options_set_write_timeout_ms(o, writeMs))
    }

    /// The limits of the options as a C handle the caller drops; nil
    /// limits are the library's defaults.
    func limits() throws -> OpaquePointer {
        var out: OpaquePointer?
        try check(weida_mqtt_limits_new(&out))
        guard let l = out else {
            throw Lib.inval("weida_mqtt made no limits")
        }
        do {
            if let receiveMaximum {
                try check(weida_mqtt_limits_set_receive_maximum(l, receiveMaximum))
            }
            if let maximumPacketSize {
                try check(weida_mqtt_limits_set_maximum_packet_size(l, maximumPacketSize))
            }
            if let topicAliasMaximum {
                try check(weida_mqtt_limits_set_topic_alias_maximum(l, topicAliasMaximum))
            }
            let counts: [(UInt64?, (OpaquePointer?, UInt64) -> Int32)] = [
                (maxSubscriptionIDs, weida_mqtt_limits_set_max_subscription_identifiers),
                (incomingQueue, weida_mqtt_limits_set_incoming_queue),
                (maxUserProperties, weida_mqtt_limits_set_max_user_properties),
                (incomingQueueBytes, weida_mqtt_limits_set_incoming_queue_bytes),
                (maxInflight, weida_mqtt_limits_set_max_inflight),
                (maxInflightBytes, weida_mqtt_limits_set_max_inflight_bytes),
                (maxAliasBytes, weida_mqtt_limits_set_max_alias_bytes),
                (maxAddresses, weida_mqtt_limits_set_max_addresses),
            ]
            for (value, set) in counts {
                if let value {
                    try check(set(l, value))
                }
            }
        } catch {
            weida_mqtt_limits_drop(l)
            throw error
        }
        return l
    }
}
