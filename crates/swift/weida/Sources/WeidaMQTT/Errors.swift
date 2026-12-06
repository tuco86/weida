import CWeida
import WeidaCore

/// A failure of libweida_mqtt, with the record the failing call left on its
/// thread (docs/c/README.md R9), or the error of the event that ended a
/// connection.
///
/// `kind` is what failed, named as the Python package's exception class for
/// it (docs/libraries/mqtt-py.md §9.3): a caller branches on it where Python
/// writes `except NotAuthorized`, `catch let e as MQTTError where e.kind ==
/// .notAuthorized`. `code` is the library's status code.
public struct MQTTError: Error, Sendable, Equatable, CustomStringConvertible {
    /// A status code of libweida_mqtt, positive: the 19 variants of the
    /// library's error in declaration order (docs/c/mqtt.md, "Errors"),
    /// then the ABI's own five codes. A struct rather than an enum, so that
    /// a code of a newer library is a value too.
    public struct Code: RawRepresentable, Hashable, Sendable, CustomStringConvertible {
        public let rawValue: Int32

        public init(rawValue: Int32) {
            self.rawValue = rawValue
        }

        public static let connectionRefused = Code(rawValue: WEIDA_MQTT_ECONNECTION_REFUSED)
        public static let serverDisconnected = Code(rawValue: WEIDA_MQTT_ESERVER_DISCONNECTED)
        public static let connectionClosed = Code(rawValue: WEIDA_MQTT_ECONNECTION_CLOSED)
        public static let unavailable = Code(rawValue: WEIDA_MQTT_EUNAVAILABLE)
        public static let unexpectedPacket = Code(rawValue: WEIDA_MQTT_EUNEXPECTED_PACKET)
        public static let authenticationMethodMismatch = Code(rawValue: WEIDA_MQTT_EAUTHENTICATION_METHOD_MISMATCH)
        public static let authenticationFailed = Code(rawValue: WEIDA_MQTT_EAUTHENTICATION_FAILED)
        public static let sessionPresentWithoutState = Code(rawValue: WEIDA_MQTT_ESESSION_PRESENT_WITHOUT_STATE)
        public static let quotaExhausted = Code(rawValue: WEIDA_MQTT_EQUOTA_EXHAUSTED)
        public static let receiveMaximumExceeded = Code(rawValue: WEIDA_MQTT_ERECEIVE_MAXIMUM_EXCEEDED)
        public static let invalidTopic = Code(rawValue: WEIDA_MQTT_EINVALID_TOPIC)
        public static let acknowledgementLengthMismatch = Code(rawValue: WEIDA_MQTT_EACKNOWLEDGEMENT_LENGTH_MISMATCH)
        public static let `protocol` = Code(rawValue: WEIDA_MQTT_EPROTOCOL)
        public static let encode = Code(rawValue: WEIDA_MQTT_EENCODE)
        public static let configuration = Code(rawValue: WEIDA_MQTT_ECONFIGURATION)
        public static let timeout = Code(rawValue: WEIDA_MQTT_ETIMEOUT)
        public static let notConnected = Code(rawValue: WEIDA_MQTT_ENOT_CONNECTED)
        public static let io = Code(rawValue: WEIDA_MQTT_EIO)
        public static let runtime = Code(rawValue: WEIDA_MQTT_ERUNTIME)
        /// The ABI's own codes (R9).
        public static let again = Code(rawValue: WEIDA_MQTT_EAGAIN)
        public static let intr = Code(rawValue: WEIDA_MQTT_EINTR)
        public static let inval = Code(rawValue: WEIDA_MQTT_EINVAL)
        public static let closed = Code(rawValue: WEIDA_MQTT_ECLOSED)
        public static let panic = Code(rawValue: WEIDA_MQTT_EPANIC)

        /// The 24 codes of the library this package was built against.
        public static let allCases: [Code] = [
            .connectionRefused, .serverDisconnected, .connectionClosed, .unavailable, .unexpectedPacket,
            .authenticationMethodMismatch, .authenticationFailed, .sessionPresentWithoutState, .quotaExhausted,
            .receiveMaximumExceeded, .invalidTopic, .acknowledgementLengthMismatch, .protocol, .encode,
            .configuration, .timeout, .notConnected, .io, .runtime,
            .again, .intr, .inval, .closed, .panic,
        ]

        /// The code's description (`weida_mqtt_strerror`), "unknown error"
        /// for a code the library does not define.
        public var description: String {
            String(cString: weida_mqtt_strerror(rawValue))
        }
    }

    /// What failed, named as the Python package's exception class for it
    /// (`rawValue`): one kind per MQTT reason-code name, deduplicated across
    /// packets (`notAuthorized` is 0x87 in CONNACK, PUBACK, SUBACK, UNSUBACK
    /// and DISCONNECT alike), one per failure MQTT gives no byte, four for
    /// the ABI's own codes, and `mqttError`, the base, for a code this
    /// package does not know.
    public enum Kind: String, Sendable, CaseIterable {
        // The 36 named for MQTT reason codes.
        case administrativeAction = "AdministrativeAction"
        case badAuthenticationMethod = "BadAuthenticationMethod"
        case badUserNameOrPassword = "BadUserNameOrPassword"
        case banned = "Banned"
        case clientIdentifierNotValid = "ClientIdentifierNotValid"
        case connectionRateExceeded = "ConnectionRateExceeded"
        case disconnectWithWillMessage = "DisconnectWithWillMessage"
        case implementationSpecificError = "ImplementationSpecificError"
        case keepAliveTimeout = "KeepAliveTimeout"
        case malformedPacket = "MalformedPacket"
        case maximumConnectTime = "MaximumConnectTime"
        case messageRateTooHigh = "MessageRateTooHigh"
        case normalDisconnection = "NormalDisconnection"
        case notAuthorized = "NotAuthorized"
        case packetTooLarge = "PacketTooLarge"
        case payloadFormatInvalid = "PayloadFormatInvalid"
        case protocolError = "ProtocolError"
        case qosNotSupported = "QosNotSupported"
        case quotaExceeded = "QuotaExceeded"
        case receiveMaximumExceeded = "ReceiveMaximumExceeded"
        case retainNotSupported = "RetainNotSupported"
        case serverBusy = "ServerBusy"
        case serverMoved = "ServerMoved"
        case serverShuttingDown = "ServerShuttingDown"
        case serverUnavailable = "ServerUnavailable"
        case sessionTakenOver = "SessionTakenOver"
        case sharedSubscriptionsNotSupported = "SharedSubscriptionsNotSupported"
        case subscriptionIdentifiersNotSupported = "SubscriptionIdentifiersNotSupported"
        case success = "Success"
        case topicAliasInvalid = "TopicAliasInvalid"
        case topicFilterInvalid = "TopicFilterInvalid"
        case topicNameInvalid = "TopicNameInvalid"
        case unspecifiedError = "UnspecifiedError"
        case unsupportedProtocolVersion = "UnsupportedProtocolVersion"
        case useAnotherServer = "UseAnotherServer"
        case wildcardSubscriptionsNotSupported = "WildcardSubscriptionsNotSupported"
        // The 14 failures MQTT gives no byte.
        case connectionClosed = "ConnectionClosed"
        case notConnected = "NotConnected"
        case timeout = "Timeout"
        case configuration = "Configuration"
        case invalidTopic = "InvalidTopic"
        case unexpectedPacket = "UnexpectedPacket"
        case authenticationMethodMismatch = "AuthenticationMethodMismatch"
        case authenticationFailed = "AuthenticationFailed"
        case sessionPresentWithoutState = "SessionPresentWithoutState"
        case quotaExhausted = "QuotaExhausted"
        case acknowledgementLengthMismatch = "AcknowledgementLengthMismatch"
        case encodeError = "EncodeError"
        case io = "Io"
        case runtime = "Runtime"
        // The ABI's own codes.
        case invalidArgument = "InvalidArgument"
        case closed = "Closed"
        case panic = "Panic"
        case interrupted = "Interrupted"
        /// The base: a code this package does not know.
        case mqttError = "MqttError"

        /// The MQTT reason code byte the kind is named for; nil for a kind
        /// MQTT gives no byte.
        public var reasonCode: UInt8? {
            switch self {
            case .administrativeAction: 0x98
            case .badAuthenticationMethod: 0x8C
            case .badUserNameOrPassword: 0x86
            case .banned: 0x8A
            case .clientIdentifierNotValid: 0x85
            case .connectionRateExceeded: 0x9F
            case .disconnectWithWillMessage: 0x04
            case .implementationSpecificError: 0x83
            case .keepAliveTimeout: 0x8D
            case .malformedPacket: 0x81
            case .maximumConnectTime: 0xA0
            case .messageRateTooHigh: 0x96
            case .normalDisconnection: 0x00
            case .notAuthorized: 0x87
            case .packetTooLarge: 0x95
            case .payloadFormatInvalid: 0x99
            case .protocolError: 0x82
            case .qosNotSupported: 0x9B
            case .quotaExceeded: 0x97
            case .receiveMaximumExceeded: 0x93
            case .retainNotSupported: 0x9A
            case .serverBusy: 0x89
            case .serverMoved: 0x9D
            case .serverShuttingDown: 0x8B
            case .serverUnavailable: 0x88
            case .sessionTakenOver: 0x8E
            case .sharedSubscriptionsNotSupported: 0x9E
            case .subscriptionIdentifiersNotSupported: 0xA1
            case .success: 0x00
            case .topicAliasInvalid: 0x94
            case .topicFilterInvalid: 0x8F
            case .topicNameInvalid: 0x90
            case .unspecifiedError: 0x80
            case .unsupportedProtocolVersion: 0x84
            case .useAnotherServer: 0x9C
            case .wildcardSubscriptionsNotSupported: 0xA2
            default: nil
            }
        }
    }

    /// The library's status code.
    public let code: Code
    /// What failed, the Python package's exception class.
    public let kind: Kind
    /// The library's text (Python's `cause`), or the code's description
    /// when the failure has none.
    public let message: String
    /// The MQTT reason code byte of `kind`; nil for a kind MQTT gives no
    /// byte.
    public let reasonCode: UInt8?
    /// The rule or wait that failed, when the library names one: the
    /// broken rule of an `.invalidTopic`, the feature of a refused one, the
    /// wait of a `.timeout`.
    public let condition: String?
    /// The raw OS error of an `.io` failure that carried one.
    public let osCode: Int32?
    /// For a failed connect or re-authentication, why the authenticator
    /// refused (`AuthRequest.refuse(cause:)`) or what ended the loop serving
    /// it (`AuthenticatorStopped`, `CancellationError`, the failure that
    /// ended it): Python's `__cause__`.
    public internal(set) var cause: (any Error)?

    /// The error of the code `code` with the MQTT reason byte it came with
    /// (0 or -1 for none: the record says 0, an event -1) and the record's
    /// text, condition and OS error.
    init(code: Code, reason: Int32, message: String, condition: String? = nil, osCode: Int32 = 0) {
        self.code = code
        kind = MQTTError.kind(of: code, reason: reason)
        reasonCode = kind.reasonCode
        self.message = message.isEmpty ? code.description : message
        self.condition = condition
        self.osCode = kind == .io && osCode != 0 ? osCode : nil
    }

    /// The failure `status` (negative) with the record this thread holds.
    /// Called right after the failing C call, in the same synchronous
    /// function, so that no other call on this thread replaced the record.
    init(status: Int32) {
        let code = Code(rawValue: -status)
        let reason = weida_mqtt_last_error_reason()
        let message = weida_mqtt_last_error_message().map { String(cString: $0) } ?? ""
        let condition = weida_mqtt_last_error_condition().map { String(cString: $0) }
        let osCode = weida_mqtt_last_error_os_code()
        self.init(code: code, reason: reason, message: message, condition: condition, osCode: osCode)
    }

    public var description: String {
        "weida_mqtt: \(message)"
    }

    /// Equal in everything but `cause`, which is any error.
    public static func == (lhs: MQTTError, rhs: MQTTError) -> Bool {
        lhs.code == rhs.code && lhs.kind == rhs.kind && lhs.message == rhs.message
            && lhs.reasonCode == rhs.reasonCode && lhs.condition == rhs.condition && lhs.osCode == rhs.osCode
    }

    /// The kind of the code `code` with the MQTT reason byte it came with,
    /// Python's `_errors.class_of`.
    static func kind(of code: Code, reason: Int32) -> Kind {
        switch code {
        case .connectionRefused:
            return connectKinds[reason] ?? .unspecifiedError
        case .serverDisconnected:
            return disconnectKinds[reason] ?? .unspecifiedError
        case .unavailable:
            return unavailableKinds[reason] ?? .configuration
        case .protocol:
            // The client's judgement that the server broke the protocol: the
            // kind is the code this client would send in its DISCONNECT,
            // which the decoder chose (0x81 for bytes that did not parse,
            // 0x82 for ones that said something illegal); 0 is none, not a
            // normal disconnection.
            if reason == 0 {
                return .protocolError
            }
            return disconnectKinds[reason] ?? .protocolError
        default:
            return plainKinds[code] ?? .mqttError
        }
    }

    /// The kind of each CONNACK reason code: every WEIDA_MQTT_CONNECT_*
    /// constant of the header, as the kind of its name (a constant the
    /// library removes fails the build, one it adds the header test).
    static let connectKinds: [Int32: Kind] = [
        WEIDA_MQTT_CONNECT_SUCCESS: .success,
        WEIDA_MQTT_CONNECT_UNSPECIFIED_ERROR: .unspecifiedError,
        WEIDA_MQTT_CONNECT_MALFORMED_PACKET: .malformedPacket,
        WEIDA_MQTT_CONNECT_PROTOCOL_ERROR: .protocolError,
        WEIDA_MQTT_CONNECT_IMPLEMENTATION_SPECIFIC_ERROR: .implementationSpecificError,
        WEIDA_MQTT_CONNECT_UNSUPPORTED_PROTOCOL_VERSION: .unsupportedProtocolVersion,
        WEIDA_MQTT_CONNECT_CLIENT_IDENTIFIER_NOT_VALID: .clientIdentifierNotValid,
        WEIDA_MQTT_CONNECT_BAD_USER_NAME_OR_PASSWORD: .badUserNameOrPassword,
        WEIDA_MQTT_CONNECT_NOT_AUTHORIZED: .notAuthorized,
        WEIDA_MQTT_CONNECT_SERVER_UNAVAILABLE: .serverUnavailable,
        WEIDA_MQTT_CONNECT_SERVER_BUSY: .serverBusy,
        WEIDA_MQTT_CONNECT_BANNED: .banned,
        WEIDA_MQTT_CONNECT_BAD_AUTHENTICATION_METHOD: .badAuthenticationMethod,
        WEIDA_MQTT_CONNECT_TOPIC_NAME_INVALID: .topicNameInvalid,
        WEIDA_MQTT_CONNECT_PACKET_TOO_LARGE: .packetTooLarge,
        WEIDA_MQTT_CONNECT_QUOTA_EXCEEDED: .quotaExceeded,
        WEIDA_MQTT_CONNECT_PAYLOAD_FORMAT_INVALID: .payloadFormatInvalid,
        WEIDA_MQTT_CONNECT_RETAIN_NOT_SUPPORTED: .retainNotSupported,
        WEIDA_MQTT_CONNECT_QOS_NOT_SUPPORTED: .qosNotSupported,
        WEIDA_MQTT_CONNECT_USE_ANOTHER_SERVER: .useAnotherServer,
        WEIDA_MQTT_CONNECT_SERVER_MOVED: .serverMoved,
        WEIDA_MQTT_CONNECT_CONNECTION_RATE_EXCEEDED: .connectionRateExceeded,
    ]

    /// The kind of each DISCONNECT reason code: every
    /// WEIDA_MQTT_DISCONNECT_* constant of the header, as the kind of its
    /// name.
    static let disconnectKinds: [Int32: Kind] = [
        WEIDA_MQTT_DISCONNECT_NORMAL_DISCONNECTION: .normalDisconnection,
        WEIDA_MQTT_DISCONNECT_DISCONNECT_WITH_WILL_MESSAGE: .disconnectWithWillMessage,
        WEIDA_MQTT_DISCONNECT_UNSPECIFIED_ERROR: .unspecifiedError,
        WEIDA_MQTT_DISCONNECT_MALFORMED_PACKET: .malformedPacket,
        WEIDA_MQTT_DISCONNECT_PROTOCOL_ERROR: .protocolError,
        WEIDA_MQTT_DISCONNECT_IMPLEMENTATION_SPECIFIC_ERROR: .implementationSpecificError,
        WEIDA_MQTT_DISCONNECT_NOT_AUTHORIZED: .notAuthorized,
        WEIDA_MQTT_DISCONNECT_SERVER_BUSY: .serverBusy,
        WEIDA_MQTT_DISCONNECT_SERVER_SHUTTING_DOWN: .serverShuttingDown,
        WEIDA_MQTT_DISCONNECT_KEEP_ALIVE_TIMEOUT: .keepAliveTimeout,
        WEIDA_MQTT_DISCONNECT_SESSION_TAKEN_OVER: .sessionTakenOver,
        WEIDA_MQTT_DISCONNECT_TOPIC_FILTER_INVALID: .topicFilterInvalid,
        WEIDA_MQTT_DISCONNECT_TOPIC_NAME_INVALID: .topicNameInvalid,
        WEIDA_MQTT_DISCONNECT_RECEIVE_MAXIMUM_EXCEEDED: .receiveMaximumExceeded,
        WEIDA_MQTT_DISCONNECT_TOPIC_ALIAS_INVALID: .topicAliasInvalid,
        WEIDA_MQTT_DISCONNECT_PACKET_TOO_LARGE: .packetTooLarge,
        WEIDA_MQTT_DISCONNECT_MESSAGE_RATE_TOO_HIGH: .messageRateTooHigh,
        WEIDA_MQTT_DISCONNECT_QUOTA_EXCEEDED: .quotaExceeded,
        WEIDA_MQTT_DISCONNECT_ADMINISTRATIVE_ACTION: .administrativeAction,
        WEIDA_MQTT_DISCONNECT_PAYLOAD_FORMAT_INVALID: .payloadFormatInvalid,
        WEIDA_MQTT_DISCONNECT_RETAIN_NOT_SUPPORTED: .retainNotSupported,
        WEIDA_MQTT_DISCONNECT_QOS_NOT_SUPPORTED: .qosNotSupported,
        WEIDA_MQTT_DISCONNECT_USE_ANOTHER_SERVER: .useAnotherServer,
        WEIDA_MQTT_DISCONNECT_SERVER_MOVED: .serverMoved,
        WEIDA_MQTT_DISCONNECT_SHARED_SUBSCRIPTIONS_NOT_SUPPORTED: .sharedSubscriptionsNotSupported,
        WEIDA_MQTT_DISCONNECT_CONNECTION_RATE_EXCEEDED: .connectionRateExceeded,
        WEIDA_MQTT_DISCONNECT_MAXIMUM_CONNECT_TIME: .maximumConnectTime,
        WEIDA_MQTT_DISCONNECT_SUBSCRIPTION_IDENTIFIERS_NOT_SUPPORTED: .subscriptionIdentifiersNotSupported,
        WEIDA_MQTT_DISCONNECT_WILDCARD_SUBSCRIPTIONS_NOT_SUPPORTED: .wildcardSubscriptionsNotSupported,
    ]

    /// What a refused feature earns: the kind of the code the server would
    /// have sent had the packet been allowed to leave.
    static let unavailableKinds: [Int32: Kind] = [
        0x9A: .retainNotSupported,
        0x9B: .qosNotSupported,
        0x9E: .sharedSubscriptionsNotSupported,
        0xA1: .subscriptionIdentifiersNotSupported,
        0xA2: .wildcardSubscriptionsNotSupported,
        0x94: .topicAliasInvalid,
    ]

    /// The kind of each code that carries no reason byte to choose by.
    static let plainKinds: [Code: Kind] = [
        .connectionClosed: .connectionClosed,
        .unexpectedPacket: .unexpectedPacket,
        .authenticationMethodMismatch: .authenticationMethodMismatch,
        .authenticationFailed: .authenticationFailed,
        .sessionPresentWithoutState: .sessionPresentWithoutState,
        .quotaExhausted: .quotaExhausted,
        .receiveMaximumExceeded: .receiveMaximumExceeded,
        .invalidTopic: .invalidTopic,
        .acknowledgementLengthMismatch: .acknowledgementLengthMismatch,
        .encode: .encodeError,
        .configuration: .configuration,
        .timeout: .timeout,
        .notConnected: .notConnected,
        .io: .io,
        .runtime: .runtime,
        // The ABI's own codes: EAGAIN is the caller's wait giving up, which
        // is what Timeout means to the caller of a receive.
        .again: .timeout,
        .intr: .interrupted,
        .inval: .invalidArgument,
        .closed: .closed,
        .panic: .panic,
    ]
}

/// The cause of a failed connect or re-authentication whose authenticator's
/// loop stopped (a `break`, a `return` or a `throw` out of its body) while it
/// held a request it had not answered, or before the library asked.
public typealias AuthenticatorStopped = ServingStopped
