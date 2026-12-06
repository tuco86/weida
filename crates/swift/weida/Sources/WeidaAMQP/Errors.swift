import CWeida
import WeidaCore

/// A failure of libweida_amqp, with the record the failing call left on its
/// thread (docs/c/README.md R9).
///
/// `kind` is what failed, named as the Python package's exception class for
/// it (docs/libraries/amqp-py.md §6): a caller branches on it where Python
/// writes `except LinkStolen`, `catch let e as AMQPError where e.kind ==
/// .linkStolen`. `code` is the library's status code; the peer closing the
/// connection (`.connectionClosed`, kind `.closed`) is not a handle that was
/// closed (`.closed`, kind `.handleClosed`), and the library's deadlines
/// (`.handshakeTimeout`, ...) are not a wait of the caller's own giving up.
public struct AMQPError: Error, Sendable, Equatable, CustomStringConvertible {
    /// A status code of libweida_amqp, positive: the 17 variants of the
    /// library's error in declaration order (docs/c/amqp.md, "Errors"),
    /// then the ABI's own five codes. A struct rather than an enum, so that
    /// a code of a newer library is a value too.
    public struct Code: RawRepresentable, Hashable, Sendable, CustomStringConvertible {
        public let rawValue: Int32

        public init(rawValue: Int32) {
            self.rawValue = rawValue
        }

        public static let io = Code(rawValue: WEIDA_AMQP_EIO)
        public static let runtime = Code(rawValue: WEIDA_AMQP_ERUNTIME)
        public static let decode = Code(rawValue: WEIDA_AMQP_EDECODE)
        public static let encode = Code(rawValue: WEIDA_AMQP_EENCODE)
        public static let badProtocolHeader = Code(rawValue: WEIDA_AMQP_EBAD_PROTOCOL_HEADER)
        public static let securityLayerRequired = Code(rawValue: WEIDA_AMQP_ESECURITY_LAYER_REQUIRED)
        public static let versionMismatch = Code(rawValue: WEIDA_AMQP_EVERSION_MISMATCH)
        public static let sasl = Code(rawValue: WEIDA_AMQP_ESASL)
        public static let noSharedSASLMechanism = Code(rawValue: WEIDA_AMQP_ENO_SHARED_SASL_MECHANISM)
        public static let tls = Code(rawValue: WEIDA_AMQP_ETLS)
        /// The peer closed the connection (`Error::Closed`).
        public static let connectionClosed = Code(rawValue: WEIDA_AMQP_ECONNECTION_CLOSED)
        public static let local = Code(rawValue: WEIDA_AMQP_ELOCAL)
        public static let idleTimeout = Code(rawValue: WEIDA_AMQP_EIDLE_TIMEOUT)
        public static let writeTimeout = Code(rawValue: WEIDA_AMQP_EWRITE_TIMEOUT)
        public static let handshakeTimeout = Code(rawValue: WEIDA_AMQP_EHANDSHAKE_TIMEOUT)
        public static let connectionGone = Code(rawValue: WEIDA_AMQP_ECONNECTION_GONE)
        public static let configuration = Code(rawValue: WEIDA_AMQP_ECONFIGURATION)
        /// The ABI's own codes (R9); `closed` is a handle that was closed.
        public static let again = Code(rawValue: WEIDA_AMQP_EAGAIN)
        public static let intr = Code(rawValue: WEIDA_AMQP_EINTR)
        public static let inval = Code(rawValue: WEIDA_AMQP_EINVAL)
        public static let closed = Code(rawValue: WEIDA_AMQP_ECLOSED)
        public static let panic = Code(rawValue: WEIDA_AMQP_EPANIC)

        /// The 22 codes of the library this package was built against.
        public static let allCases: [Code] = [
            .io, .runtime, .decode, .encode, .badProtocolHeader, .securityLayerRequired, .versionMismatch, .sasl,
            .noSharedSASLMechanism, .tls, .connectionClosed, .local, .idleTimeout, .writeTimeout, .handshakeTimeout,
            .connectionGone, .configuration,
            .again, .intr, .inval, .closed, .panic,
        ]

        /// The code's description (`weida_amqp_strerror`), "unknown error"
        /// for a code the library does not define.
        public var description: String {
            String(cString: weida_amqp_strerror(rawValue))
        }
    }

    /// What failed, named as the Python package's exception class for it
    /// (`rawValue`): one kind per variant of the library's error, one per
    /// AMQP error condition of Part 2 sections 2.8.15 to 2.8.18 and Part 4
    /// section 4.5.8 (`symbol`), five for the ABI's own codes, and
    /// `amqpError`, the base, for a code this package does not know.
    public enum Kind: String, Sendable, CaseIterable {
        // The 17 variants of the library's error.
        case io = "Io"
        case runtime = "Runtime"
        case decode = "Decode"
        case encode = "Encode"
        case badProtocolHeader = "BadProtocolHeader"
        case securityLayerRequired = "SecurityLayerRequired"
        case versionMismatch = "VersionMismatch"
        case sasl = "Sasl"
        case noSharedSaslMechanism = "NoSharedSaslMechanism"
        case tls = "Tls"
        /// The peer closed the connection, with a condition outside the
        /// specification's table or with none.
        case closed = "Closed"
        /// This client closed the connection with a condition outside the
        /// specification's table.
        case local = "Local"
        case idleTimeout = "IdleTimeout"
        case writeTimeout = "WriteTimeout"
        case handshakeTimeout = "HandshakeTimeout"
        case connectionGone = "ConnectionGone"
        case configuration = "Configuration"
        // The ABI's own codes.
        /// `EAGAIN`, a wait of the caller's own giving up: in Swift a
        /// cancelled task, so no method throws it.
        case timeout = "Timeout"
        case interrupted = "Interrupted"
        case invalidArgument = "InvalidArgument"
        /// A handle that was closed, not the peer closing the connection.
        case handleClosed = "HandleClosed"
        case panic = "Panic"
        // The 28 conditions the specification names.
        case internalError = "InternalError"
        case notFound = "NotFound"
        case unauthorizedAccess = "UnauthorizedAccess"
        case decodeError = "DecodeError"
        case resourceLimitExceeded = "ResourceLimitExceeded"
        case notAllowed = "NotAllowed"
        case invalidField = "InvalidField"
        case notImplemented = "NotImplemented"
        case resourceLocked = "ResourceLocked"
        case preconditionFailed = "PreconditionFailed"
        case resourceDeleted = "ResourceDeleted"
        case illegalState = "IllegalState"
        case frameSizeTooSmall = "FrameSizeTooSmall"
        case connectionForced = "ConnectionForced"
        case connectionFramingError = "ConnectionFramingError"
        case connectionRedirect = "ConnectionRedirect"
        case sessionWindowViolation = "SessionWindowViolation"
        case sessionErrantLink = "SessionErrantLink"
        case sessionHandleInUse = "SessionHandleInUse"
        case sessionUnattachedHandle = "SessionUnattachedHandle"
        case linkDetachForced = "LinkDetachForced"
        case linkTransferLimitExceeded = "LinkTransferLimitExceeded"
        case linkMessageSizeExceeded = "LinkMessageSizeExceeded"
        case linkRedirect = "LinkRedirect"
        case linkStolen = "LinkStolen"
        case transactionUnknownID = "TransactionUnknownId"
        case transactionRollback = "TransactionRollback"
        case transactionTimeout = "TransactionTimeout"
        /// The base: a code this package does not know.
        case amqpError = "AmqpError"

        /// The `amqp:` condition symbol the kind stands for; nil for a kind
        /// that is no condition.
        public var symbol: String? {
            AMQPError.conditions[self]
        }
    }

    /// The symbol each condition kind stands for (Python's `CONDITIONS`): a
    /// Swift name cannot hold a colon, and a broker's documentation is
    /// written in symbols.
    public static let conditions: [Kind: String] = [
        .internalError: "amqp:internal-error",
        .notFound: "amqp:not-found",
        .unauthorizedAccess: "amqp:unauthorized-access",
        .decodeError: "amqp:decode-error",
        .resourceLimitExceeded: "amqp:resource-limit-exceeded",
        .notAllowed: "amqp:not-allowed",
        .invalidField: "amqp:invalid-field",
        .notImplemented: "amqp:not-implemented",
        .resourceLocked: "amqp:resource-locked",
        .preconditionFailed: "amqp:precondition-failed",
        .resourceDeleted: "amqp:resource-deleted",
        .illegalState: "amqp:illegal-state",
        .frameSizeTooSmall: "amqp:frame-size-too-small",
        .connectionForced: "amqp:connection:forced",
        .connectionFramingError: "amqp:connection:framing-error",
        .connectionRedirect: "amqp:connection:redirect",
        .sessionWindowViolation: "amqp:session:window-violation",
        .sessionErrantLink: "amqp:session:errant-link",
        .sessionHandleInUse: "amqp:session:handle-in-use",
        .sessionUnattachedHandle: "amqp:session:unattached-handle",
        .linkDetachForced: "amqp:link:detach-forced",
        .linkTransferLimitExceeded: "amqp:link:transfer-limit-exceeded",
        .linkMessageSizeExceeded: "amqp:link:message-size-exceeded",
        .linkRedirect: "amqp:link:redirect",
        .linkStolen: "amqp:link:stolen",
        .transactionUnknownID: "amqp:transaction:unknown-id",
        .transactionRollback: "amqp:transaction:rollback",
        .transactionTimeout: "amqp:transaction:timeout",
    ]

    /// The kind of each condition symbol.
    static let bySymbol: [String: Kind] = Dictionary(uniqueKeysWithValues: conditions.map { ($1, $0) })

    /// The kind of each code without a condition: every `WEIDA_AMQP_E*`
    /// constant of the header (one the library removes fails the build, one
    /// it adds the header test).
    static let plainKinds: [Code: Kind] = [
        .io: .io, .runtime: .runtime, .decode: .decode, .encode: .encode, .badProtocolHeader: .badProtocolHeader,
        .securityLayerRequired: .securityLayerRequired, .versionMismatch: .versionMismatch, .sasl: .sasl,
        .noSharedSASLMechanism: .noSharedSaslMechanism, .tls: .tls, .connectionClosed: .closed, .local: .local,
        .idleTimeout: .idleTimeout, .writeTimeout: .writeTimeout, .handshakeTimeout: .handshakeTimeout,
        .connectionGone: .connectionGone, .configuration: .configuration,
        .again: .timeout, .intr: .interrupted, .inval: .invalidArgument, .closed: .handleClosed, .panic: .panic,
    ]

    /// The library's status code.
    public let code: Code
    /// What failed, the Python package's exception class.
    public let kind: Kind
    /// The library's text (Python's `cause`), or the code's description
    /// when the failure has none.
    public let message: String
    /// The `amqp:` symbol the peer or this client closed with, as it
    /// appeared on the wire, or the step a handshake timed out in; nil for
    /// none.
    public let condition: String?
    /// The SASL code (`SASLCode`) of a `.sasl` failure; nil otherwise.
    public let reasonCode: Int32?
    /// The raw OS error of an `.io` failure that carried one (Python's
    /// `os_errno`).
    public let osCode: Int32?

    /// The error of the code `code` with the record's SASL reason, text,
    /// condition and OS error.
    init(code: Code, message: String, condition: String? = nil, reason: Int32 = 0, osCode: Int32 = 0) {
        self.code = code
        kind = AMQPError.kind(of: code, condition: condition)
        self.message = message.isEmpty ? code.description : message
        self.condition = condition
        reasonCode = code == .sasl ? reason : nil
        self.osCode = kind == .io && osCode != 0 ? osCode : nil
    }

    /// The failure `status` (negative) with the record this thread holds.
    /// Called right after the failing C call, in the same synchronous
    /// function, so that no other call on this thread replaced the record.
    init(status: Int32) {
        let code = Code(rawValue: -status)
        let message = weida_amqp_last_error_message().map { String(cString: $0) } ?? ""
        let condition = weida_amqp_last_error_condition().map { String(cString: $0) }
        let reason = weida_amqp_last_error_reason()
        let osCode = weida_amqp_last_error_os_code()
        self.init(code: code, message: message, condition: condition, reason: reason, osCode: osCode)
    }

    public var description: String {
        "weida_amqp: \(message)"
    }

    /// The kind of the code `code` with the condition it came with, Python's
    /// `_errors.class_of`: a condition of the specification's table wins
    /// over the code that carried it where that code is a close
    /// (`.connectionClosed`, `.local`), because the condition is the part a
    /// program branches on; a vendor's symbol keeps the code's kind, and a
    /// condition means nothing to a failure that is not a close.
    static func kind(of code: Code, condition: String?) -> Kind {
        if code == .connectionClosed || code == .local, let condition, let known = bySymbol[condition] {
            return known
        }
        return plainKinds[code] ?? .amqpError
    }

    /// `.configuration` with a message of this package: a name outside its
    /// set (Python's `Configuration` of its own checks).
    static func configuration(_ message: String) -> AMQPError {
        AMQPError(code: .configuration, message: message)
    }

    /// `.decode` with a message of this package's codec.
    static func decode(_ why: String) -> AMQPError {
        AMQPError(code: .decode, message: "not one AMQP value: \(why)")
    }
}

/// A send whose message went on the wire and whose wait for the outcome
/// ended (its task was cancelled, `cause`): the outcome stays with the
/// link, and `Link.settled(deliveryID)` waits for it again.
public struct OutcomeError: Error, Sendable, CustomStringConvertible {
    /// The delivery that was sent.
    public let deliveryID: UInt32
    /// What ended the wait, `CancellationError`.
    public let cause: any Error

    public var description: String {
        "weida_amqp: delivery \(deliveryID) was sent, the wait for its outcome ended: \(cause)"
    }
}
