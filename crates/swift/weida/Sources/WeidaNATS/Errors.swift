import CWeida
import WeidaCore

/// A failure of libweida_nats, with the record the failing call left on its
/// thread (docs/c/README.md R9).
///
/// `kind` is what failed, named as the Python package's exception class for
/// it (docs/libraries/nats-py.md §5): a caller branches on it where Python
/// writes `except NoResponders`, `catch let e as NATSError where e.kind ==
/// .noResponders`. The two failures request-reply is made of are two kinds:
/// `.noResponders` (nobody was listening, now) and `.requestTimeout` (the
/// window closed, and somebody may well have been). `code` is the library's
/// status code.
public struct NATSError: Error, Sendable, Equatable, CustomStringConvertible {
    /// A status code of libweida_nats, positive: the 25 variants of the
    /// library's error in declaration order (docs/c/nats.md, "Errors"), then
    /// the ABI's own five codes. A struct rather than an enum, so that a
    /// code of a newer library is a value too.
    public struct Code: RawRepresentable, Hashable, Sendable, CustomStringConvertible {
        public let rawValue: Int32

        public init(rawValue: Int32) {
            self.rawValue = rawValue
        }

        public static let io = Code(rawValue: WEIDA_NATS_EIO)
        public static let runtime = Code(rawValue: WEIDA_NATS_ERUNTIME)
        public static let decode = Code(rawValue: WEIDA_NATS_EDECODE)
        public static let encode = Code(rawValue: WEIDA_NATS_EENCODE)
        public static let `protocol` = Code(rawValue: WEIDA_NATS_EPROTOCOL)
        public static let server = Code(rawValue: WEIDA_NATS_ESERVER)
        public static let authenticationRequired = Code(rawValue: WEIDA_NATS_EAUTHENTICATION_REQUIRED)
        public static let nonceMissing = Code(rawValue: WEIDA_NATS_ENONCE_MISSING)
        public static let signature = Code(rawValue: WEIDA_NATS_ESIGNATURE)
        public static let tlsRequired = Code(rawValue: WEIDA_NATS_ETLS_REQUIRED)
        public static let tlsUnsupported = Code(rawValue: WEIDA_NATS_ETLS_UNSUPPORTED)
        public static let tls = Code(rawValue: WEIDA_NATS_ETLS)
        public static let payloadTooLarge = Code(rawValue: WEIDA_NATS_EPAYLOAD_TOO_LARGE)
        public static let controlLineTooLong = Code(rawValue: WEIDA_NATS_ECONTROL_LINE_TOO_LONG)
        public static let headersUnsupported = Code(rawValue: WEIDA_NATS_EHEADERS_UNSUPPORTED)
        public static let noResponders = Code(rawValue: WEIDA_NATS_ENO_RESPONDERS)
        public static let requestTimeout = Code(rawValue: WEIDA_NATS_EREQUEST_TIMEOUT)
        public static let staleConnection = Code(rawValue: WEIDA_NATS_ESTALE_CONNECTION)
        public static let handshakeTimeout = Code(rawValue: WEIDA_NATS_EHANDSHAKE_TIMEOUT)
        public static let writeTimeout = Code(rawValue: WEIDA_NATS_EWRITE_TIMEOUT)
        public static let connectionGone = Code(rawValue: WEIDA_NATS_ECONNECTION_GONE)
        public static let tooManySubscriptions = Code(rawValue: WEIDA_NATS_ETOO_MANY_SUBSCRIPTIONS)
        public static let tooManyPendingRequests = Code(rawValue: WEIDA_NATS_ETOO_MANY_PENDING_REQUESTS)
        public static let invalidSubject = Code(rawValue: WEIDA_NATS_EINVALID_SUBJECT)
        public static let configuration = Code(rawValue: WEIDA_NATS_ECONFIGURATION)
        /// The ABI's own codes (R9).
        public static let again = Code(rawValue: WEIDA_NATS_EAGAIN)
        public static let intr = Code(rawValue: WEIDA_NATS_EINTR)
        public static let inval = Code(rawValue: WEIDA_NATS_EINVAL)
        public static let closed = Code(rawValue: WEIDA_NATS_ECLOSED)
        public static let panic = Code(rawValue: WEIDA_NATS_EPANIC)

        /// The 30 codes of the library this package was built against.
        public static let allCases: [Code] = [
            .io, .runtime, .decode, .encode, .protocol, .server, .authenticationRequired, .nonceMissing,
            .signature, .tlsRequired, .tlsUnsupported, .tls, .payloadTooLarge, .controlLineTooLong,
            .headersUnsupported, .noResponders, .requestTimeout, .staleConnection, .handshakeTimeout,
            .writeTimeout, .connectionGone, .tooManySubscriptions, .tooManyPendingRequests, .invalidSubject,
            .configuration,
            .again, .intr, .inval, .closed, .panic,
        ]

        /// The code's description (`weida_nats_strerror`), "unknown error"
        /// for a code the library does not define.
        public var description: String {
            String(cString: weida_nats_strerror(rawValue))
        }
    }

    /// What failed, named as the Python package's exception class for it
    /// (`rawValue`): one kind per variant of the library's error (the
    /// CamelCase of its constant's name), four for the ABI's own codes, and
    /// `natsError`, the base, for a code this package does not know.
    public enum Kind: String, Sendable, CaseIterable {
        // The 25 variants of weida_nats::Error, in the library's order.
        case io = "Io"
        case runtime = "Runtime"
        case decode = "Decode"
        case encode = "Encode"
        case `protocol` = "Protocol"
        case server = "Server"
        case authenticationRequired = "AuthenticationRequired"
        case nonceMissing = "NonceMissing"
        case signature = "Signature"
        case tlsRequired = "TlsRequired"
        case tlsUnsupported = "TlsUnsupported"
        case tls = "Tls"
        case payloadTooLarge = "PayloadTooLarge"
        case controlLineTooLong = "ControlLineTooLong"
        case headersUnsupported = "HeadersUnsupported"
        case noResponders = "NoResponders"
        case requestTimeout = "RequestTimeout"
        case staleConnection = "StaleConnection"
        case handshakeTimeout = "HandshakeTimeout"
        case writeTimeout = "WriteTimeout"
        case connectionGone = "ConnectionGone"
        case tooManySubscriptions = "TooManySubscriptions"
        case tooManyPendingRequests = "TooManyPendingRequests"
        case invalidSubject = "InvalidSubject"
        case configuration = "Configuration"
        // The ABI's own codes.
        case invalidArgument = "InvalidArgument"
        case closed = "Closed"
        case panic = "Panic"
        case interrupted = "Interrupted"
        /// The base: a code this package does not know.
        case natsError = "NatsError"
    }

    /// The library's status code.
    public let code: Code
    /// What failed, the Python package's exception class.
    public let kind: Kind
    /// The library's text (Python's `cause`), or the code's description
    /// when the failure has none.
    public let message: String
    /// The rule or step that failed, when the library names one: a
    /// subject's broken rule, the server's `-ERR` sentence, the handshake
    /// step that was waiting.
    public let condition: String?
    /// The bound that was exceeded, when there is one: the server's
    /// `max_payload`, the subscription table's size (Python's `max`).
    public let max: Int64?
    /// The raw OS error of an `.io` failure that carried one (Python's
    /// `os_errno`).
    public let osCode: Int32?
    /// For a failed connect, why its signer refused
    /// (`NonceRequest.refuse(cause:)`) or what ended the loop serving it
    /// (`SignerStopped`, `CancellationError`, the failure that ended it):
    /// Python's `__cause__`.
    public internal(set) var cause: (any Error)?

    /// The error of the code `code` with the record's text, condition, bound
    /// (-1 for none) and OS error.
    init(code: Code, message: String, condition: String? = nil, max: Int64 = -1, osCode: Int32 = 0) {
        self.code = code
        kind = NATSError.kinds[code] ?? .natsError
        self.message = message.isEmpty ? code.description : message
        self.condition = condition
        self.max = max < 0 ? nil : max
        self.osCode = kind == .io && osCode != 0 ? osCode : nil
    }

    /// The failure `status` (negative) with the record this thread holds.
    /// Called right after the failing C call, in the same synchronous
    /// function, so that no other call on this thread replaced the record.
    init(status: Int32) {
        let code = Code(rawValue: -status)
        let message = weida_nats_last_error_message().map { String(cString: $0) } ?? ""
        let condition = weida_nats_last_error_condition().map { String(cString: $0) }
        let max = weida_nats_last_error_max()
        let osCode = weida_nats_last_error_os_code()
        self.init(code: code, message: message, condition: condition, max: max, osCode: osCode)
    }

    public var description: String {
        "weida_nats: \(message)"
    }

    /// Equal in everything but `cause`, which is any error.
    public static func == (lhs: NATSError, rhs: NATSError) -> Bool {
        lhs.code == rhs.code && lhs.kind == rhs.kind && lhs.message == rhs.message
            && lhs.condition == rhs.condition && lhs.max == rhs.max && lhs.osCode == rhs.osCode
    }

    /// The kind of each code, Python's `_errors.class_of`: each library code
    /// the class of its name, written with the header's constants (a
    /// constant the library removes fails the build, one it adds the header
    /// test), and the ABI's codes: `EAGAIN` is the caller's own wait giving
    /// up, which is what `RequestTimeout` means to the caller of a receive.
    static let kinds: [Code: Kind] = [
        .io: .io,
        .runtime: .runtime,
        .decode: .decode,
        .encode: .encode,
        .protocol: .protocol,
        .server: .server,
        .authenticationRequired: .authenticationRequired,
        .nonceMissing: .nonceMissing,
        .signature: .signature,
        .tlsRequired: .tlsRequired,
        .tlsUnsupported: .tlsUnsupported,
        .tls: .tls,
        .payloadTooLarge: .payloadTooLarge,
        .controlLineTooLong: .controlLineTooLong,
        .headersUnsupported: .headersUnsupported,
        .noResponders: .noResponders,
        .requestTimeout: .requestTimeout,
        .staleConnection: .staleConnection,
        .handshakeTimeout: .handshakeTimeout,
        .writeTimeout: .writeTimeout,
        .connectionGone: .connectionGone,
        .tooManySubscriptions: .tooManySubscriptions,
        .tooManyPendingRequests: .tooManyPendingRequests,
        .invalidSubject: .invalidSubject,
        .configuration: .configuration,
        .again: .requestTimeout,
        .intr: .interrupted,
        .inval: .invalidArgument,
        .closed: .closed,
        .panic: .panic,
    ]
}

/// A value the package refuses itself as unusable configuration (a negative
/// duration, two credential forms, a user without a password): the class
/// the Python package raises for it, naming what is wrong.
func configuration(_ message: String) -> NATSError {
    NATSError(code: .configuration, message: message)
}

/// The cause of a failed connect whose signer's loop stopped (a `break`, a
/// `return` or a `throw` out of its body) while it held a request it had not
/// answered, or before the library asked.
public typealias SignerStopped = ServingStopped
