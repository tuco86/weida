import CWeida
import WeidaCore

/// A failure of libweida_http, with the record the failing call left on its
/// thread (docs/c/README.md R9).
///
/// `kind` is what failed, named as the Python package's exception class for
/// it (docs/libraries/http-py.md §7): a caller branches on it where Python
/// writes `except Reset`, `catch let e as HTTPError where e.kind == .reset`.
/// `code` is the library's status code.
public struct HTTPError: Error, Sendable, Equatable, CustomStringConvertible {
    /// A status code of libweida_http, positive: the 14 variants of the
    /// library's error in declaration order (docs/c/http.md, "Errors"), then
    /// the ABI's own five codes. A struct rather than an enum, as
    /// Foundation's `URLError.Code`, so that a code of a newer library is a
    /// value too.
    public struct Code: RawRepresentable, Hashable, Sendable, CustomStringConvertible {
        public let rawValue: Int32

        public init(rawValue: Int32) {
            self.rawValue = rawValue
        }

        public static let io = Code(rawValue: WEIDA_HTTP_EIO)
        public static let runtime = Code(rawValue: WEIDA_HTTP_ERUNTIME)
        public static let decode = Code(rawValue: WEIDA_HTTP_EDECODE)
        public static let encode = Code(rawValue: WEIDA_HTTP_EENCODE)
        public static let tls = Code(rawValue: WEIDA_HTTP_ETLS)
        public static let timeout = Code(rawValue: WEIDA_HTTP_ETIMEOUT)
        public static let `protocol` = Code(rawValue: WEIDA_HTTP_EPROTOCOL)
        public static let reset = Code(rawValue: WEIDA_HTTP_ERESET)
        public static let goingAway = Code(rawValue: WEIDA_HTTP_EGOING_AWAY)
        public static let connectionClosed = Code(rawValue: WEIDA_HTTP_ECONNECTION_CLOSED)
        public static let tooLarge = Code(rawValue: WEIDA_HTTP_ETOO_LARGE)
        public static let unsupported = Code(rawValue: WEIDA_HTTP_EUNSUPPORTED)
        public static let configuration = Code(rawValue: WEIDA_HTTP_ECONFIGURATION)
        public static let invalidURL = Code(rawValue: WEIDA_HTTP_EINVALID_URL)
        /// The ABI's own codes (R9).
        public static let again = Code(rawValue: WEIDA_HTTP_EAGAIN)
        public static let intr = Code(rawValue: WEIDA_HTTP_EINTR)
        public static let inval = Code(rawValue: WEIDA_HTTP_EINVAL)
        public static let closed = Code(rawValue: WEIDA_HTTP_ECLOSED)
        public static let panic = Code(rawValue: WEIDA_HTTP_EPANIC)

        /// The 19 codes of the library this package was built against.
        public static let allCases: [Code] = [
            .io, .runtime, .decode, .encode, .tls, .timeout, .protocol, .reset, .goingAway, .connectionClosed,
            .tooLarge, .unsupported, .configuration, .invalidURL,
            .again, .intr, .inval, .closed, .panic,
        ]

        /// The code's description (`weida_http_strerror`), "unknown error"
        /// for a code the library does not define.
        public var description: String {
            String(cString: weida_http_strerror(rawValue))
        }
    }

    /// What failed, named as the Python package's exception class for it
    /// (`rawValue`): one kind per variant of the library's error, four for
    /// the ABI's own codes, and `httpError`, the base, for a code this
    /// package does not know.
    public enum Kind: String, Sendable, CaseIterable {
        // The 14 variants, named as Python names them: the variant's name,
        // but DecodeError, EncodeError and ProtocolError with a suffix and
        // ConnectionClosed for the variant Closed (the ABI's Closed is a
        // closed handle).
        case io = "Io"
        case runtime = "Runtime"
        case decodeError = "DecodeError"
        case encodeError = "EncodeError"
        case tls = "Tls"
        case timeout = "Timeout"
        case protocolError = "ProtocolError"
        case reset = "Reset"
        case goingAway = "GoingAway"
        case connectionClosed = "ConnectionClosed"
        case tooLarge = "TooLarge"
        case unsupported = "Unsupported"
        case configuration = "Configuration"
        case invalidURL = "InvalidUrl"
        // The ABI's own codes.
        case invalidArgument = "InvalidArgument"
        case closed = "Closed"
        case panic = "Panic"
        case interrupted = "Interrupted"
        /// The base: a code this package does not know.
        case httpError = "HttpError"
    }

    /// The library's status code.
    public let code: Code
    /// What failed, the Python package's exception class.
    public let kind: Kind
    /// The library's text (Python's `cause`), or the code's description
    /// when the failure has none.
    public let message: String
    /// What the library names beyond its text: the step of a `.timeout`
    /// ("the TCP connect", "the response head"), the feature of an
    /// `.unsupported` ("CONNECT"); nil otherwise.
    public let condition: String?
    /// The raw OS error of an `.io` failure that carried one (Python's
    /// `os_errno`).
    public let osCode: Int32?
    /// The error code of a `.reset`: an HTTP/2 RST_STREAM or an HTTP/3
    /// stream reset code, saturated to `Int32.max` (Python's `reason_code`);
    /// 0 is HTTP/2's NO_ERROR, a code of its own. nil for any other kind.
    public let reasonCode: Int32?
    /// The cap of a `.tooLarge`, in bytes: the `max` the caller named
    /// (Python's `max`). nil for any other kind.
    public let max: Int?

    /// The error of the code `code` with the record's text and the fields
    /// that belong to its kind.
    init(
        code: Code, message: String, condition: String? = nil, osCode: Int32 = 0, reason: Int32 = 0,
        max: Int64 = -1
    ) {
        self.code = code
        kind = HTTPError.kinds[code] ?? .httpError
        self.message = message.isEmpty ? code.description : message
        self.condition = condition
        self.osCode = kind == .io && osCode != 0 ? osCode : nil
        reasonCode = kind == .reset ? reason : nil
        self.max = kind == .tooLarge && max >= 0 ? Int(max) : nil
    }

    /// The failure `status` (negative) with the record this thread holds.
    /// Called right after the failing C call, in the same synchronous
    /// function, so that no other call on this thread replaced the record.
    init(status: Int32) {
        let code = Code(rawValue: -status)
        let message = weida_http_last_error_message().map { String(cString: $0) } ?? ""
        let condition = weida_http_last_error_condition().map { String(cString: $0) }
        let osCode = weida_http_last_error_os_code()
        let reason = weida_http_last_error_reason()
        let max = weida_http_last_error_max()
        self.init(code: code, message: message, condition: condition, osCode: osCode, reason: reason, max: max)
    }

    public var description: String {
        "weida_http: \(message)"
    }

    /// The kind of each code, Python's `_errors._BY_NAME`.
    static let kinds: [Code: Kind] = [
        .io: .io,
        .runtime: .runtime,
        .decode: .decodeError,
        .encode: .encodeError,
        .tls: .tls,
        .timeout: .timeout,
        .protocol: .protocolError,
        .reset: .reset,
        .goingAway: .goingAway,
        .connectionClosed: .connectionClosed,
        .tooLarge: .tooLarge,
        .unsupported: .unsupported,
        .configuration: .configuration,
        .invalidURL: .invalidURL,
        // The ABI's own codes: EAGAIN is the caller's wait giving up, which
        // is what Timeout means to the caller of a blocking call.
        .again: .timeout,
        .intr: .interrupted,
        .inval: .invalidArgument,
        .closed: .closed,
        .panic: .panic,
    ]
}
