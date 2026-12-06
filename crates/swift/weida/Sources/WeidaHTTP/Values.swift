import CWeida
import Foundation
import WeidaCore

// --- methods and statuses -------------------------------------------------------

/// A request method (Python's `Method`; the Objective-C runtime has a
/// `Method` of its own in every file that imports Foundation): a token
/// (RFC 9110 §9.1), case-sensitive. The nine of RFC 9110 are constants, as
/// swift-http-types' `HTTPRequest.Method` has them; any other token is a
/// method too. `CONNECT` is a method a client refuses to send
/// (`.unsupported` naming "CONNECT").
///
/// A literal or `HTTPMethod(rawValue:)` is taken as written, and the request
/// refuses a non-token (`.encodeError`); `try HTTPMethod(token:)` refuses it
/// where it is written, Python's `Method(token)` (a label, since
/// `HTTPMethod("x")` is the literal's initializer, SE-0213).
public struct HTTPMethod: RawRepresentable, Hashable, Sendable, ExpressibleByStringLiteral, CustomStringConvertible {
    public let rawValue: String

    public init(rawValue: String) {
        self.rawValue = rawValue
    }

    public init(stringLiteral value: String) {
        rawValue = value
    }

    /// `token` as a method; `.encodeError` when it is not a token, the
    /// refusal a request with it fails with.
    public init(token: String) throws {
        if token.isEmpty || !token.utf8.allSatisfy(HTTPMethod.tchar) {
            throw HTTPError(code: .encode, message: "the method \(token.debugDescription) is not a token")
        }
        rawValue = token
    }

    public static let get: HTTPMethod = "GET"
    public static let head: HTTPMethod = "HEAD"
    public static let post: HTTPMethod = "POST"
    public static let put: HTTPMethod = "PUT"
    public static let delete: HTTPMethod = "DELETE"
    public static let options: HTTPMethod = "OPTIONS"
    public static let patch: HTTPMethod = "PATCH"
    public static let trace: HTTPMethod = "TRACE"
    public static let connect: HTTPMethod = "CONNECT"

    public var description: String {
        rawValue
    }

    /// Whether `octet` is a tchar of a token (RFC 9110 §5.6.2).
    private static func tchar(_ octet: UInt8) -> Bool {
        switch octet {
        case UInt8(ascii: "0")...UInt8(ascii: "9"), UInt8(ascii: "a")...UInt8(ascii: "z"),
            UInt8(ascii: "A")...UInt8(ascii: "Z"):
            true
        default:
            "!#$%&'*+-.^_`|~".utf8.contains(octet)
        }
    }
}

/// A response status: three digits, 100 to 999, any of them (the library
/// has no reason phrases). The six the library names are constants.
///
/// A literal is taken as written (where swift-http-types'
/// `HTTPResponse.Status` traps on one outside 0 to 999), so that a status
/// the library refuses reaches it and fails the respond (`.protocolError`);
/// `try Status(code:)` refuses one outside 100 to 999 where it is written,
/// Python's `Status(code)` and Rust's `Status::new` (a label, since
/// `Status(404)` is the literal's initializer, SE-0213).
public struct Status: Hashable, Sendable, ExpressibleByIntegerLiteral, CustomStringConvertible {
    /// The three digits.
    public let code: Int

    public init(integerLiteral value: Int) {
        code = value
    }

    /// `code` as a status; `.protocolError` outside 100 to 999, the
    /// library's refusal.
    public init(code: Int) throws {
        guard let wire = UInt16(exactly: code) else {
            throw HTTPError(code: .protocol, message: "the status \(code) is not 100 to 999")
        }
        try check(weida_http_status_is_success(wire))
        self.code = code
    }

    public static let ok = Status(integerLiteral: Int(WEIDA_HTTP_STATUS_OK))
    public static let noContent = Status(integerLiteral: Int(WEIDA_HTTP_STATUS_NO_CONTENT))
    public static let badRequest = Status(integerLiteral: Int(WEIDA_HTTP_STATUS_BAD_REQUEST))
    public static let notFound = Status(integerLiteral: Int(WEIDA_HTTP_STATUS_NOT_FOUND))
    public static let internalServerError = Status(integerLiteral: Int(WEIDA_HTTP_STATUS_INTERNAL_SERVER_ERROR))
    public static let notImplemented = Status(integerLiteral: Int(WEIDA_HTTP_STATUS_NOT_IMPLEMENTED))

    /// Whether the status is 1xx (`weida_http_status_is_informational`);
    /// false outside 100 to 999, which the library refuses to classify.
    public var isInformational: Bool {
        classified(weida_http_status_is_informational)
    }

    /// Whether the status is 2xx (`weida_http_status_is_success`).
    public var isSuccess: Bool {
        classified(weida_http_status_is_success)
    }

    /// Whether the status is 3xx (`weida_http_status_is_redirection`).
    public var isRedirection: Bool {
        classified(weida_http_status_is_redirection)
    }

    public var description: String {
        String(code)
    }

    private func classified(_ classify: (UInt16) -> Int32) -> Bool {
        guard let wire = UInt16(exactly: code) else {
            return false
        }
        return classify(wire) == 1
    }

    /// The status as the ABI's `uint16_t`; `.invalidArgument` for one it
    /// cannot hold.
    func wire() throws -> UInt16 {
        guard let wire = UInt16(exactly: code) else {
            throw Lib.inval("the status \(code) is not 0 to 65535")
        }
        return wire
    }
}

// --- versions, protocols, schemes -----------------------------------------------

/// The HTTP version an exchange used, spelled as Python's `Version` and
/// httpx's `http_version`: "HTTP/1.1", "HTTP/2", "HTTP/3".
public enum Version: Sendable, CaseIterable, CustomStringConvertible {
    /// HTTP/1.1, and HTTP/1.0 from a peer.
    case http11
    case http2
    case http3

    public var description: String {
        switch self {
        case .http11: "HTTP/1.1"
        case .http2: "HTTP/2"
        case .http3: "HTTP/3"
        }
    }

    /// A `WEIDA_HTTP_VERSION_*` constant as a version.
    init(library value: Int32) throws {
        switch value {
        case WEIDA_HTTP_VERSION_HTTP11: self = .http11
        case WEIDA_HTTP_VERSION_HTTP2: self = .http2
        case WEIDA_HTTP_VERSION_HTTP3: self = .http3
        default:
            throw HTTPError(
                code: .runtime, message: "libweida_http reports the version \(value), which WeidaHTTP does not know")
        }
    }
}

/// Which HTTP version a client speaks (Python's `Protocol`; Swift has the
/// Objective-C runtime's `Protocol` in every file that imports Foundation).
public enum HTTPProtocol: Sendable, CaseIterable {
    /// HTTP/2 over TLS where the server agrees by ALPN, HTTP/1.1
    /// otherwise. The default.
    case auto
    /// HTTP/1.1 only.
    case http1
    /// HTTP/2 only, over TLS.
    case http2
    /// HTTP/3 over QUIC.
    case http3

    var library: Int32 {
        switch self {
        case .auto: WEIDA_HTTP_PROTOCOL_AUTO
        case .http1: WEIDA_HTTP_PROTOCOL_HTTP1
        case .http2: WEIDA_HTTP_PROTOCOL_HTTP2
        case .http3: WEIDA_HTTP_PROTOCOL_HTTP3
        }
    }
}

/// What a server asks of a client's certificate.
public enum ClientAuth: Sendable, CaseIterable {
    /// Asks for none. The default.
    case none
    /// Asks for one and verifies it when presented.
    case optional
    /// Requires one and verifies it.
    case required

    var library: Int32 {
        switch self {
        case .none: WEIDA_HTTP_CLIENT_AUTH_NONE
        case .optional: WEIDA_HTTP_CLIENT_AUTH_OPTIONAL
        case .required: WEIDA_HTTP_CLIENT_AUTH_REQUIRED
        }
    }
}

/// A `WEIDA_HTTP_SCHEME_*` constant as text, "http" or "https".
func scheme(_ value: Int32) -> String {
    switch value {
    case WEIDA_HTTP_SCHEME_HTTP: "http"
    case WEIDA_HTTP_SCHEME_HTTPS: "https"
    default: "scheme(\(value))"
    }
}

/// What this side accepts from its peer by default (Rust's
/// `Limits::DEFAULT`): the largest head, 64 KiB.
public let defaultMaxHeadBytes = UInt64(WEIDA_HTTP_DEFAULT_MAX_HEAD_BYTES)
/// The most fields in one section.
public let defaultMaxFields = UInt64(WEIDA_HTTP_DEFAULT_MAX_FIELDS)
/// The longest HTTP/1.1 chunk-size line, 1 KiB.
public let defaultMaxChunkLine = UInt64(WEIDA_HTTP_DEFAULT_MAX_CHUNK_LINE)
/// The largest HTTP/2 frame payload: the protocol's default and minimum.
public let defaultMaxFrameSize = UInt32(WEIDA_HTTP_DEFAULT_MAX_FRAME_SIZE)

// --- fields -----------------------------------------------------------------------

/// One field of an HTTP message: its name, lowercased as the library keeps
/// it, its value's octets, and whether it is sensitive: never indexed by
/// HTTP/2 or HTTP/3 header compression and never printed (swift-http-types'
/// `indexingStrategy` `.disallow`).
public struct Field: Hashable, Sendable, CustomStringConvertible {
    /// The name, lowercased.
    public let name: String
    /// The value's octets, as they go on the wire (Python's `raw()`).
    public let rawValue: Data
    /// Whether the field is a credential: never indexed, printed as
    /// `<redacted>`.
    public let isSensitive: Bool

    /// The value as text: its octets read as ISO-8859-1, as RFC 9110 §5.5
    /// has a field value's characters and the Python package reads them.
    public var value: String {
        String(String.UnicodeScalarView(rawValue.map { UnicodeScalar($0) }))
    }

    public var description: String {
        "\(name): \(isSensitive ? "<redacted>" : value.debugDescription)"
    }
}

/// The fields of an HTTP message, in order, names case-insensitive: the
/// weida-http `Fields`, with the lookups of swift-http-types' `HTTPFields`
/// (a subscript for the first value, `values(_:)` for all of them) but none
/// of its pseudo-fields, since a name may repeat around others and the order
/// is the message's.
///
/// Names are kept lowercased. A value is a `String`, whose characters must
/// be ISO-8859-1 (U+0000 to U+00FF, each one octet; `.invalidArgument`
/// otherwise), or `Data`, the octets themselves. `add` and `set` refuse, at
/// the line that wrote them, what the wire cannot carry: the library judges
/// the name and the value (`.encodeError`). `add(_:_:sensitive: true)` marks
/// a credential.
public struct Fields: Sequence, Equatable, Sendable, CustomStringConvertible {
    private var entries: [Field]

    /// No fields.
    public init() {
        entries = []
    }

    /// The fields of `pairs`, in order: `try Fields(["accept": "*/*",
    /// "x-a": "1", "x-a": "2"])`, a name may repeat.
    public init(_ pairs: KeyValuePairs<String, String>) throws {
        entries = []
        for (name, value) in pairs {
            try add(name, value)
        }
    }

    /// The fields of `pairs`, in order.
    public init(_ pairs: some Sequence<(String, String)>) throws {
        entries = []
        for (name, value) in pairs {
            try add(name, value)
        }
    }

    /// Fields the library received or built, already judged.
    init(received entries: [Field]) {
        self.entries = entries
    }

    /// Adds a field after the others (`Fields::append`); a sensitive one
    /// never indexed by HTTP/2 or HTTP/3 compression and printed
    /// `<redacted>` (`Fields::append_sensitive`).
    public mutating func add(_ name: String, _ value: String, sensitive: Bool = false) throws {
        try add(name, octets(value), sensitive: sensitive)
    }

    /// Adds a field whose value is the octets `value`.
    public mutating func add(_ name: String, _ value: Data, sensitive: Bool = false) throws {
        try judge(name, value)
        entries.append(Field(name: lower(name), rawValue: value, isSensitive: sensitive))
    }

    /// Replaces every field named `name` with one holding `value`, after the
    /// others (`Fields::insert`).
    public mutating func set(_ name: String, _ value: String) throws {
        try set(name, octets(value))
    }

    /// `set` with the octets `value`.
    public mutating func set(_ name: String, _ value: Data) throws {
        try judge(name, value)
        let key = lower(name)
        entries.removeAll { $0.name == key }
        entries.append(Field(name: key, rawValue: value, isSensitive: false))
    }

    /// Removes every field named `name`; whether there was one.
    @discardableResult
    public mutating func remove(_ name: String) -> Bool {
        let key = lower(name)
        let before = entries.count
        entries.removeAll { $0.name == key }
        return entries.count != before
    }

    /// The first value of `name`, nil when there is none (Python's `get`).
    public subscript(_ name: String) -> String? {
        let key = lower(name)
        return entries.first { $0.name == key }?.value
    }

    /// Every value of `name`, in order (Python's `get_all`); empty when there
    /// is none.
    public func values(_ name: String) -> [String] {
        let key = lower(name)
        return entries.filter { $0.name == key }.map(\.value)
    }

    /// Whether a field is named `name`.
    public func contains(_ name: String) -> Bool {
        self[name] != nil
    }

    /// The number of fields.
    public var count: Int {
        entries.count
    }

    public var isEmpty: Bool {
        entries.isEmpty
    }

    /// Every field, in order, with its octets and its sensitive flag
    /// (Python's `raw()`).
    public var fields: [Field] {
        entries
    }

    public func makeIterator() -> IndexingIterator<[Field]> {
        entries.makeIterator()
    }

    /// The same names and values in the same order; the sensitive flags are
    /// not compared.
    public static func == (lhs: Fields, rhs: Fields) -> Bool {
        lhs.entries.count == rhs.entries.count
            && zip(lhs.entries, rhs.entries).allSatisfy { $0.name == $1.name && $0.rawValue == $1.rawValue }
    }

    /// The fields, a sensitive value as `<redacted>`.
    public var description: String {
        "Fields([\(entries.map(\.description).joined(separator: ", "))])"
    }

    /// Runs `body` with the fields as a C list for one call, NULL when there
    /// are none; the list is dropped afterwards.
    func withList<T>(_ body: (OpaquePointer?) throws -> T) throws -> T {
        if entries.isEmpty {
            return try body(nil)
        }
        let list = try newList()
        defer { weida_http_fields_drop(list) }
        for field in entries {
            try append(list, field.name, field.rawValue, sensitive: field.isSensitive)
        }
        return try body(list)
    }

    /// Copies a received field list out and drops it: the fields of a
    /// response, a request or a trailer section.
    init(taking list: OpaquePointer?) {
        defer { weida_http_field_list_drop(list) }
        let n = weida_http_field_list_len(list)
        self.init(
            received: WeidaCore.list(n) { i in
                var length = 0
                let name = weida_http_field_list_name_at(list, i, &length)
                let text = string(name, length) ?? ""
                let value = weida_http_field_list_value_at(list, i, &length)
                return Field(name: text, rawValue: bytes(value, length), isSensitive: false)
            })
    }
}

/// `fields` as a C list for one call (NULL for nil or none).
func withFields<T>(_ fields: Fields?, _ body: (OpaquePointer?) throws -> T) throws -> T {
    guard let fields else {
        return try body(nil)
    }
    return try fields.withList(body)
}

/// The octets of a field value given as text: each character one octet of
/// ISO-8859-1.
private func octets(_ value: String) throws -> Data {
    var data = Data()
    data.reserveCapacity(value.unicodeScalars.count)
    for scalar in value.unicodeScalars {
        guard scalar.value <= 0xFF else {
            throw Lib.inval("a field value holds characters outside ISO-8859-1; pass Data")
        }
        data.append(UInt8(scalar.value))
    }
    return data
}

/// `name` lowercased as the library lowercases a name: ASCII only.
private func lower(_ name: String) -> String {
    String(decoding: name.utf8.map { (65...90).contains($0) ? $0 + 32 : $0 }, as: UTF8.self)
}

/// An empty C list the caller drops.
private func newList() throws -> OpaquePointer {
    var out: OpaquePointer?
    try check(weida_http_fields_new(&out))
    guard let list = out else {
        throw Lib.inval("weida_http made no field list")
    }
    return list
}

/// Appends one field to the C list `list`.
private func append(_ list: OpaquePointer, _ name: String, _ value: Data, sensitive: Bool) throws {
    try Lib.withCString(name, argument: "a field name") { cname in
        try withBytes(value) { data, count in
            if sensitive {
                try check(weida_http_fields_append_sensitive(list, cname, data, count))
            } else {
                try check(weida_http_fields_append(list, cname, data, count))
            }
        }
    }
}

/// Has the library judge a field on a list of its own: `.encodeError` for a
/// name that is not a token or a value the wire cannot carry,
/// `.invalidArgument` for a name with a NUL in it.
private func judge(_ name: String, _ value: Data) throws {
    let list = try newList()
    defer { weida_http_fields_drop(list) }
    try append(list, name, value, sensitive: false)
}

// --- URLs and addresses ------------------------------------------------------------

/// An absolute http or https URL as the library parses it (Python's `Url`,
/// Rust's `Url`): userinfo is refused, a fragment dropped, every octet must
/// be visible ASCII. A request takes the text; this is the library's reading
/// of it.
public struct HTTPURL: Hashable, Sendable, CustomStringConvertible {
    /// "http" or "https".
    public let scheme: String
    /// A name or an IP address (IPv6 without brackets).
    public let host: String
    /// The URL's port, or the scheme's default.
    public let port: Int
    /// The path and query, starting with "/".
    public let pathAndQuery: String
    /// What a request sends as `host` or `:authority`: the host and, when it
    /// is not the scheme's default, the port.
    public let authority: String

    /// `text` parsed as the library parses it (`Url::parse`):
    /// `.invalidURL` naming the input and the rule it broke.
    public init(_ text: String) throws {
        var out: OpaquePointer?
        try Lib.withCString(text, argument: "the URL") { try check(weida_http_url_parse($0, &out)) }
        defer { weida_http_url_drop(out) }
        var length = 0
        scheme = WeidaHTTP.scheme(weida_http_url_scheme(out))
        port = Int(weida_http_url_port(out))
        let host = weida_http_url_host(out, &length)
        self.host = string(host, length) ?? ""
        let path = weida_http_url_path_and_query(out, &length)
        pathAndQuery = string(path, length) ?? ""
        let authority = weida_http_url_authority(out, &length)
        self.authority = string(authority, length) ?? ""
    }

    /// The URL as a request takes it.
    public var description: String {
        "\(scheme)://\(authority)\(pathAndQuery)"
    }
}

/// The address a bind serves on (Python's `Address(host, port)`): an IP
/// address and a port.
public struct Address: Hashable, Sendable, CustomStringConvertible {
    /// The IP address, IPv6 without brackets.
    public let host: String
    public let port: UInt16

    public init(host: String, port: UInt16) {
        self.host = host
        self.port = port
    }

    /// "ip:port", or "[v6]:port": what a bind and a URL take.
    public var description: String {
        host.contains(":") ? "[\(host)]:\(port)" : "\(host):\(port)"
    }

    /// The address a bind reports: the port and the text the library
    /// wrote, which is dropped.
    init(port: UInt16, taking text: OpaquePointer?) {
        let written = takeString(text, data: weida_http_text_data, drop: weida_http_text_drop)
        var host = written
        if let colon = written.lastIndex(of: ":") {
            host = String(written[..<colon])
        }
        if host.hasPrefix("[") && host.hasSuffix("]") {
            host = String(host.dropFirst().dropLast())
        }
        self.init(host: host, port: port)
    }
}
