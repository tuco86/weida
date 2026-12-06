// The values of the client: what a publisher sends, what a subscriber reads,
// what the server said, where a connection is, what the server refused, and
// the subject functions. A value the package reads is copied out of the
// library's handle when it arrives, so holding one pins nothing of the
// connection; a header block the package builds becomes a C builder handle
// for the call that needs it and is dropped after it (the library copies its
// inputs).

import CWeida
import Foundation
import WeidaCore

/// The `NATS/1.0` status of the fast no-responder answer (503), which
/// `Message.status` carries.
public let noResponders = Int(WEIDA_NATS_NO_RESPONDERS_STATUS)
/// The IANA port of the NATS client protocol; TLS upgrades the connection
/// in place on the same port.
public let defaultPort = UInt16(WEIDA_NATS_PORT)
/// What an inbox subject starts with unless `ConnectOptions.inboxPrefix`
/// says otherwise; the library exports no constant for it (cbindgen emits no
/// string constant).
public let inboxPrefix = "_INBOX."

/// The library's defaults (`ConnectionOptions::new`) and bounds, which a
/// `ConnectOptions` property left nil means.
public let defaultPingInterval = Duration.milliseconds(Int64(WEIDA_NATS_DEFAULT_PING_INTERVAL_MS))
public let defaultMaxPingsOut = UInt32(WEIDA_NATS_DEFAULT_MAX_PINGS_OUT)
public let defaultMaxSubscriptions = UInt64(WEIDA_NATS_DEFAULT_MAX_SUBSCRIPTIONS)
public let defaultMaxPendingRequests = UInt64(WEIDA_NATS_DEFAULT_MAX_PENDING_REQUESTS)
public let defaultSubscriptionQueue = UInt64(WEIDA_NATS_DEFAULT_SUBSCRIPTION_QUEUE)
public let defaultMaxQueuedBytes = UInt64(WEIDA_NATS_DEFAULT_MAX_QUEUED_BYTES)
public let defaultOutgoingQueue = UInt64(WEIDA_NATS_DEFAULT_OUTGOING_QUEUE)
public let defaultRefusalQueue = UInt64(WEIDA_NATS_DEFAULT_REFUSAL_QUEUE)
/// The most `ConnectOptions.refusalQueue` may be.
public let maxRefusalQueue = UInt64(WEIDA_NATS_MAX_REFUSAL_QUEUE)
public let defaultHandshakeTimeout = Duration.milliseconds(Int64(WEIDA_NATS_DEFAULT_HANDSHAKE_TIMEOUT_MS))
public let defaultWriteTimeout = Duration.milliseconds(Int64(WEIDA_NATS_DEFAULT_WRITE_TIMEOUT_MS))
public let defaultMaxResolvedAddresses = UInt64(WEIDA_NATS_DEFAULT_MAX_RESOLVED_ADDRESSES)
public let defaultMaxConnectURLs = UInt32(WEIDA_NATS_DEFAULT_MAX_CONNECT_URLS)
public let defaultMaxHeaderEntries = UInt32(WEIDA_NATS_DEFAULT_MAX_HEADER_ENTRIES)
public let defaultMaxInboundPayload = UInt64(WEIDA_NATS_DEFAULT_MAX_INBOUND_PAYLOAD)
public let defaultMaxInfoLine = UInt64(WEIDA_NATS_DEFAULT_MAX_INFO_LINE)
public let defaultMaxInboundControlLine = UInt64(WEIDA_NATS_DEFAULT_MAX_INBOUND_CONTROL_LINE)
public let defaultMaxControlLine = UInt64(WEIDA_NATS_DEFAULT_MAX_CONTROL_LINE)

/// The subject grammar's three characters: the token separator `.`, the
/// single-token wildcard `*` and the trailing-tokens wildcard `>`.
public let subjectSeparator = Character(Unicode.Scalar(UInt8(WEIDA_NATS_SUBJECT_SEPARATOR)))
public let subjectMatchOne = Character(Unicode.Scalar(UInt8(WEIDA_NATS_SUBJECT_MATCH_ONE)))
public let subjectMatchMany = Character(Unicode.Scalar(UInt8(WEIDA_NATS_SUBJECT_MATCH_MANY)))

/// One `name: value` entry of a header block. A block is a list and not a
/// dictionary: a name may repeat with different values, and case is kept
/// between publisher and receiver.
public struct Header: Sendable, Hashable, CustomStringConvertible {
    public var name: String
    public var value: String

    public init(_ name: String, _ value: String) {
        self.name = name
        self.value = value
    }

    public var description: String {
        "\(name): \(value)"
    }
}

/// One delivered message, copied out of the library when it arrived.
///
/// `subject` is the literal subject it was published on, as octets, not the
/// pattern that matched it; `sid` the subscription this copy was delivered
/// to (two subscriptions of one connection that match one publication each
/// get a copy); `replyTo` where the publisher listens for a response, the
/// whole of request-reply's correlation; `payload` exactly as long as the
/// control line declared, possibly empty.
public struct Message: Sendable, Hashable, CustomStringConvertible {
    /// The subject's octets, which need not be UTF-8: a subject is remote
    /// input that a server may deliver in any encoding.
    public let subject: Data
    public let sid: UInt64
    /// The reply subject's octets; nil for none.
    public let replyTo: Data?
    public let payload: Data
    /// The header block in order, duplicates kept; nil when the message
    /// arrived as `MSG` rather than `HMSG`, empty for a block of no entries
    /// (the ordinary shape of a no-responder answer).
    public let headers: [Header]?
    /// The `NATS/1.0` status the block carried; nil for none.
    public let status: Int?
    /// The text after the status; nil for none.
    public let statusDescription: String?
    /// Whether this is the no-responder answer to a request (a status of
    /// `noResponders`).
    public let isNoResponders: Bool

    /// Copies a message handle out and drops it.
    init(taking m: OpaquePointer) throws {
        defer { weida_nats_message_drop(m) }
        var sid: UInt64 = 0
        try check(weida_nats_message_sid(m, &sid))
        self.sid = sid
        var n = 0
        let subject = weida_nats_message_subject(m, &n)
        self.subject = octets(subject, n) ?? Data()
        let replyTo = weida_nats_message_reply_to(m, &n)
        self.replyTo = octets(replyTo, n)
        let payload = weida_nats_message_payload(m, &n)
        self.payload = bytes(payload, n)
        let status = weida_nats_message_status(m)
        self.status = status < 0 ? nil : Int(status)
        isNoResponders = weida_nats_message_is_no_responders(m) == 1
        var block: OpaquePointer?
        let found = weida_nats_message_headers(m, &block)
        try check(found)
        if found == 1, let block {
            defer { weida_nats_header_block_drop(block) }
            headers = list(weida_nats_header_block_len(block)) { i in
                var n = 0
                let name = weida_nats_header_block_name_at(block, i, &n)
                let nameText = string(name, n) ?? ""
                let value = weida_nats_header_block_value_at(block, i, &n)
                return Header(nameText, string(value, n) ?? "")
            }
            let description = weida_nats_header_block_description(block, &n)
            statusDescription = string(description, n)
        } else {
            headers = nil
            statusDescription = nil
        }
    }

    /// The subject as text; nil where it is not UTF-8.
    public var subjectString: String? {
        String(bytes: subject, encoding: .utf8)
    }

    /// The reply subject as text, the subject a responder publishes its
    /// answer to; nil for none, or where it is not UTF-8.
    public var replyToString: String? {
        replyTo.flatMap { String(bytes: $0, encoding: .utf8) }
    }

    /// The value of the first header entry named `name`, nil when there is
    /// none; `ignoringCase` makes the case of ASCII letters not matter
    /// (`weida_nats_header_block_find`, a search of `headers`).
    public func header(_ name: String, ignoringCase: Bool = false) -> String? {
        headers?.first { entry in
            entry.name == name || ignoringCase && entry.name.utf8.count == name.utf8.count
                && zip(entry.name.utf8, name.utf8).allSatisfy { lower($0) == lower($1) }
        }?.value
    }

    public var description: String {
        let shown = subjectString ?? String(decoding: subject, as: UTF8.self)
        let status = status.map { ", status: \($0)" } ?? ""
        return "Message(subject: \"\(shown)\", sid: \(sid), \(payload.count) octets\(status))"
    }
}

/// An ASCII letter in lower case, any other byte as it is.
private func lower(_ byte: UInt8) -> UInt8 {
    (UInt8(ascii: "A")...UInt8(ascii: "Z")).contains(byte) ? byte + 32 : byte
}

/// The octets of a string a handle lends, which need not be UTF-8; nil for
/// NULL.
func octets(_ pointer: UnsafePointer<CChar>?, _ length: Int) -> Data? {
    pointer.map { bytes(UnsafeRawPointer($0).assumingMemoryBound(to: UInt8.self), length) }
}

/// The messages of a scatter-gather, in the order they arrived, copied out
/// and the list dropped.
func takeReplies(_ r: OpaquePointer) throws -> [Message] {
    defer { weida_nats_replies_drop(r) }
    return try list(weida_nats_replies_len(r)) { i in
        var out: OpaquePointer?
        try check(weida_nats_replies_at(r, i, &out))
        guard let message = out else {
            throw Lib.inval("weida_nats returned no reply")
        }
        return try Message(taking: message)
    }
}

/// The server's `INFO` as the connection understands it: a snapshot of the
/// latest one, handshake or asynchronous. A later `INFO` merges into what
/// the connection holds rather than replacing it, so a topology notice that
/// names no `max_payload` does not change one; a snapshot taken before does
/// not move.
public struct RemoteInfo: Sendable, Hashable, CustomStringConvertible {
    /// The strings the server sent; nil for one it did not.
    public let serverID: String?
    public let serverName: String?
    public let version: String?
    public let host: String?
    public let nonce: String?
    /// The protocol level; 1 and above permits echo and asynchronous INFO.
    public let proto: UInt64
    /// The port the server listens on; nil when it sent none.
    public let port: UInt64?
    /// The largest payload the server accepts from this client, the bound
    /// every publish is checked against.
    public let maxPayload: UInt64
    public let headers: Bool
    public let authRequired: Bool
    public let tlsRequired: Bool
    public let tlsAvailable: Bool
    public let tlsVerify: Bool
    public let lameDuck: Bool
    /// The servers a client can connect to, at most
    /// `ConnectOptions.maxConnectURLs` of them: what a reconnect policy
    /// needs, which is the caller's.
    public let connectURLs: [String]

    /// Copies an info handle out and drops it.
    init(taking i: OpaquePointer) {
        defer { weida_nats_info_drop(i) }
        func text(_ get: (OpaquePointer?, UnsafeMutablePointer<Int>?) -> UnsafePointer<CChar>?) -> String? {
            var n = 0
            let pointer = get(i, &n)
            return string(pointer, n)
        }
        serverID = text(weida_nats_info_server_id)
        serverName = text(weida_nats_info_server_name)
        version = text(weida_nats_info_version)
        host = text(weida_nats_info_host)
        nonce = text(weida_nats_info_nonce)
        proto = weida_nats_info_proto(i)
        port = present(UInt64(0)) { weida_nats_info_port(i, $0) }
        maxPayload = weida_nats_info_max_payload(i)
        headers = weida_nats_info_headers(i) == 1
        authRequired = weida_nats_info_auth_required(i) == 1
        tlsRequired = weida_nats_info_tls_required(i) == 1
        tlsAvailable = weida_nats_info_tls_available(i) == 1
        tlsVerify = weida_nats_info_tls_verify(i) == 1
        lameDuck = weida_nats_info_lame_duck(i) == 1
        connectURLs = list(weida_nats_info_connect_url_count(i)) { index in
            var n = 0
            let url = weida_nats_info_connect_url_at(i, index, &n)
            return string(url, n) ?? ""
        }
    }

    public var description: String {
        let lameDuck = lameDuck ? ", lameDuck" : ""
        return "RemoteInfo(server: \"\(serverName ?? "?")\", maxPayload: \(maxPayload), headers: \(headers)\(lameDuck))"
    }
}

/// Where a connection is, a snapshot. Three states and no fourth: NATS has
/// no CLOSE verb, so ending a connection is ending the transport, and a
/// connection that failed keeps the reason as long as it lives.
public struct State: Sendable, Hashable, CustomStringConvertible {
    /// Connected: the handshake finished and the connection is usable.
    /// Closed: the transport was closed on purpose. Failed: the connection
    /// failed, and `why` says why.
    public enum Kind: Int32, Sendable, CaseIterable, CustomStringConvertible {
        case connected = 0
        case closed = 1
        case failed = 2

        /// The Python package's `State.name`.
        public var description: String {
            switch self {
            case .connected: "connected"
            case .closed: "closed"
            case .failed: "failed"
            }
        }
    }

    public let kind: Kind
    /// The reason of a failed connection; nil for the other kinds.
    public let why: String?

    /// Copies a state handle out and drops it.
    init(taking s: OpaquePointer) {
        defer { weida_nats_state_drop(s) }
        kind = Kind(rawValue: weida_nats_state_kind(s)) ?? .failed
        var n = 0
        let why = weida_nats_state_message(s, &n)
        self.why = string(why, n)
    }

    /// The Python package's `State.name`: "connected", "closed" or
    /// "failed".
    public var name: String {
        kind.description
    }

    /// Whether anything further can be sent.
    public var isUsable: Bool {
        kind == .connected
    }

    public var description: String {
        kind == .failed ? "failed: \(why ?? "")" : name
    }
}

/// What a refused operation was refused for.
public enum RefusalKind: Int32, Sendable, CaseIterable, CustomStringConvertible {
    /// The user may not publish to or subscribe to a subject.
    case permissionViolation = 0
    /// The server found a subject malformed.
    case invalidSubject = 1
    /// The server's subscription limit.
    case subscriptionLimit = 2
    /// A sentence this package has no name for (the library's kind is
    /// non-exhaustive).
    case unknown = -1

    /// The kind of the library's value; `.unknown` for one this package does
    /// not know (Python's `RefusalKind._missing_`).
    init(library value: Int32) {
        self = RefusalKind(rawValue: value) ?? .unknown
    }

    /// The Python package's member name.
    public var description: String {
        switch self {
        case .permissionViolation: "PERMISSION_VIOLATION"
        case .invalidSubject: "INVALID_SUBJECT"
        case .subscriptionLimit: "SUBSCRIPTION_LIMIT"
        case .unknown: "UNKNOWN"
        }
    }
}

/// An `-ERR` the server sent and kept the connection open after: a publish
/// or subscription outside the user's permissions, a malformed subject, the
/// subscription limit. The call that caused it returned long ago, which is
/// why this is where an application learns that a publish was not accepted.
public struct Refusal: Sendable, Hashable, CustomStringConvertible {
    public let kind: RefusalKind
    /// The subject the server's sentence names; nil when it names none.
    public let subject: String?
    /// The server's own sentence, without the quotes that delimit it on the
    /// wire.
    public let reason: String

    /// Copies a refusal handle out and drops it.
    init(taking r: OpaquePointer) {
        defer { weida_nats_refusal_drop(r) }
        kind = RefusalKind(library: weida_nats_refusal_kind(r))
        var n = 0
        let subject = weida_nats_refusal_subject(r, &n)
        self.subject = string(subject, n)
        let reason = weida_nats_refusal_reason(r, &n)
        self.reason = string(reason, n) ?? ""
    }

    public var description: String {
        "Refusal(\(kind), subject: \(subject.map { "\"\($0)\"" } ?? "nil"), reason: \"\(reason)\")"
    }
}

/// Whether the subscription `pattern` selects `subject`, by the server's
/// rule: `*` is exactly one token and `>` one or more, last. Neither is
/// validated (`checkSubscribeSubject`, `checkPublishSubject`).
public func matches(_ pattern: String, _ subject: String) throws -> Bool {
    try Lib.withCString(pattern, argument: "the pattern") { p in
        try Lib.withCString(subject, argument: "the subject") { s in
            let status = weida_nats_subject_matches(p, s)
            try check(status)
            return status == 1
        }
    }
}

/// Refuses a subject this client will not publish to with
/// `.invalidSubject`, whose `condition` names the rule it broke: empty, an
/// empty token, whitespace, or a wildcard token (wildcards are for
/// subscriptions).
public func checkPublishSubject(_ subject: String) throws {
    try Lib.withCString(subject, argument: "the subject") { try check(weida_nats_check_publish_subject($0)) }
}

/// Refuses a subscription pattern this client will not send in a SUB with
/// `.invalidSubject`: as a publish subject, wildcards aside, and a `>` that
/// is not the last token.
public func checkSubscribeSubject(_ subject: String) throws {
    try Lib.withCString(subject, argument: "the subject") { try check(weida_nats_check_subscribe_subject($0)) }
}

/// Refuses a queue group name this client will not send in a SUB with
/// `.invalidSubject`: an empty one, or one with whitespace or a control
/// byte.
public func checkQueueGroup(_ group: String) throws {
    try Lib.withCString(group, argument: "the queue group") { try check(weida_nats_check_queue_group($0)) }
}

/// The header block to publish of `headers` (nil none), `status` (nil
/// none) and `statusDescription` (nil none), for `body`, which gets NULL
/// when all three are nil; the block is dropped after it.
func withHeaders<T>(
    _ headers: [Header]?,
    status: Int?,
    statusDescription: String?,
    _ body: (OpaquePointer?) throws -> T
) throws -> T {
    if headers == nil && status == nil && statusDescription == nil {
        return try body(nil)
    }
    var out: OpaquePointer?
    try check(weida_nats_headers_new(&out))
    guard let block = out else {
        throw Lib.inval("weida_nats made no header block")
    }
    defer { weida_nats_headers_drop(block) }
    for header in headers ?? [] {
        try Lib.withCString(header.name, argument: "a header name") { name in
            try Lib.withCString(header.value, argument: "a header value") { value in
                try check(weida_nats_headers_push(block, name, value))
            }
        }
    }
    if let status {
        // Negative is the library's none; above 999 its EINVAL.
        try check(weida_nats_headers_set_status(block, Int64(status)))
    }
    try Lib.withOptionalCString(statusDescription, argument: "the status description") {
        try check(weida_nats_headers_set_description(block, $0))
    }
    return try body(block)
}

/// `duration` in whole milliseconds, rounded to the nearest, for the
/// argument `name`; a negative duration is `.configuration` naming it, the
/// class the Python package raises for it (WeidaCore's `millis`, whose own
/// refusal of a negative one is EINVAL).
func millis(_ duration: Duration, _ name: String) throws -> UInt64 {
    if duration < .zero {
        throw configuration("\(name) must not be negative, not \(duration)")
    }
    return UInt64(try Lib.millis(duration, argument: name))
}
