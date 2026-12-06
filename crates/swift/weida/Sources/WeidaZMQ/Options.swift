// The option table, and setting an option by libzmq's own name: every row of
// the library's table is honoured or refused where it is set, never silently
// ignored. Durations are `Duration`s, `.none` is libzmq's sentinel ("wait
// forever", "no limit", "the OS's"), as the row's binding names it.

import CWeida
import Foundation
import WeidaCore

/// Where libzmq sets an option: `zmq_setsockopt` or `zmq_ctx_set`.
public enum Scope: Int32, Sendable, CustomStringConvertible {
    case socket = 0
    case context = 1

    public var description: String {
        self == .context ? "context" : "socket"
    }
}

/// Which of five reasons a refused option row is refused for.
public enum Refusal: Int32, Sendable, CaseIterable, CustomStringConvertible {
    case noTransport = 0
    case draftOnly = 1
    case zapInstead = 2
    case runtimeInstead = 3
    case absent = 4

    /// The Python package's short tag of the reason.
    public var description: String {
        switch self {
        case .noTransport: "no transport"
        case .draftOnly: "draft only"
        case .zapInstead: "deprecated in favour of ZAP"
        case .runtimeInstead: "replaced by a weida-runtime construct"
        case .absent: "absent"
        }
    }
}

/// One row of libzmq's option table and what this library does with it:
/// honoured under a binding, or refused for one of five reasons.
public struct ZMQOption: Hashable, Sendable, CustomStringConvertible {
    /// libzmq's own name, `ZMQ_SNDHWM` and the like.
    public let name: String
    /// `zmq_setsockopt`'s or `zmq_ctx_set`'s.
    public let scope: Scope
    /// Whether the library implements the option.
    public let honoured: Bool
    /// What an honoured option is bound to here, in the library's words.
    public let binding: String?
    /// Why a refused option is refused.
    public let reason: Refusal?
    /// The whole refusal in words, what setting the option answers.
    public let refusal: String?

    init(index: Int) {
        var n = 0
        let name = weida_zmq_option_name(index, &n)
        self.name = string(name, n) ?? ""
        scope = Scope(rawValue: weida_zmq_option_scope(index)) ?? .socket
        honoured = weida_zmq_option_honoured(index) == 1
        if honoured {
            let binding = weida_zmq_option_binding(index, &n)
            self.binding = string(binding, n)
            reason = nil
            refusal = nil
        } else {
            binding = nil
            reason = Refusal(rawValue: weida_zmq_option_refusal_kind(index))
            let refusal = weida_zmq_option_refusal(index, &n)
            self.refusal = string(refusal, n)
        }
    }

    /// Every row of the table, in the library's order: every
    /// `zmq_setsockopt` and `zmq_ctx_set` option libzmq 4.3.5 accepts.
    public static let all: [ZMQOption] = list(weida_zmq_option_count()) { ZMQOption(index: $0) }

    private static let byName: [String: ZMQOption] = Dictionary(uniqueKeysWithValues: all.map { ($0.name, $0) })

    /// The row of libzmq's name, nil for a name the table does not have,
    /// which includes libzmq's read-only options (they are not set in libzmq
    /// either).
    public static func named(_ name: String) -> ZMQOption? {
        byName[name]
    }

    /// The binding of an honoured row by name, the library's
    /// `optiontable::honoured` (`weida_zmq_option_honoured_binding`): the
    /// refusal of a refused row and a name the table does not have are
    /// `EINVAL` with the library's words.
    public static func honouredBinding(_ name: String) throws -> String {
        var binding: UnsafePointer<CChar>?
        var n = 0
        try Lib.withCString(name, argument: "the option name") { cname in
            try check(weida_zmq_option_honoured_binding(cname, &binding, &n))
        }
        return string(binding, n) ?? ""
    }

    public var description: String {
        honoured ? "ZMQOption(\(name) honoured: \(binding ?? ""))" : "ZMQOption(\(name) refused: \(refusal ?? ""))"
    }

    /// The row of `name` for an option of `scope`, refusing a name the table
    /// does not have, a refused row (with the library's own words) and a row
    /// of the other scope (`ZMQ_LINGER` is the context's here: the close
    /// budget spans a context's shutdown, which is what it bounds).
    static func verdict(_ name: String, _ scope: Scope) throws -> ZMQOption {
        guard let row = byName[name] else {
            throw ZMQError.invalidValue(
                "\(name) is not an option this library records; ZMQOption.all is the whole table, "
                    + "and libzmq's read-only options are not in it because they are not set")
        }
        if !row.honoured {
            // The library's own answer, which names the option and the reason.
            var options: OpaquePointer?
            try check(weida_zmq_socket_options_new(&options))
            defer { weida_zmq_socket_options_drop(options) }
            try Lib.withCString(name, argument: "the option name") { cname in
                try check(weida_zmq_socket_options_set(options, cname, 1))
            }
            throw ZMQError.invalidValue(row.refusal ?? name)
        }
        let home: Scope = row.name == "ZMQ_LINGER" ? .context : row.scope
        if home != scope {
            if home == .context {
                throw ZMQError.invalidValue(
                    "\(name) is a context option here; set it on ContextOptions and pass that to Context(options:)")
            }
            throw ZMQError.invalidValue(
                "\(name) is a socket option; set it on SocketOptions and pass that to the socket's initializer")
        }
        return row
    }
}

/// How a subscribing socket sends its subscriptions upstream
/// (`"subscription_form"`).
public enum SubscriptionForm: Int32, Sendable {
    /// The ZMTP 3.x `SUBSCRIBE` and `CANCEL` commands, the default.
    case commands = 0
    /// ZMTP 2.0's one-frame message, which a 3.0 peer reads.
    case legacyMessage = 1
}

/// The value of an option, in the kind its row takes: a count or libzmq's
/// three-valued switch (an integer literal), a flag (a boolean literal), a
/// duration, octets, text (a string literal; for an octet row its UTF-8, a
/// CURVE key's Z85), a CURVE key, a routing id, a subscription form, or
/// `.none`, libzmq's sentinel for the rows that have one.
public enum OptionValue: Sendable, ExpressibleByIntegerLiteral, ExpressibleByBooleanLiteral,
    ExpressibleByStringLiteral
{
    case none
    case integer(Int64)
    case flag(Bool)
    case duration(Duration)
    case bytes(Data)
    case text(String)
    case curveKey(CurveKey)
    case routingID(RoutingID)
    case subscriptionForm(SubscriptionForm)

    public init(integerLiteral value: Int64) {
        self = .integer(value)
    }

    public init(booleanLiteral value: Bool) {
        self = .flag(value)
    }

    public init(stringLiteral value: String) {
        self = .text(value)
    }
}

/// What a socket is made with, by libzmq's option names and by the names of
/// the library's own ceilings:
///
///     var options = SocketOptions()
///     try options.set("ZMQ_RCVTIMEO", .duration(.milliseconds(250)))
///     try options.set("ZMQ_ROUTING_ID", .routingID(try RoutingID(Data("worker-3".utf8))))
///     let worker = try DealerSocket(context, options: options)
///
/// `set` refuses **where it is called**, with the library's `EINVAL`: an
/// option this library does not implement (with the table's reason), a
/// context option, a name libzmq does not have, a value the row cannot take.
/// The rules between options (a heartbeat timeout without an interval, a
/// keepalive tuning without the keepalive, CURVE keys without a server or a
/// server key) are judged where the socket is made, or by `validate()`.
/// A value: a socket takes a copy, and the same options may make more.
///
/// The rows by kind: counts (`ZMQ_SNDHWM`, `ZMQ_RCVHWM`, `ZMQ_MAXMSGSIZE`,
/// `ZMQ_BACKLOG`) an integer not below 0; durations (`ZMQ_SNDTIMEO`,
/// `ZMQ_RCVTIMEO`, `ZMQ_RECONNECT_IVL`, `ZMQ_RECONNECT_IVL_MAX`,
/// `ZMQ_HANDSHAKE_IVL`, `ZMQ_CONNECT_TIMEOUT`, `ZMQ_HEARTBEAT_*`) a
/// `.duration` not below 0, rounded to whole milliseconds, or `.none`; flags
/// (`ZMQ_IMMEDIATE`, `ZMQ_ROUTER_*`, `ZMQ_PROBE_ROUTER`, `ZMQ_REQ_*`,
/// `ZMQ_XPUB_VERBOSE`, `_VERBOSER`, `_MANUAL`, `ZMQ_PLAIN_SERVER`,
/// `ZMQ_CURVE_SERVER`, `ZMQ_ZAP_ENFORCE_DOMAIN`) a boolean;
/// `ZMQ_TCP_KEEPALIVE` `.none` or -1 (the OS's), `false` or 0, `true` or 1;
/// `ZMQ_TCP_KEEPALIVE_IDLE` and `_INTVL` a `.duration` of whole seconds or
/// `.none`; `ZMQ_TCP_KEEPALIVE_CNT` a count or `.none`; octets
/// (`ZMQ_ROUTING_ID`, `ZMQ_IDENTITY`, `ZMQ_XPUB_WELCOME_MSG`,
/// `ZMQ_CURVE_PUBLICKEY`, `_SECRETKEY`, `_SERVERKEY`) `.bytes`, `.text`,
/// `.curveKey` or `.routingID`; text (`ZMQ_PLAIN_USERNAME`,
/// `ZMQ_PLAIN_PASSWORD`, `ZMQ_ZAP_DOMAIN`) `.text`; `ZMQ_SUBSCRIBE` and
/// `ZMQ_UNSUBSCRIBE` a prefix (`.bytes` or `.text`), applied in order once
/// the socket exists and refused there for a socket type without
/// subscriptions. The library's own ceilings, which libzmq does not have, go
/// by their field's name: `"max_message_frames"`, `"max_subscriptions"`,
/// `"max_subscription_bytes"`, `"max_peers"`, `"max_resolved_addresses"`,
/// `"outgoing_max_bytes"`, `"incoming_max_bytes"` (counts),
/// `"subscription_form"` (`.subscriptionForm`) and
/// `"router_bind_identity_to_user"` (a flag).
public struct SocketOptions: Sendable {
    /// One option as the C builder takes it.
    enum Setting: Sendable {
        case number(name: String, value: Int64)
        case bytes(name: String, value: Data)
        case count(field: String, value: UInt64)
        case form(SubscriptionForm)
        case bindIdentityToUser(Bool)

        func apply(to o: OpaquePointer?) throws {
            switch self {
            case .number(let name, let value):
                try Lib.withCString(name, argument: "the option name") { cname in
                    try check(weida_zmq_socket_options_set(o, cname, value))
                }
            case .bytes(let name, let value):
                try Lib.withCString(name, argument: "the option name") { cname in
                    try withBytes(value) { data, n in try check(weida_zmq_socket_options_set_bytes(o, cname, data, n)) }
                }
            case .count(let field, let value):
                let setter = SocketOptions.libraryCounts[field]!
                try check(setter(o, value))
            case .form(let form):
                try check(weida_zmq_socket_options_set_subscription_form(o, form.rawValue))
            case .bindIdentityToUser(let on):
                try check(weida_zmq_socket_options_set_router_bind_identity_to_user(o, on ? 1 : 0))
            }
        }
    }

    private var settings: [Setting] = []
    /// `ZMQ_SUBSCRIBE` (true) and `ZMQ_UNSUBSCRIBE` (false), in the order
    /// they were set: applied once the socket exists.
    public private(set) var subscriptions: [(prefix: Data, subscribe: Bool)] = []

    public init() {}

    /// Sets one option by libzmq's name (or one of the library's own
    /// ceilings by its field's name), refusing here what the library would
    /// not honour.
    public mutating func set(_ name: String, _ value: OptionValue) throws {
        if let setting = try SocketOptions.ownField(name, value) {
            try SocketOptions.trial(setting)
            settings.append(setting)
            return
        }
        let row = try ZMQOption.verdict(name, .socket)
        if row.name == "ZMQ_SUBSCRIBE" || row.name == "ZMQ_UNSUBSCRIBE" {
            subscriptions.append((try SocketOptions.octets(row.name, value), row.name == "ZMQ_SUBSCRIBE"))
            return
        }
        let setting: Setting
        if SocketOptions.octetRows.contains(row.name) {
            setting = .bytes(name: row.name, value: try SocketOptions.octets(row.name, value))
        } else if SocketOptions.textRows.contains(row.name) {
            guard case .text(let text) = value else {
                throw ZMQError.invalidValue("\(row.name) takes .text, not \(value)")
            }
            setting = .bytes(name: row.name, value: Data(text.utf8))
        } else {
            setting = .number(name: row.name, value: try SocketOptions.number(row.name, value))
        }
        try SocketOptions.trial(setting)
        settings.append(setting)
    }

    /// Builds the options as making a socket does and runs the library's
    /// validation of them (`weida_zmq_socket_options_validate`), so a refusal
    /// is known before any socket exists; what depends on the socket type is
    /// judged where the socket is made.
    public func validate() throws {
        let built = try build()
        defer { weida_zmq_socket_options_drop(built) }
        try check(weida_zmq_socket_options_validate(built))
    }

    /// A new C builder of these options; the caller drops it.
    func build() throws -> OpaquePointer {
        var out: OpaquePointer?
        try check(weida_zmq_socket_options_new(&out))
        do {
            for setting in settings {
                try setting.apply(to: out)
            }
        } catch {
            weida_zmq_socket_options_drop(out)
            throw error
        }
        return out!
    }

    /// Applies `setting` to a builder of its own, so a refusal is the
    /// library's own, at the `set` that made it.
    private static func trial(_ setting: Setting) throws {
        var out: OpaquePointer?
        try check(weida_zmq_socket_options_new(&out))
        defer { weida_zmq_socket_options_drop(out) }
        try setting.apply(to: out)
    }

    /// The library's own ceilings, by their field's name.
    private static let libraryCounts: [String: @Sendable (OpaquePointer?, UInt64) -> Int32] = [
        "max_message_frames": weida_zmq_socket_options_set_max_message_frames,
        "max_subscriptions": weida_zmq_socket_options_set_max_subscriptions,
        "max_subscription_bytes": weida_zmq_socket_options_set_max_subscription_bytes,
        "max_peers": weida_zmq_socket_options_set_max_peers,
        "max_resolved_addresses": weida_zmq_socket_options_set_max_resolved_addresses,
        "outgoing_max_bytes": weida_zmq_socket_options_set_outgoing_max_bytes,
        "incoming_max_bytes": weida_zmq_socket_options_set_incoming_max_bytes,
    ]

    private static func ownField(_ name: String, _ value: OptionValue) throws -> Setting? {
        if libraryCounts[name] != nil {
            return .count(field: name, value: UInt64(try count(name, value)))
        }
        switch name {
        case "subscription_form":
            guard case .subscriptionForm(let form) = value else {
                throw ZMQError.invalidValue("\(name) takes .subscriptionForm, not \(value)")
            }
            return .form(form)
        case "router_bind_identity_to_user":
            guard case .flag(let on) = value else {
                throw ZMQError.invalidValue("\(name) takes true or false, not \(value)")
            }
            return .bindIdentityToUser(on)
        default:
            return nil
        }
    }

    private static let countRows: Set = ["ZMQ_SNDHWM", "ZMQ_RCVHWM", "ZMQ_MAXMSGSIZE", "ZMQ_BACKLOG"]
    /// Durations whose sentinel ("none") is -1.
    private static let durationNegRows: Set = ["ZMQ_SNDTIMEO", "ZMQ_RCVTIMEO", "ZMQ_RECONNECT_IVL"]
    /// Durations whose sentinel is 0.
    private static let durationZeroRows: Set = [
        "ZMQ_RECONNECT_IVL_MAX", "ZMQ_HANDSHAKE_IVL", "ZMQ_CONNECT_TIMEOUT", "ZMQ_HEARTBEAT_IVL",
        "ZMQ_HEARTBEAT_TIMEOUT", "ZMQ_HEARTBEAT_TTL",
    ]
    private static let flagRows: Set = [
        "ZMQ_IMMEDIATE", "ZMQ_ROUTER_MANDATORY", "ZMQ_ROUTER_HANDOVER", "ZMQ_PROBE_ROUTER", "ZMQ_REQ_CORRELATE",
        "ZMQ_REQ_RELAXED", "ZMQ_XPUB_VERBOSE", "ZMQ_XPUB_VERBOSER", "ZMQ_XPUB_MANUAL", "ZMQ_PLAIN_SERVER",
        "ZMQ_CURVE_SERVER", "ZMQ_ZAP_ENFORCE_DOMAIN",
    ]
    private static let octetRows: Set = [
        "ZMQ_ROUTING_ID", "ZMQ_IDENTITY", "ZMQ_XPUB_WELCOME_MSG", "ZMQ_CURVE_PUBLICKEY", "ZMQ_CURVE_SECRETKEY",
        "ZMQ_CURVE_SERVERKEY",
    ]
    private static let textRows: Set = ["ZMQ_PLAIN_USERNAME", "ZMQ_PLAIN_PASSWORD", "ZMQ_ZAP_DOMAIN"]

    /// The value of a number row in libzmq's unit.
    private static func number(_ name: String, _ value: OptionValue) throws -> Int64 {
        if countRows.contains(name) {
            return try count(name, value)
        }
        if durationNegRows.contains(name) {
            return try duration(name, value, none: -1)
        }
        if durationZeroRows.contains(name) {
            return try duration(name, value, none: 0)
        }
        if flagRows.contains(name) {
            guard case .flag(let on) = value else {
                throw ZMQError.invalidValue("\(name) takes true or false, not \(value)")
            }
            return on ? 1 : 0
        }
        switch name {
        case "ZMQ_TCP_KEEPALIVE":
            switch value {
            case .none: return -1
            case .flag(let on): return on ? 1 : 0
            case .integer(let n) where (-1...1).contains(n): return n
            default: throw ZMQError.invalidValue("\(name) takes .none or -1, false or 0, true or 1, not \(value)")
            }
        case "ZMQ_TCP_KEEPALIVE_IDLE", "ZMQ_TCP_KEEPALIVE_INTVL":
            switch value {
            case .none:
                return -1
            case .duration(let d) where d >= .zero && d.components.attoseconds == 0:
                return d.components.seconds
            default:
                throw ZMQError.invalidValue("\(name) takes whole seconds as a .duration, or .none, not \(value)")
            }
        case "ZMQ_TCP_KEEPALIVE_CNT":
            if case .none = value {
                return -1
            }
            return try count(name, value)
        default:
            throw ZMQError.invalidValue(
                "\(name) is honoured by this library but not through SocketOptions.set; "
                    + "ZMQOption.named(\"\(name)\")?.binding names where it lives")
        }
    }

    /// A count: an integer not below 0.
    static func count(_ name: String, _ value: OptionValue) throws -> Int64 {
        guard case .integer(let n) = value, n >= 0 else {
            throw ZMQError.invalidValue("\(name) takes a non-negative whole number, not \(value)")
        }
        return n
    }

    /// A duration in whole milliseconds, `.none` the row's sentinel.
    private static func duration(_ name: String, _ value: OptionValue, none: Int64) throws -> Int64 {
        switch value {
        case .none:
            return none
        case .duration(let d):
            return try milliseconds(name, d)
        default:
            throw ZMQError.invalidValue("\(name) takes a .duration not below zero, or .none, not \(value)")
        }
    }

    /// The octets of an octet row's value.
    private static func octets(_ name: String, _ value: OptionValue) throws -> Data {
        switch value {
        case .bytes(let data): return data
        case .text(let text): return Data(text.utf8)
        case .curveKey(let key): return key.bytes
        case .routingID(let id): return id.bytes
        default: throw ZMQError.invalidValue("\(name) takes octets (.bytes, .text, .curveKey or .routingID), not \(value)")
        }
    }
}

/// `duration` in whole milliseconds, rounded to the nearest; a negative one
/// is the library's `EINVAL` naming `name`, as the option rows refuse it.
func milliseconds(_ name: String, _ duration: Duration) throws -> Int64 {
    guard duration >= .zero else {
        throw ZMQError.invalidValue("\(name) takes a duration not below zero, not \(duration)")
    }
    return try Lib.millis(duration, argument: name)
}

/// What a context is made with, by libzmq's option names: `ZMQ_MAX_SOCKETS`,
/// a context option in libzmq too, and `ZMQ_LINGER`, which libzmq puts on
/// the socket and this library implements as the context's **finite**
/// close budget (`.none`, libzmq's "wait forever", is refused). Every other
/// name is refused where it is set, with the table's words for a refused row
/// and the place it goes for a socket option.
public struct ContextOptions: Sendable {
    /// `ZMQ_MAX_SOCKETS`, nil for the default.
    public private(set) var maxSockets: Int?
    /// `ZMQ_LINGER`, the close budget, nil for the default.
    public private(set) var closeBudget: Duration?

    public init() {}

    /// Sets one option by libzmq's name, refusing here rather than later.
    public mutating func set(_ name: String, _ value: OptionValue) throws {
        let row = try ZMQOption.verdict(name, .context)
        switch row.name {
        case "ZMQ_MAX_SOCKETS":
            maxSockets = Int(try SocketOptions.count(name, value))
        case "ZMQ_LINGER":
            switch value {
            case .none:
                throw ZMQError.invalidValue(
                    "ZMQ_LINGER is finite here: libzmq's -1 (wait forever) is the default this library "
                        + "deliberately changed, so .none is not a value it takes")
            case .duration(let d):
                _ = try milliseconds(name, d)
                closeBudget = d
            default:
                throw ZMQError.invalidValue("ZMQ_LINGER takes a finite .duration not below zero, not \(value)")
            }
        default:
            throw ZMQError.invalidValue(
                "\(name) is honoured by this library but not through ContextOptions.set; "
                    + "ZMQOption.named(\"\(name)\")?.binding names where it lives")
        }
    }
}
