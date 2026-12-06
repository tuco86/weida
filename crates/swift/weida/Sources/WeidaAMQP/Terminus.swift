import CWeida
import Foundation
import WeidaCore

/// The source terminus of a link: where messages come from (Part 3 section
/// 3.5.3). A sender names a target and a receiver a source; either end may
/// give the other's too. Every nil field leaves the library's default; read
/// back from a peer's attach (or a validated attach), every field has the
/// value in force.
public struct Source: Sendable, Hashable, CustomStringConvertible {
    /// The node's address; with `dynamic` the peer creates one and reports
    /// its address (`Negotiated.sourceAddress`).
    public var address: String?
    public var durable: Durability?
    public var expiryPolicy: ExpiryPolicy?
    /// How long the terminus outlives its expiry policy, in whole seconds
    /// (rounded to the nearest).
    public var timeout: Duration?
    public var dynamic: Bool
    public var dynamicNodeProperties: AMQPMap?
    public var distributionMode: DistributionMode?
    /// A map of filters (its string keys are symbols), for instance a
    /// described selector; the library validates and carries it and
    /// interprets none of it.
    public var filter: AMQPMap?
    /// One value (a described outcome), nil for none.
    public var defaultOutcome: AMQPValue?
    /// The outcome symbols the source supports.
    public var outcomes: [String]
    public var capabilities: [String]

    public init(
        _ address: String? = nil,
        durable: Durability? = nil,
        expiryPolicy: ExpiryPolicy? = nil,
        timeout: Duration? = nil,
        dynamic: Bool = false,
        dynamicNodeProperties: AMQPMap? = nil,
        distributionMode: DistributionMode? = nil,
        filter: AMQPMap? = nil,
        defaultOutcome: AMQPValue? = nil,
        outcomes: [String] = [],
        capabilities: [String] = []
    ) {
        self.address = address
        self.durable = durable
        self.expiryPolicy = expiryPolicy
        self.timeout = timeout
        self.dynamic = dynamic
        self.dynamicNodeProperties = dynamicNodeProperties
        self.distributionMode = distributionMode
        self.filter = filter
        self.defaultOutcome = defaultOutcome
        self.outcomes = outcomes
        self.capabilities = capabilities
    }

    public var description: String {
        "Source(address: \(address.map { "\"\($0)\"" } ?? "nil"), dynamic: \(dynamic))"
    }

    /// The source as the described list a peer's attach carries
    /// (`Source::to_value`).
    public func encoded() throws -> Data {
        try withBuilt { s in
            var out: OpaquePointer?
            try check(weida_amqp_source_encode(s, &out))
            return takeBytes(out, data: weida_amqp_bytes_data, drop: weida_amqp_bytes_drop)
        }
    }

    /// The source an encoded one holds (`Source::from_value`).
    public static func decode(_ octets: Data) throws -> Source {
        var out: OpaquePointer?
        try withBytes(octets) { try check(weida_amqp_source_decode($0, $1, &out)) }
        return try Source(taking: made(out, "source"))
    }

    /// Runs `body` with the source as a C handle, dropped after it.
    func withBuilt<T>(_ body: (OpaquePointer) throws -> T) throws -> T {
        var out: OpaquePointer?
        try check(weida_amqp_source_new(&out))
        let s = try made(out, "source")
        defer { weida_amqp_source_drop(s) }
        try configure(s)
        return try body(s)
    }

    private func configure(_ s: OpaquePointer) throws {
        if let address {
            try Lib.withCString(address, argument: "the source address") { try check(weida_amqp_source_set_address(s, $0)) }
        }
        if let durable {
            try check(weida_amqp_source_set_durable(s, durable.wire))
        }
        if let expiryPolicy {
            try check(weida_amqp_source_set_expiry_policy(s, expiryPolicy.wire))
        }
        if let timeout {
            try check(weida_amqp_source_set_timeout(s, try seconds(timeout)))
        }
        if dynamic {
            try check(weida_amqp_source_set_dynamic(s, 1))
        }
        if let dynamicNodeProperties {
            let octets = try encodedArgument("the source's dynamic node properties", .map(dynamicNodeProperties), symbolKeys: true)
            try withBytes(octets) { try check(weida_amqp_source_set_dynamic_node_properties(s, $0, $1)) }
        }
        if let distributionMode {
            try check(weida_amqp_source_set_distribution_mode(s, distributionMode.wire))
        }
        if let filter {
            let octets = try encodedArgument("the source's filter", .map(filter), symbolKeys: true)
            try withBytes(octets) { try check(weida_amqp_source_set_filter(s, $0, $1)) }
        }
        if let defaultOutcome {
            let octets = try encodedArgument("the source's default outcome", defaultOutcome, symbolKeys: false)
            try withBytes(octets) { try check(weida_amqp_source_set_default_outcome(s, $0, $1)) }
        }
        try addAll(outcomes, argument: "an outcome") { weida_amqp_source_add_outcome(s, $0) }
        try addAll(capabilities, argument: "a capability") { weida_amqp_source_add_capability(s, $0) }
    }

    /// Copies a source handle out and drops it.
    init(taking s: OpaquePointer) throws {
        defer { weida_amqp_source_drop(s) }
        var n = 0
        let address = weida_amqp_source_address(s, &n)
        self.address = string(address, n)
        durable = Durability(wire: weida_amqp_source_durable(s))
        expiryPolicy = ExpiryPolicy(wire: weida_amqp_source_expiry_policy(s))
        timeout = .seconds(weida_amqp_source_timeout(s))
        dynamic = weida_amqp_source_dynamic(s) == 1
        distributionMode = DistributionMode(wire: weida_amqp_source_distribution_mode(s))
        outcomes = strings(weida_amqp_source_outcome_count(s)) { weida_amqp_source_outcome_at(s, $0, $1) }
        capabilities = strings(weida_amqp_source_capability_count(s)) { weida_amqp_source_capability_at(s, $0, $1) }
        let properties = weida_amqp_source_dynamic_node_properties(s, &n)
        dynamicNodeProperties = try decodedMap(optionalBytes(properties, n))
        let filter = weida_amqp_source_filter(s, &n)
        self.filter = try decodedMap(optionalBytes(filter, n))
        let outcome = weida_amqp_source_default_outcome(s, &n)
        defaultOutcome = try decoded(optionalBytes(outcome, n))
    }
}

/// The target terminus of a link: where messages go (Part 3 section
/// 3.5.4). A target with no address is the anonymous terminus: every
/// message then carries its `to`.
public struct Target: Sendable, Hashable, CustomStringConvertible {
    public var address: String?
    public var durable: Durability?
    public var expiryPolicy: ExpiryPolicy?
    /// Whole seconds, rounded to the nearest.
    public var timeout: Duration?
    public var dynamic: Bool
    public var dynamicNodeProperties: AMQPMap?
    public var capabilities: [String]

    public init(
        _ address: String? = nil,
        durable: Durability? = nil,
        expiryPolicy: ExpiryPolicy? = nil,
        timeout: Duration? = nil,
        dynamic: Bool = false,
        dynamicNodeProperties: AMQPMap? = nil,
        capabilities: [String] = []
    ) {
        self.address = address
        self.durable = durable
        self.expiryPolicy = expiryPolicy
        self.timeout = timeout
        self.dynamic = dynamic
        self.dynamicNodeProperties = dynamicNodeProperties
        self.capabilities = capabilities
    }

    public var description: String {
        "Target(address: \(address.map { "\"\($0)\"" } ?? "nil"), dynamic: \(dynamic))"
    }

    /// The target as the described list a peer's attach carries
    /// (`Target::to_value`).
    public func encoded() throws -> Data {
        try withBuilt { t in
            var out: OpaquePointer?
            try check(weida_amqp_target_encode(t, &out))
            return takeBytes(out, data: weida_amqp_bytes_data, drop: weida_amqp_bytes_drop)
        }
    }

    /// The target an encoded one holds (`Target::from_value`).
    public static func decode(_ octets: Data) throws -> Target {
        var out: OpaquePointer?
        try withBytes(octets) { try check(weida_amqp_target_decode($0, $1, &out)) }
        return try Target(taking: made(out, "target"))
    }

    /// Runs `body` with the target as a C handle, dropped after it.
    func withBuilt<T>(_ body: (OpaquePointer) throws -> T) throws -> T {
        var out: OpaquePointer?
        try check(weida_amqp_target_new(&out))
        let t = try made(out, "target")
        defer { weida_amqp_target_drop(t) }
        if let address {
            try Lib.withCString(address, argument: "the target address") { try check(weida_amqp_target_set_address(t, $0)) }
        }
        if let durable {
            try check(weida_amqp_target_set_durable(t, durable.wire))
        }
        if let expiryPolicy {
            try check(weida_amqp_target_set_expiry_policy(t, expiryPolicy.wire))
        }
        if let timeout {
            try check(weida_amqp_target_set_timeout(t, try seconds(timeout)))
        }
        if dynamic {
            try check(weida_amqp_target_set_dynamic(t, 1))
        }
        if let dynamicNodeProperties {
            let octets = try encodedArgument("the target's dynamic node properties", .map(dynamicNodeProperties), symbolKeys: true)
            try withBytes(octets) { try check(weida_amqp_target_set_dynamic_node_properties(t, $0, $1)) }
        }
        try addAll(capabilities, argument: "a capability") { weida_amqp_target_add_capability(t, $0) }
        return try body(t)
    }

    /// Copies a target handle out and drops it.
    init(taking t: OpaquePointer) throws {
        defer { weida_amqp_target_drop(t) }
        var n = 0
        let address = weida_amqp_target_address(t, &n)
        self.address = string(address, n)
        durable = Durability(wire: weida_amqp_target_durable(t))
        expiryPolicy = ExpiryPolicy(wire: weida_amqp_target_expiry_policy(t))
        timeout = .seconds(weida_amqp_target_timeout(t))
        dynamic = weida_amqp_target_dynamic(t) == 1
        capabilities = strings(weida_amqp_target_capability_count(t)) { weida_amqp_target_capability_at(t, $0, $1) }
        let properties = weida_amqp_target_dynamic_node_properties(t, &n)
        dynamicNodeProperties = try decodedMap(optionalBytes(properties, n))
    }
}

/// A terminus timeout in whole seconds, rounded to the nearest; a negative
/// one or one beyond a `UInt32` of seconds is `.invalidArgument`.
func seconds(_ timeout: Duration) throws -> UInt32 {
    let ms = try Lib.millis(timeout, argument: "a terminus timeout")
    let (whole, rest) = ms.quotientAndRemainder(dividingBy: 1000)
    let rounded = whole + (rest >= 500 ? 1 : 0)
    guard rounded <= Int64(UInt32.max) else {
        throw Lib.inval("a terminus timeout is at most \(UInt32.max) seconds")
    }
    return UInt32(rounded)
}
