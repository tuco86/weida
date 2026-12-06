import CWeida
import WeidaCore

// The library's bounds (R7), each equal to the Rust constant it names.

/// AMQP's port.
public let port = UInt16(WEIDA_AMQP_PORT)
/// amqps's port.
public let securePort = UInt16(WEIDA_AMQP_SECURE_PORT)
public let defaultMaxFrameSize = UInt32(WEIDA_AMQP_DEFAULT_MAX_FRAME_SIZE)
public let defaultIdleTimeOut = Duration.milliseconds(WEIDA_AMQP_DEFAULT_IDLE_TIME_OUT_MS)
public let defaultChannelMax = UInt16(WEIDA_AMQP_DEFAULT_CHANNEL_MAX)
public let defaultHandshakeTimeout = Duration.milliseconds(WEIDA_AMQP_DEFAULT_HANDSHAKE_TIMEOUT_MS)
public let defaultCloseBudget = Duration.milliseconds(WEIDA_AMQP_DEFAULT_CLOSE_BUDGET_MS)
public let defaultWriteTimeout = Duration.milliseconds(WEIDA_AMQP_DEFAULT_WRITE_TIMEOUT_MS)
public let defaultMaxResolvedAddresses = UInt64(WEIDA_AMQP_DEFAULT_MAX_RESOLVED_ADDRESSES)
/// The longest duration an option takes.
public let maxTimeout = Duration.milliseconds(WEIDA_AMQP_MAX_TIMEOUT_MS)
public let defaultHandleMax = UInt32(WEIDA_AMQP_DEFAULT_HANDLE_MAX)
public let defaultWindow = UInt32(WEIDA_AMQP_DEFAULT_WINDOW)
public let defaultMaxMessageSize = UInt64(WEIDA_AMQP_DEFAULT_MAX_MESSAGE_SIZE)
public let maxQueuedReports = Int(WEIDA_AMQP_MAX_QUEUED_REPORTS)
public let defaultMaxUnsettled = Int(WEIDA_AMQP_DEFAULT_MAX_UNSETTLED)
public let outgoingQueue = Int(WEIDA_AMQP_OUTGOING_QUEUE)
public let minKeepalive = Duration.milliseconds(WEIDA_AMQP_MIN_KEEPALIVE_MS)
public let saslMaxRounds = Int(WEIDA_AMQP_SASL_MAX_ROUNDS)
/// The descriptors of the two termini (Part 3 section 3.5).
public let sourceDescriptor = UInt64(WEIDA_AMQP_SOURCE_DESCRIPTOR)
public let targetDescriptor = UInt64(WEIDA_AMQP_TARGET_DESCRIPTOR)
/// The container id of options that name none: this package's, as the
/// Python package's is "weida-amqp-py".
public let defaultContainerID = "weida-amqp-swift"

/// The SASL outcome codes of Part 5 section 5.3.3.6, the `reasonCode` of a
/// `.sasl` failure.
public enum SASLCode: Int32, Sendable, CaseIterable {
    case ok = 0
    case auth = 1
    case sys = 2
    case sysPerm = 3
    case sysTemp = 4
}

/// An enumeration of names the specification spells (a role, a settle
/// mode, a durability, ...): `rawValue` is the name, `wire` the C ABI's
/// constant, and `named(_:)` refuses a name outside the set with
/// `.configuration` naming the set (Python's refusal, for a name read from
/// configuration).
public protocol AMQPNamed: RawRepresentable<String>, CaseIterable, Sendable {
    /// What a value is, for the refusal ("a role").
    static var what: String { get }
    /// What the refusal says before the names ("the names are: ").
    static var rule: String { get }
    /// The C ABI's constant.
    var wire: Int32 { get }
}

extension AMQPNamed {
    public static var rule: String {
        "the names are: "
    }

    /// The value of `name`, `.configuration` naming the set for another.
    public static func named(_ name: String) throws -> Self {
        guard let value = Self(rawValue: name) else {
            throw refusal("\"\(name)\"")
        }
        return value
    }

    static func refusal(_ shown: String) -> AMQPError {
        AMQPError.configuration("\(shown) is not \(what); \(rule)\(allCases.map(\.rawValue).joined(separator: ", "))")
    }

    /// The value of the C ABI's constant `wire`, nil for another.
    init?(wire: Int32) {
        guard let value = Self.allCases.first(where: { $0.wire == wire }) else {
            return nil
        }
        self = value
    }
}

/// Which end of a link this is (Part 2 section 2.7.3).
public enum Role: String, AMQPNamed {
    case sender
    case receiver

    public static let what = "a role"
    public static let rule = "Part 2 section 2.7.3 names two: "

    public var wire: Int32 {
        switch self {
        case .sender: WEIDA_AMQP_ROLE_SENDER
        case .receiver: WEIDA_AMQP_ROLE_RECEIVER
        }
    }
}

/// A link's snd-settle-mode.
public enum SenderSettleMode: String, AMQPNamed {
    case unsettled
    case settled
    case mixed

    public static let what = "a snd-settle-mode"
    public static let rule = "Part 2 section 2.7.3 names three: "

    public var wire: Int32 {
        switch self {
        case .unsettled: WEIDA_AMQP_SND_SETTLE_MODE_UNSETTLED
        case .settled: WEIDA_AMQP_SND_SETTLE_MODE_SETTLED
        case .mixed: WEIDA_AMQP_SND_SETTLE_MODE_MIXED
        }
    }
}

/// A link's rcv-settle-mode.
public enum ReceiverSettleMode: String, AMQPNamed {
    case first
    case second

    public static let what = "a rcv-settle-mode"
    public static let rule = "Part 2 section 2.7.3 names two: "

    public var wire: Int32 {
        switch self {
        case .first: WEIDA_AMQP_RCV_SETTLE_MODE_FIRST
        case .second: WEIDA_AMQP_RCV_SETTLE_MODE_SECOND
        }
    }
}

/// A terminus's durability (Part 3 section 3.5.5).
public enum Durability: String, AMQPNamed {
    /// No terminus state is retained durably (`none`).
    case notDurable = "none"
    case configuration
    case unsettledState = "unsettled-state"

    public static let what = "a terminus durability"

    public var wire: Int32 {
        switch self {
        case .notDurable: WEIDA_AMQP_DURABILITY_NONE
        case .configuration: WEIDA_AMQP_DURABILITY_CONFIGURATION
        case .unsettledState: WEIDA_AMQP_DURABILITY_UNSETTLED_STATE
        }
    }
}

/// When a terminus's expiry starts (Part 3 section 3.5.6).
public enum ExpiryPolicy: String, AMQPNamed {
    case linkDetach = "link-detach"
    case sessionEnd = "session-end"
    case connectionClose = "connection-close"
    case never

    public static let what = "an expiry policy"

    public var wire: Int32 {
        switch self {
        case .linkDetach: WEIDA_AMQP_EXPIRY_POLICY_LINK_DETACH
        case .sessionEnd: WEIDA_AMQP_EXPIRY_POLICY_SESSION_END
        case .connectionClose: WEIDA_AMQP_EXPIRY_POLICY_CONNECTION_CLOSE
        case .never: WEIDA_AMQP_EXPIRY_POLICY_NEVER
        }
    }
}

/// A source's distribution-mode.
public enum DistributionMode: String, AMQPNamed {
    case move
    case copy

    public static let what = "a distribution mode"

    public var wire: Int32 {
        switch self {
        case .move: WEIDA_AMQP_DISTRIBUTION_MODE_MOVE
        case .copy: WEIDA_AMQP_DISTRIBUTION_MODE_COPY
        }
    }
}

/// How TLS is reached (Part 5 section 5.2): from the first octet (direct,
/// amqps) or after the TLS protocol header in the clear (layered).
public enum TLSMode: String, AMQPNamed {
    case layered
    case direct

    public static let what = "a TLS mode"

    public var wire: Int32 {
        switch self {
        case .layered: WEIDA_AMQP_TLS_MODE_LAYERED
        case .direct: WEIDA_AMQP_TLS_MODE_DIRECT
        }
    }
}

/// One of the four terminal delivery states of Part 3 section 3.4. The one
/// non-terminal state, received, is no outcome: `named("received")` is
/// refused with the reason.
public enum OutcomeKind: String, AMQPNamed {
    case accepted
    case rejected
    case released
    case modified

    public static let what = "a delivery outcome"
    public static let rule = "Part 3 section 3.4 names four: "

    /// The descriptor.
    public var wire: Int32 {
        switch self {
        case .accepted: WEIDA_AMQP_OUTCOME_ACCEPTED
        case .rejected: WEIDA_AMQP_OUTCOME_REJECTED
        case .released: WEIDA_AMQP_OUTCOME_RELEASED
        case .modified: WEIDA_AMQP_OUTCOME_MODIFIED
        }
    }

    /// The outcome of `name`, `.configuration` naming the four for another
    /// and saying why for received.
    public static func named(_ name: String) throws -> OutcomeKind {
        if name == "received" {
            throw AMQPError.configuration(
                "`received` is not an outcome: it is the one non-terminal delivery state and describes how far a "
                    + "partial body got, so settling with it would be settling on a progress report")
        }
        guard let kind = OutcomeKind(rawValue: name) else {
            throw refusal("\"\(name)\"")
        }
        return kind
    }
}

/// Where a connection is.
public enum ConnectionStateKind: String, AMQPNamed {
    case open
    case closing
    case closed
    case failed

    public static let what = "a connection state"

    public var wire: Int32 {
        switch self {
        case .open: WEIDA_AMQP_CONNECTION_STATE_OPEN
        case .closing: WEIDA_AMQP_CONNECTION_STATE_CLOSING
        case .closed: WEIDA_AMQP_CONNECTION_STATE_CLOSED
        case .failed: WEIDA_AMQP_CONNECTION_STATE_FAILED
        }
    }
}

/// Where a session is.
public enum SessionStateKind: String, AMQPNamed {
    case beginning
    case begun
    case ending
    case discarding
    case ended

    public static let what = "a session state"

    public var wire: Int32 {
        switch self {
        case .beginning: WEIDA_AMQP_SESSION_STATE_BEGINNING
        case .begun: WEIDA_AMQP_SESSION_STATE_BEGUN
        case .ending: WEIDA_AMQP_SESSION_STATE_ENDING
        case .discarding: WEIDA_AMQP_SESSION_STATE_DISCARDING
        case .ended: WEIDA_AMQP_SESSION_STATE_ENDED
        }
    }
}

/// Where a link is.
public enum LinkStateKind: String, AMQPNamed {
    case attaching
    case attached
    case detaching
    case detached

    public static let what = "a link state"

    public var wire: Int32 {
        switch self {
        case .attaching: WEIDA_AMQP_LINK_STATE_ATTACHING
        case .attached: WEIDA_AMQP_LINK_STATE_ATTACHED
        case .detaching: WEIDA_AMQP_LINK_STATE_DETACHING
        case .detached: WEIDA_AMQP_LINK_STATE_DETACHED
        }
    }
}

/// Which body sections a message has (Part 3 section 3.2).
public enum BodyKind: String, AMQPNamed {
    case empty
    case data
    case sequence
    case value

    public static let what = "a body kind"

    public var wire: Int32 {
        switch self {
        case .empty: WEIDA_AMQP_BODY_EMPTY
        case .data: WEIDA_AMQP_BODY_DATA
        case .sequence: WEIDA_AMQP_BODY_SEQUENCE
        case .value: WEIDA_AMQP_BODY_VALUE
        }
    }
}
