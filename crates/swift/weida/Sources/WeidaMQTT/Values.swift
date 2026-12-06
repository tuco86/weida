// The values of the client: what a publisher sets, what a subscriber reads,
// what the server declared, the subscriptions and the topic functions. A
// value the package builds becomes a C builder handle for the call that
// needs it and is dropped after it (the library copies its inputs); a value
// the package reads is copied out of the library's handle when it arrives,
// so holding one pins nothing of the connection.

import CWeida
import Foundation
import WeidaCore

/// The DISCONNECT code that discards the Will ([MQTT-3.14.4-3]).
public let normalDisconnection = UInt8(WEIDA_MQTT_DISCONNECT_NORMAL_DISCONNECTION)
/// The DISCONNECT code that asks the server to publish the Will anyway.
public let disconnectWithWillMessage = UInt8(WEIDA_MQTT_DISCONNECT_DISCONNECT_WITH_WILL_MESSAGE)
/// The Receive Maximum a CONNECT or CONNACK without one means.
public let defaultReceiveMaximum = UInt16(WEIDA_MQTT_DEFAULT_RECEIVE_MAXIMUM)
/// The Topic Alias Maximum a CONNECT or CONNACK without one means.
public let defaultTopicAliasMaximum = UInt16(WEIDA_MQTT_DEFAULT_TOPIC_ALIAS_MAXIMUM)
/// The longest topic, in bytes.
public let maxTopicBytes = Int(WEIDA_MQTT_MAX_TOPIC_BYTES)
/// The largest packet the encoding expresses.
public let maxPacketSize = UInt32(WEIDA_MQTT_MAX_PACKET_SIZE)
/// The longest Keep Alive (65,535 s).
public let maxKeepAlive = Duration.milliseconds(Int64(WEIDA_MQTT_MAX_KEEP_ALIVE_MS))
/// The longest interval MQTT expresses (2^32 - 1 s).
public let maxInterval = Duration.milliseconds(Int64(WEIDA_MQTT_MAX_INTERVAL_MS))
/// The longest timeout the library takes.
public let maxTimeout = Duration.milliseconds(Int64(WEIDA_MQTT_MAX_TIMEOUT_MS))
/// What starts a Shared Subscription's filter, `$share/{ShareName}/{filter}`;
/// the library exports no constant for it.
public let sharePrefix = "$share/"

/// An MQTT quality of service.
public enum QoS: Int32, Sendable, CaseIterable {
    case atMostOnce = 0
    case atLeastOnce = 1
    case exactlyOnce = 2

    /// The QoS a library getter answers, at most once for a value it does
    /// not define.
    init(library value: Int32) {
        self = QoS(rawValue: value) ?? .atMostOnce
    }
}

/// A subscription's Retain Handling option (3.8.3.1). There is no case 3:
/// "it is a Protocol Error to send a Retain Handling of 3".
public enum RetainHandling: Int32, Sendable, CaseIterable {
    case sendAtSubscribe = 0
    case sendIfNew = 1
    case doNotSend = 2
}

/// One User Property pair. They are a list and not a dictionary: the same
/// name may appear more than once and the order is kept ([MQTT-3.3.2-17]).
public struct UserProperty: Sendable, Hashable {
    public var name: String
    public var value: String

    public init(_ name: String, _ value: String) {
        self.name = name
        self.value = value
    }
}

/// One Application Message to publish. Every argument but the topic has the
/// protocol's default.
public struct Message: Sendable, Hashable, CustomStringConvertible {
    /// A Topic Name, never a filter: a wildcard is refused when the message
    /// is published ([MQTT-3.3.2-2]).
    public var topic: String
    /// Opaque bytes; the Payload Format Indicator is a hint, not an
    /// encoding the protocol applies.
    public var payload: Data
    public var qos: QoS
    /// Asks the server to store the message as the topic's retained one.
    public var retain: Bool
    public var contentType: String?
    public var responseTopic: String?
    /// nil for none; an empty value is sent as an empty value.
    public var correlationData: Data?
    /// The Message Expiry Interval, rounded to whole milliseconds; nil for
    /// none (the message does not expire).
    public var messageExpiry: Duration?
    /// Declares the payload UTF-8 text (Payload Format Indicator 1).
    public var payloadFormatUTF8: Bool
    public var userProperties: [UserProperty]

    public init(
        _ topic: String,
        _ payload: Data = Data(),
        qos: QoS = .atMostOnce,
        retain: Bool = false,
        contentType: String? = nil,
        responseTopic: String? = nil,
        correlationData: Data? = nil,
        messageExpiry: Duration? = nil,
        payloadFormatUTF8: Bool = false,
        userProperties: [UserProperty] = []
    ) {
        self.topic = topic
        self.payload = payload
        self.qos = qos
        self.retain = retain
        self.contentType = contentType
        self.responseTopic = responseTopic
        self.correlationData = correlationData
        self.messageExpiry = messageExpiry
        self.payloadFormatUTF8 = payloadFormatUTF8
        self.userProperties = userProperties
    }

    /// The delete of a topic's retained message: RETAIN 1 and an empty
    /// payload, delivered to current subscribers as a normal message and
    /// itself not stored ([MQTT-3.3.1-6]). A delete that must happen is one
    /// at QoS 1 or above.
    public static func deleteRetained(_ topic: String, qos: QoS = .atMostOnce) -> Message {
        Message(topic, Data(), qos: qos, retain: true)
    }

    public var description: String {
        "Message(topic: \"\(topic)\", \(payload.count) bytes, qos: \(qos.rawValue), retain: \(retain))"
    }

    /// The message as a C message for one publish; the caller drops it.
    func build() throws -> OpaquePointer {
        var out: OpaquePointer?
        try Lib.withCString(topic, argument: "the topic") { ctopic in
            try withBytes(payload) { data, count in
                try check(weida_mqtt_message_new(ctopic, data, count, &out))
            }
        }
        guard let message = out else {
            throw Lib.inval("weida_mqtt made no message")
        }
        do {
            try check(weida_mqtt_message_set_qos(message, qos.rawValue))
            try check(weida_mqtt_message_set_retain(message, retain ? 1 : 0))
            if payloadFormatUTF8 {
                try check(weida_mqtt_message_set_payload_format(message, WEIDA_MQTT_PAYLOAD_FORMAT_UTF8))
            }
            let expiry = try Lib.optionalMillis(messageExpiry, argument: "messageExpiry")
            try check(weida_mqtt_message_set_message_expiry_ms(message, expiry))
            try Lib.withOptionalCString(contentType, argument: "the content type") {
                try check(weida_mqtt_message_set_content_type(message, $0))
            }
            try Lib.withOptionalCString(responseTopic, argument: "the response topic") {
                try check(weida_mqtt_message_set_response_topic(message, $0))
            }
            try withOptionalBytes(correlationData) { data, count in
                try check(weida_mqtt_message_set_correlation_data(message, data, count))
            }
            for property in userProperties {
                try withPair(property) { try check(weida_mqtt_message_add_user_property(message, $0, $1)) }
            }
        } catch {
            weida_mqtt_message_drop(message)
            throw error
        }
        return message
    }
}

/// The message the server publishes when a connection ends abnormally
/// (3.1.2.5), declared in CONNECT and kept by the server.
public struct Will: Sendable, Hashable {
    /// A Topic Name: no wildcard, never empty ([MQTT-3.1.3-10]).
    public var topic: String
    public var payload: Data
    public var qos: QoS
    public var retain: Bool
    /// The Will Delay Interval, rounded to whole milliseconds: the server
    /// publishes the Will after it or at the session's end, whichever is
    /// first, and not at all when a new connection to the session arrives
    /// first ([MQTT-3.1.3-9]); nil sends none, which publishes it at once.
    public var delay: Duration?
    /// The Will's Message Expiry Interval; nil for none.
    public var messageExpiry: Duration?
    public var contentType: String?
    public var responseTopic: String?
    public var correlationData: Data?

    public init(
        _ topic: String,
        _ payload: Data = Data(),
        qos: QoS = .atMostOnce,
        retain: Bool = false,
        delay: Duration? = nil,
        messageExpiry: Duration? = nil,
        contentType: String? = nil,
        responseTopic: String? = nil,
        correlationData: Data? = nil
    ) {
        self.topic = topic
        self.payload = payload
        self.qos = qos
        self.retain = retain
        self.delay = delay
        self.messageExpiry = messageExpiry
        self.contentType = contentType
        self.responseTopic = responseTopic
        self.correlationData = correlationData
    }

    /// The Will as a C Will for the options that copy it; the caller drops
    /// it.
    func build() throws -> OpaquePointer {
        var out: OpaquePointer?
        try check(weida_mqtt_will_new(&out))
        guard let will = out else {
            throw Lib.inval("weida_mqtt made no Will")
        }
        do {
            try Lib.withCString(topic, argument: "the Will's topic") { try check(weida_mqtt_will_set_topic(will, $0)) }
            try withBytes(payload) { data, count in try check(weida_mqtt_will_set_payload(will, data, count)) }
            try check(weida_mqtt_will_set_qos(will, qos.rawValue))
            try check(weida_mqtt_will_set_retain(will, retain ? 1 : 0))
            let delayMs = try Lib.optionalMillis(delay, argument: "the Will's delay")
            try check(weida_mqtt_will_set_delay_ms(will, delayMs))
            let expiry = try Lib.optionalMillis(messageExpiry, argument: "the Will's messageExpiry")
            try check(weida_mqtt_will_set_message_expiry_ms(will, expiry))
            try Lib.withOptionalCString(contentType, argument: "the Will's content type") {
                try check(weida_mqtt_will_set_content_type(will, $0))
            }
            try Lib.withOptionalCString(responseTopic, argument: "the Will's response topic") {
                try check(weida_mqtt_will_set_response_topic(will, $0))
            }
            try withOptionalBytes(correlationData) { data, count in
                try check(weida_mqtt_will_set_correlation_data(will, data, count))
            }
        } catch {
            weida_mqtt_will_drop(will)
            throw error
        }
        return will
    }
}

/// One Topic Filter and its options (3.8.3.1).
public struct Subscription: Sendable, Hashable {
    /// The filter; a Shared Subscription's is `$share/{ShareName}/{filter}`.
    public var filter: String
    /// The maximum QoS the server may deliver at.
    public var qos: QoS
    public var noLocal: Bool
    public var retainAsPublished: Bool
    public var retainHandling: RetainHandling

    public init(
        _ filter: String,
        qos: QoS = .atMostOnce,
        noLocal: Bool = false,
        retainAsPublished: Bool = false,
        retainHandling: RetainHandling = .sendAtSubscribe
    ) {
        self.filter = filter
        self.qos = qos
        self.noLocal = noLocal
        self.retainAsPublished = retainAsPublished
        self.retainHandling = retainHandling
    }

    /// Whether this is a Shared Subscription, as the library reads its
    /// filter.
    public var isShared: Bool {
        get throws {
            let subscription = try build()
            defer { weida_mqtt_subscription_drop(subscription) }
            return weida_mqtt_subscription_is_shared(subscription) == 1
        }
    }

    /// The subscription as a C subscription for one call; the caller drops
    /// it.
    func build() throws -> OpaquePointer {
        var out: OpaquePointer?
        try Lib.withCString(filter, argument: "the filter") {
            try check(weida_mqtt_subscription_new($0, qos.rawValue, &out))
        }
        guard let subscription = out else {
            throw Lib.inval("weida_mqtt made no subscription")
        }
        do {
            try check(weida_mqtt_subscription_set_no_local(subscription, noLocal ? 1 : 0))
            try check(weida_mqtt_subscription_set_retain_as_published(subscription, retainAsPublished ? 1 : 0))
            try check(weida_mqtt_subscription_set_retain_handling(subscription, retainHandling.rawValue))
        } catch {
            weida_mqtt_subscription_drop(subscription)
            throw error
        }
        return subscription
    }
}

/// What a publish's hop certified, and nothing more: none of the kinds
/// means durability or delivery to a subscriber.
public struct Completion: Sendable, Hashable, CustomStringConvertible {
    /// The four kinds: `sent` at QoS 0 (the bytes left this process),
    /// `acknowledged` on a PUBACK, `complete` on a PUBCOMP, `refused` on a
    /// PUBREC of 0x80 or above.
    public enum Kind: Int32, Sendable, CaseIterable, CustomStringConvertible {
        case sent = 0
        case acknowledged = 1
        case refused = 2
        case complete = 3

        public var description: String {
            switch self {
            case .sent: "sent"
            case .acknowledged: "acknowledged"
            case .refused: "refused"
            case .complete: "complete"
            }
        }
    }

    public let kind: Kind
    /// The acknowledgement's reason code; nil at QoS 0, where there is none.
    public let reasonCode: UInt8?

    public init(_ kind: Kind, reasonCode: UInt8? = nil) {
        self.kind = kind
        self.reasonCode = reasonCode
    }

    /// The completion of a publish op or event: its kind and reason (-1
    /// for none).
    init(library kind: Int32, reason: Int32) {
        self.kind = Kind(rawValue: kind) ?? .sent
        reasonCode = reason < 0 ? nil : UInt8(truncatingIfNeeded: reason)
    }

    /// Whether the hop accepted the message. A `refused` completion is not
    /// a failure of the publish: the exchange ended the way the protocol
    /// says and the message "MUST NOT be retransmitted" ([MQTT-4.4.0-2]).
    public var accepted: Bool {
        kind != .refused
    }

    /// Whether the reason code is a failure (0x80 and above,
    /// `weida_mqtt_completion_is_error`); no code is none.
    public var isError: Bool {
        weida_mqtt_completion_is_error(reasonCode.map(Int32.init) ?? -1) == 1
    }

    public var description: String {
        guard let reasonCode else {
            return "Completion(\(kind))"
        }
        return "Completion(\(kind), 0x\(hex(reasonCode)))"
    }
}

/// Where a delivery came from, as far as the protocol can say.
public enum Origin: Int32, Sendable, CaseIterable {
    case retained = 0
    case live = 1
    case unknowable = 2
}

/// One Application Message the server delivered, copied out of the library
/// when it arrived.
public struct Delivery: Sendable, Hashable, CustomStringConvertible {
    /// The Topic Name: a Topic Alias is resolved before a delivery reaches
    /// here, so it is never empty and never a number.
    public let topic: String
    public let payload: Data
    /// The QoS it was delivered at, which may be lower than it was
    /// published at.
    public let qos: QoS
    public let retain: Bool
    /// The DUP flag, reported because it is on the wire.
    public let dup: Bool
    /// The Packet Identifier at QoS 1 and 2; nil at QoS 0.
    public let packetID: UInt16?
    /// The Subscription Identifiers this delivery was caused by
    /// ([MQTT-3.3.4-4]); empty where the server sent none.
    public let subscriptionIDs: [UInt32]
    /// The publisher's Payload Format Indicator 1.
    public let payloadFormatUTF8: Bool
    /// What is left of the Message Expiry Interval after the server's
    /// waiting time; nil when the message carried none.
    public let messageExpiry: Duration?
    public let contentType: String?
    public let responseTopic: String?
    /// nil when absent; an empty value is empty and not nil.
    public let correlationData: Data?
    public let userProperties: [UserProperty]
    /// Whether the PUBLISH carried more User Property pairs or Subscription
    /// Identifiers than the client's limits keep: the lists hold the first
    /// of them.
    public let truncated: Bool
    private let origins: [Origin]

    /// Where the delivery came from: `retained`, `live`, or `unknowable`.
    /// `retainAsPublished` is the option of the subscription that matched:
    /// under false the server sets RETAIN only on a message sent because a
    /// subscription was made ([MQTT-3.3.1-8]), so the flag is the answer;
    /// under true the flag is the publisher's and a cached copy is
    /// indistinguishable from a live one.
    public func origin(retainAsPublished: Bool = false) -> Origin {
        origins[retainAsPublished ? 1 : 0]
    }

    public var description: String {
        "Delivery(topic: \"\(topic)\", \(payload.count) bytes, qos: \(qos.rawValue), retain: \(retain), subscriptionIDs: \(subscriptionIDs))"
    }

    /// Copies a delivery handle out and drops it.
    init(taking d: OpaquePointer) {
        defer { weida_mqtt_delivery_drop(d) }
        var n = 0
        let topicText = weida_mqtt_delivery_topic(d, &n)
        topic = string(topicText, n) ?? ""
        let payloadBytes = weida_mqtt_delivery_payload(d, &n)
        payload = bytes(payloadBytes, n)
        qos = QoS(library: weida_mqtt_delivery_qos(d))
        retain = weida_mqtt_delivery_retain(d) == 1
        dup = weida_mqtt_delivery_dup(d) == 1
        packetID = present(UInt16(0)) { weida_mqtt_delivery_packet_id(d, $0) }
        origins = [
            Origin(rawValue: weida_mqtt_delivery_origin(d, 0)) ?? .unknowable,
            Origin(rawValue: weida_mqtt_delivery_origin(d, 1)) ?? .unknowable,
        ]
        payloadFormatUTF8 = present(Int32(0)) { weida_mqtt_delivery_payload_format(d, $0) } == WEIDA_MQTT_PAYLOAD_FORMAT_UTF8
        messageExpiry = present(UInt64(0)) { weida_mqtt_delivery_message_expiry_us(d, $0) }.map(micros)
        let contentTypeText = weida_mqtt_delivery_content_type(d, &n)
        contentType = string(contentTypeText, n)
        let responseTopicText = weida_mqtt_delivery_response_topic(d, &n)
        responseTopic = string(responseTopicText, n)
        let correlation = weida_mqtt_delivery_correlation_data(d, &n)
        correlationData = optionalBytes(correlation, n)
        userProperties = list(weida_mqtt_delivery_user_property_count(d)) { i in
            var keyLength = 0
            let key = weida_mqtt_delivery_user_property_key(d, i, &keyLength)
            var valueLength = 0
            let value = weida_mqtt_delivery_user_property_value(d, i, &valueLength)
            return UserProperty(string(key, keyLength) ?? "", string(value, valueLength) ?? "")
        }
        subscriptionIDs = list(weida_mqtt_delivery_subscription_identifier_count(d)) { i in
            weida_mqtt_delivery_subscription_identifier(d, i)
        }
        truncated = weida_mqtt_delivery_truncated(d) == 1
    }
}

/// Everything the server declared in CONNACK, with the protocol's defaults
/// applied to what it left out (§11 of the specification): Python's 14
/// keys, and the ceiling a publish's packet must fit.
public struct ServerLimits: Sendable, Hashable {
    public let maximumQoS: QoS
    /// false when the server refuses RETAIN.
    public let retainAvailable: Bool
    /// Bounds this client's unacknowledged QoS 1 and 2 publishes: the
    /// server's number, not this client's own.
    public let receiveMaximum: UInt16
    /// The largest packet the server accepts; nil when it declared none.
    public let maximumPacketSize: UInt32?
    public let topicAliasMaximum: UInt16
    public let wildcardSubscriptionAvailable: Bool
    public let subscriptionIdentifiersAvailable: Bool
    public let sharedSubscriptionAvailable: Bool
    /// The Keep Alive the server imposed; nil when it left the client's.
    public let serverKeepAlive: Duration?
    /// The interval the server revised the session's to; nil when it did
    /// not.
    public let sessionExpiryInterval: Duration?
    public let assignedClientIdentifier: String?
    public let responseInformation: String?
    public let serverReference: String?
    public let reasonString: String?
    /// The cap a publish's packet must fit: the server's Maximum Packet Size
    /// or the encoding's own ceiling.
    public let sendPacketCeiling: UInt32

    /// Copies a server limits handle out and drops it.
    init(taking s: OpaquePointer) {
        defer { weida_mqtt_server_limits_drop(s) }
        maximumQoS = QoS(library: weida_mqtt_server_limits_maximum_qos(s))
        retainAvailable = weida_mqtt_server_limits_retain_available(s) == 1
        receiveMaximum = weida_mqtt_server_limits_receive_maximum(s)
        maximumPacketSize = present(UInt32(0)) { weida_mqtt_server_limits_maximum_packet_size(s, $0) }
        topicAliasMaximum = weida_mqtt_server_limits_topic_alias_maximum(s)
        wildcardSubscriptionAvailable = weida_mqtt_server_limits_wildcard_subscription_available(s) == 1
        subscriptionIdentifiersAvailable = weida_mqtt_server_limits_subscription_identifiers_available(s) == 1
        sharedSubscriptionAvailable = weida_mqtt_server_limits_shared_subscription_available(s) == 1
        serverKeepAlive = present(UInt64(0)) { weida_mqtt_server_limits_server_keep_alive_us(s, $0) }.map(micros)
        sessionExpiryInterval = present(UInt64(0)) { weida_mqtt_server_limits_session_expiry_interval_us(s, $0) }
            .map(micros)
        var n = 0
        let assigned = weida_mqtt_server_limits_assigned_client_identifier(s, &n)
        assignedClientIdentifier = string(assigned, n)
        let information = weida_mqtt_server_limits_response_information(s, &n)
        responseInformation = string(information, n)
        let reference = weida_mqtt_server_limits_server_reference(s, &n)
        serverReference = string(reference, n)
        let reason = weida_mqtt_server_limits_reason_string(s, &n)
        reasonString = string(reason, n)
        sendPacketCeiling = weida_mqtt_server_limits_send_packet_ceiling(s)
    }
}

/// One filter of a session's mirror of its subscriptions, as the SUBACK
/// left it.
public struct SubscriptionRecord: Sendable, Hashable {
    public let filter: String
    public let maximumQoS: QoS
    public let noLocal: Bool
    public let retainAsPublished: Bool
    public let retainHandling: RetainHandling
    /// The Subscription Identifier the filter was sent with; nil for none.
    public let subscriptionID: UInt32?
    /// The SUBACK's byte: the granted QoS, which may be lower than asked
    /// for, or a failure of 0x80 and above.
    public let granted: UInt8

    /// Copies a subscriptions snapshot out and drops it.
    static func taking(_ s: OpaquePointer) -> [SubscriptionRecord] {
        defer { weida_mqtt_subscriptions_drop(s) }
        return list(weida_mqtt_subscriptions_len(s)) { i in
            var n = 0
            let filter = weida_mqtt_subscriptions_filter(s, i, &n)
            return SubscriptionRecord(
                filter: string(filter, n) ?? "",
                maximumQoS: QoS(library: weida_mqtt_subscriptions_maximum_qos(s, i)),
                noLocal: weida_mqtt_subscriptions_no_local(s, i) == 1,
                retainAsPublished: weida_mqtt_subscriptions_retain_as_published(s, i) == 1,
                retainHandling: RetainHandling(rawValue: weida_mqtt_subscriptions_retain_handling(s, i))
                    ?? .sendAtSubscribe,
                subscriptionID: present(UInt32(0)) { weida_mqtt_subscriptions_identifier(s, i, $0) },
                granted: UInt8(truncatingIfNeeded: weida_mqtt_subscriptions_granted(s, i))
            )
        }
    }
}

/// The per-filter reason codes of a SUBACK or UNSUBACK, one per filter in
/// the order the filters were sent, copied out and the handle dropped.
func takeCodes(_ c: OpaquePointer) -> [UInt8] {
    defer { weida_mqtt_reason_codes_drop(c) }
    return list(weida_mqtt_reason_codes_len(c)) { UInt8(truncatingIfNeeded: weida_mqtt_reason_codes_at(c, $0)) }
}

/// Whether `filter` selects `topic` by MQTT's own rules: `+` matches
/// exactly one level and `#` the parent level and every level below it, so
/// `sport/#` matches `sport`; a filter beginning with a wildcard never
/// matches a `$` topic ([MQTT-4.7.2-1]); a `$share/` prefix is ignored.
/// Matching is the server's job; a client needs it to tell which of its
/// filters caused a delivery where the server sends no Subscription
/// Identifiers.
public func matches(_ filter: String, _ topic: String) throws -> Bool {
    try Lib.withCString(filter, argument: "the filter") { cfilter in
        try Lib.withCString(topic, argument: "the topic") { ctopic in
            let status = weida_mqtt_matches(cfilter, ctopic)
            try check(status)
            return status == 1
        }
    }
}

/// Refuses a filter that is not a legal Topic Filter with `.invalidTopic`,
/// whose `condition` names the rule of 4.7.1 it broke: at least one
/// character, at most 65,535 bytes, `+` a whole level, `#` last and alone in
/// its level, a `$share/` prefix split off first.
public func checkTopicFilter(_ filter: String) throws {
    try Lib.withCString(filter, argument: "the filter") { try check(weida_mqtt_check_topic_filter($0)) }
}

/// Refuses a topic that is not a legal Topic Name with `.invalidTopic`: a
/// name is not a pattern ([MQTT-3.3.2-2]), and a zero-length one is legal
/// only with an established Topic Alias, which `allowEmpty` admits.
public func checkTopicName(_ topic: String, allowEmpty: Bool = false) throws {
    try Lib.withCString(topic, argument: "the topic") {
        try check(weida_mqtt_check_topic_name($0, allowEmpty ? 1 : 0))
    }
}

/// A Shared Subscription's filter split into its parts.
public struct Shared: Sendable, Hashable {
    /// The ShareName.
    public let name: String
    /// The filter that is shared, which is what matching uses.
    public let filter: String
}

/// Splits a `$share/{ShareName}/{filter}` filter; nil for a filter that is
/// not shared, `.invalidTopic` for a `$share/` filter that is malformed.
public func splitShared(_ filter: String) throws -> Shared? {
    var out: OpaquePointer?
    let status = try Lib.withCString(filter, argument: "the filter") { cfilter in
        let status = weida_mqtt_split_shared(cfilter, &out)
        try check(status)
        return status
    }
    guard status == 1, let shared = out else {
        return nil
    }
    defer { weida_mqtt_shared_drop(shared) }
    var n = 0
    let name = weida_mqtt_shared_name(shared, &n)
    let nameText = string(name, n) ?? ""
    let sharedFilter = weida_mqtt_shared_filter(shared, &n)
    return Shared(name: nameText, filter: string(sharedFilter, n) ?? "")
}

/// Calls `add` with a User Property pair as C strings.
func withPair(_ property: UserProperty, _ add: (UnsafePointer<CChar>, UnsafePointer<CChar>) throws -> Void) throws {
    try Lib.withCString(property.name, argument: "a user property's name") { name in
        try Lib.withCString(property.value, argument: "a user property's value") { value in
            try add(name, value)
        }
    }
}

/// A byte as two upper-case hexadecimal digits.
func hex(_ byte: UInt8) -> String {
    let digits = String(byte, radix: 16, uppercase: true)
    return digits.count == 1 ? "0" + digits : digits
}
