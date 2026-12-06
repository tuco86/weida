import CWeida
import Foundation
import WeidaCore

/// A message's body sections (Part 3 section 3.2): data sections, each
/// kept, amqp-sequence sections, each a list, or one amqp-value. A message
/// read may have none (`.empty`: Part 3 does not permit it, a peer may still
/// send it); a message sent may not.
public enum Body: Sendable, Hashable {
    /// Data sections, each kept: what a payload is.
    case data([Data])
    /// One amqp-value.
    case value(AMQPValue)
    /// amqp-sequence sections, each a list.
    case sequence([[AMQPValue]])
    /// No body.
    case empty

    /// One data section of `payload`: what a payload is.
    public static func bytes(_ payload: Data) -> Body {
        .data([payload])
    }

    /// An amqp-value of a string, what every broker's own example sends: a
    /// string is not bytes, and the section is the sender's to choose.
    public static func text(_ text: String) -> Body {
        .value(.string(text))
    }

    /// Which sections these are.
    public var kind: BodyKind {
        switch self {
        case .data: .data
        case .value: .value
        case .sequence: .sequence
        case .empty: .empty
        }
    }

    /// The data sections joined (Python's `body()` of a data body); nil for
    /// another kind of body.
    public var joinedData: Data? {
        guard case .data(let sections) = self else {
            return nil
        }
        return sections.reduce(into: Data()) { $0.append($1) }
    }
}

/// A message-id or correlation-id in one of its four types (Part 3 section
/// 3.2.4); a string literal is a `.string`, an integer literal a `.ulong`.
public enum MessageID: Sendable, Hashable, ExpressibleByStringLiteral, ExpressibleByIntegerLiteral {
    case ulong(UInt64)
    case uuid(UUID)
    case binary(Data)
    case string(String)

    public init(stringLiteral value: String) {
        self = .string(value)
    }

    public init(integerLiteral value: UInt64) {
        self = .ulong(value)
    }
}

/// One message to send: the body and the sections around it (Part 3
/// section 3.2), each property the Python package's keyword. A nil field is
/// not sent; a message is copied by the call that sends it, so one built
/// once is sent as it is any number of times.
public struct Message: Sendable, Hashable {
    public var body: Body

    /// The header, sent when one of its fields is set. `durable` is a
    /// demand, not a hint: a target that cannot honour it MUST refuse the
    /// message.
    public var durable: Bool
    public var priority: UInt8?
    /// Whole milliseconds on the wire, rounded to the nearest.
    public var ttl: Duration?
    public var firstAcquirer: Bool?
    public var deliveryCount: UInt32?

    // The properties.
    public var messageID: MessageID?
    public var userID: Data?
    public var to: String?
    public var subject: String?
    public var replyTo: String?
    public var correlationID: MessageID?
    public var contentType: String?
    public var contentEncoding: String?
    /// Milliseconds since the epoch on the wire, rounded to the nearest.
    public var absoluteExpiryTime: Date?
    public var creationTime: Date?
    public var groupID: String?
    public var groupSequence: UInt32?
    public var replyToGroupID: String?

    /// String keys to simple values (Part 3 section 3.2.5), in order: a
    /// list, a map or a described value is refused by the library.
    public var applicationProperties: AMQPMap?
    /// The annotations and the footer: maps whose string keys are encoded
    /// as symbols.
    public var messageAnnotations: AMQPMap?
    public var deliveryAnnotations: AMQPMap?
    public var footer: AMQPMap?

    public init(
        _ body: Body,
        durable: Bool = false,
        priority: UInt8? = nil,
        ttl: Duration? = nil,
        firstAcquirer: Bool? = nil,
        deliveryCount: UInt32? = nil,
        messageID: MessageID? = nil,
        userID: Data? = nil,
        to: String? = nil,
        subject: String? = nil,
        replyTo: String? = nil,
        correlationID: MessageID? = nil,
        contentType: String? = nil,
        contentEncoding: String? = nil,
        absoluteExpiryTime: Date? = nil,
        creationTime: Date? = nil,
        groupID: String? = nil,
        groupSequence: UInt32? = nil,
        replyToGroupID: String? = nil,
        applicationProperties: AMQPMap? = nil,
        messageAnnotations: AMQPMap? = nil,
        deliveryAnnotations: AMQPMap? = nil,
        footer: AMQPMap? = nil
    ) {
        self.body = body
        self.durable = durable
        self.priority = priority
        self.ttl = ttl
        self.firstAcquirer = firstAcquirer
        self.deliveryCount = deliveryCount
        self.messageID = messageID
        self.userID = userID
        self.to = to
        self.subject = subject
        self.replyTo = replyTo
        self.correlationID = correlationID
        self.contentType = contentType
        self.contentEncoding = contentEncoding
        self.absoluteExpiryTime = absoluteExpiryTime
        self.creationTime = creationTime
        self.groupID = groupID
        self.groupSequence = groupSequence
        self.replyToGroupID = replyToGroupID
        self.applicationProperties = applicationProperties
        self.messageAnnotations = messageAnnotations
        self.deliveryAnnotations = deliveryAnnotations
        self.footer = footer
    }

    /// The message as the octets of its sections, what a transfer carries
    /// (`Message::encode`).
    public func encoded() throws -> Data {
        try withBuilt { m in
            var out: OpaquePointer?
            try check(weida_amqp_message_encode(m, &out))
            return takeBytes(out, data: weida_amqp_bytes_data, drop: weida_amqp_bytes_drop)
        }
    }

    /// Runs `use` with the message as a C handle, dropped after it.
    func withBuilt<T>(_ use: (OpaquePointer) throws -> T) throws -> T {
        var out: OpaquePointer?
        switch body {
        case .data(let sections):
            guard let first = sections.first else {
                throw Lib.inval("a data body has at least one section")
            }
            try withBytes(first) { try check(weida_amqp_message_new_data($0, $1, &out)) }
        case .value(let value):
            let octets = try encodedArgument("the body's value", value, symbolKeys: false)
            try withBytes(octets) { try check(weida_amqp_message_new_value($0, $1, &out)) }
        case .sequence(let sections):
            guard !sections.isEmpty else {
                throw Lib.inval("a sequence body has at least one section")
            }
            try check(weida_amqp_message_new(&out))
        case .empty:
            throw Lib.inval("a message needs a body: data, a value or a sequence")
        }
        let m = try made(out, "message")
        defer { weida_amqp_message_drop(m) }
        try configure(m)
        return try use(m)
    }

    private func configure(_ m: OpaquePointer) throws {
        switch body {
        case .data(let sections):
            for section in sections.dropFirst() {
                try withBytes(section) { try check(weida_amqp_message_add_body_data(m, $0, $1)) }
            }
        case .sequence(let sections):
            for section in sections {
                let octets = try encodedArgument("a sequence section", .list(section), symbolKeys: false)
                try withBytes(octets) { try check(weida_amqp_message_add_body_sequence(m, $0, $1)) }
            }
        case .value, .empty:
            break
        }
        if durable || priority != nil || ttl != nil || firstAcquirer != nil || deliveryCount != nil {
            try check(weida_amqp_message_set_durable(m, durable ? 1 : 0))
        }
        if let priority {
            try check(weida_amqp_message_set_priority(m, priority))
        }
        if let ttl {
            try check(weida_amqp_message_set_ttl_ms(m, try Lib.millis(ttl, argument: "ttl")))
        }
        if let firstAcquirer {
            try check(weida_amqp_message_set_first_acquirer(m, firstAcquirer ? 1 : 0))
        }
        if let deliveryCount {
            try check(weida_amqp_message_set_delivery_count(m, deliveryCount))
        }
        let texts: [(String, String?, (OpaquePointer, UnsafePointer<CChar>) -> Int32)] = [
            ("to", to, { weida_amqp_message_set_to($0, $1) }),
            ("subject", subject, { weida_amqp_message_set_subject($0, $1) }),
            ("replyTo", replyTo, { weida_amqp_message_set_reply_to($0, $1) }),
            ("contentType", contentType, { weida_amqp_message_set_content_type($0, $1) }),
            ("contentEncoding", contentEncoding, { weida_amqp_message_set_content_encoding($0, $1) }),
            ("groupID", groupID, { weida_amqp_message_set_group_id($0, $1) }),
            ("replyToGroupID", replyToGroupID, { weida_amqp_message_set_reply_to_group_id($0, $1) }),
        ]
        for (name, value, set) in texts {
            if let value {
                try Lib.withCString(value, argument: name) { try check(set(m, $0)) }
            }
        }
        if let messageID {
            try Message.set(
                messageID, "messageID", m,
                ulong: weida_amqp_message_set_message_id_ulong, uuid: weida_amqp_message_set_message_id_uuid,
                binary: weida_amqp_message_set_message_id_binary, string: weida_amqp_message_set_message_id_string)
        }
        if let correlationID {
            try Message.set(
                correlationID, "correlationID", m,
                ulong: weida_amqp_message_set_correlation_id_ulong, uuid: weida_amqp_message_set_correlation_id_uuid,
                binary: weida_amqp_message_set_correlation_id_binary,
                string: weida_amqp_message_set_correlation_id_string)
        }
        if let userID {
            try withBytes(userID) { try check(weida_amqp_message_set_user_id(m, $0, $1)) }
        }
        if let groupSequence {
            try check(weida_amqp_message_set_group_sequence(m, groupSequence))
        }
        if let absoluteExpiryTime {
            try check(weida_amqp_message_set_absolute_expiry_time(m, milliseconds(absoluteExpiryTime)))
        }
        if let creationTime {
            try check(weida_amqp_message_set_creation_time(m, milliseconds(creationTime)))
        }
        for entry in applicationProperties?.entries ?? [] {
            guard let key = entry.key.text else {
                throw Lib.inval("an application property's key is a string, not \(entry.key)")
            }
            let octets = try encodedArgument("the application property \(key)", entry.value, symbolKeys: false)
            try Lib.withCString(key, argument: "an application property's key") { k in
                try withBytes(octets) { try check(weida_amqp_message_set_property_encoded(m, k, $0, $1)) }
            }
        }
        let sections: [(String, AMQPMap?, (OpaquePointer, UnsafePointer<UInt8>?, Int) -> Int32)] = [
            ("messageAnnotations", messageAnnotations, { weida_amqp_message_set_message_annotations($0, $1, $2) }),
            ("deliveryAnnotations", deliveryAnnotations, { weida_amqp_message_set_delivery_annotations($0, $1, $2) }),
            ("footer", footer, { weida_amqp_message_set_footer($0, $1, $2) }),
        ]
        for (name, value, set) in sections {
            if let value {
                let octets = try encodedArgument(name, .map(value), symbolKeys: true)
                try withBytes(octets) { try check(set(m, $0, $1)) }
            }
        }
    }

    /// Sets a message-id or correlation-id of one of its four types.
    private static func set(
        _ id: MessageID,
        _ name: String,
        _ m: OpaquePointer,
        ulong: (OpaquePointer?, UInt64) -> Int32,
        uuid: (OpaquePointer?, UnsafePointer<UInt8>?) -> Int32,
        binary: (OpaquePointer?, UnsafePointer<UInt8>?, Int) -> Int32,
        string: (OpaquePointer?, UnsafePointer<CChar>?) -> Int32
    ) throws {
        switch id {
        case .ulong(let v):
            try check(ulong(m, v))
        case .uuid(let v):
            try withUnsafeBytes(of: v.uuid) { raw in
                try check(uuid(m, raw.bindMemory(to: UInt8.self).baseAddress))
            }
        case .binary(let v):
            try withBytes(v) { try check(binary(m, $0, $1)) }
        case .string(let v):
            try Lib.withCString(v, argument: name) { try check(string(m, $0)) }
        }
    }
}

/// A message's header section as it was read.
public struct Header: Sendable, Hashable {
    public var durable: Bool
    public var priority: UInt8
    public var ttl: Duration?
    public var firstAcquirer: Bool
    public var deliveryCount: UInt32
}

/// A message's properties section as it was read: a field the sender did
/// not set is nil.
public struct Properties: Sendable, Hashable {
    public var messageID: MessageID?
    public var userID: Data?
    public var to: String?
    public var subject: String?
    public var replyTo: String?
    public var correlationID: MessageID?
    public var contentType: String?
    public var contentEncoding: String?
    public var absoluteExpiryTime: Date?
    public var creationTime: Date?
    public var groupID: String?
    public var groupSequence: UInt32?
    public var replyToGroupID: String?
}

/// The sections of a message read, decoded: nil for a section the message
/// does not have (`properties` nil when it sets no field: the library has
/// no "section present" question for it). Annotations and the footer keep
/// their symbol keys, which `AMQPMap`'s subscript finds by text.
public struct Sections: Sendable, Hashable {
    public var header: Header?
    public var deliveryAnnotations: AMQPMap?
    public var messageAnnotations: AMQPMap?
    public var properties: Properties?
    public var applicationProperties: AMQPMap?
    public var body: Body
    public var footer: AMQPMap?
    /// The properties, the application properties and the body exactly as
    /// they arrived: what a signature covers, which MUST NOT be modified
    /// (Part 3 section 3.2).
    public var bareMessage: Data
    /// The octets the whole message occupied.
    public var length: Int

    /// The sections `octets` encode (`Message::decode`): `.decode` for octets
    /// that are not a message, and for a section the library cannot hold (an
    /// application property key that is not a string, an annotation that is
    /// not a map).
    public static func decode(_ octets: Data) throws -> Sections {
        var out: OpaquePointer?
        var offset = 0
        var bare = 0
        var used = 0
        try withBytes(octets) { try check(weida_amqp_message_decode($0, $1, &out, &offset, &bare, &used)) }
        let m = try made(out, "message")
        defer { weida_amqp_message_drop(m) }
        let start = octets.startIndex + offset
        return try Sections(m, bareMessage: Data(octets[start..<start + bare]), length: used)
    }

    /// Copies the sections of a message handle.
    init(_ m: OpaquePointer, bareMessage: Data, length: Int) throws {
        self.bareMessage = bareMessage
        self.length = length
        if weida_amqp_message_has_header(m) == 1 {
            header = Header(
                durable: weida_amqp_message_durable(m) == 1,
                priority: UInt8(truncatingIfNeeded: weida_amqp_message_priority(m)),
                ttl: optionalMilliseconds(weida_amqp_message_ttl_ms(m)),
                firstAcquirer: weida_amqp_message_first_acquirer(m) == 1,
                deliveryCount: weida_amqp_message_delivery_count(m))
        }
        properties = try Sections.properties(m)
        if weida_amqp_message_has_application_properties(m) == 1 {
            var map = AMQPMap()
            for i in 0..<weida_amqp_message_property_count(m) {
                var n = 0
                let key = weida_amqp_message_property_key(m, i, &n)
                let name = string(key, n) ?? ""
                let value = weida_amqp_message_property_encoded(m, i, &n)
                map.entries.append(AMQPMap.Entry(key: .string(name), value: try AMQPValue.decode(bytes(value, n))))
            }
            applicationProperties = map
        }
        var n = 0
        let annotations = weida_amqp_message_message_annotations(m, &n)
        messageAnnotations = try decodedMap(optionalBytes(annotations, n))
        let delivery = weida_amqp_message_delivery_annotations(m, &n)
        deliveryAnnotations = try decodedMap(optionalBytes(delivery, n))
        let footer = weida_amqp_message_footer(m, &n)
        self.footer = try decodedMap(optionalBytes(footer, n))
        body = try Sections.body(m)
    }

    private static func body(_ m: OpaquePointer) throws -> Body {
        let count = weida_amqp_message_body_count(m)
        var n = 0
        switch BodyKind(wire: weida_amqp_message_body_kind(m)) {
        case .data:
            return .data(
                list(count) { i in
                    let section = weida_amqp_message_body_data(m, i, &n)
                    return bytes(section, n)
                })
        case .value:
            let value = weida_amqp_message_body_encoded(m, 0, &n)
            return .value(try AMQPValue.decode(bytes(value, n)))
        case .sequence:
            return .sequence(
                try list(count) { i in
                    let section = weida_amqp_message_body_encoded(m, i, &n)
                    let value = try AMQPValue.decode(bytes(section, n))
                    guard case .list(let items) = value else {
                        throw AMQPError.decode("an amqp-sequence section is \(value), not a list")
                    }
                    return items
                })
        case .empty, nil:
            return .empty
        }
    }

    private static func properties(_ m: OpaquePointer) throws -> Properties? {
        var n = 0
        func text(_ get: (OpaquePointer?, UnsafeMutablePointer<Int>?) -> UnsafePointer<CChar>?) -> String? {
            let value = get(m, &n)
            return string(value, n)
        }
        let userID = weida_amqp_message_user_id(m, &n)
        var p = Properties(
            messageID: try identifier(
                m, weida_amqp_message_message_id_kind(m), ulong: weida_amqp_message_message_id_ulong,
                uuid: weida_amqp_message_message_id_uuid, binary: weida_amqp_message_message_id_binary,
                string: weida_amqp_message_message_id_string),
            userID: optionalBytes(userID, n),
            to: text(weida_amqp_message_to),
            subject: text(weida_amqp_message_subject),
            replyTo: text(weida_amqp_message_reply_to),
            correlationID: try identifier(
                m, weida_amqp_message_correlation_id_kind(m), ulong: weida_amqp_message_correlation_id_ulong,
                uuid: weida_amqp_message_correlation_id_uuid, binary: weida_amqp_message_correlation_id_binary,
                string: weida_amqp_message_correlation_id_string),
            contentType: text(weida_amqp_message_content_type),
            contentEncoding: text(weida_amqp_message_content_encoding),
            groupID: text(weida_amqp_message_group_id),
            replyToGroupID: text(weida_amqp_message_reply_to_group_id))
        var ms: Int64 = 0
        var status = weida_amqp_message_absolute_expiry_time(m, &ms)
        try check(status)
        if status == 1 {
            p.absoluteExpiryTime = date(milliseconds: ms)
        }
        status = weida_amqp_message_creation_time(m, &ms)
        try check(status)
        if status == 1 {
            p.creationTime = date(milliseconds: ms)
        }
        var sequence: UInt32 = 0
        status = weida_amqp_message_group_sequence(m, &sequence)
        try check(status)
        if status == 1 {
            p.groupSequence = sequence
        }
        let empty = Properties()
        return p == empty ? nil : p
    }

    private static func identifier(
        _ m: OpaquePointer,
        _ kind: Int32,
        ulong: (OpaquePointer?, UnsafeMutablePointer<UInt64>?) -> Int32,
        uuid: (OpaquePointer?, UnsafeMutablePointer<UInt8>?) -> Int32,
        binary: (OpaquePointer?, UnsafeMutablePointer<Int>?) -> UnsafePointer<UInt8>?,
        string text: (OpaquePointer?, UnsafeMutablePointer<Int>?) -> UnsafePointer<CChar>?
    ) throws -> MessageID? {
        var n = 0
        switch kind {
        case WEIDA_AMQP_MESSAGE_ID_ULONG:
            var value: UInt64 = 0
            try check(ulong(m, &value))
            return .ulong(value)
        case WEIDA_AMQP_MESSAGE_ID_UUID:
            var value: uuid_t = (0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0)
            try withUnsafeMutableBytes(of: &value) { raw in
                try check(uuid(m, raw.bindMemory(to: UInt8.self).baseAddress))
            }
            return .uuid(UUID(uuid: value))
        case WEIDA_AMQP_MESSAGE_ID_BINARY:
            let value = binary(m, &n)
            return .binary(bytes(value, n))
        case WEIDA_AMQP_MESSAGE_ID_STRING:
            let value = text(m, &n)
            return .string(string(value, n) ?? "")
        default:
            return nil
        }
    }
}

/// One message the peer sent, however many frames it took, copied out when
/// it arrived: holding one pins nothing of the connection.
public final class Delivery: @unchecked Sendable, CustomStringConvertible {
    /// The session-scoped delivery-id a disposition names: the number every
    /// settling call takes.
    public let id: UInt32
    /// The sender's delivery-tag.
    public let tag: Data
    public let messageFormat: UInt32
    /// Whether the sender settled as it sent: no disposition is expected,
    /// and settling it writes nothing.
    public let settled: Bool
    /// This end's handle of the link it arrived on.
    public let handle: UInt32
    /// The message's octets, every section, exactly as they arrived.
    public let payload: Data

    private let lock = NSLock()
    private var decoded: Sections?

    init(id: UInt32, tag: Data, messageFormat: UInt32, settled: Bool, handle: UInt32, payload: Data) {
        self.id = id
        self.tag = tag
        self.messageFormat = messageFormat
        self.settled = settled
        self.handle = handle
        self.payload = payload
    }

    /// Copies a delivery handle out and drops it.
    convenience init(taking d: OpaquePointer) {
        defer { weida_amqp_delivery_drop(d) }
        var n = 0
        let tag = weida_amqp_delivery_tag(d, &n)
        let tagged = bytes(tag, n)
        let payload = weida_amqp_delivery_payload(d, &n)
        let octets = bytes(payload, n)
        self.init(
            id: weida_amqp_delivery_id(d), tag: tagged, messageFormat: weida_amqp_delivery_message_format(d),
            settled: weida_amqp_delivery_settled(d) == 1, handle: weida_amqp_delivery_handle(d), payload: octets)
    }

    /// The delivery's sections, decoded on the first call and kept. A
    /// payload that does not decode is `.decode` on every call (nothing is
    /// kept), and the delivery stays settleable.
    public func sections() throws -> Sections {
        lock.lock()
        defer { lock.unlock() }
        if let decoded {
            return decoded
        }
        let sections = try Sections.decode(payload)
        decoded = sections
        return sections
    }

    public var description: String {
        "Delivery(id: \(id), settled: \(settled), \(payload.count) octets)"
    }
}

/// A send that finished: the delivery's id and tag, the frames its transfer
/// took, and whether it was settled as it was sent (then no outcome is
/// coming).
public struct Sent: Sendable, Hashable {
    public var deliveryID: UInt32
    public var deliveryTag: Data
    public var frames: Int
    public var settled: Bool

    /// Copies a sent handle out and drops it.
    init(taking s: OpaquePointer) {
        defer { weida_amqp_sent_drop(s) }
        var n = 0
        deliveryID = weida_amqp_sent_delivery_id(s)
        let tag = weida_amqp_sent_delivery_tag(s, &n)
        deliveryTag = bytes(tag, n)
        frames = weida_amqp_sent_frames(s)
        settled = weida_amqp_sent_settled(s) == 1
    }
}

/// An AMQP error condition as it was read: its symbol and its description.
public struct Condition: Sendable, Hashable {
    /// The condition's symbol (`amqp:not-found`, or a vendor's).
    public var name: String
    /// The description, nil for none.
    public var description: String?

    public init(_ name: String, description: String? = nil) {
        self.name = name
        self.description = description
    }

    /// The condition as its `Display` has it: "name" or "name: description".
    public var text: String {
        description.map { "\(name): \($0)" } ?? name
    }

    /// The kind of `AMQPError` the condition stands for, nil for a symbol
    /// outside the specification's table.
    public var kind: AMQPError.Kind? {
        AMQPError.bySymbol[name]
    }

    /// Copies a condition handle out and drops it.
    init(taking c: OpaquePointer) {
        defer { weida_amqp_condition_drop(c) }
        var n = 0
        let name = weida_amqp_condition_name(c, &n)
        self.name = string(name, n) ?? ""
        if weida_amqp_condition_has_description(c) == 1 {
            let text = weida_amqp_condition_description(c, &n)
            description = string(text, n)
        }
    }

    /// The condition a getter writes with 1, nil for 0.
    static func taken(_ get: (UnsafeMutablePointer<OpaquePointer?>) -> Int32) throws -> Condition? {
        var out: OpaquePointer?
        let status = get(&out)
        try check(status)
        guard status == 1, let out else {
            return nil
        }
        return Condition(taking: out)
    }
}

/// What the peer committed to for a delivery: one of the four terminal
/// states of Part 3 section 3.4, with the two questions an application asks
/// of it answered from Part 3's table.
public struct Outcome: Sendable, Hashable, CustomStringConvertible {
    public var kind: OutcomeKind
    /// May the message reach a consumer again: released and modified put it
    /// back; accepted and rejected end its life at this node.
    public var mayBeRedelivered: Bool
    /// Does this attempt count against a redelivery limit.
    public var incrementsDeliveryCount: Bool
    /// The condition a rejected outcome carried, nil for none.
    public var error: Condition?
    /// A modified outcome's flags, nil where the peer left them unset (unset
    /// is not false: it leaves the node's own policy in charge).
    public var deliveryFailed: Bool?
    public var undeliverableHere: Bool?
    /// The annotations a modified outcome carried.
    public var messageAnnotations: AMQPMap?

    /// The outcome's name, as the specification spells it.
    public var description: String {
        kind.rawValue
    }

    /// Copies an outcome handle out and drops it.
    init(taking o: OpaquePointer) throws {
        defer { weida_amqp_outcome_drop(o) }
        let raw = weida_amqp_outcome_kind(o)
        guard let kind = OutcomeKind(wire: raw) else {
            throw AMQPError.decode("the outcome 0x\(String(raw, radix: 16)) is none of the four")
        }
        let name = String(cString: weida_amqp_outcome_name(o))
        guard name == kind.rawValue else {
            throw AMQPError.decode("the outcome \(kind) is named \"\(name)\"")
        }
        self.kind = kind
        mayBeRedelivered = weida_amqp_outcome_may_be_redelivered(o) == 1
        incrementsDeliveryCount = weida_amqp_outcome_increments_delivery_count(o) == 1
        deliveryFailed = fromTristate(weida_amqp_outcome_delivery_failed(o))
        undeliverableHere = fromTristate(weida_amqp_outcome_undeliverable_here(o))
        error = try Condition.taken { weida_amqp_outcome_error(o, $0) }
        var n = 0
        let annotations = weida_amqp_outcome_message_annotations(o, &n)
        messageAnnotations = try decodedMap(optionalBytes(annotations, n))
    }

    /// The outcome a getter writes with 1, nil for 0.
    static func taken(_ get: (UnsafeMutablePointer<OpaquePointer?>) -> Int32) throws -> Outcome? {
        var out: OpaquePointer?
        let status = get(&out)
        try check(status)
        guard status == 1, let out else {
            return nil
        }
        return try Outcome(taking: out)
    }
}

/// A terminal state this end settles deliveries with (`Link.settle`): an
/// outcome with, for a rejected one, its condition, for a modified one its
/// flags and annotations. Received, the one non-terminal state, is none of
/// them (`OutcomeKind.named("received")` says why).
public enum Disposition: Sendable, Hashable {
    case accepted
    /// Rejected, with the error condition (an `amqp:` symbol) and
    /// description, nil for none.
    case rejected(condition: String? = nil, description: String? = nil)
    case released
    /// Modified, with its flags (nil leaves the node's own policy in
    /// charge) and annotations.
    case modified(deliveryFailed: Bool? = nil, undeliverableHere: Bool? = nil, messageAnnotations: AMQPMap? = nil)

    /// The outcome kind.
    public var kind: OutcomeKind {
        switch self {
        case .accepted: .accepted
        case .rejected: .rejected
        case .released: .released
        case .modified: .modified
        }
    }

    /// The disposition as the library makes it, read back: the outcome a
    /// peer that settled with it would report.
    public func read() throws -> Outcome {
        try withBuilt { o in
            var copy: OpaquePointer?
            try check(weida_amqp_outcome_copy(o, &copy))
            return try Outcome(taking: made(copy, "outcome"))
        }
    }

    /// Runs `use` with the disposition as a C outcome, dropped after it.
    func withBuilt<T>(_ use: (OpaquePointer) throws -> T) throws -> T {
        var out: OpaquePointer?
        try check(weida_amqp_outcome_new(kind.wire, &out))
        let o = try made(out, "outcome")
        defer { weida_amqp_outcome_drop(o) }
        switch self {
        case .accepted, .released:
            break
        case .rejected(let condition, let description):
            if let condition {
                try Lib.withCString(condition, argument: "the condition") { c in
                    try Lib.withOptionalCString(description, argument: "the description") { d in
                        try check(weida_amqp_outcome_set_error(o, c, d))
                    }
                }
            } else if description != nil {
                throw Lib.inval("a rejection's description needs a condition")
            }
        case .modified(let deliveryFailed, let undeliverableHere, let messageAnnotations):
            try check(weida_amqp_outcome_set_delivery_failed(o, tristate(deliveryFailed)))
            try check(weida_amqp_outcome_set_undeliverable_here(o, tristate(undeliverableHere)))
            if let messageAnnotations {
                let octets = try encodedArgument("the message annotations", .map(messageAnnotations), symbolKeys: true)
                try withBytes(octets) { try check(weida_amqp_outcome_set_message_annotations(o, $0, $1)) }
            }
        }
        return try use(o)
    }
}
