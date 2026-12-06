// The values that cross: a message, what a send did with it, what a
// disconnect discarded, a device's counters and its control words, the socket
// types and the monitor's events. Every one is copied into Swift when the call
// that made it returns; each value read through an out-pointer is read in a
// statement after the call that wrote it.

import CWeida
import Foundation
import WeidaCore

/// One ZeroMQ message: one or more frames, sent and received whole (ZMTP's
/// "all frames or none"). A value handed over whole, where libzmq's
/// `ZMQ_SNDMORE` is a sequence of calls a caller can leave half done.
///
/// A message of no frames does not exist (the smallest is one empty frame,
/// the envelope delimiter): `init(_:)` of an empty array is `EINVAL`.
public struct Multipart: RandomAccessCollection, Hashable, Sendable, CustomStringConvertible {
    /// The frames, in order.
    public let frames: [Data]

    /// `Multipart(first, second, ...)`: at least one frame.
    public init(_ first: Data, _ rest: Data...) {
        frames = [first] + rest
    }

    /// The message of `frames`; `EINVAL` for none.
    public init(_ frames: [Data]) throws {
        guard !frames.isEmpty else {
            throw ZMQError.invalidValue(
                "a message has at least one frame; the smallest one is a single empty frame")
        }
        self.frames = frames
    }

    /// Wraps frames the library produced, one at least.
    init(checked frames: [Data]) {
        self.frames = frames
    }

    public var startIndex: Int { frames.startIndex }
    public var endIndex: Int { frames.endIndex }

    public subscript(position: Int) -> Data {
        frames[position]
    }

    /// Equal to an array of the same frames, which is what makes a test read
    /// as one: `#expect(try await sink.recv() == [Data("task".utf8)])`.
    public static func == (lhs: Multipart, rhs: [Data]) -> Bool {
        lhs.frames == rhs
    }

    public var description: String {
        "Multipart(\(frames.count) frame(s), bytes: [\(frames.map { String($0.count) }.joined(separator: ", "))])"
    }

    /// Copies a received message handle out and drops it.
    init(taking m: OpaquePointer) {
        defer { weida_zmq_message_drop(m) }
        let count = weida_zmq_message_len(m)
        frames = list(count) { index in
            var n = 0
            let data = weida_zmq_message_frame_data(m, index, &n)
            return bytes(data, n)
        }
    }

    /// Runs `body` with a C message handle of the frames, dropped after it.
    /// A send copies the handle, so the message stays the caller's.
    func withCAsync<T>(_ body: (OpaquePointer) async throws -> T) async throws -> T {
        let m = try built()
        defer { weida_zmq_message_drop(m) }
        return try await body(m)
    }

    /// `withC` for a call that does not wait.
    func withC<T>(_ body: (OpaquePointer) throws -> T) throws -> T {
        let m = try built()
        defer { weida_zmq_message_drop(m) }
        return try body(m)
    }

    /// A new C message handle of the frames; the caller drops it.
    private func built() throws -> OpaquePointer {
        var out: OpaquePointer?
        if frames.count == 1 {
            try withBytes(frames[0]) { data, n in try check(weida_zmq_message_single(data, n, &out)) }
            return out!
        }
        try check(weida_zmq_message_new(&out))
        let m = out!
        do {
            for frame in frames {
                try withBytes(frame) { data, n in try check(weida_zmq_message_add_frame(m, data, n)) }
            }
        } catch {
            weida_zmq_message_drop(m)
            throw error
        }
        return m
    }
}

/// What a send did on a socket type that drops rather than blocks (REP,
/// ROUTER and ROUTER's sending half): libzmq reports success for both.
public enum Sent: Sendable, CustomStringConvertible {
    /// The message was queued for its peer.
    case queued
    /// The message was thrown away because the queue was full, the peer was
    /// gone or the routing id unknown; nothing will retry it.
    case dropped

    init(library: Int32) {
        self = library == WEIDA_ZMQ_SENT_QUEUED ? .queued : .dropped
    }

    public var description: String {
        self == .queued ? "queued" : "dropped"
    }
}

/// What a publish reached: a publisher never blocks, so this is the only
/// place the numbers exist.
public struct Published: Hashable, Sendable {
    /// Subscribers whose queue took a copy.
    public let delivered: Int
    /// Subscribers that matched but whose queue was full, so their copy was
    /// dropped.
    public let dropped: Int
    /// Peers whose subscriptions did not match.
    public let unmatched: Int

    init(_ c: weida_zmq_published) {
        delivered = Int(c.delivered)
        dropped = Int(c.dropped)
        unmatched = Int(c.unmatched)
    }
}

/// What a `disconnect` threw away, in messages, in both directions.
public struct Discarded: Hashable, Sendable {
    /// Messages queued for the peer and never sent.
    public let outgoing: Int
    /// Messages received from the peer and never read.
    public let incoming: Int

    init(_ c: weida_zmq_discarded) {
        outgoing = Int(c.outgoing)
        incoming = Int(c.incoming)
    }
}

/// The counters of a device: libzmq's eight (`zmq_proxy_steerable`'s
/// `STATISTICS`) and the messages its sockets refused.
public struct ProxyStatistics: Hashable, Sendable {
    public let frontendMessagesIn: UInt64
    public let frontendBytesIn: UInt64
    public let frontendMessagesOut: UInt64
    public let frontendBytesOut: UInt64
    public let backendMessagesIn: UInt64
    public let backendBytesIn: UInt64
    public let backendMessagesOut: UInt64
    public let backendBytesOut: UInt64
    /// Messages a socket refused with `EINVAL`, `EHOSTUNREACH` or `EAGAIN`,
    /// which are counted and do not end the device; not one of libzmq's
    /// eight, so the reply to `STATISTICS` does not carry it.
    public let refused: UInt64

    init(_ c: weida_zmq_proxy_statistics) {
        frontendMessagesIn = c.frontend_in_messages
        frontendBytesIn = c.frontend_in_bytes
        frontendMessagesOut = c.frontend_out_messages
        frontendBytesOut = c.frontend_out_bytes
        backendMessagesIn = c.backend_in_messages
        backendBytesIn = c.backend_in_bytes
        backendMessagesOut = c.backend_out_messages
        backendBytesOut = c.backend_out_bytes
        refused = c.refused
    }

    /// The counters of a steerable proxy's reply to `STATISTICS` (libzmq's
    /// eight frames of eight octets); what is no such reply is `EINVAL`.
    public init(decoding message: Multipart) throws {
        var out = weida_zmq_proxy_statistics()
        try message.withC { m in try check(weida_zmq_proxy_statistics_decode(m, &out)) }
        self.init(out)
    }
}

/// The words a steerable proxy's control socket takes, each a one-frame
/// message of libzmq's own octets (`weida_zmq_steer_command`).
public enum ProxyControl {
    /// Stops reading both data sockets.
    public static let pause = command(WEIDA_ZMQ_STEER_PAUSE)
    /// Reads them again.
    public static let resume = command(WEIDA_ZMQ_STEER_RESUME)
    /// Ends the device, which returns its counters.
    public static let terminate = command(WEIDA_ZMQ_STEER_TERMINATE)
    /// Asks for the eight counters, which the device answers on the control
    /// socket (`ProxyStatistics(decoding:)`).
    public static let statistics = command(WEIDA_ZMQ_STEER_STATISTICS)

    private static func command(_ steer: Int32) -> Multipart {
        Multipart(Data(String(cString: weida_zmq_steer_command(steer)).utf8))
    }
}

/// The socket type a socket announces in its ZMTP `READY`, with libzmq's
/// `ZMQ_*` number.
public enum SocketType: Int32, Sendable, CaseIterable, CustomStringConvertible {
    case pair = 0
    case pub = 1
    case sub = 2
    case req = 3
    case rep = 4
    case dealer = 5
    case router = 6
    case pull = 7
    case push = 8
    case xpub = 9
    case xsub = 10

    /// libzmq's name of the type: `"PAIR"`, `"XPUB"`.
    public var name: String {
        switch self {
        case .pair: "PAIR"
        case .pub: "PUB"
        case .sub: "SUB"
        case .req: "REQ"
        case .rep: "REP"
        case .dealer: "DEALER"
        case .router: "ROUTER"
        case .pull: "PULL"
        case .push: "PUSH"
        case .xpub: "XPUB"
        case .xsub: "XSUB"
        }
    }

    public var description: String {
        name
    }
}

/// libzmq's `ZMQ_EVENT_*` bits: a monitor's mask, and the one bit each
/// event is.
public struct MonitorEvents: OptionSet, Hashable, Sendable {
    public let rawValue: UInt16

    public init(rawValue: UInt16) {
        self.rawValue = rawValue
    }

    /// An outbound connection was established.
    public static let connected = MonitorEvents(rawValue: UInt16(WEIDA_ZMQ_EVENT_CONNECTED))
    /// A connect could not complete at once.
    public static let connectDelayed = MonitorEvents(rawValue: UInt16(WEIDA_ZMQ_EVENT_CONNECT_DELAYED))
    /// A connect attempt failed; the value is the next interval in ms.
    public static let connectRetried = MonitorEvents(rawValue: UInt16(WEIDA_ZMQ_EVENT_CONNECT_RETRIED))
    /// An endpoint was bound.
    public static let listening = MonitorEvents(rawValue: UInt16(WEIDA_ZMQ_EVENT_LISTENING))
    /// A bind was refused.
    public static let bindFailed = MonitorEvents(rawValue: UInt16(WEIDA_ZMQ_EVENT_BIND_FAILED))
    /// An inbound connection was accepted.
    public static let accepted = MonitorEvents(rawValue: UInt16(WEIDA_ZMQ_EVENT_ACCEPTED))
    /// An accept was refused.
    public static let acceptFailed = MonitorEvents(rawValue: UInt16(WEIDA_ZMQ_EVENT_ACCEPT_FAILED))
    /// A connection was closed by this side.
    public static let closed = MonitorEvents(rawValue: UInt16(WEIDA_ZMQ_EVENT_CLOSED))
    /// libzmq's event of a failed close; this library never publishes it.
    public static let closeFailed = MonitorEvents(rawValue: UInt16(WEIDA_ZMQ_EVENT_CLOSE_FAILED))
    /// An established connection ended.
    public static let disconnected = MonitorEvents(rawValue: UInt16(WEIDA_ZMQ_EVENT_DISCONNECTED))
    /// No further events will arrive.
    public static let monitorStopped = MonitorEvents(rawValue: UInt16(WEIDA_ZMQ_EVENT_MONITOR_STOPPED))
    /// The handshake failed for a reason that is neither the protocol nor
    /// authentication.
    public static let handshakeFailedNoDetail = MonitorEvents(
        rawValue: UInt16(WEIDA_ZMQ_EVENT_HANDSHAKE_FAILED_NO_DETAIL))
    /// Messages may flow.
    public static let handshakeSucceeded = MonitorEvents(rawValue: UInt16(WEIDA_ZMQ_EVENT_HANDSHAKE_SUCCEEDED))
    /// The peer violated ZMTP.
    public static let handshakeFailedProtocol = MonitorEvents(
        rawValue: UInt16(WEIDA_ZMQ_EVENT_HANDSHAKE_FAILED_PROTOCOL))
    /// A ZAP handler or a mechanism refused the connection.
    public static let handshakeFailedAuth = MonitorEvents(rawValue: UInt16(WEIDA_ZMQ_EVENT_HANDSHAKE_FAILED_AUTH))
    /// Every event (`ZMQ_EVENT_ALL`).
    public static let all = MonitorEvents(rawValue: UInt16(WEIDA_ZMQ_EVENTS_ALL))

    /// libzmq's name of each event bit without the `ZMQ_EVENT_` prefix.
    static let names: [UInt16: String] = [
        connected.rawValue: "CONNECTED",
        connectDelayed.rawValue: "CONNECT_DELAYED",
        connectRetried.rawValue: "CONNECT_RETRIED",
        listening.rawValue: "LISTENING",
        bindFailed.rawValue: "BIND_FAILED",
        accepted.rawValue: "ACCEPTED",
        acceptFailed.rawValue: "ACCEPT_FAILED",
        closed.rawValue: "CLOSED",
        closeFailed.rawValue: "CLOSE_FAILED",
        disconnected.rawValue: "DISCONNECTED",
        monitorStopped.rawValue: "MONITOR_STOPPED",
        handshakeFailedNoDetail.rawValue: "HANDSHAKE_FAILED_NO_DETAIL",
        handshakeSucceeded.rawValue: "HANDSHAKE_SUCCEEDED",
        handshakeFailedProtocol.rawValue: "HANDSHAKE_FAILED_PROTOCOL",
        handshakeFailedAuth.rawValue: "HANDSHAKE_FAILED_AUTH",
    ]
}

/// One `ZMQ_EVENT_*`, typed.
public struct MonitorEvent: Hashable, Sendable, CustomStringConvertible {
    /// The event's bit.
    public let id: MonitorEvents
    /// The endpoint the event is about, as the application named it.
    public let endpoint: String
    /// Why it failed, for the events that are failures; empty otherwise
    /// (libzmq's wire form carries a number there; the words are what a log
    /// needs).
    public let reason: String
    /// libzmq's value field: the retry interval in milliseconds for
    /// `connectRetried`, zero elsewhere.
    public let value: UInt32

    public init(id: MonitorEvents, endpoint: String, reason: String = "", value: UInt32 = 0) {
        self.id = id
        self.endpoint = endpoint
        self.reason = reason
        self.value = value
    }

    /// libzmq's name without the prefix: `"CONNECTED"`, `"ACCEPTED"`.
    public var name: String {
        MonitorEvents.names[id.rawValue] ?? "EVENT_0x\(String(id.rawValue, radix: 16))"
    }

    public var description: String {
        reason.isEmpty ? "MonitorEvent(\(name) \(endpoint))" : "MonitorEvent(\(name) \(endpoint): \(reason))"
    }

    /// Copies an event handle out and drops it.
    init(taking e: OpaquePointer) {
        defer { weida_zmq_monitor_event_drop(e) }
        id = MonitorEvents(rawValue: weida_zmq_monitor_event_id(e))
        var n = 0
        let endpoint = weida_zmq_monitor_event_endpoint(e, &n)
        self.endpoint = string(endpoint, n) ?? ""
        let reason = weida_zmq_monitor_event_reason(e, &n)
        self.reason = string(reason, n) ?? ""
        value = weida_zmq_monitor_event_value(e)
    }

    /// The event of libzmq's two-frame `inproc://` form (`serve_pair`'s,
    /// what the zguide's Espresso recipe reads); what is no such message is
    /// `EINVAL`.
    public init(decoding message: Multipart) throws {
        var out: OpaquePointer?
        try message.withC { m in try check(weida_zmq_monitor_event_decode(m, &out)) }
        self.init(taking: out!)
    }
}
