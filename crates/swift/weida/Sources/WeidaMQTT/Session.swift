import CWeida
import Foundation
import WeidaCore

/// The client half of an MQTT session, held by the caller: 4.1's
/// client-side session state, the unacknowledged QoS 1 and 2 exchanges and a
/// mirror of the subscriptions. It outlives every connection made on it
/// (`Context.connect(_:session:options:authenticator:)`), which is what
/// makes a reconnect a resumption.
///
/// It is in memory: a process that restarts and reconnects with Clean Start
/// 0 to a broker that kept its half is told Session Present 1 with nothing
/// here to match, which fails the connect with `.sessionPresentWithoutState`.
///
/// It shares its state with a connection that runs on it, so reading it
/// while connected reads the live state. Once closed, every getter and
/// method throws `.closed`.
public final class Session: Sendable, CustomStringConvertible {
    let handle: Handle

    init(_ pointer: OpaquePointer?) {
        handle = Handle(pointer) { weida_mqtt_session_drop($0) }
    }

    /// A session keyed by `clientID`, with the limits (`receiveMaximum` and
    /// the queues) of `options`, which should be the options its
    /// connections use. The limits are validated here.
    public convenience init(_ clientID: String, options: ConnectOptions = ConnectOptions()) throws {
        let limits = try options.limits()
        defer { weida_mqtt_limits_drop(limits) }
        try check(weida_mqtt_limits_validate(limits))
        var out: OpaquePointer?
        try Lib.withCString(clientID, argument: "the client ID") {
            try check(weida_mqtt_session_new($0, limits, &out))
        }
        self.init(out)
    }

    /// The Client Identifier the session is keyed by.
    public var clientID: String {
        get throws {
            try handle.call { s in
                var n = 0
                let id = weida_mqtt_session_client_id(s, &n)
                return string(id, n) ?? ""
            }
        }
    }

    /// The number of unacknowledged QoS 1 and 2 exchanges: the whole of
    /// 4.1's client-side session state.
    public var inFlight: Int {
        get throws { try handle.call { weida_mqtt_session_in_flight($0) } }
    }

    /// The number of received QoS 2 identifiers awaiting their PUBREL.
    public var awaitingPubrel: Int {
        get throws { try handle.call { weida_mqtt_session_awaiting_pubrel($0) } }
    }

    /// Whether there is nothing to resume: no unacknowledged outbound
    /// message and no unreleased inbound QoS 2 identifier.
    public var isEmpty: Bool {
        get throws { try handle.call { weida_mqtt_session_is_empty($0) == 1 } }
    }

    /// This client's own declared Receive Maximum, a different number from
    /// `sendQuota`, which the server's does not overwrite (3.1.2.11.3
    /// against 3.2.2.3.3).
    public var receiveMaximum: UInt16 {
        get throws { try handle.call { weida_mqtt_session_receive_maximum($0) } }
    }

    /// How many more QoS 1 or 2 publishes may be in flight before the next
    /// one stalls: the smaller of the server's Receive Maximum (this
    /// client's own until a CONNACK declared one) and the library's
    /// in-flight ceiling (`ConnectOptions.maxInflight`, 1024 by default),
    /// minus what is outstanding.
    public var sendQuota: UInt16 {
        get throws { try handle.call { weida_mqtt_session_send_quota($0) } }
    }

    /// The filters this session believes it is subscribed to, as the
    /// SUBACKs left them: a mirror, not an authority (4.1 lists
    /// subscriptions under the server's half), kept so that a client can
    /// tell which of its filters a delivery matched where the server sends
    /// no Subscription Identifier.
    public var subscriptions: [SubscriptionRecord] {
        get throws {
            let snapshot = try handle.call { s in
                var out: OpaquePointer?
                try check(weida_mqtt_session_subscriptions(s, &out))
                return out
            }
            return try SubscriptionRecord.taking(made(snapshot))
        }
    }

    /// Which of the session's filters select `topic`: MQTT's matcher run
    /// locally, the answer to a server that sends no Subscription
    /// Identifiers. More than one may match.
    public func matching(_ topic: String) throws -> [String] {
        try subscriptions.map(\.filter).filter { try matches($0, topic) }
    }

    /// Throws the whole session away, as Clean Start 1 does before
    /// connecting.
    public func clear() throws {
        try handle.call { try check(weida_mqtt_session_clear($0)) }
    }

    /// Releases the caller's reference; a connection running on the session
    /// keeps its state.
    public func close() {
        handle.close()
    }

    public var description: String {
        guard let id = try? clientID, let count = try? inFlight else {
            return "Session(closed)"
        }
        return "Session(clientID: \"\(id)\", inFlight: \(count))"
    }
}

/// The handle a successful call wrote, which the library promises; an
/// EINVAL naming it where it is NULL all the same.
func made(_ pointer: OpaquePointer?, _ what: String = "a handle") throws -> OpaquePointer {
    guard let pointer else {
        throw Lib.inval("weida_mqtt returned no \(what)")
    }
    return pointer
}
