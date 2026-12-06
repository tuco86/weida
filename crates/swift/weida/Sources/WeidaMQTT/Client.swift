import CWeida
import Foundation
import os
import WeidaCore

/// What became of the session at the CONNACK.
public enum Resumption: Int32, Sendable, CaseIterable {
    /// The server had the session and this client resumed it.
    case resumed = 0
    /// A new session.
    case fresh = 1
    /// The client held a session the server no longer had, so it was
    /// discarded.
    case discarded = 2
}

/// The application's end of one connection: its operations, each waiting
/// for its acknowledgement, and what the server declared in CONNACK, copied
/// out when the connection was made (it does not change while the
/// connection lives, and reading it never waits on an operation in
/// progress).
///
/// Closing the client closes its authenticator, and every operation waiting
/// on it throws `.closed`. A cancelled operation is dropped: a publish not
/// yet on the wire is withdrawn, one on the wire is session state and runs
/// to its end, retransmitted on the next connection; the caller only stops
/// waiting.
public final class Client: Sendable, CustomStringConvertible {
    let handle: Handle
    private let authenticator: Authenticator?
    private let own: OSAllocatedUnfairLock<Session?>

    /// The Client Identifier in force: the one sent, or the one the server
    /// assigned to an empty one ([MQTT-3.1.3-6]).
    public let clientID: String
    /// The CONNACK's Session Present.
    public let sessionPresent: Bool
    /// Whether the transport is TLS: the User Name, the Password and the
    /// Authentication Data travel in the CONNECT, so this is what protected
    /// them.
    public let isEncrypted: Bool
    /// The keep-alive interval in force, the client's or the server's
    /// Server Keep Alive where it sent one ([MQTT-3.2.2-21]); nil when the
    /// mechanism is off.
    public let keepAlive: Duration?
    /// What became of the session at the CONNACK.
    public let resumption: Resumption
    /// The CONNACK's Response Information; nil when the server offered none.
    public let responseInformation: String?
    /// Everything the server declared in CONNACK, the protocol's defaults
    /// applied to what it left out.
    public let server: ServerLimits

    /// Takes a connected client, copies out its declarations and takes the
    /// authenticator for the connection's lifetime. Throws, dropping the
    /// client, when the server's limits cannot be read.
    init(_ c: OpaquePointer, session: Session?, authenticator: Authenticator?) throws {
        handle = Handle(c) { weida_mqtt_client_drop($0) }
        self.authenticator = authenticator
        own = OSAllocatedUnfairLock(initialState: session)
        var n = 0
        let id = weida_mqtt_client_client_id(c, &n)
        clientID = string(id, n) ?? ""
        sessionPresent = weida_mqtt_client_session_present(c) == 1
        isEncrypted = weida_mqtt_client_is_encrypted(c) == 1
        keepAlive = present(UInt64(0)) { weida_mqtt_client_keep_alive_us(c, $0) }.map(micros)
        resumption = Resumption(rawValue: weida_mqtt_client_resumption(c)) ?? .fresh
        let information = weida_mqtt_client_response_information(c, &n)
        responseInformation = string(information, n)
        var limits: OpaquePointer?
        try check(weida_mqtt_client_server_limits(c, &limits))
        server = ServerLimits(taking: try made(limits, "server limits"))
        if let authenticator {
            handle.attach(authenticator.queue.handle)
        }
    }

    /// A Response Topic under the namespace the server offered (Response
    /// Information, which `ConnectOptions.requestResponseInformation` asks
    /// for) with `suffix`; nil where it offered none: without it there is no
    /// way to learn which topics this client may reply on, and inventing one
    /// would invent a namespace the server never granted. `.invalidTopic`
    /// for a suffix that makes no Topic Name.
    public func responseTopic(_ suffix: String = "") throws -> String? {
        try Lib.withCString(suffix, argument: "the suffix") { csuffix in
            try handle.call { c in
                var out: OpaquePointer?
                let status = weida_mqtt_client_response_topic(c, csuffix, &out)
                try check(status)
                guard status == 1 else {
                    return nil
                }
                return takeString(out, data: weida_mqtt_text_data, drop: weida_mqtt_text_drop)
            }
        }
    }

    /// The session this connection runs on: the one given to `connect`, or
    /// the connection's own, a handle sharing its state, which a later
    /// connect resumes. The same `Session` on every call.
    public var session: Session {
        get throws {
            try own.withLock { cached in
                if let cached {
                    return cached
                }
                let made = try handle.call { c in
                    var out: OpaquePointer?
                    try check(weida_mqtt_client_session(c, &out))
                    return out
                }
                let session = Session(made)
                cached = session
                return session
            }
        }
    }

    /// The session's mirror of its subscriptions (`Session.subscriptions`).
    public var subscriptions: [SubscriptionRecord] {
        get throws {
            let snapshot = try handle.call { c in
                var out: OpaquePointer?
                try check(weida_mqtt_client_subscriptions(c, &out))
                return out
            }
            return try SubscriptionRecord.taking(made(snapshot))
        }
    }

    /// Publishes `message`, which is copied, and returns when the hop
    /// certified what it is going to: QoS 0 at once (`.sent`), QoS 1 on the
    /// PUBACK (`.acknowledged`), QoS 2 on the PUBCOMP (`.complete`) or early
    /// on a PUBREC of 0x80 or above (`.refused`, which is no error). A spent
    /// send quota stalls the publish rather than exceeding it
    /// ([MQTT-4.9.0-2]). A QoS or RETAIN the server declared unavailable is
    /// refused before the wire with the kind of the code it would have sent
    /// (`.retainNotSupported`, ...).
    public func publish(_ message: Message) async throws -> Completion {
        let built = try message.build()
        defer { weida_mqtt_message_drop(built) }
        var op: OpaquePointer?
        try handle.call { try check(weida_mqtt_client_publish($0, built, &op)) }
        defer { weida_mqtt_client_publish_op_drop(op) }
        return try await Lib.wait(owner: handle, fd: { _, fd in weida_mqtt_client_publish_op_fd(op, fd) }) {
            var kind: Int32 = 0
            var reason: Int32 = -1
            let status = weida_mqtt_client_publish_op_wait(op, 0, &kind, &reason)
            return try pending(status).map { _ in Completion(library: kind, reason: reason) }
        }
    }

    /// Subscribes and returns on the SUBACK with one code per filter, in the
    /// order the filters were sent ([MQTT-3.9.3-1]): 0, 1 or 2 the granted
    /// maximum QoS, which may be less than asked for, 0x80 and above a
    /// refusal of that filter, which leaves the others granted. With a
    /// `subscriptionID` (1 to 268,435,455), it comes back on every delivery
    /// the filters cause ([MQTT-3.3.4-4]). A filter the grammar forbids is
    /// refused before the wire (`.invalidTopic`), and so is a SUBSCRIBE of
    /// no filter and an identifier out of range (`.configuration`).
    public func subscribe(_ subscriptions: [Subscription], subscriptionID: UInt32? = nil) async throws -> [UInt8] {
        var built: [OpaquePointer?] = []
        defer { built.forEach { weida_mqtt_subscription_drop($0) } }
        for subscription in subscriptions {
            built.append(try subscription.build())
        }
        var op: OpaquePointer?
        try handle.call { c in
            try built.withUnsafeBufferPointer { array in
                if let subscriptionID {
                    try check(weida_mqtt_client_subscribe_with(c, array.baseAddress, array.count, Int64(subscriptionID), &op))
                } else {
                    try check(weida_mqtt_client_subscribe(c, array.baseAddress, array.count, &op))
                }
            }
        }
        defer { weida_mqtt_client_subscribe_op_drop(op) }
        let codes: OpaquePointer = try await Lib.wait(owner: handle, fd: { _, fd in weida_mqtt_client_subscribe_op_fd(op, fd) }) {
            var out: OpaquePointer?
            let status = weida_mqtt_client_subscribe_op_wait(op, 0, &out)
            return try pending(status).map { _ in out! }
        }
        return takeCodes(codes)
    }

    /// Unsubscribes and returns on the UNSUBACK with one code per filter;
    /// 0x11 No subscription existed is a success. A server that answers with
    /// another number of codes than filters is
    /// `.acknowledgementLengthMismatch` rather than a guess at which code is
    /// whose.
    public func unsubscribe(_ filters: [String]) async throws -> [UInt8] {
        var op: OpaquePointer?
        try Lib.withCStrings(filters, argument: "a filter") { array, count in
            try handle.call { try check(weida_mqtt_client_unsubscribe($0, array, count, &op)) }
        }
        defer { weida_mqtt_client_unsubscribe_op_drop(op) }
        let codes: OpaquePointer = try await Lib.wait(owner: handle, fd: { _, fd in weida_mqtt_client_unsubscribe_op_fd(op, fd) }) {
            var out: OpaquePointer?
            let status = weida_mqtt_client_unsubscribe_op_wait(op, 0, &out)
            return try pending(status).map { _ in out! }
        }
        return takeCodes(codes)
    }

    /// Sends a DISCONNECT and closes the connection; the events end in order
    /// after it. `reasonCode` `normalDisconnection` tells the server to
    /// discard the Will ([MQTT-3.14.4-3]), `disconnectWithWillMessage` asks
    /// for it anyway; a byte that is no DISCONNECT code is refused before
    /// anything starts. `sessionExpiry` revises the Session Expiry Interval
    /// at close (3.14.2.2.2), nil leaves it; zero is what a client that is
    /// finished says, so a session it will not return to is not orphaned.
    public func disconnect(_ reasonCode: UInt8 = normalDisconnection, sessionExpiry: Duration? = nil) async throws {
        guard MQTTError.disconnectKinds[Int32(reasonCode)] != nil else {
            throw Lib.inval("0x\(hex(reasonCode)) is not a DISCONNECT reason code (3.14.2.1)")
        }
        let expiry = try Lib.optionalMillis(sessionExpiry, argument: "sessionExpiry")
        var op: OpaquePointer?
        try handle.call { c in
            if sessionExpiry == nil {
                try check(weida_mqtt_client_disconnect(c, Int32(reasonCode), &op))
            } else {
                try check(weida_mqtt_client_disconnect_with(c, Int32(reasonCode), expiry, &op))
            }
        }
        defer { weida_mqtt_client_disconnect_op_drop(op) }
        _ = try await Lib.wait(owner: handle, fd: { _, fd in weida_mqtt_client_disconnect_op_fd(op, fd) }) {
            try pending(weida_mqtt_client_disconnect_op_wait(op, 0))
        }
    }

    /// Sends a PINGREQ now, whatever the keep-alive timer thinks, and returns
    /// on the PINGRESP.
    public func ping() async throws {
        var op: OpaquePointer?
        try handle.call { try check(weida_mqtt_client_ping($0, &op)) }
        defer { weida_mqtt_client_ping_op_drop(op) }
        _ = try await Lib.wait(owner: handle, fd: { _, fd in weida_mqtt_client_ping_op_fd(op, fd) }) {
            try pending(weida_mqtt_client_ping_op_wait(op, 0))
        }
    }

    /// Re-authenticates on the live connection ([MQTT-4.12.1-1]), asking the
    /// connection's authenticator again; its first request is a challenge
    /// with no data. `.configuration` where the connection named no
    /// `authenticationMethod`; `.authenticationFailed`, with the
    /// authenticator's `cause`, when a round is refused, which closes the
    /// connection ([MQTT-4.12.1-2]).
    public func reauthenticate() async throws {
        var op: OpaquePointer?
        try handle.call { try check(weida_mqtt_client_reauthenticate($0, &op)) }
        defer { weida_mqtt_client_reauthenticate_op_drop(op) }
        do {
            _ = try await Lib.wait(owner: handle, fd: { _, fd in weida_mqtt_client_reauthenticate_op_fd(op, fd) }) {
                try pending(weida_mqtt_client_reauthenticate_op_wait(op, 0))
            }
        } catch {
            throw authenticator?.caused(error) ?? error
        }
    }

    /// Releases the client and its authenticator; every operation waiting
    /// on it throws `.closed`. `disconnect` first for an orderly end.
    public func close() {
        handle.close()
    }

    public var description: String {
        "Client(clientID: \"\(clientID)\", sessionPresent: \(sessionPresent))"
    }
}
