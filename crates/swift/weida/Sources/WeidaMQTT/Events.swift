import CWeida
import Foundation
import WeidaCore

/// One event of a connection other than its end, copied out when it
/// arrived.
public enum Event: Sendable, CustomStringConvertible {
    /// A delivery.
    case delivered(Delivery)
    /// An exchange resumed from an earlier connection completing, which has
    /// no publish left to return to: its original Packet Identifier and
    /// what its hop certified.
    case completed(packetID: UInt16, Completion)
    /// A message the session held from an earlier connection that no longer
    /// fits what the server accepts, which the library gave up: its
    /// original Packet Identifier and why.
    case abandoned(packetID: UInt16, cause: MQTTError)

    public var description: String {
        switch self {
        case .delivered(let delivery): "Event(delivered, \(delivery))"
        case .completed(let id, let completion): "Event(completed, \(id), \(completion))"
        case .abandoned(let id, let cause): "Event(abandoned, \(id), \(cause))"
        }
    }
}

/// The stream of what arrived on one connection: deliveries, the
/// completions of exchanges resumed from an earlier connection, the stored
/// messages the library gave up, and the end.
///
/// `for try await delivery in events` yields the deliveries and ends at the
/// orderly end (a DISCONNECT of this client); the connection ending for
/// another reason throws it, a server's DISCONNECT as `.serverDisconnected`
/// of the kind of its reason code, the distinction MQTT 5 exists to make.
/// `nextEvent()` and `all` yield every event.
///
/// Taking an event is what makes room for the next: the connection stops
/// reading its socket while `ConnectOptions.incomingQueue` events wait. A
/// QoS 1 and 2 delivery is acknowledged once it is queued here. A cancelled
/// take loses nothing: its last attempt returns what arrived in that
/// instant, and otherwise the next take gets it. Several tasks may take from
/// one `Events`; each event goes to one of them.
public final class Events: AsyncSequence, Sendable, CustomStringConvertible {
    public typealias Element = Delivery

    let handle: Handle

    init(_ pointer: OpaquePointer?) {
        handle = Handle(pointer) { weida_mqtt_events_drop($0) }
    }

    /// The next delivery, nil once the connection ended in order and every
    /// delivery was taken; the failure that ended it otherwise. The
    /// `.completed` and `.abandoned` events are not deliveries: `next()`
    /// skips them, `nextEvent()` returns them.
    public func next() async throws -> Delivery? {
        while true {
            switch try await take() {
            case .event(.delivered(let delivery)):
                return delivery
            case .event:
                continue
            case .ended(let failure) where failure.code == .notConnected:
                return nil
            case .ended(let failure):
                throw failure
            case .end:
                return nil
            }
        }
    }

    /// The next event of any kind. The connection's end is an error,
    /// `.notConnected` for an orderly one and the server's DISCONNECT as in
    /// `next()`, so a caller that only waited for events does not lose its
    /// reason code; after it, nil.
    public func nextEvent() async throws -> Event? {
        switch try await take() {
        case .event(let event):
            return event
        case .ended(let failure):
            throw failure
        case .end:
            return nil
        }
    }

    /// Every event, over `nextEvent()`: it ends at the orderly end and
    /// throws the failure that ended the connection otherwise. Leaving the
    /// loop loses nothing and leaves the events usable.
    public var all: AsyncThrowingStream<Event, any Error> {
        stream { [self] in
            switch try await take() {
            case .event(let event):
                return event
            case .ended(let failure) where failure.code == .notConnected:
                return nil
            case .ended(let failure):
                throw failure
            case .end:
                return nil
            }
        }
    }

    /// The deliveries, over `next()`. Leaving the loop loses nothing and
    /// leaves the events usable.
    public func makeAsyncIterator() -> AsyncThrowingStream<Delivery, any Error>.Iterator {
        stream { [self] in try await next() }.makeAsyncIterator()
    }

    /// Releases the events: the connection's event queue is closed, and
    /// every take waiting on it throws `.closed`.
    public func close() {
        handle.close()
    }

    public var description: String {
        "Events()"
    }

    /// What one take yields: an event, the connection's end with its error,
    /// or the end of the events after it.
    enum Taken: Sendable {
        case event(Event)
        case ended(MQTTError)
        case end
    }

    func take() async throws -> Taken {
        try await handle.take(fd: weida_mqtt_events_fd) { e in
            var out: OpaquePointer?
            guard try pending(weida_mqtt_events_next(e, 0, &out)) != nil else {
                return nil
            }
            guard let event = out else {
                return .end
            }
            return Events.decode(event)
        }
    }

    /// Copies an event out and drops it.
    static func decode(_ e: OpaquePointer) -> Taken {
        defer { weida_mqtt_event_drop(e) }
        let kind = weida_mqtt_event_kind(e)
        switch kind {
        case WEIDA_MQTT_EVENT_DELIVERED:
            var out: OpaquePointer?
            let status = weida_mqtt_event_take_delivery(e, &out)
            if status < 0 {
                return .ended(MQTTError(status: status))
            }
            guard let delivery = out else {
                return .ended(Lib.inval("weida_mqtt returned no delivery"))
            }
            return .event(.delivered(Delivery(taking: delivery)))
        case WEIDA_MQTT_EVENT_COMPLETED:
            let id = present(UInt16(0)) { weida_mqtt_event_packet_id(e, $0) } ?? 0
            var completion: Int32 = 0
            var reason: Int32 = -1
            _ = weida_mqtt_event_completion(e, &completion, &reason)
            return .event(.completed(packetID: id, Completion(library: completion, reason: reason)))
        case WEIDA_MQTT_EVENT_ABANDONED:
            let id = present(UInt16(0)) { weida_mqtt_event_packet_id(e, $0) } ?? 0
            let code = MQTTError.Code(rawValue: weida_mqtt_event_error_code(e))
            return .event(.abandoned(packetID: id, cause: failure(of: e, code)))
        case WEIDA_MQTT_EVENT_DISCONNECTED:
            let raw = weida_mqtt_event_error_code(e)
            return .ended(failure(of: e, raw == 0 ? .notConnected : MQTTError.Code(rawValue: raw)))
        default:
            // A kind this library added and this package does not know:
            // reported as such rather than mapped onto one of the above.
            return .ended(
                MQTTError(
                    code: .configuration, reason: -1,
                    message: "this package does not know the event kind \(kind); WeidaMQTT is older than libweida_mqtt"))
        }
    }

    /// The error an event carries, of `code`.
    private static func failure(of e: OpaquePointer, _ code: MQTTError.Code) -> MQTTError {
        var n = 0
        let text = weida_mqtt_event_error_message(e, &n)
        let message = string(text, n) ?? ""
        return MQTTError(
            code: code, reason: weida_mqtt_event_error_reason(e), message: message,
            osCode: weida_mqtt_event_error_os_code(e))
    }
}
