import CWeida
import WeidaCore

/// One session: the two channel numberings and the window the links on it
/// ride on. It carries the frame half of AMQP's flow control, and every link
/// on it competes for that window, so a caller that wants two independent
/// windows begins two sessions.
///
/// Its reads (`incomingChannel`, `windows`, `state`, `maySend`) answer while
/// an operation of the session (an attach, a flow, an end) runs by waiting
/// for it to end: the library lends the session to one at a time. `close()`
/// releases the handle; the AMQP end is `end`.
public final class Session: Sendable, CustomStringConvertible {
    let handle: Handle
    /// The connection the session was begun on.
    public let connection: Connection
    /// The channel this session writes into every frame it sends.
    public let outgoingChannel: UInt16

    init(_ s: OpaquePointer, connection: Connection) {
        outgoingChannel = weida_amqp_session_outgoing_channel(s)
        handle = Handle(s) { weida_amqp_session_drop($0) }
        self.connection = connection
    }

    /// The channel the peer writes into every frame it sends (a different
    /// number in general), nil before its begin arrived.
    public func incomingChannel() async throws -> UInt16? {
        try await handle.access { s in
            var out: UInt16 = 0
            let status = weida_amqp_session_incoming_channel(s, &out)
            guard try pending(status) != nil else {
                return nil
            }
            return .some(status == 1 ? out : nil)
        }
    }

    /// A snapshot of the session's six flow-control variables.
    public func windows() async throws -> Windows {
        try await handle.access { s in
            var out: OpaquePointer?
            let status = weida_amqp_session_windows(s, &out)
            guard try pending(status) != nil else {
                return nil
            }
            return try Windows(taking: made(out, "windows"))
        }
    }

    /// Where the session is.
    public func state() async throws -> SessionState {
        try await handle.access { s in
            var out: OpaquePointer?
            let status = weida_amqp_session_get_state(s, &out)
            guard try pending(status) != nil else {
                return nil
            }
            return try SessionState(taking: made(out, "session state"))
        }
    }

    /// Whether the session window has room for a frame.
    public func maySend() async throws -> Bool {
        try await handle.access { s in
            try pending(weida_amqp_session_may_send(s)).map { $0 == 1 }
        }
    }

    /// Attaches a link named `name` in `role`, returning once the peer's
    /// answering attach arrived: until then nothing is known about what the
    /// peer created. `address` names the terminus of this end (a sender's
    /// target, a receiver's source); nil for none (a sender's anonymous
    /// terminus: each message then carries its `to`). `options` give whole
    /// termini and the rest; they are built and validated before anything
    /// starts.
    public func attach(
        _ name: String,
        _ role: Role,
        address: String? = nil,
        options: AttachOptions = AttachOptions()
    ) async throws -> Link {
        let link: OpaquePointer = try await options.withBuilt(name, role, address: address) { o in
            try start(handle) { weida_amqp_session_attach($0, o, $1) }
        }.finish(fd: weida_amqp_session_attach_op_fd, drop: weida_amqp_session_attach_op_drop) { op in
            var out: OpaquePointer?
            let status = weida_amqp_session_attach_op_wait(op, 0, &out)
            guard try pending(status) != nil else {
                return nil
            }
            return try made(out, "link")
        }
        return Link(link, session: self)
    }

    /// Replenishes the session's incoming window and tells the peer
    /// (asking for its flow back with `echo`). The window shrinks as
    /// transfer frames arrive and grows only when the receiver says so: this
    /// is the saying so.
    public func flow(echo: Bool = false) async throws {
        _ = try await start(handle) { weida_amqp_session_flow($0, echo ? 1 : 0, $1) }
            .finish(fd: weida_amqp_session_flow_op_fd, drop: weida_amqp_session_flow_op_drop) {
                try pending(weida_amqp_session_flow_op_wait($0, 0))
            }
    }

    /// Ends the session and returns once the peer's end answered it; with a
    /// `condition` (an `amqp:` symbol) and `description` the end carries
    /// that error. Idempotent.
    public func end(condition: String? = nil, description: String? = nil) async throws {
        let op = try Lib.withOptionalCString(condition, argument: "the condition") { c in
            try Lib.withOptionalCString(description, argument: "the description") { d in
                try start(handle) { weida_amqp_session_end($0, c, d, $1) }
            }
        }
        _ = try await op.finish(fd: weida_amqp_session_end_op_fd, drop: weida_amqp_session_end_op_drop) {
            try pending(weida_amqp_session_end_op_wait($0, 0))
        }
    }

    /// The session's next event: its end, with the condition the peer's
    /// end carried (or, for a session that ended with its connection, the
    /// connection's); nil after the last. A take whose task is cancelled
    /// loses nothing: its last attempt returns what arrived in that
    /// instant, and otherwise the take stays in flight in the library.
    public func nextEvent() async throws -> SessionEvent? {
        let taken: Taken<SessionEvent> = try await handle.take(fd: weida_amqp_session_events_fd) { s in
            var out: OpaquePointer?
            let status = weida_amqp_session_next_event(s, 0, &out)
            guard try pending(status) != nil else {
                return nil
            }
            guard let out else {
                return .end
            }
            return .item(try SessionEvent(taking: out))
        }
        return taken.item
    }

    /// The session's events, over `nextEvent()`: the stream ends after the
    /// last and throws the failure that ended a take otherwise.
    public var events: AsyncThrowingStream<SessionEvent, any Error> {
        stream { [self] in try await nextEvent() }
    }

    /// Releases the caller's reference to the session now: every wait on
    /// it throws `.closed`, every later call too. Links made from it keep it
    /// (R13); the AMQP end is `end`.
    public func close() {
        handle.close()
    }

    public var description: String {
        "Session(channel: \(outgoingChannel))"
    }
}

/// What one take yields: an item, or the end after the last.
enum Taken<T: Sendable>: Sendable {
    case item(T)
    case end

    var item: T? {
        if case .item(let value) = self {
            return value
        }
        return nil
    }
}

/// An op the target started on a handle that the op holds (a session's or
/// a link's), counted for the reads that wait for it (`Handle.access`)
/// until it is finished.
struct Started: @unchecked Sendable {
    let handle: Handle
    let op: OpaquePointer
    let mark: OpMark

    /// Waits for the op with `wait` (one try with `timeout_ms = 0`, nil for
    /// "not yet") and drops it with `drop`, which cancels it when it did not
    /// finish. Closing the handle ends the wait with `.closed`; cancelling
    /// the task ends it after one last attempt.
    func finish<R>(
        fd: (OpaquePointer?, UnsafeMutablePointer<Int64>?) -> Int32,
        drop: (OpaquePointer?) -> Void,
        _ wait: (OpaquePointer) throws -> R?
    ) async throws -> R {
        defer {
            drop(op)
            mark.end()
        }
        return try await Lib.wait(owner: handle, fd: { _, out in fd(op, out) }) { try wait(op) }
    }
}

/// Starts an op on `handle` with `call` (the C start function, given the
/// handle's pointer and the op's out-pointer) under its lock, marked for
/// the reads that wait for it.
func start(_ handle: Handle, _ call: (OpaquePointer, UnsafeMutablePointer<OpaquePointer?>) -> Int32) throws -> Started {
    let mark = handle.opStarted()
    var out: OpaquePointer?
    do {
        try handle.call { try check(call($0, &out)) }
        return Started(handle: handle, op: try made(out, "op"), mark: mark)
    } catch {
        mark.end()
        throw error
    }
}

/// Where a session is.
public struct SessionState: Sendable, Hashable {
    public var kind: SessionStateKind
    /// Whether links may still be attached and transfers flow.
    public var isUsable: Bool
    /// Whether incoming frames are discarded rather than acted upon (an end
    /// this session sent with an error).
    public var isDiscarding: Bool
    /// A discarding or ended state's condition, nil for none.
    public var condition: Condition?

    init(taking s: OpaquePointer) throws {
        defer { weida_amqp_session_state_drop(s) }
        kind = SessionStateKind(wire: weida_amqp_session_state_kind(s)) ?? .ended
        isUsable = weida_amqp_session_state_is_usable(s) == 1
        isDiscarding = weida_amqp_session_state_is_discarding(s) == 1
        condition = try Condition.taken { weida_amqp_session_state_condition(s, $0) }
    }
}

/// One event of a session: it has one, its end.
public enum SessionEvent: Sendable, Hashable, CustomStringConvertible {
    /// The session ended, with the condition the peer's end carried (nil
    /// for none; a condition a caller gave `end` is not kept).
    case ended(Condition?)

    public var description: String {
        switch self {
        case .ended(let condition): condition.map { "SessionEvent(ended, \($0.text))" } ?? "SessionEvent(ended)"
        }
    }

    init(taking e: OpaquePointer) throws {
        defer { weida_amqp_session_event_drop(e) }
        let kind = weida_amqp_session_event_kind(e)
        guard kind == WEIDA_AMQP_SESSION_EVENT_ENDED else {
            // A kind this library added and this package does not know:
            // reported as such rather than mapped onto the one above.
            throw AMQPError.configuration(
                "this package does not know the session event kind \(kind); WeidaAMQP is older than libweida_amqp")
        }
        self = .ended(try Condition.taken { weida_amqp_session_event_condition(e, $0) })
    }
}

/// The six flow-control variables of a session (Part 2 section 2.5.6), and
/// the questions the library answers from them. `remoteIncomingWindow` at
/// zero is what a stalled sender is waiting for, however much link credit
/// it holds.
public struct Windows: Sendable, Hashable {
    public var nextIncomingID: UInt32
    public var incomingWindow: UInt32
    public var nextOutgoingID: UInt32
    public var outgoingWindow: UInt32
    public var remoteIncomingWindow: UInt32
    public var remoteOutgoingWindow: UInt32
    /// Whether the peer's begin has been seen.
    public var seenRemoteBegin: Bool
    /// Whether one more transfer frame fits the peer's incoming window.
    public var maySend: Bool
    /// The next-incoming-id a flow may carry, nil before the peer's begin
    /// (it MUST NOT go on the wire then).
    public var wireNextIncomingID: UInt32?

    init(taking w: OpaquePointer) throws {
        defer { weida_amqp_windows_drop(w) }
        nextIncomingID = weida_amqp_windows_next_incoming_id(w)
        incomingWindow = weida_amqp_windows_incoming_window(w)
        nextOutgoingID = weida_amqp_windows_next_outgoing_id(w)
        outgoingWindow = weida_amqp_windows_outgoing_window(w)
        remoteIncomingWindow = weida_amqp_windows_remote_incoming_window(w)
        remoteOutgoingWindow = weida_amqp_windows_remote_outgoing_window(w)
        seenRemoteBegin = weida_amqp_windows_seen_remote_begin(w) == 1
        maySend = weida_amqp_windows_may_send(w) == 1
        var id: UInt32 = 0
        let status = weida_amqp_windows_wire_next_incoming_id(w, &id)
        try check(status)
        wireNextIncomingID = status == 1 ? id : nil
    }
}
