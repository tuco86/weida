import CWeida
import Foundation
import os
import WeidaCore

/// A socket's pipe-event gate, the library's pipe-event queue
/// (docs/c/nng.md, "The pipe-event queue"): NNG's pipe callback, whose
/// `addPre` questions (a connection that wants to become a pipe) the caller
/// answers with a verdict, `accept()` or `reject(_:)`, and whose `addPost`
/// and `remPost` events it is told. `Socket.pipeEvents(bound:)` installs it.
///
/// The library asks from its reactor and waits for the answer, so the gate
/// must be served while the operations that make pipes wait: loop over the
/// events in a task of its own, then dial or listen. A task that dials and
/// is the only one that could answer deadlocks the dial until the question's
/// bound rejects the pipe; an unanswered question never hangs.
///
///     let events = try socket.pipeEvents()
///     let serving = Task {
///         for try await event in events where event.kind == .addPre {
///             try event.accept()   // or try event.reject("not on the list")
///         }
///     }
///     try await socket.dial(url)
///
/// When the loop goes away (its task is cancelled, the body leaves it with a
/// `break`, a `return` or a `throw`), the gate fails closed: the question it
/// held is rejected unless it was answered, and so is every later pipe, and
/// a dial that fails for it is `.peerAuth` whose `cause` says why
/// (`PipeEventsStopped`, `CancellationError`). `close()` removes the gate
/// from its socket, so that later pipes enter unasked, and ends the loop. A
/// gate is served by one loop: a second throws `.invalidArgument`.
public final class PipeEvents: AsyncSequence, Sendable, CustomStringConvertible {
    public typealias Element = PipeEvent

    let queue: RequestQueue<Lib, PipeEvent>
    /// The socket the gate is installed on, and its type's functions, whose
    /// `_notify` `close()` removes it with.
    private let socket: Handle
    private let kind: SocketKind
    /// Tells the socket the gate is gone.
    private let removed: @Sendable (PipeEvents) -> Void
    private let closed = OSAllocatedUnfairLock(initialState: false)

    /// A queue whose questions wait `boundMs` for their answer.
    init(
        boundMs: UInt64,
        socket: Handle,
        kind: SocketKind,
        removed: @escaping @Sendable (PipeEvents) -> Void
    ) throws {
        var out: OpaquePointer?
        try check(weida_nng_pipe_queue_new(boundMs, &out))
        queue = RequestQueue(
            handle: Handle(out) { weida_nng_pipe_queue_drop($0) },
            fd: weida_nng_pipe_queue_fd,
            receive: { weida_nng_pipe_queue_recv($0, 0, $1) },
            make: { PipeEvent($0, queue: $1) },
            refuse: { $0.refuse() }
        )
        self.socket = socket
        self.kind = kind
        self.removed = removed
    }

    /// The gate's events, which the loop body answers (`accept()`,
    /// `reject(_:)`) where they are `addPre` questions, there or from
    /// another task while the loop runs. The sequence ends when the gate is
    /// closed (`close()`, or its socket's).
    public func makeAsyncIterator() -> Iterator {
        Iterator(events: queue.requests().makeAsyncIterator())
    }

    /// The iterator of the events; an event the library handed out but
    /// this package could not read ends the loop with that failure.
    public struct Iterator: AsyncIteratorProtocol {
        var events: AsyncThrowingStream<PipeEvent, any Error>.Iterator

        public mutating func next() async throws -> PipeEvent? {
            guard let event = try await events.next() else {
                return nil
            }
            if let failure = event.failure {
                throw failure
            }
            return event
        }
    }

    /// Sets how long every later question waits for its answer before the
    /// library rejects the pipe, rounded to whole milliseconds.
    public func setBound(_ bound: Duration) throws {
        let ms = UInt64(try Lib.millis(bound, argument: "the bound"))
        try queue.handle.call { try check(weida_nng_pipe_queue_set_bound_ms($0, ms)) }
    }

    /// How many told events (`addPost`, `remPost`) were not queued because
    /// the gate held `pipeQueueCapacity` of them unread.
    public var dropped: UInt64 {
        get throws {
            try queue.handle.call { weida_nng_pipe_queue_dropped($0) }
        }
    }

    /// Removes the gate from its socket, then drops the queue (a queue
    /// dropped while installed would reject every new pipe), which ends the
    /// loop over the events and rejects the question waiting in it. Later
    /// pipes enter unasked. A second call does nothing.
    public func close() {
        let first = closed.withLock { closed in
            defer { closed = true }
            return !closed
        }
        guard first else {
            return
        }
        _ = try? socket.call { kind.notify($0, nil) }
        queue.handle.close()
        removed(self)
    }

    public var description: String {
        guard let dropped = try? dropped else {
            return "PipeEvents(closed)"
        }
        return "PipeEvents(dropped: \(dropped))"
    }
}

/// What a `PipeEvent` says.
public enum PipeEventKind: Int32, Sendable, CaseIterable, CustomStringConvertible {
    /// A connection that wants to become a pipe: a question to answer.
    case addPre = 0
    /// The pipe is in the socket.
    case addPost = 1
    /// The pipe is gone (only for a pipe that was admitted).
    case remPost = 2

    /// The Python package's spelling: `add_pre`, `add_post`, `rem_post`.
    public var description: String {
        switch self {
        case .addPre: "add_pre"
        case .addPost: "add_post"
        case .remPost: "rem_post"
        }
    }
}

/// One event of a socket's pipes, copied out when it arrived. An `addPre`
/// event is answered once, by `accept()` or `reject(_:)`; one left
/// unanswered (closed, released, or its gate's bound running out) rejects
/// the pipe: a gate that cannot answer fails closed. `addPost` and
/// `remPost` events are told, answered already.
public final class PipeEvent: Sendable, CustomStringConvertible {
    let handle: Handle
    /// The queue that handed the event, whose cause a refusal names.
    private let queue: RequestQueue<Lib, PipeEvent>
    /// What the event says.
    public let kind: PipeEventKind
    /// The pipe the event is about.
    public let pipe: PipeInfo
    /// What reading the event failed with, which ends the loop that took it.
    let failure: NNGError?

    init(_ e: OpaquePointer, queue: RequestQueue<Lib, PipeEvent>) {
        handle = Handle(e) { weida_nng_pipe_event_drop($0) }
        self.queue = queue
        let raw = weida_nng_pipe_event_kind(e)
        var info: OpaquePointer?
        let status = weida_nng_pipe_event_info(e, &info)
        var failure = status < 0 ? NNGError(status: status) : nil
        if let info {
            pipe = PipeInfo(info)
            weida_nng_pipe_info_drop(info)
        } else {
            pipe = PipeInfo.unread
        }
        kind = PipeEventKind(rawValue: raw) ?? .addPre
        if PipeEventKind(rawValue: raw) == nil {
            failure = Lib.inval("this package does not know the pipe event kind \(raw); WeidaNNG is older than libweida_nng")
        }
        self.failure = failure
        if failure != nil || kind != .addPre {
            // Told, not asked (or unreadable, which rejects it): done with.
            handle.close()
        }
    }

    /// Whether the event needs no more answer: not an `addPre`, or
    /// answered.
    public var isAnswered: Bool {
        handle.isClosed
    }

    /// Lets the pipe into the socket. `.closed` when the event was answered
    /// already, asks no question, or its bound expired.
    public func accept() throws {
        defer { handle.close() }
        try handle.call { try check(weida_nng_pipe_event_accept($0)) }
    }

    /// Closes the connection, telling the peer nothing (SP has no way to say
    /// more); `cause` (nil for none) becomes the text of the `.peerAuth` the
    /// failed dial reports. `.closed` as for `accept()`.
    public func reject(_ cause: String? = nil) throws {
        defer { handle.close() }
        try Lib.withOptionalCString(cause, argument: "the cause") { text in
            try handle.call { try check(weida_nng_pipe_event_reject($0, text)) }
        }
    }

    /// Rejects a question the loop held unanswered when it went away,
    /// naming why; one answered already stays answered.
    func refuse() {
        var text = "the loop serving the pipe events went away"
        if let cause = queue.cause {
            text += ": \(cause)"
        }
        try? reject(text)
    }

    /// Releases the event; an `addPre` event not answered rejects the pipe.
    public func close() {
        handle.close()
    }

    public var description: String {
        "PipeEvent(\(kind), pipe: \(pipe.id))"
    }
}
