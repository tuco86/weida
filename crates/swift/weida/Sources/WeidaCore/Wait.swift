import Dispatch
import Foundation

/// A readiness function as the C headers declare it (`<p>_<type>_fd`,
/// `_recv_fd`, `_events_fd`, `_op_fd`): the handle's or op's pointer and the
/// descriptor out. A C function of that shape is one; an op's is a closure
/// that ignores the handle's pointer: `{ _, out in weida_x_op_fd(op, out) }`.
package typealias Readiness = (OpaquePointer?, UnsafeMutablePointer<Int64>?) -> Int32

extension Library {
    /// Runs `attempt` until it yields a value, suspending the task in
    /// between until the descriptor `fd` writes is readable (R11: the next
    /// attempt will not block).
    ///
    /// `attempt` is one try that does not block (an op wait with
    /// `timeout_ms = 0`): it returns nil for "not yet" (`pending`) and
    /// throws any other failure with the thread's record, read in the same
    /// synchronous call. `owner`, when not nil, is the handle the wait
    /// belongs to: `fd` is given its pointer under its lock, and closing it
    /// ends the wait with `closed`. Without an owner `fd` is given nil.
    ///
    /// Cancelling the task ends the wait after one last attempt: what that
    /// attempt yields is returned, so a result that arrived in that instant
    /// is not dropped with the op; otherwise the wait throws
    /// `CancellationError`. The caller drops an op once the wait returned
    /// (which cancels it when it did not finish).
    package static func wait<T>(
        owner: Handle<Self>?,
        fd: Readiness,
        attempt: () throws -> T?
    ) async throws -> T {
        try await suspending(owner: owner, takes: false, fd: fd, attempt: attempt)
    }

    /// The wait loop of `wait`, `Handle.wait` and `Handle.take`. A take
    /// (`takes`) reads the count of results given back to its owner before
    /// each attempt, so that one given back meanwhile ends the next
    /// suspension at once.
    static func suspending<T>(
        owner: Handle<Self>?,
        takes: Bool,
        fd: Readiness,
        attempt: () throws -> T?
    ) async throws -> T {
        while true {
            let given = takes ? owner?.givenCount : nil
            if let value = try attempt() {
                return value
            }
            try Task.checkCancellation()
            let waiter = try owner?.watch(fd, given: given) ?? Waiter(descriptor: duplicate(nil, fd))
            defer {
                owner?.unwatch(waiter)
                waiter.finish(.success(()))
            }
            do {
                try await withTaskCancellationHandler {
                    try await waiter.suspend()
                } onCancel: {
                    waiter.finish(.failure(CancellationError()))
                }
            } catch is CancellationError {
                if let value = try? attempt() {
                    return value
                }
                throw CancellationError()
            }
        }
    }

    /// A duplicate (`F_DUPFD_CLOEXEC`) of the descriptor `fd` writes for
    /// `pointer`: each wait watches one of its own, so tasks waiting on one
    /// handle neither queue behind each other nor share a source, and no
    /// source watches a descriptor the library closed.
    static func duplicate(_ pointer: OpaquePointer?, _ fd: Readiness) throws -> Int32 {
        var out: Int64 = -1
        let status = fd(pointer, &out)
        try check(status)
        let dup = fcntl(Int32(truncatingIfNeeded: out), F_DUPFD_CLOEXEC, 0)
        if dup < 0 {
            throw systemFailure("duplicating a readiness descriptor", errno: errno)
        }
        return dup
    }
}

extension Handle {
    /// Waits on a try of this handle (a receive, an accept, a read, a
    /// write): `attempt` runs with the pointer under the lock and returns
    /// nil for "not yet"; `fd` is the handle's readiness function (`_fd`,
    /// `_recv_fd` or `_events_fd`), also given the pointer. Closing the
    /// handle ends the wait with `L.closed`; cancelling it, as `wait`.
    package func wait<T>(fd: Readiness, _ attempt: (OpaquePointer) throws -> T?) async throws -> T {
        try await L.suspending(owner: self, takes: false, fd: fd) {
            try call(attempt)
        }
    }

    /// `wait` for a take that yields a result: a result of type `T` given
    /// back to the handle (`giveBack`) first, else what `attempt` takes.
    package func take<T>(fd: Readiness, _ attempt: (OpaquePointer) throws -> T?) async throws -> T {
        try await L.suspending(owner: self, takes: true, fd: fd) {
            if let kept = takeKept(T.self) {
                return kept
            }
            return try call(attempt)
        }
    }

    /// Runs `attempt`, a plain call of this handle (an accessor, an option,
    /// a `try_send`), until it answers something other than "not yet".
    /// libweida_zmq's sockets and libweida_amqp's links answer `-EAGAIN` to
    /// such a call while an op in flight holds the handle, and no
    /// descriptor turns readable when it lets go (B-402). So between
    /// attempts `access` waits for the end of the ops the target started on
    /// the handle (`opStarted`), and while none runs for a pause of 1 ms,
    /// growing to 10 ms (an op it cannot see: a proxy's). Cancelling the
    /// task ends it with `CancellationError`, closing the handle with
    /// `L.closed`. libweida_zmq's own EAGAIN is no "not yet" (`notYet`) and
    /// is thrown at once.
    package func access<T>(_ attempt: (OpaquePointer) throws -> T?) async throws -> T {
        var pause = Duration.milliseconds(1)
        while true {
            if let value = try call(attempt) {
                return value
            }
            if let waiter = try watchOps() {
                defer { unwatchOps(waiter) }
                try await withTaskCancellationHandler {
                    try await waiter.suspend()
                } onCancel: {
                    waiter.finish(.failure(CancellationError()))
                }
                continue
            }
            try await Task.sleep(for: pause)
            pause = min(pause * 2, .milliseconds(10))
        }
    }
}

/// The `AsyncSequence` of a stream (events, deliveries, messages, pipe
/// events): each `next()` of its iterator calls `next` on the consuming
/// task, which returns the next item (usually a `Handle.take`) or nil at
/// the stream's end. Nothing is taken that is not handed on: a loop that
/// breaks asks for no more. A target exposes the result as its own
/// `AsyncThrowingStream<Item, any Error>`.
package func stream<Element>(
    _ next: @escaping @Sendable () async throws -> Element?
) -> AsyncThrowingStream<Element, any Error> {
    AsyncThrowingStream(unfolding: next)
}

/// One suspension of a task until `finish`: from a one-shot read source over
/// a duplicate of a readiness descriptor (R11) whose cancel handler closes
/// the duplicate, or from the handle (closed, a result given back, the last
/// op ended). The first `finish` wins; it cancels the source and resumes the
/// suspended task, or keeps the outcome for the suspension still to come.
final class Waiter: @unchecked Sendable {
    /// The queue every read source runs its handlers on: they only resume a
    /// continuation or close a descriptor.
    private static let queue = DispatchQueue(label: "weida.readiness")

    private let lock = NSLock()
    private let source: DispatchSourceRead?
    private var continuation: CheckedContinuation<Void, any Error>?
    private var outcome: Result<Void, any Error>?

    /// A waiter only `finish` ends; one given an outcome has ended.
    init(finished outcome: Result<Void, any Error>?) {
        source = nil
        self.outcome = outcome
    }

    /// A waiter the descriptor `dup` turning readable ends; `dup` is its
    /// own, closed once the source is canceled.
    init(descriptor dup: Int32) {
        let source = DispatchSource.makeReadSource(fileDescriptor: dup, queue: Waiter.queue)
        self.source = source
        source.setCancelHandler { close(dup) }
        source.setEventHandler { [weak self] in self?.finish(.success(())) }
        source.activate()
    }

    /// Ends the wait with `result`, once.
    func finish(_ result: Result<Void, any Error>) {
        lock.lock()
        if outcome != nil {
            lock.unlock()
            return
        }
        outcome = result
        let continuation = self.continuation
        self.continuation = nil
        lock.unlock()
        source?.cancel()
        continuation?.resume(with: result)
    }

    /// Suspends until `finish`; returns at once when it already ran.
    func suspend() async throws {
        try await withCheckedThrowingContinuation { (continuation: CheckedContinuation<Void, any Error>) in
            lock.lock()
            if let outcome {
                lock.unlock()
                continuation.resume(with: outcome)
                return
            }
            self.continuation = continuation
            lock.unlock()
        }
    }
}
