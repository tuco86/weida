import Foundation

/// The cause of a request queue whose serving loop stopped (a `break`, a
/// `return` or a `throw` out of the loop's body), as `RequestQueue.cause`
/// reports it. Public so that a target can name it in its API
/// (`public typealias AuthenticatorStopped = ServingStopped`).
public struct ServingStopped: Error, Sendable, Equatable, CustomStringConvertible {
    public init() {}

    public var description: String {
        "the loop serving the request queue stopped"
    }
}

/// A library's request queue (docs/c/implementing.md, "Synchronous
/// callbacks: the request queue"): mqtt's AUTH rounds, nats's nonce
/// signing, nng's pipe events. The library asks from a reactor thread and
/// blocks it until the request is answered, refused, or its bound expires,
/// so the queue must be served while the operation that needs it waits (a
/// connect, a dial, a socket taking connections).
///
/// A target keeps one `RequestQueue` per queue handle and exposes
/// `requests()` as the sequence of requests the caller answers.
package final class RequestQueue<L: Library, Request: Sendable>: @unchecked Sendable {
    /// The queue handle (`weida_mqtt_auth_queue`, ...). Attach it to the
    /// handle of what it serves (`Handle.attach`) so that it closes with it.
    package let handle: Handle<L>
    private let fd: Readiness
    private let receive: (OpaquePointer, UnsafeMutablePointer<OpaquePointer?>) -> Int32
    private let make: (OpaquePointer, RequestQueue<L, Request>) -> Request
    private let refuse: (Request) -> Void

    private let lock = NSLock()
    private var served = false
    private var recorded: (any Error)?

    /// The queue of `handle`, with its readiness function (`<p>_<q>_fd`),
    /// its receive (`<p>_<q>_recv` with `timeout_ms = 0`: a status, and with
    /// 0 the request, or NULL once every asking side is gone), the target's
    /// request object made from a received pointer and this queue (which a
    /// request refused for a cause of the caller's own records it on,
    /// `fail`), and its refusal of a request (ignoring the ECLOSED of one
    /// answered already).
    package init(
        handle: Handle<L>,
        fd: @escaping Readiness,
        receive: @escaping (OpaquePointer, UnsafeMutablePointer<OpaquePointer?>) -> Int32,
        make: @escaping (OpaquePointer, RequestQueue<L, Request>) -> Request,
        refuse: @escaping (Request) -> Void
    ) {
        self.handle = handle
        self.fd = fd
        self.receive = receive
        self.make = make
        self.refuse = refuse
    }

    /// The sequence of the queue's requests: each `next()` takes a request,
    /// suspending until one comes, and hands it to the loop's body, which
    /// answers or refuses it, there or from another task while the loop
    /// runs. It ends when the queue ends (closed, or every asking side
    /// gone), and throws the failure that ended it otherwise.
    ///
    /// The loop is the answering side. When it goes away while the queue
    /// lives (its task is cancelled, or the body leaves it, which releases
    /// its iterator), the queue is closed, which refuses every request
    /// waiting in it and every later one, the request the body was handed
    /// last is refused unless it was answered, and `cause` reports why
    /// (`CancellationError`, `ServingStopped`, or the failure that ended
    /// it), unless `fail` recorded a cause before. A queue is served once:
    /// the loop that asks first serves it, and a sequence asked after it
    /// throws the library's EINVAL; a sequence never asked does nothing.
    package func requests() -> AsyncThrowingStream<Request, any Error> {
        let serving = Serving(self)
        return AsyncThrowingStream(unfolding: { try await serving.next() })
    }

    /// Records `cause`, an error of the caller's own (a key it could not
    /// read, a signer that failed), as why the queue's requests fail: a
    /// target calls it before it refuses a request for that cause, so that
    /// the operation the refusal fails can name it (`cause`). The queue
    /// lives on. The first cause recorded wins.
    package func fail(_ cause: any Error) {
        lock.lock()
        defer { lock.unlock() }
        if recorded == nil {
            recorded = cause
        }
    }

    /// Why the queue's requests failed: the first of a cause `fail`
    /// recorded and the reason the loop serving the queue went away; nil
    /// before either, and when the loop ended with the queue.
    package var cause: (any Error)? {
        lock.lock()
        defer { lock.unlock() }
        return recorded
    }

    /// Claims the queue for one serving loop; false when it was served.
    fileprivate func claim() -> Bool {
        lock.lock()
        defer { lock.unlock() }
        if served {
            return false
        }
        served = true
        return true
    }

    /// What one receive yields: a request, or the queue's end.
    fileprivate enum Received {
        case request(Request)
        case end
    }

    /// The next request, suspending until one comes; `.end` once the queue
    /// ended.
    fileprivate func next() async throws -> Received {
        try await handle.take(fd: fd) { q in
            var out: OpaquePointer?
            let status = receive(q, &out)
            guard try L.pending(status) != nil else {
                return nil
            }
            return out.map { .request(make($0, self)) } ?? .end
        }
    }

    /// Refuses `request`, the last the loop was handed.
    fileprivate func refuseLast(_ request: Request) {
        refuse(request)
    }
}

/// One loop serving a queue: the state its sequence's iterator keeps, and
/// the cleanup once the iterator goes.
private final class Serving<L: Library, Request: Sendable>: @unchecked Sendable {
    private enum State {
        /// No `next()` yet: a sequence never iterated leaves the queue as
        /// it is.
        case idle
        /// Serving the queue; `deinit` closes it.
        case serving
        /// The queue ended: `deinit` does nothing.
        case ended
        /// Another loop served the queue first: `deinit` does nothing.
        case refused
    }

    private let queue: RequestQueue<L, Request>
    private let lock = NSLock()
    private var state = State.idle
    /// The request handed out last; refused in `deinit` unless answered.
    private var last: Request?
    /// The cause recorded when the loop goes away while the queue lives.
    private var cause: any Error = ServingStopped()

    init(_ queue: RequestQueue<L, Request>) {
        self.queue = queue
    }

    func next() async throws -> Request? {
        switch claim() {
        case .refused:
            throw L.inval("the request queue is served already")
        case .ended:
            return nil
        case .idle, .serving:
            break
        }
        let received: RequestQueue<L, Request>.Received
        do {
            received = try await queue.next()
        } catch is CancellationError {
            set(cause: CancellationError())
            throw CancellationError()
        } catch {
            if queue.handle.isClosed {
                end()
                return nil
            }
            set(cause: error)
            throw error
        }
        switch received {
        case .end:
            end()
            return nil
        case .request(let request):
            let cancelled = Task.isCancelled
            lock.withLock {
                last = request
                if cancelled {
                    // Handed on all the same (nothing taken is lost); the
                    // sequence ends at its next `next()`.
                    cause = CancellationError()
                }
            }
            return request
        }
    }

    /// Claims the queue at the first `next()`; the state after it.
    private func claim() -> State {
        lock.lock()
        defer { lock.unlock() }
        if state == .idle {
            state = queue.claim() ? .serving : .refused
        }
        return state
    }

    private func set(cause: any Error) {
        lock.lock()
        self.cause = cause
        lock.unlock()
    }

    private func end() {
        lock.lock()
        state = .ended
        lock.unlock()
    }

    deinit {
        guard state == .serving else {
            return
        }
        queue.fail(cause)
        queue.handle.close()
        if let last {
            queue.refuseLast(last)
        }
    }
}
