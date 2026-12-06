import Foundation

/// What a handle closes along with itself: a handle attached to it, a
/// result given back to it (a target's handle classes conform).
package protocol Closable: AnyObject {
    func close()
}

/// One C handle owned by a Swift object (docs/c/README.md R5).
///
/// A call holds the lock for the duration of its C call and throws
/// `L.closed` once the handle is closed, without calling C. `close()` and
/// the consuming calls take the lock too, so no call starts after the C drop
/// (or the consuming C call) returned. A waiting task holds no lock while it
/// is suspended. A handle never closed is dropped with its last reference.
package final class Handle<L: Library>: @unchecked Sendable, Closable {
    private let lock = NSLock()
    private var pointer: OpaquePointer?
    private let drop: (OpaquePointer) -> Void
    /// The waits suspended on this handle; closing it ends them.
    private var waiters: [ObjectIdentifier: Waiter] = [:]
    /// The accesses waiting for the ops the target started on this handle
    /// to end (`access`); closing it ends them.
    private var idlers: [ObjectIdentifier: Waiter] = [:]
    /// The ops the target started on this handle that have not ended.
    private var ops = 0
    /// The results given back to this handle, oldest first, and how many
    /// were ever given back (a take compares it across its attempt).
    private var kept: [Any] = []
    private var given: UInt64 = 0
    /// The handles that live and die with this one.
    private var attached: [any Closable] = []

    package init(_ pointer: OpaquePointer?, drop: @escaping (OpaquePointer) -> Void) {
        self.pointer = pointer
        self.drop = drop
    }

    deinit {
        if let pointer {
            drop(pointer)
        }
        for value in kept {
            (value as? any Closable)?.close()
        }
        for other in attached {
            other.close()
        }
    }

    /// Runs `body` with the C pointer under the lock; throws `L.closed`
    /// without calling it once the handle is closed.
    package func call<T>(_ body: (OpaquePointer) throws -> T) throws -> T {
        lock.lock()
        defer { lock.unlock() }
        guard let pointer else {
            throw L.closed
        }
        return try body(pointer)
    }

    /// Runs `body` with the C pointers of `handles`, in their order, under
    /// the lock of each (an array of handles in, such as mqtt's
    /// subscriptions). The locks are taken in one global order, each handle
    /// once, so two such calls over the same handles never wait on each
    /// other. Throws `L.closed` without calling `body` when one is closed.
    package static func callAll<T>(_ handles: [Handle<L>], _ body: ([OpaquePointer]) throws -> T) throws -> T {
        var seen = Set<ObjectIdentifier>()
        let ordered = handles
            .filter { seen.insert(ObjectIdentifier($0)).inserted }
            .sorted { ObjectIdentifier($0) < ObjectIdentifier($1) }
        for handle in ordered {
            handle.lock.lock()
        }
        defer {
            for handle in ordered.reversed() {
                handle.lock.unlock()
            }
        }
        var pointers: [OpaquePointer] = []
        pointers.reserveCapacity(handles.count)
        for handle in handles {
            guard let pointer = handle.pointer else {
                throw L.closed
            }
            pointers.append(pointer)
        }
        return try body(pointers)
    }

    /// Marks the handle closed without a drop and runs `body`, a C function
    /// that consumes the pointer on every return path (R6). Its waits end
    /// and what is attached to it is closed, as by `close()`.
    package func consume<T>(_ body: (OpaquePointer) throws -> T) throws -> T {
        var rest: [any Closable] = []
        defer { rest.forEach { $0.close() } }
        lock.lock()
        defer { lock.unlock() }
        guard let pointer else {
            throw L.closed
        }
        rest = release()
        return try body(pointer)
    }

    /// Drops the C handle once: every later call throws `L.closed`, and so
    /// does every wait suspended on it; the handles attached to it and the
    /// results given back to it are closed.
    package func close() {
        var rest: [any Closable] = []
        defer { rest.forEach { $0.close() } }
        lock.lock()
        defer { lock.unlock() }
        if let pointer {
            rest = release()
            drop(pointer)
        }
    }

    /// Whether the handle was closed or consumed.
    package var isClosed: Bool {
        lock.lock()
        defer { lock.unlock() }
        return pointer == nil
    }

    /// How many waits are suspended on the handle.
    package var waiting: Int {
        lock.lock()
        defer { lock.unlock() }
        return waiters.count
    }

    /// Makes `other` live and die with this handle: closing or consuming
    /// this one closes it, and so does dropping it (a request queue with the
    /// connection it serves). On a closed handle `other` is closed at once.
    package func attach(_ other: any Closable) {
        lock.lock()
        guard pointer != nil else {
            lock.unlock()
            other.close()
            return
        }
        attached.append(other)
        lock.unlock()
    }

    /// Hands `value`, a result a take of this handle took but could not
    /// hand on (the loser of a race, a cancelled consumer), back to it: the
    /// next `take` of its type returns it before asking the library, and
    /// every wait suspended on the handle attempts again at once (no
    /// descriptor turns readable for it). On a closed handle, `value` is
    /// closed at once when it is `Closable`, as a kept result is when the
    /// handle closes.
    package func giveBack(_ value: Any) {
        lock.lock()
        guard pointer != nil else {
            lock.unlock()
            (value as? any Closable)?.close()
            return
        }
        kept.append(value)
        given &+= 1
        let woken = Array(waiters.values)
        lock.unlock()
        woken.forEach { $0.finish(.success(())) }
    }

    /// The oldest result of type `T` given back to the handle, if any.
    func takeKept<T>(_: T.Type) -> T? {
        lock.lock()
        defer { lock.unlock() }
        guard let index = kept.firstIndex(where: { $0 is T }) else {
            return nil
        }
        return kept.remove(at: index) as? T
    }

    /// Counts an op the target started on this handle (a send that holds a
    /// socket or a link, B-402) until the mark ends: `end()` once the op was
    /// waited on to its result or dropped, or the mark's last reference
    /// going. `access` waits for them.
    package func opStarted() -> OpMark {
        lock.lock()
        ops += 1
        lock.unlock()
        return OpMark { [weak self] in self?.opEnded() }
    }

    private func opEnded() {
        lock.lock()
        ops -= 1
        var woken: [Waiter] = []
        if ops == 0 {
            woken = Array(idlers.values)
            idlers = [:]
        }
        lock.unlock()
        woken.forEach { $0.finish(.success(())) }
    }

    /// `call` for an attempt that starts an op the target counts: when it
    /// started one (returned a value), the op is counted under the same hold
    /// of the lock, so a wait for the handle's ops (`accessIdle`) never sees
    /// an op the library runs that is not counted yet.
    func callStarting<T>(_ attempt: (OpaquePointer) throws -> T?) throws -> (T, OpMark)? {
        lock.lock()
        defer { lock.unlock() }
        guard let pointer else {
            throw L.closed
        }
        guard let value = try attempt(pointer) else {
            return nil
        }
        ops += 1
        return (value, OpMark { [weak self] in self?.opEnded() })
    }

    /// Marks the handle closed and ends its waits with `L.closed`, before
    /// the C drop: each wait watches a duplicate of the descriptor, which
    /// its source closes once canceled. The lock is held; the caller closes
    /// what it returns once the lock is released.
    private func release() -> [any Closable] {
        pointer = nil
        for waiter in waiters.values {
            waiter.finish(.failure(L.closed))
        }
        for waiter in idlers.values {
            waiter.finish(.failure(L.closed))
        }
        waiters = [:]
        idlers = [:]
        let rest = attached + kept.compactMap { $0 as? any Closable }
        attached = []
        kept = []
        return rest
    }

    /// A waiter on the descriptor `fd` writes for the pointer, registered
    /// with the handle so that closing it ends the wait. With `given`, the
    /// count of results given back that a take saw before its attempt, the
    /// waiter is finished at once when another was given back since.
    func watch(_ fd: Readiness, given seen: UInt64?) throws -> Waiter {
        lock.lock()
        defer { lock.unlock() }
        guard let pointer else {
            throw L.closed
        }
        if let seen, seen != given {
            return Waiter(finished: .success(()))
        }
        let waiter = try Waiter(descriptor: L.duplicate(pointer, fd))
        waiters[ObjectIdentifier(waiter)] = waiter
        return waiter
    }

    func unwatch(_ waiter: Waiter) {
        lock.lock()
        waiters[ObjectIdentifier(waiter)] = nil
        lock.unlock()
    }

    /// A waiter the end of the last op the target started ends; nil when
    /// none runs.
    func watchOps() throws -> Waiter? {
        lock.lock()
        defer { lock.unlock() }
        guard pointer != nil else {
            throw L.closed
        }
        guard ops > 0 else {
            return nil
        }
        let waiter = Waiter(finished: nil)
        idlers[ObjectIdentifier(waiter)] = waiter
        return waiter
    }

    func unwatchOps(_ waiter: Waiter) {
        lock.lock()
        idlers[ObjectIdentifier(waiter)] = nil
        lock.unlock()
    }

    /// The count of results ever given back, read before a take's attempt.
    var givenCount: UInt64 {
        lock.lock()
        defer { lock.unlock() }
        return given
    }
}

/// An op the target started on a handle (`Handle.opStarted`), counted until
/// it ends.
package final class OpMark: @unchecked Sendable {
    private let lock = NSLock()
    private var ending: (() -> Void)?

    init(_ ending: @escaping () -> Void) {
        self.ending = ending
    }

    deinit {
        ending?()
    }

    /// Ends the mark; later calls do nothing.
    package func end() {
        lock.lock()
        let ending = self.ending
        self.ending = nil
        lock.unlock()
        ending?()
    }
}
