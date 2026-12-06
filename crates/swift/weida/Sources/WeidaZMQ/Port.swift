// What a socket and a half are inside: one handle, the C functions of its
// type (`Kind`, Tables.swift), and what became of it (open, closed, split).
// The header repeats each function per type (weida_zmq_<type>_connect, ...);
// a Swift class reaches its own through its kind, so each family of methods
// (Sockets.swift) is written once.
//
// How a call reaches the socket (docs/c/zmq.md, "Sockets and threads"):
//
// - A receive is a take: a try at timeout 0 and a suspension on the
//   socket's readiness descriptor, never a held wait. Any other call on the
//   socket cancels the take in C (safely: the library's receives are
//   cancellation safe) and the next try resumes it, so a send, a connect or
//   a subscribe from another task goes first and is never starved behind a
//   receive parked on the same socket.
// - A send (and a bind) is an op that holds the socket while it waits. It is
//   counted on the handle from its start to its result (`Handle.startOp`),
//   so a plain call that finds the socket held (`-WEIDA_ZMQ_EAGAIN` with no
//   errno name; the C ABI signals nothing when it lets go, B-402) waits for
//   the count to fall and calls again (`Handle.access`), and a split waits
//   for it before it consumes the handle (`Handle.accessIdle`). A device and
//   a monitor's `servePair` hold their sockets the same way and are counted
//   too.
// - `close()` is `zmq_close`, which takes no lock: a take or an op in flight
//   ends with `ENOTSOCK`, and so does every later call.

import CWeida
import Foundation
import WeidaCore

/// A readiness function, C's shape.
typealias ReadinessFunction = @Sendable (OpaquePointer?, UnsafeMutablePointer<Int64>?) -> Int32
/// A function that writes a handle to its out-parameter.
typealias Making = @Sendable (OpaquePointer?, UnsafeMutablePointer<OpaquePointer?>?) -> Int32
/// A take of a message within a timeout.
typealias Taking = @Sendable (OpaquePointer?, Int64, UnsafeMutablePointer<OpaquePointer?>?) -> Int32
/// A call with an endpoint or a reason.
typealias Naming = @Sendable (OpaquePointer?, UnsafePointer<CChar>?) -> Int32
/// A call with a prefix.
typealias Prefixing = @Sendable (OpaquePointer?, UnsafePointer<UInt8>?, Int) -> Int32
/// A question answered 1 or 0 through an int.
typealias Asking = @Sendable (OpaquePointer?, UnsafeMutablePointer<Int32>?) -> Int32

/// The functions of one kind of op: its readiness, its wait (`Wait` is the
/// wait's C shape) and its drop.
struct OpFunctions<Wait: Sendable>: Sendable {
    let fd: ReadinessFunction
    let wait: Wait
    let drop: @Sendable (OpaquePointer?) -> Void
}

/// One socket type or half: its names and its C functions, each given the
/// handle's pointer. A function the type does not have is nil.
struct Kind: Sendable {
    /// The Swift class, `"DealerSocket"`.
    let name: String
    let drop: @Sendable (OpaquePointer?) -> Void

    // The endpoint surface of a socket.
    var new: (@Sendable (OpaquePointer?, OpaquePointer?, UnsafeMutablePointer<OpaquePointer?>?) -> Int32)?
    var bind: (@Sendable (OpaquePointer?, UnsafePointer<CChar>?, UnsafeMutablePointer<OpaquePointer?>?) -> Int32)?
    var bindOp: OpFunctions<@Sendable (OpaquePointer?, Int64, UnsafeMutablePointer<OpaquePointer?>?) -> Int32>?
    var connect: Naming?
    var unbind: Naming?
    var disconnect: (@Sendable (OpaquePointer?, UnsafePointer<CChar>?, UnsafeMutablePointer<weida_zmq_discarded>?) -> Int32)?
    var lastEndpoint: Making?
    var peerCount: (@Sendable (OpaquePointer?, UnsafeMutablePointer<UInt64>?) -> Int32)?
    var connections: Making?
    var socketType: (@Sendable (OpaquePointer?) -> Int32)?
    var monitor: (@Sendable (OpaquePointer?, UInt16, UnsafeMutablePointer<OpaquePointer?>?) -> Int32)?
    var close: (@Sendable (OpaquePointer?) -> Int32)?
    var asDevice: Making?
    var split:
        (@Sendable (OpaquePointer?, UnsafeMutablePointer<OpaquePointer?>?, UnsafeMutablePointer<OpaquePointer?>?) ->
            Int32)?

    // Receiving.
    var fd: ReadinessFunction?
    var recv: Taking?
    var recvForwarded: Taking?
    var refuse: Naming?

    // Sending: an op that blocks or reports, a try, a publish.
    var send: (@Sendable (OpaquePointer?, OpaquePointer?, UnsafeMutablePointer<OpaquePointer?>?) -> Int32)?
    var sendOp: OpFunctions<@Sendable (OpaquePointer?, Int64) -> Int32>?
    var reportOp: OpFunctions<@Sendable (OpaquePointer?, Int64, UnsafeMutablePointer<Int32>?) -> Int32>?
    var trySend: (@Sendable (OpaquePointer?, OpaquePointer?) -> Int32)?
    var trySendReport: (@Sendable (OpaquePointer?, OpaquePointer?, UnsafeMutablePointer<Int32>?) -> Int32)?
    var publish: (@Sendable (OpaquePointer?, OpaquePointer?, UnsafeMutablePointer<weida_zmq_published>?) -> Int32)?

    // Subscriptions, peers and the pattern's state.
    var subscribe: Prefixing?
    var unsubscribe: Prefixing?
    var subscriptions: Making?
    var subscriberCount: (@Sendable (OpaquePointer?, UnsafeMutablePointer<UInt64>?) -> Int32)?
    var anybodyWants: (@Sendable (OpaquePointer?, UnsafePointer<UInt8>?, Int, UnsafeMutablePointer<Int32>?) -> Int32)?
    var routingKeys: Making?
    var asking: Asking?

    init(name: String, drop: @escaping @Sendable (OpaquePointer?) -> Void) {
        self.name = name
        self.drop = drop
    }
}

/// A socket or a half of one: what the families of methods share. Its
/// subclasses are the eleven socket types (through `Socket`) and the ten
/// halves `split` makes; it has no initializer of its own outside the
/// module.
public class ZMQPort: @unchecked Sendable, CustomStringConvertible {
    /// What became of a socket: open, closed by `close()`, or split
    /// (retired by `split()` before the C split consumes the handle).
    enum State {
        case open
        case closed
        case splitting
        case split
    }

    let kind: Kind
    let handle: Handle
    private let lock = NSLock()
    private var state = State.open

    init(kind: Kind, pointer: OpaquePointer?) {
        self.kind = kind
        let drop = kind.drop
        handle = Handle(pointer) { drop($0) }
    }

    public var description: String {
        kind.name
    }

    var currentState: State {
        lock.withLock { state }
    }

    /// The cause of a call on a split socket.
    static let splitMessage = "this socket was split into a sending and a receiving half; use the halves split() returned"

    /// `error` as this port answers it: on a socket split, a call on its
    /// consumed handle is `ENOTSOCK` naming the split; on a socket closed, a
    /// call on its released handle, or a wait the release ended, is
    /// `ENOTSOCK`, as the library answers after a close.
    func answer(_ error: any Error) -> any Error {
        guard let failure = error as? ZMQError, failure.code == .closed || failure.code == .notSock else {
            return error
        }
        switch currentState {
        case .splitting, .split:
            return ZMQError.notSock(ZMQPort.splitMessage)
        case .closed where failure.code == .closed:
            return ZMQError.notSock("the socket is closed")
        default:
            return error
        }
    }

    /// Runs a plain call once (a nowait call, which answers `EAGAIN` where an
    /// op holds the socket rather than waiting for it).
    func now<T>(_ body: (OpaquePointer) throws -> T) throws -> T {
        do {
            return try handle.call(body)
        } catch {
            throw answer(error)
        }
    }

    /// Runs a plain call that needs the socket, waiting for an op in flight
    /// that holds it (`Handle.access`); `attempt` returns nil for "not yet".
    func access<T>(_ attempt: (OpaquePointer) throws -> T?) async throws -> T {
        do {
            return try await handle.access(attempt)
        } catch {
            throw answer(error)
        }
    }

    /// `access` for a call that returns only its status.
    func plain(_ call: (OpaquePointer) throws -> Int32) async throws {
        _ = try await access { p in try pending(call(p)) }
    }

    /// `access` for a question the library answers 1 or 0 through an int
    /// (REQ's awaiting reply, REP's owed reply, PAIR's peer).
    func ask() async throws -> Bool {
        let asking = kind.asking!
        return try await access { p in
            var out: Int32 = 0
            let status = asking(p, &out)
            return try pending(status).map { _ in out == 1 }
        }
    }

    /// Starts an op that holds the socket (a bind, a send), waiting for one in
    /// flight that holds it already, and counts it on the handle in the same
    /// hold of its lock (`Handle.startOp`) until the mark ends. A socket that
    /// `split` retired starts none.
    func start(_ begin: (OpaquePointer, UnsafeMutablePointer<OpaquePointer?>) throws -> Int32) async throws -> (
        op: OpaquePointer, mark: OpMark
    ) {
        do {
            let (op, mark): (OpaquePointer, OpMark) = try await handle.startOp { p in
                switch currentState {
                case .splitting, .split:
                    throw ZMQError.notSock(ZMQPort.splitMessage)
                default:
                    break
                }
                var out: OpaquePointer?
                let status = try begin(p, &out)
                guard try pending(status) != nil else {
                    return nil
                }
                return out
            }
            return (op, mark)
        } catch {
            throw answer(error)
        }
    }

    /// Waits for an op this port started to end and drops it, then ends its
    /// mark; `attempt` is the op's wait at timeout 0. Closing the socket
    /// ends the wait; cancelling the task ends it after one last attempt,
    /// and dropping the op cancels it.
    func finish<T, Wait>(
        _ op: OpaquePointer,
        _ mark: OpMark,
        _ functions: OpFunctions<Wait>,
        _ attempt: () throws -> T?
    ) async throws -> T {
        defer {
            functions.drop(op)
            mark.end()
        }
        do {
            return try await Lib.wait(owner: handle, fd: { _, fd in functions.fd(op, fd) }, attempt: attempt)
        } catch {
            throw answer(error)
        }
    }

    /// Takes the next message with `take` (`recv` or `recv_forwarded`),
    /// suspending until one arrives: a message taken in the last attempt
    /// of a cancelled task is returned, so nothing is lost.
    func receive(_ take: Taking) async throws -> Multipart {
        do {
            return try await handle.take(fd: kind.fd!) { p in
                var out: OpaquePointer?
                let status = take(p, 0, &out)
                guard try pending(status) != nil else {
                    return nil
                }
                return Multipart(taking: out!)
            }
        } catch {
            throw answer(error)
        }
    }

    /// `ZMQ_DONTWAIT`: one try at timeout 0, `EAGAIN` when nothing is queued
    /// or an op holds the socket.
    func receiveNow(_ take: Taking) throws -> Multipart {
        try now { p in
            var out: OpaquePointer?
            try check(take(p, 0, &out))
            return Multipart(taking: out!)
        }
    }

    /// A list or snapshot handle a plain call makes, copied by `read`.
    func made<T>(_ make: Making, _ read: (OpaquePointer) throws -> T) async throws -> T {
        let made: OpaquePointer = try await access { p in
            var out: OpaquePointer?
            let status = make(p, &out)
            return try pending(status).map { _ in out! }
        }
        return try read(made)
    }

    /// Splits the socket into its two halves (R6: its handle is consumed).
    /// The socket is retired first, so that no op starts on it, then the ops
    /// in flight end, each with its result taken (the C split would wait for
    /// them inside C, and consuming the handle ends a wait still suspended
    /// on it), then it is split. A task cancelled before the split leaves
    /// the socket as it was.
    func splitHandles() async throws -> (OpaquePointer, OpaquePointer) {
        try lock.withLock {
            switch state {
            case .splitting, .split:
                throw ZMQError.notSock(ZMQPort.splitMessage)
            case .closed:
                throw ZMQError.notSock("the socket is closed")
            case .open:
                state = .splitting
            }
        }
        do {
            // The ops this module started end first (`accessIdle`): the
            // library lets go of the socket before a send's own wait has
            // taken its result. Then a plain access answers EAGAIN while an
            // op it cannot see (a device's) holds the socket, so its success
            // is the moment none does; none starts since.
            let peerCount = kind.peerCount!
            _ = try await handle.accessIdle { p in
                var n: UInt64 = 0
                return try pending(peerCount(p, &n))
            }
        } catch {
            lock.withLock { state = .open }
            throw answer(error)
        }
        var first: OpaquePointer?
        var second: OpaquePointer?
        let split = kind.split!
        do {
            try handle.consume { p in try check(split(p, &first, &second)) }
        } catch {
            lock.withLock { state = .split }
            throw answer(error)
        }
        lock.withLock { state = .split }
        return (first!, second!)
    }

    /// `zmq_close` and the release of the handle: the C close ends a take
    /// and an op in flight on the socket with `ENOTSOCK`, and a wait the
    /// release ends answers the same. A split socket has nothing to close.
    func closeSocket() {
        let closing = lock.withLock {
            if state == .open {
                state = .closed
            }
            return state == .closed
        }
        guard closing else {
            return
        }
        let close = kind.close!
        // `_close` never fails on a live socket and never waits; a released
        // handle has nothing left to close.
        _ = try? handle.call { close($0) }
        handle.close()
    }
}
