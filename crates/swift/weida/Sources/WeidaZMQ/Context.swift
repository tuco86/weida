import CWeida
import Foundation
import WeidaCore

/// A context that owns its reactor: the `inproc://` namespace, the socket
/// ceiling (`ZMQ_MAX_SOCKETS`) and the worker threads every socket made on
/// it runs on; no Swift task drives it. The reactor shuts down in the
/// background once the context and every socket, monitor and device made
/// from it are released (R13), so closing the context first is fine.
public final class Context: Sendable, CustomStringConvertible {
    let handle: Handle

    /// A context with `options` (`ZMQ_MAX_SOCKETS`, `ZMQ_LINGER`), and the
    /// arguments over them where given: `maxSockets` (`ZMQ_MAX_SOCKETS`,
    /// 1023 by default), `workerThreads` (the reactor's threads, which
    /// replace the refused `ZMQ_IO_THREADS`; one by default) and
    /// `closeBudget` (`ZMQ_LINGER`, **finite**: one second by default, where
    /// libzmq waits for ever). Every value is refused here: a `maxSockets` of
    /// 0 is `EINVAL`, not a context that holds none.
    public init(
        options: ContextOptions? = nil,
        maxSockets: Int? = nil,
        workerThreads: Int? = nil,
        closeBudget: Duration? = nil
    ) throws {
        let maxSockets = maxSockets ?? options?.maxSockets
        let closeBudget = closeBudget ?? options?.closeBudget
        var config: OpaquePointer?
        defer { weida_zmq_context_config_drop(config) }
        if maxSockets != nil || workerThreads != nil || closeBudget != nil {
            try check(weida_zmq_context_config_new(&config))
            for (name, value, setter) in [
                ("maxSockets", maxSockets, weida_zmq_context_config_set_max_sockets),
                ("workerThreads", workerThreads, weida_zmq_context_config_set_worker_threads),
            ] {
                guard let value else {
                    continue
                }
                guard value >= 0 else {
                    throw ZMQError.invalidValue("\(name) is a whole number not below zero, not \(value)")
                }
                try check(setter(config, UInt64(value)))
            }
            if let closeBudget {
                let ms = try milliseconds("closeBudget", closeBudget)
                try check(weida_zmq_context_config_set_close_budget_ms(config, UInt64(ms)))
            }
        }
        var out: OpaquePointer?
        try check(weida_zmq_context_owned(config, &out))
        handle = Handle(out) { weida_zmq_context_drop($0) }
    }

    /// The same as `Context(...)`, spelled for a reader who wants to see
    /// which of decision 0013's three constructors is in use.
    public static func owned(
        options: ContextOptions? = nil,
        maxSockets: Int? = nil,
        workerThreads: Int? = nil,
        closeBudget: Duration? = nil
    ) throws -> Context {
        try Context(options: options, maxSockets: maxSockets, workerThreads: workerThreads, closeBudget: closeBudget)
    }

    /// Always throws `EMTHREAD`: a context on the ambient reactor of a Rust
    /// host, which a Swift program does not have (the C ABI has no such
    /// constructor). Kept so that a caller who looks for it learns why.
    public static func current() throws -> Context {
        throw ZMQError(
            code: .mthread, errno: "EMTHREAD",
            message: "there is no ambient reactor in a Swift program; a Context owns its own "
                + "(use Context() or Context.sharing(_:))")
    }

    /// A second context with its own `inproc://` namespace and its own
    /// socket ceiling, isolating two subsystems from each other's names. It
    /// runs on a reactor of its own with `other`'s worker threads: sharing a
    /// reactor between contexts is a later step of the C ABI.
    public static func sharing(
        _ other: Context,
        options: ContextOptions? = nil,
        maxSockets: Int? = nil,
        closeBudget: Duration? = nil
    ) throws -> Context {
        try Context(
            options: options, maxSockets: maxSockets, workerThreads: other.workerThreads, closeBudget: closeBudget)
    }

    /// `ZMQ_MAX_SOCKETS`: how many sockets this context may hold at once.
    public var maxSockets: Int {
        get throws { Int(try handle.call { weida_zmq_context_max_sockets($0) }) }
    }

    /// The reactor's worker threads.
    public var workerThreads: Int {
        get throws { Int(try handle.call { weida_zmq_context_worker_threads($0) }) }
    }

    /// `ZMQ_LINGER` as a finite budget.
    public var closeBudget: Duration {
        get throws { .milliseconds(try handle.call { weida_zmq_context_close_budget_ms($0) }) }
    }

    /// The sockets open on this context: made and not yet released.
    public var socketCount: Int {
        get throws { Int(try handle.call { weida_zmq_context_socket_count($0) }) }
    }

    /// Whether `shutdown` has begun.
    public var isTerminated: Bool {
        get throws { try handle.call { weida_zmq_context_is_terminated($0) } == 1 }
    }

    /// `zmq_ctx_term` with a bound: admits no further socket (making one is
    /// `ETERM`), then waits at most the close budget for the open ones to be
    /// released, and returns how many still were: a number to log or retry
    /// against, not an error. May run again, and the context stays readable:
    /// it runs on a clone of the handle, which the C call consumes.
    /// Cancelling the task stops waiting; the shutdown has begun.
    public func shutdown() async throws -> Int {
        var op: OpaquePointer?
        try handle.call { c in
            var clone: OpaquePointer?
            try check(weida_zmq_context_clone(c, &clone))
            try check(weida_zmq_context_shutdown(clone, &op))
        }
        defer { weida_zmq_context_shutdown_op_drop(op) }
        let outstanding: UInt64 = try await Lib.wait(
            owner: handle, fd: { _, fd in weida_zmq_context_shutdown_op_fd(op, fd) }
        ) {
            var out: UInt64 = 0
            let status = weida_zmq_context_shutdown_op_wait(op, 0, &out)
            return try pending(status).map { _ in out }
        }
        return Int(outstanding)
    }

    /// Releases the caller's reference to the reactor, which lives on while
    /// anything made from it does; a socket made afterwards, a getter and a
    /// shutdown throw `.closed`, and so does a shutdown waiting on it.
    public func close() {
        handle.close()
    }

    public var description: String {
        guard let sockets = try? socketCount, let ceiling = try? maxSockets else {
            return "Context(closed)"
        }
        let ending = (try? isTerminated) == true ? " terminated" : ""
        return "Context(sockets: \(sockets), maxSockets: \(ceiling)\(ending))"
    }
}
