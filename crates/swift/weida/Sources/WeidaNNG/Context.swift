import CWeida
import Foundation
import os
import WeidaCore

/// Owns a reactor, the library's, on which every socket made from it runs
/// (no Swift task drives it), the `inproc://` namespace of those sockets and
/// their ceiling: NNG's process-global state, made explicit. The reactor
/// shuts down in the background once the context and every socket and
/// context made from it are released (R13), so closing the context first is
/// fine: the sockets made from it live on.
public final class Context: Sendable, CustomStringConvertible {
    let handle: Handle
    /// Whether `shutdown` consumed the handle, and the number it answered
    /// once its wait returned.
    private let shut = OSAllocatedUnfairLock<(begun: Bool, outstanding: Int?)>(initialState: (false, nil))

    /// How many sockets this context admits at once.
    public let maxSockets: Int
    /// The reactor's worker threads.
    public let workerThreads: Int
    /// How long `shutdown` waits for the open sockets.
    public let closeBudget: Duration
    /// The longest `inproc://` name this context takes, in bytes.
    public let maxInprocNameBytes: Int

    /// A context owning a reactor (`weida_nng_context_owned_with`): nil is
    /// the library's default for each of `maxSockets` (`defaultMaxSockets`),
    /// `workerThreads` and `closeBudget` (`defaultCloseBudget`: finite, where
    /// `nng_close` waits for its own drain; `.zero` does not wait). A
    /// negative count or duration is `.invalidArgument`; a value the library
    /// cannot use is its `.invalidValue`.
    public convenience init(maxSockets: Int? = nil, workerThreads: Int? = nil, closeBudget: Duration? = nil) throws {
        let budget = try closeBudget.map { UInt64(try Lib.millis($0, argument: "closeBudget")) }
        let sockets = try maxSockets.map { UInt64(try count($0, "maxSockets")) }
        let threads = try workerThreads.map { UInt64(try count($0, "workerThreads")) }
        var config: OpaquePointer?
        try check(weida_nng_context_config_new(&config))
        defer { weida_nng_context_config_drop(config) }
        if let sockets {
            try check(weida_nng_context_config_set_max_sockets(config, sockets))
        }
        if let threads {
            try check(weida_nng_context_config_set_worker_threads(config, threads))
        }
        if let budget {
            try check(weida_nng_context_config_set_close_budget_ms(config, budget))
        }
        var out: OpaquePointer?
        try check(weida_nng_context_owned_with(config, &out))
        self.init(out!)
    }

    /// Takes a context and copies out its configuration, which does not
    /// change.
    private init(_ c: OpaquePointer) {
        maxSockets = weida_nng_context_max_sockets(c)
        workerThreads = weida_nng_context_worker_threads(c)
        closeBudget = micros(weida_nng_context_close_budget_us(c))
        maxInprocNameBytes = weida_nng_context_max_inproc_name_bytes(c)
        handle = Handle(c) { weida_nng_context_drop($0) }
    }

    /// A context owning a reactor of `workerThreads` threads, the rest the
    /// library's defaults (`weida_nng_context_owned`): 0 is the library's
    /// refusal, `.invalidValue`.
    public static func owned(workerThreads: Int) throws -> Context {
        let threads = UInt64(try count(workerThreads, "workerThreads"))
        var out: OpaquePointer?
        try check(weida_nng_context_owned(threads, &out))
        return Context(out!)
    }

    /// Always throws `.state`: libweida_nng owns its reactor and has no
    /// constructor that joins an ambient one, and a Swift program has none
    /// to join. Kept so that a caller who looks for it learns why.
    public static func current() throws -> Context {
        throw NNGError(code: .state, message: "there is no ambient reactor: a Context owns its own", condition: nil)
    }

    /// Always throws `.notSup`: a second context on `other`'s reactor, with
    /// its own `inproc://` namespace and ceiling, is a constructor the C ABI
    /// does not have (one reactor per context).
    public static func sharing(_ other: Context) throws -> Context {
        throw NNGError(
            code: .notSup,
            message: "libweida_nng has no constructor that shares another context's reactor: a Context owns its own",
            condition: nil)
    }

    /// How many sockets are open on this context. `.closed` once the context
    /// is closed or shut down.
    public var socketCount: Int {
        get throws {
            try handle.call { weida_nng_context_socket_count($0) }
        }
    }

    /// Whether `shutdown` has begun.
    public var isClosed: Bool {
        if shut.withLock({ $0.begun }) {
            return true
        }
        return (try? handle.call { weida_nng_context_is_closed($0) == 1 }) ?? true
    }

    /// Admits no further socket, then waits at most `closeBudget` for the
    /// open ones to be released, and returns how many were still open when
    /// the budget ran out: a number to log or retry against, not an error,
    /// because a peer that will not go away is not this call's failure. It
    /// consumes the context's handle (R6): a socket made before it lives on,
    /// one made after it is refused with `.objectClosed`. A second shutdown
    /// answers the first's number, `.closed` while the first still waits.
    /// Cancelling the task abandons the shutdown after one last attempt.
    public func shutdown() async throws -> Int {
        let first: Bool
        let earlier: Int?
        (first, earlier) = shut.withLock { state in
            defer { state.begun = true }
            return (!state.begun, state.outstanding)
        }
        if !first {
            guard let earlier else {
                throw Lib.failure(code: ABI.closed, message: "the context is shutting down")
            }
            return earlier
        }
        var op: OpaquePointer?
        try handle.consume { try check(weida_nng_context_shutdown($0, &op)) }
        defer { weida_nng_context_shutdown_op_drop(op) }
        let outstanding: Int = try await Lib.wait(owner: nil, fd: { _, fd in weida_nng_context_shutdown_op_fd(op, fd) }) {
            var out = 0
            let status = weida_nng_context_shutdown_op_wait(op, 0, &out)
            return try pending(status).map { _ in out }
        }
        shut.withLock { $0.outstanding = outstanding }
        return outstanding
    }

    /// Releases the caller's reference to the reactor, which lives on while
    /// anything made from it does. After `shutdown` it does nothing.
    public func close() {
        handle.close()
    }

    public var description: String {
        guard !isClosed, let sockets = try? socketCount else {
            return "Context(closed, maxSockets: \(maxSockets))"
        }
        return "Context(sockets: \(sockets), maxSockets: \(maxSockets))"
    }

    /// Runs `open`, a socket's `_new`, with the context's pointer under its
    /// lock: `.objectClosed` once the context is shut down, as the library
    /// answers, `.closed` once it is closed.
    func open(_ open: (OpaquePointer) throws -> Void) throws {
        if shut.withLock({ $0.begun }) {
            throw NNGError(code: .objectClosed, message: "this context has been shut down", condition: nil)
        }
        try handle.call(open)
    }
}
