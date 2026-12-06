import CWeida
import Foundation
import WeidaCore

/// Owns a reactor, the library's, on which every connection made from it
/// runs; no Swift task drives it. The reactor shuts down in the background
/// once the context and every connection, session and link made from it are
/// released (R13), so closing the context first is fine.
public final class Context: Sendable, CustomStringConvertible {
    let handle: Handle

    /// A context owning a reactor of `workerThreads` threads, one per
    /// active processor for nil; fewer than one is `.invalidArgument`.
    public init(workerThreads: Int? = nil) throws {
        let threads = workerThreads ?? ProcessInfo.processInfo.activeProcessorCount
        if threads < 1 {
            throw Lib.inval("the worker threads are at least one")
        }
        var out: OpaquePointer?
        try check(weida_amqp_context_owned(UInt64(threads), &out))
        handle = Handle(out) { weida_amqp_context_drop($0) }
    }

    /// Opens a connection to `host` and `port` on this context's reactor:
    /// the header exchange, the TLS and SASL dialogs if they were asked for,
    /// and open on channel 0. It returns once the peer's open arrived. The
    /// options are built and validated before a socket is opened; cancelling
    /// the task aborts the connect after one last attempt, and closing the
    /// context ends it with `.closed`.
    public func connect(
        _ host: String,
        port: UInt16 = WeidaAMQP.port,
        options: ConnectOptions = ConnectOptions()
    ) async throws -> Connection {
        let op = try options.withBuilt { try start(host, port, $0) }
        return try await finish(op)
    }

    /// Starts a connect with built options; the op is the caller's to
    /// finish.
    func start(_ host: String, _ port: UInt16, _ options: OpaquePointer) throws -> OpaquePointer {
        var op: OpaquePointer?
        try Lib.withCString(host, argument: "the host") { h in
            try handle.call { try check(weida_amqp_connection_connect($0, h, port, options, &op)) }
        }
        return try made(op, "connect")
    }

    /// Waits for the connect `op` and drops it, which aborts it when it did
    /// not finish.
    func finish(_ op: OpaquePointer) async throws -> Connection {
        defer { weida_amqp_connection_connect_op_drop(op) }
        let connection: OpaquePointer = try await Lib.wait(owner: handle, fd: { _, fd in weida_amqp_connection_connect_op_fd(op, fd) }) {
            var out: OpaquePointer?
            let status = weida_amqp_connection_connect_op_wait(op, 0, &out)
            guard try pending(status) != nil else {
                return nil
            }
            return try made(out, "connection")
        }
        return Connection(connection)
    }

    /// Releases the caller's reference to the reactor, which lives on while
    /// anything made from it does; a connect started afterwards throws
    /// `.closed`, and so does one waiting on it.
    public func close() {
        handle.close()
    }

    public var description: String {
        "Context()"
    }
}

/// Opens a connection to `host` and `port` on a reactor of its own, of
/// `options.workerThreads` threads, which the connection keeps alive (Python's
/// `connect`): `Context.connect` on a context made and released around it.
public func connect(
    _ host: String,
    port: UInt16 = WeidaAMQP.port,
    options: ConnectOptions = ConnectOptions()
) async throws -> Connection {
    var context: Context?
    defer { context?.close() }
    let op = try options.withBuilt { o in
        let fresh = try Context(workerThreads: options.workerThreads)
        context = fresh
        return try fresh.start(host, port, o)
    }
    return try await context!.finish(op)
}

/// One AMQP connection: its sessions, its state and what the peer opened
/// with. `close()` releases the handle; the AMQP close, which writes the
/// last frame and waits for the peer's, is `shutdown`. Sessions and links
/// made from it keep the connection open (R13).
public final class Connection: Sendable, CustomStringConvertible {
    let handle: Handle

    init(_ c: OpaquePointer) {
        handle = Handle(c) { weida_amqp_connection_drop($0) }
    }

    /// Begins a session, returning once the peer's answering begin arrived.
    public func begin(_ options: SessionOptions = SessionOptions()) async throws -> Session {
        var op: OpaquePointer?
        if options.isDefault {
            try handle.call { try check(weida_amqp_connection_begin($0, nil, &op)) }
        } else {
            try options.withBuilt { o in
                try handle.call { try check(weida_amqp_connection_begin($0, o, &op)) }
            }
        }
        defer { weida_amqp_connection_begin_op_drop(op) }
        let started = op
        let session: OpaquePointer = try await Lib.wait(owner: handle, fd: { _, fd in weida_amqp_connection_begin_op_fd(started, fd) }) {
            var out: OpaquePointer?
            let status = weida_amqp_connection_begin_op_wait(started, 0, &out)
            guard try pending(status) != nil else {
                return nil
            }
            return try made(out, "session")
        }
        return Session(session, connection: self)
    }

    /// Closes the connection the AMQP way (Python's `close`): close is the
    /// last frame ever written, everything already handed to the driver
    /// goes out before it, and this returns once the peer's close answered
    /// it. With a `condition` (an `amqp:` symbol) and `description` the
    /// close carries that error, which the state does not keep: the caller
    /// knows it. Idempotent. The handle stays open for `state` and `closed`
    /// until `close()`.
    public func shutdown(condition: String? = nil, description: String? = nil) async throws {
        var op: OpaquePointer?
        try Lib.withOptionalCString(condition, argument: "the condition") { c in
            try Lib.withOptionalCString(description, argument: "the description") { d in
                try handle.call { try check(weida_amqp_connection_close($0, c, d, &op)) }
            }
        }
        defer { weida_amqp_connection_close_op_drop(op) }
        let started = op
        _ = try await Lib.wait(owner: handle, fd: { _, fd in weida_amqp_connection_close_op_fd(started, fd) }) {
            try pending(weida_amqp_connection_close_op_wait(started, 0))
        }
    }

    /// Waits for the connection to leave open and reports the state it
    /// left to: closed (with the peer's condition, or the one this end
    /// closed with when it refused the peer), or failed with why. What an
    /// application does instead of a reconnect loop this package does not
    /// have: the reason is here, and redialling is the caller's.
    public func closed() async throws -> ConnectionState {
        var op: OpaquePointer?
        try handle.call { try check(weida_amqp_connection_closed($0, &op)) }
        defer { weida_amqp_connection_closed_op_drop(op) }
        let started = op
        let state: OpaquePointer = try await Lib.wait(owner: handle, fd: { _, fd in weida_amqp_connection_closed_op_fd(started, fd) }) {
            var out: OpaquePointer?
            let status = weida_amqp_connection_closed_op_wait(started, 0, &out)
            guard try pending(status) != nil else {
                return nil
            }
            return try made(out, "state")
        }
        return try ConnectionState(taking: state)
    }

    /// The connection's state now. It never waits.
    public func state() throws -> ConnectionState {
        let state = try handle.call { c in
            var out: OpaquePointer?
            try check(weida_amqp_connection_state(c, &out))
            return try made(out, "state")
        }
        return try ConnectionState(taking: state)
    }

    /// Whether a session may still be begun on the connection.
    public var isUsable: Bool {
        get throws {
            try state().isUsable
        }
    }

    /// What the peer said in its open. Read rather than assumed:
    /// `maxFrameSize` bounds this client's frames, and `channelMax` decides
    /// how many sessions it may begin.
    public func remote() throws -> RemoteOpen {
        let remote = try handle.call { c in
            var out: OpaquePointer?
            try check(weida_amqp_connection_remote(c, &out))
            return try made(out, "remote open")
        }
        return RemoteOpen(taking: remote)
    }

    /// The options the connection was made with, read back.
    public func options() throws -> ConnectionSettings {
        let options = try handle.call { c in
            var out: OpaquePointer?
            try check(weida_amqp_connection_get_options(c, &out))
            return try made(out, "connection options")
        }
        defer { weida_amqp_connection_options_drop(options) }
        return try ConnectionSettings(options)
    }

    /// Releases the caller's reference to the connection now: every wait on
    /// it throws `.closed`, every later call too. It is not the AMQP close
    /// (`shutdown`): the connection lives on while a session or link made
    /// from it does, and the last reference closes it.
    public func close() {
        handle.close()
    }

    public var description: String {
        guard let state = try? state() else {
            return "Connection(closed handle)"
        }
        return "Connection(\(state.kind.rawValue))"
    }
}

/// What the peer said in its open.
public struct RemoteOpen: Sendable, Hashable {
    public var containerID: String
    public var hostname: String?
    public var maxFrameSize: UInt32
    public var channelMax: UInt16
    /// The peer's advertised idle-time-out, nil for none.
    public var idleTimeOut: Duration?
    public var offeredCapabilities: [String]
    public var desiredCapabilities: [String]
    /// What bounds the frames this client writes.
    public var outgoingFrameSize: UInt32

    /// Whether the peer offered `capability`.
    public func offers(_ capability: String) -> Bool {
        offeredCapabilities.contains(capability)
    }

    init(taking r: OpaquePointer) {
        defer { weida_amqp_remote_open_drop(r) }
        var n = 0
        let id = weida_amqp_remote_open_container_id(r, &n)
        containerID = string(id, n) ?? ""
        let hostname = weida_amqp_remote_open_hostname(r, &n)
        self.hostname = string(hostname, n)
        maxFrameSize = weida_amqp_remote_open_max_frame_size(r)
        channelMax = weida_amqp_remote_open_channel_max(r)
        idleTimeOut = optionalMilliseconds(weida_amqp_remote_open_idle_time_out_ms(r))
        offeredCapabilities = strings(weida_amqp_remote_open_offered_capability_count(r)) {
            weida_amqp_remote_open_offered_capability_at(r, $0, $1)
        }
        desiredCapabilities = strings(weida_amqp_remote_open_desired_capability_count(r)) {
            weida_amqp_remote_open_desired_capability_at(r, $0, $1)
        }
        outgoingFrameSize = weida_amqp_remote_open_outgoing_frame_size(r)
    }
}

/// A connection's state.
public struct ConnectionState: Sendable, Equatable, CustomStringConvertible {
    public var kind: ConnectionStateKind
    /// Whether a session may still be begun.
    public var isUsable: Bool
    /// The condition the peer's close carried, or the one this end closed
    /// with when it refused the peer (a protocol violation it detected); nil
    /// for none, and nil for the condition a caller gave `shutdown`.
    public var condition: Condition?
    /// Why a failed connection failed, as it was reported.
    public var failure: String?
    /// The error a call on the connection gets once it is not usable (the
    /// peer's own condition where it gave one, `.connectionGone`
    /// otherwise); nil while it is usable.
    public var refusal: AMQPError?

    /// The state as Python's `closed()` reports it: "open", "closing",
    /// "closed", "closed: <condition>" or "failed: <reason>".
    public var description: String {
        switch kind {
        case .closed:
            condition.map { "closed: \($0.text)" } ?? "closed"
        case .failed:
            "failed: \(failure ?? "")"
        default:
            kind.rawValue
        }
    }

    init(taking s: OpaquePointer) throws {
        defer { weida_amqp_state_drop(s) }
        kind = ConnectionStateKind(wire: weida_amqp_state_kind(s)) ?? .failed
        isUsable = weida_amqp_state_is_usable(s) == 1
        condition = try Condition.taken { weida_amqp_state_condition(s, $0) }
        var n = 0
        let failure = weida_amqp_state_failure(s, &n)
        self.failure = string(failure, n)
        let status = weida_amqp_state_refusal(s)
        refusal = status < 0 ? AMQPError(status: status) : nil
    }
}
