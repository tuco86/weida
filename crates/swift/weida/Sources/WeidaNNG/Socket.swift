import CWeida
import Foundation
import os
import WeidaCore

/// One socket type's functions of the C ABI that every socket has: the C
/// ABI writes that surface once per type (docs/c/nng.md, "Decisions this
/// mapping took"), and this table is how the module writes it once. Every
/// handle of the header is an `OpaquePointer` in Swift, so each entry is the
/// type's C function itself.
struct SocketKind: @unchecked Sendable {
    typealias Endpoint = (OpaquePointer?, UnsafePointer<CChar>?, OpaquePointer?, UnsafeMutablePointer<OpaquePointer?>?) -> Int32
    typealias OpWait = (OpaquePointer?, Int64, UnsafeMutablePointer<OpaquePointer?>?) -> Int32

    /// The Swift class's name, for `description`.
    let name: String
    let drop: (OpaquePointer?) -> Void
    let dial: Endpoint
    let dialFd: Readiness
    let dialWait: OpWait
    let dialDrop: (OpaquePointer?) -> Void
    let listen: Endpoint
    let listenFd: Readiness
    let listenWait: OpWait
    let listenDrop: (OpaquePointer?) -> Void
    let dialNonblocking: (OpaquePointer?, UnsafePointer<CChar>?, UnsafeMutablePointer<OpaquePointer?>?) -> Int32
    let notify: (OpaquePointer?, OpaquePointer?) -> Int32
    let pipeCount: (OpaquePointer?) -> Int
    let pipeInfos: (OpaquePointer?, UnsafeMutablePointer<OpaquePointer?>?) -> Int32
    let protocolOf: (OpaquePointer?) -> Int32
    let close: (OpaquePointer?) -> Int32
}

/// A C send of a body that starts an op, and the op's functions.
typealias SendStart = (OpaquePointer?, UnsafePointer<UInt8>?, Int, UnsafeMutablePointer<OpaquePointer?>?) -> Int32
/// A C receive at a timeout: the handle, `timeout_ms` and the message out.
typealias Receive = (OpaquePointer?, Int64, UnsafeMutablePointer<OpaquePointer?>?) -> Int32

/// What every socket has: dialling and listening, its pipes, its pipe-event
/// gate and its close. Each of the eleven socket types and `RawSocket` is a
/// final subclass with the methods of what its protocol does: NNG's
/// direction table is their methods (a `PubSocket` has no `recv`, a
/// `PullSocket` no `send`), so a call the protocol does not have does not
/// compile. Two tasks may use one socket at once: a receive suspended on it
/// does not hold it against a send. Where a protocol needs one transaction
/// at a time it says so per context, with `.state`, which is what a socket's
/// `context()` is for on REQ, REP, SURVEYOR and RESPONDENT.
///
/// `close()` releases the socket, its gate first; every wait on it throws
/// `.closed`. `closeSocket()` is `nng_close`. A socket never closed is
/// released with its last reference, its gate first too.
public class Socket: @unchecked Sendable, CustomStringConvertible {
    let handle: Handle
    let kind: SocketKind
    /// The pipe-event gate installed on the socket, if any.
    private let gate = OSAllocatedUnfairLock<PipeEvents?>(initialState: nil)

    /// Opens a socket of `kind` on `context` with `options`, through `open`
    /// (the type's `_new`, which the library validates the options in for
    /// its protocol). Subscriptions on a socket that is no SUB are refused
    /// before it opens, so that it holds no place in the context.
    init(
        _ context: Context,
        _ kind: SocketKind,
        _ options: SocketOptions?,
        sub: Bool = false,
        open: (OpaquePointer, OpaquePointer?, UnsafeMutablePointer<OpaquePointer?>) -> Int32
    ) throws {
        if let options, !options.subscribe.isEmpty, !sub {
            throw NNGError(
                code: .notSup, message: "NNG_OPT_SUB_SUBSCRIBE is a SUB option and a \(kind.name) has no subscriptions",
                condition: nil)
        }
        let built = try options?.build()
        defer {
            if let built {
                weida_nng_socket_options_drop(built)
            }
        }
        var out: OpaquePointer?
        try context.open { c in try check(open(c, built, &out)) }
        handle = Handle(out) { kind.drop($0) }
        self.kind = kind
    }

    deinit {
        // The gate first: a queue dropped while installed rejects every new
        // pipe.
        gate.withLock { $0 }?.close()
        handle.close()
    }

    /// Dials `url` and returns once the peer's protocol header has arrived,
    /// which is what NNG's synchronous `nng_dial` does, with the URL. The
    /// dialler keeps redialling the pipe whenever it closes; it is no object
    /// here. `options` configure this dialler only; nil is the socket's.
    ///
    /// `.connRefused` when nothing listens (no retry starts), `.addrInval`
    /// or `.notSup` for a URL the library refuses, `.proto` for a peer whose
    /// protocol may not pair with this one, `.peerAuth` for a TLS peer that
    /// failed verification or a pipe the socket's gate rejected (its `cause`
    /// says why when the loop serving the gate went away), `.timedOut` past
    /// the handshake timeout. The gate must be served while this waits
    /// (`PipeEvents`). Cancelling the task stops the dial after one last
    /// attempt.
    @discardableResult
    public func dial(_ url: String, options: EndpointOptions? = nil) async throws -> String {
        let dialer = try await endpoint(url, options, kind.dial, kind.dialFd, kind.dialWait, kind.dialDrop)
        defer { weida_nng_dialer_drop(dialer) }
        var n = 0
        let text = weida_nng_dialer_url(dialer, &n)
        return string(text, n) ?? ""
    }

    /// Listens on `url` and accepts automatically, and returns the endpoint
    /// actually bound: the only way to learn the port behind a `:0`.
    /// `options` configure this listener only (its receive limit); nil is
    /// the socket's. `.addrInUse` for an address bound already, `.addrInval`
    /// or `.notSup` for a URL the library refuses, `.invalidValue` for TLS
    /// terms the library refuses for a listener.
    @discardableResult
    public func listen(_ url: String, options: EndpointOptions? = nil) async throws -> String {
        let listener = try await endpoint(url, options, kind.listen, kind.listenFd, kind.listenWait, kind.listenDrop)
        defer { weida_nng_listener_drop(listener) }
        var n = 0
        let text = weida_nng_listener_url(listener, &n)
        return string(text, n) ?? ""
    }

    /// Runs a dial or listen op to its end: the dialler or listener.
    private func endpoint(
        _ url: String,
        _ options: EndpointOptions?,
        _ start: SocketKind.Endpoint,
        _ fd: Readiness,
        _ wait: SocketKind.OpWait,
        _ drop: (OpaquePointer?) -> Void
    ) async throws -> OpaquePointer {
        let built = try options?.build()
        defer {
            if let built {
                weida_nng_endpoint_options_drop(built)
            }
        }
        var op: OpaquePointer?
        try Lib.withCString(url, argument: "the URL") { u in
            try handle.call { try check(start($0, u, built, &op)) }
        }
        defer { drop(op) }
        do {
            return try await Lib.wait(owner: handle, fd: { _, out in fd(op, out) }) {
                var out: OpaquePointer?
                let status = wait(op, 0, &out)
                return try pending(status).map { _ in out! }
            }
        } catch {
            throw caused(error)
        }
    }

    /// Creates the dialler and returns at once with the URL
    /// (`NNG_FLAG_NONBLOCK`): the pipe appears whenever the peer does,
    /// retrying with the reconnect backoff.
    @discardableResult
    public func dialNowait(_ url: String) throws -> String {
        var dialer: OpaquePointer?
        try Lib.withCString(url, argument: "the URL") { u in
            try handle.call { try check(kind.dialNonblocking($0, u, &dialer)) }
        }
        defer { weida_nng_dialer_drop(dialer) }
        var n = 0
        let text = weida_nng_dialer_url(dialer, &n)
        return string(text, n) ?? ""
    }

    /// How many pipes the socket can talk to right now.
    public var pipeCount: Int {
        get throws {
            try handle.call { kind.pipeCount($0) }
        }
    }

    /// A snapshot of the socket's pipes, in id order.
    public func pipes() throws -> [PipeInfo] {
        var infos: OpaquePointer?
        try handle.call { try check(kind.pipeInfos($0, &infos)) }
        return try PipeInfo.taking(infos!)
    }

    /// The protocol the socket speaks.
    public var `protocol`: SPProtocol {
        get throws {
            let wire = try handle.call { kind.protocolOf($0) }
            guard let known = SPProtocol(rawValue: wire) else {
                throw Lib.inval("libweida_nng answered the protocol \(wire), which this package does not name")
            }
            return known
        }
    }

    /// `nng_close`: stops dialling and accepting, closes every pipe and
    /// discards what is queued. The socket stays an object until `close()`;
    /// every wait on it ends with `.objectClosed`. A second call does
    /// nothing more.
    public func closeSocket() throws {
        try handle.call { try check(kind.close($0)) }
    }

    /// Releases the socket: its pipe-event gate is removed and closed first,
    /// every wait on the socket throws `.closed`, and the socket closes once
    /// nothing of the library holds it any more, after the messages already
    /// queued have been written (`closeSocket()` discards them). A second
    /// call does nothing.
    public func close() {
        gate.withLock { $0 }?.close()
        handle.close()
    }

    /// Whether the socket was released.
    public var isClosed: Bool {
        handle.isClosed
    }

    public var description: String {
        guard let wire = try? `protocol`, let pipes = try? pipeCount else {
            return "\(kind.name)(closed)"
        }
        return "\(kind.name)(\(wire), pipes: \(pipes))"
    }

    /// Installs a pipe-event queue on the socket and returns it: the gate
    /// whose `AddPre` questions (a connection that wants to become a pipe)
    /// the caller answers while dials and listens wait, and the `AddPost`
    /// and `RemPost` events it is told (`PipeEvents`). `bound` is how long
    /// an unanswered question waits before the library rejects the pipe,
    /// rounded to whole milliseconds. A socket has one gate until it is
    /// closed: another is `.state`.
    public func pipeEvents(bound: Duration = defaultHandshakeTimeout) throws -> PipeEvents {
        let ms = UInt64(try Lib.millis(bound, argument: "the bound"))
        return try gate.withLock { gate in
            if gate != nil {
                throw NNGError(
                    code: .state, message: "this socket has a pipe-event queue already: close it first", condition: nil)
            }
            let events = try PipeEvents(boundMs: ms, socket: handle, kind: kind) { [weak self] events in
                self?.removeGate(events)
            }
            do {
                try handle.call { s in
                    try events.queue.handle.call { q in try check(kind.notify(s, q)) }
                }
            } catch {
                events.queue.handle.close()
                throw error
            }
            gate = events
            return events
        }
    }

    /// Forgets `events` as the socket's gate, if it is (its `close()`
    /// removed it from the socket).
    private func removeGate(_ events: PipeEvents) {
        gate.withLock { gate in
            if gate === events {
                gate = nil
            }
        }
    }

    /// `error` with the gate's cause, when it is the `.peerAuth` of a pipe
    /// the gate refused because its loop went away.
    func caused(_ error: any Error) -> any Error {
        guard var failure = error as? NNGError, failure.code == .peerAuth,
            let cause = gate.withLock({ $0 })?.queue.cause
        else {
            return error
        }
        failure.cause = cause
        return failure
    }

    // The parts of the subclasses' surfaces, each over the type's C
    // functions.

    /// Takes the next message's body: a try on the socket's readiness
    /// descriptor. A message taken in the last attempt of a cancelled
    /// receive is its result, and one not yet taken stays in the library for
    /// the next receive: nothing is lost.
    func receive(_ fd: Readiness, _ recv: Receive) async throws -> Data {
        try await receiveBody(handle, fd, recv)
    }

    /// One try: the next message's body if one is queued, NNG's EAGAIN
    /// (`.wouldBlock`) if none is.
    func receiveNowait(_ recv: Receive) throws -> Data {
        try handle.call { p in
            var out: OpaquePointer?
            let status = recv(p, 0, &out)
            guard try pending(status) != nil else {
                throw NNGError.wouldBlock
            }
            return takeBody(out!)
        }
    }

    /// Runs a send op to its end.
    func send(
        _ body: Data, _ start: SendStart, _ fd: Readiness, _ wait: (OpaquePointer?, Int64) -> Int32,
        _ drop: (OpaquePointer?) -> Void
    ) async throws {
        try await sendBody(handle, body, start, fd, wait, drop)
    }

    /// A send that does not wait: queued if a peer can take it now,
    /// `.timedOut` (NNG's answer) if none can.
    func trySend(_ body: Data, _ send: (OpaquePointer?, UnsafePointer<UInt8>?, Int) -> Int32) throws {
        try handle.call { p in
            try withBytes(body) { try check(send(p, $0, $1)) }
        }
    }

    /// A broadcast, which never waits: one copy to every peer, and what
    /// became of them.
    func broadcast(
        _ body: Data,
        _ send: (OpaquePointer?, UnsafePointer<UInt8>?, Int, UnsafeMutablePointer<Int>?, UnsafeMutablePointer<Int>?) -> Int32
    ) throws -> Broadcast {
        var queued = 0
        var dropped = 0
        try handle.call { p in
            try withBytes(body) { try check(send(p, $0, $1, &queued, &dropped)) }
        }
        return Broadcast(queued: queued, dropped: dropped)
    }

    /// A reading of the socket that never fails but once it is closed.
    func reading<T>(_ get: (OpaquePointer) -> T) throws -> T {
        try handle.call(get)
    }
}

/// Takes the next message's body of the handle `h` (a socket or a context).
func receiveBody(_ h: Handle, _ fd: Readiness, _ recv: Receive) async throws -> Data {
    let message: OpaquePointer = try await h.wait(fd: fd) { p in
        var out: OpaquePointer?
        let status = recv(p, 0, &out)
        return try pending(status).map { _ in out! }
    }
    return takeBody(message)
}

/// Starts a send of `body` on the handle `h`, waits for it and drops it: a
/// send not yet queued when the task is cancelled is withdrawn.
func sendBody(
    _ h: Handle, _ body: Data, _ start: SendStart, _ fd: Readiness, _ wait: (OpaquePointer?, Int64) -> Int32,
    _ drop: (OpaquePointer?) -> Void
) async throws {
    var op: OpaquePointer?
    try h.call { p in
        try withBytes(body) { try check(start(p, $0, $1, &op)) }
    }
    defer { drop(op) }
    _ = try await Lib.wait(owner: h, fd: { _, out in fd(op, out) }) {
        try pending(wait(op, 0))
    }
}

/// One `nng_ctx`: a transaction of its own on a socket (a REQ's request, a
/// REP's received request, a survey with its own deadline). Each of the
/// three context types is a final subclass; a context keeps the socket it
/// was opened on. `close()` is `nng_ctx_close`: every wait on it throws
/// `.closed`.
public class SocketContext: @unchecked Sendable, CustomStringConvertible {
    let handle: Handle
    /// The socket the context was opened on, kept while the context lives.
    let socket: Socket
    private let idOf: (OpaquePointer?) -> UInt64
    private let start: SendStart
    private let sendFd: Readiness
    private let sendWait: (OpaquePointer?, Int64) -> Int32
    private let sendDrop: (OpaquePointer?) -> Void
    private let recv: Receive
    private let recvFd: Readiness

    init(
        _ socket: Socket,
        open: (OpaquePointer?, UnsafeMutablePointer<OpaquePointer?>?) -> Int32,
        drop: @escaping (OpaquePointer?) -> Void,
        id: @escaping (OpaquePointer?) -> UInt64,
        send: @escaping SendStart,
        sendFd: @escaping Readiness,
        sendWait: @escaping (OpaquePointer?, Int64) -> Int32,
        sendDrop: @escaping (OpaquePointer?) -> Void,
        recv: @escaping Receive,
        recvFd: @escaping Readiness
    ) throws {
        var out: OpaquePointer?
        try socket.handle.call { try check(open($0, &out)) }
        handle = Handle(out) { drop($0) }
        self.socket = socket
        idOf = id
        start = send
        self.sendFd = sendFd
        self.sendWait = sendWait
        self.sendDrop = sendDrop
        self.recv = recv
        self.recvFd = recvFd
    }

    /// `nng_ctx_id`: the context's number within its socket.
    public var id: UInt64 {
        get throws {
            try handle.call { idOf($0) }
        }
    }

    /// Sends one message on this context, whole: bounded by the socket's
    /// `sendTimeout` (`.timedOut`); a message not yet queued when the task
    /// is cancelled is withdrawn.
    public func send(_ body: Data) async throws {
        try await sendBody(handle, body, start, sendFd, sendWait, sendDrop)
    }

    /// Receives the next message's body on this context: bounded by the
    /// socket's `recvTimeout` (`.timedOut`), losing nothing when the task is
    /// cancelled.
    public func recv() async throws -> Data {
        try await receiveBody(handle, recvFd, recv)
    }

    /// Closes the context (`nng_ctx_close`); every wait on it throws
    /// `.closed`. A second call does nothing.
    public func close() {
        handle.close()
    }

    public var description: String {
        let name = String(describing: type(of: self))
        guard let id = try? id else {
            return "\(name)(closed)"
        }
        return "\(name)(id: \(id))"
    }
}
