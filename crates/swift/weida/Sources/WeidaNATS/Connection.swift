import CWeida
import Foundation
import os
import WeidaCore

/// A `weida_nats_context`, the library's reactor: made by
/// `Connection.connect` for its connection and shared by
/// `Connection.connectSharing`. It counts the connections that run on it and
/// is closed with the last one closed; one never closed is released with its
/// last reference. The library's reactor lives on while anything made from
/// it does (R13).
final class Reactor: Sendable {
    let handle: Handle
    private let users = OSAllocatedUnfairLock(initialState: 1)

    /// A reactor of `workerThreads` threads, counting one user; 0 is the
    /// library's `.runtime`.
    init(workerThreads: Int) throws {
        var out: OpaquePointer?
        try check(weida_nats_context_owned(UInt64(workerThreads), &out))
        handle = Handle(out) { weida_nats_context_drop($0) }
    }

    /// Counts one more user; false once the reactor was released.
    func acquire() -> Bool {
        users.withLock { users in
            guard users > 0 else {
                return false
            }
            users += 1
            return true
        }
    }

    /// Counts one user less and closes the reactor with the last.
    func release() {
        let last = users.withLock { users in
            users -= 1
            return users == 0
        }
        if last {
            handle.close()
        }
    }
}

/// The application's end of one connection to one server. Every method may
/// be called from any task.
///
/// `close()` releases this handle: the library ends the connection with its
/// last handle (this one, and every subscription and refusals reader made
/// from it), after writing what was queued, so a subscription kept while the
/// connection is closed still has its messages. `shutdown()` ends the
/// connection now. Closing the connection ends every wait on it, an
/// operation's included, with `.closed` (B-403: as in JavaScript, the JVM,
/// Go and WeidaMQTT).
public final class Connection: Sendable, CustomStringConvertible {
    let handle: Handle
    let reactor: Reactor
    private let released = OSAllocatedUnfairLock(initialState: false)

    private init(_ c: OpaquePointer, reactor: Reactor) {
        handle = Handle(c) { weida_nats_connection_drop($0) }
        self.reactor = reactor
    }

    deinit {
        release()
    }

    /// Connects to `host` (a name or an address) at `port` on a reactor of
    /// its own of `workerThreads` threads (one is enough for a driver whose
    /// work is a socket and a timer; 0 is the library's `.runtime`, a
    /// negative count `.configuration`): it reads the server's INFO, sends
    /// CONNECT and returns once the PONG that confirms it arrived. A server
    /// whose INFO demands TLS is `.tlsRequired` unless `options.tls` is
    /// given; with it, TLS completes before any ordinary traffic. A signer
    /// in the options is served while the connect waits (`Signer`) and
    /// closed when it finished; a refused nonce is `.signature`, its `cause`
    /// the signer's.
    ///
    /// The options, the host and the TLS terms are built and validated
    /// before anything starts. Cancelling the task aborts the connect after
    /// one last attempt.
    public static func connect(
        _ host: String,
        port: UInt16,
        options: ConnectOptions = ConnectOptions(),
        workerThreads: Int = 1
    ) async throws -> Connection {
        if workerThreads < 0 {
            throw configuration("workerThreads is at least 1, not \(workerThreads)")
        }
        let (built, signer) = try options.build()
        defer { weida_nats_connection_options_drop(built) }
        let reactor = try Reactor(workerThreads: workerThreads)
        do {
            return try await dial(host, port, options, built, signer, on: reactor)
        } catch {
            reactor.release()
            throw error
        }
    }

    /// Connects as `connect` does on `other`'s reactor: two connections, to
    /// two clusters say, over one thread pool. The reactor lives on while a
    /// connection runs on it. A closed `other` is `.closed`.
    public static func connectSharing(
        _ other: Connection,
        _ host: String,
        port: UInt16,
        options: ConnectOptions = ConnectOptions()
    ) async throws -> Connection {
        let (built, signer) = try options.build()
        defer { weida_nats_connection_options_drop(built) }
        guard !other.handle.isClosed, other.reactor.acquire() else {
            throw Lib.closed
        }
        do {
            return try await dial(host, port, options, built, signer, on: other.reactor)
        } catch {
            other.reactor.release()
            throw error
        }
    }

    /// Always throws `.runtime`: libweida_nats owns its reactor and has no
    /// constructor that joins an ambient one, and a Swift program has none to
    /// join. Kept so that a caller who looks for it learns why;
    /// `connectSharing` is the way to share a reactor.
    public static func connectCurrent() throws -> Connection {
        throw NATSError(code: .runtime, message: "there is no ambient reactor: a connection owns its own, or shares another's")
    }

    /// Starts the connect on `reactor` with the built options, the host and
    /// the TLS terms, waits for it while the signer is served, and closes
    /// the signer once it finished. A refusal before the start leaves the
    /// signer unclaimed.
    private static func dial(
        _ host: String,
        _ port: UInt16,
        _ options: ConnectOptions,
        _ built: OpaquePointer,
        _ signer: Signer?,
        on reactor: Reactor
    ) async throws -> Connection {
        var op: OpaquePointer?
        try Lib.withCString(host, argument: "the host") { chost in
            try options.withTLS { terms in
                try signer?.claim()
                do {
                    let handles = [reactor.handle] + [signer?.queue.handle].compactMap { $0 }
                    try Handle.callAll(handles) { pointers in
                        let queue = signer == nil ? nil : pointers[1]
                        if let terms {
                            try check(weida_nats_connection_connect_tls(pointers[0], chost, port, built, terms, queue, &op))
                        } else {
                            try check(weida_nats_connection_connect(pointers[0], chost, port, built, queue, &op))
                        }
                    }
                } catch {
                    signer?.close()
                    throw error
                }
            }
        }
        defer { weida_nats_connection_connect_op_drop(op) }
        let connected: OpaquePointer
        do {
            connected = try await Lib.wait(owner: reactor.handle, fd: { _, fd in weida_nats_connection_connect_op_fd(op, fd) }) {
                var out: OpaquePointer?
                let status = weida_nats_connection_connect_op_wait(op, 0, &out)
                return try pending(status).map { _ in out! }
            }
        } catch {
            let failure = signer?.caused(error) ?? error
            signer?.close()
            throw failure
        }
        signer?.close()
        return Connection(connected, reactor: reactor)
    }

    /// The server's INFO as it now stands, a snapshot.
    public var info: RemoteInfo {
        get throws {
            try handle.call { c in
                var out: OpaquePointer?
                try check(weida_nats_connection_info(c, &out))
                return RemoteInfo(taking: try made(out))
            }
        }
    }

    /// INFO.max_payload as the last INFO left it: the largest publication
    /// the server accepts, which every publish is checked against before
    /// anything is written. It is here to be read, not re-applied.
    public var maxPayload: UInt64 {
        get throws {
            try handle.call { c in
                var out: UInt64 = 0
                try check(weida_nats_connection_max_payload(c, &out))
                return out
            }
        }
    }

    /// Whether headers were negotiated: what HPUB needs, and what lets a
    /// `NATS/1.0 503` arrive.
    public var headersSupported: Bool {
        get throws { try flag(weida_nats_connection_headers_supported) }
    }

    /// Whether the server has said it is draining (INFO.ldm).
    public var isLameDuck: Bool {
        get throws { try flag(weida_nats_connection_is_lame_duck) }
    }

    private func flag(_ get: (OpaquePointer?) -> Int32) throws -> Bool {
        try handle.call { c in
            let status = get(c)
            try check(status)
            return status == 1
        }
    }

    /// Where the connection is now.
    public var state: State {
        get throws {
            try handle.call { c in
                var out: OpaquePointer?
                try check(weida_nats_connection_state(c, &out))
                return State(taking: try made(out))
            }
        }
    }

    /// A reader of the refusals the server sends from now on: the `-ERR`s
    /// that leave the connection alone. Publishing succeeds when the
    /// operation was queued, and nothing more: this is where an application
    /// learns that a publish was not accepted.
    public func refusals() throws -> Refusals {
        try handle.call { c in
            var out: OpaquePointer?
            try check(weida_nats_connection_refusals(c, &out))
            return Refusals(try made(out))
        }
    }

    /// Publishes `payload` on `subject` (PUB). Returning means the operation
    /// was queued for the driver and nothing more: Core NATS has no publish
    /// acknowledgement. `flush()` is how a caller learns the server read it,
    /// `refusals()` how it learns the server did not accept it. A payload
    /// above `maxPayload` is `.payloadTooLarge` (`max` the bound) before
    /// anything is written; a subject this client will not send
    /// `.invalidSubject`.
    public func publish(_ subject: String, _ payload: Data) async throws {
        var op: OpaquePointer?
        try Lib.withCString(subject, argument: "the subject") { s in
            try withBytes(payload) { data, count in
                try handle.call { try check(weida_nats_connection_publish($0, s, data, count, &op)) }
            }
        }
        try await waitPublish(op)
    }

    /// Publishes with a reply subject and a header block (PUB or HPUB), as
    /// `publish` otherwise. The reply subject is what makes a publication a
    /// request: where a responder publishes its answer. `headers` is the
    /// block in order (a name may repeat); nil sends none, an empty array an
    /// empty block. `status` (three digits; above 999 `.invalidArgument`) and
    /// `statusDescription` are the block's status line after `NATS/1.0`, and
    /// either sends a block too. A block needs `headersSupported`, else
    /// `.headersUnsupported`.
    public func publishWith(
        _ subject: String,
        replyTo: String? = nil,
        headers: [Header]? = nil,
        status: Int? = nil,
        statusDescription: String? = nil,
        payload: Data = Data()
    ) async throws {
        var op: OpaquePointer?
        try Lib.withCString(subject, argument: "the subject") { s in
            try Lib.withOptionalCString(replyTo, argument: "the reply subject") { reply in
                try withHeaders(headers, status: status, statusDescription: statusDescription) { block in
                    try withBytes(payload) { data, count in
                        try handle.call { try check(weida_nats_connection_publish_with($0, s, reply, block, data, count, &op)) }
                    }
                }
            }
        }
        try await waitPublish(op)
    }

    private func waitPublish(_ op: OpaquePointer?) async throws {
        defer { weida_nats_connection_publish_op_drop(op) }
        _ = try await Lib.wait(owner: handle, fd: { _, fd in weida_nats_connection_publish_op_fd(op, fd) }) {
            try pending(weida_nats_connection_publish_op_wait(op, 0))
        }
    }

    /// Subscribes to `subject`, which may hold the wildcards `*` and `>`
    /// (SUB): one copy of every matching publication. A pattern this client
    /// will not send is `.invalidSubject`, a full subscription table
    /// `.tooManySubscriptions` (`max` its size).
    public func subscribe(_ subject: String) async throws -> Subscription {
        var op: OpaquePointer?
        try Lib.withCString(subject, argument: "the subject") { s in
            try handle.call { try check(weida_nats_connection_subscribe($0, s, &op)) }
        }
        return try await waitSubscribe(op)
    }

    /// Subscribes joining the queue group `queueGroup` (SUB <subject> <queue
    /// group> <sid>): one copy per publication between all members of the
    /// group. A queue group is not a broker queue: an ordinary subscription
    /// beside one still gets its own copy, and which member receives a
    /// publication is the server's choice.
    public func subscribeWithQueueGroup(_ subject: String, _ queueGroup: String) async throws -> Subscription {
        var op: OpaquePointer?
        try Lib.withCString(subject, argument: "the subject") { s in
            try Lib.withCString(queueGroup, argument: "the queue group") { group in
                try handle.call { try check(weida_nats_connection_subscribe_with_queue_group($0, s, group, &op)) }
            }
        }
        return try await waitSubscribe(op)
    }

    private func waitSubscribe(_ op: OpaquePointer?) async throws -> Subscription {
        defer { weida_nats_connection_subscribe_op_drop(op) }
        let subscription: OpaquePointer = try await Lib.wait(
            owner: handle, fd: { _, fd in weida_nats_connection_subscribe_op_fd(op, fd) }
        ) {
            var out: OpaquePointer?
            let status = weida_nats_connection_subscribe_op_wait(op, 0, &out)
            return try pending(status).map { _ in out! }
        }
        return try Subscription(subscription)
    }

    /// Publishes a request on `subject` and waits for one reply, for at most
    /// `window` (rounded to whole milliseconds): the window is not optional,
    /// since a request that can hang is the failure it exists to prevent,
    /// and it is not the task's cancellation, which is the caller's own
    /// patience. Three outcomes, three facts: a reply; `.noResponders`, in
    /// one round trip, where nobody was subscribed then (the server's 503,
    /// where headers and no-responders were negotiated); and
    /// `.requestTimeout`, where the window closed and somebody may well have
    /// been listening. A negative window is `.configuration`.
    public func request(_ subject: String, _ payload: Data, window: Duration) async throws -> Message {
        let ms = try millis(window, "the window")
        var op: OpaquePointer?
        try Lib.withCString(subject, argument: "the subject") { s in
            try withBytes(payload) { data, count in
                try handle.call { try check(weida_nats_connection_request($0, s, data, count, ms, &op)) }
            }
        }
        defer { weida_nats_connection_request_op_drop(op) }
        let reply: OpaquePointer = try await Lib.wait(owner: handle, fd: { _, fd in weida_nats_connection_request_op_fd(op, fd) }) {
            var out: OpaquePointer?
            let status = weida_nats_connection_request_op_wait(op, 0, &out)
            return try pending(status).map { _ in out! }
        }
        return try Message(taking: reply)
    }

    /// Publishes a request and collects every reply that arrives inside
    /// `window`, up to `maxReplies`: scatter-gather. It returns what arrived
    /// when the window closed, in arrival order, which may be nothing: the
    /// caller asked for a window, not for an answer. A `NATS/1.0 503` is
    /// still `.noResponders`. `maxReplies` of 0 or above 2^61 - 1 is
    /// `.configuration`.
    public func requestMany(_ subject: String, _ payload: Data, window: Duration, maxReplies: UInt64) async throws -> [Message] {
        let ms = try millis(window, "the window")
        var op: OpaquePointer?
        try Lib.withCString(subject, argument: "the subject") { s in
            try withBytes(payload) { data, count in
                try handle.call { try check(weida_nats_connection_request_many($0, s, data, count, ms, maxReplies, &op)) }
            }
        }
        defer { weida_nats_connection_request_many_op_drop(op) }
        let replies: OpaquePointer = try await Lib.wait(
            owner: handle, fd: { _, fd in weida_nats_connection_request_many_op_fd(op, fd) }
        ) {
            var out: OpaquePointer?
            let status = weida_nats_connection_request_many_op_wait(op, 0, &out)
            return try pending(status).map { _ in out! }
        }
        return try takeReplies(replies)
    }

    /// Sends a PING and returns on its PONG: the protocol's only round trip,
    /// and so the only way to learn that the server has read everything
    /// written before it. Not a delivery confirmation: Core NATS has none.
    /// It is bounded by the connection's `handshakeTimeout`
    /// (`.handshakeTimeout`).
    public func flush() async throws {
        var op: OpaquePointer?
        try handle.call { try check(weida_nats_connection_flush($0, &op)) }
        defer { weida_nats_connection_flush_op_drop(op) }
        _ = try await Lib.wait(owner: handle, fd: { _, fd in weida_nats_connection_flush_op_fd(op, fd) }) {
            try pending(weida_nats_connection_flush_op_wait(op, 0))
        }
    }

    /// Ends the connection (the Python package's `close`): there is no CLOSE
    /// verb, so every operation queued before it is written first (within
    /// `writeTimeout`) and the transport is closed; the subscriptions end.
    /// Idempotent: shutting a closed connection down succeeds. The handle
    /// stays for `state`; `close()` releases it.
    public func shutdown() async throws {
        var op: OpaquePointer?
        try handle.call { try check(weida_nats_connection_close($0, &op)) }
        defer { weida_nats_connection_close_op_drop(op) }
        _ = try await Lib.wait(owner: handle, fd: { _, fd in weida_nats_connection_close_op_fd(op, fd) }) {
            try pending(weida_nats_connection_close_op_wait(op, 0))
        }
    }

    /// Waits for the server to enter Lame Duck Mode: true when an INFO
    /// carried the notice (the server is draining its clients, and the
    /// caller has this much warning to redial, to `RemoteInfo.connectURLs`),
    /// false when the connection ended first. Unbounded, and finite all the
    /// same: a connection that never drains ends.
    public func lameDuckNotice() async throws -> Bool {
        var op: OpaquePointer?
        try handle.call { try check(weida_nats_connection_lame_duck_notice($0, &op)) }
        defer { weida_nats_connection_lame_duck_notice_op_drop(op) }
        return try await Lib.wait(owner: handle, fd: { _, fd in weida_nats_connection_lame_duck_notice_op_fd(op, fd) }) {
            var notified: Int32 = 0
            let status = weida_nats_connection_lame_duck_notice_op_wait(op, 0, &notified)
            return try pending(status).map { _ in notified == 1 }
        }
    }

    /// Waits for the connection to stop being usable and returns the state
    /// it left to, which says why.
    public func closed() async throws -> State {
        var op: OpaquePointer?
        try handle.call { try check(weida_nats_connection_closed($0, &op)) }
        defer { weida_nats_connection_closed_op_drop(op) }
        let state: OpaquePointer = try await Lib.wait(owner: handle, fd: { _, fd in weida_nats_connection_closed_op_fd(op, fd) }) {
            var out: OpaquePointer?
            let status = weida_nats_connection_closed_op_wait(op, 0, &out)
            return try pending(status).map { _ in out! }
        }
        return State(taking: state)
    }

    /// Releases the connection's handle; every wait on it, an operation's
    /// included, throws `.closed`. The connection ends with its last handle
    /// (subscriptions and refusals readers hold it too), after writing what
    /// was queued; `shutdown()` first for an end now.
    public func close() {
        handle.close()
        release()
    }

    /// Gives this connection's share of the reactor back, once.
    private func release() {
        let first = released.withLock { released in
            defer { released = true }
            return !released
        }
        if first {
            reactor.release()
        }
    }

    public var description: String {
        guard let state = try? state, let payload = try? maxPayload else {
            return "Connection(released)"
        }
        return "Connection(\(state), maxPayload: \(payload))"
    }
}

/// The handle a call wrote, which the library promises on success.
func made(_ pointer: OpaquePointer?) throws -> OpaquePointer {
    guard let pointer else {
        throw Lib.inval("weida_nats returned no handle")
    }
    return pointer
}
