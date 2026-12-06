import CWeida
import Foundation
import os
import WeidaCore

/// Answers the server's AUTH rounds of enhanced authentication (4.12) for
/// one connection: the library's authentication queue (docs/c/mqtt.md, "The
/// authentication queue"), whose requests the caller takes from
/// `requests()` and answers.
///
/// The library asks from its connection's loop and waits for the answer, so
/// the requests must be served while the connect that needs them waits:
/// loop over `requests()` in a task of its own, then connect with the
/// authenticator, which takes it for the connection's lifetime, since
/// `Client.reauthenticate()` asks it again. Closing the client closes the
/// authenticator, which ends the loop; a connect that fails closes it too.
///
///     let authenticator = try Authenticator()
///     let serving = Task {
///         for try await request in authenticator.requests() {
///             try request.respond(answer(request.kind, request.data))
///         }
///     }
///     let (client, events) = try await context.connect(
///         address, options: options, authenticator: authenticator)
///
/// When the loop goes away (its task is cancelled, the body leaves it with
/// a `break`, a `return` or a `throw`), the request it was handed last is
/// refused unless it was answered, and so is every later one: the connect
/// or re-authentication fails with `.authenticationFailed`, whose `cause`
/// says why (`AuthenticatorStopped`, `CancellationError`).
public final class Authenticator: Sendable {
    let queue: RequestQueue<Lib, AuthRequest>
    private let claimed = OSAllocatedUnfairLock(initialState: false)

    /// An authentication queue whose requests wait `bound` (rounded to whole
    /// milliseconds; 30 s, the Python package's `BOUND_MS`, by default) for
    /// their answer before the library refuses them. A connect is bounded
    /// by its `connectTimeout` first.
    public init(bound: Duration = .seconds(30)) throws {
        let ms = try Lib.millis(bound, argument: "the bound")
        var out: OpaquePointer?
        try check(weida_mqtt_auth_queue_new(UInt64(ms), &out))
        queue = RequestQueue(
            handle: Handle(out) { weida_mqtt_auth_queue_drop($0) },
            fd: weida_mqtt_auth_queue_fd,
            receive: { weida_mqtt_auth_queue_recv($0, 0, $1) },
            make: { AuthRequest($0, queue: $1) },
            // Dropping a request refuses it unless it was answered.
            refuse: { $0.close() }
        )
    }

    /// The server's AUTH rounds, which the loop body answers
    /// (`AuthRequest.respond(_:)`) or refuses (`AuthRequest.refuse(cause:)`),
    /// there or from another task while the loop runs. The sequence ends
    /// when the authenticator is closed (with its client, or by a failed
    /// connect). An authenticator is served by one loop: a second throws
    /// `.invalidArgument`.
    public func requests() -> AsyncThrowingStream<AuthRequest, any Error> {
        queue.requests()
    }

    /// Sets how long every later request waits for its answer before the
    /// library refuses it, rounded to whole milliseconds.
    public func setBound(_ bound: Duration) throws {
        let ms = try Lib.millis(bound, argument: "the bound")
        try queue.handle.call { try check(weida_mqtt_auth_queue_set_bound_ms($0, UInt64(ms))) }
    }

    /// Closes the queue: a request waiting in it and every later one is
    /// refused, and the loop over `requests()` ends.
    public func close() {
        queue.handle.close()
    }

    /// Takes the authenticator for one connect: an authenticator serves one
    /// connection.
    func claim() throws {
        let taken = claimed.withLock { taken in
            defer { taken = true }
            return taken
        }
        if taken {
            throw Lib.inval("the authenticator serves another connection already: one authenticator per connect")
        }
    }

    /// `error` with the authenticator's cause, when it is the
    /// authentication failure the cause made.
    func caused(_ error: any Error) -> any Error {
        guard var failure = error as? MQTTError, failure.code == .authenticationFailed, let cause = queue.cause else {
            return error
        }
        failure.cause = cause
        return failure
    }
}

/// What an `AuthRequest` asks.
public enum AuthKind: Sendable, CustomStringConvertible {
    /// A Continue authentication: the answer becomes the client's
    /// Authentication Data.
    case challenge
    /// The server's final data, which the client verifies: any answer
    /// accepts the server, a refusal refuses it.
    case finish

    public var description: String {
        switch self {
        case .challenge: "challenge"
        case .finish: "finish"
        }
    }
}

/// One AUTH round the server asked the client to answer, once. The first
/// request of a re-authentication is a `.challenge` with no `data`: the
/// client speaks first, and its answer is its initial Authentication Data.
/// Closed unanswered, a request is refused.
public final class AuthRequest: Sendable, CustomStringConvertible {
    let handle: Handle
    /// The queue that handed the request, which records a refusal's cause.
    private let queue: RequestQueue<Lib, AuthRequest>
    /// What the request asks.
    public let kind: AuthKind
    /// The server's Authentication Data; nil when it sent none.
    public let data: Data?

    init(_ pointer: OpaquePointer, queue: RequestQueue<Lib, AuthRequest>) {
        kind = weida_mqtt_auth_request_kind(pointer) == WEIDA_MQTT_AUTH_FINISH ? .finish : .challenge
        var n = 0
        let bytes = weida_mqtt_auth_request_data(pointer, &n)
        data = optionalBytes(bytes, n)
        handle = Handle(pointer) { weida_mqtt_auth_request_drop($0) }
        self.queue = queue
    }

    /// Answers the request with `data`: a challenge's answer becomes the
    /// client's Authentication Data, any answer to a finish accepts the
    /// server. `.closed` when the request was answered or refused already,
    /// or its bound expired.
    public func respond(_ data: Data = Data()) throws {
        defer { handle.close() }
        try handle.call { r in
            try withBytes(data) { bytes, count in try check(weida_mqtt_auth_request_answer(r, bytes, count)) }
        }
    }

    /// Refuses the request: the connect or re-authentication fails with
    /// `.authenticationFailed`, whose `cause` is `cause` when it is not nil
    /// (Python's handler that raised). `.closed` when the request was
    /// answered or refused already.
    public func refuse(cause: (any Error)? = nil) throws {
        if let cause, !handle.isClosed {
            queue.fail(cause)
        }
        defer { handle.close() }
        try handle.call { try check(weida_mqtt_auth_request_refuse($0)) }
    }

    /// Releases the request; one not answered is refused.
    public func close() {
        handle.close()
    }

    public var description: String {
        "AuthRequest(\(kind))"
    }
}
