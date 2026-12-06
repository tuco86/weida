import CWeida
import Foundation
import os
import WeidaCore

/// Answers the server's nonce for one connect whose credentials sign it
/// (`ConnectOptions.jwt` with `signer`, or `nkeySigner`): the library's
/// nonce queue (docs/c/nats.md, "The nonce queue"), whose requests the
/// caller takes from `requests()` and answers with the signature it makes.
/// The package holds no key and chooses no algorithm: an NKey signature is
/// Ed25519 over the nonce with the user's seed, which is the application's.
///
/// The library asks from the handshake and waits for the answer, so the
/// requests must be served while the connect that needs them waits: loop
/// over `requests()` in a task of its own, then connect with the signer in
/// the options. A signer serves one connect, which closes it when it
/// finished, successful or not; that ends the loop.
///
///     let signer = try Signer()
///     let serving = Task {
///         for try await request in signer.requests() {
///             try request.answer(signature: sign(seed, request.nonce), publicKey: publicKey)
///         }
///     }
///     let connection = try await Connection.connect(
///         host, port: port, options: ConnectOptions(nkeySigner: signer))
///
/// When the loop goes away while the connect waits (its task is cancelled,
/// the body leaves it with a `break`, a `return` or a `throw`), the request
/// it was handed last is refused unless it was answered, and so is every
/// later one: the connect fails with `.signature`, whose `cause` says why
/// (`SignerStopped`, `CancellationError`).
public final class Signer: Sendable, CustomStringConvertible {
    let queue: RequestQueue<Lib, NonceRequest>
    private let claimed = OSAllocatedUnfairLock(initialState: false)

    /// A nonce queue whose requests wait `bound` (rounded to whole
    /// milliseconds; 30 s, the Python package's `BOUND_MS`, by default) for
    /// their answer before the library refuses them. The connect is bounded
    /// as a whole by `ConnectOptions.handshakeTimeout` (15 s by default),
    /// which ends the exchange first unless it was raised. A negative bound
    /// is `.configuration`.
    public init(bound: Duration = .seconds(30)) throws {
        let ms = try millis(bound, "the bound")
        var out: OpaquePointer?
        try check(weida_nats_nonce_queue_new(ms, &out))
        queue = RequestQueue(
            handle: Handle(out) { weida_nats_nonce_queue_drop($0) },
            fd: weida_nats_nonce_queue_fd,
            receive: { weida_nats_nonce_queue_recv($0, 0, $1) },
            make: { NonceRequest($0, queue: $1) },
            // Dropping a request refuses it unless it was answered.
            refuse: { $0.close() }
        )
    }

    /// The server's nonces, which the loop body answers
    /// (`NonceRequest.answer(signature:publicKey:)`) or refuses
    /// (`NonceRequest.refuse(cause:)`), there or from another task while the
    /// loop runs. The sequence ends when the signer is closed (by the
    /// connect it served, once that finished). A signer is served by one
    /// loop: a second throws `.invalidArgument`.
    public func requests() -> AsyncThrowingStream<NonceRequest, any Error> {
        queue.requests()
    }

    /// Sets how long every later request waits for its answer before the
    /// library refuses it, rounded to whole milliseconds; a negative bound
    /// is `.configuration`.
    public func setBound(_ bound: Duration) throws {
        let ms = try millis(bound, "the bound")
        try queue.handle.call { try check(weida_nats_nonce_queue_set_bound_ms($0, ms)) }
    }

    /// Closes the queue: a request waiting in it and every later one is
    /// refused, and the loop over `requests()` ends.
    public func close() {
        queue.handle.close()
    }

    public var description: String {
        "Signer()"
    }

    /// Takes the signer for one connect: a signer serves one connect.
    func claim() throws {
        let taken = claimed.withLock { taken in
            defer { taken = true }
            return taken
        }
        if taken {
            throw Lib.inval("the signer serves another connect already: one signer per connect")
        }
    }

    /// `error` with the signer's cause, when it is the signature failure the
    /// cause made.
    func caused(_ error: any Error) -> any Error {
        guard var failure = error as? NATSError, failure.code == .signature, let cause = queue.cause else {
            return error
        }
        failure.cause = cause
        return failure
    }
}

/// One nonce the server sent, waiting for its signature, once. Closed
/// unanswered, it is refused.
public final class NonceRequest: Sendable, CustomStringConvertible {
    let handle: Handle
    /// The queue that handed the request, which records a refusal's cause.
    private let queue: RequestQueue<Lib, NonceRequest>
    /// The server's nonce exactly as `INFO` carried it: the octets the
    /// signature is made over, with no decoding, trimming or re-encoding.
    public let nonce: Data

    init(_ pointer: OpaquePointer, queue: RequestQueue<Lib, NonceRequest>) {
        var n = 0
        let nonce = weida_nats_nonce_request_nonce(pointer, &n)
        self.nonce = octets(nonce, n) ?? Data()
        handle = Handle(pointer) { weida_nats_nonce_request_drop($0) }
        self.queue = queue
    }

    /// Answers the request with `signature`, the base64url signature as
    /// CONNECT.sig carries it, and `publicKey`, CONNECT.nkey: the key the
    /// server verifies an NKey's signature against, nil where the identity
    /// travels in a JWT. An NKey answer without a public key fails the
    /// connect with `.signature`. A signature or key with a NUL in it cannot
    /// cross: the request is refused with that `.invalidArgument` as the
    /// connect's `cause`, which is thrown too. `.closed` when the request was
    /// answered or refused already, or its bound expired.
    public func answer(signature: String, publicKey: String? = nil) throws {
        defer { handle.close() }
        for (value, argument) in [(signature, "the signature"), (publicKey ?? "", "the public key")]
        where value.utf8.contains(0) {
            let failure = Lib.inval("\(argument) holds a NUL byte")
            try? refuse(cause: failure)
            throw failure
        }
        try Lib.withCString(signature, argument: "the signature") { sig in
            try Lib.withOptionalCString(publicKey, argument: "the public key") { key in
                try handle.call { try check(weida_nats_nonce_request_answer($0, sig, key)) }
            }
        }
    }

    /// Refuses the request: the connect fails with `.signature`, whose
    /// `cause` is `cause` when it is not nil (Python's signer that raised).
    /// `.closed` when the request was answered or refused already.
    public func refuse(cause: (any Error)? = nil) throws {
        if let cause, !handle.isClosed {
            queue.fail(cause)
        }
        defer { handle.close() }
        try handle.call { try check(weida_nats_nonce_request_refuse($0)) }
    }

    /// Releases the request; one not answered is refused.
    public func close() {
        handle.close()
    }

    public var description: String {
        "NonceRequest(\(octets: nonce))"
    }
}

extension DefaultStringInterpolation {
    /// Octets as text where they are UTF-8, their count otherwise.
    mutating func appendInterpolation(octets: Data) {
        if let text = String(bytes: octets, encoding: .utf8) {
            appendInterpolation("\"\(text)\"")
        } else {
            appendInterpolation("\(octets.count) octets")
        }
    }
}
