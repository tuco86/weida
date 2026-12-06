import CWeida
import Foundation
import WeidaCore

/// Owns a reactor, the library's, on which every client and server made
/// from it runs; no Swift task drives it. The reactor shuts down in the
/// background once the context and everything made from it are released
/// (R13), so closing the context first is fine. Clients and servers share a
/// reactor by sharing a context.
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
        try check(weida_http_context_owned(UInt64(threads), &out))
        handle = Handle(out) { weida_http_context_drop($0) }
    }

    /// Always throws `.runtime`: libweida_http owns its reactor and has no
    /// constructor that joins an ambient one, and a Swift program has none
    /// to join. Kept so that a caller who looks for it learns why.
    public static func current() throws -> Context {
        throw HTTPError(code: .runtime, message: "there is no ambient reactor: a Context owns its own")
    }

    /// Runs `body` with the C pointer of `context`, or of a context of its
    /// own (one worker per active processor) when it is nil, whose reference
    /// is released afterwards: what `body` made holds the reactor (R13).
    static func with<T>(_ context: Context?, _ body: (OpaquePointer) throws -> T) throws -> T {
        try (context ?? Context()).handle.call(body)
    }

    /// Releases the caller's reference to the reactor, which lives on while
    /// anything made from it does; a client or server made from it
    /// afterwards throws `.closed`.
    public func close() {
        handle.close()
    }

    public var description: String {
        "Context()"
    }
}

/// An HTTP client (`Client`): requests to any origin over pooled
/// connections, HTTP/1.1, HTTP/2 over TLS (by ALPN) and HTTP/3 over QUIC. It
/// follows no redirects and stores no cookies: a 3xx is a response. Every
/// method may be called from any task; one client serves them all.
///
/// Closing the client releases this reference to its pool: requests waiting
/// on it throw `.closed`, and what they already received stays the caller's.
public final class Client: Sendable, CustomStringConvertible {
    let handle: Handle

    /// A client on `context`'s reactor (nil: a context of the client's own)
    /// with `options`, built and validated first: options the library
    /// cannot use are `.configuration` naming the option (`Client::new`).
    public init(options: ClientOptions = ClientOptions(), context: Context? = nil) throws {
        let built = try options.build()
        defer { weida_http_client_options_drop(built) }
        var out: OpaquePointer?
        try Context.with(context) { try check(weida_http_client_new($0, built, &out)) }
        handle = Handle(out) { weida_http_client_drop($0) }
    }

    /// Sends a request with a complete body and returns the response once
    /// its head arrived (`Client::request`): `method` a token (`.get`,
    /// `"PROPFIND"`), `url` an absolute http or https URL, `headers` the
    /// request's fields, `body` its bytes (nil: none). The body goes with a
    /// `content-length`, always when it is not empty and for POST, PUT and
    /// PATCH when it is. A request the server refused unprocessed is sent
    /// once more on a fresh connection.
    ///
    /// A 3xx or a 4xx is a response, not an error. A method that is not a
    /// token is `.encodeError`, a URL the client cannot request
    /// `.invalidURL`, https without TLS terms in the options or a
    /// connection-specific field `.configuration`, `CONNECT` `.unsupported`,
    /// and a connection that cannot be made `.io` or `.timeout` (with the
    /// step as `condition`). Cancelling the task abandons the request (its
    /// connection may be closed) after one last attempt; the client serves
    /// on.
    public func request(_ method: HTTPMethod, _ url: String, headers: Fields? = nil, body: Data? = nil) async throws
        -> Response
    {
        var op: OpaquePointer?
        try start(method, url) { m, u in
            try withFields(headers) { fields in
                try withOptionalBytes(body) { data, count in
                    try handle.call { try check(weida_http_client_request($0, m, u, fields, data, count, &op)) }
                }
            }
        }
        defer { weida_http_client_request_op_drop(op) }
        let response: OpaquePointer = try await Lib.wait(
            owner: handle, fd: { _, fd in weida_http_client_request_op_fd(op, fd) }
        ) {
            var out: OpaquePointer?
            let status = weida_http_client_request_op_wait(op, 0, &out)
            return try pending(status).map { _ in out! }
        }
        return try Response(taking: response)
    }

    /// Starts a request whose body the caller writes, in parts, then
    /// finishes (`Client::open`): the arguments are `request`'s without a
    /// body, and it returns once the connection is there to write on.
    /// Without a `content-length` field the body is chunked on HTTP/1.1.
    /// Never retried.
    public func open(_ method: HTTPMethod, _ url: String, headers: Fields? = nil) async throws -> OpenRequest {
        var op: OpaquePointer?
        try start(method, url) { m, u in
            try withFields(headers) { fields in
                try handle.call { try check(weida_http_client_open($0, m, u, fields, &op)) }
            }
        }
        defer { weida_http_client_open_op_drop(op) }
        let request: OpaquePointer = try await Lib.wait(
            owner: handle, fd: { _, fd in weida_http_client_open_op_fd(op, fd) }
        ) {
            var out: OpaquePointer?
            let status = weida_http_client_open_op_wait(op, 0, &out)
            return try pending(status).map { _ in out! }
        }
        return OpenRequest(request)
    }

    /// Runs `body` with the method and the URL as C strings.
    private func start(
        _ method: HTTPMethod, _ url: String, _ body: (UnsafePointer<CChar>, UnsafePointer<CChar>) throws -> Void
    ) throws {
        try Lib.withCString(method.rawValue, argument: "the method") { m in
            try Lib.withCString(url, argument: "the URL") { u in try body(m, u) }
        }
    }

    /// Releases the client: requests waiting on it throw `.closed`.
    public func close() {
        handle.close()
    }

    public var description: String {
        "Client()"
    }
}

/// A request whose body is still being written (`OpenRequest`): its writes
/// run in order, each returning once its part reached the connection, which
/// is the backpressure. `finish` ends the body and returns the response.
/// Closing it unfinished abandons the request; a write or a finish that
/// fails or whose task is cancelled leaves it unusable.
public final class OpenRequest: Sendable, CustomStringConvertible {
    let handle: Handle

    init(_ pointer: OpaquePointer) {
        handle = Handle(pointer) { weida_http_open_request_drop($0) }
    }

    /// Sends `data` as the next part of the body (`OpenRequest::write`;
    /// copied now) and returns once it was handed to the connection.
    /// `.protocolError` past a declared `content-length`,
    /// `.connectionClosed` once the request was finished.
    public func write(_ data: Data) async throws {
        var op: OpaquePointer?
        try withBytes(data) { bytes, count in
            try handle.call { try check(weida_http_open_request_write($0, bytes, count, &op)) }
        }
        defer { weida_http_open_request_write_op_drop(op) }
        _ = try await Lib.wait(owner: handle, fd: { _, fd in weida_http_open_request_write_op_fd(op, fd) }) {
            try pending(weida_http_open_request_write_op_wait(op, 0))
        }
    }

    /// Ends the body, with `trailers` when not nil (`OpenRequest::finish`,
    /// `finish_with_trailers`; on HTTP/1.1 only a chunked body carries
    /// them, `.unsupported` otherwise), and returns the response once its
    /// head arrived. The request is spent: a later `write` or `finish` is
    /// `.connectionClosed`. `.protocolError` short of a declared
    /// `content-length`.
    public func finish(trailers: Fields? = nil) async throws -> Response {
        var op: OpaquePointer?
        try withFields(trailers) { fields in
            try handle.call { o in
                if let fields {
                    try check(weida_http_open_request_finish_with_trailers(o, fields, &op))
                } else {
                    try check(weida_http_open_request_finish(o, &op))
                }
            }
        }
        defer { weida_http_open_request_finish_op_drop(op) }
        let response: OpaquePointer = try await Lib.wait(
            owner: handle, fd: { _, fd in weida_http_open_request_finish_op_fd(op, fd) }
        ) {
            var out: OpaquePointer?
            let status = weida_http_open_request_finish_op_wait(op, 0, &out)
            return try pending(status).map { _ in out! }
        }
        return try Response(taking: response)
    }

    /// Releases the request; one not finished is abandoned.
    public func close() {
        handle.close()
    }

    public var description: String {
        "OpenRequest()"
    }
}

/// What a request yields (`Response`): the status, the version the exchange
/// used and the fields, copied out when the head arrived, and the body, an
/// `AsyncSequence` of chunks the response forwards (`for try await chunk in
/// response`, `read(max:)`, `contentLength`, `trailers`). Close the body
/// when done (`close()`): a body closed unread tells the connection the
/// caller is not reading it, and the connection serves the next request.
public struct Response: AsyncSequence, Sendable, CustomStringConvertible {
    public typealias Element = Data

    /// The status, 100 to 999.
    public let status: Status
    /// The version the exchange used.
    public let version: Version
    /// The response's fields, in the order they arrived.
    public let headers: Fields
    /// The response's body.
    public let body: Body

    /// Copies a response's head out, takes its body and drops the
    /// response, whose body is then the reader's alone.
    init(taking r: OpaquePointer) throws {
        defer { weida_http_response_drop(r) }
        status = Status(integerLiteral: Int(weida_http_response_status(r)))
        version = try Version(library: weida_http_response_version(r))
        var list: OpaquePointer?
        try check(weida_http_response_fields(r, &list))
        headers = Fields(taking: list)
        var reader: OpaquePointer?
        try check(weida_http_response_take_body(r, &reader))
        body = Body(reader)
    }

    /// The length the sender declared; nil for a body with none (chunked
    /// or close-delimited).
    public var contentLength: UInt64? {
        body.contentLength
    }

    /// The body's trailer fields once it ended with some (`Body.trailers`).
    public var trailers: Fields? {
        get throws { try body.trailers }
    }

    /// The rest of the body under the cap `max` bytes, nil for none
    /// (`Body.read(max:)`).
    public func read(max: Int?) async throws -> Data {
        try await body.read(max: max)
    }

    public func makeAsyncIterator() -> AsyncThrowingStream<Data, any Error>.Iterator {
        body.makeAsyncIterator()
    }

    /// Closes the body.
    public func close() {
        body.close()
    }

    public var description: String {
        "Response(\(status), \(version))"
    }
}
