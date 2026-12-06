import CWeida
import Foundation
import WeidaCore

/// An HTTP server, pull-style (`Server`): bound to listeners, it hands out
/// one `Exchange` per request, which the caller takes with `accept()` or
/// loops over (`for try await exchange in server`) and answers once. There
/// is no handler, no router and no middleware: a loop that takes exchanges
/// is the program's. Every method may be called from any task.
///
/// `shutdown()` stops accepting and lets the exchanges in flight finish;
/// `close()` releases this reference, and the listeners and connections end
/// with the last one (a bind or a shutdown in flight holds one), so shut
/// down first.
public final class Server: AsyncSequence, Sendable, CustomStringConvertible {
    public typealias Element = Exchange

    let handle: Handle

    /// A server on `context`'s reactor (nil: a context of the server's own),
    /// bound to nothing yet, with `options`, built and validated first:
    /// options the library cannot use are `.configuration` naming the
    /// option (`Server::new`).
    public init(options: ServerOptions = ServerOptions(), context: Context? = nil) throws {
        let built = try options.build()
        defer { weida_http_server_options_drop(built) }
        var out: OpaquePointer?
        try Context.with(context) { try check(weida_http_server_new($0, built, &out)) }
        handle = Handle(out) { weida_http_server_drop($0) }
    }

    /// Serves plain HTTP/1.1 on `address` (`Server::bind_tcp`): "ip:port"
    /// or "[v6]:port", port 0 picking one; returns the address bound. An
    /// address that is not an IP address and a port is `.invalidArgument`
    /// (the library resolves no name); one the OS refuses `.io` with its
    /// `osCode`; `.connectionClosed` after `shutdown()`.
    public func bindTCP(_ address: String) async throws -> Address {
        var op: OpaquePointer?
        try Lib.withCString(address, argument: "the address") { a in
            try handle.call { try check(weida_http_server_bind_tcp($0, a, &op)) }
        }
        defer { weida_http_server_bind_tcp_op_drop(op) }
        return try await Lib.wait(owner: handle, fd: { _, fd in weida_http_server_bind_tcp_op_fd(op, fd) }) {
            var port: UInt16 = 0
            var text: OpaquePointer?
            let status = weida_http_server_bind_tcp_op_wait(op, 0, &port, &text)
            return try pending(status).map { _ in Address(port: port, taking: text) }
        }
    }

    /// Serves HTTPS on `address` (`Server::bind_tls`): HTTP/1.1 and HTTP/2
    /// by ALPN, with `tls` copied now and built by the bind (`.tls` for
    /// terms with no identity or material the library refuses). `address`
    /// as `bindTCP`'s.
    public func bindTLS(_ address: String, tls: ServerTLS) async throws -> Address {
        let terms = try tls.build()
        defer { weida_http_tls_server_drop(terms) }
        var op: OpaquePointer?
        try Lib.withCString(address, argument: "the address") { a in
            try handle.call { try check(weida_http_server_bind_tls($0, a, terms, &op)) }
        }
        defer { weida_http_server_bind_tls_op_drop(op) }
        return try await Lib.wait(owner: handle, fd: { _, fd in weida_http_server_bind_tls_op_fd(op, fd) }) {
            var port: UInt16 = 0
            var text: OpaquePointer?
            let status = weida_http_server_bind_tls_op_wait(op, 0, &port, &text)
            return try pending(status).map { _ in Address(port: port, taking: text) }
        }
    }

    /// Serves HTTP/3 on the UDP `address` (`Server::bind_quic`), with `tls`
    /// copied now and built by the bind: TLS 1.3 only (`.tls` for terms that
    /// cannot drive it). `address` as `bindTCP`'s; the address returned is
    /// the UDP port's.
    public func bindQUIC(_ address: String, tls: ServerTLS) async throws -> Address {
        let terms = try tls.build()
        defer { weida_http_tls_server_drop(terms) }
        var op: OpaquePointer?
        try Lib.withCString(address, argument: "the address") { a in
            try handle.call { try check(weida_http_server_bind_quic($0, a, terms, &op)) }
        }
        defer { weida_http_server_bind_quic_op_drop(op) }
        return try await Lib.wait(owner: handle, fd: { _, fd in weida_http_server_bind_quic_op_fd(op, fd) }) {
            var port: UInt16 = 0
            var text: OpaquePointer?
            let status = weida_http_server_bind_quic_op_wait(op, 0, &port, &text)
            return try pending(status).map { _ in Address(port: port, taking: text) }
        }
    }

    /// The next exchange (`Server::accept`). `.connectionClosed` once
    /// `shutdown()` began, `.closed` once the server is closed. An accept
    /// whose task is cancelled loses nothing: the take stays in flight in
    /// the library, its last attempt returns an exchange that arrived in
    /// that instant, and otherwise the next accept gets it.
    public func accept() async throws -> Exchange {
        let exchange: OpaquePointer = try await handle.take(fd: weida_http_server_fd) { s in
            var out: OpaquePointer?
            let status = weida_http_server_accept(s, 0, &out)
            return try pending(status).map { _ in out! }
        }
        return try Exchange(taking: exchange)
    }

    /// The exchanges, over `accept()`: the sequence ends once `shutdown()`
    /// began and throws any other failure. Leaving the loop loses nothing.
    /// The loop body owns each exchange it is handed: it answers it, or
    /// hands it to a task that does.
    public func makeAsyncIterator() -> AsyncThrowingStream<Exchange, any Error>.Iterator {
        stream { [self] in
            do {
                return try await accept()
            } catch let failure as HTTPError where failure.code == .connectionClosed {
                return nil
            }
        }.makeAsyncIterator()
    }

    /// Stops accepting, lets the exchanges in flight finish within the
    /// options' `closeTimeout`, then drops the rest (`Server::close`, Python's
    /// `close()`). `accept()` after it is `.connectionClosed`. Cancelling the
    /// task stops the wait and the shutdown runs on.
    public func shutdown() async throws {
        var op: OpaquePointer?
        try handle.call { try check(weida_http_server_close($0, &op)) }
        defer { weida_http_server_close_op_drop(op) }
        _ = try await Lib.wait(owner: handle, fd: { _, fd in weida_http_server_close_op_fd(op, fd) }) {
            try pending(weida_http_server_close_op_wait(op, 0))
        }
    }

    /// Releases the server: a wait on it throws `.closed`, and this
    /// reference is dropped.
    public func close() {
        handle.close()
    }

    public var description: String {
        "Server()"
    }
}

/// One request a server accepted (`Exchange`): its head, copied out when it
/// arrived, its body, and the means to answer it once. The head is in
/// HTTP/2's model for every version: on HTTP/1.1 `authority` is the host
/// field (or the absolute-form target's) and `scheme` the connection's. The
/// exchange forwards its body as a response does (`for try await chunk in
/// exchange`, `read(max:)`, `contentLength`, `trailers`).
///
/// Closing an exchange that was not answered answers 500 Internal Server
/// Error and, on HTTP/1.1, closes the connection; so does one released
/// unanswered with its last reference.
public final class Exchange: AsyncSequence, Sendable, CustomStringConvertible {
    public typealias Element = Data

    /// The request method as written on the wire.
    public let method: HTTPMethod
    /// "http" or "https", the connection's.
    public let scheme: String
    /// The host and, when not the default, the port.
    public let authority: String
    /// The path and query, starting with "/".
    public let path: String
    /// The version the request came over.
    public let version: Version
    /// The client's address as "ip:port" text.
    public let peer: String
    /// The request's fields: no pseudo-fields, no `host`.
    public let headers: Fields
    /// The request's body.
    public let body: Body
    private let responder: Handle

    /// Copies an exchange's head out, takes its body and its responder,
    /// and drops the exchange, which then holds nothing.
    init(taking e: OpaquePointer) throws {
        defer { weida_http_exchange_drop(e) }
        var length = 0
        let method = weida_http_exchange_method(e, &length)
        self.method = HTTPMethod(rawValue: string(method, length) ?? "")
        scheme = WeidaHTTP.scheme(weida_http_exchange_scheme(e))
        let authority = weida_http_exchange_authority(e, &length)
        self.authority = string(authority, length) ?? ""
        let path = weida_http_exchange_path(e, &length)
        self.path = string(path, length) ?? ""
        version = try Version(library: weida_http_exchange_version(e))
        let peer = weida_http_exchange_peer(e, &length)
        self.peer = string(peer, length) ?? ""
        var list: OpaquePointer?
        try check(weida_http_exchange_fields(e, &list))
        headers = Fields(taking: list)
        var reader: OpaquePointer?
        try check(weida_http_exchange_take_body(e, &reader))
        body = Body(reader)
        var answer: OpaquePointer?
        try check(weida_http_exchange_take_responder(e, &answer))
        responder = Handle(answer) { weida_http_responder_drop($0) }
    }

    /// The length the client declared; nil for a body with none.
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

    /// Answers with a whole response (`Responder::respond_bytes`):
    /// `content-length` is set from `body` (nil: empty), and it returns once
    /// the response reached the connection. A status the library refuses
    /// (outside 100 to 999, or interim) is `.protocolError`, as is a body on a
    /// 204 or 304, and the exchange is spent either way: a second answer is
    /// `.closed`.
    public func respond(_ status: Status, headers: Fields? = nil, body: Data? = nil) async throws {
        let code = try status.wire()
        var op: OpaquePointer?
        try withFields(headers) { fields in
            try withOptionalBytes(body) { data, count in
                try responder.call {
                    try check(weida_http_responder_respond_bytes($0, code, fields, data, count, &op))
                }
            }
        }
        defer { responder.close() }
        defer { weida_http_responder_respond_bytes_op_drop(op) }
        _ = try await Lib.wait(owner: responder, fd: { _, fd in weida_http_responder_respond_bytes_op_fd(op, fd) }) {
            try pending(weida_http_responder_respond_bytes_op_wait(op, 0))
        }
    }

    /// Sends the response head (`Responder::respond`) and returns a
    /// `BodyWriter` for the body once the head reached the connection. With
    /// a `content-length` field the body must be exactly that long; without
    /// one it is chunked, and may end with trailers. Responses to HEAD, 204
    /// and 304 carry no body. The exchange is spent, as by `respond`.
    public func respondStream(_ status: Status, headers: Fields? = nil) async throws -> BodyWriter {
        let code = try status.wire()
        var op: OpaquePointer?
        try withFields(headers) { fields in
            try responder.call { try check(weida_http_responder_respond($0, code, fields, &op)) }
        }
        defer { responder.close() }
        defer { weida_http_responder_respond_op_drop(op) }
        let writer: OpaquePointer = try await Lib.wait(
            owner: responder, fd: { _, fd in weida_http_responder_respond_op_fd(op, fd) }
        ) {
            var out: OpaquePointer?
            let status = weida_http_responder_respond_op_wait(op, 0, &out)
            return try pending(status).map { _ in out! }
        }
        return BodyWriter(writer)
    }

    /// Releases the exchange: its body, and its responder, which answers 500
    /// when the exchange was not answered.
    public func close() {
        body.close()
        responder.close()
    }

    public var description: String {
        "Exchange(\(method) \(path), \(version))"
    }
}
