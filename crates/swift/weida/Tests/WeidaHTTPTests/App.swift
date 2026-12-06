// The test application of the integration tier: a server loop written the
// way a program writes it, answering every exchange its server accepts,
// each in a task of its own, until the server shuts down (the Python
// package's tests/integration/apps.py, Go's app_test.go).
//
//   - /three: abc, naming the method, path, version and scheme it saw in
//     fields;
//   - /echo: the request body read under 8 MiB, with the request's x-in
//     field answered as x-out;
//   - /stream: one, two, three as three writes with no length, then the
//     trailer x-end: done;
//   - /trailers: the request body read by chunks, and its x-in trailer
//     answered as the body;
//   - /forget: an exchange nobody answers (the 500 of a closed exchange);
//   - /refuse: a status the library refuses, which fails the respond;
//   - anything else: 404.
//
// What a handler saw that it should not have (an unexpected failure) is
// recorded by `stop()`, which every test that starts an application awaits.

import Foundation
import os
import Testing
import WeidaTestSupport

@testable import WeidaHTTP

final class App: Sendable {
    let server: Server
    /// "http://127.0.0.1:<port>", or https for a TLS or QUIC bind.
    let base: String
    /// The outcome of the respond of /refuse: the library answers the
    /// client 500 before the failed respond returns to the handler, so the
    /// client can see its response first.
    let refused = OSAllocatedUnfairLock<Result<Void, HTTPError>?>(initialState: nil)
    private let failures = OSAllocatedUnfairLock<[String]>(initialState: [])
    private let loop: Task<Void, Never>

    /// Runs the application on `server`, bound at `base`.
    init(_ server: Server, base: String) {
        self.server = server
        self.base = base
        let failures = failures
        let refused = refused
        loop = Task {
            await withTaskGroup(of: Void.self) { handlers in
                do {
                    for try await exchange in server {
                        handlers.addTask {
                            defer { exchange.close() }
                            do {
                                try await App.handle(exchange, refused)
                            } catch {
                                failures.withLock { $0.append("\(exchange.path): \(error)") }
                            }
                        }
                    }
                } catch {
                    failures.withLock { $0.append("the loop: \(error)") }
                }
            }
        }
    }

    /// A plain server on loopback with the application running.
    static func start(_ options: ServerOptions = ServerOptions()) async throws -> App {
        let server = try Server(options: options)
        let address = try await server.bindTCP("127.0.0.1:0")
        return App(server, base: "http://\(address)")
    }

    /// The port the application listens on.
    var port: UInt16 {
        UInt16(base[base.index(after: base.lastIndex(of: ":")!)...])!
    }

    private static func handle(
        _ exchange: Exchange, _ refused: OSAllocatedUnfairLock<Result<Void, HTTPError>?>
    ) async throws {
        switch exchange.path {
        case "/three":
            let fields = Fields(
                ("x-method", exchange.method.rawValue), ("x-path", exchange.path),
                ("x-version", exchange.version.description), ("x-scheme", exchange.scheme))
            try await exchange.respond(.ok, headers: fields, body: Data("abc"))
        case "/echo":
            let body = try await exchange.read(max: 8 << 20)
            var fields = Fields()
            if let value = exchange.headers["x-in"] {
                try fields.add("x-out", value)
            }
            try await exchange.respond(.ok, headers: fields, body: body)
        case "/stream":
            let writer = try await exchange.respondStream(.ok)
            defer { writer.close() }
            for part in ["one", "two", "three"] {
                try await writer.write(Data(part))
            }
            try await writer.finish(trailers: Fields(("x-end", "done")))
        case "/trailers":
            for try await _ in exchange {}
            let answer = try exchange.trailers?["x-in"] ?? "none"
            try await exchange.respond(.ok, body: Data(answer))
        case "/forget":
            return
        case "/refuse":
            do {
                try await exchange.respond(1000)
                refused.withLock { $0 = .success(()) }
            } catch let failure as HTTPError {
                refused.withLock { $0 = .failure(failure) }
            }
        default:
            try await exchange.respond(.notFound, body: Data())
        }
    }

    /// Shuts the server down, waits for the application to leave its loop,
    /// closes the server and records what its handlers saw that they should
    /// not have.
    func stop(sourceLocation: SourceLocation = #_sourceLocation) async throws {
        try await server.shutdown()
        await loop.value
        server.close()
        for failure in failures.withLock({ $0 }) {
            Issue.record("the application: \(failure)", sourceLocation: sourceLocation)
        }
    }
}

/// Requests `url` with GET and reads the body whole.
func get(_ client: Client, _ url: String) async throws -> (Response, Data) {
    let response = try await client.request(.get, url)
    defer { response.close() }
    return (response, try await response.read(max: 1 << 20))
}

/// A port nobody listens on: one the OS handed out and took back.
func freePort() throws -> UInt16 {
    let fd = socket(AF_INET, SOCK_STREAM, 0)
    guard fd >= 0 else {
        throw PeerFailure(description: "socket: errno \(errno)")
    }
    defer { close(fd) }
    var address = sockaddr_in()
    address.sin_family = sa_family_t(AF_INET)
    address.sin_addr.s_addr = inet_addr("127.0.0.1")
    var length = socklen_t(MemoryLayout<sockaddr_in>.size)
    let bound = withUnsafeMutablePointer(to: &address) {
        $0.withMemoryRebound(to: sockaddr.self, capacity: 1) { pointer in
            bind(fd, pointer, length) == 0 && getsockname(fd, pointer, &length) == 0
        }
    }
    guard bound else {
        throw PeerFailure(description: "bind: errno \(errno)")
    }
    return UInt16(bigEndian: address.sin_port)
}
