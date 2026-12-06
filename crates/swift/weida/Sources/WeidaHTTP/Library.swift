// weida's HTTP/1.1, HTTP/2 and HTTP/3 client and server for Swift: the
// module WeidaHTTP over the C ABI libweida_http (docs/c/http.md), whose
// functions it links from libweida_full.a through the C module CWeida. Its
// API is the Python package weida_http's in Swift's idiom
// (docs/libraries/http-swift.md): a Client sends requests and yields
// Responses whose Body is an AsyncSequence of chunks, a Server binds TCP,
// TLS and QUIC listeners and yields Exchanges to answer, every method that
// waits is `async throws`, and a failure is an HTTPError whose `kind` is the
// Python package's exception class.
//
//     let client = try Client()
//     let response = try await client.request(.get, "http://127.0.0.1:8080/hello")
//     print(response.status, response.headers["content-type"] ?? "")
//     let body = try await response.read(max: 1 << 20)  // a cap is required: nil is none
//
//     let server = try Server()
//     let address = try await server.bindTCP("127.0.0.1:0")
//     for try await exchange in server {
//         try await exchange.respond(.ok, body: Data("hello".utf8))
//     }
//
// No redirects, no cookies, no content decoding: a 3xx is a response. No
// call blocks in C: every C call only tries, and a call that would block
// suspends its task on the readiness descriptor of its handle or op until
// the next try can succeed, the task is cancelled, or the handle is closed
// (WeidaCore).

import CWeida
import WeidaCore

/// libweida_http as WeidaCore sees it (WeidaCore's README.md, "A target").
enum Lib: Library {
    static let name = "weida_http"

    static func failure(status: Int32) -> HTTPError {
        HTTPError(status: status)
    }

    static func failure(code: Int32, message: String?) -> HTTPError {
        let code = HTTPError.Code(rawValue: code)
        return HTTPError(code: code, message: message ?? code.description)
    }
}

/// A libweida_http handle owned by one of the module's classes.
typealias Handle = WeidaCore.Handle<Lib>

/// Throws `status` with the record of this thread when it is negative.
func check(_ status: Int32) throws {
    try Lib.check(status)
}

/// One try's status: nil on `-WEIDA_HTTP_EAGAIN` (the next try may wait),
/// the status when it is not negative, otherwise thrown with the record.
func pending(_ status: Int32) throws -> Int32? {
    try Lib.pending(status)
}

/// The version of the linked libweida_http, the workspace version every
/// library of one build carries, e.g. "0.1.0-alpha.18-dev".
public var version: String {
    String(cString: weida_http_version())
}
