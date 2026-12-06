import Foundation
import WeidaHTTP

/// http's part, which needs no peer and no socket: a context shared by a
/// client and a server, options validated, a URL parsed and a field judged
/// by the library, a status classified, `CONNECT` and an ftp URL refused in
/// their ops with their records read through the same archive, and a server
/// nobody bound shut down.
func httpPart() async throws -> String {
    let context = try Context(workerThreads: 1)
    defer { context.close() }
    let options = ClientOptions(connectTimeout: .seconds(2), limits: Limits(maxFields: 16))
    try options.validate()
    let client = try Client(options: options, context: context)
    defer { client.close() }
    let server = try Server(context: context)
    defer { server.close() }
    let url = try HTTPURL("https://[::1]:8443/a?b")
    var fields = Fields()
    try fields.add("x-combination", "1")
    guard url.authority == "[::1]:8443", url.pathAndQuery == "/a?b", fields["X-Combination"] == "1",
        Status.notFound.isSuccess == false, Status.noContent.isSuccess
    else {
        throw CombinationFailure("http's URL, fields or status answered wrong")
    }
    do {
        try fields.add("bad name", "x")
        throw CombinationFailure("http took the field name \"bad name\"")
    } catch let failure as HTTPError where failure.kind == .encodeError {
    }
    do {
        _ = try await client.request(.connect, "http://127.0.0.1:9/", headers: fields)
        throw CombinationFailure("http started a CONNECT")
    } catch let failure as HTTPError where failure.kind == .unsupported && failure.condition == "CONNECT" {
    }
    do {
        _ = try await client.request(.get, "ftp://127.0.0.1/")
        throw CombinationFailure("http requested an ftp URL")
    } catch let failure as HTTPError where failure.kind == .invalidURL && failure.message.contains("ftp") {
    }
    try await server.shutdown()
    return WeidaHTTP.version
}
