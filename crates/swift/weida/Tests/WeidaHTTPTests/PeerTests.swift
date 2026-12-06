// The integration tier against scripted peers: what the target's own server
// would never send, read by its client, and what its own client would never
// send, read by its server (the Python package's
// tests/integration/test_peer.py and peer.py). A peer is WeidaTestSupport's
// listener, or a raw Network.framework connection, and a few lines.

import Foundation
import Network
import os
import Testing
import WeidaTestSupport

@testable import WeidaHTTP

/// A listener that serves its scripts one connection after another: for
/// each it reads a request head (up to the blank line), records it, sends
/// the next script's parts one after the other, and closes.
struct Scripted {
    let peer: Peer
    let requests: OSAllocatedUnfairLock<[String]>

    var url: String {
        "http://\(peer.address)/"
    }

    static func start(_ scripts: [String]...) async throws -> Scripted {
        let next = OSAllocatedUnfairLock(initialState: 0)
        let requests = OSAllocatedUnfairLock<[String]>(initialState: [])
        let peer = try await Peer.start { connection in
            let index = next.withLock { n in
                defer { n += 1 }
                return n
            }
            guard index < scripts.count else {
                return
            }
            let head = await connection.read(through: Array("\r\n\r\n".utf8)) ?? []
            requests.withLock { $0.append(String(decoding: head, as: UTF8.self)) }
            for part in scripts[index] {
                try await connection.send(Array(part.utf8))
            }
        }
        return Scripted(peer: peer, requests: requests)
    }
}

/// What one request to a scripted peer answering with `script` yielded:
/// the response, its body read under 100 bytes, and its trailers; or the
/// failure.
func fetch(_ options: ClientOptions = ClientOptions(), _ script: String...) async throws -> (Response, Data, Fields?) {
    let scripted = try await Scripted.start(script)
    defer { scripted.peer.close() }
    let client = try Client(options: options)
    defer { client.close() }
    let response = try await client.request(.get, scripted.url)
    defer { response.close() }
    let body = try await response.read(max: 100)
    return (response, body, try response.trailers)
}

/// Sends `request` on a fresh connection to `port` and returns everything
/// the server answered until it closed.
func rawExchange(_ port: UInt16, _ request: String) async throws -> String {
    let connection = NWConnection(host: "127.0.0.1", port: NWEndpoint.Port(rawValue: port)!, using: .tcp)
    connection.start(queue: DispatchQueue(label: "weida.http.raw"))
    defer { connection.cancel() }
    let raw = PeerConnection(connection)
    try await raw.send(Array(request.utf8))
    var answer: [UInt8] = []
    while let more = await raw.readSome() {
        answer += more
    }
    return String(decoding: answer, as: UTF8.self)
}

/// The value of the field `name` in the head of `answer`, nil when there is
/// none.
func field(_ answer: String, _ name: String) -> String? {
    let head = answer.components(separatedBy: "\r\n\r\n").first ?? ""
    for line in head.components(separatedBy: "\r\n").dropFirst() {
        let parts = line.split(separator: ":", maxSplits: 1)
        if parts.count == 2 && parts[0].trimmingCharacters(in: .whitespaces).lowercased() == name {
            return parts[1].trimmingCharacters(in: .whitespaces)
        }
    }
    return nil
}

@Suite(.enabled(if: integration))
struct PeerTests {
    @Test func ourClientReadsAChunkedBodyWithTrailers() async throws {
        let (response, body, trailers) = try await fetch(
            ClientOptions(),
            "HTTP/1.1 200 OK\r\ntransfer-encoding: chunked\r\ntrailer: x-end\r\n\r\n3\r\nabc\r\n2\r\nde\r\n0\r\nx-end: done\r\n\r\n")
        #expect(response.status == .ok && response.version == .http11 && body == Data("abcde"))
        #expect(response.contentLength == nil, "a chunked body declares no length")
        #expect(trailers == Fields(("x-end", "done")))
    }

    @Test func aChunkedBodyArrivesAsTheChunksThePeerFramed() async throws {
        let scripted = try await Scripted.start(["HTTP/1.1 200 OK\r\ntransfer-encoding: chunked\r\n\r\n", "3\r\nabc\r\n", "0\r\n\r\n"])
        defer { scripted.peer.close() }
        let client = try Client()
        defer { client.close() }
        let response = try await client.request(.get, scripted.url)
        defer { response.close() }
        var chunks: [Data] = []
        for try await chunk in response {
            chunks.append(chunk)
        }
        #expect(chunks == [Data("abc")])
        #expect(try response.trailers?.isEmpty ?? true, "a chunked body that ends with no trailers has none")
    }

    @Test func anHTTP10BodyEndsWhereTheConnectionDoes() async throws {
        let (response, body, _) = try await fetch(ClientOptions(), "HTTP/1.0 200 OK\r\nx-a: 1\r\n\r\nhello")
        #expect(response.status == .ok && body == Data("hello"))
        #expect(response.version == .http11, "the only HTTP/1 version a Version names is 1.1")
    }

    @Test func interimResponsesAreSkipped() async throws {
        let (response, body, _) = try await fetch(
            ClientOptions(), "HTTP/1.1 100 Continue\r\n\r\nHTTP/1.1 200 OK\r\ncontent-length: 2\r\n\r\nok")
        #expect(response.status == .ok && body == Data("ok"))
    }

    @Test func aSwitchOfProtocolsIsRefused() async throws {
        let failure = await httpError {
            try await fetch(ClientOptions(), "HTTP/1.1 101 Switching Protocols\r\nupgrade: websocket\r\n\r\n")
        }
        #expect(failure?.kind == .protocolError)
    }

    @Test func repeatedFieldsArriveInOrder() async throws {
        let (response, _, _) = try await fetch(
            ClientOptions(), "HTTP/1.1 200 OK\r\nset-cookie: a=1\r\nx: y\r\nSet-Cookie: b=2\r\ncontent-length: 0\r\n\r\n")
        #expect(response.headers.values("set-cookie") == ["a=1", "b=2"])
        #expect(response.headers.map(\.name) == ["set-cookie", "x", "set-cookie", "content-length"])
    }

    @Test func aResponseThatIsNotHTTPIsADecodeFailure() async throws {
        let failure = await httpError { try await fetch(ClientOptions(), "this is not http\r\n\r\n") }
        #expect(failure?.kind == .decodeError || failure?.kind == .protocolError, "\(String(describing: failure))")
    }

    @Test func aConnectionThatDropsMidBodyFailsTheRead() async throws {
        let failure = await httpError { try await fetch(ClientOptions(), "HTTP/1.1 200 OK\r\ncontent-length: 10\r\n\r\nabc") }
        #expect(failure != nil && failure?.kind != .tooLarge, "the failure of the transport")
    }

    @Test func aConnectionThatDropsBeforeTheHeadFailsTheRequest() async throws {
        #expect(await httpError { try await fetch(ClientOptions(), "") } != nil)
    }

    @Test func aHeadPastTheLimitIsRefused() async throws {
        let big = String(repeating: "a", count: 1000)
        let failure = await httpError {
            try await fetch(
                ClientOptions(limits: Limits(maxHeadBytes: 256)),
                "HTTP/1.1 200 OK\r\nx-big: \(big)\r\ncontent-length: 0\r\n\r\n")
        }
        #expect(failure?.kind == .tooLarge || failure?.kind == .decodeError, "\(String(describing: failure))")
    }

    @Test func aRequestIsSentAsTheWireExpectsIt() async throws {
        let scripted = try await Scripted.start(["HTTP/1.1 204 No Content\r\n\r\n"])
        defer { scripted.peer.close() }
        let client = try Client()
        defer { client.close() }
        let response = try await client.request(
            .post, scripted.url + "x?y=1", headers: Fields(("X-Thing", "1"), ("x-thing", "2")), body: Data("data"))
        response.close()
        let head = try #require(scripted.requests.withLock { $0.first })
        #expect(head.hasPrefix("POST /x?y=1 HTTP/1.1\r\n"), "\(head)")
        #expect(field(head, "host") == scripted.peer.address)
        #expect(field(head, "content-length") == "4")
        #expect(head.components(separatedBy: "x-thing:").count == 3, "\(head)")
    }

    @Test func ourServerAnswersAPlainRequest() async throws {
        let app = try await App.start()
        let answer = try await rawExchange(app.port, "GET /three HTTP/1.1\r\nhost: x\r\nconnection: close\r\n\r\n")
        #expect(answer.hasPrefix("HTTP/1.1 200 OK\r\n") && field(answer, "content-length") == "3", "\(answer)")
        #expect(answer.hasSuffix("\r\n\r\nabc"), "\(answer)")
        #expect(field(answer, "date")?.isEmpty == false, "\(answer)")
        try await app.stop()
    }

    @Test func http10IsAnsweredAndClosed() async throws {
        let app = try await App.start()
        let answer = try await rawExchange(app.port, "GET /three HTTP/1.0\r\n\r\n")
        #expect(answer.hasPrefix("HTTP/1.1 200") && answer.hasSuffix("abc"), "\(answer)")
        try await app.stop()
    }

    @Test func pipelinedRequestsAreAnsweredInOrder() async throws {
        let app = try await App.start()
        let answer = try await rawExchange(
            app.port, "GET /three HTTP/1.1\r\nhost: x\r\n\r\nGET /nowhere HTTP/1.1\r\nhost: x\r\nconnection: close\r\n\r\n")
        let ok = try #require(answer.range(of: "HTTP/1.1 200"), "\(answer)")
        let missing = try #require(answer.range(of: "HTTP/1.1 404"), "\(answer)")
        #expect(ok.lowerBound < missing.lowerBound)
        try await app.stop()
    }

    @Test func aMalformedRequestIsRefusedAndNeverReachesTheApplication() async throws {
        let app = try await App.start()
        let answer = try await rawExchange(app.port, "NOT A REQUEST\r\n\r\n")
        #expect(answer.isEmpty || answer.hasPrefix("HTTP/1.1 400") || answer.hasPrefix("HTTP/1.1 505"), "\(answer)")
        try await app.stop()
    }

    @Test func aTransferCodingOtherThanChunkedIsRefused() async throws {
        let app = try await App.start()
        let answer = try await rawExchange(
            app.port, "POST /echo HTTP/1.1\r\nhost: x\r\ntransfer-encoding: gzip\r\nconnection: close\r\n\r\n")
        #expect(answer.isEmpty || answer.hasPrefix("HTTP/1.1 501") || answer.hasPrefix("HTTP/1.1 400"), "\(answer)")
        try await app.stop()
    }

    @Test func aRequestHeadPastTheLimitNeverReachesTheApplication() async throws {
        let app = try await App.start(ServerOptions(limits: Limits(maxHeadBytes: 512)))
        let big = String(repeating: "a", count: 2000)
        let answer = try await rawExchange(app.port, "GET /three HTTP/1.1\r\nhost: x\r\nx-big: \(big)\r\n\r\n")
        #expect(!answer.contains("200 OK"), "\(answer)")
        try await app.stop()
    }

    @Test func theRequestHeadIsWhatARawClientWrote() async throws {
        let server = try Server()
        defer { server.close() }
        let address = try await server.bindTCP("127.0.0.1:0")
        let seen = Task {
            let exchange = try await server.accept()
            defer { exchange.close() }
            try await exchange.respond(.ok)
            return (exchange.method, exchange.path, exchange.authority, exchange.scheme, exchange.headers.values("x-a"))
        }
        _ = try await rawExchange(
            address.port,
            "PROPFIND /a/b?c=d HTTP/1.1\r\nHost: example.test:81\r\nX-A: 1\r\nx-a: 2\r\nconnection: close\r\n\r\n")
        let (method, path, authority, scheme, values) = try await seen.value
        #expect(method == "PROPFIND" && path == "/a/b?c=d" && authority == "example.test:81" && scheme == "http")
        #expect(values == ["1", "2"])
        try await server.shutdown()
    }
}
