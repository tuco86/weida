import Foundation
import WeidaZMQ

/// zmq's part, which needs no peer: a context, a REQ/REP round trip over
/// `inproc://`, the option table and a refusal's record read through the
/// same archive.
func zmqPart() async throws -> String {
    let context = try Context(workerThreads: 1)
    defer { context.close() }
    let server = try RepSocket(context)
    defer { server.close() }
    let client = try ReqSocket(context)
    defer { client.close() }
    let endpoint = try await server.bind("inproc://combination")
    try await client.connect(endpoint)
    try await client.send(Multipart(Data("ping".utf8)))
    guard try await server.recv() == [Data("ping".utf8)] else {
        throw CombinationFailure("zmq's REP received something else")
    }
    guard try await server.send(Multipart(Data("pong".utf8))) == .queued,
        try await client.recv() == [Data("pong".utf8)]
    else {
        throw CombinationFailure("zmq's reply did not come back")
    }
    guard ZMQOption.all.count == 98, ZMQOption.named("ZMQ_SNDHWM")?.honoured == true else {
        throw CombinationFailure("zmq's option table is not the library's")
    }
    do {
        var options = SocketOptions()
        try options.set("ZMQ_TOS", 1)
        throw CombinationFailure("zmq took ZMQ_TOS, which it refuses")
    } catch let failure as ZMQError where failure.kind == .EINVAL && failure.errno == "EINVAL" {
    }
    return WeidaZMQ.version
}
