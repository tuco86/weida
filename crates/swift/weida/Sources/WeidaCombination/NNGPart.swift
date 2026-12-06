import Foundation
import WeidaNNG

/// nng's part, which needs no peer and no OS socket: a context on its own
/// reactor, validated options, the option table, a REQ/REP round trip over
/// `inproc://` whose pipe the replier's gate admits while the dial waits, a
/// refused `ws://` dial's record read through the same archive, and the
/// shutdown.
func nngPart() async throws -> String {
    let context = try Context(maxSockets: 8, workerThreads: 1)
    defer { context.close() }
    try SocketOptions(recvMaxSize: 4096, maxTTL: 4).validate()
    guard NNGOption.named("NNG_OPT_RECVMAXSZ")?.honoured == true, !NNGOption.all.isEmpty else {
        throw CombinationFailure("nng's option table does not honour NNG_OPT_RECVMAXSZ")
    }
    let replier = try RepSocket(context)
    defer { replier.close() }
    let requester = try ReqSocket(context)
    defer { requester.close() }
    let gate = try replier.pipeEvents()
    let serving = Task {
        for try await event in gate where event.kind == .addPre {
            try event.accept()
        }
    }
    defer { serving.cancel() }
    let url = try await replier.listen("inproc://weida-combination")
    try await requester.dial(url)
    try await requester.send(Data("ping".utf8))
    guard try await replier.recv() == Data("ping".utf8) else {
        throw CombinationFailure("nng's replier received another request")
    }
    try await replier.send(Data("pong".utf8))
    guard try await requester.recv() == Data("pong".utf8) else {
        throw CombinationFailure("nng's requester received another reply")
    }
    do {
        try await requester.dial("ws://127.0.0.1:1/")
        throw CombinationFailure("nng dialled ws://, a transport it does not have")
    } catch let failure as NNGError where failure.kind == .notSup && failure.condition == "NNG_ENOTSUP" {
    }
    gate.close()
    replier.close()
    requester.close()
    guard try await context.shutdown() == 0 else {
        throw CombinationFailure("nng's shutdown found sockets still open")
    }
    return WeidaNNG.version
}
