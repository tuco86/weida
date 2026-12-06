import Foundation
import Weida

/// weida's part: one request and its reply over the in-process transport.
func weidaPart() async throws -> String {
    let runtime = try Runtime.owned()
    let listener = try runtime.listener()
    let bus = "combination-\(UUID().uuidString)"
    let binding = try listener.bindInproc(bus)
    let replier = try listener.replier("/echo")
    let requester = try runtime.requester(ClientTLS(trust: Trust()))
    try await requester.connect("weida+inproc://\(bus)/echo")

    @Sendable func echo() async throws {
        let request = try await replier.accept()
        defer { request.close() }
        let body = try await request.takeBody().collect(maxBytes: 64)
        let reply = try await request.reply()
        defer { reply.close() }
        try await reply.writeAll(body.payload)
        try await reply.finish().delivered()
    }
    async let served: Void = echo()
    let answer = try await requester.request(Data("ping".utf8)).collect(maxBytes: 64)
    try await served
    guard answer.payload == Data("ping".utf8) else {
        throw CombinationFailure("weida answered \(answer.payload)")
    }

    requester.close()
    replier.close()
    binding.close()
    listener.close()
    try await runtime.shutdown()
    return Weida.version
}

/// A part that did not get what it expected.
struct CombinationFailure: Error, CustomStringConvertible {
    let description: String

    init(_ description: String) {
        self.description = description
    }
}
