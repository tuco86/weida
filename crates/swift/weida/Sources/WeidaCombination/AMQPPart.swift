import Foundation
import WeidaAMQP

/// amqp's part, which needs no peer: a context, options validated and read
/// back, a message encoded and decoded, an outcome made and read, a
/// source's round trip, a value through the codec, and a refusal's record
/// read through the same archive.
func amqpPart() async throws -> String {
    let context = try Context(workerThreads: 1)
    defer { context.close() }
    let settings = try ConnectOptions(containerID: "combination", maxFrameSize: 4096).validate()
    guard settings.containerID == "combination", settings.maxFrameSize == 4096 else {
        throw CombinationFailure("amqp read back \(settings)")
    }
    let sections = try Sections.decode(Message(.text("hello"), subject: "combination").encoded())
    guard sections.body == .text("hello"), sections.properties?.subject == "combination" else {
        throw CombinationFailure("amqp decoded \(sections)")
    }
    let outcome = try Disposition.rejected(condition: "amqp:not-found", description: "gone").read()
    guard outcome.kind == .rejected, outcome.error?.kind == .notFound, !outcome.mayBeRedelivered else {
        throw CombinationFailure("amqp made the outcome \(outcome)")
    }
    let source = try Source.decode(Source("queue", durable: .configuration).encoded())
    guard source.address == "queue", source.durable == .configuration else {
        throw CombinationFailure("amqp's source came back as \(source)")
    }
    let value: AMQPValue = ["k": [1, "two"]]
    guard try AMQPValue.decode(value.encoded(symbolKeys: true))[map: "k"] == [1, "two"] else {
        throw CombinationFailure("amqp's codec lost \(value)")
    }
    do {
        _ = try ConnectOptions(maxFrameSize: 511).validate()
        throw CombinationFailure("amqp took a frame size of 511")
    } catch let failure as AMQPError where failure.kind == .configuration && failure.message.contains("MIN-MAX-FRAME-SIZE") {
    }
    return WeidaAMQP.version
}
