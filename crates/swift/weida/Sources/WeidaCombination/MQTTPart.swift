import Foundation
import WeidaMQTT

/// mqtt's part, which needs no peer: a context, a session from validated
/// options, the matcher, a refusal's record read through the same archive,
/// and a connect refused before it starts.
func mqttPart() async throws -> String {
    let context = try Context(workerThreads: 1)
    defer { context.close() }
    let options = ConnectOptions("combination", receiveMaximum: 7)
    try options.validate()
    let session = try Session("combination", options: options)
    defer { session.close() }
    guard try session.receiveMaximum == 7, try matches("room/+", "room/12") else {
        throw CombinationFailure("mqtt's session or matcher answered wrong")
    }
    do {
        try checkTopicFilter("a/#/b")
        throw CombinationFailure("mqtt took the filter a/#/b")
    } catch let failure as MQTTError where failure.kind == .invalidTopic && failure.condition != nil {
    }
    do {
        _ = try await context.connect("127.0.0.1:1", options: ConnectOptions(authenticationData: Data("x".utf8)))
        throw CombinationFailure("mqtt started a connect with authentication data and no method")
    } catch let failure as MQTTError where failure.kind == .configuration {
    }
    return WeidaMQTT.version
}
