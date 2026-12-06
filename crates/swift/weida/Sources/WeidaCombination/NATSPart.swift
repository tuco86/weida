import Foundation
import WeidaNATS

/// nats's part, which needs no server: options validated by the library,
/// the matcher, a refusal's record read through the same archive, a
/// signer's queue, and connects refused before they start.
func natsPart() async throws -> String {
    try ConnectOptions(name: "combination", pingInterval: .seconds(30), maxPingsOut: 3).validate()
    guard try matches("orders.*", "orders.created"), try !matches("orders.*", "orders.eu.created") else {
        throw CombinationFailure("nats's matcher answered wrong")
    }
    do {
        try checkPublishSubject("a..b")
        throw CombinationFailure("nats took the subject a..b")
    } catch let failure as NATSError where failure.kind == .invalidSubject && failure.condition != nil {
    }
    let signer = try Signer()
    defer { signer.close() }
    try signer.setBound(.seconds(5))
    do {
        _ = try await Connection.connect("127.0.0.1", port: 1, options: ConnectOptions(headers: false))
        throw CombinationFailure("nats started a connect with no_responders and no headers")
    } catch let failure as NATSError where failure.kind == .configuration {
    }
    do {
        _ = try await Connection.connect("127.0.0.1", port: 1, options: ConnectOptions(token: "t", nkeySigner: signer))
        throw CombinationFailure("nats started a connect with two credential forms")
    } catch let failure as NATSError where failure.kind == .configuration {
    }
    return WeidaNATS.version
}
