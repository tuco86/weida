// weida's Core NATS client for Swift: the module WeidaNATS over the C ABI
// libweida_nats (docs/c/nats.md), whose functions it links from
// libweida_full.a through the C module CWeida. Its API is the Python package
// weida_nats's in Swift's idiom (docs/libraries/nats-swift.md): a Connection
// owns its reactor, every method that waits is `async throws`, a
// subscription and the refusals are AsyncSequences, a signer is a sequence of
// nonce requests the caller answers, and a failure is a NATSError whose
// `kind` is the Python package's exception class.
//
//     let connection = try await Connection.connect("127.0.0.1", port: 4222)
//     let orders = try await connection.subscribe("orders.>")
//     try await connection.publish("orders.created", Data("{}".utf8))
//     let message = try await orders.next()
//     // The window is mandatory: a request that can hang is a bug.
//     let reply = try await connection.request("service.echo", Data("ping".utf8), window: .seconds(2))
//     try await connection.shutdown()
//
// No call blocks in C: every C call only tries, and a call that would block
// suspends its task on the handle's readiness descriptor until the next try
// can succeed, the task is cancelled, or the handle is closed (WeidaCore).

import CWeida
import WeidaCore

/// libweida_nats as WeidaCore sees it (WeidaCore's README.md, "A target").
enum Lib: Library {
    static let name = "weida_nats"

    static func failure(status: Int32) -> NATSError {
        NATSError(status: status)
    }

    static func failure(code: Int32, message: String?) -> NATSError {
        let code = NATSError.Code(rawValue: code)
        return NATSError(code: code, message: message ?? code.description)
    }
}

/// A libweida_nats handle owned by one of the module's classes.
typealias Handle = WeidaCore.Handle<Lib>

/// Throws `status` with the record of this thread when it is negative.
func check(_ status: Int32) throws {
    try Lib.check(status)
}

/// One try's status: nil on `-WEIDA_NATS_EAGAIN` (the next try may wait),
/// the status when it is not negative, otherwise thrown with the record.
func pending(_ status: Int32) throws -> Int32? {
    try Lib.pending(status)
}

/// The version of the linked libweida_nats, the workspace version every
/// library of one build carries, e.g. "0.1.0-alpha.18-dev".
public var version: String {
    String(cString: weida_nats_version())
}
