// weida's AMQP 1.0 client for Swift: the module WeidaAMQP over the C ABI
// libweida_amqp (docs/c/amqp.md), whose functions it links from
// libweida_full.a through the C module CWeida. Its API is the Python package
// weida_amqp's in Swift's idiom (docs/libraries/amqp-swift.md): `connect`
// returns a Connection, `begin` a Session, `attach` a Link; every method
// that waits is `async throws`, the deliveries and the events of a link and
// a session are AsyncSequences, and a failure is an AMQPError whose `kind` is
// the Python package's exception class (one per AMQP error condition).
//
//     let connection = try await connect("127.0.0.1", options: ConnectOptions(containerID: "app"))
//     let session = try await connection.begin()
//     let sender = try await session.attach("orders", .sender, address: "/queues/orders")
//     let outcome = try await sender.send(Message(.bytes(Data("an order".utf8))))
//     // outcome?.kind == .accepted: what the receiver committed to
//     let receiver = try await session.attach("invoices", .receiver, address: "/queues/invoices")
//     try await receiver.grantCredit(10)  // nothing arrives before this
//     for try await delivery in receiver { ... }
//     try await connection.shutdown()  // the AMQP close
//
// No call blocks in C: every C call only tries, and a call that would block
// suspends its task on the readiness descriptor of its operation, link or
// session until the next try can succeed, the task is cancelled, or the
// handle is closed (WeidaCore).

import CWeida
import WeidaCore

/// libweida_amqp as WeidaCore sees it (WeidaCore's README.md, "A target").
enum Lib: Library {
    static let name = "weida_amqp"

    static func failure(status: Int32) -> AMQPError {
        AMQPError(status: status)
    }

    static func failure(code: Int32, message: String?) -> AMQPError {
        let code = AMQPError.Code(rawValue: code)
        return AMQPError(code: code, message: message ?? code.description)
    }
}

/// A libweida_amqp handle owned by one of the module's classes.
typealias Handle = WeidaCore.Handle<Lib>

/// Throws `status` with the record of this thread when it is negative.
func check(_ status: Int32) throws {
    try Lib.check(status)
}

/// One try's status: nil on `-WEIDA_AMQP_EAGAIN` (the next try may wait),
/// the status when it is not negative, otherwise thrown with the record.
func pending(_ status: Int32) throws -> Int32? {
    try Lib.pending(status)
}

/// The version of the linked libweida_amqp, the workspace version every
/// library of one build carries, e.g. "0.1.0-alpha.18-dev".
public var version: String {
    String(cString: weida_amqp_version())
}

/// The condition this client answers a frame on an in-range but unmapped
/// channel with (`amqp:not-allowed`).
public var unmappedChannelCondition: String {
    String(cString: weida_amqp_unmapped_channel_condition())
}

/// A pointer a C function wrote with success, or the EINVAL of a library
/// that wrote none (which it never does).
func made(_ pointer: OpaquePointer?, _ what: String) throws -> OpaquePointer {
    guard let pointer else {
        throw Lib.inval("weida_amqp made no \(what)")
    }
    return pointer
}

/// The strings `count` and `at` of a handle's list read whole.
func strings(_ count: Int, _ at: (Int, UnsafeMutablePointer<Int>) -> UnsafePointer<CChar>?) -> [String] {
    list(count) { i in
        var n = 0
        let text = at(i, &n)
        return string(text, n) ?? ""
    }
}

/// Adds each of `items` with `add`, checking each status; a NUL in one is
/// EINVAL naming `argument`.
func addAll(_ items: [String], argument: String, _ add: (UnsafePointer<CChar>) -> Int32) throws {
    for item in items {
        try Lib.withCString(item, argument: argument) { try check(add($0)) }
    }
}

/// The ABI's tri-state flag: -1 none, 1 or 0.
func tristate(_ flag: Bool?) -> Int32 {
    flag.map { $0 ? 1 : 0 } ?? -1
}

/// A tri-state flag read back, nil for none.
func fromTristate(_ value: Int32) -> Bool? {
    value < 0 ? nil : value != 0
}

/// A duration in milliseconds read back, nil for a negative one (none).
func optionalMilliseconds(_ ms: Int64) -> Duration? {
    ms < 0 ? nil : .milliseconds(ms)
}
