// weida's MQTT 5.0 client for Swift: the module WeidaMQTT over the C ABI
// libweida_mqtt (docs/c/mqtt.md), whose functions it links from
// libweida_full.a through the C module CWeida. Its API is the Python package
// weida_mqtt's in Swift's idiom (docs/libraries/mqtt-swift.md): a Context
// owns the reactor, `connect` returns a Client and its Events, every method
// that waits is `async throws`, the events are an AsyncSequence of
// deliveries, and a failure is an MQTTError whose `kind` is the Python
// package's exception class.
//
//     let context = try Context()
//     let (client, events) = try await context.connect(
//         "127.0.0.1:1883", options: ConnectOptions("sensor-1"))
//     let granted = try await client.subscribe([Subscription("room/+", qos: .exactlyOnce)])
//     let done = try await client.publish(Message("room/12", Data("21.5".utf8), qos: .exactlyOnce))
//     // done.kind == .complete: the PUBCOMP arrived
//     for try await delivery in events { ... }
//
// This is a client: MQTT's topology is asymmetric, and retained storage, the
// session store, subscription routing and the Will's timer are the server's.
// No call blocks in C: every C call only tries, and a call that would block
// suspends its task on the handle's readiness descriptor until the next try
// can succeed, the task is cancelled, or the handle is closed (WeidaCore).

import CWeida
import WeidaCore

/// libweida_mqtt as WeidaCore sees it (WeidaCore's README.md, "A target").
enum Lib: Library {
    static let name = "weida_mqtt"

    static func failure(status: Int32) -> MQTTError {
        MQTTError(status: status)
    }

    static func failure(code: Int32, message: String?) -> MQTTError {
        let code = MQTTError.Code(rawValue: code)
        return MQTTError(code: code, reason: -1, message: message ?? code.description)
    }
}

/// A libweida_mqtt handle owned by one of the module's classes.
typealias Handle = WeidaCore.Handle<Lib>

/// Throws `status` with the record of this thread when it is negative.
func check(_ status: Int32) throws {
    try Lib.check(status)
}

/// One try's status: nil on `-WEIDA_MQTT_EAGAIN` (the next try may wait),
/// the status when it is not negative, otherwise thrown with the record.
func pending(_ status: Int32) throws -> Int32? {
    try Lib.pending(status)
}

/// The version of the linked libweida_mqtt, the workspace version every
/// library of one build carries, e.g. "0.1.0-alpha.18-dev".
public var version: String {
    String(cString: weida_mqtt_version())
}
