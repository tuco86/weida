// The integration tier against scripted peers: a publish that is never
// acknowledged, arguments refused before anything starts, what an
// acknowledgement, a delivery and the CONNACK carry, what a CONNECT says, and
// waits that end with their task or their handle (the Python package's
// tests/integration/test_hardening.py and the JVM package's AcksTest). Each
// value the package reads through an out-pointer is checked here, where no
// broker is needed.

import Foundation
import Testing

@testable import WeidaMQTT

@Suite(.enabled(if: integration))
struct HardeningTests {
    @Test func gettersAndDisconnectDoNotWaitForAStalledPublish() async throws {
        let peer = try await Peer.plain()
        defer { peer.close() }
        let context = try Context()
        defer { context.close() }
        let (client, events) = try await context.connect(peer.address, options: ConnectOptions("blocked-1"))
        defer {
            client.close()
            events.close()
        }
        let stalled = Task { try await client.publish(Message("t", Data("x"), qos: .atLeastOnce)) }
        try await until { client.handle.waiting == 1 }
        // If a getter or the disconnect waited for the stalled publish this
        // would hang, and the job's budget is the guard.
        #expect(client.clientID == "blocked-1" && client.description.contains("blocked-1"))
        #expect(!client.sessionPresent && !client.isEncrypted)
        let session = try client.session
        defer { session.close() }
        #expect(try session.clientID == "blocked-1")
        _ = try client.subscriptions
        try await client.disconnect()
        if let completion = try? await stalled.value {
            Issue.record("the publish the disconnect ended completed: \(completion)")
        }
        #expect(try await events.next() == nil)
    }

    @Test func badArgumentsAreRefusedBeforeAnythingStarts() async throws {
        let peer = try await Peer.plain()
        defer { peer.close() }
        let context = try Context(workerThreads: 1)
        defer { context.close() }
        let (client, events) = try await context.connect(peer.address, options: ConnectOptions("arguments-1"))
        defer {
            client.close()
            events.close()
        }
        let code = try #require(await mqttError { try await client.disconnect(0x05) })
        #expect(code.kind == .invalidArgument && code.message.contains("0x05 is not a DISCONNECT reason code"))
        let expiry = await mqttError { try await client.disconnect(sessionExpiry: .seconds(-1)) }
        #expect(expiry?.kind == .invalidArgument && expiry?.message.contains("sessionExpiry") == true)
        let negative = await mqttError { try await client.publish(Message("t", messageExpiry: .seconds(-1))) }
        #expect(negative?.kind == .invalidArgument)
        #expect(await mqttError { try await client.unsubscribe(["a\0b"]) }?.kind == .invalidArgument)
        #expect(await mqttError { try await client.subscribe([Subscription("a/\0")]) }?.kind == .invalidArgument)
        // Still connected: nothing was started.
        try await client.disconnect(disconnectWithWillMessage)
    }

    @Test func theCodesOfAnAcknowledgementAndTheIdentifiersOfADeliveryReachSwift() async throws {
        let acknowledged = Box<Int>(-1)
        let peer = try await Peer.start { link in
            _ = try await link.must(Packet.connect)
            // Maximum Packet Size (3.2.2.3.6), 4096.
            try await link.send(connack(props((0x27, [0, 0, 0x10, 0]))))
            while let (kind, _, body) = await link.read() {
                var r = Reader(body)
                switch kind {
                case Packet.subscribe:
                    try await link.send(suback(r.u16(), 1, 0x87))
                    try await link.send(publishPacket("a/b", Array("one".utf8), qos: 1, id: 7))
                case Packet.puback:
                    acknowledged.value = r.u16()
                case Packet.unsubscribe:
                    try await link.send(unsuback(r.u16(), 0, 0x11))
                default:
                    break
                }
            }
        }
        defer { peer.close() }
        let context = try Context()
        defer { context.close() }
        let (client, events) = try await context.connect(peer.address, options: ConnectOptions("acks-1"))
        defer { events.close() }
        #expect(client.server.maximumPacketSize == 4096)
        let granted = try await client.subscribe([Subscription("a/+", qos: .atLeastOnce), Subscription("b", qos: .atLeastOnce)])
        #expect(granted == [1, 0x87], "one code per filter, a refusal among them")
        let delivery = try #require(try await events.next())
        #expect(delivery.topic == "a/b" && delivery.qos == .atLeastOnce && delivery.packetID == 7)
        #expect(delivery.payload == Data("one") && delivery.correlationData == nil && delivery.contentType == nil)
        #expect(try await client.unsubscribe(["a/+", "b"]) == [0, 0x11])
        try await client.disconnect()
        #expect(try await events.next() == nil)
        client.close()
        try await peer.ok()
        #expect(acknowledged.value == 7, "the delivery was acknowledged with its identifier")
    }

    @Test func everyOptionReachesTheConnect() async throws {
        let seen = try await connectSeen(
            ConnectOptions(
                "c", cleanStart: false, keepAlive: .seconds(30), sessionExpiry: .seconds(300), userName: "alice",
                password: Data("secret"), will: Will("status/c", Data("gone"), qos: .atLeastOnce, retain: true),
                userProperties: [UserProperty("a", "1"), UserProperty("a", "2")], receiveMaximum: 7,
                maximumPacketSize: 1 << 20, topicAliasMaximum: 4, requestResponseInformation: true,
                requestProblemInformation: false))
        // The flags: User Name, Password, Will Retain, Will QoS 1, Will,
        // Clean Start 0 (3.1.2.3).
        #expect(seen.clientID == "c" && seen.keepAlive == 30)
        #expect(seen.flags == 0x80 | 0x40 | 0x20 | 0x08 | 0x04)
        let expected: [UInt8: [Value]] = [
            0x11: [.int(300)],  // Session Expiry Interval
            0x21: [.int(7)],  // Receive Maximum
            0x27: [.int(1 << 20)],  // Maximum Packet Size
            0x22: [.int(4)],  // Topic Alias Maximum
            0x19: [.int(1)],  // Request Response Information
            0x17: [.int(0)],  // Request Problem Information
            0x26: [.pair("a", "1"), .pair("a", "2")],  // User Property, in order
        ]
        for (id, values) in expected {
            #expect(seen.properties[id] == values, "property 0x\(String(id, radix: 16))")
        }
    }

    @Test func theDefaultsAreTheProtocols() async throws {
        // Clean Start 1, a keep alive of 60 s, problem information asked for
        // and response information not.
        let seen = try await connectSeen(ConnectOptions("defaults"))
        #expect(seen.keepAlive == 60 && seen.flags == 0x02)
        #expect(seen.properties[0x17] == nil || seen.properties[0x17] == [.int(1)])
        #expect(seen.properties[0x19] == nil || seen.properties[0x19] == [.int(0)])
    }

    @Test func aKeepAliveOfZeroTurnsItOff() async throws {
        // 3.1.2.10: Keep Alive 0 disables the mechanism, and with it the
        // server's liveness detection.
        #expect(try await connectSeen(ConnectOptions("off", keepAlive: .zero)).keepAlive == 0)
    }

    @Test func aCancelledConnectIsTriedOnceAndAborted() async throws {
        // The connect is tried once and dropped, which aborts it: a peer that
        // never answers is not waited for.
        let peer = try await Peer.start { link in await link.drain() }
        defer { peer.close() }
        let context = try Context(workerThreads: 1)
        defer { context.close() }
        let ended = Task {
            withUnsafeCurrentTask { $0?.cancel() }
            return try await context.connect(peer.address)
        }
        await #expect(throws: CancellationError.self) { try await ended.value }
        // And a connect whose task is cancelled while it waits.
        let waiting = Task { try await context.connect(peer.address) }
        try await until { context.handle.waiting == 1 }
        waiting.cancel()
        await #expect(throws: CancellationError.self) { try await waiting.value }
    }

    @Test func closingAHandleEndsTheWaitsOnItWithClosed() async throws {
        // B-403: as in JavaScript, the JVM and Go, where Python and BEAM let
        // such a wait outlive the drop.
        let peer = try await Peer.plain()
        defer { peer.close() }
        let context = try Context()
        let (client, events) = try await context.connect(peer.address, options: ConnectOptions("closing-1"))
        let receive = Task { try await events.next() }
        try await until { events.handle.waiting == 1 }
        events.close()
        #expect(await mqttError { try await receive.value }?.kind == .closed)
        let publish = Task { try await client.publish(Message("t", Data("x"), qos: .atLeastOnce)) }
        try await until { client.handle.waiting == 1 }
        client.close()
        #expect(await mqttError { try await publish.value }?.kind == .closed)
        #expect(await mqttError { try await client.ping() }?.kind == .closed)
        #expect(await mqttError { try client.session }?.kind == .closed)
        // What the CONNACK declared is the closed connection's still.
        #expect(client.clientID == "closing-1")
        // A connect waiting on a context ends when the context is closed.
        let silent = try await Peer.start { link in await link.drain() }
        defer { silent.close() }
        let connecting = Task { try await context.connect(silent.address) }
        try await until { context.handle.waiting == 1 }
        context.close()
        #expect(await mqttError { try await connecting.value }?.kind == .closed)
    }
}

/// Connects with `options` to a peer that records the CONNECT, and returns
/// what it said.
func connectSeen(_ options: ConnectOptions) async throws -> Connect {
    let seen = Box<Connect?>(nil)
    let peer = try await Peer.start { link in
        seen.value = try Connect(try await link.must(Packet.connect))
        try await link.send(connack())
        await link.drain()
    }
    defer { peer.close() }
    let context = try Context(workerThreads: 1)
    defer { context.close() }
    let (client, events) = try await context.connect(peer.address, options: options)
    try await client.disconnect()
    client.close()
    events.close()
    try await peer.ok()
    return try #require(seen.value)
}

/// A value shared between a test and the closures it hands out.
final class Box<T>: @unchecked Sendable {
    private let lock = NSLock()
    private var held: T

    init(_ value: T) {
        held = value
    }

    var value: T {
        get { lock.withLock { held } }
        set { lock.withLock { held = newValue } }
    }
}
