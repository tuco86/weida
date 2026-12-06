// The integration tier against a real broker: rumqttd 0.20.0 on
// 127.0.0.1:21884, the listener of
// crates/mqtt/weida-mqtt/tests/interop/rumqttd.toml, this client on both
// sides of it (the Python package's tests/integration/test_interop.py,
// test_sync.py and test_hardening.py, and the JVM package's additions). The
// suite skips, naming the command that starts one, where nothing answers.
// Every message a test must receive is published at QoS 1: rumqttd 0.20.0
// can drop a QoS 0 one when concurrent runs share it (B-401).

import Foundation
import Testing
import WeidaTestSupport

@testable import WeidaMQTT

/// Connects to the broker as `id` with a keep alive of 30 s.
func connected(_ context: Context, _ id: String) async throws -> (Client, Events) {
    try await context.connect(Broker.address, options: ConnectOptions(id, keepAlive: .seconds(30)))
}

/// Options a reconnect resumes: Clean Start 0 and a session expiry.
func resumable(_ id: String, receiveMaximum: UInt16? = nil) -> ConnectOptions {
    ConnectOptions(id, cleanStart: false, keepAlive: .seconds(30), sessionExpiry: .seconds(300), receiveMaximum: receiveMaximum)
}

@Suite(.enabled(if: integration), .enabled(if: Broker.up, Broker.startIt))
struct InteropTests {
    @Test func aQoS2PublishIsAwaitedToItsPubcomp() async throws {
        // The acceptance: `.complete` means the PUBCOMP arrived, the fourth
        // packet of the handshake. A client that returned on the write would
        // say `.sent` and one that returned on the PUBREC `.acknowledged`, so
        // the three levels side by side are distinguishable.
        let id = clientID()
        let context = try Context(workerThreads: 1)
        let (client, events) = try await connected(context, id)
        defer {
            client.close()
            events.close()
        }
        let two = try await client.publish(Message("w3sw/\(id)/two", Data("exactly once"), qos: .exactlyOnce))
        #expect(two.kind == .complete && two.accepted)
        #expect(two.reasonCode == 0x00 || two.reasonCode == 0x92)
        let zero = try await client.publish(Message("w3sw/\(id)/zero", Data("at most once")))
        #expect(zero.kind == .sent && zero.reasonCode == nil, "QoS 0 has no acknowledgement at all")
        let one = try await client.publish(Message("w3sw/\(id)/one", Data("at least once"), qos: .atLeastOnce))
        #expect(one.kind == .acknowledged && one.reasonCode != nil)
        try await client.disconnect()
    }

    @Test func theWholeRoundTripFromSwift() async throws {
        // Subscribe, publish, receive: this client on both sides of the
        // broker, every PUBLISH property read back off the delivery.
        let id = clientID()
        let context = try Context(workerThreads: 1)
        let topic = "w3sw/\(id)/room/12"
        let (subscriber, events) = try await connected(context, id + "-sub")
        let (publisher, publisherEvents) = try await connected(context, id + "-pub")
        defer {
            [subscriber, publisher].forEach { $0.close() }
            [events, publisherEvents].forEach { $0.close() }
        }
        let granted = try await subscriber.subscribe([Subscription("w3sw/\(id)/room/+", qos: .exactlyOnce)])
        #expect(granted == [2], "one code per filter, and 2 granted")
        _ = try await publisher.publish(
            Message(
                topic, Data("21.5"), qos: .atLeastOnce, contentType: "text/plain", responseTopic: "w3sw/\(id)/ack",
                correlationData: Data("req-7"), userProperties: [UserProperty("unit", "celsius")]))
        let delivery = try #require(try await events.next())
        #expect(delivery.topic == topic && delivery.payload == Data("21.5") && !delivery.retain)
        #expect(delivery.qos == .atLeastOnce || delivery.qos == .exactlyOnce)
        #expect(delivery.origin() == .live && delivery.packetID != nil && delivery.packetID != 0)
        #expect(delivery.contentType == "text/plain" && delivery.responseTopic == "w3sw/\(id)/ack")
        #expect(delivery.correlationData == Data("req-7"))
        #expect(delivery.userProperties.contains(UserProperty("unit", "celsius")))
        try await publisher.disconnect()
        try await subscriber.disconnect()
    }

    @Test func emptyBytesArriveAsEmptyBytesAndNotAsNone() async throws {
        // R7: an empty value is a non-NULL pointer with length 0, none is
        // NULL; an empty Data is an empty value all the way to the
        // subscriber.
        let id = clientID()
        let context = try Context(workerThreads: 1)
        let (client, events) = try await connected(context, id)
        defer {
            client.close()
            events.close()
        }
        let topic = "w3sw/\(id)/empty"
        _ = try await client.subscribe([Subscription(topic, qos: .atLeastOnce)])
        _ = try await client.publish(Message(topic, Data(), qos: .atLeastOnce, correlationData: Data()))
        let delivery = try #require(try await events.next())
        #expect(delivery.payload == Data())
        #expect(delivery.correlationData == Data(), "empty, not absent")
        #expect(delivery.contentType == nil, "a content type that was never sent")
        try await client.disconnect()
    }

    @Test func theAsyncSequenceYieldsDeliveries() async throws {
        // `for try await delivery in events`, the shape a consumer writes;
        // leaving the loop leaves the events usable, and the orderly end ends
        // the loop.
        let id = clientID()
        let context = try Context(workerThreads: 1)
        let prefix = "w3sw/\(id)/stream"
        let (subscriber, events) = try await connected(context, id + "-stream-sub")
        let (publisher, publisherEvents) = try await connected(context, id + "-stream-pub")
        defer {
            [subscriber, publisher].forEach { $0.close() }
            [events, publisherEvents].forEach { $0.close() }
        }
        _ = try await subscriber.subscribe([Subscription(prefix + "/+", qos: .atLeastOnce)])
        for i in 0..<5 {
            _ = try await publisher.publish(Message("\(prefix)/\(i)", Data("\(i)"), qos: .atLeastOnce))
        }
        var seen: [String] = []
        for try await delivery in events {
            seen.append(delivery.topic)
            if seen.count == 3 {
                break
            }
        }
        for try await event in events.all {
            guard case .delivered(let delivery) = event else {
                Issue.record("\(event)")
                continue
            }
            seen.append(delivery.topic)
            break
        }
        seen.append(try #require(try await events.next()).topic)
        #expect(seen.sorted() == (0..<5).map { "\(prefix)/\($0)" })
        try await publisher.disconnect()
        try await subscriber.disconnect()
        for try await delivery in events {
            Issue.record("after the orderly end: \(delivery)")
        }
    }

    @Test func aSubscriptionIdentifierNamesTheFilterThatMatched() async throws {
        // The identifier comes back on every delivery it caused
        // ([MQTT-3.3.4-4]); against a server that sends none, the fallback is
        // MQTT's matcher over the client's own filters.
        let id = clientID()
        let context = try Context(workerThreads: 1)
        let prefix = "w3sw/\(id)/ident"
        let (subscriber, events) = try await connected(context, id + "-ident-sub")
        let (publisher, publisherEvents) = try await connected(context, id + "-ident-pub")
        defer {
            [subscriber, publisher].forEach { $0.close() }
            [events, publisherEvents].forEach { $0.close() }
        }
        _ = try await subscriber.subscribe([Subscription(prefix + "/+", qos: .atLeastOnce)], subscriptionID: 42)
        _ = try await publisher.publish(Message(prefix + "/one", Data("x"), qos: .atLeastOnce))
        let delivery = try #require(try await events.next())
        #expect(delivery.subscriptionIDs == [42])
        #expect(try matches(prefix + "/+", delivery.topic))
        let mirror = try subscriber.subscriptions
        #expect(mirror.count == 1)
        #expect(mirror.first?.filter == prefix + "/+" && mirror.first?.subscriptionID == 42 && mirror.first?.granted == 1)
        #expect(try subscriber.session.matching(delivery.topic) == [prefix + "/+"])
        try await publisher.disconnect()
        try await subscriber.disconnect()
    }

    @Test func aRetainedValueIsStoredAndThenDeleted() async throws {
        // The three states of a retained topic, and the delete that is
        // itself not stored ([MQTT-3.3.1-6]).
        let id = clientID()
        let context = try Context(workerThreads: 1)
        let topic = "w3sw/\(id)/state"
        let (publisher, publisherEvents) = try await connected(context, id + "-ret-pub")
        defer {
            publisher.close()
            publisherEvents.close()
        }
        _ = try await publisher.publish(Message(topic, Data("on"), qos: .atLeastOnce, retain: true))

        // A subscriber arriving afterwards gets it from the cache, with
        // RETAIN 1 ([MQTT-3.3.1-8]).
        let (late, lateEvents) = try await connected(context, id + "-ret-late")
        defer {
            late.close()
            lateEvents.close()
        }
        _ = try await late.subscribe([Subscription(topic, qos: .atLeastOnce)])
        let cached = try #require(try await lateEvents.next())
        #expect(cached.payload == Data("on") && cached.retain)
        #expect(cached.origin() == .retained && cached.origin(retainAsPublished: true) == .unknowable)

        // The delete is a message: the live subscriber sees an empty payload.
        _ = try await publisher.publish(.deleteRetained(topic, qos: .atLeastOnce))
        #expect(try await lateEvents.next()?.payload == Data())

        // And a subscriber arriving after it receives nothing.
        let (after, afterEvents) = try await connected(context, id + "-ret-after")
        defer {
            after.close()
            afterEvents.close()
        }
        _ = try await after.subscribe([Subscription(topic, qos: .atLeastOnce)])
        try await nothingWithin(afterEvents, .milliseconds(700))
        for client in [publisher, late, after] {
            try await client.disconnect()
        }
    }

    @Test func theSessionOfAPlainConnectResumes() async throws {
        // A connection made without a session runs on one of its own, which
        // `Client.session` hands out: given to the next connect, the
        // reconnect is a resumption.
        let id = clientID()
        let context = try Context(workerThreads: 1)
        let options = resumable(id)
        let (first, firstEvents) = try await context.connect(Broker.address, options: options)
        _ = try await first.subscribe([Subscription("w3sw/\(id)/own/+", qos: .atLeastOnce)])
        let session = try first.session
        defer { session.close() }
        #expect(try first.session === session, "the same Session on every call")
        #expect(try session.subscriptions.count == 1, "the mirror is the connection's")
        try await first.disconnect()
        first.close()
        firstEvents.close()

        let (second, secondEvents) = try await context.connect(Broker.address, session: session, options: options)
        defer {
            second.close()
            secondEvents.close()
        }
        #expect(second.sessionPresent && second.resumption == .resumed)
        try await second.disconnect(sessionExpiry: .zero)
    }

    @Test func aSessionSurvivesAReconnect() async throws {
        // The session is the caller's and outlives every connection made on
        // it.
        let id = clientID()
        let context = try Context(workerThreads: 1)
        let options = resumable(id)
        let session = try Session(id, options: options)
        defer { session.close() }
        #expect(try session.clientID == id && session.inFlight == 0)
        let (first, firstEvents) = try await context.connect(Broker.address, session: session, options: options)
        #expect(!first.sessionPresent && first.resumption == .fresh, "a Client Identifier no run has used")
        _ = try await first.subscribe([Subscription("w3sw/\(id)/resume/+", qos: .atLeastOnce)])
        // The mirror of what the server holds, keyed by filter.
        #expect(try session.subscriptions.count == 1)
        #expect(try session.matching("w3sw/\(id)/resume/a") == ["w3sw/\(id)/resume/+"])
        try await first.disconnect()
        first.close()
        firstEvents.close()

        let (second, secondEvents) = try await context.connect(Broker.address, session: session, options: options)
        defer {
            second.close()
            secondEvents.close()
        }
        #expect(second.sessionPresent && second.resumption == .resumed, "the broker kept it across the reconnect")
        #expect(try second.session === session, "the session the connection runs on is the one given")
        try await second.disconnect(normalDisconnection, sessionExpiry: .zero)
    }

    @Test func theSendQuotaIsTheServersReceiveMaximum() async throws {
        // Two numbers one shared field would collapse: the server's Receive
        // Maximum bounds this client's publishes, this client's own what the
        // server may send it.
        let id = clientID()
        let context = try Context(workerThreads: 1)
        let options = resumable(id, receiveMaximum: 7)
        let session = try Session(id, options: options)
        defer { session.close() }
        let (client, events) = try await context.connect(Broker.address, session: session, options: options)
        defer {
            client.close()
            events.close()
        }
        // maxInflight's default: the library holds the quota to its own
        // ceiling whatever the server declares.
        let ceiling: UInt16 = 1024
        #expect(try session.receiveMaximum == 7)
        #expect(try session.sendQuota == min(client.server.receiveMaximum, ceiling))
        try await client.disconnect(sessionExpiry: .zero)
    }

    @Test func theConnackReachesSwift() async throws {
        // What the server declared, with section 11's defaults applied to
        // what it left out.
        let id = clientID()
        let context = try Context(workerThreads: 1)
        let (client, events) = try await connected(context, id)
        defer {
            client.close()
            events.close()
        }
        let server = client.server
        #expect(server.receiveMaximum >= 1 && server.sendPacketCeiling > 0)
        #expect(client.clientID == id && client.description.contains(id))
        // The keep alive in force: ours, or the server's where it sent one.
        #expect(client.keepAlive == .seconds(30) || client.keepAlive == server.serverKeepAlive)
        #expect(!client.isEncrypted, "a plain connection")
        let session = try client.session
        defer { session.close() }
        #expect(try session.clientID == id)
        // No Response Information was asked for: no namespace to answer on,
        // and nil is the answer rather than an invented topic.
        #expect(client.responseInformation == nil)
        #expect(try client.responseTopic("x") == nil)
        try await client.ping()
        try await client.disconnect()
    }

    @Test func aRefusalCarriesTheCodeTheServerWouldHaveSent() async throws {
        let id = clientID()
        let context = try Context(workerThreads: 1)
        let (client, events) = try await connected(context, id)
        defer {
            client.close()
            events.close()
        }
        // A filter the grammar forbids, refused before the wire, naming the
        // rule.
        let invalid = try #require(await mqttError { try await client.subscribe([Subscription("a/#/b", qos: .atLeastOnce)]) })
        #expect(invalid.kind == .invalidTopic && invalid.reasonCode == nil && invalid.message.contains("#"))
        // A Subscription Identifier of 0 is a Protocol Error ([MQTT-3.8.3-4]).
        let zero = await mqttError {
            try await client.subscribe([Subscription("a/b", qos: .atLeastOnce)], subscriptionID: 0)
        }
        #expect(zero?.message.isEmpty == false)
        // An empty SUBSCRIBE ([MQTT-3.8.3-2]).
        #expect(await mqttError { try await client.subscribe([]) } != nil)
        // The same refusal from a task of its own: no behaviour is decided
        // twice.
        let other = await Task { await mqttError { try await client.subscribe([Subscription("a/#/b", qos: .atLeastOnce)]) } }.value
        #expect(other == invalid)
        try await client.disconnect()
    }

    @Test func anUnsubscribeLengthMismatchIsReportedAndNotGuessed() async throws {
        // A measured disagreement: [MQTT-3.11.3-1] requires one UNSUBACK code
        // per filter, in order, and rumqttd 0.20.0 answers a two-filter
        // UNSUBSCRIBE with one. The client fails with
        // AcknowledgementLengthMismatch rather than zipping short; one filter
        // at a time is what interoperates.
        let id = clientID()
        let context = try Context(workerThreads: 1)
        let (client, events) = try await connected(context, id)
        defer {
            client.close()
            events.close()
        }
        let (first, second, third) = ("w3sw/\(id)/a", "w3sw/\(id)/b", "w3sw/\(id)/c")
        _ = try await client.subscribe([Subscription(first, qos: .atLeastOnce), Subscription(second, qos: .atLeastOnce)])
        let mismatch = await mqttError { try await client.unsubscribe([first, second]) }
        #expect(
            mismatch?.kind == .acknowledgementLengthMismatch && mismatch?.message.contains("1 reason codes for 2 filters") == true,
            "measured against rumqttd 0.20.0, one code for two filters; a broker that answers two has fixed it")
        _ = try await client.subscribe([Subscription(third, qos: .atLeastOnce)])
        let codes = try await client.unsubscribe([third])
        #expect(codes.count == 1 && codes[0] < 0x80)
        try await client.disconnect()
    }

    @Test func aUseAfterDisconnectIsNotConnected() async throws {
        // The error a caller branches on when the connection is gone, and
        // the orderly end of the events.
        let id = clientID()
        let context = try Context(workerThreads: 1)
        let (client, events) = try await connected(context, id)
        defer {
            client.close()
            events.close()
        }
        try await client.disconnect()
        let failure = await mqttError { try await client.publish(Message("a/b", Data("x"), qos: .atLeastOnce)) }
        #expect(failure?.code == .notConnected && failure?.kind == .notConnected && failure?.reasonCode == nil)
        for _ in 0..<2 {
            #expect(try await events.next() == nil, "the events end in order")
        }
    }

    @Test func nextEventReportsTheEndAsAnError() async throws {
        let id = clientID()
        let context = try Context(workerThreads: 1)
        let (client, events) = try await connected(context, id)
        defer {
            client.close()
            events.close()
        }
        let topic = "w3sw/\(id)/e"
        _ = try await client.subscribe([Subscription(topic, qos: .atLeastOnce)])
        _ = try await client.publish(Message(topic, Data("x"), qos: .atLeastOnce))
        guard case .delivered(let delivery) = try await events.nextEvent() else {
            Issue.record("the first event is no delivery")
            return
        }
        #expect(delivery.payload == Data("x"))
        try await client.disconnect()
        #expect(await mqttError { try await events.nextEvent() }?.kind == .notConnected)
        #expect(try await events.nextEvent() == nil, "after the end")
    }

    @Test func aCancelledPublishLeavesTheClientUsable() async throws {
        // Cancelling a publish drops its operation: the caller stops
        // waiting, and the exchange, session state, survives or is withdrawn
        // when it was not on the wire yet. What the package owes is the
        // client usable afterwards.
        let id = clientID()
        let context = try Context(workerThreads: 1)
        let (client, events) = try await connected(context, id)
        defer {
            client.close()
            events.close()
        }
        let cancelled = Task {
            withUnsafeCurrentTask { $0?.cancel() }
            return try await client.publish(Message("w3sw/\(id)/cancel", Data("x"), qos: .exactlyOnce))
        }
        do {
            _ = try await cancelled.value
        } catch is CancellationError {
        }
        let done = try await client.publish(Message("w3sw/\(id)/after", Data("y"), qos: .atLeastOnce))
        #expect(done.kind == .acknowledged)
        try await client.disconnect()
    }

    @Test func aCancelledReceiveGivesTheDeliveryBack() async throws {
        // A receive cancelled while the delivery is on its way loses
        // nothing: the take stays in flight in the library, and an event
        // taken in the instant of the cancel is the receive's, so the next
        // one or the cancelled one has it.
        let id = clientID()
        let context = try Context()
        let topic = "w3sw/restore/\(id)"
        let (subscriber, events) = try await connected(context, id + "-sub")
        let (publisher, publisherEvents) = try await connected(context, id + "-pub")
        defer {
            [subscriber, publisher].forEach { $0.close() }
            [events, publisherEvents].forEach { $0.close() }
        }
        _ = try await subscriber.subscribe([Subscription(topic, qos: .atLeastOnce)])
        let receive = Task { try await events.next() }
        try await until { events.handle.waiting == 1 }
        _ = try await publisher.publish(Message(topic, Data("kept-for-the-next-receive"), qos: .atLeastOnce))
        try await publisher.disconnect()
        receive.cancel()
        let delivery: Delivery?
        do {
            delivery = try await receive.value
        } catch is CancellationError {
            delivery = try await events.next()
        }
        #expect(delivery?.payload == Data("kept-for-the-next-receive"))
        try await subscriber.disconnect()
    }

    @Test func aReceiveThatTimesOutLosesNothing() async throws {
        // A deadline is where a receive's cancellation goes: its expiry
        // leaves the connection alone, and the message published afterwards
        // arrives.
        let id = clientID()
        let context = try Context(workerThreads: 1)
        let (client, events) = try await connected(context, id)
        defer {
            client.close()
            events.close()
        }
        let topic = "w3sw/\(id)/late"
        _ = try await client.subscribe([Subscription(topic, qos: .atLeastOnce)])
        for _ in 0..<3 {
            try await nothingWithin(events, .milliseconds(150))
        }
        _ = try await client.publish(Message(topic, Data("after the timeouts"), qos: .atLeastOnce))
        #expect(try await events.next()?.payload == Data("after the timeouts"))
        try await client.disconnect()
    }

    @Test func aCancelledTaskTriesOnceAndDoesNotWait() async throws {
        // A receive in a task that is already cancelled takes what is there
        // and does not wait.
        let id = clientID()
        let context = try Context(workerThreads: 1)
        let (client, events) = try await connected(context, id)
        defer {
            client.close()
            events.close()
        }
        let topic = "w3sw/\(id)/now"
        _ = try await client.subscribe([Subscription(topic, qos: .atLeastOnce)])
        let ended = Task {
            withUnsafeCurrentTask { $0?.cancel() }
            return try await events.next()
        }
        await #expect(throws: CancellationError.self) { try await ended.value }
        _ = try await client.publish(Message(topic, Data("there"), qos: .atLeastOnce))
        #expect(try await events.next()?.payload == Data("there"))
        try await client.disconnect()
    }

    @Test func oneTaskPublishesWhileAnotherConsumes() async throws {
        // The program shape an MQTT client has: a consumer suspended on
        // deliveries while publishes run elsewhere.
        let id = clientID()
        let context = try Context(workerThreads: 2)
        let topic = "w3sw/\(id)/pair"
        let (subscriber, events) = try await connected(context, id + "-pair-sub")
        let (publisher, publisherEvents) = try await connected(context, id + "-pair-pub")
        defer {
            [subscriber, publisher].forEach { $0.close() }
            [events, publisherEvents].forEach { $0.close() }
        }
        _ = try await subscriber.subscribe([Subscription(topic, qos: .atLeastOnce)])
        let consumed = Task {
            var got: [String] = []
            for try await delivery in events {
                got.append(String(decoding: delivery.payload, as: UTF8.self))
                if got.count == 3 {
                    break
                }
            }
            return got
        }
        try await withThrowingTaskGroup(of: Completion.self) { group in
            for payload in ["0", "1", "2"] {
                group.addTask { try await publisher.publish(Message(topic, Data(payload), qos: .atLeastOnce)) }
            }
            for try await completion in group {
                #expect(completion.kind == .acknowledged)
            }
        }
        #expect(try await consumed.value.sorted() == ["0", "1", "2"])
        try await publisher.disconnect()
        try await subscriber.disconnect()
    }
}
