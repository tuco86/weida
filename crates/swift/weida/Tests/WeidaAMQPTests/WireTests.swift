// The integration tier: what a send puts on the wire and what a delivery
// makes of what arrives, against the scripted peer: the sections of a
// message written from Swift read by the library's decoder, the sections
// the peer wrote by hand read from Swift (so a decoder that never saw the
// target's encoder reads them), what the peer's open said, and the options
// of a begin and an attach on the wire (the Python package's
// tests/integration/test_messages.py, the Go package's messages_test.go and
// the BEAM package's additions).

import Foundation
import Testing
import WeidaTestSupport

@testable import WeidaAMQP

/// A peer that answers a sender, grants 2, hands each transfer's payload
/// to the test and accepts it, until the client closes.
func receiving() async throws -> (Peer, Box<[[UInt8]]>) {
    let received = Box<[[UInt8]]>([])
    let peer = try await startPeer { c in
        try await c.receivingPeer(2)
        received.value.append(try await c.readTransfer())
        try await c.settle(described(pAccepted))
        try await c.expectClose()
    }
    return (peer, received)
}

/// The annotations section `code` of one entry, a symbol key and a string.
func annotationsSection(_ code: UInt8, _ symbol: String, _ value: String) -> [UInt8] {
    let entries = psym(symbol) + pstr(value)
    return [0x00, 0x53, code, 0xC1, UInt8(entries.count + 1), 2] + entries
}

@Suite(.enabled(if: integration))
struct WireTests {
    @Test func everyFieldOfASendReachesTheWire() async throws {
        let (peer, received) = try await receiving()
        defer { peer.close() }
        let (connection, session, sender) = try await attached(peer, "orders", .sender, "/queues/orders")
        defer { sender.close(); session.close(); connection.close() }
        let outcome = try await sender.send(
            Message(
                .bytes(Data("payload")), durable: true, priority: 6, messageID: "m-1", to: "/queues/orders",
                subject: "order", replyTo: "/queues/replies", correlationID: 5, contentType: "application/octet-stream",
                groupID: "g", groupSequence: 1, applicationProperties: ["tenant": "a", "retries": 2],
                messageAnnotations: ["x-opt-route": "eu"]))
        #expect(outcome?.kind == .accepted)
        try await done(peer, connection)
        let read = try Sections.decode(Data(try #require(received.value.first)))
        #expect(read.body.joinedData == Data("payload") && read.header?.durable == true && read.header?.priority == 6)
        let properties = try #require(read.properties)
        #expect(properties.subject == "order" && properties.messageID == "m-1" && properties.correlationID == 5)
        #expect(properties.replyTo == "/queues/replies" && properties.to == "/queues/orders" && properties.groupID == "g")
        #expect(properties.groupSequence == 1 && properties.contentType == "application/octet-stream")
        #expect(read.applicationProperties == ["tenant": "a", "retries": 2])
        #expect(read.messageAnnotations?["x-opt-route"] == "eu")
    }

    @Test func aMessageBuiltOnceIsSentAsItIs() async throws {
        let received = Box<[[UInt8]]>([])
        let peer = try await startPeer { c in
            try await c.receivingPeer(2)
            for _ in 0..<2 {
                received.value.append(try await c.readTransfer())
            }
            try await c.write(pframe(peerChannel, described(pDisposition, pbool(true), puint(0), puint(1), pbool(true), described(pAccepted))))
            try await c.expectClose()
        }
        defer { peer.close() }
        let (connection, session, sender) = try await attached(peer, "orders", .sender, "/queues/orders")
        defer { sender.close(); session.close(); connection.close() }
        let message = Message(.text("text"), subject: "s")
        let first = try await sender.sendNowait(message)
        let second = try await sender.sendNowait(message)
        for id in [first.deliveryID, second.deliveryID] {
            #expect(try await sender.settled(id).kind == .accepted)
        }
        try await done(peer, connection)
        try #require(received.value.count == 2)
        let read = try Sections.decode(Data(received.value[0]))
        #expect(received.value[0] == received.value[1] && read.body == .text("text") && read.properties?.subject == "s")
    }

    @Test func aSendRefusedBeforeAnythingStartsLeavesTheLinkAsItWas() async throws {
        let (peer, received) = try await receiving()
        defer { peer.close() }
        let (connection, session, sender) = try await attached(peer, "orders", .sender, "/queues/orders")
        defer { sender.close(); session.close(); connection.close() }
        for message in [Message(.empty), Message(.empty, subject: "no body"), Message(.data([]))] {
            #expect(await amqpError { try await sender.send(message) }?.kind == .invalidArgument)
        }
        // An application property is a simple value (Part 3 section 3.2.5).
        let list = await amqpError { try await sender.send(Message(.bytes(Data("x")), applicationProperties: ["k": [1]])) }
        #expect(list?.kind == .configuration)
        // The refused sends left the link as it was.
        #expect(try await sender.send(Message(.bytes(Data("fine"))))?.kind == .accepted)
        try await done(peer, connection)
        #expect(try Sections.decode(Data(try #require(received.value.first))).body.joinedData == Data("fine"))
    }

    @Test func sendNowaitReturnsTheDeliveryAndSettledWaitsForItsOutcome() async throws {
        let (peer, _) = try await receiving()
        defer { peer.close() }
        let (connection, session, sender) = try await attached(peer, "orders", .sender, "/queues/orders")
        defer { sender.close(); session.close(); connection.close() }
        let sent = try await sender.sendNowait(Message(.bytes(Data("x"))))
        #expect(sent.deliveryID == 0 && sent.frames == 1 && !sent.settled)
        #expect(try await sender.settled(0).kind == .accepted)
        #expect(try await sender.unsettled().isEmpty)
        // A delivery this end no longer holds has no outcome to wait for.
        #expect(await amqpError { try await sender.settled(0) }?.kind == .configuration)
        try await done(peer, connection)
    }

    @Test func anUnsettledDeliveryIsPendingUntilItsOutcomeIsTaken() async throws {
        let answer = Box(false)
        let peer = try await startPeer { c in
            try await c.receivingPeer(1)
            _ = try await c.readTransfer()
            try await until { answer.value }
            try await c.settle(described(pAccepted))
            try await c.expectClose()
        }
        defer { peer.close() }
        let (connection, session, sender) = try await attached(peer, "orders", .sender, "/queues/orders")
        defer { sender.close(); session.close(); connection.close() }
        let sent = try await sender.sendNowait(Message(.bytes(Data("x"))))
        let pending = try await sender.unsettled()
        try #require(pending.count == 1)
        #expect(pending[0].deliveryID == sent.deliveryID && pending[0].deliveryTag == sent.deliveryTag)
        #expect(!pending[0].settledHere && !pending[0].settledThere && pending[0].theirs == nil)
        answer.value = true
        #expect(try await sender.settled(sent.deliveryID).kind == .accepted)
        try await done(peer, connection)
    }

    @Test func anEncodedMessageIsSentAsItsOctets() async throws {
        let (peer, received) = try await receiving()
        defer { peer.close() }
        let (connection, session, sender) = try await attached(peer, "orders", .sender, "/queues/orders")
        defer { sender.close(); session.close(); connection.close() }
        let octets = try Message(.bytes(Data("forwarded")), subject: "as it was").encoded()
        #expect(try await sender.sendPayload(octets)?.kind == .accepted)
        try await done(peer, connection)
        #expect(received.value.first.map { Data($0) } == octets)
    }

    @Test func aSenderInSettledModeHasNoOutcomeToWaitFor() async throws {
        let peer = try await startPeer { c in
            try await c.receivingPeer(1)
            _ = try await c.readTransfer()
            try await c.expectClose()
        }
        defer { peer.close() }
        // The peer answers mixed, under which a sender may settle on send;
        // asking for settled is what makes this send settle as it goes.
        let (connection, session, sender) = try await attached(
            peer, "orders", .sender, "/queues/orders", AttachOptions(sndSettleMode: .settled))
        defer { sender.close(); session.close(); connection.close() }
        #expect(try await sender.send(Message(.bytes(Data("fire and forget")))) == nil)
        try await done(peer, connection)
    }

    @Test func theSectionsAPeerWroteAreRead() async throws {
        let properties = described(pProperties, pstr("id-7"), pnull(), pnull(), pstr("greeting"))
        let entries = pstr("tenant") + pstr("a") + pstr("retries") + puint(3)
        let application = [0x00, 0x53, pApplicationProperties, 0xC1, UInt8(entries.count + 1), 4] + entries
        let first = dataSection(Array("first ".utf8))
        let second = dataSection(Array("second".utf8))
        let payload =
            described(pHeader, pbool(true)) + annotationsSection(pDeliveryAnnotations, "x-opt-hop", "one")
            + annotationsSection(pMessageAnnotations, "x-opt-msg", "two") + properties + application + first + second
        let peer = try await startPeer { c in
            try await c.sendingPeer()
            try await c.sendTransfer(payload, settled: true)
            try await c.expectClose()
        }
        defer { peer.close() }
        let (connection, session, receiver) = try await attached(peer, "invoices", .receiver, "/queues/invoices")
        defer { receiver.close(); session.close(); connection.close() }
        try await receiver.grantCredit(1)
        let delivery = try #require(try await receiver.nextDelivery())
        #expect(delivery.payload == Data(payload) && delivery.tag == Data("t-0") && delivery.settled)
        #expect(delivery.messageFormat == 0 && delivery.handle == 0)
        let s = try delivery.sections()
        #expect(s.body == .data([Data("first "), Data("second")]) && s.body.joinedData == Data("first second"), "data sections are joined, and kept")
        #expect(s.header?.durable == true && s.header?.priority == 4)
        var wanted = Properties()
        wanted.messageID = "id-7"
        wanted.subject = "greeting"
        #expect(s.properties == wanted)
        #expect(s.applicationProperties == ["tenant": "a", "retries": .uint(3)])
        #expect(s.deliveryAnnotations == [.symbol("x-opt-hop"): "one"] && s.messageAnnotations == [.symbol("x-opt-msg"): "two"])
        #expect(s.footer == nil)
        // The bare message: the properties, the application properties and
        // the body, exactly as they arrived.
        #expect(s.bareMessage == Data(properties + application + first + second))
        try await done(peer, connection)
    }

    @Test func sequenceSectionsAPeerWroteAreReadEach() async throws {
        // Two amqp-sequence sections: [1, "x"] and [].
        let payload: [UInt8] = [0, 0x53, pAMQPSequence, 0xC0, 6, 2, 0x52, 1, 0xA1, 1, 0x78, 0, 0x53, pAMQPSequence, 0x45]
        let peer = try await startPeer { c in
            try await c.sendingPeer()
            try await c.sendTransfer(payload, settled: true)
            try await c.expectClose()
        }
        defer { peer.close() }
        let (connection, session, receiver) = try await attached(peer, "invoices", .receiver, "/queues/invoices")
        defer { receiver.close(); session.close(); connection.close() }
        try await receiver.grantCredit(1)
        let delivery = try #require(try await receiver.nextDelivery())
        #expect(try delivery.sections().body == .sequence([[.uint(1), "x"], []]))
        try await done(peer, connection)
    }

    @Test func dataSequenceAndValueBodiesASendWritesReachTheWire() async throws {
        let bodies: [Body] = [
            .data([Data("a"), Data("bc")]),
            .sequence([[1, "x"], [true]]),
            .value(["k": [.uuid(UUID(uuid: (1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0))), .char("c"), .timestamp(Date(timeIntervalSince1970: 0.005))]]),
        ]
        for body in bodies {
            let (peer, received) = try await receiving()
            defer { peer.close() }
            let (connection, session, sender) = try await attached(peer, "orders", .sender, "/queues/orders")
            #expect(try await sender.send(Message(body))?.kind == .accepted)
            try await done(peer, connection)
            #expect(try Sections.decode(Data(try #require(received.value.first))).body == body, "\(body)")
            sender.close()
            session.close()
            connection.close()
        }
    }

    @Test func aMessageThatDoesNotDecodeIsADecodeFailureAndStaysSettleable() async throws {
        let disposition = Box<[P]?>(nil)
        let peer = try await startPeer { c in
            try await c.sendingPeer()
            // A data section cut short.
            try await c.sendTransfer([0, 0x53, pData, 0xA0, 0xFF], settled: false)
            disposition.value = try await c.expect(pDisposition)
            try await c.expectClose()
        }
        defer { peer.close() }
        let (connection, session, receiver) = try await attached(peer, "invoices", .receiver, "/queues/invoices")
        defer { receiver.close(); session.close(); connection.close() }
        try await receiver.grantCredit(1)
        let delivery = try #require(try await receiver.nextDelivery())
        for _ in 0..<2 {
            #expect(amqpError(sync: { try delivery.sections() })?.kind == .decode)
        }
        try await receiver.reject(delivery.id, condition: "amqp:decode-error")
        try await done(peer, connection)
        #expect(disposition.value.flatMap { field($0, 4)?.performative?.code } == UInt64(pRejected))
    }

    @Test func theConnectionReportsWhatThePeerOpenedWith() async throws {
        let peer = try await startPeer { c in
            try await c.handshake()
            try await c.expectClose()
        }
        defer { peer.close() }
        let connection = try await connectTo(peer)
        defer { connection.close() }
        let remote = try connection.remote()
        #expect(remote.containerID == "scripted-peer" && remote.hostname == nil && remote.maxFrameSize == 65536)
        #expect(remote.channelMax == 15 && remote.offeredCapabilities.isEmpty && remote.desiredCapabilities.isEmpty)
        #expect(remote.outgoingFrameSize == 65536 && remote.idleTimeOut == nil)
        let state = try connection.state()
        #expect(state.kind == .open && state.isUsable && state.refusal == nil && connection.description == "Connection(open)")
        try await connection.shutdown()
        try await connection.shutdown()
        #expect(try await connection.closed().description == "closed")
        let after = try connection.state()
        #expect(after.kind == .closed && !after.isUsable)
        try await peer.ok()
    }

    @Test func theConnectionReadsBackTheOptionsItWasMadeWith() async throws {
        let peer = try await startPeer { c in
            try await c.handshake()
            try await c.expectClose()
        }
        defer { peer.close() }
        let connection = try await connectTo(
            peer,
            ConnectOptions(
                containerID: "test", hostname: "broker.example", maxFrameSize: 4096, channelMax: 7,
                idleTimeOut: .seconds(30), handshakeTimeout: .seconds(5), offeredCapabilities: ["a"],
                desiredCapabilities: ["b"], closeBudget: .seconds(2), writeTimeout: .seconds(3), maxResolvedAddresses: 2))
        defer { connection.close() }
        let s = try connection.options()
        #expect(s.containerID == "test" && s.hostname == "broker.example" && s.maxFrameSize == 4096)
        #expect(s.channelMax == 7 && s.maxSessions == 8 && s.idleTimeOut == .seconds(30) && s.advertisedIdleTimeOut == .seconds(15))
        #expect(s.offeredCapabilities == ["a"] && s.desiredCapabilities == ["b"] && s.handshakeTimeout == .seconds(5))
        #expect(s.closeBudget == .seconds(2) && s.writeTimeout == .seconds(3) && s.maxResolvedAddresses == 2)
        #expect(s.tlsMode == nil && !s.hasTLS && s.saslMechanism == nil)
        try await done(peer, connection)
    }

    @Test func theOptionsOfABeginReachTheWire() async throws {
        let begin = Box<[P]?>(nil)
        let peer = try await startPeer { c in
            try await c.handshake()
            begin.value = try await c.expect(pBegin)
            try await c.write(pframe(peerChannel, described(pBegin, pushort(0), puint(0), puint(400), puint(400), puint(255))))
            try await c.expectClose()
        }
        defer { peer.close() }
        let connection = try await connectTo(peer)
        defer { connection.close() }
        let session = try await connection.begin(
            SessionOptions(incomingWindow: 7, outgoingWindow: 9, handleMax: 3, offeredCapabilities: ["o"]))
        defer { session.close() }
        try await done(peer, connection)
        // remote-channel, next-outgoing-id, incoming-window,
        // outgoing-window, handle-max, offered-capabilities
        let fields = try #require(begin.value)
        #expect(field(fields, 2) == .uint(7) && field(fields, 3) == .uint(9) && field(fields, 4) == .uint(3), "\(fields)")
        let offered = field(fields, 5)
        #expect(offered == .symbol("o") || offered == .list([.symbol("o")]), "\(String(describing: offered))")
    }

    @Test func theOptionsOfAnAttachReachTheWire() async throws {
        let attach = Box<[P]?>(nil)
        let peer = try await startPeer { c in
            try await c.handshake()
            try await c.answerBegin()
            attach.value = try await c.answerAttach(peerIsSender: false)
            try await c.expectClose()
        }
        defer { peer.close() }
        let (connection, session) = try await begun(peer)
        defer { session.close(); connection.close() }
        let link = try await session.attach(
            "orders", .sender, address: "/queues/orders",
            options: AttachOptions(
                sndSettleMode: .unsettled, rcvSettleMode: .second, maxMessageSize: 1024,
                source: Source("back", durable: .configuration), initialDeliveryCount: 5, desiredCapabilities: ["d"]))
        defer { link.close() }
        try await done(peer, connection)
        // name, handle, role, snd-settle-mode, rcv-settle-mode, source,
        // target, unsettled, incomplete-unsettled, initial-delivery-count,
        // max-message-size, offered-, desired-capabilities
        let fields = try #require(attach.value)
        let source = field(fields, 5)?.performative?.fields ?? []
        let target = field(fields, 6)?.performative?.fields ?? []
        #expect(field(fields, 0) == .string("orders") && field(fields, 2) == .bool(false), "\(fields)")
        #expect(field(fields, 3) == .uint(0) && field(fields, 4) == .uint(1), "\(fields)")
        #expect(field(source, 0) == .string("back") && field(source, 1) == .uint(1) && field(target, 0) == .string("/queues/orders"))
        #expect(field(fields, 9) == .uint(5) && field(fields, 10) == .uint(1024), "\(fields)")
        let desired = field(fields, 12)
        #expect(desired == .symbol("d") || desired == .list([.symbol("d")]), "\(String(describing: desired))")
    }
}
