// The integration tier: connections, sessions and links against the
// scripted peer: what a send returns, who grants credit, what the answering
// attach and begin say, how a close, an end and a detach are reported and
// sent, every settling call as the disposition it puts on the wire, and
// closing a handle under a wait (the Python package's
// tests/integration/test_asyncio.py, the Go package's link_test.go and the
// BEAM package's weida_amqp_link_io_tests).

import Foundation
import Testing
import WeidaTestSupport

@testable import WeidaAMQP

@Suite(.enabled(if: integration))
struct LinkTests {
    @Test func aSendReturnsTheOutcomeThePeerCommittedTo() async throws {
        let peer = try await startPeer { c in
            try await c.receivingPeer(1)
            let payload = try await c.readTransfer()
            guard String(decoding: payload, as: UTF8.self).contains("an order") else {
                throw PeerFailure(description: "the payload: \(payload)")
            }
            try await c.settle(described(pAccepted))
            try await c.expectClose()
        }
        defer { peer.close() }
        let (connection, session, sender) = try await attached(peer, "orders", .sender, "/queues/orders")
        defer { sender.close(); session.close(); connection.close() }
        // The whole point: an outcome, not a boolean.
        let outcome = try #require(try await sender.send(Message(.bytes(Data("an order")))))
        #expect(outcome.kind == .accepted && outcome.description == "accepted")
        #expect(!outcome.mayBeRedelivered && !outcome.incrementsDeliveryCount)
        try await done(peer, connection)
    }

    @Test func aRejectionArrivesAsAnOutcomeWithItsReason() async throws {
        let peer = try await startPeer { c in
            try await c.receivingPeer(1)
            _ = try await c.readTransfer()
            try await c.settle(described(pRejected, perror("amqp:decode-error", "not json")))
            try await c.expectClose()
        }
        defer { peer.close() }
        let (connection, session, sender) = try await attached(peer, "orders", .sender, "/queues/orders")
        defer { sender.close(); session.close(); connection.close() }
        let outcome = try #require(try await sender.send(Message(.bytes(Data("bad")))))
        // The message will not come back, and this attempt counts against a
        // redelivery limit.
        #expect(outcome.kind == .rejected && !outcome.mayBeRedelivered && outcome.incrementsDeliveryCount)
        #expect(outcome.error?.text == "amqp:decode-error: not json" && outcome.error?.kind == .decodeError)
        try await done(peer, connection)
    }

    @Test func nothingArrivesBeforeCreditIsGranted() async throws {
        let granted = Box(false)
        let peer = try await startPeer { c in
            try await c.handshake()
            try await c.answerBegin()
            try await c.answerAttach(peerIsSender: true)
            // The client's flow granting credit: until it arrives this peer
            // may send nothing at all, the scheme's own starting point.
            try await c.expect(pFlow)
            granted.value = true
            try await c.sendTransfer(dataSection(Array("an invoice".utf8)), settled: false)
            try await c.expectClose()
        }
        defer { peer.close() }
        let (connection, session, receiver) = try await attached(peer, "invoices", .receiver, "/queues/invoices")
        defer { receiver.close(); session.close(); connection.close() }
        let credit = try await receiver.credit()
        #expect(credit.linkCredit == 0 && credit.role == .receiver, "a fresh link carries no permission")
        #expect(!granted.value, "this package granted credit by itself")
        try await receiver.grantCredit(5)
        let delivery = try #require(try await receiver.nextDelivery())
        #expect(try delivery.sections().body.joinedData == Data("an invoice"))
        #expect(delivery.id == 0 && !delivery.settled)
        #expect(try await receiver.credit().linkCredit == 4, "one message, one unit of credit")
        try await receiver.accept(delivery.id)
        try await done(peer, connection)
    }

    @Test func theDeliveriesAreAnAsyncSequenceAndLeavingItKeepsTheLinkUsable() async throws {
        let peer = try await startPeer { c in
            try await c.sendingPeer()
            for n in 0..<4 {
                try await c.sendTransfer(valueSection("invoice-\(n)"), settled: true)
            }
            try await c.expectClose()
        }
        defer { peer.close() }
        let (connection, session, receiver) = try await attached(peer, "invoices", .receiver, "/queues/invoices")
        defer { receiver.close(); session.close(); connection.close() }
        try await receiver.grantCredit(4)
        var seen: [Body] = []
        for try await delivery in receiver {
            // A settled delivery needs no answer: the sender has already
            // forgotten it.
            #expect(delivery.settled)
            seen.append(try delivery.sections().body)
            if seen.count == 3 {
                break
            }
        }
        #expect(seen == [.text("invoice-0"), .text("invoice-1"), .text("invoice-2")])
        // The fourth: still the link's, never lost by the break.
        let fourth = try #require(try await receiver.nextDelivery())
        #expect(try fourth.sections().body == .text("invoice-3"))
        try await done(peer, connection)
    }

    @Test func theAnsweringAttachIsDataAndIsReadable() async throws {
        let peer = try await startPeer { c in
            try await c.handshake()
            try await c.answerBegin()
            try await c.answerAttach(peerIsSender: false)
            try await c.expectClose()
        }
        defer { peer.close() }
        let (connection, session, sender) = try await attached(
            peer, "orders", .sender, "/queues/orders", AttachOptions(rcvSettleMode: .second))
        defer { sender.close(); session.close(); connection.close() }
        // The peer answered first, so second is not in force however it was
        // asked for: a caller that did not look would believe it had a
        // guarantee it does not have.
        let negotiated = try #require(try await sender.negotiated())
        #expect(negotiated.rcvSettleMode == .first && negotiated.sndSettleMode == .mixed)
        #expect(negotiated.targetAddress == "q" && negotiated.sourceAddress == "q")
        #expect(negotiated.remoteTarget?.durable == .notDurable)
        #expect(try await sender.remoteSource()?.address == "q")
        #expect(try await sender.remoteTarget()?.address == "q")
        // The two handle spaces are independent, and the numbers differ.
        #expect(sender.outputHandle == 0)
        #expect(try await sender.inputHandle() == UInt32(peerLinkHandle))
        #expect(sender.name == "orders" && sender.role == .sender && sender.session === session)
        let state = try await sender.state()
        #expect(state.kind == .attached && state.isUsable && state.condition == nil)
        try await done(peer, connection)
    }

    @Test func theSessionWindowsAreReadable() async throws {
        let peer = try await startPeer { c in
            try await c.handshake()
            try await c.answerBegin(1)
            try await c.expectClose()
        }
        defer { peer.close() }
        let (connection, session) = try await begun(peer)
        defer { session.close(); connection.close() }
        // One frame of room: a sender that stalls with credit in hand is
        // diagnosed here.
        let windows = try await session.windows()
        #expect(windows.remoteIncomingWindow == 1 && windows.incomingWindow == defaultWindow)
        #expect(windows.seenRemoteBegin && windows.wireNextIncomingID != nil)
        #expect(session.outgoingChannel == 0)
        #expect(try await session.incomingChannel() == UInt16(peerChannel))
        let state = try await session.state()
        #expect(state.kind == .begun && state.isUsable && !state.isDiscarding)
        #expect(try await session.maySend(), "a window of one has room")
        #expect(session.connection === connection)
        try await done(peer, connection)
    }

    @Test func aPeersConditionIsItsOwnKind() async throws {
        let peer = try await startPeer { c in
            try await c.handshake()
            // A close carrying a condition, before any session exists.
            try await c.sendClose(perror("amqp:resource-limit-exceeded", "too many connections"))
            await c.closed()
        }
        defer { peer.close() }
        let connection = try await connectTo(peer)
        defer { connection.close() }
        let failure = await amqpError { try await connection.begin() }
        #expect(failure?.kind == .resourceLimitExceeded && failure?.condition == "amqp:resource-limit-exceeded")
        #expect(failure?.message.contains("too many connections") == true)
        #expect(AMQPError.conditions[.resourceLimitExceeded] == "amqp:resource-limit-exceeded")
        let state = try await connection.closed()
        #expect(state.kind == .closed && !state.isUsable)
        #expect(state.condition?.text == "amqp:resource-limit-exceeded: too many connections")
        #expect(state.description == "closed: amqp:resource-limit-exceeded: too many connections")
        connection.close()
        try await peer.ok()
    }

    @Test func aDeliveryIsAValueItsSectionsTheSameOnEveryAccess() async throws {
        let peer = try await startPeer { c in
            try await c.sendingPeer()
            try await c.sendTransfer(dataSection(Array("once".utf8)), settled: true)
            try await c.expectClose()
        }
        defer { peer.close() }
        let (connection, session, receiver) = try await attached(peer, "invoices", .receiver, "/queues/invoices")
        defer { receiver.close(); session.close(); connection.close() }
        try await receiver.grantCredit(1)
        let delivery = try #require(try await receiver.nextDelivery())
        let first = try delivery.sections()
        #expect(try delivery.sections() == first && first.body.joinedData == Data("once"))
        #expect(delivery.tag == Data("t-0"))
        try await done(peer, connection)
    }

    @Test func theLinkEventsReportTheFlowTheOutcomeAndTheDetach() async throws {
        let peer = try await startPeer { c in
            try await c.receivingPeer(2)
            _ = try await c.readTransfer()
            try await c.settle(described(pAccepted))
            try await c.sendDetach(perror("amqp:link:stolen", "attached elsewhere"))
            try await c.expectClose()
        }
        defer { peer.close() }
        let (connection, session, sender) = try await attached(peer, "orders", .sender, "/queues/orders")
        defer { sender.close(); session.close(); connection.close() }
        guard case .flow(let credit) = try await sender.nextEvent() else {
            Issue.record("no flow")
            return
        }
        #expect(credit.linkCredit == 2 && credit.role == .sender)
        let sent = try await sender.sendNowait(Message(.bytes(Data("x"))))
        guard case .outcome(let id, let outcome, let settled) = try await sender.nextEvent() else {
            Issue.record("no outcome")
            return
        }
        #expect(id == sent.deliveryID && outcome.kind == .accepted && settled)
        guard case .detached(let condition) = try await sender.nextEvent() else {
            Issue.record("no detach")
            return
        }
        #expect(condition?.text == "amqp:link:stolen: attached elsewhere" && condition?.kind == .linkStolen)
        #expect(try await sender.nextEvent() == nil, "after the last")
        let state = try await sender.state()
        #expect(state.kind == .detached && state.condition != nil)
        try await done(peer, connection)
    }

    @Test func aSessionReportsHowItEnded() async throws {
        let answered = Box<[UInt8]?>(nil)
        let peer = try await startPeer { c in
            try await c.handshake()
            try await c.answerBegin()
            try await c.sendEnd(perror("amqp:session:window-violation", "too much"))
            // Part 2 section 2.5.4: an end is answered with an end.
            var codes: [UInt8] = []
            while true {
                let (code, _, _) = try await c.performative()
                codes.append(code)
                if code == pClose {
                    try await c.sendClose(pnull())
                    break
                }
            }
            answered.value = codes
        }
        defer { peer.close() }
        let (connection, session) = try await begun(peer)
        defer { session.close(); connection.close() }
        var events: [SessionEvent] = []
        for try await event in session.events {
            events.append(event)
        }
        #expect(events == [.ended(Condition("amqp:session:window-violation", description: "too much"))])
        #expect(try await session.nextEvent() == nil, "after the last")
        #expect(try await session.state().kind == .ended)
        try await done(peer, connection)
        #expect(answered.value == [pEnd, pClose])
    }

    @Test func theSettlingCallsReachThePeerAsTheirDispositions() async throws {
        let seen = Box<[[P]]>([])
        let peer = try await startPeer { c in
            try await c.sendingPeer()
            for _ in 0..<5 {
                try await c.sendTransfer(dataSection(Array("m".utf8)), settled: false)
            }
            var dispositions: [[P]] = []
            for _ in 0..<4 {
                dispositions.append(try await c.expect(pDisposition))
            }
            seen.value = dispositions
            try await c.expectClose()
        }
        defer { peer.close() }
        let (connection, session, receiver) = try await attached(peer, "invoices", .receiver, "/queues/invoices")
        defer { receiver.close(); session.close(); connection.close() }
        try await receiver.grantCredit(5)
        var ids: [UInt32] = []
        for _ in 0..<5 {
            ids.append(try #require(try await receiver.nextDelivery()).id)
        }
        try await receiver.modify(ids[0], deliveryFailed: true)
        try await receiver.reject(ids[1], condition: "amqp:decode-error", description: "not json")
        try await receiver.release(ids[2])
        try await receiver.settleRange(from: ids[3], through: ids[4], .accepted)
        #expect(try await receiver.unsettled().isEmpty, "every delivery settled here")
        try await done(peer, connection)
        let dispositions = seen.value
        try #require(dispositions.count == 4)
        // role, first, last, settled, state
        let wanted: [(UInt64, P?, UInt8)] = [(0, nil, pModified), (1, nil, pRejected), (2, nil, pReleased), (3, .uint(4), pAccepted)]
        for (d, (first, last, state)) in zip(dispositions, wanted) {
            #expect(field(d, 0) == .bool(true) && field(d, 1) == .uint(first) && field(d, 3) == .bool(true), "\(d)")
            if let last {
                #expect(field(d, 2) == last, "\(d)")
            }
            let outcome = field(d, 4)?.performative
            #expect(outcome?.code == UInt64(state), "\(d)")
            if state == pModified {
                #expect(outcome.flatMap { field($0.fields, 0) } == .bool(true), "delivery-failed")
            }
            if state == pRejected {
                let error = outcome.flatMap { field($0.fields, 0) }?.performative
                #expect(error?.code == UInt64(pError))
                #expect(error.flatMap { field($0.fields, 0) } == .symbol("amqp:decode-error"))
                #expect(error.flatMap { field($0.fields, 1) } == .string("not json"))
            }
        }
    }

    @Test func aDrainAndAStopGoOutAsFlows() async throws {
        let flows = Box<[[P]]>([])
        let peer = try await startPeer { c in
            try await c.handshake()
            try await c.answerBegin()
            try await c.answerAttach(peerIsSender: true)
            var seen: [[P]] = []
            for _ in 0..<3 {
                seen.append(try await c.expect(pFlow))
            }
            flows.value = seen
            try await c.expectClose()
        }
        defer { peer.close() }
        let (connection, session, receiver) = try await attached(peer, "invoices", .receiver, "/queues/invoices")
        defer { receiver.close(); session.close(); connection.close() }
        try await receiver.grantCredit(3)
        try await receiver.drain()
        #expect(try await receiver.credit().drain)
        try await receiver.stop()
        try await done(peer, connection)
        // link-credit, drain, echo
        let wanted: [(P, Bool, Bool)] = [(.uint(3), false, false), (.uint(3), true, false), (.uint(0), false, true)]
        try #require(flows.value.count == 3)
        for (f, (credit, drain, echo)) in zip(flows.value, wanted) {
            #expect(field(f, 6) == credit && (field(f, 8) == .bool(true)) == drain && (field(f, 9) == .bool(true)) == echo, "\(f)")
        }
    }

    @Test func replenishingAndAFlowGoOutAsFlows() async throws {
        let flows = Box<[[P]]>([])
        let peer = try await startPeer { c in
            try await c.handshake()
            try await c.answerBegin()
            try await c.answerAttach(peerIsSender: true)
            var seen: [[P]] = []
            for _ in 0..<3 {
                seen.append(try await c.expect(pFlow))
            }
            flows.value = seen
            try await c.expectClose()
        }
        defer { peer.close() }
        let (connection, session, receiver) = try await attached(peer, "invoices", .receiver, "/queues/invoices")
        defer { receiver.close(); session.close(); connection.close() }
        try await receiver.grantCredit(2)
        try await receiver.replenishSessionWindow()
        try await session.flow(echo: true)
        try await done(peer, connection)
        // The session's own flow names no link (no handle) and asks for the
        // peer's back.
        let last = try #require(flows.value.last)
        #expect((field(last, 4) ?? .null) == .null && field(last, 9) == .bool(true), "\(last)")
    }

    @Test func detachingEndingAndClosingSayWhy() async throws {
        let said = Box<(detach: [P], end: [P], close: [P])?>(nil)
        let peer = try await startPeer { c in
            try await c.handshake()
            try await c.answerBegin()
            try await c.answerAttach(peerIsSender: false)
            let detach = try await c.expect(pDetach)
            let end = try await c.expect(pEnd)
            let close = try await c.expect(pClose)
            try await c.sendClose(pnull())
            said.value = (detach, end, close)
        }
        defer { peer.close() }
        let (connection, session, link) = try await attached(peer, "orders", .sender, "/queues/orders")
        defer { link.close(); session.close(); connection.close() }
        try await link.detach(closed: true, condition: "amqp:link:detach-forced", description: "moving")
        try await session.end(condition: "amqp:internal-error")
        try await connection.shutdown(condition: "amqp:connection:forced", description: "maintenance")
        // The state keeps the peer's condition, and the peer closed without
        // one; the condition this end closed with is on the wire (below).
        let state = try await connection.closed()
        #expect(state.kind == .closed && !state.isUsable && state.condition == nil && state.description == "closed")
        #expect(try connection.state().kind == .closed && !(try connection.isUsable))
        try await peer.ok()
        let s = try #require(said.value)
        func error(_ fields: [P], _ i: Int) -> [P] {
            guard let (code, error) = field(fields, i)?.performative, code == UInt64(pError) else {
                Issue.record("no error in \(fields)")
                return []
            }
            return error
        }
        #expect(field(s.detach, 1) == .bool(true))
        #expect(Array(error(s.detach, 2).prefix(2)) == [.symbol("amqp:link:detach-forced"), .string("moving")])
        let end = error(s.end, 0)
        #expect(field(end, 0) == .symbol("amqp:internal-error") && (field(end, 1) == nil || field(end, 1) == .null))
        #expect(Array(error(s.close, 0).prefix(2)) == [.symbol("amqp:connection:forced"), .string("maintenance")])
    }

    @Test func closingALinkEndsItsPendingReceiveWithClosed() async throws {
        let peer = try await startPeer { c in
            try await c.handshake()
            try await c.answerBegin()
            try await c.answerAttach(peerIsSender: true)
            try await c.expectClose()
        }
        defer { peer.close() }
        let (connection, session, receiver) = try await attached(peer, "invoices", .receiver, "/queues/invoices")
        defer { session.close(); connection.close() }
        let receive = Task { try await receiver.nextDelivery() }
        try await until { receiver.handle.waiting == 1 }
        receiver.close()
        #expect(await amqpError { try await receive.value }?.kind == .handleClosed, "the receive")
        #expect(await amqpError { try await receiver.credit() }?.code == .closed, "a read")
        try await done(peer, connection)
    }

    @Test func closingAConnectionEndsItsPendingWaitsWithClosed() async throws {
        let peer = try await startPeer { c in
            try await c.handshake()
            await c.closed()
        }
        defer { peer.close() }
        let connection = try await connectTo(peer)
        let begin = Task { try await connection.begin() }
        let closed = Task { try await connection.closed() }
        try await until { connection.handle.waiting == 2 }
        connection.close()
        #expect(await amqpError { try await begin.value }?.code == .closed, "the begin")
        #expect(await amqpError { try await closed.value }?.code == .closed, "the closed wait")
        #expect(amqpError(sync: { try connection.state() })?.code == .closed, "a read")
        try await peer.ok()
    }

    @Test func closingASessionEndsItsPendingAttachWithClosed() async throws {
        let peer = try await startPeer { c in
            try await c.handshake()
            try await c.answerBegin()
            try await c.must(pAttach)
            try await c.expectClose()
        }
        defer { peer.close() }
        let (connection, session) = try await begun(peer)
        defer { connection.close() }
        let attach = Task { try await session.attach("orders", .sender, address: "/queues/orders") }
        try await until { session.handle.waiting == 1 }
        session.close()
        #expect(await amqpError { try await attach.value }?.code == .closed)
        try await done(peer, connection)
    }

    @Test func aConnectThatIsCancelledLeavesNothingBehind() async throws {
        // The peer never answers: the connect is still waiting when it is
        // cancelled, and giving up closes its socket, which is what ends the
        // script.
        let accepted = Box(false)
        let peer = try await startPeer { c in
            accepted.value = true
            await c.closed()
        }
        defer { peer.close() }
        let context = try Context(workerThreads: 1)
        defer { context.close() }
        let connecting = Task { try await context.connect("127.0.0.1", port: peer.port, options: ConnectOptions(containerID: "test")) }
        try await until { accepted.value && context.handle.waiting == 1 }
        connecting.cancel()
        do {
            let connection = try await connecting.value
            Issue.record("connected: \(connection)")
        } catch is CancellationError {
        }
        try await peer.ok()
    }

    @Test func theReadsOfALinkWaitForItsOperation() async throws {
        // A send waiting for credit holds the link; a read waits for it,
        // and answers once the credit came and the send ended.
        let credit = Box(false)
        let peer = try await startPeer { c in
            try await c.handshake()
            try await c.answerBegin()
            try await c.answerAttach(peerIsSender: false)
            try await until { credit.value }
            try await c.grantCredit(1)
            _ = try await c.readTransfer()
            try await c.settle(described(pAccepted))
            try await c.expectClose()
        }
        defer { peer.close() }
        let (connection, session, sender) = try await attached(peer, "orders", .sender, "/queues/orders")
        defer { sender.close(); session.close(); connection.close() }
        let send = Task { try await sender.sendNowait(Message(.bytes(Data("x")))) }
        try await until { sender.handle.waiting == 1 }
        let read = Task { try await sender.credit() }
        credit.value = true
        _ = try await send.value
        #expect(try await read.value.role == .sender)
        #expect(try await sender.settled(0).kind == .accepted)
        try await done(peer, connection)
    }

    @Test func aReadWhoseTaskIsCancelledWhileAnOperationHoldsTheLinkThrowsCancellation() async throws {
        let peer = try await startPeer { c in
            try await c.handshake()
            try await c.answerBegin()
            try await c.answerAttach(peerIsSender: false)
            try await c.expectClose()
        }
        defer { peer.close() }
        let (connection, session, sender) = try await attached(peer, "orders", .sender, "/queues/orders")
        defer { sender.close(); session.close(); connection.close() }
        let send = Task { try await sender.sendNowait(Message(.bytes(Data("x")))) }
        try await until { sender.handle.waiting == 1 }
        let read = Task { try await sender.maySend() }
        read.cancel()
        do {
            let may = try await read.value
            Issue.record("the read answered \(may) while the send held the link")
        } catch is CancellationError {
        }
        send.cancel()
        do {
            let sent = try await send.value
            Issue.record("sent without credit: \(sent)")
        } catch is CancellationError {
        }
        // The cancelled send was withdrawn and the link is usable.
        #expect(try await !sender.maySend(), "no credit, and yet")
        try await done(peer, connection)
    }
}
