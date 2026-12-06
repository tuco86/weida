// The integration tier: waiting. Every method that waits is async, and
// cancelling its task is its timeout: what a cancelled receive, a settled
// wait and a send do, and the calls of one link from several tasks (the
// Python package's tests/integration/test_sync.py and the cancellations of
// test_asyncio.py, the Go package's waits_test.go, the BEAM package's
// weida_amqp_waits_io_tests).

import Foundation
import Testing
import WeidaTestSupport

@testable import WeidaAMQP

@Suite(.enabled(if: integration))
struct WaitTests {
    @Test func theSendToAcceptedRunsUnchangedFromATaskOfItsOwn() async throws {
        let peer = try await startPeer { c in
            try await c.receivingPeer(1)
            _ = try await c.readTransfer()
            try await c.settle(described(pAccepted))
            try await c.expectClose()
        }
        defer { peer.close() }
        let port = peer.port
        let outcome = try await Task.detached {
            let connection = try await connect("127.0.0.1", port: port, options: ConnectOptions(containerID: "test"))
            defer { connection.close() }
            let session = try await connection.begin()
            defer { session.close() }
            let sender = try await session.attach("orders", .sender, address: "/queues/orders")
            defer { sender.close() }
            let outcome = try await sender.send(Message(.bytes(Data("an order"))))
            try await connection.shutdown()
            return outcome
        }.value
        #expect(outcome?.kind == .accepted && outcome?.mayBeRedelivered == false)
        try await peer.ok()
    }

    @Test func aReceiveThatIsCancelledLosesNothingAndLeavesTheLinkUsable() async throws {
        let send = Box(false)
        let peer = try await startPeer { c in
            try await c.sendingPeer()
            try await until { send.value }
            try await c.sendTransfer(dataSection(Array("after the cancellation".utf8)), settled: true)
            try await c.expectClose()
        }
        defer { peer.close() }
        let (connection, session, receiver) = try await attached(peer, "invoices", .receiver, "/queues/invoices")
        defer { receiver.close(); session.close(); connection.close() }
        try await receiver.grantCredit(1)
        let receive = Task { try await receiver.nextDelivery() }
        try await until { receiver.handle.waiting == 1 }
        receive.cancel()
        do {
            let delivery = try await receive.value
            Issue.record("a delivery nobody sent: \(String(describing: delivery))")
        } catch is CancellationError {
        }
        // The link is still usable afterwards, which is what tells a
        // timeout from a failure.
        #expect(try await receiver.credit().linkCredit == 1)
        send.value = true
        let delivery = try #require(try await receiver.nextDelivery())
        #expect(try delivery.sections().body.joinedData == Data("after the cancellation"))
        try await done(peer, connection)
    }

    @Test func aCancelledTaskTriesOnceAndDoesNotWait() async throws {
        let peer = try await startPeer { c in
            try await c.sendingPeer()
            try await c.sendTransfer(dataSection(Array("ready".utf8)), settled: true)
            try await c.expectClose()
        }
        defer { peer.close() }
        let (connection, session, receiver) = try await attached(peer, "invoices", .receiver, "/queues/invoices")
        defer { receiver.close(); session.close(); connection.close() }
        let nothing = Task {
            withUnsafeCurrentTask { $0?.cancel() }
            return try await receiver.nextDelivery()
        }
        do {
            let delivery = try await nothing.value
            Issue.record("nothing was there, and yet \(String(describing: delivery))")
        } catch is CancellationError {
        }
        try await receiver.grantCredit(1)
        // Granted, it arrives for the next receive: the cancelled one took
        // nothing.
        let ready = try await receiver.nextDelivery()
        #expect(try ready?.sections().body.joinedData == Data("ready"))
        let read = Task {
            withUnsafeCurrentTask { $0?.cancel() }
            return try await receiver.credit()
        }
        #expect(try await read.value.linkCredit == 0, "a read with nothing in flight answers")
        try await done(peer, connection)
    }

    @Test func aReceiveCancelledWhileWaitingLosesNoDelivery() async throws {
        let cancelled = Box(false)
        let peer = try await startPeer { c in
            try await c.sendingPeer()
            // Sent only after the first receive was cancelled: the next
            // receive must still get it.
            try await until { cancelled.value }
            try await c.sendTransfer(dataSection(Array("kept".utf8)), settled: true)
            try await c.expectClose()
        }
        defer { peer.close() }
        let (connection, session, receiver) = try await attached(peer, "invoices", .receiver, "/queues/invoices")
        defer { receiver.close(); session.close(); connection.close() }
        try await receiver.grantCredit(1)
        let receive = Task { try await receiver.nextDelivery() }
        try await until { receiver.handle.waiting == 1 }
        receive.cancel()
        _ = await receive.result
        cancelled.value = true
        #expect(try await receiver.nextDelivery()?.sections().body.joinedData == Data("kept"))
        try await done(peer, connection)
    }

    @Test func aReceiverWaitingForAMessageDoesNotLockItsGrantAway() async throws {
        // A receiver that reads before it grants is fine: the take that
        // found nothing yields to grantCredit.
        let peer = try await startPeer { c in
            try await c.sendingPeer()
            try await c.sendTransfer(dataSection(Array("granted".utf8)), settled: true)
            try await c.expectClose()
        }
        defer { peer.close() }
        let (connection, session, receiver) = try await attached(peer, "invoices", .receiver, "/queues/invoices")
        defer { receiver.close(); session.close(); connection.close() }
        let receive = Task { try await receiver.nextDelivery() }
        try await until { receiver.handle.waiting == 1 }
        try await receiver.grantCredit(1)
        #expect(try await receive.value?.sections().body.joinedData == Data("granted"))
        try await done(peer, connection)
    }

    @Test func oneTaskReadsALinkWhileAnotherWaitsOnIt() async throws {
        let send = Box(false)
        let peer = try await startPeer { c in
            try await c.sendingPeer()
            try await until { send.value }
            try await c.sendTransfer(dataSection(Array("late".utf8)), settled: true)
            try await c.expectClose()
        }
        defer { peer.close() }
        let (connection, session, receiver) = try await attached(peer, "invoices", .receiver, "/queues/invoices")
        defer { receiver.close(); session.close(); connection.close() }
        try await receiver.grantCredit(1)
        let receive = Task { try await receiver.nextDelivery() }
        try await until { receiver.handle.waiting == 1 }
        for _ in 0..<3 {
            #expect(try await receiver.credit().linkCredit == 1)
            #expect(try await receiver.state().kind == .attached)
            #expect(try await receiver.negotiated() != nil)
        }
        send.value = true
        #expect(try await receive.value?.sections().body.joinedData == Data("late"))
        try await done(peer, connection)
    }

    @Test func aSettledWaitThatIsCancelledLosesNothing() async throws {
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
        let waiting = Task { try await sender.settled(sent.deliveryID) }
        try await until { sender.handle.waiting == 1 }
        waiting.cancel()
        do {
            let outcome = try await waiting.value
            Issue.record("an outcome nobody sent: \(outcome)")
        } catch is CancellationError {
        }
        answer.value = true
        // The outcome stayed with the link for the next settled of the
        // delivery.
        #expect(try await sender.settled(sent.deliveryID).kind == .accepted)
        try await done(peer, connection)
    }

    @Test func aSendWhoseWaitIsCancelledOnTheWireNamesItsDelivery() async throws {
        let answer = Box(false)
        let read = Box(false)
        let peer = try await startPeer { c in
            try await c.receivingPeer(1)
            _ = try await c.readTransfer()
            read.value = true
            try await until { answer.value }
            try await c.settle(described(pRejected))
            try await c.expectClose()
        }
        defer { peer.close() }
        let (connection, session, sender) = try await attached(peer, "orders", .sender, "/queues/orders")
        defer { sender.close(); session.close(); connection.close() }
        let send = Task { try await sender.send(Message(.bytes(Data("x")))) }
        // The send is on the wire once the peer read it: its op finished,
        // and what the task waits for (or is about to) is the outcome.
        try await until { read.value }
        send.cancel()
        let id: UInt32
        do {
            let outcome = try await send.value
            Issue.record("an outcome nobody sent: \(String(describing: outcome))")
            return
        } catch let pending as OutcomeError {
            #expect(pending.cause is CancellationError && pending.deliveryID == 0)
            id = pending.deliveryID
        }
        answer.value = true
        #expect(try await sender.settled(id).kind == .rejected)
        try await done(peer, connection)
    }
}
