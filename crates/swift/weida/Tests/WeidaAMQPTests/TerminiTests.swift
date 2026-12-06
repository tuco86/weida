// The integration tier: what the C ABI builds with constructors and
// questions of its own, reached from this target's options, against the
// scripted peer: a dynamic source and the address the peer assigned, the
// anonymous target and a relay send carrying its `to`, the capabilities the
// peer's open offered, and why a closed connection refuses (the Go package's
// termini_test.go, the BEAM package's weida_amqp_termini_io_tests).

import Foundation
import Testing
import WeidaTestSupport

@testable import WeidaAMQP

@Suite(.enabled(if: integration))
struct TerminiTests {
    @Test func aDynamicSourceAsksThePeerForANodeAndReadsBackItsAddress() async throws {
        let asked = Box<[P]?>(nil)
        let peer = try await startPeer { c in
            try await c.handshake()
            try await c.answerBegin()
            // The node this peer made: its address, and dynamic set.
            let source = described(pSource, pstr("/temp/7"), puint(0), psym("link-detach"), puint(0), pbool(true))
            let fields = try await c.answerAttach(peerIsSender: true, source: source, target: described(pTarget, pnull()))
            asked.value = field(fields, 5)?.performative?.fields
            try await c.expectClose()
        }
        defer { peer.close() }
        let (connection, session) = try await begun(peer)
        defer { session.close(); connection.close() }
        let inbox = try await session.attach("inbox", .receiver, options: AttachOptions(dynamic: true))
        defer { inbox.close() }
        // Part 3 section 3.5.3: a dynamic source has no address and asks for
        // a node; the address is the peer's to choose.
        try await until { asked.value != nil }
        let a = try #require(asked.value)
        #expect((field(a, 0) ?? .null) == .null && field(a, 4) == .bool(true), "\(a)")
        #expect(try await inbox.negotiated()?.sourceAddress == "/temp/7")
        let source = try #require(try await inbox.remoteSource())
        #expect(source.address == "/temp/7" && source.dynamic && source.expiryPolicy == .linkDetach)
        try await done(peer, connection)
    }

    @Test func anAnonymousSenderSendsEachMessageToItsOwnTo() async throws {
        let asked = Box<[P]?>(nil)
        let received = Box<[UInt8]?>(nil)
        let peer = try await startPeer { c in
            try await c.handshake()
            try await c.answerBegin()
            let fields = try await c.answerAttach(peerIsSender: false, source: described(pSource, pnull()), target: described(pTarget, pnull()))
            asked.value = field(fields, 6)?.performative?.fields ?? []
            try await c.grantCredit(1)
            received.value = try await c.readTransfer()
            try await c.settle(described(pAccepted))
            try await c.expectClose()
        }
        defer { peer.close() }
        let (connection, session) = try await begun(peer)
        defer { session.close(); connection.close() }
        // No address: the anonymous target of Part 2 section 2.7.3, where
        // each transfer carries its `to` instead.
        let relay = try await session.attach("relay", .sender)
        defer { relay.close() }
        try await until { asked.value != nil }
        let a = try #require(asked.value)
        #expect(a.isEmpty || (field(a, 0) ?? .null) == .null, "an address: \(a)")
        #expect(try await relay.send(Message(.bytes(Data("routed")), to: "/queues/a"))?.kind == .accepted)
        try await done(peer, connection)
        let read = try Sections.decode(Data(try #require(received.value)))
        #expect(read.properties?.to == "/queues/a" && read.body.joinedData == Data("routed"))
    }

    @Test func theCapabilitiesThePeerOfferedAreReadBack() async throws {
        let peer = try await startPeer { c in
            try await c.handshake("ANONYMOUS-RELAY", "x-opt-a")
            try await c.expectClose()
        }
        defer { peer.close() }
        let connection = try await connectTo(peer)
        defer { connection.close() }
        let remote = try connection.remote()
        #expect(remote.offeredCapabilities == ["ANONYMOUS-RELAY", "x-opt-a"])
        #expect(remote.offers("ANONYMOUS-RELAY") && !remote.offers("x-opt-b"))
        try await done(peer, connection)
    }

    @Test func aConnectionThePeerClosedSaysWhyACallIsRefused() async throws {
        let goAhead = Box(false)
        let peer = try await startPeer { c in
            try await c.handshake()
            try await until { goAhead.value }
            try await c.sendClose(perror("amqp:not-found", "no such vhost"))
            try await c.expect(pClose)
        }
        defer { peer.close() }
        let connection = try await connectTo(peer)
        defer { connection.close() }
        let open = try connection.state()
        #expect(open.isUsable && open.refusal == nil)
        goAhead.value = true
        let state = try await connection.closed()
        let refusal = try #require(state.refusal)
        #expect(refusal.kind == .notFound && refusal.code == .connectionClosed && refusal.condition == "amqp:not-found")
        // The refusal is the failure a call on the connection gets.
        let failure = await amqpError { try await connection.begin() }
        #expect(failure?.kind == refusal.kind && failure?.code == refusal.code && failure?.condition == refusal.condition)
        connection.close()
        try await peer.ok()
    }
}
